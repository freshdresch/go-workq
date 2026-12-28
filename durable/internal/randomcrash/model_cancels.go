//go:build unix

package main

import (
	"fmt"
	"slices"
	"strings"

	"github.com/freshdresch/go-workq/durable"
)

// cancelMark says whether a record has a stored request to cancel it.
type cancelMark uint8

const (
	notCanceled cancelMark = iota
	// cancelStored allows an open channel, because the queue closes it after the commit.
	cancelStored
	// cancelAnswered means that a Cancel returned Applied, so the channel is closed.
	cancelAnswered
)

// cancels is what the model knows about the canceled attempts of one session, by token.
type cancels struct {
	possible, certain map[int32]bool
	// ended has the attempts that ended a canceled record. The value is false if the queue can have
	// refused to count it.
	ended map[int32]bool
	// unsure has the attempts of which nobody knows whether they did.
	unsure  map[int32]bool
	unseen  int // canceled before a handler saw them
	opened  int // dropped by Open
	partial bool
}

func newCancels() cancels {
	return cancels{
		possible: map[int32]bool{}, certain: map[int32]bool{},
		ended: map[int32]bool{}, unsure: map[int32]bool{},
	}
}

// noteCanceled runs after each closure.
func (m *model) noteCanceled(rec *recordModel) {
	if !rec.canceled {
		return
	}
	certain, token := true, int32(0)
	for state := range rec.states {
		if state.kind != held {
			certain = false
			continue
		}
		if state.cancel != notCanceled {
			m.cancels.possible[state.token] = true
		}
		same := token == 0 || token == state.token
		certain, token = certain && same && state.cancel == cancelAnswered, state.token
	}
	if certain && token > 0 {
		m.cancels.certain[token] = true
	}
}

// checkChannels compares the channels that an event shows with the requests that can be stored.
func (m *model) checkChannels(event Event, tokens []int32) {
	for i, closed := range event.Closed {
		ref, token := event.Records[min(i, len(event.Records)-1)], tokens[i]
		rec := m.rec(ref)
		m.closure(ref, rec, event.Time)
		if closed && !m.cancels.possible[token] {
			m.fail("%v: the channel of attempt %d is closed without a Cancel%s",
				ref, token, m.history(ref))
			return
		}
		if !closed && m.cancels.certain[token] {
			m.fail("%v: the channel of attempt %d is open after a Cancel%s",
				ref, token, m.history(ref))
			return
		}
		m.round.saw(fmt.Sprintf("channels compared, closed %t", closed))
		m.keep(ref, rec, fmt.Sprintf("closed=%t is the channel of token=%d", closed, token),
			func(state *recordState) bool {
				if state.kind != held || state.token != token {
					return true
				}
				return state.channelFits(closed)
			})
	}
}

func (s recordState) channelFits(closed bool) bool {
	if closed {
		return s.cancel != notCanceled
	}
	return s.cancel != cancelAnswered
}

// noteHandled notes what a handler saw of a Cancel when it returned.
func (m *model) noteHandled(event Event) {
	token := event.Tokens[0]
	if !m.cancels.possible[token] {
		return
	}
	m.round.saw("handlers whose record can be canceled")
	if event.Cause != "" {
		m.round.saw("handlers whose context ended with ErrCanceled")
	}
	if !strings.HasPrefix(event.Text, "ack") {
		m.cancels.unsure[token] = true
	}
}

// startCancel notes whether only the channel of this Cancel can end the context of its caller.
func (m *model) startCancel(run *command, rec *recordModel) {
	rec.canceled = true
	pending := func(other *command) bool { return other.Command == "cancel" }
	fresh := every(rec.states, func(state recordState) bool {
		return state.kind == held && state.cancel == notCanceled
	})
	run.alone = fresh && !slices.ContainsFunc(rec.commands, pending)
}

// checkCancel runs at the result of a Cancel, before the model learns it.
func (m *model) checkCancel(run *command, event Event) {
	if event.Cause != "" && run.alone {
		m.fail("%v: a Cancel with the context of the handler returned decision=%d err=%q "+
			"because of itself", run.Records[0], event.Decision, event.Code)
	}
	what := "refused with " + event.Code
	switch event.Decision {
	case durable.Unknown:
		what = "Unknown"
	case durable.Applied:
		what = fmt.Sprintf("Applied, held %t", event.Held)
	}
	m.round.saw("Cancel " + what)
}

// noteEnding notes what a report says about a canceled record.
func (m *model) noteEnding(call, event Event) {
	switch call.Command {
	case "fail", "snooze", "release", "ack":
	default:
		return
	}
	for _, token := range call.Tokens {
		switch {
		case event.Decision == durable.Unknown && m.cancels.possible[token]:
			m.cancels.unsure[token] = true
		case event.Dropped:
			m.round.saw("canceled attempts that ended with " + call.Command)
			m.cancels.ended[token] = !m.mayRefuse()
		case event.Decision == durable.Applied && m.cancels.certain[token]:
			m.round.saw("canceled attempts that ended with " + call.Command)
		}
	}
}

// checkFailure compares a call of OnFailure with the requests that can be stored.
func (m *model) checkFailure(event Event) {
	ref := event.Records[0]
	rec := m.rec(ref)
	if len(event.Tokens) == 0 {
		m.round.saw("records canceled before the handler was called")
		m.cancels.unseen++
		m.outcomes.failures.maybe++
		m.cancels.partial = m.cancels.partial || m.mayRefuse()
		gone := func(state recordState) bool { return !state.kind.pending() }
		if !event.Dropped || event.Cause != "canceled" || !some(rec.states, gone) {
			m.fail("%v: OnFailure without a handler, dropped=%t cause=%q, but the model allows %s",
				ref, event.Dropped, event.Cause, rec.describe())
		}
		return
	}
	token := event.Tokens[0]
	possible, certain := m.cancels.possible[token], m.cancels.certain[token]
	if event.Dropped && !possible || !event.Dropped && certain {
		m.fail("%v: Failure.Dropped is %t, but a Cancel is possible %t and certain %t"+
			"%s", ref, event.Dropped, possible, certain, m.history(ref))
	}
	delete(m.cancels.unsure, token)
	if event.Dropped {
		m.round.saw("canceled attempts that a handler ended")
		m.cancels.ended[token] = !m.mayRefuse()
	}
}

// checkCanceledCount compares Outcomes.Canceled of a session with its results.
func (m *model) checkCanceledCount(counted int) {
	least, most := m.cancels.opened, m.cancels.opened+m.cancels.unseen+len(m.cancels.ended)
	if !m.cancels.partial {
		least += m.cancels.unseen
	}
	for _, counts := range m.cancels.ended {
		if counts {
			least++
		}
	}
	for token := range m.cancels.unsure {
		if _, known := m.cancels.ended[token]; !known {
			most++
		}
	}
	// A pool that stopped early can have ended attempts without a call of OnFailure.
	if counted < least || counted > most && !m.cancels.partial {
		m.fail("Outcomes.Canceled is %d, but the results show %d to %d", counted, least, most)
	}
	exact := least == most && !m.cancels.partial
	m.round.saw(fmt.Sprintf("sessions with a checked count of canceled records, exact %t", exact))
}
