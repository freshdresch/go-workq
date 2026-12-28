//go:build unix

package main

import (
	"fmt"
	"strings"

	"github.com/freshdresch/go-workq/durable"
)

// tally bounds a counter of Outcomes, because a result of Unknown can count or not.
type tally struct{ sure, maybe int }

func (t *tally) add(decision durable.Decision) {
	switch decision {
	case durable.Applied:
		t.sure++
	case durable.Unknown:
		t.maybe++
	}
}

type outcomeCounts struct {
	accepted, acks, failures, dead, dropped, skipped tally
	// acked and unknown have the tokens of acknowledged attempts, and of those for which an Ack
	// returned Unknown.
	acked   map[int32]bool
	unknown map[int32]recordRef
}

func newOutcomeCounts() outcomeCounts {
	return outcomeCounts{acked: map[int32]bool{}, unknown: map[int32]recordRef{}}
}

// count notes what the result of a command adds to Outcomes.
func (m *model) count(call, result Event) {
	switch call.Command {
	case "submit":
		switch result.Decision {
		case durable.Applied:
			m.outcomes.accepted.sure += len(call.Records) - len(result.Records) - len(result.Skips)
		case durable.Unknown:
			m.outcomes.accepted.maybe += len(call.Records)
		}
	case "drop", "cancel": // countDropped counts the applied ones.
		if result.Decision == durable.Unknown {
			m.outcomes.dropped.maybe++
		}
	case "ack":
		for i, token := range call.Tokens {
			switch result.Decision {
			case durable.Unknown:
				m.outcomes.unknown[token] = call.Records[i]
			case durable.Applied:
				m.outcomes.acked[token] = true
			}
		}
	case "fail":
		m.outcomes.failures.add(result.Decision)
		if result.Dead || result.Decision == durable.Unknown {
			m.outcomes.dead.add(result.Decision)
		}
	}
}

// countDropped runs when a Drop or Cancel returned Applied. It returns that also for a record that
// had ended before or that stays held.
func (m *model) countDropped(rec *recordModel) {
	ended := func(state recordState) bool { return state.outcome == applied }
	switch {
	case every(rec.states, ended):
		m.outcomes.dropped.sure++
	case some(rec.states, ended):
		m.outcomes.dropped.maybe++
	}
}

// checkReport compares a call of OnFailure with what the handler did. It returns how many attempts
// of the record have failed then.
func (m *model) checkReport(call, event Event) (failed int) {
	how, _, _ := strings.Cut(call.Text, "|")
	attempt := m.taken[call.Tokens[0]]
	dies := call.Final || attempt.Attempt >= attempt.Maximums[0]
	failed = attempt.Attempt - 1
	fits := false
	switch {
	case event.WasCanceled:
		fits = !event.Dead && event.At == 0 && how != "ack"
		m.outcomes.failures.maybe++ // The report can have been a release or a snooze.
	case event.Final:
		fits = !event.Dead && event.At == 0 && event.Attempt == 0 && strings.HasSuffix(how, "release")
	default:
		failed++
		fits = strings.HasPrefix(how, "fail") && event.Attempt == attempt.Attempt &&
			event.Dead == dies && (event.At == 0) == dies
		m.outcomes.failures.sure++
		if event.Dead {
			m.outcomes.dead.sure++
		}
	}
	if !fits && !m.mayRefuse() {
		m.fail("%v: after a handler that must %s, OnFailure got attempt=%d dead=%t released=%t "+
			"canceled=%t retryAt=%d%s", call.Records[0], how, event.Attempt, event.Dead, event.Final,
			event.WasCanceled, event.At, m.history(call.Records[0]))
	}
	return failed
}

// countUnreported notes the result of a handler for which Run did not call OnFailure.
func (m *model) countUnreported(call Event, confirmed bool) {
	how, _, _ := strings.Cut(call.Text, "|")
	switch {
	case how == "ack" && confirmed:
		m.outcomes.acks.sure++
	case how == "ack":
		m.outcomes.acks.maybe++
	case !confirmed:
		m.outcomes.failures.maybe++
		m.outcomes.dead.maybe++
	case how != "snooze" || m.cancels.certain[call.Tokens[0]]:
		m.fail("%v: worker.Run returned nil without a call of OnFailure for a handler that must %s%s",
			call.Records[0], how, m.history(call.Records[0]))
	}
}

// ackTally counts each acknowledged attempt once. An Ack that returned Unknown counts if its record
// shows that it was applied.
func (m *model) ackTally() tally {
	counts := m.outcomes.acks
	counts.sure += len(m.outcomes.acked)
	for token, ref := range m.outcomes.unknown {
		if m.outcomes.acked[token] {
			continue
		}
		byToken := func(state recordState) bool { return state.kind == acked && state.token == token }
		states := m.rec(ref).states
		if every(states, byToken) {
			counts.sure++
			continue
		}
		// Without a receipt, nothing shows what the Ack did, and the ID can have come back since then.
		gone := m.session.Retention > 0 ||
			some(states, func(state recordState) bool { return state.kind == retired })
		if gone || some(states, byToken) {
			counts.maybe++
		}
	}
	return counts
}

func (m *model) checkOutcomes(shown durable.OutcomeStats) {
	for _, each := range []struct {
		name    string
		counted uint64
		bounds  tally
	}{
		{"Accepted", shown.Accepted, m.outcomes.accepted},
		{"Acks", shown.Acks, m.ackTally()},
		{"Failures", shown.Failures, m.outcomes.failures},
		{"Dead", shown.Dead, m.outcomes.dead},
		{"Dropped", shown.Dropped, m.outcomes.dropped},
		{"Skipped", shown.Skipped, m.outcomes.skipped},
		{"Canceled", shown.Canceled, m.canceledTally()},
	} {
		m.checkOutcome(each.name, each.counted, each.bounds)
	}
}

func (m *model) checkOutcome(name string, counted uint64, bounds tally) {
	least, most := bounds.sure, bounds.sure+bounds.maybe
	if int(counted) < least || int(counted) > most {
		m.fail("Outcomes.%s is %d, but the results show %d to %d", name, counted, least, most)
	}
	m.round.saw(fmt.Sprintf("Outcomes.%s checked, exact %t", name, least == most))
}
