//go:build unix

package main

import (
	"fmt"
	"strings"

	"github.com/freshdresch/go-workq/durable"
)

// tally bounds a counter of Outcomes, because a result of Unknown can count or not.
type tally struct{ sure, maybe int }

func (t *tally) add(decision durable.Decision, count int) {
	switch decision {
	case durable.Applied:
		t.sure += count
	case durable.Unknown:
		t.maybe += count
	}
}

type outcomeCounts struct {
	acks, failures, dead, skipped tally
	acked                         map[int32]bool // by token
}

// count notes what the result of a command adds to Outcomes.
func (m *model) count(call, result Event) {
	switch call.Command {
	case "ack":
		for _, token := range call.Tokens {
			decision := result.Decision
			if decision == durable.Applied && m.outcomes.acked[token] {
				decision = durable.Unknown // The documentation does not say whether a repeated Ack counts.
			}
			m.outcomes.acks.add(decision, 1)
			m.outcomes.acked[token] = m.outcomes.acked[token] || decision == durable.Applied
		}
	case "fail":
		m.outcomes.failures.add(result.Decision, 1)
		if result.Dead || result.Decision == durable.Unknown {
			m.outcomes.dead.add(result.Decision, 1)
		}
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
	case event.Dropped:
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
			"dropped=%t retryAt=%d%s", call.Records[0], how, event.Attempt, event.Dead, event.Final,
			event.Dropped, event.At, m.history(call.Records[0]))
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

func (m *model) checkOutcomes(shown durable.OutcomeStats) {
	for _, each := range []struct {
		name    string
		counted uint64
		bounds  tally
	}{
		{"Acks", shown.Acks, m.outcomes.acks},
		{"Failures", shown.Failures, m.outcomes.failures},
		{"Dead", shown.Dead, m.outcomes.dead},
		{"Skipped", shown.Skipped, m.outcomes.skipped},
		{"Canceled", shown.Canceled, m.canceledTally()},
	} {
		least, most := each.bounds.sure, each.bounds.sure+each.bounds.maybe
		if int(each.counted) < least || int(each.counted) > most {
			m.fail("Outcomes.%s is %d, but the results show %d to %d",
				each.name, each.counted, least, most)
		}
		m.round.saw(fmt.Sprintf("Outcomes.%s checked, exact %t", each.name, least == most))
	}
}
