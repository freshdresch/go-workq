package metrics_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/freshdresch/go-workq/durable"
	"github.com/freshdresch/go-workq/durable/metrics"
	"github.com/freshdresch/go-workq/durable/worker"
)

func attemptOf(kind string, outcome worker.Outcome, wait, duration time.Duration) worker.Attempt {
	readyAt := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	return worker.Attempt{
		Delivery: durable.Delivery{Codec: kind, ReadyAt: readyAt},
		Started:  readyAt.Add(wait), Duration: duration, Outcome: outcome,
	}
}

func recorded(recorder *metrics.Recorder) metrics.Source {
	return metrics.Source{Name: "shop", Recorder: recorder}
}

func TestRecorderCountsByKindAndOutcome(t *testing.T) {
	t.Parallel()
	var recorder metrics.Recorder
	recorder.AddKinds("mail", "report")
	for _, attempt := range []worker.Attempt{
		attemptOf("mail", worker.OutcomeAcknowledged, 5*time.Millisecond, 6*time.Millisecond),
		attemptOf("mail", worker.OutcomeRetried, -time.Hour, time.Second),
		attemptOf("mail", worker.OutcomeRetried, 48*time.Hour, 2*time.Hour),
	} {
		recorder.Record(t.Context(), attempt)
	}
	recorder.AddKinds("mail") // A second call keeps the counts.

	page := scrape(t, recorded(&recorder))
	want := samples{}
	for _, kind := range []string{"mail", "report"} {
		for _, outcome := range []string{
			"acknowledged", "retried", "dead", "snoozed", "released", "canceled",
		} {
			want[fmt.Sprintf(`kind="%s",outcome="%s"`, kind, outcome)] = 0
		}
	}
	want[`kind="mail",outcome="acknowledged"`], want[`kind="mail",outcome="retried"`] = 1, 2
	assert.Equal(t, want, page.of("workq_attempts_total"))

	durations := page.of("workq_attempt_duration_seconds_bucket")
	for bound, count := range map[string]float64{
		"0.005": 0, "0.01": 1, "0.5": 1, "1": 2, "3600": 2, "+Inf": 3,
	} {
		assert.Equal(t, count, durations[`kind="mail",le="`+bound+`"`], bound)
		assert.Contains(t, durations, `kind="report",le="`+bound+`"`)
	}
	assert.Equal(t, 7201.006, page.of("workq_attempt_duration_seconds_sum")[`kind="mail"`])
	waits := page.of("workq_attempt_wait_seconds_bucket")
	assert.Equal(t, float64(2), waits[`kind="mail",le="0.005"`], "a bound belongs to its bucket")
	assert.Equal(t, 172800.005, page.of("workq_attempt_wait_seconds_sum")[`kind="mail"`])
	assert.Equal(t, float64(3), page.of("workq_attempt_wait_seconds_count")[`kind="mail"`])
}

func TestRecorderBoundsTheKinds(t *testing.T) {
	t.Parallel()
	var recorder metrics.Recorder
	recorder.AddKinds("first", "second")
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for index := range 300 {
				kind := fmt.Sprintf("kind-%d", index)
				recorder.Record(t.Context(), attemptOf(kind, worker.OutcomeDead, 0, 0))
			}
			recorder.Record(t.Context(), attemptOf("second", worker.OutcomeDead, 0, 0))
		})
	}
	workers.Wait()
	// A kind really named _other counts with the others.
	recorder.Record(t.Context(), attemptOf("_other", worker.OutcomeDead, 0, 0))

	dead := func() samples {
		found := samples{}
		for series, value := range scrape(t, recorded(&recorder)).of("workq_attempts_total") {
			if kind, ok := strings.CutSuffix(series, `,outcome="dead"`); ok {
				found[kind] = value
			}
		}
		return found
	}
	counts := dead()
	assert.Len(t, counts, 2+100+1)
	assert.Equal(t, float64(8), counts[`kind="second"`])
	assert.Equal(t, float64(8*200+1), counts[`kind="_other"`])

	recorder.AddKinds("kind-0", "late")
	recorder.Record(t.Context(), attemptOf("in the place of kind-0", worker.OutcomeDead, 0, 0))
	counts = dead()
	assert.Len(t, counts, 2+100+1+2)
	assert.Equal(t, float64(8), counts[`kind="kind-0"`])
	assert.Equal(t, float64(8*200+1), counts[`kind="_other"`])
}

func BenchmarkRecord(b *testing.B) {
	var recorder metrics.Recorder
	attempt := attemptOf("mail", worker.OutcomeAcknowledged, time.Second, time.Second)
	b.ReportAllocs()
	for b.Loop() {
		recorder.Record(b.Context(), attempt)
	}
}
