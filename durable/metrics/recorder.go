package metrics

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable/worker"
)

const (
	// maxUnexpectedKinds bounds the series, because a kind can come from outside.
	maxUnexpectedKinds = 100
	// otherKind counts the attempts of all further kinds.
	otherKind = "_other"
)

// upperBounds are in seconds.
var upperBounds = [...]float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 600, 1800, 3600,
}

// Recorder counts and times the attempts of one queue by kind, which is the codec of the record.
// Its zero value is ready to use. It must not be copied. It is safe for concurrent use, and it can
// outlive the queue, such as if the program opens it again.
//
// Each kind of AddKinds has its own series, and so do 100 others. Further ones count as _other.
type Recorder struct {
	mu    sync.Mutex
	kinds map[string]*kindStats
	// unexpected counts the kinds in the map that are neither from AddKinds nor otherKind.
	unexpected int
}

type kindStats struct {
	// name is the codec of the records.
	name         string
	fromAddKinds bool
	outcomes     [worker.OutcomeCanceled + 1]uint64
	duration     histogram
	wait         histogram
}

// histogram counts each observation in one bucket. The last one is for those above all bounds.
type histogram struct {
	buckets [len(upperBounds) + 1]uint64
	sum     float64
}

func (h *histogram) add(duration time.Duration) {
	seconds := duration.Seconds()
	index, _ := slices.BinarySearch(upperBounds[:], seconds)
	h.buckets[index]++
	h.sum += seconds
}

func (h *histogram) sample() Sample {
	sample := Sample{
		Sum:     h.sum,
		Buckets: make([]Bucket, len(upperBounds)),
	}
	for index, bound := range upperBounds {
		sample.Count += h.buckets[index]
		sample.Buckets[index] = Bucket{UpperBound: bound, Count: sample.Count}
	}
	sample.Count += h.buckets[len(upperBounds)]
	return sample
}

// Record counts an attempt. Set it as OnAttempt of the jobs.Config or the worker.Config.
func (r *Recorder) Record(_ context.Context, attempt worker.Attempt) {
	// A step of the wall clock can make the wait negative.
	wait := max(attempt.Started.Sub(attempt.Delivery.ReadyAt), 0)
	outcome := attempt.Outcome
	if outcome > worker.OutcomeCanceled {
		outcome = worker.OutcomeUnknown
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	kind := r.findOrAddLocked(attempt.Delivery.Codec)
	kind.outcomes[outcome]++
	kind.duration.add(attempt.Duration)
	kind.wait.add(wait)
}

// AddKinds makes the page show the kinds with zeros before their first attempt, such as those of
// jobs.Queue.Kinds. Without that, Prometheus cannot see the first failure of a kind, because
// increase needs a value from before it.
func (r *Recorder) AddKinds(kinds ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, name := range kinds {
		found := r.kinds[name]
		switch {
		case found == nil:
			found = r.addLocked(name)
		case !found.fromAddKinds && name != otherKind:
			// It no longer takes the place of an unexpected kind.
			r.unexpected--
		}
		found.fromAddKinds = true
	}
}

// findOrAddLocked returns otherKind for a new kind once there are maxUnexpectedKinds.
func (r *Recorder) findOrAddLocked(name string) *kindStats {
	if found := r.kinds[name]; found != nil {
		return found
	}
	if r.unexpected < maxUnexpectedKinds && name != otherKind {
		r.unexpected++
		return r.addLocked(name)
	}

	if found := r.kinds[otherKind]; found != nil {
		return found
	}
	return r.addLocked(otherKind)
}

func (r *Recorder) addLocked(name string) *kindStats {
	if r.kinds == nil {
		r.kinds = make(map[string]*kindStats)
	}
	added := &kindStats{name: name}
	r.kinds[name] = added
	return added
}

// snapshot returns copies, sorted by name.
func (r *Recorder) snapshot() []kindStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	kinds := make([]kindStats, 0, len(r.kinds))
	for _, name := range slices.Sorted(maps.Keys(r.kinds)) {
		kinds = append(kinds, *r.kinds[name])
	}
	return kinds
}
