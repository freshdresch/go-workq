//go:build unix

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// recordRef names a record.
type recordRef struct {
	Producer int
	Sequence uint64
}

func (r recordRef) durableID() durable.ID {
	id := durable.ID{Sequence: r.Sequence}
	binary.BigEndian.PutUint32(id.Producer[:], uint32(r.Producer)*0x31415927)
	id.Producer[15] = byte(r.Producer)
	return id
}

func refOf(id durable.ID) recordRef { return recordRef{int(id.Producer[15]), id.Sequence} }

// serialKey spreads the records of all producers over the keys, and leaves some without one.
func serialKey(keys int, ref recordRef) string {
	if keys == 0 || (uint64(ref.Producer)+ref.Sequence)%4 == 0 {
		return ""
	}
	return fmt.Sprintf("key-%d", (uint64(ref.Producer)*7+ref.Sequence)%uint64(keys))
}

func priorityOf(priorities bool, ref recordRef) durable.Priority {
	if !priorities {
		return durable.PriorityNormal
	}
	return durable.Priority(int((uint64(ref.Producer)+ref.Sequence*5)%3) - 1)
}

// job is what SkipIfWaiting compares, apart from the priority.
type job struct {
	number  int // -1 for a record whose content nothing else shares
	flagged bool
	key     string
}

// jobOf is fixed for a record and a variant, so no log needs it. Variant 1 names other work, and an
// ID that was skipped before can be stored with it.
func jobOf(seed uint64, jobs, keys int, ref recordRef, variant int) job {
	rng := rand.New(rand.NewPCG(seed+1, uint64(ref.Producer)<<40|ref.Sequence))
	if jobs == 0 {
		return job{number: -1, key: serialKey(keys, ref)}
	}
	if rng.IntN(10) < 3 {
		key := serialKey(keys, ref)
		if key != "" && rng.IntN(6) > 0 {
			key = "own-" + key // Otherwise, a held record is hardly ever the last one of its key.
		}
		return job{number: -1, key: key}
	}
	number := rng.IntN(jobs)
	result := job{number: (number + variant) % jobs, flagged: rng.IntN(5) > 0}
	if keys > 0 && rng.IntN(2) == 0 {
		line := number
		if rng.IntN(8) == 0 {
			line = rng.IntN(jobs)
		}
		result.key = fmt.Sprintf("key-%d", line%3)
	}
	return result
}

func (s *Session) job(ref recordRef, variant int) job {
	return jobOf(s.Content, s.Jobs, s.Keys, ref, variant)
}

// name identifies the work whose versions the source counts.
func (j job) name() string { return fmt.Sprintf("%d/%s", j.number, j.key) }

// content is fixed for a record and a variant. Variant 1 is a conflicting retry.
func content(seed uint64, jobs, maxPayload int, ref recordRef, variant int) (string, []byte) {
	if work := jobOf(seed, jobs, 0, ref, variant); work.number >= 0 {
		return jobContent(seed, work.number)
	}
	rng := rand.New(rand.NewPCG(seed^uint64(ref.Producer)<<40, ref.Sequence*2+uint64(variant)))
	size := rng.IntN(120)
	switch rng.IntN(12) {
	case 0:
		size = maxPayload - rng.IntN(20)
	case 1:
		size = rng.IntN(maxPayload)
	case 2:
		size = 0
	}
	if variant == 1 {
		size = max(size, 1)
	}
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(rng.Uint32())
	}
	return strings.Repeat("c", rng.IntN(12)) + fmt.Sprint(variant), payload
}

// jobContent gives two jobs the same payload and different codecs.
func jobContent(seed uint64, number int) (string, []byte) {
	rng := rand.New(rand.NewPCG(seed+2, uint64(number/2)))
	payload := make([]byte, 1+rng.IntN(120))
	for i := range payload {
		payload[i] = byte(rng.Uint32())
	}
	payload[0] = byte(number / 2)
	return fmt.Sprintf("job%d", number%2), payload
}

// limitID is an index into limitNames, so that a state stays small and comparable.
type limitID uint8

const (
	noLimit limitID = iota
	rateLimit
	runningLimit
	bothLimit
	// shiftyLimit is kept, left out, renamed to renamedLimit, or lifted, by the session.
	shiftyLimit
	renamedLimit
	neverLimit
	otherLimit // not one of ours, so it matches no state
)

var limitNames = [...]string{"", "rate", "running", "both", "shifty", "shifty-new", "never"}

func limitNamed(name string) limitID {
	index := slices.Index(limitNames[:], name)
	if index < 0 {
		return otherLimit
	}
	return limitID(index)
}

func (l limitID) String() string {
	switch {
	case l == noLimit:
		return "none"
	case int(l) < len(limitNames):
		return limitNames[l]
	}
	return "other"
}

// randomLimits returns the numbers of a round, which its sessions never change.
func randomLimits(rng *rand.Rand) map[limitID]durable.Limit {
	limits := map[limitID]durable.Limit{
		rateLimit: {
			Starts: pick[durable.Count](rng, 5, 10, 20),
			Per:    pick(rng, 500*time.Millisecond, time.Second),
			Burst:  pick[durable.Count](rng, 1, 2, 3),
		},
		runningLimit: {MaxRunning: pick[durable.Count](rng, 1, 2, 3)},
		bothLimit: {
			Starts: pick[durable.Count](rng, 20, 60), Per: time.Second,
			Burst: pick[durable.Count](rng, 1, 2, 4), MaxRunning: pick[durable.Count](rng, 1, 2),
		},
		shiftyLimit: {
			Starts: pick[durable.Count](rng, 10, 20), Per: time.Second,
			Burst: 2, MaxRunning: pick[durable.Count](rng, 0, 2),
		},
	}
	if rng.IntN(2) == 0 { // Most sessions are shorter than this interval.
		limits[rateLimit] = durable.Limit{Starts: 2, Per: 3 * time.Second, Burst: 1}
	}
	limits[renamedLimit] = limits[shiftyLimit]
	for id, limit := range limits {
		limit.Name = limitNames[id]
		limits[id] = limit
	}
	return limits
}

func (r *round) sessionLimits() []durable.Limit {
	if len(r.limits) == 0 {
		return nil
	}
	chosen := []durable.Limit{r.limits[rateLimit], r.limits[runningLimit], r.limits[bothLimit]}
	lifted := durable.Limit{Name: limitNames[shiftyLimit], Unlimited: true}
	mode := pick(r.rng, "kept", "kept", "left out", "renamed", "lifted")
	if r.settling { // Every record must be able to end.
		mode = pick(r.rng, "with both names", "with both names, one lifted")
	}
	switch mode {
	case "kept":
		chosen = append(chosen, r.limits[shiftyLimit])
	case "renamed":
		chosen = append(chosen, r.limits[renamedLimit])
	case "lifted":
		chosen = append(chosen, lifted)
	case "with both names":
		chosen = append(chosen, r.limits[shiftyLimit], r.limits[renamedLimit])
	case "with both names, one lifted":
		chosen = append(chosen, lifted, r.limits[renamedLimit])
	}
	r.saw("sessions with shifty " + mode)
	r.rng.Shuffle(len(chosen), func(i, j int) { chosen[i], chosen[j] = chosen[j], chosen[i] })
	return chosen
}

func (s *Session) limit(id limitID) (durable.Limit, bool) {
	index := slices.IndexFunc(s.Limits, func(limit durable.Limit) bool {
		return id != noLimit && limit.Name == id.String()
	})
	if index < 0 {
		return durable.Limit{}, false
	}
	return s.Limits[index], true
}

// starts reports whether records with the limit can start in this session.
func (s *Session) starts(id limitID) bool {
	_, configured := s.limit(id)
	return id == noLimit || configured
}

func limitInterval(limit durable.Limit) int64 {
	return (int64(limit.Per)-1)/int64(limit.Starts) + 1
}

// newBudgets bounds the new records of a session for each limit, because a backlog that no rate
// can clear would soon fill the queue and end all other coverage.
func (s *Session) newBudgets() map[limitID]int64 {
	budgets := map[limitID]int64{}
	for _, limit := range s.Limits {
		budget := int64(1000)
		if limit.MaxRunning > 0 {
			budget = 40
		}
		if limit.Starts > 0 {
			budget = int64(limit.Burst) + 1 + int64(s.Run)/limitInterval(limit)
		}
		budgets[limitNamed(limit.Name)] = budget
	}
	return budgets
}

// usualLimit is mostly the same for equal work, so that entries are still skipped.
func (s *Session) usualLimit(ref recordRef, variant int) limitID {
	source := rand.NewPCG(s.Content+3, uint64(ref.Producer)<<40|ref.Sequence)
	if work := s.job(ref, variant); work.number >= 0 {
		source = rand.NewPCG(s.Content+4, uint64(work.number))
	}
	share := rand.New(source).IntN(100)
	switch {
	case share < 50:
		return noLimit
	case share < 60:
		return rateLimit
	case share < 73:
		return runningLimit
	case share < 83:
		return bothLimit
	case share < 93:
		return shiftyLimit
	}
	return renamedLimit
}

// chooseLimit gives an entry a limit that the session has, unless mayMiss is set.
func (c *child) chooseLimit(rng *rand.Rand, ref recordRef, variant int, mayMiss bool) limitID {
	if len(c.session.Limits) == 0 {
		return noLimit
	}
	id := c.session.usualLimit(ref, variant)
	if rng.IntN(10) == 0 { // A repeated submission then often names another limit.
		id = limitID(rng.IntN(int(neverLimit)))
	}
	if mayMiss {
		return pick(rng, id, shiftyLimit, renamedLimit, neverLimit)
	}
	if id == noLimit || !c.session.starts(id) {
		return noLimit
	}
	c.budgetMu.Lock()
	defer c.budgetMu.Unlock()
	if c.budgets[id] <= 0 {
		return noLimit
	}
	c.budgets[id]--
	return id
}

// usualLeave is mostly the same for equal work, so that entries are still skipped.
func (s *Session) usualLeave(ref recordRef, variant int) bool {
	if s.Keys == 0 {
		return false
	}
	source := rand.NewPCG(s.Content+5, uint64(ref.Producer)<<40|ref.Sequence)
	if work := s.job(ref, variant); work.number >= 0 {
		source = rand.NewPCG(s.Content+6, uint64(work.number))
	}
	return rand.New(source).IntN(10) < 6
}

// versions is the source of truth that the handlers read. A write to a file survives a kill of the
// process, because the kernel has it.
type versions struct {
	mu     sync.Mutex
	file   *os.File
	values [256]uint64
}

func openVersions(path string) (*versions, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	source := &versions{file: file}
	raw := make([]byte, 8*len(source.values))
	if _, err := file.ReadAt(raw, 0); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	for i := range source.values {
		source.values[i] = binary.BigEndian.Uint64(raw[8*i:])
	}
	return source, nil
}

func (j job) slot() int {
	line := 0
	if j.key != "" {
		_, err := fmt.Sscanf(j.key, "key-%d", &line)
		must(err) // jobOf made the key.
		line++
	}
	return j.number*8 + line
}

func (v *versions) raise(work job) uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	slot := work.slot()
	v.values[slot]++
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], v.values[slot])
	_, err := v.file.WriteAt(raw[:], int64(8*slot))
	must(err)
	return v.values[slot]
}

func (v *versions) read(work job) uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.values[work.slot()]
}

// heldBack reports whether the session never starts a stored record because of its limit.
func (s *Session) heldBack(stored storedRecord) bool { return !s.starts(stored.limit) }

// quietAfter is how long a session logs nothing before it counts as quiet, in ns. A record that
// waits for its rate starts within the interval.
func (s *Session) quietAfter() int64 {
	longest := int64(0)
	for _, limit := range s.Limits {
		if limit.Starts > 0 {
			longest = max(longest, limitInterval(limit))
		}
	}
	return longest + int64(700*time.Millisecond)
}
