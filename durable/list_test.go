//go:build linux || darwin

package durable

import (
	"context"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// walkList reads a list to its end and calls between after each page that has a next one.
func walkList(
	t *testing.T,
	queue *Queue,
	query RecordQuery,
	between func(page int),
) (records []Record, pages int) {
	t.Helper()
	for {
		page, err := queue.ListRecords(t.Context(), query)
		require.NoError(t, err)
		records = append(records, page.Records...)
		pages++
		if page.Next == "" {
			return records, pages
		}
		between(pages)
		query.After = page.Next
	}
}

func sequencesOf(records []Record) (sequences []uint64) {
	for _, record := range records {
		sequences = append(sequences, record.ID.Sequence)
	}
	return sequences
}

func listSequences(t *testing.T, queue *Queue, query RecordQuery) []uint64 {
	t.Helper()
	records, _ := walkList(t, queue, query, func(int) {})
	return sequencesOf(records)
}

// evenCodec gives the records with an even sequence a codec to filter by.
func evenCodec(entry Entry) Entry {
	if entry.ID.Sequence%2 == 0 {
		entry.Codec = "even"
	}
	return entry
}

func submitListed(t *testing.T, queue *Queue, entry Entry) {
	t.Helper()
	submitEntries(t, queue, evenCodec(entry))
	time.Sleep(time.Second) // Each time in a list then differs.
}

// openLists returns a queue with records in every list. The first digit of a sequence names the
// list. It must run in a synctest bubble.
func openLists(t *testing.T) *Queue {
	t.Helper()
	config := retryConfig(t, 0, 0)
	config.Durability = ProcessCrash
	config.Retry.Policy = policyFunc(func(attempt FailedAttempt) time.Duration {
		return time.Duration(60-attempt.ID.Sequence) * time.Hour
	})
	queue, err := Open(t.Context(), filepath.Join(t.TempDir(), "queue"), config)
	require.NoError(t, err)
	numbered := func(sequence uint64) Entry { return Entry{ID: ID{Sequence: sequence}} }
	for _, sequence := range []uint64{43, 42, 41, 51, 53, 52} {
		submitListed(t, queue, numbered(sequence))
		failOne(t, queue, FailRequest{Final: sequence < 50})
	}
	for _, sequence := range []uint64{33, 32, 31} {
		submitListed(t, queue, numbered(sequence))
		receiveSequence(t, queue, sequence)
	}
	for sequence, key := range map[uint64]string{71: "a", 74: "b"} {
		submitListed(t, queue, keyed(sequence, key))
	}
	for _, entry := range []Entry{keyed(62, "a"), keyed(61, "a"), keyed(65, "b")} {
		submitListed(t, queue, entry)
	}
	for sequence, wait := range map[uint64]time.Duration{20: 2, 21: 1, 22: 3} {
		entry := numbered(sequence)
		entry.RunAt = time.Now().Add(wait * time.Hour)
		submitListed(t, queue, entry)
	}
	for index, priority := range []Priority{-1, 0, 1, -1, 0, 1} {
		entry := numbered(10 + uint64(index))
		entry.Priority = priority
		submitListed(t, queue, entry)
	}
	return queue
}

type listCase struct {
	name  string
	query RecordQuery
	want  []uint64
}

func listCases() []listCase {
	return []listCase{
		{"held", RecordQuery{List: ListHeld}, []uint64{33, 32, 31}},
		{"scheduled", RecordQuery{List: ListScheduled}, []uint64{21, 20, 22, 53, 52, 51}},
		{"failed", RecordQuery{List: ListRetrying}, []uint64{51, 52, 53}},
		{"dead", RecordQuery{List: ListDead}, []uint64{43, 42, 41}},
		// The hash of "b" sorts before that of "a".
		{"blocked", RecordQuery{List: ListBlocked}, []uint64{65, 62, 61}},
	}
}

func TestListsInOrderAcrossPages(t *testing.T) {
	states := map[RecordList]RecordState{
		ListReady: RecordReady, ListHeld: RecordReady, ListScheduled: RecordScheduled,
		ListRetrying: RecordScheduled, ListDead: RecordDead, ListBlocked: RecordBlocked,
	}
	synctest.Test(t, func(t *testing.T) {
		queue := openLists(t)
		cases := listCases()
		// The order of acceptance of the two heads is random.
		ready := listSequences(t, queue, RecordQuery{List: ListReady})
		require.Len(t, ready, 8)
		assert.Equal(t, []uint64{12, 15, 11, 14, 10, 13}, slices.Delete(slices.Clone(ready), 2, 4))
		assert.ElementsMatch(t, []uint64{71, 74}, ready[2:4])
		cases = append(cases, listCase{"ready", RecordQuery{List: ListReady}, ready})
		for _, test := range cases {
			for _, limit := range []int{0, 1, 2, 256} {
				test.query.Limit = limit
				records, pages := walkList(t, queue, test.query, func(int) {})
				require.Equal(t, test.want, sequencesOf(records), "%s by %d", test.name, limit)
				if limit == 1 {
					assert.Equal(t, len(test.want), pages, "no empty page follows in %s", test.name)
				}
				for _, record := range records {
					found, err := queue.LookupRecord(t.Context(), record.ID)
					require.NoError(t, err)
					assert.Equal(t, found, record)
					assert.Equal(t, states[test.query.List], record.State)
					assert.Equal(t, test.query.List == ListHeld, record.Held)
					assert.Equal(t, record.Held, !record.HeldSince.IsZero())
				}

				filtered := test.query
				filtered.Codec = "even"
				even := slices.DeleteFunc(slices.Clone(test.want), func(sequence uint64) bool {
					return sequence%2 == 1
				})
				assert.Equal(t, even, listSequences(t, queue, filtered), "%s by %d", test.name, limit)
				filtered.Codec = "none"
				assert.Empty(t, listSequences(t, queue, filtered), "%s by %d", test.name, limit)
			}
		}
		require.NoError(t, queue.Close(t.Context()))
	})
}

func TestListsKeepUnchangedRecordsWhileOthersChange(t *testing.T) {
	for _, test := range append(listCases(), listCase{
		"ready", RecordQuery{List: ListReady}, []uint64{12, 15, 11, 14, 10, 13},
	}) {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				queue := openLists(t)
				test.query.Limit = 1
				next := uint64(1000)
				records, _ := walkList(t, queue, test.query, func(page int) {
					if page > 4 {
						return
					}
					// The held ones are taken first, and each other kind gets one on both sides.
					submitListed(t, queue, Entry{ID: ID{Sequence: next}, Priority: PriorityHigh})
					receiveOne(t, queue)
					failOne(t, queue, FailRequest{Final: page%2 == 0})
					for _, entry := range []Entry{
						{Priority: PriorityHigh}, {}, {Priority: PriorityLow}, {SerialKey: "a"}, {SerialKey: "b"},
						{RunAt: time.Now().Add(time.Minute)}, {RunAt: time.Now().Add(100 * time.Hour)},
					} {
						next++
						entry.ID.Sequence = next
						submitListed(t, queue, entry)
					}
					next++
				})
				seen := slices.DeleteFunc(sequencesOf(records), func(sequence uint64) bool {
					return !slices.Contains(test.want, sequence)
				})
				// The changes above took the most urgent ready records and may have listed them again.
				changed := func(sequence uint64) bool { return sequence == 12 || sequence == 15 }
				assert.Equal(t,
					slices.DeleteFunc(slices.Clone(test.want), changed), slices.DeleteFunc(seen, changed))
				require.NoError(t, queue.Close(t.Context()))
			})
		})
	}
}

func submitMany(t *testing.T, queue *Queue, first, count uint64, entry Entry) {
	t.Helper()
	for sequence := first; sequence < first+count; {
		var batch []Entry
		for ; sequence < first+count && len(batch) < 256; sequence++ {
			entry.ID.Sequence = sequence
			batch = append(batch, entry)
		}
		submitEntries(t, queue, batch...)
	}
}

func TestListCallReadsABoundedNumberOfRows(t *testing.T) {
	config := claimsConfig(t, 5000)
	config.Runtime.Delivery.Retained = 64 << 20
	config.Runtime.Delivery.ReceiveItems = 5000
	config.Runtime.Group.MaxDelay = time.Nanosecond
	queue, _ := openTestQueue(t, config)
	submitMany(t, queue, 0, 5000, Entry{Priority: PriorityHigh})
	for held := 0; held < 5000; {
		deliveries, err := queue.Receive(t.Context(), 5000-held)
		require.NoError(t, err)
		held += len(deliveries)
	}
	submitMany(t, queue, 5000, 3000, Entry{Priority: PriorityHigh})
	submitMany(t, queue, 8000, 1000, Entry{})
	submitMany(t, queue, 9000, 1, Entry{Priority: PriorityLow, Codec: "last"})

	for _, test := range []struct {
		name  string
		query RecordQuery
		want  []uint64
		pages int
	}{
		// 8,000 high records and 1,000 normal ones come before the last one.
		{"across priorities", RecordQuery{List: ListReady, Codec: "last"}, []uint64{9000}, 9},
		{"nothing matches", RecordQuery{List: ListReady, Codec: "none"}, nil, 9},
		{"held", RecordQuery{List: ListHeld, Codec: "none"}, nil, 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			records, pages := walkList(t, queue, test.query, func(int) {})
			assert.Equal(t, test.want, sequencesOf(records))
			assert.Equal(t, test.pages, pages)
		})
	}

	first, err := queue.ListRecords(t.Context(), RecordQuery{List: ListReady})
	require.NoError(t, err)
	assert.Empty(t, first.Records, "it read only held records")
	var unheld, held []uint64
	for record, err := range queue.Records(t.Context(), RecordQuery{List: ListReady}) {
		require.NoError(t, err)
		unheld = append(unheld, record.ID.Sequence)
	}
	for record, err := range queue.Records(t.Context(), RecordQuery{List: ListHeld}) {
		require.NoError(t, err)
		held = append(held, record.ID.Sequence)
	}
	for sequence := range uint64(9001) {
		if sequence < 5000 {
			require.Equal(t, sequence, held[sequence])
		} else {
			require.Equal(t, sequence, unheld[sequence-5000])
		}
	}
	assert.Len(t, held, 5000)
	assert.Len(t, unheld, 4001)
}

func TestRecordsStopsAndStartsAgain(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, 0))
	submitSequences(t, queue, 5)
	records := queue.Records(t.Context(), RecordQuery{List: ListReady, Limit: 2})
	for _, stop := range []int{4, 5} {
		seen := 0
		for record, err := range records {
			require.NoError(t, err)
			assert.Equal(t, uint64(seen), record.ID.Sequence, "each loop starts at the first record")
			seen++
			if seen == stop {
				break
			}
		}
		assert.Equal(t, stop, seen)
	}
	calls := 0
	for _, err := range queue.Records(t.Context(), RecordQuery{}) {
		assert.ErrorIs(t, err, ErrInvalidInput)
		calls++
	}
	assert.Equal(t, 1, calls)
}

func TestListRefusals(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, 0))
	submitMany(t, queue, 0, 2, Entry{Codec: "a"})
	query := RecordQuery{List: ListReady, Codec: "a", Limit: 1}
	page, err := queue.ListRecords(t.Context(), query)
	require.NoError(t, err)
	next := page.Next
	changed := byte('A')
	if next[3] == changed {
		changed = 'B'
	}
	altered := next[:3] + Cursor(changed) + next[4:]

	cursorOf := func(change func(*RecordQuery)) RecordQuery {
		other := query
		other.After = next
		change(&other)
		return other
	}
	startOf := func(kind RecordList) Cursor {
		list := recordList{
			kind: kind, scope: queue.cursorScope(kind), position: make([]byte, kind.positionLength()),
		}
		return list.cursor()
	}
	for name, refused := range map[string]RecordQuery{
		"no list":        {},
		"unknown list":   {List: ListBlocked + 1},
		"negative limit": {List: ListDead, Limit: -1},
		"large limit":    {List: ListDead, Limit: 257},
		"large codec":    {List: ListDead, Codec: strings.Repeat("c", 128<<10+1)},
		"no cursor":      {List: ListReady, After: "next"},
		"of held":        cursorOf(func(other *RecordQuery) { other.List = ListHeld }),
		"of the dead":    cursorOf(func(other *RecordQuery) { other.List = ListDead }),
		"of all codecs":  cursorOf(func(other *RecordQuery) { other.Codec = "" }),
		"of other codec": cursorOf(func(other *RecordQuery) { other.Codec = "b" }),
		// The positions of these lists have the same length.
		"of scheduled":    {List: ListDead, After: startOf(ListScheduled)},
		"of failed":       {List: ListBlocked, After: startOf(ListRetrying)},
		"shortened":       cursorOf(func(other *RecordQuery) { other.After = next[:len(next)-1] }),
		"extended":        cursorOf(func(other *RecordQuery) { other.After += "A" }),
		"changed":         cursorOf(func(other *RecordQuery) { other.After = altered }),
		"with line break": cursorOf(func(other *RecordQuery) { other.After = next[:len(next)-1] + "\n" }),
	} {
		page, err := queue.ListRecords(t.Context(), refused)
		assert.ErrorIs(t, err, ErrInvalidInput, name)
		assert.Zero(t, page, name)
	}

	larger := cursorOf(func(other *RecordQuery) { other.Limit = 9 })
	assert.Equal(t, []uint64{1}, listSequences(t, queue, larger), "the limit can change")
}

func TestCursorOfAnotherStoreOrSession(t *testing.T) {
	config := retryConfig(t, 0, 0)
	pageAfter := func(queue *Queue, list RecordList, after Cursor) (Cursor, error) {
		query := RecordQuery{List: list, Limit: 1, After: after}
		page, err := queue.ListRecords(t.Context(), query)
		return page.Next, err
	}
	cursors := func(queue *Queue) (scheduled, held Cursor) {
		for sequence := range uint64(2) {
			receiveOne(t, queue)
			submitAt(t, queue, 10+sequence, time.Now().Add(time.Hour))
		}
		scheduled, err := pageAfter(queue, ListScheduled, "")
		require.NoError(t, err)
		held, err = pageAfter(queue, ListHeld, "")
		require.NoError(t, err)
		require.NotEmpty(t, held)
		return scheduled, held
	}
	queue, directory := openTestQueue(t, config)
	submitSequences(t, queue, 2)
	scheduled, held := cursors(queue)
	other, _ := openTestQueue(t, config)
	for _, foreign := range []struct {
		list  RecordList
		after Cursor
	}{{ListScheduled, scheduled}, {ListHeld, held}} {
		_, err := pageAfter(other, foreign.list, foreign.after)
		assert.ErrorIs(t, err, ErrInvalidInput, foreign.list)
	}

	require.NoError(t, queue.Close(t.Context()))
	reopened, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	_, err = pageAfter(reopened, ListScheduled, scheduled)
	assert.NoError(t, err)
	_, err = pageAfter(reopened, ListHeld, held)
	assert.ErrorIs(t, err, ErrInvalidInput)
	require.NoError(t, reopened.Close(t.Context()))
}

func FuzzCursor(f *testing.F) {
	for kind := ListReady; kind <= ListBlocked; kind++ {
		position := make([]byte, kind.positionLength())
		position[len(position)-1] = 7
		f.Add(uint8(kind), position)
	}
	f.Fuzz(func(t *testing.T, number uint8, position []byte) {
		kind := RecordList(number)
		if kind < ListReady || kind > ListBlocked {
			return
		}
		parsed := recordList{kind: kind}
		assert.ErrorIs(t, parsed.start(Cursor(position)), ErrInvalidInput, "no hash")
		if len(position) != kind.positionLength() {
			return
		}
		written := recordList{kind: kind, position: position}
		err := parsed.start(written.cursor())
		if kind == ListReady && laneOf(Priority(position[0])) >= laneCount {
			assert.ErrorIs(t, err, ErrInvalidInput)
			return
		}
		require.NoError(t, err)
		assert.Equal(t, position, parsed.position)
	})
}

// A Receive takes the only record while three reads wait for the coordinator, so its start is
// stored after they ran.
func TestReadsBetweenReceiveAndItsStart(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, 0))
	submitSequences(t, queue, 1)
	settleLoads(t, queue)
	entered, resume := make(chan struct{}), make(chan struct{})
	gate, err := queue.reserve(t.Context(), &queue.ordinary, fixedCharge, false)
	require.NoError(t, err)
	gate.observer = executionGate{entered: entered, release: resume}
	require.NoError(t, queue.handoff(t.Context(), gate))
	<-entered

	queue.mu.Lock()
	target := queue.lastSequence + 3
	queue.mu.Unlock()
	before := time.Now()
	type answer struct {
		page RecordPage
		err  error
	}
	list := func(from RecordList) <-chan answer {
		answers := make(chan answer, 1)
		go func() {
			query := RecordQuery{List: from, Limit: 1}
			page, err := queue.ListRecords(t.Context(), query)
			answers <- answer{page, err}
		}()
		return answers
	}
	ready, held := list(ListReady), list(ListHeld)
	explained := make(chan Explanation, 1)
	go func() {
		explanation, err := queue.Explain(t.Context(), ID{})
		assert.NoError(t, err)
		explained <- explanation
	}()
	waitForHandoff(t, queue, target)
	received := make(chan error, 1)
	go func() { received <- errorOf(queue.Receive(t.Context(), 1)) }()
	waitForHandoff(t, queue, target+1)
	taken := time.Now()
	close(resume)

	unheld := <-ready
	require.NoError(t, unheld.err)
	assert.Empty(t, unheld.page.Records)
	holding := <-held
	require.NoError(t, holding.err)
	require.Len(t, holding.page.Records, 1)
	assert.WithinRange(t, holding.page.Records[0].HeldSince, before.Round(0), taken)
	explanation := <-explained
	assert.Equal(t, ReasonHeld, explanation.Reason)
	assert.Equal(t, holding.page.Records[0], explanation.Record)
	require.NoError(t, <-received)
	_, _, err = queue.await(t.Context(), &queue.ordinary, gate)
	require.NoError(t, err)
}

func TestReadWithoutACallerDoesNotRun(t *testing.T) {
	queue, _ := openTestQueue(t, retryConfig(t, 0, 0))
	entered, resume := make(chan struct{}), make(chan struct{})
	gate, err := queue.reserve(t.Context(), &queue.ordinary, fixedCharge, false)
	require.NoError(t, err)
	gate.observer = executionGate{entered: entered, release: resume}
	require.NoError(t, queue.handoff(t.Context(), gate))
	<-entered

	ctx, giveUp := context.WithCancel(t.Context())
	var ran []string
	read := func(ctx context.Context, name string) error {
		return queue.readStore(ctx, fixedCharge, func(context.Context) error {
			ran = append(ran, name)
			return nil
		})
	}
	abandoned := make(chan error, 1)
	go func() { abandoned <- read(ctx, "abandoned") }()
	waitForHandoff(t, queue, gate.sequence+1)
	giveUp()
	require.ErrorIs(t, <-abandoned, context.Canceled)
	close(resume)
	require.NoError(t, read(t.Context(), "wanted"))
	assert.Equal(t, []string{"wanted"}, ran)
}

func TestPageTakesAtMostAQuarterOfTheBudget(t *testing.T) {
	const oneRecord = 2*(256<<10) + 2048 + 256
	const twoRecords = oneRecord + 256<<10 + 2048
	for _, test := range []struct {
		retained Bytes
		want     map[int]int
	}{
		{oneRecord, map[int]int{0: 1, 1: 1, 256: 1}},
		{4*twoRecords - 1, map[int]int{0: 1, 1: 1, 2: 1, 256: 1}},
		{4 * twoRecords, map[int]int{0: 2, 1: 1, 2: 2, 256: 2}},
		{oneRecord - 1, nil},
	} {
		config := retryConfig(t, 0, 0)
		require.Equal(t, Bytes(128<<10), config.Policy.MaxCodec)
		config.Policy.MaxPayload = 1
		runtime, err := DefaultRuntime(config.Policy)
		require.NoError(t, err)
		runtime.Batches.SubmitItems, runtime.Ordinary.Retained = 1, test.retained
		config.Runtime = runtime
		queue, _ := openTestQueue(t, config)
		codec := strings.Repeat("c", 128<<10)
		for sequence := range uint64(3) {
			submitEntries(t, queue, Entry{ID: ID{Sequence: sequence}, Codec: codec})
		}

		for limit, want := range test.want {
			query := RecordQuery{List: ListReady, Limit: limit}
			page, err := queue.ListRecords(t.Context(), query)
			require.NoError(t, err)
			require.Len(t, page.Records, want, "%d of %d", limit, test.retained)
			assert.Equal(t, codec, page.Records[0].Codec)
			assert.Len(t, listSequences(t, queue, query), 3)
		}
		if test.want == nil {
			_, err := queue.ListRecords(t.Context(), RecordQuery{List: ListReady, Limit: 1})
			assert.ErrorIs(t, err, ErrInvalidInput)
		}
		// The held records also reserve room to order the claims.
		_, err = queue.ListRecords(t.Context(), RecordQuery{List: ListHeld})
		if test.retained <= oneRecord {
			assert.ErrorIs(t, err, ErrInvalidInput)
		} else {
			assert.NoError(t, err)
		}
	}
}

func TestReadPayload(t *testing.T) {
	config := retryConfig(t, 0, time.Hour)
	config.Policy.MaxPayload, config.Policy.MaxCodec = 1<<20, 64
	config.Runtime = RuntimeConfig{}
	queue, _ := openTestQueue(t, config)
	large := []byte(strings.Repeat("0123456789abcdef", 1<<16))
	submitEntries(t, queue, Entry{Codec: "job", Payload: large})
	submitEntries(t, queue, Entry{ID: ID{Sequence: 1}, Payload: []byte("short")})
	receiveOne(t, queue)

	for _, limit := range []Bytes{0, 1, 64 << 10, 1 << 20, math.MaxUint64} {
		payload, err := queue.ReadPayload(t.Context(), ID{}, limit)
		require.NoError(t, err, "%d", limit)
		assert.Equal(t, "job", payload.Codec)
		assert.Equal(t, Bytes(len(large)), payload.Size)
		assert.Equal(t, string(large[:min(limit, payload.Size)]), string(payload.Data))
	}
	payload, err := queue.ReadPayload(t.Context(), ID{Sequence: 1}, 100)
	require.NoError(t, err)
	assert.Equal(t, Payload{Data: []byte("short"), Size: 5}, payload)

	dropped := make(chan error, 1)
	go func() { dropped <- errorOf(queue.Drop(t.Context(), ID{Sequence: 1})) }()
	for err == nil {
		assert.Equal(t, "short", string(payload.Data))
		payload, err = queue.ReadPayload(t.Context(), ID{Sequence: 1}, 100)
	}
	assert.ErrorIs(t, err, ErrNotFound)
	assert.Zero(t, payload)
	require.NoError(t, <-dropped)
}

func TestReadPayloadReservesWhatItsLimitNeeds(t *testing.T) {
	config := retryConfig(t, 0, 0)
	config.Policy.MaxPayload, config.Policy.MaxCodec = 1<<20, 64
	runtime, err := DefaultRuntime(config.Policy)
	require.NoError(t, err)
	// This holds one submission, but not both copies of the largest payload.
	runtime.Batches.SubmitItems, runtime.Ordinary.Retained = 1, 2<<20+4096
	config.Runtime = runtime
	queue, _ := openTestQueue(t, config)
	submitEntries(t, queue, Entry{Payload: make([]byte, 1<<20)})
	_, err = queue.ReadPayload(t.Context(), ID{}, 1<<20)
	assert.ErrorIs(t, err, ErrInvalidInput)
	payload, err := queue.ReadPayload(t.Context(), ID{}, 512<<10)
	require.NoError(t, err)
	assert.Len(t, payload.Data, 512<<10)
}
