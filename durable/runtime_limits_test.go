package durable

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSubmitCapacityBeforeAddition(t *testing.T) {
	for _, field := range []string{"items", "bytes", "receipts", "producers"} {
		t.Run(field, func(t *testing.T) {
			queue := groupFixture(t, testConfig(t))
			metadata := queue.opened.metadata
			metadata.policy.MaxPendingItems = math.MaxUint32
			metadata.policy.MaxPendingPayload = math.MaxUint64
			metadata.policy.MaxReceipts = math.MaxUint32
			metadata.policy.MaxProducers = math.MaxUint32
			switch field {
			case "items":
				metadata.counts.PendingItems = math.MaxUint32 - 1
			case "bytes":
				metadata.counts.PendingPayload = math.MaxUint64 - 1
			case "receipts":
				metadata.counts.Receipts = math.MaxUint32 - 1
			case "producers":
				metadata.counts.Producers = math.MaxUint32 - 1
			}
			entries := []Entry{
				{ID: ID{Producer: [16]byte{1}}, Payload: []byte{1}},
				{ID: ID{Producer: [16]byte{2}}, Payload: []byte{2}},
				{ID: ID{Producer: [16]byte{3}}, Payload: []byte{3}},
			}
			before := metadata
			plan, err := queue.validateStoredSubmit(
				t.Context(),
				entries[:1],
				hashSerialKeys(entries[:1]),
				nil,
				time.Now(),
				metadata,
			)
			require.NoError(t, err)
			assert.Equal(t, []entryRole{entryFresh}, plan.roles)
			assert.Greater(t, plan.metadata.lastOrder, before.lastOrder)
			plan, err = queue.validateStoredSubmit(
				t.Context(),
				entries,
				hashSerialKeys(entries),
				nil,
				time.Now(),
				metadata,
			)
			require.ErrorIs(t, err, ErrCapacity)
			assert.Equal(t, submitPlan{}, plan)
			assert.Equal(t, before, metadata)
			for _, table := range []string{"receipts", "payloads", "producers"} {
				var count int
				row := queue.opened.storage.conn.QueryRowContext(
					t.Context(),
					"SELECT count(*) FROM "+table,
				)
				require.NoError(t, row.Scan(&count))
				assert.Zero(t, count)
			}
			stored, err := queue.opened.storage.readMetadata(t.Context())
			require.NoError(t, err)
			assert.Equal(t, queue.opened.metadata, stored)
		})
	}
}

func expandedRuntime(t *testing.T) Config {
	t.Helper()
	config := testConfig(t)
	config.Runtime.Ordinary = CommandBudget{Commands: 65, Retained: 16 << 20}
	config.Runtime.Progress = CommandBudget{Commands: 65, Retained: 512 << 10}
	config.Runtime.Batches = BatchLimits{
		SubmitItems: 513, AckItems: 513, LookupItems: 513, SubmitEncoded: 4 << 20,
	}
	config.Runtime.Group = GroupConfig{
		Commands: 65, Operations: 513, Encoded: 4 << 20, MaxDelay: 11 * time.Millisecond,
	}
	config.Runtime.Delivery = DeliveryConfig{
		Items: 513, ReceiveItems: 513, ScanRows: 513, Retained: 8 << 20, ReadScratch: 64 << 10,
	}
	config.Runtime.Maintenance = MaintenanceConfig{
		CleanupRows: 513, CleanupEncoded: 128 << 10, MaxCommandTurns: 9,
	}
	config.Runtime.SQLite.Cache = 65 << 20
	config.Runtime.SQLite.Mmap = 257 << 20
	config.Runtime.SQLite.CheckpointTrigger = 17 << 20
	config.Runtime.SQLite.CheckpointInterval = 2 * time.Second
	config.Runtime.SQLite.BusyTimeout = 6 * time.Second
	return config
}

func TestRuntimeAboveHistoricalLimits(t *testing.T) {
	config := expandedRuntime(t)
	require.NoError(t, validateConfig(config))
	queue, _ := openTestQueue(t, config)
	entries := make([]Entry, 513)
	ids := make([]ID, len(entries))
	for index := range entries {
		ids[index] = ID{Sequence: uint64(index)}
		entries[index] = Entry{ID: ids[index], Payload: []byte{1}}
	}
	submitted, err := queue.SubmitBatch(t.Context(), entries)
	require.NoError(t, err)
	assert.Equal(t, Applied, submitted.Decision)
	statuses, err := queue.Lookup(t.Context(), ids)
	require.NoError(t, err)
	assert.Len(t, statuses, len(ids))
	assert.Len(t, queue.ordinary.slots, 65)
	assert.Len(t, queue.progress.slots, 65)
	assert.Len(t, queue.claims, 513)
	waitDeliveryState(t, queue, func(queue *Queue) bool {
		return queue.claims[512].delivery.Payload != nil
	})
	deliveries, err := queue.Receive(t.Context(), 513)
	require.NoError(t, err)
	require.Len(t, deliveries, 513)
	tokens := make([]Token, len(deliveries))
	for index, delivery := range deliveries {
		tokens[index] = delivery.Token
	}
	result, err := queue.AckBatch(t.Context(), tokens)
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	assert.Zero(t, queue.Snapshot().Store.Counts.PendingItems)
	require.NoError(t, queue.Close(t.Context()))
}

func TestRuntimeRepresentationBoundaries(t *testing.T) {
	cases := []struct {
		name   string
		change func(*Config)
	}{
		{"cache", func(cfg *Config) { cfg.Runtime.SQLite.Cache = (math.MaxInt32 + 1) * 1024 }},
		{"mmap", func(cfg *Config) { cfg.Runtime.SQLite.Mmap = math.MaxInt64 + 1 }},
		{"busy", func(cfg *Config) {
			cfg.Runtime.SQLite.BusyTimeout = (math.MaxInt32 + 1) * time.Millisecond
		}},
		{"delivery items", func(cfg *Config) { cfg.Runtime.Delivery.Items = 1<<30 + 1 }},
		{"combined", func(cfg *Config) { cfg.Runtime.Ordinary.Retained = math.MaxUint64 }},
		{"WAL", func(cfg *Config) { cfg.Runtime.SQLite.WALRefusal = math.MaxInt64 + 1 }},
		{"trigger equality", func(cfg *Config) {
			cfg.Runtime.SQLite.CheckpointTrigger = cfg.Runtime.SQLite.WALRefusal
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig(t)
			tc.change(&config)
			directory := filepath.Join(t.TempDir(), "absent")
			queue, err := Open(t.Context(), directory, config)
			assert.Nil(t, queue)
			assert.ErrorIs(t, err, ErrInvalidInput)
			_, err = os.Stat(directory)
			assert.ErrorIs(t, err, os.ErrNotExist)
		})
	}
	config := testConfig(t)
	config.Runtime.SQLite.Cache = math.MaxInt32*1024 + 1023
	config.Runtime.SQLite.Mmap = math.MaxInt64
	config.Runtime.SQLite.BusyTimeout = math.MaxInt32*time.Millisecond + time.Millisecond - 1
	config.Runtime.SQLite.CheckpointInterval = math.MaxInt64
	config.Runtime.SQLite.WALRefusal = math.MaxInt64
	config.Runtime.Group.MaxDelay = math.MaxInt64
	config.Runtime.Maintenance.CleanupEncoded = math.MaxUint64
	require.NoError(t, validateConfig(config))
	config.Runtime.Delivery.Items = 1 << 30
	require.NoError(t, validateConfig(config))
}

func TestRuntimeSQLiteReadbackAndZeroCompatibility(t *testing.T) {
	config := testConfig(t)
	config.Runtime.SQLite.WALRefusal = 0
	config.Runtime.SQLite.Cache = 2047
	config.Runtime.SQLite.Mmap = 0
	config.Runtime.SQLite.BusyTimeout = time.Millisecond - 1
	config.Runtime.Group.MaxDelay = 0
	queue, _ := openTestQueue(t, config)
	assert.Equal(t, walEnvelopeBytes, queue.config.Runtime.SQLite.WALRefusal)
	assert.Equal(t, walEnvelopeBytes, queue.Snapshot().Disk.WALRefusal)
	assert.Equal(t, Bytes(1024), queue.Snapshot().Disk.Cache)
	require.NoError(t, queue.Close(t.Context()))
	config.Runtime.SQLite.Mmap = math.MaxInt64
	queue, err := Open(t.Context(), filepath.Join(t.TempDir(), "clamped"), config)
	assert.Nil(t, queue)
	assert.ErrorIs(t, err, ErrUnsupported)
}

func retiredChunkFixture(t *testing.T, config Config) *Queue {
	t.Helper()
	queue := groupFixture(t, config)
	entries := make([]Entry, 513)
	tokens := make([]Token, len(entries))
	for index := range entries {
		id := ID{Sequence: uint64(index)}
		entries[index] = Entry{ID: id}
		token := encodeToken(queue.opened.metadata.uuid, queue.opened.metadata.epoch, id, 1)
		tokens[index] = token
		queue.claims[index] = claim{used: true, acquired: true,
			delivery: Delivery{ID: id, Token: token}}
	}
	group := runGroup(t, queue, submitCommand(entries...))
	require.NoError(t, group.commands[0].err)
	startClaims(t, queue)
	group = runGroup(
		t,
		queue,
		&command{kind: ackCommand, tokens: tokens},
		&command{kind: retireCommand, retirement: ID{Sequence: 512}},
	)
	require.NoError(t, group.commands[0].err)
	require.NoError(t, group.commands[1].err)
	return queue
}

func TestRuntimeCleanupChunks(t *testing.T) {
	for _, mode := range []string{"all", "rows", "encoded", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			config := expandedRuntime(t)
			expected, aboveFloor := Count(0), Count(0)
			switch mode {
			case "all":
				// The row quota leaves room to delete the receipt above the floor by mistake.
				config.Runtime.Maintenance.CleanupRows = 514
				config.Runtime.Maintenance.CleanupEncoded = math.MaxUint64
			case "rows":
				config.Runtime.Maintenance.CleanupRows = 300
				expected = 213
			case "encoded":
				config.Runtime.Maintenance.CleanupEncoded = 26 + 300*121
				expected = 213
			}
			queue := retiredChunkFixture(t, config)
			if mode == "rollback" {
				_, err := queue.opened.storage.conn.ExecContext(
					t.Context(),
					`CREATE TRIGGER reject_second_chunk BEFORE DELETE ON receipts
      WHEN (SELECT count(*) FROM receipts)=257
      BEGIN SELECT RAISE(ABORT,'injected'); END`,
				)
				require.NoError(t, err)
				before := queue.opened.metadata
				require.ErrorIs(t, queue.cleanupTurn(t.Context()), ErrStorage)
				assert.Equal(t, before, queue.opened.metadata)
				var count int
				row := queue.opened.storage.conn.QueryRowContext(
					t.Context(),
					"SELECT count(*) FROM receipts",
				)
				require.NoError(t, row.Scan(&count))
				assert.Equal(t, 513, count)
				return
			}
			id := ID{Sequence: 513}
			if mode == "all" {
				metadata := queue.opened.metadata
				token := encodeToken(metadata.uuid, metadata.epoch, id, 1)
				queue.claims[0] = claim{used: true, acquired: true,
					delivery: Delivery{ID: id, Token: token}}
				group := runGroup(t, queue, submitCommand(Entry{ID: id}),
					&command{kind: ackCommand, tokens: []Token{token}})
				require.NoError(t, errors.Join(group.commands[0].err, group.commands[1].err))
				aboveFloor = 1
			}
			require.NoError(t, queue.cleanupTurn(t.Context()))
			if mode == "all" {
				status, err := queue.opened.storage.lookupID(t.Context(), queue.config.Policy.Format, id)
				require.NoError(t, err)
				assert.Equal(t, StatusAcknowledged, status.Kind)
			}
			assert.Equal(t, expected+aboveFloor, queue.opened.metadata.counts.Receipts)
			assert.Equal(t, Count(513)-expected, queue.Snapshot().Cleanup.Deleted)
			assert.Equal(t, expected != 0, queue.opened.metadata.counts.CleanupMarkers != 0)
		})
	}
}

func TestRuntimeIndexedQueryPlans(t *testing.T) {
	for _, format := range []Format{FormatV1, FormatV2} {
		t.Run(string(format), func(t *testing.T) { checkRuntimeQueryPlans(t, format) })
	}
}

type queryPlanCase struct {
	name, query, want string
	args              []any
}

func checkRuntimeQueryPlans(t *testing.T, format Format) {
	t.Helper()
	config := expandedRuntime(t)
	config.Policy.Format = format
	queue := retiredChunkFixture(t, config)
	queries := receiptQueriesForFormat(format)
	runGroup(t, queue, submitCommand(Entry{ID: ID{Producer: [16]byte{1}}}))
	lower, upper := encodeID(ID{}), encodeID(ID{Sequence: 512})
	producer := make([]byte, 16)
	next := []any{make([]byte, 8), lower[:]}
	if format == FormatV2 {
		next = append(next, PriorityLow, 1)
	}
	cases := []queryPlanCase{
		{"stored producer", queries.stored, "SEARCH p USING PRIMARY KEY (producer=?)",
			[]any{producer, lower[:]}},
		{"stored receipt", queries.stored, "SEARCH r USING PRIMARY KEY (id=?)",
			[]any{producer, lower[:]}},
		{"delivery", queries.next, map[Format]string{
			FormatV1: "SEARCH receipts USING COVERING INDEX pending_order " +
				"((accept_order,id)>(?,?))",
			FormatV2: "SEARCH receipts USING COVERING INDEX pending_order " +
				"(limit_number=? AND priority=? AND (accept_order,id)>(?,?))",
		}[format], next},
		{"producer", cleanupProducerQuery, "cleanup_producers", nil},
		{"receipts", queries.findCleanup, "SEARCH receipts USING PRIMARY KEY",
			[]any{lower[:], upper[:], 256}},
		{"remaining", queries.hasCleanup, "SEARCH receipts USING PRIMARY KEY",
			[]any{lower[:], upper[:]}},
		{"retirement", queries.findPending, "INDEX pending_producer",
			[]any{lower[:], upper[:]}},
	}
	if format == FormatV2 {
		cases = append(cases, []queryPlanCase{
			{"recovery", recoverQuery, "SEARCH receipts USING INDEX pending_order (",
				[]any{0, PriorityLow, make([]byte, 8), lower[:], recoveryBatch}},
			{"earliest", earliestStateAtQuery,
				"SEARCH receipts USING COVERING INDEX state_order (state=?)", []any{receiptDead}},
			{"move due", moveDueQuery,
				"SEARCH receipts USING COVERING INDEX state_order (state=? AND state_at<?)",
				[]any{make([]byte, 8), dueBatch}},
			{"expired", findExpiredQuery,
				"SEARCH receipts USING INDEX state_order (state=? AND state_at<?)",
				[]any{make([]byte, 8), expiryBatch}},
			{"backlog", backlogQuery, "SEARCH receipts USING INDEX pending_order " +
				"(limit_number=? AND priority=? AND (accept_order,id)>(?,?))",
				[]any{1, PriorityLow, make([]byte, 8), lower[:]}},
			{"order range", orderRangeQuery,
				"SCAN receipts USING COVERING INDEX sqlite_autoindex_receipts_2", nil},
			{"sweep start", sweepStartQuery,
				"SEARCH receipts USING INDEX sqlite_autoindex_receipts_2 (accept_order>?)",
				[]any{make([]byte, 8)}},
			{"old receipts", oldReceiptsQuery,
				"SEARCH receipts USING PRIMARY KEY (id>? AND id<?)",
				[]any{lower[:], upper[:], 16, make([]byte, 8), 1}},
			{"sweep reach", sweepReachQuery,
				"SEARCH receipts USING PRIMARY KEY (id>? AND id<?)",
				[]any{lower[:], upper[:], 16}},
			{"idle producer", deleteProducerQuery,
				"SEARCH receipts USING PRIMARY KEY (id>? AND id<?)",
				[]any{producer, lower[:], upper[:]}},
			{"attempts", lookupRecordQuery, "SEARCH r USING PRIMARY KEY (id=?)", []any{lower[:]}},
			{"blocking", lookupRecordQuery,
				"SEARCH b USING COVERING INDEX key_order (serial_key=? AND accept_order>?)",
				[]any{lower[:]}},
			{"key in use", keyInUseQuery,
				"SEARCH receipts USING COVERING INDEX key_order (serial_key=?)", []any{producer}},
			{"promotion", promoteQuery,
				"SEARCH receipts USING COVERING INDEX key_order (serial_key=?)",
				[]any{producer, make([]byte, 8)}},
			{"equal work", equalWorkQuery, "SEARCH receipts USING INDEX equal_order (digest=?)",
				[]any{make([]byte, 32), PriorityLow, 1}},
			{"equal work of a key", equalLastOfKeyQuery,
				"SEARCH receipts USING INDEX key_order (serial_key=?)",
				[]any{make([]byte, 32), PriorityLow, 1, producer}},
			{"key order", validationKeyOrderQuery, "SEARCH r USING INDEX key_order", nil},
			{"key predecessor", validationKeyOrderQuery,
				"SEARCH p USING COVERING INDEX key_order (serial_key=? AND accept_order<?)", nil},
			{"list ready", listReadyQuery([]limitNumber{0}), "SEARCH r USING INDEX pending_order " +
				"(limit_number=? AND priority=? AND accept_order>?)",
				[]any{nil, 256, make([]byte, 8), PriorityLow}},
			{"list ready with limits", listReadyQuery([]limitNumber{0, 1, 64}), "MERGE (UNION ALL)",
				[]any{nil, 256, make([]byte, 8), PriorityLow}},
			{"limit of a record", lookupRecordQuery,
				"SEARCH l USING PRIMARY KEY (number=?)", []any{lower[:]}},
			{"list scheduled", listScheduledQuery,
				"SEARCH r USING COVERING INDEX state_order (state=? AND (state_at,id)>(?,?))",
				[]any{nil, 256, make([]byte, 8), lower[:]}},
			{"list failed", listFailedQuery,
				"SEARCH r USING INDEX failure_order (state=? AND id>?)",
				[]any{nil, 256, lower[:]}},
			{"list dead", listDeadQuery,
				"SEARCH r USING COVERING INDEX state_order (state=? AND (state_at,id)>(?,?))",
				[]any{nil, 256, make([]byte, 8), lower[:]}},
			{"list blocked", listBlockedQuery,
				"SEARCH r USING INDEX key_order ((serial_key,accept_order)>(?,?))",
				[]any{nil, 256, producer, make([]byte, 8)}},
			{"listed codec", listDeadQuery,
				"SEARCH p USING INDEX sqlite_autoindex_payloads_1 (id=?)",
				[]any{nil, 256, make([]byte, 8), lower[:]}},
			{"held codec", codecQuery,
				"SEARCH payloads USING INDEX sqlite_autoindex_payloads_1 (id=?)",
				[]any{lower[:], producer}},
			{"payload", readPayloadQuery,
				"SEARCH payloads USING INDEX sqlite_autoindex_payloads_1 (id=?)",
				[]any{1, lower[:]}},
			{"key head", keyHeadQuery,
				"SEARCH receipts USING COVERING INDEX key_order (serial_key=?)", []any{lower[:]}},
		}...)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NotContains(t, strings.ToUpper(tc.query), "OFFSET")
			// This one reads every record with the digest, about as many as are held.
			if tc.query != equalWorkQuery {
				assert.Contains(t, strings.ToUpper(tc.query), "LIMIT")
			}
			rows, err := queue.opened.storage.conn.QueryContext(
				t.Context(),
				"EXPLAIN QUERY PLAN "+tc.query,
				tc.args...,
			)
			require.NoError(t, err)
			var plans []string
			for rows.Next() {
				var id, parent, unused int
				var detail string
				require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
				plans = append(plans, detail)
			}
			require.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
			plan := strings.Join(plans, "\n")
			t.Log(plan)
			assert.Contains(t, plan, tc.want)
			assert.NotContains(t, plan, "USE TEMP B-TREE")
		})
	}
}

func TestRuntimeFullCountValidationWithoutAllocation(t *testing.T) {
	config := testConfig(t)
	config.Runtime.Ordinary = CommandBudget{Commands: math.MaxUint32, Retained: 1 << 50}
	config.Runtime.Progress = CommandBudget{Commands: math.MaxUint32, Retained: 1 << 50}
	config.Runtime.Batches = BatchLimits{SubmitItems: math.MaxUint32, AckItems: math.MaxUint32,
		LookupItems: math.MaxUint32, SubmitEncoded: 1 << 50}
	config.Runtime.Group.Commands = math.MaxUint32
	config.Runtime.Group.Operations = math.MaxUint32
	config.Runtime.Group.Encoded = 1 << 50
	config.Runtime.Delivery.ScanRows = math.MaxUint32
	config.Runtime.Maintenance.CleanupRows = math.MaxUint32
	config.Runtime.Maintenance.MaxCommandTurns = math.MaxUint32
	require.NoError(t, validateConfig(config))
}
