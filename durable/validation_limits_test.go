package durable

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidationCountBoundaries(t *testing.T) {
	for _, test := range []struct {
		name       string
		current    Count
		additional uint64
		limit      Count
		want       Count
		invalid    bool
	}{
		{name: "exact maximum", current: math.MaxUint32 - 1, additional: 1,
			limit: math.MaxUint32, want: math.MaxUint32},
		{name: "overflow", current: math.MaxUint32, additional: 1,
			limit: math.MaxUint32, invalid: true},
		{name: "wide addition", additional: math.MaxUint64, limit: math.MaxUint32, invalid: true},
		{name: "invalid current", current: 2, limit: 1, invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			actual, err := validationCount(test.current, test.additional, test.limit)
			if test.invalid {
				assert.ErrorIs(t, err, ErrStorage)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, actual)
		})
	}
}

func TestValidationChunkHelperBoundaries(t *testing.T) {
	storage, _ := newTestStore(t)
	key := encodeID(ID{Sequence: 1})
	for _, length := range []int{0, 1, validationChunkBytes - 1, validationChunkBytes,
		validationChunkBytes + 1, 2*validationChunkBytes + 7,
		validationMaxChunks*validationChunkBytes + 1} {
		data := make([]byte, length)
		for i := range data {
			data[i] = byte(i % 251) // A prime period makes every chunk differ.
		}
		digest := sha256.New()
		_, err := storage.conn.ExecContext(t.Context(), "CREATE TEMP TABLE chunk_source(value BLOB)")
		require.NoError(t, err)
		_, err = storage.conn.ExecContext(t.Context(), "INSERT INTO chunk_source VALUES(?)", data)
		require.NoError(t, err)
		observer := &chunkTestObserver{}
		err = storage.hashPayloadColumnObserved(
			t.Context(),
			key[:],
			"SELECT substr(value,?,?) FROM chunk_source WHERE ? IS NOT NULL",
			length,
			digest,
			observer,
		)
		require.NoError(t, err)
		assert.LessOrEqual(t, len(observer.observations), 16, "length %d", length)
		expected := sha256.Sum256(data)
		assert.Equal(t, expected[:], digest.Sum(nil), "length %d", length)
		_, err = storage.conn.ExecContext(t.Context(), "DROP TABLE chunk_source")
		require.NoError(t, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := storage.hashPayloadColumnObserved(ctx, key[:], payloadChunkQuery, 1, sha256.New(), nil)
	assert.ErrorIs(t, err, context.Canceled)
	err = storage.hashPayloadColumnObserved(
		t.Context(),
		key[:],
		payloadChunkQuery,
		1,
		sha256.New(),
		nil,
	)
	assert.Error(t, err)
}

func TestValidationLargestRecord(t *testing.T) {
	config := testConfig(t)
	directory := filepath.Join(t.TempDir(), "queue")
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	entry := Entry{ID: ID{Sequence: 1}, Codec: strings.Repeat("c", int(config.Policy.MaxCodec)),
		Payload: bytes.Repeat([]byte{0x35}, int(config.Policy.MaxPayload))}
	result, err := queue.SubmitBatch(t.Context(), []Entry{entry})
	require.NoError(t, err)
	assert.Equal(t, Applied, result.Decision)
	require.NoError(t, queue.Close(t.Context()))
	inspection, err := Inspect(t.Context(), directory, []ID{entry.ID})
	require.NoError(t, err)
	assert.Equal(t, Count(1), inspection.Store.Counts.PendingItems)
}

func TestValidationBootstrapDoesNotSetCap(t *testing.T) {
	directory := offlineFixture(t, testConfig(t))
	path := filepath.Join(directory, "queue.sqlite3")
	storage, err := openStoreConnection(t.Context(), path, openReadWrite)
	require.NoError(t, err)
	defer func() { assert.NoError(t, storage.close()) }()
	capWrites := 0
	require.NoError(t, storage.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		require.True(t, ok)
		connection.RegisterAuthorizer(func(action int, name, value, _ string) int {
			if action == sqlite3.SQLITE_PRAGMA && name == "max_page_count" && value != "" {
				capWrites++
			}
			return sqlite3.SQLITE_OK
		})
		return nil
	}))
	require.NoError(t, storage.bootstrap(t.Context(), false, SQLiteConfig{Cache: 8 << 20}))
	assert.Zero(t, capWrites)
	settings, err := storage.readSettings(t.Context())
	require.NoError(t, err)
	assert.Equal(t, int64(-8192), settings.CacheSize)
	assert.Zero(t, settings.MmapSize)
	assert.Equal(t, int64(2), settings.Synchronous)
}

func TestValidationMismatchBeforePhysicalCap(t *testing.T) {
	config := testConfig(t)
	directory := offlineFixture(t, config)
	path := filepath.Join(directory, "queue.sqlite3")
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	config.Policy.DatabaseLimit /= 2
	opened, err := startStore(t.Context(), directory, config)
	require.Nil(t, opened)
	assert.ErrorIs(t, err, ErrConfigMismatch)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, original, after)
}

func TestValidationRejectsOversizedMetadataAndBlobs(t *testing.T) {
	checkRejectedStatements(t, testConfig(t), []string{
		"UPDATE meta SET value=zeroblob(65536) WHERE key=5",
		"UPDATE meta SET value=x'ffffffffffffffff' WHERE key=10",
		"UPDATE meta SET value=CAST(zeroblob(65536) AS TEXT) WHERE key=2",
		"UPDATE producers SET retired_through=zeroblob(65536)",
		"UPDATE producers SET producer=zeroblob(65536) WHERE has_retirement=1",
		"UPDATE receipts SET id=zeroblob(65536)",
		"UPDATE receipts SET accept_order=zeroblob(65536)",
		"UPDATE receipts SET digest=zeroblob(65536)",
		"UPDATE receipts SET ack_token=zeroblob(65536)",
	})
}

func TestValidationRejectsBrokenAttemptRelations(t *testing.T) {
	const retired = "; UPDATE producers SET has_retirement=1,retired_through=x'0000000000000001'"
	const failure = "; INSERT INTO failures SELECT id,x'' FROM receipts"
	// Correct counts leave only the broken relation for validation to refuse.
	const noPending = "; UPDATE meta SET value=zeroblob(8) WHERE key IN (10,11)"
	const twoRetired = "; UPDATE meta SET value=x'0000000000000002' WHERE key=14"
	const twoMarkers = "; UPDATE meta SET value=x'0000000000000002' WHERE key=15"
	const makeAcknowledged = makeFinished + ",state=1,ack_token="
	const noMarkers = "; UPDATE meta SET value=zeroblob(8) WHERE key=15"
	checkRejectedStatements(t, largeConfig(t, Synchronized), []string{
		"UPDATE receipts SET state=4",
		"UPDATE receipts SET state=5",
		makeScheduled + ",started=1",
		makeScheduled + ",started=2",
		"UPDATE receipts SET state=6",
		"UPDATE receipts SET failed_attempts=zeroblob(65536)",
		"UPDATE receipts SET failed_attempts=NULL",
		"UPDATE receipts SET max_attempts=NULL",
		"UPDATE receipts SET failed_at=NULL",
		"UPDATE receipts SET started=NULL",
		"UPDATE receipts SET accepted_at='12345678'",
		"UPDATE receipts SET accepted_at=zeroblob(65536)",
		"UPDATE receipts SET accepted_at=x'8000000000000000'",
		"UPDATE receipts SET started=3",
		"UPDATE receipts SET state=3,state_at=x'0000000000000001'",
		"UPDATE receipts SET failed_attempts=x'00000001'",
		"UPDATE receipts SET failed_at=x'0000000000000001'",
		"UPDATE receipts SET state_at=zeroblob(8)",
		"UPDATE receipts SET state_at=zeroblob(7)",
		"UPDATE receipts SET state_at=x'8000000000000000'",
		"UPDATE receipts SET run_at='12345678'",
		"UPDATE receipts SET run_at=zeroblob(65536)",
		"UPDATE receipts SET run_at=zeroblob(8)",
		"UPDATE receipts SET run_at=x'8000000000000000'",
		"UPDATE receipts SET failed_attempts=x'ffffffff',failed_at=x'0000000000000001'",
		makeDead + ",started=1",
		makeDead + ",started=2",
		makeDead + ",ack_token=zeroblob(16)",
		makeDead + ",failed_at=x'8000000000000000'",
		makeScheduled + ",state_at=zeroblob(8)",
		makeDead + ",state_at=zeroblob(8)",
		makeScheduled + ",state_at=x'8000000000000000'",
		makeScheduled + retired + ",cleanup_needed=1" + twoRetired + twoMarkers,
		makeDropped + retired + ",cleanup_needed=0" + noPending + twoRetired + noMarkers,
		makeDropped + ",failed_attempts=zeroblob(4)" + noPending,
		makeDropped + ",max_attempts=zeroblob(4)" + noPending,
		makeDropped + ",failed_at=zeroblob(8)" + noPending,
		makeDropped + ",started=0" + noPending,
		makeDropped + ",started=2" + noPending,
		makeDropped + ",run_at=x'0000000000000001'" + noPending,
		makeDropped + failure + noPending,
		makeDropped + ",state_at=zeroblob(8)" + noPending,
		makeExpired + retired + ",cleanup_needed=0" + noPending + twoRetired + noMarkers,
		makeExpired + ",max_attempts=zeroblob(4)" + noPending,
		makeExpired + failure + noPending,
		makeExpired + ",started=2" + noPending,
		makeExpired + ",ack_token=zeroblob(16)" + noPending,
		makeAcknowledged + "zeroblob(56)" + noPending,
		makeAcknowledged + "x'00000000000000010000000000000001',started=2" + noPending,
		makeAcknowledged + "x'00000000000000000000000000000001'" + noPending,
		makeAcknowledged + "x'ffffffffffffffff0000000000000001'" + noPending,
		makeAcknowledged + "x'00000000000000010000000000000000'" + noPending,
		"INSERT INTO failures SELECT id,x'' FROM receipts",
		makeDead + "; INSERT INTO failures SELECT id,zeroblob(901) FROM receipts",
		"INSERT INTO failures VALUES(zeroblob(24),x'')",
	})
}

func TestStoresOfOtherReleasesAreRefusedUnchanged(t *testing.T) {
	statements := map[string]error{
		"ALTER TABLE receipts DROP COLUMN accepted_at": ErrUnsupported,
		"ALTER TABLE receipts ADD COLUMN later BLOB":   ErrUnsupported,
		"CREATE TABLE later(value BLOB)":               ErrUnsupported,
		"CREATE INDEX later ON receipts(accepted_at)":  ErrUnsupported,
	}
	// The schema accepts these states, and the counts match, so only the state is wrong.
	const noPending = "; UPDATE meta SET value=zeroblob(8) WHERE key IN (10,11)"
	for _, state := range []int{receiptBlocked + 1, 15} {
		statements[fmt.Sprintf("UPDATE receipts SET state=%d", state)] = ErrStorage
		statements[fmt.Sprintf("%s,state=%d%s", makeFinished, state, noPending)] = ErrStorage
	}
	for statement, want := range statements {
		t.Run(statement, func(t *testing.T) {
			directory, config := failedRecordFixture(t, statement)
			before := readFiles(t, directory)
			_, err := Open(t.Context(), directory, config)
			assert.ErrorIs(t, err, want)
			after := readFiles(t, directory)
			assert.Equal(t, before[databaseName], after[databaseName])
			assert.Empty(t, after[databaseName+"-wal"])
		})
	}
}

// withoutRunAt gives a store the layout of a development build from before the column.
const withoutRunAt = "ALTER TABLE receipts DROP CONSTRAINT run_at_shape; " +
	"ALTER TABLE receipts DROP COLUMN run_at"

func TestUnsupportedStoreInWALIsRefusedUnchanged(t *testing.T) {
	config := largeConfig(t, Synchronized)
	created := offlineFixture(t, config)
	request := resizeRequest(t, created)
	request.Next.MaxReceipts++
	original := readFiles(t, created)
	for statement, text := range map[string]string{
		"UPDATE meta SET value=x'0000000000000009' WHERE key=1":           "but this build supports 1",
		"UPDATE meta SET value=CAST('sqlite-wal-v2' AS BLOB) WHERE key=2": "delete its directory",
		withoutRunAt:                   "restore a backup",
		"DROP INDEX cleanup_producers": "restore a backup",
	} {
		t.Run(statement, func(t *testing.T) {
			directory := t.TempDir()
			writeFiles(t, directory, original)
			opened, err := openOffline(t.Context(), directory)
			require.NoError(t, err)
			_, err = opened.storage.conn.ExecContext(t.Context(), statement)
			require.NoError(t, err)
			files := readFiles(t, directory)
			require.NoError(t, opened.close())
			require.NotEmpty(t, files[databaseName+"-wal"])
			delete(files, databaseName+"-shm")
			directory = t.TempDir()
			writeFiles(t, directory, files)

			_, openErr := Open(t.Context(), directory, config)
			_, inspectErr := Inspect(t.Context(), directory, nil)
			_, maintainErr := Maintain(t.Context(), directory)
			_, resizeErr := Resize(t.Context(), directory, request)
			_, changeErr := ChangeDurability(t.Context(), directory, DurabilityRequest{Next: ProcessCrash})
			for _, err := range []error{openErr, inspectErr, maintainErr, resizeErr, changeErr} {
				assert.ErrorIs(t, err, ErrUnsupported)
				assert.ErrorContains(t, err, text)
			}
			after := readFiles(t, directory)
			delete(after, databaseName+"-shm")
			assert.Equal(t, files, after)
		})
	}
}

func checkRejectedStatements(t *testing.T, config Config, statements []string) {
	t.Helper()
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			directory := offlineFixture(t, config)
			opened, err := openOffline(t.Context(), directory)
			require.NoError(t, err)
			_, err = opened.storage.conn.ExecContext(t.Context(), "PRAGMA ignore_check_constraints=ON")
			require.NoError(t, err)
			_, err = opened.storage.conn.ExecContext(t.Context(), statement)
			require.NoError(t, err)
			// Call logical/metadata readers directly to exercise bounded projections even
			// when the integrity check would reject the malformed row first.
			metadata, err := opened.storage.readMetadata(t.Context())
			if err == nil {
				_, _, err = opened.storage.validateLogicalState(t.Context(), metadata)
			}
			require.ErrorIs(t, err, ErrStorage)
			assert.NotContains(t, err.Error(), "stored counts", "a more specific rule must refuse it")
			require.NoError(t, opened.close())
		})
	}
}

func TestValidationQueryPlans(t *testing.T) {
	directory := offlineFixture(t, testConfig(t))
	opened, err := openOffline(t.Context(), directory)
	require.NoError(t, err)
	defer func() { assert.NoError(t, opened.close()) }()
	for _, test := range []struct {
		query, want string
	}{
		{validationProducersQuery, "SCAN producers"},
		{validationReceiptsQuery, "SCAN receipts"},
		{validationReceiptsQuery, "SEARCH failures USING PRIMARY KEY"},
	} {
		rows, err := opened.storage.conn.QueryContext(
			t.Context(),
			"EXPLAIN QUERY PLAN "+test.query,
		)
		require.NoError(t, err)
		var plan strings.Builder
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			plan.WriteString(detail + "\n")
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		t.Log(plan.String())
		assert.Contains(t, plan.String(), test.want)
		assert.NotContains(t, plan.String(), "TEMP B-TREE")
	}
}

func TestValidationCancellationDuringChunk(t *testing.T) {
	storage, _ := newTestStore(t)
	_, err := storage.conn.ExecContext(
		t.Context(),
		"CREATE TEMP TABLE chunk_source(value BLOB)",
	)
	require.NoError(t, err)
	_, err = storage.conn.ExecContext(
		t.Context(),
		"INSERT INTO chunk_source VALUES(zeroblob(?))",
		2*validationChunkBytes+1,
	)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reads := 0
	require.NoError(t, storage.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		require.True(t, ok)
		connection.RegisterAuthorizer(func(action int, name, _, _ string) int {
			if action == sqlite3.SQLITE_READ && name == "chunk_source" {
				reads++
				cancel()
			}
			return sqlite3.SQLITE_OK
		})
		return nil
	}))
	digest := sha256.New()
	err = storage.hashPayloadColumnObserved(
		ctx,
		[]byte{1},
		"SELECT substr(value,?,?) FROM chunk_source WHERE ? IS NOT NULL",
		2*validationChunkBytes+1,
		digest,
		nil,
	)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, reads)
	expected := sha256.Sum256(nil)
	assert.Equal(t, expected[:], digest.Sum(nil))
}
