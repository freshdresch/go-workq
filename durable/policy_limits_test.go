package durable

import (
	"math"
	"testing"

	"github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func v2Policy() Policy {
	return Policy{Format: FormatV2, MaxPayload: 128 << 10, MaxCodec: 128 << 10,
		MaxPendingItems: 10000, MaxPendingPayload: 64 << 20, MaxReceipts: 20000,
		MaxProducers: 512, DatabaseLimit: 2 << 30}
}

func TestPolicyV2Boundaries(t *testing.T) {
	for _, test := range []struct {
		name    string
		change  func(*Policy)
		invalid bool
	}{
		{"expanded", func(*Policy) {}, false},
		{"counts", func(policy *Policy) {
			policy.MaxPendingItems = math.MaxUint32
			policy.MaxReceipts = math.MaxUint32
			policy.MaxProducers = math.MaxUint32
			policy.MaxPendingPayload = math.MaxUint64
		}, false},
		{"last page", func(policy *Policy) {
			policy.DatabaseLimit = sqliteMaxPages * pageSize
		}, false},
		{"extra page", func(policy *Policy) {
			policy.DatabaseLimit = (sqliteMaxPages + 1) * pageSize
		}, true},
		{"unaligned", func(policy *Policy) { policy.DatabaseLimit++ }, true},
		{"zero payload", func(policy *Policy) { policy.MaxPayload = 0 }, true},
		{"empty codec", func(policy *Policy) { policy.MaxCodec = 0 }, false},
		{"zero count", func(policy *Policy) { policy.MaxProducers = 0 }, true},
		{"receipt relation", func(policy *Policy) { policy.MaxReceipts = 1 }, true},
		{"payload relation", func(policy *Policy) { policy.MaxPendingPayload = 1 }, true},
		{"row boundary", func(policy *Policy) {
			policy.MaxPayload = sqliteMaxLength - payloadRowOverhead - policy.MaxCodec
			policy.MaxPendingPayload = policy.MaxPayload
		}, false},
		{"row over", func(policy *Policy) {
			policy.MaxPayload = sqliteMaxLength - payloadRowOverhead - policy.MaxCodec + 1
			policy.MaxPendingPayload = policy.MaxPayload
		}, true},
		{"row overflow", func(policy *Policy) {
			policy.MaxPayload = math.MaxUint64
			policy.MaxPendingPayload = math.MaxUint64
		}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			policy := v2Policy()
			test.change(&policy)
			err := validatePolicy(policy)
			if test.invalid {
				assert.ErrorIs(t, err, ErrInvalidInput)
				runtime, err := defaultRuntime(policy, 0)
				assert.ErrorIs(t, err, ErrInvalidInput)
				assert.Zero(t, runtime)
				return
			}
			require.NoError(t, err)
			encoded := encodePolicy(policy)
			decoded, err := decodePolicy(policy.Format, encoded[:])
			require.NoError(t, err)
			assert.Equal(t, policy, decoded)
			runtime, err := DefaultRuntime(policy)
			require.NoError(t, err)
			assert.NoError(t, validateConfig(Config{Policy: policy, Runtime: runtime}))
		})
	}
}

func TestPolicyV1KeepsDurableCeilings(t *testing.T) {
	for _, change := range []func(*Policy){
		func(policy *Policy) { policy.MaxPayload++ },
		func(policy *Policy) { policy.MaxCodec++ },
		func(policy *Policy) { policy.MaxPendingItems++ },
		func(policy *Policy) { policy.MaxPendingPayload++ },
		func(policy *Policy) { policy.MaxReceipts++ },
		func(policy *Policy) { policy.MaxProducers++ },
		func(policy *Policy) { policy.DatabaseLimit += pageSize },
	} {
		policy := testPolicy()
		change(&policy)
		assert.ErrorIs(t, validatePolicy(policy), ErrInvalidInput)
		policy.Format = FormatV2
		assert.NoError(t, validatePolicy(policy))
	}
}

func TestPolicyEffectiveBackendLength(t *testing.T) {
	storage, _ := newTestStore(t)
	policy := v2Policy()
	policy.MaxCodec = 65
	policy.MaxPayload = 4096 - payloadRowOverhead - policy.MaxCodec
	require.NoError(t, storage.conn.Raw(func(raw any) error {
		connection, ok := raw.(*sqlite3.SQLiteConn)
		require.True(t, ok)
		connection.SetLimit(sqlite3.SQLITE_LIMIT_LENGTH, 4096)
		assert.Equal(t, 4096, connection.GetLimit(sqlite3.SQLITE_LIMIT_LENGTH))
		return nil
	}))
	require.NoError(t, storage.validateBackendRowLimit(policy))
	policy.MaxPayload++
	assert.ErrorIs(t, storage.validateBackendRowLimit(policy), ErrUnsupported)
}

func TestPolicyDefaultRuntimePreservesCountsAndTuning(t *testing.T) {
	original, err := DefaultRuntime(testPolicy())
	require.NoError(t, err)
	small := testPolicy()
	small.Format = FormatV2
	same, err := DefaultRuntime(small)
	require.NoError(t, err)
	assert.Equal(t, original, same)
	policy := v2Policy()
	policy.MaxPayload = 32 << 20
	policy.MaxCodec = 8 << 20
	larger, err := DefaultRuntime(policy)
	require.NoError(t, err)
	assert.Equal(t, original.SQLite, larger.SQLite)
	assert.Equal(t, original.Progress, larger.Progress)
	assert.Equal(t, original.Maintenance, larger.Maintenance)
	assert.Equal(t, original.Batches.SubmitItems, larger.Batches.SubmitItems)
	assert.Equal(t, original.Delivery.Items, larger.Delivery.Items)
	assert.Equal(t, original.Ordinary.Commands, larger.Ordinary.Commands)
	assert.Greater(t, larger.Batches.SubmitEncoded, original.Batches.SubmitEncoded)
	assert.Greater(t, larger.Ordinary.Retained, original.Ordinary.Retained)
	assert.Greater(t, larger.Delivery.ReadScratch, original.Delivery.ReadScratch)
	assert.Greater(t, larger.Delivery.Retained, original.Delivery.Retained)
}
