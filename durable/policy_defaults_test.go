package durable

import (
	"math"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var defaultPolicy = Policy{
	MaxPayload: 64 << 10, MaxCodec: 64,
	MaxPendingItems: 100_000, MaxPendingPayload: 1 << 30,
	MaxReceipts: 5_000_000, MaxProducers: 1024, DatabaseLimit: 8 << 30,
}

func openedPolicy(t *testing.T, directory string, config Config) Policy {
	t.Helper()
	queue, err := Open(t.Context(), directory, config)
	require.NoError(t, err)
	assert.Equal(t, queue.Snapshot().Store.Policy, queue.config.Policy)
	runtime, err := DefaultRuntime(queue.config.Policy)
	require.NoError(t, err)
	runtime, err = runtime.withInternalSettings(queue.config.Policy)
	require.NoError(t, err)
	assert.Equal(t, runtime, queue.config.Runtime)
	require.NoError(t, queue.Close(t.Context()))
	return queue.config.Policy
}

func TestZeroPolicyFieldsOfNewStore(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ given, want Policy }{
		"zero": {Policy{}, defaultPolicy},
		"partial": {
			Policy{MaxPayload: 1 << 20, MaxProducers: 7},
			Policy{MaxPayload: 1 << 20, MaxProducers: 7}.withZerosFrom(defaultPolicy),
		},
		"raised defaults": {
			Policy{MaxPendingItems: 6_000_000, MaxPendingPayload: 20<<30 + 1},
			Policy{
				MaxPendingItems: 6_000_000, MaxPendingPayload: 20<<30 + 1,
				MaxReceipts: 6_000_000, DatabaseLimit: 27<<30 + 4096,
			}.withZerosFrom(defaultPolicy),
		},
		"many receipts": {
			Policy{MaxReceipts: 100_000_000},
			Policy{MaxReceipts: 100_000_000, DatabaseLimit: 26_673_741_824}.withZerosFrom(defaultPolicy),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := filepath.Join(t.TempDir(), "queue")
			for range 2 {
				assert.Equal(t, tc.want, openedPolicy(t, directory, Config{Policy: tc.given}))
			}
		})
	}
}

func TestDeliveriesFitTheStoredPolicy(t *testing.T) {
	t.Parallel()
	stored := Policy{MaxPayload: 16 << 20}
	directory := filepath.Join(t.TempDir(), "queue")
	_, err := Open(t.Context(), directory, Config{Policy: stored, Deliveries: 16})
	require.ErrorIs(t, err, ErrInvalidInput)
	assert.ErrorContains(t, err, "above 536870912")
	assert.NoDirExists(t, directory)

	openedPolicy(t, directory, Config{Policy: stored})
	record, err := deliveryCharge(stored.MaxPayload, defaultPolicy.MaxCodec)
	require.NoError(t, err)
	for deliveries, want := range map[int]Bytes{1: record, 15: 15 * record} {
		queue, err := Open(t.Context(), directory, Config{Deliveries: deliveries})
		require.NoError(t, err)
		assert.Equal(t, want, queue.Snapshot().Delivery.RetainedLimit)
		require.NoError(t, queue.Close(t.Context()))
	}
	runtime, err := DefaultRuntime(stored)
	require.NoError(t, err)
	for _, config := range []Config{
		{Deliveries: 16}, {Deliveries: 1, Runtime: runtime}, {Deliveries: -1},
		{Deliveries: math.MinInt}, {Deliveries: 1<<30 + 1}, {Deliveries: math.MaxInt - math.MaxUint32},
	} {
		_, err = Open(t.Context(), directory, config)
		assert.ErrorIs(t, err, ErrInvalidInput, "%d deliveries", config.Deliveries)
	}
}

func TestDefaultRuntimeOfALargerPolicyHasNoHiddenEffect(t *testing.T) {
	t.Parallel()
	const largePayload = 4 << 20
	larger, err := DefaultRuntime(Policy{MaxPayload: largePayload})
	require.NoError(t, err)
	for name, clearFields := range map[string]func(*RuntimeConfig){
		"unchanged": func(*RuntimeConfig) {},
		"zeroed": func(runtime *RuntimeConfig) {
			runtime.Ordinary, runtime.Progress = CommandBudget{}, CommandBudget{}
			runtime.Batches, runtime.Group = BatchLimits{}, GroupConfig{}
			runtime.SQLite = SQLiteConfig{}
			runtime.Delivery.Items, runtime.Delivery.Retained = 0, 0
			runtime.Delivery.ReceiveItems = 0
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			given := larger
			clearFields(&given)
			directory := filepath.Join(t.TempDir(), "queue")
			queue, err := Open(t.Context(), directory, Config{Runtime: given})
			require.NoError(t, err)
			settings := queue.config.Runtime
			assert.Equal(t, maintenanceConfig{256, 64 << 10, 8}, settings.maintenance)
			assert.Equal(t, Count(256), settings.Delivery.scanRows)
			assert.Less(t, settings.Delivery.readScratch, Bytes(largePayload))
			require.NoError(t, queue.Close(t.Context()))
		})
	}
}

func TestZeroPolicyFieldsKeepStoredValues(t *testing.T) {
	t.Parallel()
	stored := largePolicy()
	directory := filepath.Join(t.TempDir(), "queue")
	openedPolicy(t, directory, Config{Policy: stored})
	for _, given := range []Policy{{}, {MaxPayload: stored.MaxPayload}, stored} {
		assert.Equal(t, stored, openedPolicy(t, directory, Config{Policy: given}))
	}

	before := readFiles(t, directory)
	_, err := Open(t.Context(), directory, Config{Policy: Policy{MaxProducers: 1}})
	assert.ErrorIs(t, err, ErrConfigMismatch)
	assert.ErrorContains(t, err, "MaxProducers (stored")
	assert.NotContains(t, err.Error(), "MaxPayload")
	// These settings fit the smallest payload, but not the stored one.
	small, err := DefaultRuntime(Policy{MaxPayload: 1})
	require.NoError(t, err)
	_, err = Open(t.Context(), directory, Config{Runtime: small})
	assert.ErrorIs(t, err, ErrInvalidInput)
	after := readFiles(t, directory)
	for _, name := range []string{databaseName, "LOCK"} {
		assert.Equal(t, before[name], after[name])
	}
}

func TestInvalidPolicyIsRefusedBeforeCreation(t *testing.T) {
	t.Parallel()
	impossible := map[string]Policy{
		"payload":  {MaxPayload: 2, MaxPendingPayload: 1},
		"receipts": {MaxPendingItems: 2, MaxReceipts: 1},
		"database": {DatabaseLimit: 1},
	}
	for name, policy := range impossible {
		directory := filepath.Join(t.TempDir(), "queue")
		_, err := Open(t.Context(), directory, Config{Policy: policy})
		assert.ErrorIs(t, err, ErrInvalidInput, name)
		assert.NoDirExists(t, directory, name)
	}
	// An existing store could hold the rest of these, but a new one has no fitting defaults.
	for text, policy := range map[string]Policy{
		"default MaxPendingItems: Policy.MaxReceipts of 1000 is below the MaxPendingItems of 100000": {
			MaxReceipts: 1000,
		},
		"default MaxPayload: Policy.MaxPendingPayload of 9 is below the MaxPayload of 65536": {
			MaxPendingPayload: 9,
		},
	} {
		directory := filepath.Join(t.TempDir(), "queue")
		_, err := Open(t.Context(), directory, Config{Policy: policy})
		assert.ErrorIs(t, err, ErrInvalidInput)
		assert.ErrorContains(t, err, text)
		assert.Empty(t, readFiles(t, directory))
	}
}
