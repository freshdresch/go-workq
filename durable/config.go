package durable

import (
	"fmt"
	"math"
	"time"
	"unsafe"
)

const (
	sqliteMaxLength      Bytes = 1_000_000_000
	sqliteMaxPages       Bytes = 4_294_967_294
	payloadRowOverhead   Bytes = 128
	pageSize             Bytes = 4096
	maxPayload           Bytes = 16 << 10
	maxCodec             Bytes = 64
	walEnvelopeBytes     Bytes = 64 << 20
	maxCheckpointTrigger Bytes = 16 << 20
)

// DefaultRuntime returns valid runtime budgets without allocating policy-sized storage. You need it
// only to change some of them, because Open uses the same ones if Config.Runtime is zero.
// It preserves default counts and raises byte budgets only as required by record limits.
// Large records can cross the default WAL refusal threshold after commitment.
// It only computes sizes and does not check that the machine has the memory or the disk.
func DefaultRuntime(policy Policy) (RuntimeConfig, error) {
	if err := validatePolicy(policy); err != nil {
		return RuntimeConfig{}, err
	}
	runtime := RuntimeConfig{
		Ordinary: CommandBudget{Commands: 64, Retained: 8 << 20},
		Progress: CommandBudget{Commands: 64, Retained: 256 << 10},
		Batches: BatchLimits{
			SubmitItems: 256, SubmitEncoded: 2 << 20, AckItems: 256, LookupItems: 256,
		},
		Group: GroupConfig{Commands: 64, Operations: 256, Encoded: 2 << 20},
		Delivery: DeliveryConfig{
			Items: 256, Retained: 4 << 20, ReceiveItems: 32,
			ScanRows: 256, ReadScratch: 32 << 10,
		},
		Maintenance: MaintenanceConfig{
			CleanupRows: 256, CleanupEncoded: 64 << 10, MaxCommandTurns: 8,
		},
		SQLite: SQLiteConfig{
			Cache: 64 << 20, Mmap: 256 << 20, CheckpointTrigger: maxCheckpointTrigger,
			CheckpointInterval: time.Second, BusyTimeout: 5 * time.Second,
			WALRefusal: walEnvelopeBytes,
		},
	}
	runtime.Batches.SubmitEncoded = max(
		runtime.Batches.SubmitEncoded,
		88+policy.MaxPayload+policy.MaxCodec,
	)
	submit, err := maximumSubmitCharge(policy, runtime.Batches)
	if err != nil {
		return RuntimeConfig{}, err
	}
	lookup, err := lookupCharge(Bytes(runtime.Batches.LookupItems))
	if err != nil {
		return RuntimeConfig{}, err
	}
	delivery, err := deliveryCharge(policy.MaxPayload, policy.MaxCodec)
	if err != nil {
		return RuntimeConfig{}, err
	}
	scratch, err := deliveryScratchCharge(policy.MaxPayload, policy.MaxCodec)
	if err != nil {
		return RuntimeConfig{}, err
	}
	runtime.Ordinary.Retained = max(runtime.Ordinary.Retained, submit, lookup)
	runtime.Group.Encoded = max(runtime.Group.Encoded, runtime.Batches.SubmitEncoded)
	runtime.Delivery.Retained = max(runtime.Delivery.Retained, delivery)
	runtime.Delivery.ReadScratch = max(runtime.Delivery.ReadScratch, scratch)
	if err := validateConfig(Config{Policy: policy, Runtime: runtime}); err != nil {
		return RuntimeConfig{}, err
	}
	return runtime, nil
}

func validateFormat(format Format) error {
	if format != FormatV1 && format != FormatV2 {
		return fmt.Errorf("format %q: %w", format, ErrUnsupported)
	}
	return nil
}

func validatePolicy(policy Policy) error {
	if err := validateFormat(policy.Format); err != nil {
		return err
	}
	if policy.Format == FormatV2 {
		return validatePolicyV2(policy)
	}
	valid := policy.MaxPayload > 0 && policy.MaxPayload <= maxPayload &&
		policy.MaxCodec <= maxCodec &&
		policy.MaxPendingItems > 0 && policy.MaxPendingItems <= 4096 &&
		policy.MaxPendingPayload >= policy.MaxPayload && policy.MaxPendingPayload <= 16<<20 &&
		policy.MaxReceipts >= policy.MaxPendingItems && policy.MaxReceipts <= 16384 &&
		policy.MaxProducers > 0 && policy.MaxProducers <= 256 &&
		policy.DatabaseLimit > 0 && policy.DatabaseLimit <= 1<<30 &&
		policy.DatabaseLimit%pageSize == 0
	if !valid {
		return fmt.Errorf("durable limits: %w", ErrInvalidInput)
	}
	return nil
}

func validatePolicyV2(policy Policy) error {
	valid := policy.MaxPayload > 0 && policy.MaxPendingItems > 0 &&
		policy.MaxPendingPayload >= policy.MaxPayload &&
		policy.MaxReceipts >= policy.MaxPendingItems && policy.MaxProducers > 0 &&
		policy.DatabaseLimit > 0 && policy.DatabaseLimit%pageSize == 0 &&
		policy.DatabaseLimit/pageSize <= sqliteMaxPages
	if !valid {
		return fmt.Errorf("durable limits: %w", ErrInvalidInput)
	}
	row, err := payloadRowLimit(policy)
	if err != nil {
		return err
	}
	if row > sqliteMaxLength {
		return fmt.Errorf("SQLite record length: %w", ErrInvalidInput)
	}
	_, err = allocationCharge(row)
	return err
}

func payloadRowLimit(policy Policy) (Bytes, error) {
	record, err := checkedAdd(policy.MaxPayload, policy.MaxCodec)
	if err != nil {
		return 0, err
	}
	// Both payload tables store the same four-column record, which needs at most 41
	// structural bytes. The v2 rowid is outside the record.
	// Keep conservative room for SQLite's serial types and integer encodings.
	return checkedAdd(record, payloadRowOverhead)
}

func validateConfig(config Config) error {
	if err := validatePolicy(config.Policy); err != nil {
		return err
	}
	if config.Durability > ProcessCrash {
		return fmt.Errorf("durability %d: %w", config.Durability, ErrInvalidInput)
	}
	retry := config.Retry
	retries := retry.MaxAttempts != 0 || retry.Policy != nil || retry.DeadRetention != 0
	if retries && config.Policy.Format != FormatV2 {
		return fmt.Errorf("retries on %s: %w", config.Policy.Format, ErrInvalidInput)
	}
	if retry.DeadRetention > 0 && retry.DeadRetention < minimumRetention {
		return fmt.Errorf("dead retention %v: %w", retry.DeadRetention, ErrInvalidInput)
	}
	retention := config.ReceiptRetention
	if retention != 0 && config.Policy.Format != FormatV2 {
		return fmt.Errorf("receipt retention on %s: %w", config.Policy.Format, ErrInvalidInput)
	}
	if config.PauseRetention && config.Policy.Format != FormatV2 {
		return fmt.Errorf("retention pause on %s: %w", config.Policy.Format, ErrInvalidInput)
	}
	if retention > 0 && retention < minimumRetention {
		return fmt.Errorf("receipt retention %v: %w", retention, ErrInvalidInput)
	}
	runtime := config.Runtime
	counts := []Count{
		runtime.Ordinary.Commands, runtime.Progress.Commands,
		runtime.Batches.SubmitItems, runtime.Batches.AckItems, runtime.Batches.LookupItems,
		runtime.Group.Commands, runtime.Group.Operations, runtime.Delivery.Items,
		runtime.Delivery.ReceiveItems, runtime.Delivery.ScanRows,
		runtime.Maintenance.CleanupRows, runtime.Maintenance.MaxCommandTurns,
	}
	for _, count := range counts {
		if count == 0 {
			return fmt.Errorf(
				"a count in Config.Runtime is zero, start from DefaultRuntime: %w", ErrInvalidInput,
			)
		}
		if _, err := allocationLength(Bytes(count)); err != nil {
			return err
		}
	}
	byteLimits := []Bytes{
		runtime.Ordinary.Retained, runtime.Progress.Retained, runtime.Batches.SubmitEncoded,
		runtime.Group.Encoded, runtime.Delivery.Retained, runtime.Delivery.ReadScratch,
		runtime.Maintenance.CleanupEncoded,
	}
	for _, limit := range byteLimits {
		if limit == 0 {
			return fmt.Errorf(
				"a byte limit in Config.Runtime is zero, start from DefaultRuntime: %w",
				ErrInvalidInput,
			)
		}
	}
	if _, err := runtimeWorkingCharge(runtime); err != nil {
		return err
	}
	// Both formats bound record bytes below 1e9 and batch counts to uint32.
	record := config.Policy.MaxPayload + config.Policy.MaxCodec
	maximumSubmit := min(
		runtime.Batches.SubmitEncoded,
		Bytes(runtime.Batches.SubmitItems)*(88+record),
	)
	submitRetained, err := maximumSubmitCharge(config.Policy, runtime.Batches)
	if err != nil {
		return err
	}
	lookupRetained, err := lookupCharge(Bytes(runtime.Batches.LookupItems))
	if err != nil {
		return err
	}
	ackRetained, err := ackCharge(Bytes(runtime.Batches.AckItems))
	if err != nil {
		return err
	}
	deliveryRetained, err := deliveryCharge(config.Policy.MaxPayload, config.Policy.MaxCodec)
	if err != nil {
		return err
	}
	deliveryScratch, err := deliveryScratchCharge(config.Policy.MaxPayload, config.Policy.MaxCodec)
	if err != nil {
		return err
	}
	valid := runtime.Batches.SubmitEncoded >= 88+record &&
		runtime.Delivery.Retained >= deliveryRetained &&
		runtime.Delivery.ReadScratch >= deliveryScratch &&
		runtime.Ordinary.Retained >= submitRetained &&
		runtime.Ordinary.Retained >= lookupRetained &&
		runtime.Progress.Retained >= ackRetained &&
		runtime.Group.Operations >= max(runtime.Batches.SubmitItems, runtime.Batches.AckItems) &&
		runtime.Group.Encoded >= maximumSubmit &&
		runtime.Group.Encoded >= 56*Bytes(runtime.Batches.AckItems) &&
		runtime.Group.Encoded >= 24 &&
		runtime.Delivery.ReceiveItems <= runtime.Delivery.Items &&
		runtime.Maintenance.CleanupEncoded >= 24+32+1+8+56+26
	if !valid {
		return fmt.Errorf("runtime budget relation: %w", ErrInvalidInput)
	}
	sqlite := runtime.SQLite
	validSQLite := sqlite.Cache/1024 > 0 && sqlite.Cache/1024 <= math.MaxInt32 &&
		sqlite.Mmap <= math.MaxInt64 && sqlite.CheckpointTrigger > 0 &&
		sqlite.CheckpointTrigger < sqlite.WALRefusal && sqlite.WALRefusal <= math.MaxInt64 &&
		sqlite.CheckpointInterval > 0 && sqlite.BusyTimeout >= 0 &&
		sqlite.BusyTimeout/time.Millisecond <= math.MaxInt32 && runtime.Group.MaxDelay >= 0
	if !validSQLite {
		return fmt.Errorf("SQLite tuning: %w", ErrInvalidInput)
	}
	return nil
}

// normalizeConfig fills in the runtime settings whose zero value means a default.
func normalizeConfig(config Config) (Config, error) {
	if config.Runtime == (RuntimeConfig{}) {
		runtime, err := DefaultRuntime(config.Policy)
		if err != nil {
			return Config{}, err
		}
		config.Runtime = runtime
	}
	if config.Runtime.SQLite.WALRefusal == 0 {
		config.Runtime.SQLite.WALRefusal = walEnvelopeBytes
	}
	return config, nil
}

func deliveryRingCapacity(items Count) (int, error) {
	// The frontier ring accepts powers of two through 2^30.
	if items == 0 || items > 1<<30 {
		return 0, ErrInvalidInput
	}
	capacity := Bytes(1)
	for capacity < Bytes(items) {
		capacity *= 2
	}
	return allocationLength(capacity)
}

// runtimeWorkingCharge covers configuration-sized arrays, including the rounded ring.
// Caller-owned results, diagnostics, and SQLite native memory remain separate.
func runtimeWorkingCharge(runtime RuntimeConfig) (Bytes, error) {
	capacity, err := deliveryRingCapacity(runtime.Delivery.Items)
	if err != nil {
		return 0, err
	}
	arrays := []struct{ count, size Bytes }{
		{Bytes(runtime.Ordinary.Commands), Bytes(unsafe.Sizeof(command{}))},
		{Bytes(runtime.Progress.Commands), Bytes(unsafe.Sizeof(command{}))},
		{Bytes(runtime.Delivery.Items), Bytes(unsafe.Sizeof(claim{}))},
		{Bytes(runtime.Delivery.Items), Bytes(unsafe.Sizeof(scanPosition{}))},
		{Bytes(capacity), Bytes(unsafe.Sizeof(int(0)))},
		{Bytes(capacity), 8}, {Bytes(capacity), 8},
		{Bytes(runtime.Group.Commands), Bytes(unsafe.Sizeof(groupedCommand{}))},
	}
	var working Bytes
	for _, array := range arrays {
		size, err := checkedMultiply(array.count, array.size)
		if err != nil {
			return 0, err
		}
		charge, err := allocationCharge(size)
		if err != nil {
			return 0, err
		}
		working, err = checkedAdd(working, charge)
		if err != nil {
			return 0, err
		}
	}
	// Check public-batch arrays even where their reservation has a separate formula.
	batches := []struct{ count, size Bytes }{
		{Bytes(runtime.Batches.SubmitItems), Bytes(unsafe.Sizeof(Entry{}))},
		{Bytes(runtime.Batches.SubmitItems), 1},
		{Bytes(runtime.Batches.SubmitItems), 16},
		{Bytes(runtime.Batches.AckItems), Bytes(unsafe.Sizeof(Token{}))},
		{Bytes(runtime.Batches.LookupItems), Bytes(unsafe.Sizeof(ID{}))},
		{Bytes(runtime.Batches.LookupItems), Bytes(unsafe.Sizeof(Status{}))},
		{Bytes(runtime.Delivery.ReceiveItems), Bytes(unsafe.Sizeof(Delivery{}))},
	}
	for _, array := range batches {
		size, err := checkedMultiply(array.count, array.size)
		if err != nil {
			return 0, err
		}
		if _, err := allocationCharge(size); err != nil {
			return 0, err
		}
	}
	total := working
	for _, budget := range []Bytes{runtime.Ordinary.Retained, runtime.Progress.Retained,
		runtime.Delivery.Retained, runtime.Delivery.ReadScratch} {
		total, err = checkedAdd(total, budget)
		if err != nil {
			return 0, err
		}
	}
	return working, nil
}
