package durable

import (
	"cmp"
	"fmt"
	"math"
	"slices"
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

const (
	defaultPendingPayload Bytes = 1 << 30
	// The default DatabaseLimit leaves this much for everything but payloads, or more if MaxReceipts
	// needs it. A receipt took about 176 bytes in a measurement.
	defaultOtherData    Bytes = 7 << 30
	defaultReceiptBytes Bytes = 256
)

// withZerosFrom returns p with each zero field taken from other.
func (p Policy) withZerosFrom(other Policy) Policy {
	return Policy{
		Format:            cmp.Or(p.Format, other.Format),
		MaxPayload:        cmp.Or(p.MaxPayload, other.MaxPayload),
		MaxCodec:          cmp.Or(p.MaxCodec, other.MaxCodec),
		MaxPendingItems:   cmp.Or(p.MaxPendingItems, other.MaxPendingItems),
		MaxPendingPayload: cmp.Or(p.MaxPendingPayload, other.MaxPendingPayload),
		MaxReceipts:       cmp.Or(p.MaxReceipts, other.MaxReceipts),
		MaxProducers:      cmp.Or(p.MaxProducers, other.MaxProducers),
		DatabaseLimit:     cmp.Or(p.DatabaseLimit, other.DatabaseLimit),
	}
}

// forNewStore fills the zero fields with defaults. sqlite-wal-v1 has none.
func (p Policy) forNewStore() Policy {
	if p.Format == FormatV1 {
		return p
	}
	receipts := cmp.Or(p.MaxReceipts, max(5_000_000, p.MaxPendingItems))
	return p.withZerosFrom(Policy{
		Format:            FormatV2,
		MaxPayload:        64 << 10,
		MaxCodec:          64,
		MaxPendingItems:   100_000,
		MaxPendingPayload: defaultPendingPayload,
		MaxReceipts:       receipts,
		MaxProducers:      1024,
		DatabaseLimit:     defaultDatabaseLimit(p.MaxPendingPayload, receipts),
	})
}

func defaultDatabaseLimit(pendingPayload Bytes, receipts Count) Bytes {
	largest := sqliteMaxPages * pageSize
	other := max(defaultOtherData, Bytes(receipts)*defaultReceiptBytes)
	payload := min(max(pendingPayload, defaultPendingPayload), largest-other)
	return (payload + other + pageSize - 1) / pageSize * pageSize
}

// newStoreError adds to err which default makes the policy of a new store invalid.
func (p Policy) newStoreError(err error) error {
	complete := p.forNewStore()
	switch {
	case p.Format == FormatV1 && p != p.loosest():
		return fmt.Errorf("new store of %s needs every field but MaxCodec: %w", p.Format, err)
	case p.MaxPendingItems == 0 && complete.MaxReceipts < complete.MaxPendingItems:
		return fmt.Errorf("new store with the default MaxPendingItems: %w", err)
	case p.MaxPayload == 0 && complete.MaxPendingPayload < complete.MaxPayload:
		return fmt.Errorf("new store with the default MaxPayload: %w", err)
	default:
		return fmt.Errorf("new store: %w", err)
	}
}

// loosest fills the zero fields so that only the fields that are set can make p invalid.
func (p Policy) loosest() Policy {
	return p.withZerosFrom(Policy{
		Format:            FormatV2,
		MaxPayload:        1,
		MaxPendingItems:   1,
		MaxPendingPayload: max(p.MaxPayload, 1),
		MaxReceipts:       max(p.MaxPendingItems, 1),
		MaxProducers:      1,
		DatabaseLimit:     pageSize,
	})
}

// DefaultRuntime returns valid runtime budgets without allocating policy-sized storage. You need it
// only to change some of them, because Open uses the same ones if Config.Runtime is zero.
// It preserves default counts and raises byte budgets only as required by record limits.
// Large records can cross the default WAL refusal threshold after commitment.
// It only computes sizes and does not check that the machine has the memory or the disk.
// A zero field of policy counts as the default of a new store. If a store holds a larger MaxPayload
// or MaxCodec, set that field.
func DefaultRuntime(policy Policy) (RuntimeConfig, error) {
	return defaultRuntime(policy.forNewStore(), 0)
}

// maxDeliveryRoom is the most that Open sets by itself for several records.
const maxDeliveryRoom Bytes = 512 << 20

func defaultRuntime(policy Policy, deliveries Count) (RuntimeConfig, error) {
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
	// Both formats bound the charge of a record far below the overflow of this product.
	room := Bytes(deliveries) * delivery
	if deliveries > 1 && room > maxDeliveryRoom {
		return RuntimeConfig{}, fmt.Errorf(
			"%d deliveries at once with a MaxPayload of %d can need %d bytes, above %d, "+
				"so allow fewer, or set Runtime with your own Delivery.Retained: %w",
			deliveries, policy.MaxPayload, room, maxDeliveryRoom, ErrInvalidInput,
		)
	}
	runtime.Delivery.Items = max(runtime.Delivery.Items, deliveries)
	runtime.Delivery.Retained = max(runtime.Delivery.Retained, delivery, room)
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
	if policy.MaxReceipts < policy.MaxPendingItems {
		return fmt.Errorf(
			"MaxReceipts of %d is below MaxPendingItems of %d: %w",
			policy.MaxReceipts, policy.MaxPendingItems, ErrInvalidInput,
		)
	}
	if policy.MaxPendingPayload < policy.MaxPayload {
		return fmt.Errorf(
			"MaxPendingPayload of %d is below MaxPayload of %d: %w",
			policy.MaxPendingPayload, policy.MaxPayload, ErrInvalidInput,
		)
	}
	if policy.Format == FormatV2 {
		return validatePolicyV2(policy)
	}
	valid := policy.MaxPayload > 0 && policy.MaxPayload <= maxPayload &&
		policy.MaxCodec <= maxCodec &&
		policy.MaxPendingItems > 0 && policy.MaxPendingItems <= 4096 &&
		policy.MaxPendingPayload <= 16<<20 && policy.MaxReceipts <= 16384 &&
		policy.MaxProducers > 0 && policy.MaxProducers <= 256 &&
		policy.DatabaseLimit > 0 && policy.DatabaseLimit <= 1<<30 &&
		policy.DatabaseLimit%pageSize == 0
	if !valid {
		return fmt.Errorf("durable limits: %w", ErrInvalidInput)
	}
	return nil
}

func validatePolicyV2(policy Policy) error {
	valid := policy.MaxPayload > 0 && policy.MaxPendingItems > 0 && policy.MaxProducers > 0 &&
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
	if len(config.Limits) > 0 && config.Policy.Format != FormatV2 {
		return fmt.Errorf("Config.Limits must be empty on %s: %w", config.Policy.Format, ErrInvalidInput)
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

// forPolicy returns the valid configuration of a session whose store holds policy. It fills in the
// runtime settings whose zero value means a default.
func (c Config) forPolicy(policy Policy) (Config, error) {
	c.Policy, c.Limits = policy, slices.Clone(c.Limits)
	if c.Deliveries != 0 && c.Runtime != (RuntimeConfig{}) {
		return Config{}, fmt.Errorf(
			"both Runtime and Deliveries, set Runtime.Delivery instead: %w", ErrInvalidInput,
		)
	}
	if c.Runtime == (RuntimeConfig{}) {
		runtime, err := defaultRuntime(policy, c.Deliveries)
		if err != nil {
			return Config{}, err
		}
		c.Runtime = runtime
	}
	if c.Runtime.SQLite.WALRefusal == 0 {
		c.Runtime.SQLite.WALRefusal = walEnvelopeBytes
	}
	if err := validateConfig(c); err != nil {
		return Config{}, err
	}
	return c, nil
}

// maxDeliveryItems keeps the index of each claim within a claimLink.
const maxDeliveryItems = 1 << 30

// runtimeWorkingCharge covers configuration-sized arrays.
// Caller-owned results, diagnostics, and SQLite native memory remain separate.
func runtimeWorkingCharge(runtime RuntimeConfig) (Bytes, error) {
	if runtime.Delivery.Items > maxDeliveryItems {
		return 0, ErrInvalidInput
	}
	arrays := []struct{ count, size Bytes }{
		{Bytes(runtime.Ordinary.Commands), Bytes(unsafe.Sizeof(command{}))},
		{Bytes(runtime.Progress.Commands), Bytes(unsafe.Sizeof(command{}))},
		{Bytes(runtime.Delivery.Items), Bytes(unsafe.Sizeof(claim{}))},
		// Each lane has a list of its own.
		{Bytes(runtime.Delivery.Items), Bytes(unsafe.Sizeof(scanPosition{}))},
		{Bytes(runtime.Delivery.Items), Bytes(unsafe.Sizeof(scanPosition{}))},
		{Bytes(runtime.Delivery.Items), Bytes(unsafe.Sizeof(scanPosition{}))},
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
		{Bytes(runtime.Batches.SubmitItems), Bytes(unsafe.Sizeof(entryRole(0)))},
		{Bytes(runtime.Batches.SubmitItems), Bytes(unsafe.Sizeof(limitNumber(0)))},
		{Bytes(runtime.Batches.SubmitItems), 16},
		{Bytes(runtime.Batches.SubmitItems), Bytes(unsafe.Sizeof(ExistingEntry{}))},
		{Bytes(runtime.Batches.SubmitItems), Bytes(unsafe.Sizeof(SkippedEntry{}))},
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
		sum, err := checkedAdd(total, budget)
		if err != nil {
			return 0, err
		}
		total = sum
	}
	return working, nil
}
