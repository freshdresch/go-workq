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
			"Policy.MaxReceipts of %d is below the MaxPendingItems of %d: %w",
			policy.MaxReceipts, policy.MaxPendingItems, ErrInvalidInput,
		)
	}
	if policy.MaxPendingPayload < policy.MaxPayload {
		return fmt.Errorf(
			"Policy.MaxPendingPayload of %d is below the MaxPayload of %d: %w",
			policy.MaxPendingPayload, policy.MaxPayload, ErrInvalidInput,
		)
	}
	if policy.Format == FormatV2 {
		return validatePolicyV2(policy)
	}
	return checkPolicyRanges(policy, []policyRange{
		{"Policy.MaxPayload", uint64(policy.MaxPayload), 1, uint64(maxPayload)},
		{"Policy.MaxCodec", uint64(policy.MaxCodec), 0, uint64(maxCodec)},
		{"Policy.MaxPendingItems", uint64(policy.MaxPendingItems), 1, 4096},
		{"Policy.MaxPendingPayload", uint64(policy.MaxPendingPayload), 1, 16 << 20},
		{"Policy.MaxReceipts", uint64(policy.MaxReceipts), 1, 16384},
		{"Policy.MaxProducers", uint64(policy.MaxProducers), 1, 256},
		{"Policy.DatabaseLimit", uint64(policy.DatabaseLimit), 1, 1 << 30},
	})
}

type policyRange struct {
	name               string
	value, least, most uint64
}

func checkPolicyRanges(policy Policy, ranges []policyRange) error {
	for _, field := range ranges {
		if field.value < field.least || field.value > field.most {
			return fmt.Errorf(
				"%s of %d must be from %d to %d on %s: %w",
				field.name, field.value, field.least, field.most, policy.Format, ErrInvalidInput,
			)
		}
	}
	if policy.DatabaseLimit%pageSize != 0 {
		return fmt.Errorf(
			"Policy.DatabaseLimit of %d must be a multiple of %d: %w",
			policy.DatabaseLimit, pageSize, ErrInvalidInput,
		)
	}
	return nil
}

func validatePolicyV2(policy Policy) error {
	err := checkPolicyRanges(policy, []policyRange{
		{"Policy.MaxPayload", uint64(policy.MaxPayload), 1, uint64(sqliteMaxLength)},
		{"Policy.MaxCodec", uint64(policy.MaxCodec), 0, uint64(sqliteMaxLength)},
		{"Policy.MaxPendingItems", uint64(policy.MaxPendingItems), 1, math.MaxUint32},
		{"Policy.MaxProducers", uint64(policy.MaxProducers), 1, math.MaxUint32},
		{"Policy.DatabaseLimit", uint64(policy.DatabaseLimit), 1, uint64(sqliteMaxPages * pageSize)},
	})
	if err != nil {
		return err
	}
	row, err := payloadRowLimit(policy)
	if err != nil {
		return err
	}
	if row > sqliteMaxLength {
		return fmt.Errorf(
			"a record with a MaxPayload of %d and a MaxCodec of %d is above the %d of SQLite: %w",
			policy.MaxPayload, policy.MaxCodec, sqliteMaxLength, ErrInvalidInput,
		)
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
	if err := validateFormatSettings(config); err != nil {
		return err
	}
	retention := "%s of %v is below %v, use a negative value to keep them forever: %w"
	if period := config.Retry.DeadRetention; period > 0 && period < minimumRetention {
		return fmt.Errorf(
			retention, "Config.Retry.DeadRetention", period, minimumRetention, ErrInvalidInput,
		)
	}
	if period := config.ReceiptRetention; period > 0 && period < minimumRetention {
		return fmt.Errorf(
			retention, "Config.ReceiptRetention", period, minimumRetention, ErrInvalidInput,
		)
	}

	runtime := config.Runtime
	for _, setting := range []struct {
		name  string
		value Bytes
	}{
		{"Ordinary.Commands", Bytes(runtime.Ordinary.Commands)},
		{"Ordinary.Retained", runtime.Ordinary.Retained},
		{"Progress.Commands", Bytes(runtime.Progress.Commands)},
		{"Progress.Retained", runtime.Progress.Retained},
		{"Batches.SubmitItems", Bytes(runtime.Batches.SubmitItems)},
		{"Batches.SubmitEncoded", runtime.Batches.SubmitEncoded},
		{"Batches.AckItems", Bytes(runtime.Batches.AckItems)},
		{"Batches.LookupItems", Bytes(runtime.Batches.LookupItems)},
		{"Group.Commands", Bytes(runtime.Group.Commands)},
		{"Group.Operations", Bytes(runtime.Group.Operations)},
		{"Group.Encoded", runtime.Group.Encoded},
		{"Delivery.Items", Bytes(runtime.Delivery.Items)},
		{"Delivery.Retained", runtime.Delivery.Retained},
		{"Delivery.ReceiveItems", Bytes(runtime.Delivery.ReceiveItems)},
		{"Delivery.ScanRows", Bytes(runtime.Delivery.ScanRows)},
		{"Delivery.ReadScratch", runtime.Delivery.ReadScratch},
		{"Maintenance.CleanupRows", Bytes(runtime.Maintenance.CleanupRows)},
		{"Maintenance.CleanupEncoded", runtime.Maintenance.CleanupEncoded},
		{"Maintenance.MaxCommandTurns", Bytes(runtime.Maintenance.MaxCommandTurns)},
	} {
		if setting.value == 0 {
			return fmt.Errorf(
				"Config.Runtime.%s is zero, start from DefaultRuntime: %w", setting.name, ErrInvalidInput,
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
	const largestRecord = "a record of MaxPayload and MaxCodec"
	operations := max(runtime.Batches.SubmitItems, runtime.Batches.AckItems)
	for _, setting := range []struct {
		name         string
		value, least Bytes
		neededBy     string
	}{
		{"Batches.SubmitEncoded", runtime.Batches.SubmitEncoded, 88 + record, largestRecord},
		{"Delivery.Retained", runtime.Delivery.Retained, deliveryRetained, largestRecord},
		{"Delivery.ReadScratch", runtime.Delivery.ReadScratch, deliveryScratch, largestRecord},
		{"Delivery.Items", Bytes(runtime.Delivery.Items), Bytes(runtime.Delivery.ReceiveItems),
			"Delivery.ReceiveItems"},
		{"Ordinary.Retained", runtime.Ordinary.Retained, submitRetained, "a full batch to submit"},
		{"Ordinary.Retained", runtime.Ordinary.Retained, lookupRetained, "Batches.LookupItems"},
		{"Progress.Retained", runtime.Progress.Retained, ackRetained, "Batches.AckItems"},
		{"Group.Operations", Bytes(runtime.Group.Operations), Bytes(operations),
			"the largest batch"},
		{"Group.Encoded", runtime.Group.Encoded, maximumSubmit, "a full batch to submit"},
		{"Group.Encoded", runtime.Group.Encoded, 56 * Bytes(runtime.Batches.AckItems),
			"Batches.AckItems"},
		{"Maintenance.CleanupEncoded", runtime.Maintenance.CleanupEncoded, 24 + 32 + 1 + 8 + 56 + 26,
			"one receipt"},
	} {
		if setting.value < setting.least {
			return fmt.Errorf(
				"Config.Runtime.%s of %d is below the %d that %s needs: %w",
				setting.name, setting.value, setting.least, setting.neededBy, ErrInvalidInput,
			)
		}
	}
	return runtime.SQLite.validate()
}

// validateFormatSettings refuses what only sqlite-wal-v2 can store.
func validateFormatSettings(config Config) error {
	if config.Policy.Format == FormatV2 {
		return nil
	}
	retry := config.Retry
	for _, setting := range []struct {
		name string
		set  bool
	}{
		{"Config.Retry", retry.MaxAttempts != 0 || retry.Policy != nil || retry.DeadRetention != 0},
		{"Config.ReceiptRetention", config.ReceiptRetention != 0},
		{"Config.PauseRetention", config.PauseRetention},
		{"Config.Limits", len(config.Limits) > 0},
	} {
		if setting.set {
			return fmt.Errorf(
				"%s must not be set on %s: %w", setting.name, config.Policy.Format, ErrInvalidInput,
			)
		}
	}
	return nil
}

func (c SQLiteConfig) validate() error {
	refused := func(name string, value any, rule string) error {
		return fmt.Errorf(
			"Config.Runtime.SQLite.%s of %v must be %s: %w", name, value, rule, ErrInvalidInput,
		)
	}
	switch {
	case c.Cache < 1024 || c.Cache/1024 > math.MaxInt32:
		return refused("Cache", c.Cache, "from 1 KiB to 2 TiB")
	case c.Mmap > math.MaxInt64:
		return refused("Mmap", c.Mmap, "below 8 EiB")
	case c.WALRefusal > math.MaxInt64:
		return refused("WALRefusal", c.WALRefusal, "below 8 EiB")
	case c.CheckpointTrigger == 0 || c.CheckpointTrigger >= c.WALRefusal:
		return refused(
			"CheckpointTrigger", c.CheckpointTrigger,
			fmt.Sprintf("above 0 and below the WALRefusal of %d", c.WALRefusal),
		)
	case c.CheckpointInterval <= 0:
		return refused("CheckpointInterval", c.CheckpointInterval, "above 0")
	case c.BusyTimeout < 0 || c.BusyTimeout/time.Millisecond > math.MaxInt32:
		return refused("BusyTimeout", c.BusyTimeout, "from 0 to 24 days")
	default:
		return nil
	}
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
		return 0, fmt.Errorf(
			"Config.Runtime.Delivery.Items of %d is above %d: %w",
			runtime.Delivery.Items, maxDeliveryItems, ErrInvalidInput,
		)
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
