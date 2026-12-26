package durable

import (
	"fmt"
	"math"
)

const (
	commandBase Bytes = 256
	// fixedCharge covers a command that retains no caller storage of variable size.
	fixedCharge Bytes = 384
)

var errTooLarge = fmt.Errorf("size too large to account for: %w", ErrInvalidInput)

// allocationCharge bounds allocator rounding on the supported Go builds. Recheck
// this assumption when qualifying a toolchain. It is not an allocation length.
func allocationCharge(size Bytes) (Bytes, error) {
	if _, err := allocationLength(size); err != nil {
		return 0, errTooLarge
	}
	rounded, err := checkedAdd(size, 7)
	if err != nil {
		return 0, err
	}
	rounded &^= 7
	if rounded > math.MaxUint64/2 {
		return 0, errTooLarge
	}
	return rounded * 2, nil
}

func checkedAdd(left, right Bytes) (Bytes, error) {
	if left > math.MaxUint64-right {
		return 0, errTooLarge
	}
	return left + right, nil
}

func checkedMultiply(left, right Bytes) (Bytes, error) {
	if right != 0 && left > math.MaxUint64/right {
		return 0, errTooLarge
	}
	return left * right, nil
}

// arraysCharge covers a command with one array of count elements for each element size.
func arraysCharge(count Bytes, elements ...Bytes) (Bytes, error) {
	charge := commandBase
	for _, element := range elements {
		size, err := checkedMultiply(count, element)
		if err != nil {
			return 0, err
		}
		allowance, err := allocationCharge(size)
		if err != nil {
			return 0, err
		}
		charge, err = checkedAdd(charge, allowance)
		if err != nil {
			return 0, err
		}
	}
	return charge, nil
}

// submitCharge covers count entries, of which flagged ones have SkipIfWaiting.
func submitCharge(count, flagged, payload, codecs, largestCodec Bytes) (Bytes, error) {
	// These are the entry, its role, its limit, its producer, the hash of its serial key, and its
	// ExistingEntry.
	charge, err := arraysCharge(count, 128, 1, 1, 16, 16, 32)
	if err != nil {
		return 0, err
	}
	arena, err := allocationCharge(payload)
	if err != nil {
		return 0, err
	}
	skipped, err := checkedMultiply(flagged, 72)
	if err != nil {
		return 0, err
	}
	skipped, err = allocationCharge(skipped)
	if err != nil {
		return 0, err
	}
	for _, allowance := range []Bytes{arena, codecs, largestCodec, skipped} {
		charge, err = checkedAdd(charge, allowance)
		if err != nil {
			return 0, err
		}
	}
	return charge, nil
}

func lookupCharge(count Bytes) (Bytes, error) {
	return arraysCharge(count, 24, 88)
}

func ackCharge(count Bytes) (Bytes, error) {
	// These are the token, its ackWork, and the record that it promotes. The room
	// for allocator rounding also covers the spare capacity that append leaves in the last one.
	return arraysCharge(count, 56, 18, 40)
}

func maximumSubmitCharge(policy Policy, limits BatchLimits) (Bytes, error) {
	codec, err := allocationCharge(policy.MaxCodec)
	if err != nil {
		return 0, err
	}
	record, err := checkedAdd(policy.MaxPayload, 88)
	if err != nil {
		return 0, err
	}
	countLimit := min(Bytes(limits.SubmitItems), limits.SubmitEncoded/88)
	crossover := min(countLimit, limits.SubmitEncoded/record)
	// Within each interval, the charge is affine for each count modulo eight.
	// Its maximum therefore occurs at one of that residue's two endpoints.
	second, err := checkedAdd(crossover, 1)
	if err != nil {
		return 0, err
	}
	maximum := commandBase
	for _, interval := range [][2]Bytes{{1, crossover}, {second, countLimit}} {
		first, last := interval[0], interval[1]
		if first > last {
			continue
		}
		for residue := range Bytes(8) {
			offset := (residue + 8 - first%8) % 8
			if offset > last-first {
				continue
			}
			start, err := checkedAdd(first, offset)
			if err != nil {
				return 0, err
			}
			end := last - (last-start)%8
			for _, count := range []Bytes{start, end} {
				base, err := checkedMultiply(count, 88)
				if err != nil {
					return 0, err
				}
				payload, err := checkedMultiply(count, policy.MaxPayload)
				if err != nil {
					return 0, err
				}
				codecs, err := checkedMultiply(count, codec)
				if err != nil {
					return 0, err
				}
				flagged := Bytes(0)
				if policy.Format == FormatV2 {
					flagged = count
				}
				charge, err := submitCharge(
					count,
					flagged,
					min(payload, limits.SubmitEncoded-base),
					codecs,
					codec,
				)
				if err != nil {
					return 0, err
				}
				maximum = max(maximum, charge)
			}
		}
	}
	return maximum, nil
}

func allocationLength(size Bytes) (int, error) {
	if size > Bytes(math.MaxInt) {
		return 0, errTooLarge
	}
	return int(size), nil
}
