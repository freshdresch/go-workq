package durable

import (
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// String returns the producer as 32 hexadecimal digits, a slash, and the sequence. The text of an
// ID never changes, so it can be an idempotency key, except for records with Entry.SkipIfWaiting.
// It does not name the store, so queues with the same producers need a destination each, or keys
// with a prefix.
func (id ID) String() string { return fmt.Sprintf("%x/%d", id.Producer, id.Sequence) }

// ParseID accepts exactly the texts that [ID.String] returns. Any other text returns
// [ErrInvalidInput].
func ParseID(text string) (ID, error) {
	producer, sequence, _ := strings.Cut(text, "/")
	decoded, producerErr := hex.DecodeString(producer)
	number, sequenceErr := strconv.ParseUint(sequence, 10, 64)

	var id ID
	valid := producerErr == nil && sequenceErr == nil && len(decoded) == len(id.Producer)
	if valid {
		id = ID{Producer: [16]byte(decoded), Sequence: number}
	}
	// The comparison refuses upper case and leading zeros, so each ID has one text.
	if !valid || id.String() != text {
		return ID{}, fmt.Errorf("ID %q: %w", text, ErrInvalidInput)
	}
	return id, nil
}
