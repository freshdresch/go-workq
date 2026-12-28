// Package inventory is a small SQLite inventory, the destination of the transactional and the
// idempotency example. Start with [Store.Apply]. The checks of the schema, the keys, and the JSON
// are stricter than most programs need, and you can skip them.
package inventory

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"unicode/utf8"
)

const (
	keyVersion      = 1
	maxKeyComponent = 64
	maxKeyBytes     = 1 + 2 + maxKeyComponent + 16 + 8 + 2 + maxKeyComponent
)

// Key identifies one effect. It stays the same for every attempt, and also in a new queue.
type Key struct {
	// Namespace has 1 to 64 bytes of UTF-8.
	Namespace string
	Producer  [16]byte
	Sequence  uint64
	// Effect names the kind of effect, such as "inventory.adjust", in 1 to 64 bytes of UTF-8.
	Effect string
}

func (k Key) validate() error {
	for _, component := range []string{k.Namespace, k.Effect} {
		if len(component) == 0 || len(component) > maxKeyComponent || !utf8.ValidString(component) {
			return fmt.Errorf("key component must be 1 to 64 UTF-8 bytes: %w", ErrRejected)
		}
	}
	return nil
}

// Encode returns the key as text for a URL or a header. An invalid key returns [ErrRejected].
//
// The text is base64url without padding of the version (1 byte), the length of Namespace (2),
// Namespace, Producer (16), Sequence (8), the length of Effect (2), and Effect.
func (k Key) Encode() (string, error) {
	if err := k.validate(); err != nil {
		return "", err
	}
	encoded := []byte{keyVersion}
	encoded = binary.BigEndian.AppendUint16(encoded, uint16(len(k.Namespace)))
	encoded = append(encoded, k.Namespace...)
	encoded = append(encoded, k.Producer[:]...)
	encoded = binary.BigEndian.AppendUint64(encoded, k.Sequence)
	encoded = binary.BigEndian.AppendUint16(encoded, uint16(len(k.Effect)))
	encoded = append(encoded, k.Effect...)
	return base64.RawURLEncoding.EncodeToString(encoded), nil
}

// ParseKey accepts only what [Key.Encode] returns, and otherwise returns [ErrRejected].
func ParseKey(encoded string) (Key, error) {
	if len(encoded) > base64.RawURLEncoding.EncodedLen(maxKeyBytes) {
		return Key{}, fmt.Errorf("encoded key too long: %w", ErrRejected)
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return Key{}, fmt.Errorf("decode key: %w: %w", ErrRejected, err)
	}
	if len(raw) < 3 || raw[0] != keyVersion {
		return Key{}, fmt.Errorf("missing or unsupported key version: %w", ErrRejected)
	}

	namespaceLength := int(binary.BigEndian.Uint16(raw[1:3]))
	offset := 3 + namespaceLength
	if len(raw) < offset+26 {
		return Key{}, fmt.Errorf("truncated key: %w", ErrRejected)
	}
	key := Key{Namespace: string(raw[3:offset])}
	copy(key.Producer[:], raw[offset:offset+16])
	key.Sequence = binary.BigEndian.Uint64(raw[offset+16 : offset+24])
	effectLength := int(binary.BigEndian.Uint16(raw[offset+24 : offset+26]))
	offset += 26
	if len(raw) != offset+effectLength {
		return Key{}, fmt.Errorf("invalid key length: %w", ErrRejected)
	}
	key.Effect = string(raw[offset:])

	canonical, err := key.Encode()
	if err != nil {
		return Key{}, err
	}
	if canonical != encoded {
		return Key{}, fmt.Errorf("noncanonical key: %w", ErrRejected)
	}
	return key, nil
}
