package durable

import (
	"encoding/hex"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestProducerIDNeverChanges(t *testing.T) {
	producer := ProducerID("orders")
	assert.Equal(t, "1c168adb00d208e42f93314529f1fa9c", hex.EncodeToString(producer[:]))
}

func TestDurabilityString(t *testing.T) {
	t.Parallel()
	var zero Durability
	tests := []struct {
		name       string
		durability Durability
		want       string
	}{
		{name: "zero", durability: zero, want: "synchronized"},
		{name: "synchronized", durability: Synchronized, want: "synchronized"},
		{name: "process-crash", durability: ProcessCrash, want: "process-crash"},
		{name: "unknown255", durability: Durability(255), want: "Durability(255)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, tc.durability.String())
		})
	}
}

func FuzzParseID(f *testing.F) {
	id := ID{Producer: ProducerID("orders"), Sequence: math.MaxUint64}
	text := "1c168adb00d208e42f93314529f1fa9c/18446744073709551615"
	assert.Equal(f, text, id.String())
	parsed, err := ParseID(text)
	assert.NoError(f, err)
	assert.Equal(f, id, parsed)
	for _, refused := range []string{
		"", "/", "00/1", text + "0", " " + text, strings.ToUpper(text), "+" + text,
		strings.Replace(text, "/", "/0", 1), strings.Replace(text, "/", "00/", 1),
	} {
		parsed, err := ParseID(refused)
		assert.ErrorIs(f, err, ErrInvalidInput, refused)
		assert.Zero(f, parsed)
	}

	f.Add(text)
	f.Add("00000000000000000000000000000000/0")
	f.Fuzz(func(t *testing.T, text string) {
		if id, err := ParseID(text); err == nil {
			assert.Equal(t, text, id.String())
		}
	})
}
