package diagnostics_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/freshdresch/go-workq/workq/diagnostics"
)

// Each index of a snapshot array has a name, and only an undeclared value prints its number.
func TestEveryArrayIndexHasAName(t *testing.T) {
	kinds := map[string]struct {
		count uint8
		value func(uint8) fmt.Stringer
	}{
		"AttemptPhase": {
			uint8(diagnostics.AttemptPhaseCount),
			func(n uint8) fmt.Stringer { return diagnostics.AttemptPhase(n) },
		},
		"WaitOutcome": {
			uint8(diagnostics.WaitOutcomeCount),
			func(n uint8) fmt.Stringer { return diagnostics.WaitOutcome(n) },
		},
		"ParkSelectCase": {
			uint8(diagnostics.ParkSelectCaseCount),
			func(n uint8) fmt.Stringer { return diagnostics.ParkSelectCase(n) },
		},
		"WakeKind": {
			uint8(diagnostics.WakeKindCount),
			func(n uint8) fmt.Stringer { return diagnostics.WakeKind(n) },
		},
		"WakeRetryOutcome": {
			uint8(diagnostics.WakeRetryOutcomeCount),
			func(n uint8) fmt.Stringer { return diagnostics.WakeRetryOutcome(n) },
		},
		"CapacitySource": {
			uint8(diagnostics.CapacitySourceCount),
			func(n uint8) fmt.Stringer { return diagnostics.CapacitySource(n) },
		},
	}
	for name, kind := range kinds {
		for n := range kind.count {
			assert.NotContains(t, kind.value(n).String(), "(", "%s %d", name, n)
			assert.NotEmpty(t, kind.value(n).String(), "%s %d", name, n)
		}
		assert.Equal(t, fmt.Sprintf("%s(%d)", name, kind.count), kind.value(kind.count).String())
	}
	assert.Equal(t, "unknown", diagnostics.EngineUnknown.String())
}
