package workq

import (
	"fmt"

	"github.com/freshdresch/go-workq/workq/diagnostics"
)

func resolveDiagnostics(cfg diagnostics.Config) (diagnostics.Config, error) {
	switch cfg.Mode {
	case diagnostics.ModeDisabled:
		if cfg.Shards != 0 || cfg.TimingSampleEvery != 0 || cfg.CapacitySampleEvery != 0 {
			return diagnostics.Config{}, fmt.Errorf(
				"disabled mode requires zero auxiliary fields: %w",
				ErrInvalidDiagnostics,
			)
		}
		return cfg, nil
	case diagnostics.ModeCounters:
		if cfg.TimingSampleEvery != 0 {
			return diagnostics.Config{}, fmt.Errorf(
				"counter mode cannot sample timing: %w",
				ErrInvalidDiagnostics,
			)
		}
	case diagnostics.ModeTiming:
		if cfg.TimingSampleEvery == 0 {
			cfg.TimingSampleEvery = 64
		}
	default:
		return diagnostics.Config{}, fmt.Errorf(
			"unknown diagnostics mode %d: %w",
			cfg.Mode, ErrInvalidDiagnostics,
		)
	}
	if cfg.Shards == 0 {
		cfg.Shards = 16
	}
	if cfg.Shards < 1 || cfg.Shards&(cfg.Shards-1) != 0 {
		return diagnostics.Config{}, fmt.Errorf(
			"shards %d must be a positive power of two: %w",
			cfg.Shards, ErrInvalidDiagnostics,
		)
	}
	if _, ok := diagnosticsAllocationSize(cfg); !ok {
		return diagnostics.Config{}, fmt.Errorf(
			"diagnostics allocation size overflows int: %w",
			ErrInvalidDiagnostics,
		)
	}
	return cfg, nil
}
