package workq

import (
	"github.com/freshdresch/go-data-structures/ring/dpdk"
	"github.com/freshdresch/go-data-structures/ring/frontier"

	internaldiagnostics "github.com/freshdresch/go-workq/workq/internal/diagnostics"

	"github.com/freshdresch/go-workq/workq/diagnostics"
)

// Diagnostics returns a detached cumulative snapshot without calling the engine.
// Disabled snapshots contain static metadata only, even during waits and after Close.
// Each collector must finish one call before starting the next call in its delta series.
func (q *Queue[T]) Diagnostics() diagnostics.Snapshot {
	return q.collectDiagnostics(nil)
}

func (q *Queue[T]) collectDiagnostics(
	control *internaldiagnostics.ReductionControl,
) diagnostics.Snapshot {
	var snapshot diagnostics.Snapshot
	if q.diagnostics != nil {
		snapshot = (*internaldiagnostics.Storage)(q.diagnostics).Snapshot(control)
		snapshot.Config.Config = q.diagnostics.Config
		snapshot.WaitState.Producer = diagnosticsWaitState(q.producers.load())
		snapshot.WaitState.Consumer = diagnosticsWaitState(q.consumers.load())
	}
	snapshot.SchemaVersion = diagnostics.SchemaVersion
	snapshot.Config.Engine = q.diagnosticsEngineKind()
	snapshot.Config.Capacity = q.capacity
	snapshot.Config.MaxPushBatch = q.maxPushBatch
	snapshot.Config.MaxReceiveBatch = q.maxReceiveBatch
	snapshot.Config.ConsumerWait = q.consumerWait
	snapshot.Config.ProducerWait = q.producerWait
	snapshot.Config.ConsumerWakeCap = q.consumerWakeCap
	return snapshot
}

func (q *Queue[T]) diagnosticsEngineKind() diagnostics.EngineKind {
	switch q.engine.(type) {
	case *dpdk.SPSCQueue[T]:
		return diagnostics.EngineSPSC
	case *frontier.MPSCQueue[T]:
		return diagnostics.EngineMPSC
	case *frontier.SPMCQueue[T]:
		return diagnostics.EngineSPMC
	case *frontier.MPMCQueue[T]:
		return diagnostics.EngineMPMC
	default:
		return diagnostics.EngineUnknown
	}
}

func diagnosticsWaitState(word sideWord) diagnostics.SideWaitState {
	return diagnostics.SideWaitState{
		Pollers: word.pollers(),
		Parked:  word.parked(),
		Closed:  word.closed(),
	}
}
