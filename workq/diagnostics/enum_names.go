package diagnostics

import "strconv"

var modeNames = [...]string{
	ModeDisabled: "disabled",
	ModeCounters: "counters",
	ModeTiming:   "timing",
}

// String returns the name of the mode, or Mode(n) for an undeclared value n.
func (m Mode) String() string {
	return enumName("Mode", modeNames[:], uint8(m))
}

var engineNames = [...]string{
	EngineSPSC: "SPSC",
	EngineMPSC: "MPSC",
	EngineSPMC: "SPMC",
	EngineMPMC: "MPMC",
}

// String returns the name of the engine, or EngineKind(n) for an undeclared value n.
func (k EngineKind) String() string {
	if k == EngineUnknown {
		return "unknown"
	}
	return enumName("EngineKind", engineNames[:], uint8(k))
}

var phaseNames = [...]string{
	PhaseInitial:   "initial",
	PhaseSpin:      "spin",
	PhaseYield:     "yield",
	PhaseNeverPark: "never-park",
	PhaseExtra:     "extra",
	PhaseDrain:     "drain",
}

// String returns the name of the phase, or AttemptPhase(n) for an undeclared value n.
func (p AttemptPhase) String() string {
	return enumName("AttemptPhase", phaseNames[:], uint8(p))
}

var waitOutcomeNames = [...]string{
	WaitProgress: "progress",
	WaitClosed:   "closed",
	WaitCanceled: "canceled",
	WaitDeadline: "deadline",
}

// String returns the name of the outcome, or WaitOutcome(n) for an undeclared value n.
func (o WaitOutcome) String() string {
	return enumName("WaitOutcome", waitOutcomeNames[:], uint8(o))
}

var parkCaseNames = [...]string{
	ParkToken:   "token",
	ParkContext: "context",
	ParkDone:    "done",
}

// String returns the name of the case, or ParkSelectCase(n) for an undeclared value n.
func (c ParkSelectCase) String() string {
	return enumName("ParkSelectCase", parkCaseNames[:], uint8(c))
}

var wakeKindNames = [...]string{
	WakeOne:   "one",
	WakeGroup: "group",
}

// String returns the name of the kind, or WakeKind(n) for an undeclared value n.
func (k WakeKind) String() string {
	return enumName("WakeKind", wakeKindNames[:], uint8(k))
}

var retryOutcomeNames = [...]string{
	RetryReparked: "reparked",
	RetryProgress: "progress",
	RetryClosed:   "closed",
	RetryCanceled: "canceled",
	RetryDeadline: "deadline",
}

// String returns the name of the outcome, or WakeRetryOutcome(n) for an undeclared value n.
func (o WakeRetryOutcome) String() string {
	return enumName("WakeRetryOutcome", retryOutcomeNames[:], uint8(o))
}

var sourceNames = [...]string{
	TransferFresh:         "transfer-fresh",
	TransferCachedAllowed: "transfer-cached-allowed",
	PublicationProbe:      "publication-probe",
	CleanupProbe:          "cleanup-probe",
	SampledProbe:          "sampled-probe",
}

// String returns the name of the source, or CapacitySource(n) for an undeclared value n.
func (s CapacitySource) String() string {
	return enumName("CapacitySource", sourceNames[:], uint8(s))
}

func enumName(typeName string, names []string, value uint8) string {
	if int(value) < len(names) {
		return names[value]
	}
	return typeName + "(" + strconv.Itoa(int(value)) + ")"
}
