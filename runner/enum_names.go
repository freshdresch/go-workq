package runner

import "strconv"

var failureModeNames = [...]string{
	FailureModeAbort:    "abort",
	FailureModeContinue: "continue",
}

// String returns the name of the mode, or FailureMode(n) for an undeclared value n.
func (m FailureMode) String() string {
	return enumName("FailureMode", failureModeNames[:], uint8(m))
}

var resultStateNames = [...]string{
	ResultUnknown:     "unknown",
	ResultSucceeded:   "succeeded",
	ResultFailed:      "failed",
	ResultUnattempted: "unattempted",
	ResultInterrupted: "interrupted",
}

// String returns the name of the state, or ResultState(n) for an undeclared value n.
func (s ResultState) String() string {
	return enumName("ResultState", resultStateNames[:], uint8(s))
}

var terminalStateNames = [...]string{
	TerminalUnknown:   "unknown",
	TerminalSucceeded: "succeeded",
	TerminalFailed:    "failed",
	TerminalAbandoned: "abandoned",
}

// String returns the name of the state, or TerminalState(n) for an undeclared value n.
func (s TerminalState) String() string {
	return enumName("TerminalState", terminalStateNames[:], uint8(s))
}

var boundaryNames = [...]string{
	BoundaryUnknown:          "unknown",
	BoundaryHandler:          "handler",
	BoundaryResultValidation: "result-validation",
	BoundaryQueueOperation:   "queue-operation",
	BoundaryRetryPolicy:      "retry-policy",
	BoundaryTerminalCallback: "terminal-callback",
}

// String returns the name of the boundary, or FailureBoundary(n) for an undeclared value n.
func (b FailureBoundary) String() string {
	return enumName("FailureBoundary", boundaryNames[:], uint8(b))
}

func enumName(typeName string, names []string, value uint8) string {
	if int(value) < len(names) {
		return names[value]
	}
	return typeName + "(" + strconv.Itoa(int(value)) + ")"
}
