package main

import (
	"encoding/json"
	"net/http"
)

const maxResponseBytes = 4 << 10

// The server sets replayedHeader on the answer to a POST whose change an earlier POST had made.
const replayedHeader = "Idempotent-Replayed"

type receiptResult struct {
	AdjustmentID string `json:"adjustment_id"`
	Quantity     int64  `json:"quantity"`
}

// receiptResponse repeats the request, so that the client can check that the receipt is for it.
type receiptResponse struct {
	State string `json:"state"`
	Key   string `json:"key"`
	Codec string `json:"codec"`
	// Request is the body of the POST.
	Request []byte        `json:"request"`
	Result  receiptResult `json:"result"`
}

// stateResponse is every answer without a receipt.
type stateResponse struct {
	State string `json:"state"`
}

func writeState(w http.ResponseWriter, status int, state string) {
	writeJSON(w, status, stateResponse{State: state})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	body, err := json.Marshal(value)
	if err != nil || len(body) > maxResponseBytes {
		// The client must not take a receipt that cannot be sent for a success.
		writeState(w, http.StatusServiceUnavailable, "unresolved")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		// Close the connection, so that the client cannot take a part of the receipt for all of it.
		panic(http.ErrAbortHandler)
	}
}
