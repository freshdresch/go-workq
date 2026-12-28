package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"sync"
	"time"

	"github.com/freshdresch/go-workq/examples/internal/inventory"
)

const (
	maxActiveRequests = 4
	operationTimeout  = 5 * time.Second
)

func newHandler(store *inventory.Store) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /adjustments", handleApply(store))
	mux.Handle("GET /adjustments/{key}", handleLookup(store))
	return mux
}

func handleApply(store *inventory.Store) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, err := readApplyRequest(w, r)
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeState(w, http.StatusRequestEntityTooLarge, "malformed")
			return
		}
		if err != nil {
			writeState(w, http.StatusBadRequest, "malformed")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), operationTimeout)
		defer cancel()

		// Apply makes the request idempotent. It stores the change and its receipt together, once for
		// each key, and returns the saved result for a key that it already has.
		result, err := store.Apply(ctx, request)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		if result.Duplicate {
			w.Header().Set(replayedHeader, "true")
		}
		writeSuccess(w, inventory.Receipt{
			Key:     request.Key,
			Codec:   request.Codec,
			Payload: request.Payload,
			Result:  result,
		})
	})
}

func readApplyRequest(w http.ResponseWriter, r *http.Request) (inventory.Request, error) {
	for _, name := range []string{"Idempotency-Key", "X-Adjustment-Codec", "Content-Type"} {
		if len(r.Header.Values(name)) != 1 {
			return inventory.Request{}, fmt.Errorf("want one %s header", name)
		}
	}

	key, err := inventory.ParseKey(r.Header.Get("Idempotency-Key"))
	if err != nil {
		return inventory.Request{}, err
	}
	codec := r.Header.Get("X-Adjustment-Codec")
	if len(codec) == 0 || len(codec) > inventory.MaxCodec {
		return inventory.Request{}, errors.New("codec is empty or too long")
	}
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return inventory.Request{}, errors.New("content type is not application/json")
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, inventory.MaxPayload))
	if err != nil {
		return inventory.Request{}, err
	}
	return inventory.Request{Key: key, Codec: codec, Payload: body}, nil
}

func handleLookup(store *inventory.Store) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, err := inventory.ParseKey(r.PathValue("key"))
		if err != nil {
			writeState(w, http.StatusBadRequest, "malformed")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), operationTimeout)
		defer cancel()
		receipt, found, err := store.Lookup(ctx, key)
		if err != nil {
			writeState(w, http.StatusServiceUnavailable, "unresolved")
			return
		}
		if !found {
			writeState(w, http.StatusNotFound, "absent")
			return
		}
		writeSuccess(w, receipt)
	})
}

func writeSuccess(w http.ResponseWriter, receipt inventory.Receipt) {
	key, err := receipt.Key.Encode()
	if err != nil {
		writeState(w, http.StatusServiceUnavailable, "unresolved")
		return
	}
	writeJSON(w, http.StatusOK, receiptResponse{
		State:   "succeeded",
		Key:     key,
		Codec:   receipt.Codec,
		Request: receipt.Payload,
		Result: receiptResult{
			AdjustmentID: receipt.Result.AdjustmentID,
			Quantity:     receipt.Result.Quantity,
		},
	})
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, inventory.ErrUnresolved):
		writeState(w, http.StatusServiceUnavailable, "unresolved")
	case errors.Is(err, inventory.ErrConflict):
		writeState(w, http.StatusConflict, "conflict")
	case errors.Is(err, inventory.ErrRejected):
		writeState(w, http.StatusUnprocessableEntity, "rejected")
	case errors.Is(err, inventory.ErrCapacity):
		writeState(w, http.StatusInsufficientStorage, "capacity")
	default:
		writeState(w, http.StatusServiceUnavailable, "unresolved")
	}
}

// requestGate lets at most maxActiveRequests requests into handler, and none after close. It counts
// the running handlers, because server.Shutdown can return while some still use the store.
type requestGate struct {
	handler  http.Handler
	failed   <-chan struct{}
	slots    chan struct{}
	mu       sync.Mutex
	closed   bool
	handlers sync.WaitGroup

	// Only tests set these. You can skip them.
	beforeAdmit  func(*http.Request)
	afterRequest func(*http.Request)
	afterClose   func()
	beforeWait   func()
}

func newRequestGate(store *inventory.Store, handler http.Handler) *requestGate {
	return &requestGate{
		handler: handler,
		failed:  store.Failed(),
		slots:   make(chan struct{}, maxActiveRequests),
	}
}

func (g *requestGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if g.afterRequest != nil {
		defer g.afterRequest(r)
	}
	if g.beforeAdmit != nil {
		g.beforeAdmit(r)
	}

	if !g.admit() {
		writeState(w, http.StatusServiceUnavailable, "unresolved")
		return
	}
	defer g.handlers.Done()
	defer func() { <-g.slots }()
	g.handler.ServeHTTP(w, r)
}

// admit takes a slot. It returns false if the service is full, closed, or failed.
func (g *requestGate) admit() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}

	select {
	case <-g.failed:
		return false
	default:
	}

	select {
	case g.slots <- struct{}{}:
		// Under the mutex, so waitHandlers after close cannot miss a handler.
		g.handlers.Add(1)
		return true
	default:
		return false
	}
}

func (g *requestGate) close() {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	if g.afterClose != nil {
		g.afterClose()
	}
}

// waitHandlers returns when the last admitted handler has ended. Call close first.
func (g *requestGate) waitHandlers() {
	if g.beforeWait != nil {
		g.beforeWait()
	}
	g.handlers.Wait()
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       operationTimeout,
		WriteTimeout:      operationTimeout,
		IdleTimeout:       operationTimeout,
		MaxHeaderBytes:    4 << 10,
	}
}
