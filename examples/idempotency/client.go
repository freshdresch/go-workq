package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/freshdresch/go-workq/examples/internal/inventory"
)

// maxApplyRounds bounds the rounds of one POST and, if its outcome is unknown, one GET.
const maxApplyRounds = 3

// applyOutcome says how the client learned that the destination has the change.
type applyOutcome string

const (
	// applied means that a POST was answered without the replay header. With this service, it made the
	// change.
	applied applyOutcome = "applied"
	// alreadyApplied means that an earlier POST with the same key had made it.
	alreadyApplied applyOutcome = "already_applied"
	// foundByLookup means that no POST got a usable answer, but a GET found the receipt.
	foundByLookup applyOutcome = "found_by_lookup"
)

type applyResult struct {
	inventory.Result
	outcome applyOutcome
}

type adjustmentClient struct {
	address string
	http    *http.Client
}

func newAdjustmentClient(address string) (*adjustmentClient, error) {
	endpoint, err := url.Parse(address)
	if err != nil {
		return nil, fmt.Errorf("parse destination address: %w", err)
	}
	if endpoint.Scheme != "http" || endpoint.Host == "" || endpoint.User != nil ||
		endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		(endpoint.Path != "" && endpoint.Path != "/") {
		return nil, errors.New("destination must be an HTTP origin")
	}

	transport := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		MaxConnsPerHost:        maxActiveRequests,
		MaxIdleConnsPerHost:    maxActiveRequests,
		IdleConnTimeout:        operationTimeout,
		ResponseHeaderTimeout:  2 * time.Second,
		MaxResponseHeaderBytes: maxResponseBytes,
	}
	return &adjustmentClient{
		address: (&url.URL{Scheme: endpoint.Scheme, Host: endpoint.Host}).String(),
		http: &http.Client{
			Transport: transport,
			Timeout:   operationTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (c *adjustmentClient) closeIdleConnections() {
	c.http.CloseIdleConnections()
}

// apply returns nil only with a receipt that matches request, so the caller can then acknowledge
// the record. After ErrUnresolved, the change may or may not be stored. It is always safe to repeat
// the same request later.
func (c *adjustmentClient) apply(
	ctx context.Context,
	request inventory.Request,
) (applyResult, error) {
	key, err := request.Key.Encode()
	if err != nil {
		return applyResult{}, err
	}
	if len(request.Codec) == 0 || len(request.Codec) > inventory.MaxCodec ||
		len(request.Payload) == 0 || len(request.Payload) > inventory.MaxPayload {
		return applyResult{}, inventory.ErrRejected
	}

	var lastErr error
	for range maxApplyRounds {
		if err := ctx.Err(); err != nil {
			return applyResult{}, fmt.Errorf("%w: %w", inventory.ErrUnresolved, err)
		}
		result, err := c.post(ctx, key, request)
		if err == nil && result.Duplicate {
			return applyResult{Result: result, outcome: alreadyApplied}, nil
		}
		if err == nil {
			return applyResult{Result: result, outcome: applied}, nil
		}
		if !errors.Is(err, inventory.ErrUnresolved) {
			return applyResult{}, err
		}
		if ctx.Err() != nil {
			return applyResult{}, err
		}

		// If the GET finds no receipt, the POST can still arrive later. The next POST has the same
		// key, so the destination applies only one of them.
		result, lastErr = c.lookup(ctx, key, request)
		if lastErr == nil {
			return applyResult{Result: result, outcome: foundByLookup}, nil
		}
	}
	return applyResult{}, fmt.Errorf("no receipt after %d rounds: %w", maxApplyRounds, lastErr)
}

func (c *adjustmentClient) post(
	ctx context.Context,
	key string,
	request inventory.Request,
) (inventory.Result, error) {
	address := c.address + "/adjustments"
	body := bytes.NewReader(request.Payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, body)
	if err != nil {
		return inventory.Result{}, fmt.Errorf("%w: %w", inventory.ErrUnresolved, err)
	}
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("X-Adjustment-Codec", request.Codec)
	req.Header.Set("Content-Type", "application/json")
	// With GetBody, net/http could send the POST again by itself, because it has an idempotency key.
	req.GetBody = nil
	return c.exchange(req, key, request)
}

func (c *adjustmentClient) lookup(
	ctx context.Context,
	key string,
	request inventory.Request,
) (inventory.Result, error) {
	address := c.address + "/adjustments/" + key
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return inventory.Result{}, fmt.Errorf("%w: %w", inventory.ErrUnresolved, err)
	}
	return c.exchange(req, key, request)
}

// exchange sends req and returns the result of a receipt that matches request.
func (c *adjustmentClient) exchange(
	req *http.Request,
	key string,
	request inventory.Request,
) (inventory.Result, error) {
	response, err := c.http.Do(req)
	if err != nil {
		return inventory.Result{}, fmt.Errorf("%w: %w", inventory.ErrUnresolved, err)
	}
	defer func() { _ = response.Body.Close() }()

	payload, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return inventory.Result{}, fmt.Errorf("read receipt: %w: %w", inventory.ErrUnresolved, err)
	}
	if len(payload) > maxResponseBytes {
		return inventory.Result{}, fmt.Errorf("receipt too large: %w", inventory.ErrUnresolved)
	}

	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return inventory.Result{}, fmt.Errorf("receipt content type: %w", inventory.ErrUnresolved)
	}
	if response.StatusCode != http.StatusOK {
		return inventory.Result{}, responseError(req.Method, response.StatusCode, payload)
	}
	result, err := matchingResult(payload, key, request)
	if err != nil {
		return inventory.Result{}, err
	}
	result.Duplicate = response.Header.Get(replayedHeader) == "true"
	return result, nil
}

// matchingResult returns the result in the receipt only if the receipt is for request.
func matchingResult(
	body []byte,
	key string,
	request inventory.Request,
) (inventory.Result, error) {
	receipt, err := decodeReceiptResponse(body)
	if err != nil {
		return inventory.Result{}, fmt.Errorf("decode receipt: %w: %w", inventory.ErrUnresolved, err)
	}
	if receipt.State != "succeeded" || receipt.Key != key || receipt.Codec != request.Codec ||
		!bytes.Equal(receipt.Request, request.Payload) {
		return inventory.Result{}, fmt.Errorf("receipt of another request: %w", inventory.ErrUnresolved)
	}
	if receipt.Result.AdjustmentID != key || receipt.Result.Quantity < 0 {
		return inventory.Result{}, fmt.Errorf("invalid receipt result: %w", inventory.ErrUnresolved)
	}
	return inventory.Result{
		AdjustmentID: receipt.Result.AdjustmentID,
		Quantity:     receipt.Result.Quantity,
	}, nil
}

// responseError returns ErrUnresolved for every answer that does not prove a refusal.
func responseError(method string, status int, body []byte) error {
	answer, err := decodeStateResponse(body)
	if err != nil {
		return fmt.Errorf("decode destination state: %w: %w", inventory.ErrUnresolved, err)
	}
	if method == http.MethodPost {
		switch {
		case status == http.StatusConflict && answer.State == "conflict":
			return inventory.ErrConflict
		case status == http.StatusUnprocessableEntity && answer.State == "rejected":
			return inventory.ErrRejected
		case status == http.StatusInsufficientStorage && answer.State == "capacity":
			return inventory.ErrCapacity
		case (status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge) &&
			answer.State == "malformed":
			return inventory.ErrRejected
		}
	}
	return fmt.Errorf("destination HTTP %d: %w", status, inventory.ErrUnresolved)
}
