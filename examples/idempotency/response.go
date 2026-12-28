package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// This file decodes the answers of the service by hand, because encoding/json accepts repeated and
// missing fields and names in the wrong case. A worker that took a damaged receipt for a success
// could lose the change.

func decodeReceiptResponse(body []byte) (receiptResponse, error) {
	if len(body) > maxResponseBytes {
		return receiptResponse{}, errors.New("receipt too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := readResponseDelimiter(decoder, '{'); err != nil {
		return receiptResponse{}, err
	}

	const (
		stateField = 1 << iota
		keyField
		codecField
		requestField
		resultField
		allFields = stateField | keyField | codecField | requestField | resultField
	)
	var receipt receiptResponse
	var seen uint8
	for decoder.More() {
		field, err := readResponseString(decoder)
		if err != nil {
			return receiptResponse{}, err
		}
		var mask uint8
		switch field {
		case "state":
			mask = stateField
		case "key":
			mask = keyField
		case "codec":
			mask = codecField
		case "request":
			mask = requestField
		case "result":
			mask = resultField
		default:
			return receiptResponse{}, fmt.Errorf("unknown receipt field %q", field)
		}
		if seen&mask != 0 {
			return receiptResponse{}, fmt.Errorf("duplicate receipt field %q", field)
		}
		seen |= mask

		switch field {
		case "state":
			receipt.State, err = readResponseString(decoder)
		case "key":
			receipt.Key, err = readResponseString(decoder)
		case "codec":
			receipt.Codec, err = readResponseString(decoder)
		case "request":
			receipt.Request, err = readRequestBytes(decoder)
		case "result":
			receipt.Result, err = readResponseResult(decoder)
		}
		if err != nil {
			return receiptResponse{}, fmt.Errorf("receipt %s: %w", field, err)
		}
	}

	if err := readResponseDelimiter(decoder, '}'); err != nil {
		return receiptResponse{}, err
	}
	if seen != allFields {
		return receiptResponse{}, errors.New("missing receipt field")
	}
	if err := responseEOF(decoder); err != nil {
		return receiptResponse{}, err
	}
	return receipt, nil
}

func readResponseResult(decoder *json.Decoder) (receiptResult, error) {
	if err := readResponseDelimiter(decoder, '{'); err != nil {
		return receiptResult{}, err
	}

	const (
		idField = 1 << iota
		quantityField
		allFields = idField | quantityField
	)
	var result receiptResult
	var seen uint8
	for decoder.More() {
		field, err := readResponseString(decoder)
		if err != nil {
			return receiptResult{}, err
		}
		var mask uint8
		switch field {
		case "adjustment_id":
			mask = idField
		case "quantity":
			mask = quantityField
		default:
			return receiptResult{}, fmt.Errorf("unknown result field %q", field)
		}
		if seen&mask != 0 {
			return receiptResult{}, fmt.Errorf("duplicate result field %q", field)
		}
		seen |= mask

		switch field {
		case "adjustment_id":
			result.AdjustmentID, err = readResponseString(decoder)
		case "quantity":
			var quantity *int64
			err = decoder.Decode(&quantity)
			if err == nil {
				if quantity == nil {
					return receiptResult{}, errors.New("null quantity")
				}
				result.Quantity = *quantity
			}
		}
		if err != nil {
			return receiptResult{}, fmt.Errorf("result %s: %w", field, err)
		}
	}

	if err := readResponseDelimiter(decoder, '}'); err != nil {
		return receiptResult{}, err
	}
	if seen != allFields {
		return receiptResult{}, errors.New("missing result field")
	}
	return result, nil
}

func decodeStateResponse(body []byte) (stateResponse, error) {
	if len(body) > maxResponseBytes {
		return stateResponse{}, errors.New("state response too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := readResponseDelimiter(decoder, '{'); err != nil {
		return stateResponse{}, err
	}
	seen := false
	var response stateResponse
	for decoder.More() {
		field, err := readResponseString(decoder)
		if err != nil {
			return stateResponse{}, err
		}
		if field != "state" {
			return stateResponse{}, fmt.Errorf("unknown state field %q", field)
		}
		if seen {
			return stateResponse{}, errors.New("duplicate state field")
		}
		seen = true
		response.State, err = readResponseString(decoder)
		if err != nil {
			return stateResponse{}, err
		}
	}

	if err := readResponseDelimiter(decoder, '}'); err != nil {
		return stateResponse{}, err
	}
	if !seen {
		return stateResponse{}, errors.New("missing state field")
	}
	if err := responseEOF(decoder); err != nil {
		return stateResponse{}, err
	}
	return response, nil
}

func readRequestBytes(decoder *json.Decoder) ([]byte, error) {
	encoded, err := readResponseString(decoder)
	if err != nil {
		return nil, err
	}
	payload, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("decode request bytes: %w", err)
	}
	if base64.StdEncoding.EncodeToString(payload) != encoded {
		return nil, errors.New("noncanonical request encoding")
	}
	return payload, nil
}

func readResponseString(decoder *json.Decoder) (string, error) {
	token, err := decoder.Token()
	if err != nil {
		return "", err
	}
	value, ok := token.(string)
	if !ok {
		return "", errors.New("expected string")
	}
	return value, nil
}

func readResponseDelimiter(decoder *json.Decoder, want json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != want {
		return fmt.Errorf("expected %q", want)
	}
	return nil
}

func responseEOF(decoder *json.Decoder) error {
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing response data")
	}
	return nil
}
