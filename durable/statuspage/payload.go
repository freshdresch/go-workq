package statuspage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/freshdresch/go-workq/durable"
)

const (
	readPayloadBytes durable.Bytes = 64 << 10
	shownBytes                     = 256 << 10
	// maxDepth keeps the indentation from multiplying the size of a hostile payload.
	maxDepth = 32
)

type payloadText struct {
	Hidden bool
	// Problem is set if there is no Text.
	Problem string
	Text    string
	// TextCut means that the page shows only the beginning of what the format returned.
	TextCut    bool
	Read, Size durable.Bytes
}

type formatFunc func(context.Context, durable.Payload) string

func newPayloadText(
	ctx context.Context,
	payload durable.Payload,
	format formatFunc,
) (result payloadText) {
	defer func() {
		if recovered := recover(); recovered != nil {
			text := fmt.Sprintf("Config.FormatPayload panicked: %v", recovered)
			result = payloadText{Problem: text[:min(len(text), 1024)]}
		}
	}()
	result.Read, result.Size = durable.Bytes(len(payload.Data)), payload.Size
	text := format(ctx, payload)
	result.TextCut = len(text) > shownBytes
	result.Text = text[:min(len(text), shownBytes)]
	return result
}

// JSON is a Config.FormatPayload that indents JSON. It returns anything else as a quoted Go string,
// and also JSON that is nested more than 32 deep, so it can show any payload. If the payload was cut,
// it returns the part as it is, or quoted if that is not valid UTF-8.
func JSON(_ context.Context, payload durable.Payload) string {
	if durable.Bytes(len(payload.Data)) < payload.Size {
		return cutText(payload.Data)
	}
	if depth(payload.Data) > maxDepth {
		return strconv.Quote(string(payload.Data))
	}
	var indented bytes.Buffer
	if err := json.Indent(&indented, payload.Data, "", "  "); err != nil {
		return strconv.Quote(string(payload.Data))
	}
	return indented.String()
}

// cutText leaves out a character at the end that the cut has split.
func cutText(data []byte) string {
	for left := range min(utf8.UTFMax, len(data)+1) {
		if whole := data[:len(data)-left]; utf8.Valid(whole) {
			return string(whole)
		}
	}
	return strconv.Quote(string(data))
}

// depth is right only for valid JSON. Indent refuses the rest.
func depth(payload []byte) int {
	current, deepest, inString := 0, 0, false
	for index := 0; index < len(payload); index++ {
		switch char := payload[index]; {
		case inString && char == '\\':
			index++
		case char == '"':
			inString = !inString
		case inString:
		case char == '[' || char == '{':
			current++
			deepest = max(deepest, current)
		case char == ']' || char == '}':
			current--
		}
	}
	return deepest
}
