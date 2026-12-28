//go:build unix

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/freshdresch/go-workq/durable"
)

// Session is what the parent tells a child. It has everything that the model must know, too.
type Session struct {
	Dir, Log      string
	Seed, Content uint64
	Policy        durable.Policy
	Durability    durable.Durability
	Runtime       durable.RuntimeConfig
	MaxAttempts   int
	// Set holds the two periods of the Config, receipts first. DeadRetention and Retention are what
	// the session applies, with zero receipts and negative dead records for forever.
	Set           [2]time.Duration
	DeadRetention time.Duration
	Retention     time.Duration
	Pause         bool
	DefaultDelays bool // There is no RetryPolicy.
	Limits        []durable.Limit

	Newest     []uint64 // by producer, the last sequence that a session used
	MaxPayload int
	Keys       int // number of serial keys, 0 for none
	Priorities bool
	Jobs       int // number of payloads that records share, 0 for none

	Run         time.Duration
	End         string // kill, abort, close, closecanceled, cancel, drain, quiet, or stage
	OpenTimeout time.Duration
	Submitters  int
	Consumers   int
	Worker      bool // The consumers use worker.Run.
	Leak        bool // Some records stay held until the session ends.
	Peek        bool // LookupRecord gives the time of each start.
	Cancels     int  // In percent, how often a holder and others cancel a record. 0 is never.

	Offline        string // inspect, maintain, resize, durability, or empty for Open
	NextPolicy     durable.Policy
	UUID           durable.UUID
	NextDurability durable.Durability
}

// Event is one line of the log. The child writes an "op" before a call and a "res" after it. Times
// are in ns since 1970, except where a comment says ms, which is the precision of the store.
type Event struct {
	Time     int64
	Kind     string
	Serial   int32            `json:",omitempty"` // of a call or, for "got", the token of the attempt
	Command  string           `json:",omitempty"`
	Records  []recordRef      `json:",omitempty"`
	Tokens   []int32          `json:",omitempty"`
	Variants []int            `json:",omitempty"`
	Maximums []int            `json:",omitempty"`
	RunAt    []int64          `json:",omitempty"` // of each entry, or in ms of each record
	Sizes    []int64          `json:",omitempty"` // of the payloads of a submission
	Delay    int64            `json:",omitempty"`
	Final    bool             `json:",omitempty"`
	Decision durable.Decision `json:",omitempty"`
	Code     string           `json:",omitempty"` // of the error
	Text     string           `json:",omitempty"`
	Attempt  int              `json:",omitempty"`
	Dead     bool             `json:",omitempty"`
	Held     bool             `json:",omitempty"`
	Blocking bool             `json:",omitempty"`
	Priority int              `json:",omitempty"`
	Times    [][2]int64       `json:",omitempty"` // in ms, 0 for none, accepted and finished or failed
	At       int64            `json:",omitempty"` // in ms for the due time of a result
	Statuses []int            `json:",omitempty"`
	Skips    []Skip           `json:",omitempty"`
	Pool     int32            `json:",omitempty"` // Serial of the worker.Run of a handler
	Limits   []int            `json:",omitempty"` // limitID of each entry or record
	Began    int64            `json:",omitempty"` // when the call began
	Since    []int64          `json:",omitempty"` // of each record, or the times of one
	Stops    []bool           `json:",omitempty"` // of each record
	FreesKey []bool           `json:",omitempty"` // of each entry with a key, or each record
	Canceled []bool           `json:",omitempty"` // of each record
	Cause    string           `json:",omitempty"` // "canceled" for worker.ErrCanceled

	// WasCanceled says that an attempt that ended, or that of a Failure, was of a canceled record.
	WasCanceled bool `json:",omitempty"`

	Explained  *Explained           `json:",omitempty"`
	Snapshot   *durable.Snapshot    `json:",omitempty"`
	LimitStats []durable.LimitStats `json:",omitempty"`
	Store      *durable.StoreInfo   `json:",omitempty"`

	// Closed says whether the channel of each watched delivery was closed when the event was logged.
	Closed  []bool `json:",omitempty"`
	watched []durable.Delivery
}

// from returns the earliest time in ms that the queue can store after the event. It rounds some
// down, and a step of the wall clock below clockStep can have set them back.
func (e Event) from() int64 { return (e.Time - int64(clockStep)) / 1e6 }

// readLog returns the events of a session. A kill can cut the last line, which is then left out, or
// come before the child made the file.
func readLog(path string) ([]Event, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var events []Event
	for line := range bytes.Lines(raw) {
		if !bytes.HasSuffix(line, []byte("\n")) {
			break
		}
		var event Event
		if err := json.Unmarshal(line, &event); err != nil {
			return nil, fmt.Errorf("line %d of %s: %w", len(events)+1, path, err)
		}
		events = append(events, event)
	}
	return events, nil
}

func find(events []Event, kind string) *Event {
	index := slices.IndexFunc(events, func(event Event) bool { return event.Kind == kind })
	if index < 0 {
		return nil
	}
	return &events[index]
}
