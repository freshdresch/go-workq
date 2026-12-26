package main

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"time"
)

const (
	allowedPerSecond = 10
	refusedCard      = "card_stolen"
)

var (
	errTooManyRequests = errors.New("payment API: 429 too many requests")
	errCardRefused     = errors.New("payment API: the card was refused")
	errConnectionLost  = errors.New("payment API: connection lost before the answer")
)

// paymentAPI stands for a service of someone else. It recognizes a repeated charge by its key.
type paymentAPI struct {
	database *sql.DB

	mu     sync.Mutex
	recent []time.Time
	stats  paymentStats
}

type paymentStats struct {
	Calls, LastSecond, MostInASecond int
	Running, MostRunning             int
}

func (p *paymentAPI) charge(ctx context.Context, key string, charged order) error {
	call, lastSecond := p.begin()
	defer p.end()
	// The numbers are arbitrary. They make a demonstration that repeats.
	slow, busy, lost := call%6 == 2, call%9 == 4, call%13 == 6
	delay := 150 * time.Millisecond
	if slow {
		delay = 2 * time.Second
	}
	if err := pause(ctx, delay); err != nil {
		return err
	}
	switch {
	case busy || lastSecond > allowedPerSecond:
		return errTooManyRequests
	case charged.Card == refusedCard:
		return errCardRefused
	}

	_, err := p.database.ExecContext(
		ctx, "INSERT INTO charges(idempotency_key,order_number) VALUES(?,?) ON CONFLICT DO NOTHING",
		key, charged.Number,
	)
	if err == nil && lost {
		return errConnectionLost
	}
	return err
}

func (p *paymentAPI) begin() (call, lastSecond int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recent = append(p.recent, time.Now())
	p.countRecentLocked()
	p.stats.Calls++
	p.stats.Running++
	p.stats.MostRunning = max(p.stats.MostRunning, p.stats.Running)
	return p.stats.Calls, p.stats.LastSecond
}

func (p *paymentAPI) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stats.Running--
}

func (p *paymentAPI) read() paymentStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.countRecentLocked()
	return p.stats
}

func (p *paymentAPI) countRecentLocked() {
	old := func(at time.Time) bool { return time.Since(at) > time.Second }
	p.recent = slices.DeleteFunc(p.recent, old)
	p.stats.LastSecond = len(p.recent)
	p.stats.MostInASecond = max(p.stats.MostInASecond, len(p.recent))
}
