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
	goodCard         = "card_good"
	refusedCard      = "card_stolen"

	reportTime = 500 * time.Millisecond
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
	Calls             int
	CallsInLastSecond int
	MostInASecond     int
	Running           int
	MostRunning       int
}

func (p *paymentAPI) charge(ctx context.Context, key string, charged order) error {
	call, callsInLastSecond := p.begin()
	defer p.end()

	// The numbers are arbitrary. They make a demonstration that repeats.
	slow := call%6 == 2
	busy := call%9 == 4
	connectionLost := call%13 == 6

	delay := 150 * time.Millisecond
	if slow {
		delay = 2 * time.Second
	}
	if err := pause(ctx, delay); err != nil {
		return err
	}

	switch {
	case busy || callsInLastSecond > allowedPerSecond:
		return errTooManyRequests
	case charged.Card == refusedCard:
		return errCardRefused
	}

	_, err := p.database.ExecContext(
		ctx, "INSERT INTO charges(idempotency_key,order_number) VALUES(?,?) ON CONFLICT DO NOTHING",
		key, charged.Number,
	)
	if err == nil && connectionLost {
		return errConnectionLost
	}
	return err
}

func (p *paymentAPI) begin() (call, callsInLastSecond int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recent = append(p.recent, time.Now())
	p.countRecentLocked()
	p.stats.Calls++
	p.stats.Running++
	p.stats.MostRunning = max(p.stats.MostRunning, p.stats.Running)
	return p.stats.Calls, p.stats.CallsInLastSecond
}

func (p *paymentAPI) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stats.Running--
}

func (p *paymentAPI) snapshot() paymentStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.countRecentLocked()
	return p.stats
}

func (p *paymentAPI) countRecentLocked() {
	old := func(at time.Time) bool { return time.Since(at) > time.Second }
	p.recent = slices.DeleteFunc(p.recent, old)
	p.stats.CallsInLastSecond = len(p.recent)
	p.stats.MostInASecond = max(p.stats.MostInASecond, len(p.recent))
}

// orderEvery stands for customers. The card of mallory is always refused.
func (s *teaShop) orderEvery(ctx context.Context, interval time.Duration) {
	names := []string{"ada", "alan", "barbara", "donald", "edsger", "frances", "grace", "mallory"}
	for count := 0; pause(ctx, interval) == nil; count++ {
		placed := order{
			Number: newOrderNumber(), Customer: names[count%len(names)],
			Card: goodCard, Cents: int64(450 * (1 + count%5)),
		}
		if placed.Customer == "mallory" {
			placed.Card = refusedCard
		}
		if err := s.place(ctx, placed); err != nil && ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "order not placed", "order", placed.Number, "err", err)
		}
	}
}

func pause(ctx context.Context, delay time.Duration) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(delay):
		return nil
	}
}
