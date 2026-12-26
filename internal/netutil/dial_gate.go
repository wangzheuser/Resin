package netutil

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

// ErrDialGateBusy means a new outbound connection could not obtain a slot
// before the caller's bounded wait expired.
var ErrDialGateBusy = errors.New("outbound dial gate busy")

// DialGateConfig bounds new outbound connection setup. Established streams do
// not hold a slot after DialWithSetup returns.
type DialGateConfig struct {
	RatePerSecond float64
	Burst         int
	Concurrency   int
	WaitTimeout   time.Duration
}

type DialGate struct {
	limiter     *rate.Limiter
	semaphore   chan struct{}
	waitTimeout time.Duration
}

// NewDialGate creates a bounded gate. Non-positive limits disable that part of
// the gate so tests and explicitly unlimited deployments retain old behavior.
func NewDialGate(cfg DialGateConfig) *DialGate {
	gate := &DialGate{waitTimeout: cfg.WaitTimeout}
	if cfg.RatePerSecond > 0 {
		burst := cfg.Burst
		if burst <= 0 {
			burst = 1
		}
		gate.limiter = rate.NewLimiter(rate.Limit(cfg.RatePerSecond), burst)
	}
	if cfg.Concurrency > 0 {
		gate.semaphore = make(chan struct{}, cfg.Concurrency)
	}
	return gate
}

// WaitToken consumes one new-dial rate token without taking a concurrency slot.
func (g *DialGate) WaitToken(ctx context.Context) error {
	if g == nil || g.limiter == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if g.waitTimeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, g.waitTimeout)
		defer cancel()
	}
	if err := g.limiter.Wait(waitCtx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: %v", ErrDialGateBusy, err)
	}
	return nil
}

// Acquire waits for one new-dial token and concurrency slot.
func (g *DialGate) Acquire(ctx context.Context) (func(), error) {
	if g == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if g.waitTimeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, g.waitTimeout)
		defer cancel()
	}
	if g.limiter != nil {
		if err := g.limiter.Wait(waitCtx); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: %v", ErrDialGateBusy, err)
		}
	}
	if g.semaphore == nil {
		return func() {}, nil
	}
	select {
	case g.semaphore <- struct{}{}:
		return func() { <-g.semaphore }, nil
	case <-waitCtx.Done():
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: %v", ErrDialGateBusy, waitCtx.Err())
	}
}

var defaultDialGate atomic.Pointer[DialGate]

// SetDefaultDialGate installs the process-wide gate used by DialWithSetup.
func SetDefaultDialGate(gate *DialGate) { defaultDialGate.Store(gate) }

func acquireDefaultDialSlot(ctx context.Context) (func(), error) {
	gate := defaultDialGate.Load()
	if gate == nil {
		return func() {}, nil
	}
	return gate.Acquire(ctx)
}

// WaitDefaultDialToken consumes one rate token for an extra physical dial,
// such as a relay candidate retry that shares an outer concurrency slot.
func WaitDefaultDialToken(ctx context.Context) error {
	gate := defaultDialGate.Load()
	if gate == nil {
		return nil
	}
	return gate.WaitToken(ctx)
}
