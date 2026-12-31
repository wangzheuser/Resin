package netutil

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
	RatePerSecond         float64
	Burst                 int
	Concurrency           int
	BackgroundConcurrency int
	OrphanReserve         int
	WaitTimeout           time.Duration
}

type DialGate struct {
	limiter             *rate.Limiter
	semaphore           chan struct{}
	logicalSemaphore    chan struct{}
	backgroundSemaphore chan struct{}
	waitTimeout         time.Duration
	mu                  sync.Mutex // Protect permit transitions and their counters together.
	stats               DialGateStats
	waiting             atomic.Int64
	busyTotal           atomic.Uint64
}

// DialGateStats reports current and cumulative pressure on outbound dial setup.
type DialGateStats struct {
	Active           int64  `json:"active"`
	LogicalActive    int64  `json:"logical_active"`
	BackgroundActive int64  `json:"background_active"`
	Orphaned         int64  `json:"orphaned"`
	Waiting          int64  `json:"waiting"`
	AcquiredTotal    uint64 `json:"acquired_total"`
	BusyTotal        uint64 `json:"busy_total"`
	OrphanedTotal    uint64 `json:"orphaned_total"`
}

type dialScopeKey struct{}

// WithBackgroundDial marks connection setup as background work. Background
// dials have their own concurrency budget and cannot consume the full shared
// budget, leaving capacity for client traffic and recovery probes.
func WithBackgroundDial(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, dialScopeKey{}, true)
}

func isBackgroundDial(ctx context.Context) bool {
	background, _ := ctx.Value(dialScopeKey{}).(bool)
	return background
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
		logicalConcurrency := cfg.Concurrency - cfg.OrphanReserve
		if logicalConcurrency < 1 {
			logicalConcurrency = 1
		}
		gate.logicalSemaphore = make(chan struct{}, logicalConcurrency)
	}
	if cfg.BackgroundConcurrency > 0 {
		gate.backgroundSemaphore = make(chan struct{}, cfg.BackgroundConcurrency)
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
	g.waiting.Add(1)
	defer g.waiting.Add(-1)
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
		g.busyTotal.Add(1)
		return fmt.Errorf("%w: %v", ErrDialGateBusy, err)
	}
	return nil
}

// Acquire waits for one new-dial token and concurrency slot.
func (g *DialGate) Acquire(ctx context.Context) (func(), error) {
	permit, err := g.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return permit.Release, nil
}

type dialPermit struct {
	gate       *DialGate
	background bool
	released   bool
	orphaned   bool
}

func (g *DialGate) acquire(ctx context.Context) (*dialPermit, error) {
	if g == nil {
		return &dialPermit{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := setupError(ctx); err != nil {
		return nil, err
	}
	g.waiting.Add(1)
	defer g.waiting.Add(-1)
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
			g.busyTotal.Add(1)
			return nil, fmt.Errorf("%w: %v", ErrDialGateBusy, err)
		}
	}
	background := isBackgroundDial(ctx)
	if background && g.backgroundSemaphore != nil {
		if err := acquireDialSemaphore(waitCtx, g.backgroundSemaphore); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			g.busyTotal.Add(1)
			return nil, fmt.Errorf("%w: %v", ErrDialGateBusy, err)
		}
	}
	if g.logicalSemaphore != nil {
		if err := acquireDialSemaphore(waitCtx, g.logicalSemaphore); err != nil {
			if background && g.backgroundSemaphore != nil {
				<-g.backgroundSemaphore
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			g.busyTotal.Add(1)
			return nil, fmt.Errorf("%w: %v", ErrDialGateBusy, err)
		}
	}
	if g.semaphore != nil {
		if err := acquireDialSemaphore(waitCtx, g.semaphore); err != nil {
			if g.logicalSemaphore != nil {
				<-g.logicalSemaphore
			}
			if background && g.backgroundSemaphore != nil {
				<-g.backgroundSemaphore
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			g.busyTotal.Add(1)
			return nil, fmt.Errorf("%w: %v", ErrDialGateBusy, err)
		}
	}
	g.mu.Lock()
	g.stats.Active++
	g.stats.LogicalActive++
	if background && g.backgroundSemaphore != nil {
		g.stats.BackgroundActive++
	}
	g.stats.AcquiredTotal++
	g.mu.Unlock()
	return &dialPermit{gate: g, background: background}, nil
}

// Abandon frees logical capacity only. The dialer still holds the physical slot.
func (p *dialPermit) Abandon() {
	if p == nil || p.gate == nil {
		return
	}
	g := p.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if p.released || p.orphaned {
		return
	}
	p.releaseLogicalLocked()
	p.orphaned = true
	g.stats.Orphaned++
	g.stats.OrphanedTotal++
}

func (p *dialPermit) releaseLogicalLocked() {
	g := p.gate
	g.stats.LogicalActive--
	if p.background && g.backgroundSemaphore != nil {
		g.stats.BackgroundActive--
		<-g.backgroundSemaphore
	}
	if g.logicalSemaphore != nil {
		<-g.logicalSemaphore
	}
}

// Release returns both logical and physical permits. Repeated calls are safe.
func (p *dialPermit) Release() {
	if p == nil || p.gate == nil {
		return
	}
	g := p.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	if p.released {
		return
	}
	p.released = true
	if p.orphaned {
		g.stats.Orphaned--
	} else {
		p.releaseLogicalLocked()
	}
	g.stats.Active--
	if g.semaphore != nil {
		<-g.semaphore
	}
}

func acquireDialSemaphore(ctx context.Context, semaphore chan struct{}) error {
	select {
	case semaphore <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot returns the gate's current usage and cumulative busy rejections.
func (g *DialGate) Snapshot() DialGateStats {
	if g == nil {
		return DialGateStats{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats
	s.Waiting = g.waiting.Load()
	s.BusyTotal = g.busyTotal.Load()
	return s

}

var defaultDialGate atomic.Pointer[DialGate]

// SetDefaultDialGate installs the process-wide gate used by DialWithSetup.
func SetDefaultDialGate(gate *DialGate) { defaultDialGate.Store(gate) }

// DefaultDialGateSnapshot returns zero values when dial gating is disabled.
func DefaultDialGateSnapshot() DialGateStats {
	gate := defaultDialGate.Load()
	if gate == nil {
		return DialGateStats{}
	}
	return gate.Snapshot()
}

func acquireDefaultDialSlot(ctx context.Context) (*dialPermit, error) {
	gate := defaultDialGate.Load()
	if gate == nil {
		return &dialPermit{}, nil
	}
	return gate.acquire(ctx)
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
