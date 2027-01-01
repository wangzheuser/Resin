package netutil

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestDialGateBoundsConcurrency(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: 20 * time.Millisecond})
	release, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = gate.Acquire(ctx)
	if !errors.Is(err, ErrDialGateBusy) {
		t.Fatalf("second acquire error = %v, want ErrDialGateBusy", err)
	}
}

func TestDialWithSetupUsesDefaultGateAndReleasesAfterSetup(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: 20 * time.Millisecond})
	SetDefaultDialGate(gate)
	t.Cleanup(func() { SetDefaultDialGate(nil) })

	conn, peer := net.Pipe()
	defer peer.Close()
	stream, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) {
		return conn, nil
	})
	if err != nil {
		t.Fatalf("first dial: %v", err)
	}
	defer stream.Close()

	other, otherPeer := net.Pipe()
	defer otherPeer.Close()
	second, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) {
		return other, nil
	})
	if err != nil {
		t.Fatalf("gate held after setup returned: %v", err)
	}
	_ = second.Close()
}

func TestDialWithSetupLateDialHoldsGateUntilReturn(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: 20 * time.Millisecond})
	SetDefaultDialGate(gate)
	t.Cleanup(func() { SetDefaultDialGate(nil) })

	started := make(chan struct{})
	releaseDial := make(chan struct{})
	setup, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := DialWithSetup(setup, func(context.Context) (net.Conn, error) {
		close(started)
		<-releaseDial
		return nil, errors.New("late dial")
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup error = %v, want context.DeadlineExceeded", err)
	}
	<-started
	if release, err := gate.Acquire(context.Background()); !errors.Is(err, ErrDialGateBusy) {
		t.Fatalf("gate released before late dial returned: release=%v err=%v", release != nil, err)
	}
	close(releaseDial)
	deadline := time.Now().Add(time.Second)
	for {
		release, err := gate.Acquire(context.Background())
		if err == nil {
			release()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("gate still held after late dial returned: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDialGateAcquireRespectsContext(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: time.Second})
	release, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = gate.Acquire(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquire error = %v, want context.Canceled", err)
	}
}

func TestDialGateBackgroundQuotaLeavesForegroundCapacity(t *testing.T) {
	gate := NewDialGate(DialGateConfig{
		Concurrency:           2,
		BackgroundConcurrency: 1,
		WaitTimeout:           20 * time.Millisecond,
	})
	releaseBackground, err := gate.Acquire(WithBackgroundDial(context.Background()))
	if err != nil {
		t.Fatalf("first background acquire: %v", err)
	}
	defer releaseBackground()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := gate.Acquire(WithBackgroundDial(ctx)); !errors.Is(err, ErrDialGateBusy) {
		t.Fatalf("second background acquire = %v, want ErrDialGateBusy", err)
	}
	// A background slot must leave the remaining shared capacity available to
	// foreground traffic even while background work is saturated.
	releaseForeground, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatalf("foreground acquire: %v", err)
	}
	stats := gate.Snapshot()
	if stats.Active != 2 || stats.BackgroundActive != 1 || stats.BusyTotal != 1 {
		t.Fatalf("gate stats = %+v", stats)
	}
	releaseForeground()
	releaseBackground()
	stats = gate.Snapshot()
	if stats.Active != 0 || stats.BackgroundActive != 0 {
		t.Fatalf("released gate stats = %+v", stats)
	}
}

func TestDialGateReleaseIsIdempotent(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1})
	release, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	release()
	if stats := gate.Snapshot(); stats.Active != 0 {
		t.Fatalf("double release changed active count: %+v", stats)
	}
	releaseAgain, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatalf("slot unavailable after double release: %v", err)
	}
	releaseAgain()
}

func TestDialGateCanceledBeforeAcquire(t *testing.T) {
	gate := NewDialGate(DialGateConfig{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := gate.Acquire(ctx); !errors.Is(err, context.Canceled) || gate.Snapshot().AcquiredTotal != 0 {
		t.Fatalf("canceled admission: err=%v stats=%+v", err, gate.Snapshot())
	}
}

func TestDialGateConcurrentAbandonRelease(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, BackgroundConcurrency: 1, WaitTimeout: time.Second})
	for range 1000 {
		p, err := gate.acquire(WithBackgroundDial(context.Background()))
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { p.Abandon(); close(done) }()
		s := gate.Snapshot()
		p.Release()
		<-done
		p.Abandon()
		p.Release()
		if s.Active != s.LogicalActive+s.Orphaned || s.BackgroundActive != s.LogicalActive {
			t.Fatalf("inconsistent snapshot: %+v", s)
		}
		if s := gate.Snapshot(); s.Active != 0 || s.LogicalActive != 0 || s.BackgroundActive != 0 || s.Orphaned != 0 {
			t.Fatalf("leaked permit: %+v", s)
		}
	}
}

func TestCanceledDialStats(t *testing.T) {
	g := NewDialGate(DialGateConfig{Concurrency: 2})
	for _, tc := range []struct {
		protocol, key string
		background    bool
	}{{"wireguard", "background/wireguard", true}, {"private.example", "foreground/other", false}} {
		ctx := context.Background()
		if tc.background {
			ctx = WithBackgroundDial(ctx)
		}
		p, err := g.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ctx = context.WithValue(ctx, dialPermitKey{}, p)
		SetDialProtocol(ctx, tc.protocol)
		SetDialProtocol(ctx, "socks")
		p.Abandon()
		p.Abandon()
		g.pending[p] = time.Now().Add(-time.Second)
		first := g.Snapshot()
		v := first.OrphanedByProtocol[tc.key]
		if first.Active != 1 || first.LogicalActive != 0 || v.Pending != 1 || v.OldestMS < 1000 {
			t.Fatal(first)
		}
		p.Release()
		p.Release()
		last := g.Snapshot()
		v = last.OrphanedByProtocol[tc.key]
		if v.Pending != 0 || v.Returned != 1 || v.MaxReturnMS < 1000 || last.Active != 0 || first.OrphanedByProtocol[tc.key].Returned != 0 {
			t.Fatal(last)
		}
	}
	if len(g.pending) != 0 || len(g.Snapshot().OrphanedByProtocol) != 2 {
		t.Fatal(g.Snapshot())
	}
}
