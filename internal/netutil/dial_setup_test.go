package netutil

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing/common"
	N "github.com/sagernet/sing/common/network"
)

// A parent's deadline can pass before its timer cancels this child.
type expiredSetup struct{ context.Context }

func (expiredSetup) Deadline() (time.Time, bool) { return time.Now().Add(-time.Second), true }

func TestDialWithSetupExpiredBeforeCancelPropagation(t *testing.T) {
	var calls atomic.Int32
	_, err := DialWithSetup(expiredSetup{context.Background()}, func(context.Context) (net.Conn, error) {
		calls.Add(1)
		return nil, errors.New("unexpected dial")
	})
	if calls.Load() != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired setup: calls=%d err=%v", calls.Load(), err)
	}
}

func TestDialWithSetupBoundsUncooperativeDialer(t *testing.T) {
	setup, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	started := time.Now()
	stream, err := DialWithSetup(setup, func(context.Context) (net.Conn, error) {
		time.Sleep(150 * time.Millisecond)
		return conn, nil
	})
	if stream != nil || !errors.Is(err, context.DeadlineExceeded) || time.Since(started) >= 100*time.Millisecond {
		t.Fatalf("dial ignored the actual setup budget: stream=%v err=%v elapsed=%v", stream, err, time.Since(started))
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("late dial leaked its connection: %v", err)
	}
}

func TestDialWithSetupLifetimeOutlivesBudget(t *testing.T) {
	setup, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	var lifetime context.Context
	stream, err := DialWithSetup(setup, func(ctx context.Context) (net.Conn, error) {
		lifetime = ctx
		context.AfterFunc(ctx, func() { _ = conn.Close() })
		return conn, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	<-setup.Done()
	if lifetime.Err() != nil {
		t.Fatalf("completed stream expired with setup: %v", lifetime.Err())
	}
	_ = stream.SetDeadline(time.Now().Add(time.Second))
	go func() { _, _ = io.Copy(peer, peer) }()
	if _, err := stream.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	var reply [2]byte
	if _, err := io.ReadFull(stream, reply[:]); err != nil || string(reply[:]) != "ok" {
		t.Fatalf("stream failed past setup budget: %q %v", reply, err)
	}
	_ = stream.Close()
	if lifetime.Err() == nil {
		t.Fatal("connection close did not release lifetime context")
	}
}

func TestDialWithSetupCancellationClosesReturnedConnection(t *testing.T) {
	setup, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	conn, peer := net.Pipe()
	defer peer.Close()
	start := time.Now()
	stream, err := DialWithSetup(setup, func(ctx context.Context) (net.Conn, error) {
		<-ctx.Done()
		return conn, nil
	})
	if stream != nil || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("setup cancellation contract: stream=%v err=%v", stream, err)
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("canceled setup leaked its returned connection: %v", err)
	}
}

func TestDialWithSetupErrorClosesPartialConnection(t *testing.T) {
	conn, peer := net.Pipe()
	defer peer.Close()
	want := errors.New("dial failed")
	var lifetime context.Context
	stream, err := DialWithSetup(context.Background(), func(ctx context.Context) (net.Conn, error) {
		lifetime = ctx
		return conn, want
	})
	if stream != nil || !errors.Is(err, want) || lifetime.Err() == nil {
		t.Fatalf("partial dial cleanup: stream=%v err=%v lifetime=%v", stream, err, lifetime.Err())
	}
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("failed setup leaked its partial connection: %v", err)
	}
}

type lifetimeHalfCloseConn struct {
	net.Conn
	reads, writes, closes atomic.Int32
	once                  sync.Once
}

func (c *lifetimeHalfCloseConn) CloseWrite() error { c.writes.Add(1); return nil }
func (c *lifetimeHalfCloseConn) CloseRead() error  { c.reads.Add(1); return nil }
func (*lifetimeHalfCloseConn) NeedHandshake() bool { return true }
func (c *lifetimeHalfCloseConn) Close() error {
	c.once.Do(func() { c.closes.Add(1); _ = c.Conn.Close() })
	return nil
}

func TestDialWithSetupPreservesHalfCloseAndUpstream(t *testing.T) {
	conn, peer := net.Pipe()
	defer peer.Close()
	inner := &lifetimeHalfCloseConn{Conn: conn}
	stream, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) { return inner, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if early, ok := common.Cast[N.EarlyConn](stream); !ok || !early.NeedHandshake() {
		t.Fatal("lifetime wrapper hid the upstream early-connection interface")
	}
	if err := stream.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := stream.(interface{ CloseRead() error }).CloseRead(); err != nil {
		t.Fatal(err)
	}
	if inner.reads.Load() != 1 || inner.writes.Load() != 1 || inner.closes.Load() != 0 {
		t.Fatal("half-close was swallowed or prematurely closed the stream")
	}
	_ = stream.Close()
	_ = stream.Close()
	if inner.closes.Load() != 1 {
		t.Fatal("lifetime wrapper did not close exactly once")
	}
}

func TestDialWithSetupRejectsExpiredAndNilConnections(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if stream, err := DialWithSetup(ctx, func(context.Context) (net.Conn, error) { called = true; return nil, nil }); stream != nil || !errors.Is(err, context.Canceled) || called {
		t.Fatal("expired setup invoked the outbound dial")
	}
	if stream, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) { return nil, nil }); stream != nil || err == nil {
		t.Fatal("nil successful connection was accepted")
	}
}

func TestDialWithSetupOrphanReserveKeepsPhysicalCapBounded(t *testing.T) {
	gate := NewDialGate(DialGateConfig{
		Concurrency:   4,
		OrphanReserve: 2,
		WaitTimeout:   20 * time.Millisecond,
	})
	SetDefaultDialGate(gate)
	t.Cleanup(func() { SetDefaultDialGate(nil) })

	started := make(chan struct{}, 2)
	releaseDial := make(chan struct{})
	for range 2 {
		setup, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_, err := DialWithSetup(setup, func(ctx context.Context) (net.Conn, error) {
			SetDialProtocol(ctx, "http")
			started <- struct{}{}
			<-releaseDial
			return nil, errors.New("late dial")
		})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed out setup error = %v", err)
		}
	}
	<-started
	<-started
	if stats := gate.Snapshot(); stats.Active != 2 || stats.Orphaned != 2 || stats.LogicalActive != 0 || stats.OrphanedByProtocol["foreground/http"].Pending != 2 {
		t.Fatalf("orphaned gate stats = %+v", stats)
	}

	conn, peer := net.Pipe()
	defer peer.Close()
	stream, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) {
		return conn, nil
	})
	if err != nil {
		t.Fatalf("replacement dial with orphan reserve: %v", err)
	}
	_ = stream.Close()
	deadline := time.Now().Add(time.Second)
	for {
		stats := gate.Snapshot()
		if stats.Active > 4 {
			t.Fatalf("gate exceeded bounded physical permits: %+v", stats)
		}
		if stats.Active == 2 && stats.Orphaned == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replacement dial did not release its permit: %+v", stats)
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(releaseDial)
	deadline = time.Now().Add(time.Second)
	for {
		stats := gate.Snapshot()
		if stats.Active == 0 && stats.Orphaned == 0 && stats.LogicalActive == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("late dial cleanup did not release permits: %+v", stats)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
