package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

func TestPrepareConnectTunnelSetupCancellation(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	var ob adapter.Outbound = &mockOutbound{dialFunc: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	entry.Outbound.Store(&ob)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	result := prepareConnectTunnel(ctx, tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", "example.com:443")
	if result.session != nil || !errors.Is(result.upstreamErr, context.DeadlineExceeded) || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("CONNECT setup did not honor caller deadline: %v", result.upstreamErr)
	}
}

func TestLateDialCannotChangeFinishedTimings(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	conn, peer := net.Pipe()
	defer peer.Close()
	var ob adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		time.Sleep(150 * time.Millisecond)
		return conn, nil
	}}
	entry.Outbound.Store(&ob)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	timings := new(ConnectTimings)
	started := time.Now()
	result := prepareConnectTunnel(ctx, tunnelDeps{router: env.router, pool: env.pool, timings: timings}, "plat", "acct", "example.com:443")
	if result.session != nil || !errors.Is(result.upstreamErr, context.DeadlineExceeded) || time.Since(started) >= 100*time.Millisecond {
		t.Fatal("uncooperative dial ignored the setup deadline")
	}
	snapshot := *timings
	_ = peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("late connection leaked: %v", err)
	}
	if *timings != snapshot || !timings[PhaseDialFirst].Observed {
		t.Fatal("late handshake changed finished request timings")
	}
}

func TestUncooperativeDialStillLeavesFailoverBudget(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	late, latePeer := net.Pipe()
	defer latePeer.Close()
	var bad adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		time.Sleep(10 * time.Second)
		return late, nil
	}}
	entry.Outbound.Store(&bad)
	fast, fastPeer := net.Pipe()
	defer fastPeer.Close()
	second, _ := addFailoverNode(t, env, `{"type":"stub","server":"127.0.0.2","server_port":2}`, "203.0.113.11",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) { return fast, nil })
	installStickyLease(t, env.router, "hard-budget", hash, entry.GetEgressIP())
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	started := time.Now()
	result := prepareConnectTunnel(ctx, tunnelDeps{router: env.router, pool: env.pool}, "plat", "hard-budget", "example.com:443")
	if result.session == nil || result.route.NodeHash != second || time.Since(started) >= 9*time.Second {
		t.Fatalf("first uncancellable dial consumed the failover budget: %v", result.upstreamErr)
	}
	_ = result.session.upstreamConn.Close()
	result.session.use.Release()
	if stats := env.router.TargetEgressStats(); stats.FailoverAttempts != 1 || stats.FailoverSuccesses != 1 {
		t.Fatalf("hard-budget failover counters: %+v", stats)
	}
	_ = latePeer.SetReadDeadline(time.Now().Add(4 * time.Second))
	if _, err := latePeer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("late first dial connection leaked: %v", err)
	}
}

type stalledEarlyConn struct{ net.Conn }

func (*stalledEarlyConn) NeedHandshake() bool         { return true }
func (c *stalledEarlyConn) Write([]byte) (int, error) { return c.Conn.Write([]byte("handshake")) }

func TestPrepareConnectTunnelEarlyHandshakeDeadline(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	// Bound the unpatched test itself so a regression fails instead of hanging.
	_ = conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	var ob adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return &stalledEarlyConn{Conn: conn}, nil
	}}
	entry.Outbound.Store(&ob)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	result := prepareConnectTunnel(ctx, tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", "example.com:443")
	if result.session != nil {
		result.session.upstreamConn.Close()
		t.Fatal("stalled handshake succeeded")
	}
	if elapsed := time.Since(started); elapsed > 250*time.Millisecond {
		t.Fatalf("handshake ignored cancellation: %s", elapsed)
	}
}

func TestPrepareConnectTunnelExpiredBudgetDoesNotPenalizeNextNode(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	var first adapter.Outbound = &mockOutbound{dialFunc: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	entry.Outbound.Store(&first)
	secondCalls := 0
	addFailoverNode(t, env, `{"type":"stub","server":"127.0.0.2","server_port":2}`, "203.0.113.11",
		func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
			secondCalls++
			return nil, ctx.Err()
		})
	installStickyLease(t, env.router, "deadline", hash, entry.GetEgressIP())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	result := prepareConnectTunnel(ctx, tunnelDeps{router: env.router, pool: env.pool}, "plat", "deadline", "llm.atxp.ai:443")
	if result.session != nil || !errors.Is(result.upstreamErr, context.DeadlineExceeded) {
		t.Fatalf("expected setup deadline error: %+v", result)
	}
	if secondCalls != 0 || result.route.NodeHash != hash {
		t.Fatalf("expired setup dialed or blamed another node: calls=%d, route=%s", secondCalls, result.route.NodeHash.Hex())
	}
	if stats := env.router.TargetEgressStats(); stats.FailoverAttempts != 0 {
		t.Fatalf("expired setup counted an impossible failover: %+v", stats)
	}
}
