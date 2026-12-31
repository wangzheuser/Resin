package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	ws "github.com/sagernet/ws"
)

type connectTestEarlyConn struct {
	net.Conn
	handshakeErr error
	handshakes   atomic.Int32
	closed       atomic.Bool
}

func TestPrepareConnectTunnelLocalResourceExhaustionDoesNotFailover(t *testing.T) {
	env := newProxyE2EEnv(t)
	firstHash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	firstEntry, ok := env.pool.GetEntry(firstHash)
	if !ok {
		t.Fatal("initial node not found")
	}
	var firstOutbound adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, netutil.ErrDialGateBusy
	}}
	firstEntry.Outbound.Store(&firstOutbound)

	var secondCalls atomic.Int32
	addFailoverNode(
		t,
		env,
		`{"type":"stub","server":"127.0.0.2","server_port":2}`,
		"203.0.113.11",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			secondCalls.Add(1)
			return nil, errors.New("must not retry")
		},
	)
	installStickyLease(t, env.router, "acct-local", firstHash, firstEntry.GetEgressIP())

	result := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool, health: env.pool},
		"plat",
		"acct-local",
		"example.com:443",
	)
	if result.proxyErr != ErrLocalResourceExhausted {
		t.Fatalf("proxyErr = %v, want ErrLocalResourceExhausted", result.proxyErr)
	}
	if secondCalls.Load() != 0 {
		t.Fatalf("replacement dials = %d, want 0", secondCalls.Load())
	}
	if firstEntry.FailureCount.Load() != 0 {
		t.Fatalf("failure count = %d, want 0", firstEntry.FailureCount.Load())
	}
	if stats := env.router.TargetEgressStats(); stats.FailoverAttempts != 0 {
		t.Fatalf("failover attempts = %d, want 0", stats.FailoverAttempts)
	}
}

var _ N.EarlyConn = (*connectTestEarlyConn)(nil)

func (c *connectTestEarlyConn) NeedHandshake() bool {
	return c.handshakes.Load() == 0
}

func (c *connectTestEarlyConn) Write(payload []byte) (int, error) {
	if c.NeedHandshake() {
		c.handshakes.Add(1)
		if c.handshakeErr != nil {
			return 0, c.handshakeErr
		}
	}
	if len(payload) == 0 {
		return 0, nil
	}
	return c.Conn.Write(payload)
}

func (c *connectTestEarlyConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func newConnectTestEarlyConn(handshakeErr error) (*connectTestEarlyConn, net.Conn) {
	conn, peer := net.Pipe()
	return &connectTestEarlyConn{Conn: conn, handshakeErr: handshakeErr}, peer
}

func waitForNodeFailureCount(t *testing.T, entry *node.NodeEntry, want int32) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if entry.FailureCount.Load() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("node failure count = %d, want at least %d", entry.FailureCount.Load(), want)
}

func addFailoverNode(
	t *testing.T,
	env *proxyE2EEnv,
	raw string,
	ip string,
	dial func(context.Context, string, M.Socksaddr) (net.Conn, error),
) (node.Hash, *node.NodeEntry) {
	t.Helper()
	rawOptions := json.RawMessage(raw)
	hash := node.HashFromRawOptions(rawOptions)
	sub, ok := env.subMgr.Get("sub-1")
	if !ok {
		t.Fatal("test subscription not found")
	}
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"tag"}})
	env.pool.AddNodeFromSub(hash, rawOptions, sub.ID)
	entry, ok := env.pool.GetEntry(hash)
	if !ok {
		t.Fatal("test node not found")
	}
	var outbound adapter.Outbound = &mockOutbound{dialFunc: dial}
	entry.Outbound.Store(&outbound)
	entry.SetEgressIP(netip.MustParseAddr(ip))
	entry.LatencyTable.Update("atxp.ai", 20*time.Millisecond, 10*time.Minute)
	env.pool.RecordResult(hash, true)
	env.pool.NotifyNodeDirty(hash)
	return hash, entry
}

func installStickyLease(
	t *testing.T,
	router *routing.Router,
	account string,
	hash node.Hash,
	ip netip.Addr,
) {
	t.Helper()
	now := time.Now()
	if err := router.UpsertLease(model.Lease{
		PlatformID:     "plat-id",
		Account:        account,
		NodeHash:       hash.Hex(),
		EgressIP:       ip.String(),
		CreatedAtNs:    now.UnixNano(),
		ExpiryNs:       now.Add(time.Hour).UnixNano(),
		LastAccessedNs: now.UnixNano(),
	}); err != nil {
		t.Fatalf("install sticky lease: %v", err)
	}
}

func TestPrepareConnectTunnelRetriesOnceWithDifferentEgress(t *testing.T) {
	env := newProxyE2EEnv(t)
	firstHash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	firstEntry, ok := env.pool.GetEntry(firstHash)
	if !ok {
		t.Fatal("initial node not found")
	}
	var firstCalls atomic.Int32
	var firstOutbound adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		firstCalls.Add(1)
		return nil, errors.New("connection refused")
	}}
	firstEntry.Outbound.Store(&firstOutbound)

	var secondCalls atomic.Int32
	var peer net.Conn
	secondHash, secondEntry := addFailoverNode(
		t,
		env,
		`{"type":"stub","server":"127.0.0.2","server_port":2}`,
		"203.0.113.11",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			secondCalls.Add(1)
			conn, other := net.Pipe()
			peer = other
			return conn, nil
		},
	)
	defer func() {
		if peer != nil {
			_ = peer.Close()
		}
	}()
	installStickyLease(t, env.router, "acct", firstHash, firstEntry.GetEgressIP())

	result := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool},
		"plat",
		"acct",
		"llm.atxp.ai:443",
	)
	if result.session == nil {
		t.Fatalf("failover did not recover: proxyErr=%v upstreamErr=%v", result.proxyErr, result.upstreamErr)
	}
	defer result.session.upstreamConn.Close()
	if firstCalls.Load() != 1 || secondCalls.Load() != 1 {
		t.Fatalf("dial calls = %d/%d, want 1/1", firstCalls.Load(), secondCalls.Load())
	}
	if result.route.NodeHash != secondHash || result.route.EgressIP != secondEntry.GetEgressIP() {
		t.Fatalf("final route = %s/%s, want %s/%s", result.route.NodeHash.Hex(), result.route.EgressIP, secondHash.Hex(), secondEntry.GetEgressIP())
	}
	stats := env.router.TargetEgressStats()
	if stats.FailoverAttempts != 1 || stats.FailoverSuccesses != 1 || stats.FailoverFailures != 0 {
		t.Fatalf("unexpected failover stats: %+v", stats)
	}
}

func TestPrepareConnectTunnelPrefersRecentSuccessOnRetry(t *testing.T) {
	env := newProxyE2EEnv(t)
	plat, _ := env.pool.GetPlatform("plat-id")
	var first node.Hash
	plat.View().Range(func(h node.Hash) bool { first = h; return false })
	entry, _ := env.pool.GetEntry(first)
	timeout := func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, context.DeadlineExceeded
	}
	setProxyE2EOutboundDialFunc(t, env, timeout)
	addFailoverNode(t, env, `{"type":"direct","server":"unknown.invalid"}`, "192.0.2.131", timeout)
	good, known := addFailoverNode(t, env, `{"type":"direct","server":"known.invalid"}`, "192.0.2.132",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			conn, peer := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			return conn, nil
		})
	env.pool.RebuildPlatform(plat)
	if plat.View().Size() != 3 {
		t.Fatal("expected three distinct candidates")
	}
	const target = "example.org:443"
	installStickyLease(t, env.router, "acct", first, entry.GetEgressIP())
	env.router.RecordTargetEgressSuccess(routing.RouteResult{PlatformID: plat.ID, EgressIP: known.GetEgressIP()}, target)
	result := prepareConnectTunnel(context.Background(), tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", target)
	if result.session == nil {
		t.Fatal("retry did not recover")
	}
	defer result.session.upstreamConn.Close()
	defer result.session.use.Release()
	stats := env.router.TargetEgressStats()
	if result.route.NodeHash != good || stats.FailoverAttempts != 1 || stats.FailoverSuccesses != 1 {
		t.Fatal("expected exactly one retry on known working exit")
	}
}

func TestConnectRetrySelectionChangesBeforeDial(t *testing.T) {
	for _, mode := range []string{"stale", "refreshed", "after_selection", "no_alternative", "first_expired", "second_expired"} {
		t.Run(mode, func(t *testing.T) {
			env := newProxyE2EEnv(t)
			p, _ := env.pool.GetPlatform("plat-id")
			var first node.Hash
			p.View().Range(func(h node.Hash) bool { first = h; return false })
			a, _ := env.pool.GetEntry(first)
			var firstDials, wrongDials, alternativeDials atomic.Int32
			setProxyE2EOutboundDialFunc(t, env, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
				firstDials.Add(1)
				return nil, context.DeadlineExceeded
			})
			preferred, b := addFailoverNode(t, env, `{"type":"direct","server":"old.invalid"}`, "192.0.2.131",
				func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					wrongDials.Add(1)
					return nil, errors.New("unexpected dial")
				})
			other, c := addFailoverNode(t, env, `{"type":"direct","server":"live.invalid"}`, "192.0.2.132",
				func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					alternativeDials.Add(1)
					conn, peer := net.Pipe()
					peer.Close()
					return conn, nil
				})
			env.pool.RebuildPlatform(p)
			const dst = "example.org:443"
			installStickyLease(t, env.router, "sticky", first, a.GetEgressIP())
			env.router.RecordTargetEgressSuccess(routing.RouteResult{PlatformID: p.ID, EgressIP: b.GetEgressIP()}, dst)
			switch mode {
			case "stale", "refreshed", "no_alternative":
				b.RecordHealth(false, 1)
				if mode == "refreshed" {
					env.pool.NotifyNodeDirty(preferred)
				}
				if mode == "no_alternative" {
					c.RecordHealth(false, 1)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			timings := new(ConnectTimings)
			var last routing.RouteResult
			deps := tunnelDeps{router: env.router, pool: env.pool, timings: timings, onRoute: func(r routing.RouteResult) {
				last = r
				if mode == "after_selection" && r.NodeHash == preferred {
					b.RecordHealth(false, 1)
				}
				if mode == "first_expired" || mode == "second_expired" && r.NodeHash == preferred {
					<-ctx.Done()
				}
			}}
			res := prepareConnectTunnel(ctx, deps, "plat", "sticky", dst)
			lease := env.router.ReadLease(model.LeaseKey{PlatformID: p.ID, Account: "sticky"})
			if wrongDials.Load() != 0 || firstDials.Load() != 1 && mode != "first_expired" {
				t.Fatal("invalid or repeated dial")
			}
			switch mode {
			case "first_expired", "second_expired":
				firstExpired := mode == "first_expired"
				if res.proxyErr != ErrUpstreamTimeout || lease == nil || lease.NodeHash != last.NodeHash.Hex() ||
					(firstDials.Load() == 0) != firstExpired || timings[PhaseDialFirst].Observed == firstExpired ||
					timings[PhaseDialSecond].Observed || env.router.RecordTargetEgressFailure(last, dst, "timeout") {
					t.Fatal("unused route was dialed, penalized or lost its lease")
				}
				if !firstExpired && !env.router.RecordTargetEgressFailure(routing.RouteResult{PlatformID: p.ID, EgressIP: a.GetEgressIP()}, dst, "timeout") {
					t.Fatal("real first timeout was ignored")
				}
			case "no_alternative":
				if res.proxyErr != ErrUpstreamTimeout || lease != nil || alternativeDials.Load() != 0 {
					t.Fatal("expected rejection without a replacement lease")
				}
			default:
				if res.session == nil || res.route.NodeHash != other || alternativeDials.Load() != 1 || lease == nil || lease.NodeHash != other.Hex() {
					t.Fatal("healthy alternative not dialed and leased exactly once")
				}
				res.session.upstreamConn.Close()
				res.session.use.Release()
			}
		})
	}
}

func TestPrepareConnectTunnelRetriesEarlyHandshakeFailureBeforeCommit(t *testing.T) {
	env := newProxyE2EEnv(t)
	firstHash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	firstEntry, ok := env.pool.GetEntry(firstHash)
	if !ok {
		t.Fatal("initial node not found")
	}
	firstConn, firstPeer := newConnectTestEarlyConn(ws.StatusError(404))
	defer firstPeer.Close()
	var firstOutbound adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return firstConn, nil
	}}
	firstEntry.Outbound.Store(&firstOutbound)

	secondConn, secondPeer := newConnectTestEarlyConn(nil)
	defer secondPeer.Close()
	secondHash, secondEntry := addFailoverNode(
		t,
		env,
		`{"type":"stub","server":"127.0.0.2","server_port":2}`,
		"203.0.113.11",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			return secondConn, nil
		},
	)
	installStickyLease(t, env.router, "acct-early", firstHash, firstEntry.GetEgressIP())

	result := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool, health: env.pool},
		"plat",
		"acct-early",
		"llm.atxp.ai:443",
	)
	if result.session == nil {
		t.Fatalf("early-handshake failover did not recover: proxyErr=%v upstreamErr=%v", result.proxyErr, result.upstreamErr)
	}
	if !result.failover {
		t.Fatal("missing failover observation")
	}
	defer result.session.upstreamConn.Close()
	waitForNodeFailureCount(t, firstEntry, 1)
	if firstConn.handshakes.Load() != 1 || !firstConn.closed.Load() {
		t.Fatalf("failed early connection handshake/close = %d/%v, want 1/true", firstConn.handshakes.Load(), firstConn.closed.Load())
	}
	if secondConn.handshakes.Load() != 1 {
		t.Fatalf("replacement early connection handshakes = %d, want 1", secondConn.handshakes.Load())
	}
	if result.route.NodeHash != secondHash || result.route.EgressIP != secondEntry.GetEgressIP() {
		t.Fatalf("final route = %s/%s, want %s/%s", result.route.NodeHash.Hex(), result.route.EgressIP, secondHash.Hex(), secondEntry.GetEgressIP())
	}
	stats := env.router.TargetEgressStats()
	if stats.FailoverAttempts != 1 || stats.FailoverSuccesses != 1 || stats.FailoverFailures != 0 {
		t.Fatalf("unexpected failover stats: %+v", stats)
	}
}

func TestPrepareConnectTunnelRejectsAllEarlyHandshakeFailuresBeforeCommit(t *testing.T) {
	env := newProxyE2EEnv(t)
	firstHash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	firstEntry, ok := env.pool.GetEntry(firstHash)
	if !ok {
		t.Fatal("initial node not found")
	}
	firstConn, firstPeer := newConnectTestEarlyConn(ws.StatusError(404))
	defer firstPeer.Close()
	var firstOutbound adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return firstConn, nil
	}}
	firstEntry.Outbound.Store(&firstOutbound)

	secondConn, secondPeer := newConnectTestEarlyConn(ws.StatusError(404))
	defer secondPeer.Close()
	_, secondEntry := addFailoverNode(
		t,
		env,
		`{"type":"stub","server":"127.0.0.3","server_port":3}`,
		"203.0.113.12",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			return secondConn, nil
		},
	)
	installStickyLease(t, env.router, "acct-all-early", firstHash, firstEntry.GetEgressIP())

	result := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool, health: env.pool},
		"plat",
		"acct-all-early",
		"llm.atxp.ai:443",
	)
	if result.session != nil || result.proxyErr == nil {
		t.Fatalf("all early handshakes failed but tunnel was prepared: %+v", result)
	}
	waitForNodeFailureCount(t, firstEntry, 1)
	waitForNodeFailureCount(t, secondEntry, 1)
	if firstConn.handshakes.Load() != 1 || secondConn.handshakes.Load() != 1 {
		t.Fatalf("early handshakes = %d/%d, want 1/1", firstConn.handshakes.Load(), secondConn.handshakes.Load())
	}
	if !firstConn.closed.Load() || !secondConn.closed.Load() {
		t.Fatalf("failed early connections closed = %v/%v, want true/true", firstConn.closed.Load(), secondConn.closed.Load())
	}
	stats := env.router.TargetEgressStats()
	if stats.FailoverAttempts != 1 || stats.FailoverFailures != 1 || stats.FailoverSuccesses != 0 {
		t.Fatalf("unexpected failover stats: %+v", stats)
	}
}

func TestPrepareConnectTunnelStopsAfterSecondDialFailure(t *testing.T) {
	env := newProxyE2EEnv(t)
	firstHash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	firstEntry, ok := env.pool.GetEntry(firstHash)
	if !ok {
		t.Fatal("initial node not found")
	}
	var calls atomic.Int32
	failingDial := func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		calls.Add(1)
		return nil, errors.New("unexpected EOF")
	}
	var firstOutbound adapter.Outbound = &mockOutbound{dialFunc: failingDial}
	firstEntry.Outbound.Store(&firstOutbound)
	addFailoverNode(
		t,
		env,
		`{"type":"stub","server":"127.0.0.3","server_port":3}`,
		"203.0.113.12",
		failingDial,
	)
	installStickyLease(t, env.router, "acct-two", firstHash, firstEntry.GetEgressIP())

	result := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool},
		"plat",
		"acct-two",
		"llm.atxp.ai:443",
	)
	if result.session != nil || result.proxyErr == nil {
		t.Fatalf("second failure should terminate: %+v", result)
	}
	if calls.Load() != 2 {
		t.Fatalf("dial calls = %d, want exactly 2", calls.Load())
	}
	stats := env.router.TargetEgressStats()
	if stats.FailoverAttempts != 1 || stats.FailoverFailures != 1 {
		t.Fatalf("unexpected failover stats: %+v", stats)
	}
}

func TestPostCommitFailureInvalidatesLeaseWithoutReplay(t *testing.T) {
	env := newProxyE2EEnv(t)
	firstHash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	firstEntry, ok := env.pool.GetEntry(firstHash)
	if !ok {
		t.Fatal("initial node not found")
	}
	var calls atomic.Int32
	var peer net.Conn
	var firstOutbound adapter.Outbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		calls.Add(1)
		conn, other := net.Pipe()
		peer = other
		return conn, nil
	}}
	firstEntry.Outbound.Store(&firstOutbound)
	secondHash, secondEntry := addFailoverNode(
		t,
		env,
		`{"type":"stub","server":"127.0.0.4","server_port":4}`,
		"203.0.113.14",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) {
			return nil, errors.New("unused")
		},
	)
	installStickyLease(t, env.router, "acct-post", firstHash, firstEntry.GetEgressIP())

	result := prepareConnectTunnel(
		context.Background(),
		tunnelDeps{router: env.router, pool: env.pool},
		"plat",
		"acct-post",
		"llm.atxp.ai:443",
	)
	if result.session == nil {
		t.Fatalf("prepare failed: %v", result.proxyErr)
	}
	result.session.recordResult(false, "eof", true)
	if lease := env.router.ReadLease(model.LeaseKey{PlatformID: "plat-id", Account: "acct-post"}); lease == nil {
		t.Fatal("first post-commit failure must retain the sticky lease")
	}
	result.session.recordResult(false, "eof", true)
	_ = result.session.upstreamConn.Close()
	if peer != nil {
		_ = peer.Close()
	}
	if calls.Load() != 1 {
		t.Fatalf("post-commit failure replayed the request: calls=%d", calls.Load())
	}
	if lease := env.router.ReadLease(model.LeaseKey{PlatformID: "plat-id", Account: "acct-post"}); lease != nil {
		t.Fatalf("failed post-commit lease was not invalidated: %+v", lease)
	}
	if stats := env.router.TargetEgressStats(); stats.FailoverAttempts != 0 {
		t.Fatalf("post-commit path must not count a pre-commit retry: %+v", stats)
	}
	next, err := env.router.RouteRequest("plat", "acct-post", "llm.atxp.ai:443")
	if err != nil {
		t.Fatalf("route after post-commit failure: %v", err)
	}
	if next.NodeHash != secondHash || next.EgressIP != secondEntry.GetEgressIP() {
		t.Fatalf("next route reused failed egress: %+v", next)
	}
}

func TestDialDecisionLogRedaction(t *testing.T) {
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	route := routing.RouteResult{PlatformID: "private-platform", EgressIP: netip.MustParseAddr("203.0.113.8"), LeaseCreated: true, SelectionLoad: 5}
	logDialDecision(44, 1, route, "dial", "timeout", true, 2)
	logRouteFailover("retry", route, routing.RouteResult{}, "example.org:443", "timeout", 44)
	if buf.Len() != 0 {
		t.Fatal("unsampled decision was logged")
	}
	logDialDecision(64, 1, route, "dial", "timeout", true, 2)
	logRouteFailover("retry", route, routing.RouteResult{}, "example.org:443", "timeout", 64)
	out := buf.String()
	for _, secret := range []string{"private-platform", "203.0.113.8", "example.org"} {
		if strings.Contains(out, secret) {
			t.Fatal("raw identity in logs")
		}
	}
	for _, key := range []string{"id=64", "target_hash=" + routing.RouteLogHash("example.org"), "attempt=1", "load=5", "eligible_alternatives=2", "lease_created=true", "platform_hash="} {
		if !strings.Contains(out, key) {
			t.Fatalf("missing %s", key)
		}
	}
}
