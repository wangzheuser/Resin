package proxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	M "github.com/sagernet/sing/common/metadata"
)

func verifyAllocationNodes(env *proxyE2EEnv) {
	now := time.Now()
	env.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		entry.RecordEgressVerification(entry.GetEgressIP(), now, true)
		return true
	})
}

func allocationEnv(t *testing.T, policy platform.AllocationPolicy) *proxyE2EEnv {
	t.Helper()
	env := newProxyE2EEnv(t)
	addProxySessionTestNode(t, env, `{"type":"stub","server":"127.0.0.2","server_port":2}`, "203.0.113.20")
	verifyAllocationNodes(env)
	plat := platform.NewPlatform("plat-id", "plat", nil, nil)
	plat.StickyTTLNs = int64(time.Hour)
	plat.AllocationPolicy = policy
	if err := env.pool.ReplacePlatform(plat); err != nil {
		t.Fatal(err)
	}
	return env
}

func TestAllocationBrowserSessionSharesCursor(t *testing.T) {
	env := allocationEnv(t, platform.AllocationPolicyRoundRobinIP)
	mgr := newTestProxySessionManager(t, env, 25000, 26000)
	a, err := env.router.RouteRequest("plat", "acct", "example.com")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.router.RouteRequest("plat", "acct", "example.com"); err != nil {
		t.Fatal(err)
	}
	b, err := mgr.Create(ProxySessionCreateRequest{PlatformName: "plat", TTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if a.EgressIP.String() == b.EgressIP {
		t.Fatal("session did not share allocation cursor")
	}
	l := env.router.ReadLease(model.LeaseKey{PlatformID: b.PlatformID, Account: b.Account})
	if l == nil || l.ExpiryNs-l.CreatedAtNs != int64(time.Minute) || l.EgressIP != b.EgressIP {
		t.Fatal(l)
	}
	if err := mgr.Release(b.PlatformName, b.ID); err != nil {
		t.Fatal(err)
	}
	if env.router.LeaseCount(b.PlatformID) != 1 {
		t.Fatal("session leak")
	}
}

func TestAllocationSessionFailedListenRollsBack(t *testing.T) {
	env := allocationEnv(t, platform.AllocationPolicyPreferUnusedIP)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	mgr := newTestProxySessionManager(t, env, port, port)
	if _, err := mgr.Create(ProxySessionCreateRequest{PlatformName: "plat"}); !errors.Is(err, ErrProxySessionPortUnavailable) {
		t.Fatal(err)
	}
	if env.router.LeaseCount("plat-id") != 0 || len(env.router.SnapshotIPLoad("plat-id")) != 0 {
		t.Fatal("stale reservation")
	}
}

func TestAllocationStreamingRequest(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		name := "forward"
		if reverse {
			name = "reverse"
		}
		t.Run(name, func(t *testing.T) {
			env := newProxyE2EEnv(t)
			// Pin the stream to the real loopback outbound before adding the second IP.
			if _, err := env.router.RouteRequest("plat", "acct", "example.com"); err != nil {
				t.Fatal(err)
			}
			addProxySessionTestNode(t, env, `{"type":"stub","server":"127.0.0.2","server_port":2}`, "203.0.113.20")
			verifyAllocationNodes(env)
			plat := platform.NewPlatform("plat-id", "plat", nil, nil)
			plat.AllocationPolicy = platform.AllocationPolicyLeastConnections
			if err := env.pool.ReplacePlatform(plat); err != nil {
				t.Fatal(err)
			}
			started, finish := make(chan struct{}), make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				close(started)
				<-finish
				_, _ = w.Write([]byte("data: ok\n\n"))
			}))
			defer upstream.Close()
			done := make(chan struct{})
			w := httptest.NewRecorder()
			var proxy http.Handler
			var req *http.Request
			if reverse {
				proxy = NewReverseProxy(ReverseProxyConfig{Router: env.router, Pool: env.pool, PlatformLookup: env.pool, ProxyToken: "tok", Health: &mockHealthRecorder{}, Events: NoOpEventEmitter{}})
				req = httptest.NewRequest(http.MethodGet, "/tok/plat:acct/http/"+strings.TrimPrefix(upstream.URL, "http://")+"/stream", nil)
			} else {
				proxy = NewForwardProxy(ForwardProxyConfig{Router: env.router, Pool: env.pool, ProxyToken: "tok", Health: &mockHealthRecorder{}, Events: NoOpEventEmitter{}})
				req = httptest.NewRequest(http.MethodGet, upstream.URL+"/stream", nil)
				req.Header.Set("Proxy-Authorization", basicAuth("tok", "plat:acct"))
			}
			go func() { defer close(done); proxy.ServeHTTP(w, req) }()
			select {
			case <-started:
			case <-done:
				close(finish)
				t.Fatalf("stream did not start: %d", w.Code)
			case <-time.After(5 * time.Second):
				close(finish)
				t.Fatal("stream timeout")
			}
			for range 3 {
				res, err := env.router.RouteRequest("plat", "", "example.com")
				if err != nil || res.EgressIP.String() != "203.0.113.20" {
					t.Errorf("stream lost its occupancy: %+v %v", res, err)
				}
			}
			close(finish)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("stream not closed")
			}
			if w.Code != 200 || !strings.Contains(w.Body.String(), "data: ok") {
				t.Fatal(w.Code, w.Body.String())
			}
			res, err := env.router.RouteRequest("plat", "", "example.com")
			if err != nil || res.EgressIP.String() != "203.0.113.10" {
				t.Fatalf("stream leaked occupancy: %+v %v", res, err)
			}
		})
	}
}

func TestAllocationTunnelRetryTransfersOccupancy(t *testing.T) {
	env := newProxyE2EEnv(t)
	first, err := env.router.RouteRequest("plat", "acct", "example.com")
	if err != nil {
		t.Fatal(err)
	}
	setProxyE2EOutboundDialFunc(t, env, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, errors.New("test dial failure")
	})
	conn, peer := net.Pipe()
	defer peer.Close()
	defer conn.Close()
	_, second := addFailoverNode(t, env, `{"type":"stub","server":"127.0.0.2","server_port":2}`, "203.0.113.20",
		func(context.Context, string, M.Socksaddr) (net.Conn, error) { return conn, nil })
	verifyAllocationNodes(env)
	plat := platform.NewPlatform("plat-id", "plat", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyLeastConnections
	if err := env.pool.ReplacePlatform(plat); err != nil {
		t.Fatal(err)
	}
	result := prepareConnectTunnel(context.Background(), tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", "example.com:443")
	if result.session == nil || result.route.EgressIP != second.GetEgressIP() {
		t.Fatal("missing retry", result.proxyErr)
	}
	defer result.session.upstreamConn.Close()
	defer result.session.use.Release()
	// While B is occupied by the retry, only A should be preferred.
	for range 3 {
		route, err := env.router.RouteRequest("plat", "", "check.example")
		if err != nil || route.EgressIP != first.EgressIP {
			t.Fatal("unbalanced retry", route, err)
		}
	}
	result.session.use.Release()
	seen := map[netip.Addr]bool{}
	for range 3 {
		route, err := env.router.RouteRequest("plat", "", "check.example")
		if err != nil {
			t.Fatal(err)
		}
		seen[route.EgressIP] = true
	}
	if len(seen) != 2 {
		t.Fatal("occupancy leak", seen)
	}
}

func TestAllocationThirtyBlockedRequests(t *testing.T) {
	env := newProxyE2EEnv(t)
	arrivals := make(chan int, 30)
	unblock := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-unblock
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	dial := func(i int) func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return func(ctx context.Context, network string, dest M.Socksaddr) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, dest.String())
			if err == nil {
				arrivals <- i
			}
			return c, err
		}
	}
	setProxyE2EOutboundDialFunc(t, env, dial(0))
	for i := 1; i <= 2; i++ {
		addFailoverNode(t, env, fmt.Sprintf(`{"type":"stub","server":"127.0.0.%d","server_port":2}`, i+1), fmt.Sprintf("203.0.113.%d", 10+i), dial(i))
	}
	verifyAllocationNodes(env)
	plat := platform.NewPlatform("plat-id", "plat", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyLeastConnections
	if err := env.pool.ReplacePlatform(plat); err != nil {
		t.Fatal(err)
	}
	fp := NewForwardProxy(ForwardProxyConfig{Router: env.router, Pool: env.pool, ProxyToken: "tok", Events: NoOpEventEmitter{}})
	var wg sync.WaitGroup
	for range 30 {
		wg.Go(func() {
			req := httptest.NewRequest(http.MethodGet, upstream.URL+"/", nil)
			req.Header.Set("Proxy-Authorization", basicAuth("tok", "plat"))
			w := httptest.NewRecorder()
			fp.ServeHTTP(w, req)
			if w.Code != http.StatusNoContent {
				t.Errorf("status %d", w.Code)
			}
		})
	}
	var counts [3]int
	deadline := time.After(8 * time.Second)
	for range 30 {
		select {
		case ip := <-arrivals:
			counts[ip]++
		case <-deadline:
			close(unblock)
			wg.Wait()
			t.Fatal("timed out", counts)
		}
	}
	close(unblock)
	wg.Wait()
	t.Logf("blocked request distribution: %v", counts)
	if counts != [3]int{10, 10, 10} {
		t.Fatal(counts)
	}
}
