package proxy

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/routing"
	M "github.com/sagernet/sing/common/metadata"
)

func TestQueuedTargetCircuit(t *testing.T) {
	for _, kind := range []string{"connect", "forward", "reverse"} {
		for _, mode := range []string{"first", "retry", "other_platform", "other_domain", "soft", "no_alternative", "cancel", "write"} {
			if (kind == "reverse" && mode == "retry") || (kind == "connect" && mode == "write") {
				continue
			}
			t.Run(kind+"/"+mode, func(t *testing.T) {
				const target = "api.queue.example"
				ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
				defer cancel()
				g := netutil.NewDialGate(netutil.DialGateConfig{Concurrency: 1})
				release, err := g.Acquire(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer release()
				defer netutil.SetDefaultDialGate(nil)
				e := newProxyE2EEnv(t)
				p, _ := e.pool.GetPlatform("plat-id")
				var h node.Hash
				p.View().Range(func(x node.Hash) bool { h = x; return false })
				entry, _ := e.pool.GetEntry(h)
				var a, b, c atomic.Int32
				accept := func(counter *atomic.Int32) func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					return func(context.Context, string, M.Socksaddr) (net.Conn, error) {
						counter.Add(1)
						conn, peer := net.Pipe()
						if kind == "connect" {
							peer.Close()
						} else {
							go func() {
								defer peer.Close()
								if req, err := http.ReadRequest(bufio.NewReader(peer)); err == nil {
									req.Body.Close()
									io.WriteString(peer, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
								}
							}()
						}
						return conn, nil
					}
				}
				installStickyLease(t, e.router, "acct", h, entry.GetEgressIP())
				wantA := int32(0)
				if mode == "retry" {
					wantA = 1
					// Only the second selection should queue.
					setProxyE2EOutboundDialFunc(t, e, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
						a.Add(1)
						netutil.SetDefaultDialGate(g)
						return nil, context.DeadlineExceeded
					})
					h, entry = addFailoverNode(t, e, `{"type":"direct","server":"queued.invalid"}`, "192.0.2.14", accept(&b))
				} else {
					setProxyE2EOutboundDialFunc(t, e, accept(&b))
					netutil.SetDefaultDialGate(g)
				}
				var live node.Hash
				if mode != "no_alternative" {
					live, _ = addFailoverNode(t, e, `{"type":"direct","server":"live.invalid"}`, "192.0.2.15", accept(&c))
				}
				e.pool.RebuildPlatform(p)
				mark := routing.RouteResult{PlatformID: p.ID, NodeHash: h, EgressIP: entry.GetEgressIP()}
				e.router.RecordTargetEgressSuccess(mark, target)
				done := make(chan int, 1)
				go func() {
					if kind == "connect" {
						res := prepareConnectTunnel(ctx, tunnelDeps{router: e.router, pool: e.pool}, "plat", "acct", target+":443")
						if res.session != nil {
							res.session.upstreamConn.Close()
							res.session.use.Release()
							done <- 204
						} else if res.canceled {
							done <- 0
						} else {
							done <- res.proxyErr.HTTPCode
						}
						return
					}
					var handler http.Handler
					path := "http://" + target + "/"
					if kind == "reverse" {
						handler = NewReverseProxy(ReverseProxyConfig{Router: e.router, Pool: e.pool, PlatformLookup: e.pool, ProxyToken: "fixture"})
						path = "/fixture/plat:acct/http/" + target + "/"
					} else {
						handler = NewForwardProxy(ForwardProxyConfig{Router: e.router, Pool: e.pool, FixedPlatformName: "plat", FixedAccount: "acct"})
					}
					req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
					if mode == "write" {
						req = httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader("body"))
					}
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, req)
					done <- w.Code
				}()
				for netutil.DefaultDialGateSnapshot().Waiting == 0 {
					select {
					case status := <-done:
						t.Fatalf("unexpected early return %d", status)
					case <-ctx.Done():
						t.Fatal("not queued")
					case <-time.After(time.Millisecond):
					}
				}
				key := model.LeaseKey{PlatformID: p.ID, Account: "acct"}
				old := e.router.ReadLease(key)
				if old == nil || old.NodeHash != h.Hex() || a.Load() != wantA || b.Load()+c.Load() != 0 {
					t.Fatal("wrong queued route")
				}
				domain := "www.queue.example:8443"
				switch mode {
				case "other_platform":
					mark.PlatformID = "another"
				case "other_domain":
					domain = "another.example"
				case "cancel":
					cancel()
				}
				if mode != "cancel" {
					e.router.RecordTargetEgressFailure(mark, domain, "timeout")
					if mode != "soft" && !e.router.RecordTargetEgressFailure(mark, domain, "timeout") {
						t.Fatal("circuit did not open")
					}
					release()
				}
				var status int
				select {
				case status = <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("request stuck")
				}
				release()
				deadline := time.Now().Add(time.Second)
				for netutil.DefaultDialGateSnapshot().Waiting != 0 || netutil.DefaultDialGateSnapshot().Active != 0 {
					if time.Now().After(deadline) {
						t.Fatal("gate not released")
					}
					time.Sleep(time.Millisecond)
				}
				if a.Load() != wantA || entry.FailureCount.Load() != 0 {
					t.Fatal("extra dial or false health failure")
				}
				lease := e.router.ReadLease(key)
				switch mode {
				case "other_platform", "other_domain", "soft":
					if status != 204 || b.Load() != 1 || c.Load() != 0 || lease == nil || lease.CreatedAtNs != old.CreatedAtNs {
						t.Fatal("valid lease disturbed")
					}
				case "cancel":
					if b.Load()+c.Load() != 0 || lease == nil || lease.CreatedAtNs != old.CreatedAtNs || e.router.RecordTargetEgressFailure(mark, target, "timeout") {
						t.Fatal("queued cancellation penalized the route")
					}
				case "write", "no_alternative":
					if status != ErrNoAvailableNodes.HTTPCode || b.Load()+c.Load() != 0 || lease != nil {
						t.Fatalf("stale route admitted or replayed: %d", status)
					}
				default:
					if status != 204 || b.Load() != 0 || c.Load() != 1 || lease == nil || lease.NodeHash != live.Hex() {
						t.Fatalf("bad reselection status=%d dials=%d/%d/%d", status, a.Load(), b.Load(), c.Load())
					}
				}
			})
		}
	}
}
