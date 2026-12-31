package proxy

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/routing"
	M "github.com/sagernet/sing/common/metadata"
)

// Keep B busy until the next request is waiting for both an idle socket and a dial permit.
func TestReturnedHTTPRoute(t *testing.T) {
	for _, kind := range []string{"forward", "reverse", "retry"} {
		for _, mode := range []string{
			"hard", "strict", "public", "none", "valid", "post", "stream", "body", "cancel", "generation", "partial",
			"handoff", "buffered", "owner", "egress", "cross-platform",
		} {
			if kind == "retry" && (mode == "post" || mode == "stream" || mode == "body" || mode == "generation") {
				continue
			}
			t.Run(kind+"/"+mode, func(t *testing.T) {
				const host = "api.return.example"
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				e := newProxyE2EEnv(t)
				p, _ := e.pool.GetPlatform("plat-id")
				var h node.Hash
				p.View().Range(func(x node.Hash) bool { h = x; return false })
				b, _ := e.pool.GetEntry(h)
				var da, db, dc, wb, wc atomic.Int32
				held, finish := make(chan struct{}), make(chan struct{})
				setProxyE2EOutboundDialFunc(t, e, func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					db.Add(1)
					left, peer := net.Pipe()
					go func() {
						defer peer.Close()
						r := bufio.NewReader(peer)
						if _, err := http.ReadRequest(r); err != nil {
							return
						}
						close(held)
						select {
						case <-finish:
						case <-ctx.Done():
							return
						}
						if _, err := io.WriteString(peer, "HTTP/1.1 204 No Content\r\n\r\n"); err != nil {
							return
						}
						if mode == "partial" {
							var one [1]byte
							if _, err := io.ReadFull(peer, one[:]); err == nil {
								wb.Add(1)
							}
							return
						}
						if _, err := r.Peek(1); err == nil {
							wb.Add(1) // Detect even a prefix, not just a complete second request.
							if _, err := http.ReadRequest(r); err == nil {
								io.WriteString(peer, "HTTP/1.1 204 No Content\r\n\r\n")
							}
						}
					}()
					return left, nil
				})
				var live node.Hash
				if mode != "none" && mode != "handoff" {
					live, _ = addFailoverNode(t, e, `{"type":"stub","server":"live.invalid"}`, "192.0.2.81", func(context.Context, string, M.Socksaddr) (net.Conn, error) {
						dc.Add(1)
						left, peer := net.Pipe()
						go func() {
							defer peer.Close()
							if _, err := http.ReadRequest(bufio.NewReader(peer)); err == nil {
								wc.Add(1)
								io.WriteString(peer, "HTTP/1.1 202 Accepted\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
							}
						}()
						return left, nil
					})
				}
				gate := netutil.NewDialGate(netutil.DialGateConfig{Concurrency: 1})
				var wantA int32
				first, entry := h, b
				if kind == "retry" {
					wantA = 1
					first, entry = addFailoverNode(t, e, `{"type":"stub","server":"failed.invalid"}`, "192.0.2.82", func(context.Context, string, M.Socksaddr) (net.Conn, error) {
						da.Add(1)
						netutil.SetDefaultDialGate(gate)
						return nil, context.DeadlineExceeded
					})
				}
				verifyAllocationNodes(e)
				p.AllocationPolicy = platform.AllocationPolicyLeastConnections
				var revoked atomic.Bool
				if mode == "public" {
					p.EgressFilter.PublicListsClear = true
					p.EgressIntel = func(ip netip.Addr) (model.EgressIntel, bool) {
						pub := &model.PublicEgressEvidence{ListsUntil: time.Now().Add(time.Hour).Unix()}
						if revoked.Load() && ip == b.GetEgressIP() {
							pub.Hits = []string{"fixture"}
						}
						return model.EgressIntel{Public: pub}, true
					}
				}
				e.pool.RebuildPlatform(p)
				if _, err := e.router.RouteRequest(p.Name, "", host); err != nil {
					t.Fatal(err)
				}
				installStickyLease(t, e.router, "held", h, b.GetEgressIP())
				installStickyLease(t, e.router, "probe", first, entry.GetEgressIP())
				if mode == "cross-platform" {
					e.pool.BuildAndRegisterPlatform(platform.NewPlatform("other-id", "other", nil, nil))
					lease := e.router.ReadLease(model.LeaseKey{PlatformID: p.ID, Account: "held"})
					lease.PlatformID = "other-id"
					if err := e.router.UpsertLease(*lease); err != nil {
						t.Fatal(err)
					}
				}
				mark := routing.RouteResult{NodeHash: h, PlatformID: p.ID, EgressIP: b.GetEgressIP()}
				e.router.RecordTargetEgressSuccess(mark, host)
				pool := newOutboundTransportPool()
				defer pool.CloseAll()
				var handler http.Handler = NewForwardProxy(ForwardProxyConfig{Router: e.router, Pool: e.pool, ProxyToken: "fixture", TransportPool: pool})
				if kind == "reverse" {
					handler = NewReverseProxy(ReverseProxyConfig{Router: e.router, Pool: e.pool, PlatformLookup: e.pool, ProxyToken: "fixture", TransportPool: pool})
				}
				run := func(id, method string, body io.Reader, ctx context.Context) <-chan int {
					user := "plat:" + id
					if id == "held" && mode == "cross-platform" {
						user = "other:" + id
					}
					path := "http://" + host + "/"
					if kind == "reverse" {
						path = "/fixture/" + user + "/http/" + host + "/"
					}
					req := httptest.NewRequestWithContext(ctx, method, path, body)
					if kind != "reverse" {
						req.Header.Set("Proxy-Authorization", basicAuth("fixture", user))
					}
					done := make(chan int, 1)
					go func() { w := httptest.NewRecorder(); handler.ServeHTTP(w, req); done <- w.Code }()
					return done
				}
				firstCtx := ctx
				deliver := make(chan struct{})
				if mode == "handoff" {
					// net/http can hand the connection to the waiter before delivering the 204.
					firstCtx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{PutIdleConn: func(error) {
						select {
						case <-deliver:
						case <-ctx.Done():
						}
					}})
				}
				firstDone := run("held", http.MethodGet, nil, firstCtx)
				select {
				case <-held:
				case <-ctx.Done():
					t.Fatal("held request missing")
				}
				release, err := gate.Acquire(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer netutil.SetDefaultDialGate(nil)
				defer release()
				if kind != "retry" {
					netutil.SetDefaultDialGate(gate)
				}
				method := http.MethodGet
				var body io.Reader
				switch mode {
				case "generation", "post":
					method = http.MethodPost
				case "body":
					body = strings.NewReader("body")
				case "stream":
					method = http.MethodPost
					reader, writer := io.Pipe()
					defer writer.Close()
					body = reader // No body bytes are available when the route expires.
				}
				probeCtx, stop := context.WithCancel(ctx)
				defer stop()
				reused := make(chan struct{}, 1)
				progress := &httptrace.ClientTrace{GotConn: func(i httptrace.GotConnInfo) {
					if i.Reused {
						reused <- struct{}{}
					}
				}}
				if mode == "buffered" {
					// This small GET is still in net/http's buffer until the first wire write.
					progress.WroteHeaders = func() { b.RecordEgressVerification(b.GetEgressIP(), time.Now(), false) }
				}
				probeCtx = httptrace.WithClientTrace(probeCtx, progress)
				done := run("probe", method, body, probeCtx)
				for netutil.DefaultDialGateSnapshot().Waiting == 0 {
					select {
					case <-ctx.Done():
						t.Fatal("probe never queued")
					case <-done:
						t.Fatal("probe returned early")
					case <-time.After(time.Millisecond):
					}
				}
				key := model.LeaseKey{PlatformID: p.ID, Account: "probe"}
				lease := e.router.ReadLease(key)
				if lease == nil || lease.NodeHash != h.Hex() || db.Load() != 1 || da.Load() != wantA || dc.Load() != 0 {
					t.Fatal("wrong precondition")
				}
				switch mode {
				case "cancel":
					stop()
				case "public":
					revoked.Store(true)
				case "strict":
					b.RecordEgressVerification(b.GetEgressIP(), time.Now(), false)
				case "owner":
					owner := *b.Outbound.Load()
					b.Outbound.Store(&owner)
					b.RecordEgressVerification(b.GetEgressIP(), time.Now(), false)
				case "egress":
					b.SetEgressIP(netip.MustParseAddr("192.0.2.189"))
				case "cross-platform":
					mark.PlatformID = "other-id"
					for range 2 {
						e.router.RecordTargetEgressFailure(mark, host, "timeout")
					}
				case "partial", "valid", "buffered":
				default:
					if mode == "generation" {
						lease.CreatedAtNs++
						if err := e.router.UpsertLease(*lease); err != nil {
							t.Fatal(err)
						}
					}
					for range 2 {
						e.router.RecordTargetEgressFailure(mark, "www.return.example:8443", "timeout")
					}
				}
				close(finish)
				if mode != "cancel" {
					select {
					case <-reused:
					case <-ctx.Done():
						t.Fatal("no returned connection")
					}
				}
				if mode == "handoff" {
					select {
					case <-done:
						t.Fatal("closed the connection before the original 204 was delivered")
					case <-time.After(25 * time.Millisecond):
					}
					close(deliver)
				}
				release()
				var status int
				select {
				case status = <-done:
				case <-ctx.Done():
					t.Fatal("request stuck")
				}
				if firstStatus := <-firstDone; firstStatus != 204 {
					t.Fatalf("unrelated in-flight response failed: %d", firstStatus)
				}
				for netutil.DefaultDialGateSnapshot().Active+netutil.DefaultDialGateSnapshot().Waiting > 0 {
					if ctx.Err() != nil {
						t.Fatal("gate not drained")
					}
					time.Sleep(time.Millisecond)
				}
				if da.Load() != wantA || db.Load() != 1 || b.FailureCount.Load() != 0 {
					t.Fatal("extra dial or invalid health update")
				}
				got := e.router.ReadLease(key)
				var wantB, wantC int32
				switch mode {
				case "valid", "cross-platform", "partial":
					wantB = 1
					if mode != "partial" && status != 204 || mode == "partial" && status < 400 {
						t.Fatalf("status %d", status)
					}
				case "cancel", "generation":
					if got == nil || got.CreatedAtNs != lease.CreatedAtNs || mode == "generation" && status != 503 {
						t.Fatal("wrong lease generation")
					}
				case "post", "body", "stream", "none", "handoff":
					if status != 503 || got != nil {
						t.Fatalf("stale request was not rejected: %d", status)
					}
				default:
					wantC = 1
					if status != 202 || got == nil || got.NodeHash != live.Hex() {
						t.Fatalf("wrong replacement %d", status)
					}
				}
				if wb.Load() != wantB || wc.Load() != wantC || dc.Load() != wantC {
					t.Fatalf("received B/C %d/%d, C dials %d", wb.Load(), wc.Load(), dc.Load())
				}
				choices, _ := p.EgressIndex().Snapshot(netip.Addr{})
				if len(choices) == 0 {
					t.Fatal("missing IP load snapshot")
				}
				for _, choice := range choices {
					if choice.Load != 0 {
						t.Fatal("active load leaked")
					}
				}
			})
		}
	}
}

func TestReturnedHTTP2Streams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var dials, requests atomic.Int32
	finish := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("missing HTTP/2")
		}
		requests.Add(1)
		if r.URL.Path == "/held" {
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			select {
			case <-finish:
			case <-ctx.Done():
				return
			}
		}
		io.WriteString(w, "ok")
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	e := newProxyE2EEnv(t)
	setProxyE2EOutboundDialFunc(t, e, func(ctx context.Context, network string, dest M.Socksaddr) (net.Conn, error) {
		dials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
	})
	e.pool.BuildAndRegisterPlatform(platform.NewPlatform("second-id", "second", nil, nil))
	pool := NewOutboundTransportPool(OutboundTransportConfig{MaxTransports: 2})
	defer pool.CloseAll()
	target := srv.Listener.Addr().String()
	transport := func(r routedOutbound) *http.Transport { return pool.get(r.Route, r.Outbound, nil) }
	newStream := func(plat, account string) *routedHTTPTransport {
		r, err := resolveRoutedOutbound(e.router, e.pool, plat, account, target)
		if err != nil {
			t.Fatal(err)
		}
		tx := &routedHTTPTransport{routedOutbound: r, router: e.router, pool: e.pool, platform: plat, account: account, target: target, transport: transport, trace: newUpstreamRequestTrace()}
		t.Cleanup(tx.release)
		return tx
	}
	a := newStream("plat", "a")
	transport(a.routedOutbound).TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	request := func(path string) *http.Request {
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	held, err := a.RoundTrip(request("/held"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Body.Close()
	stale := newStream("plat", "b")
	other := newStream("second", "c")
	for range 2 {
		e.router.RecordTargetEgressFailure(stale.Route, target, "timeout")
	}
	if _, err := stale.RoundTrip(request("/denied")); !errors.Is(err, errStaleHTTPRoute) || stale.trace.attempted() {
		t.Fatal("stale stream allowed")
	}
	accepted, err := other.RoundTrip(request("/other"))
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.Body.Close()
	// Evict the route while an unrelated stream still owns a response.
	pool.Get(a.Route.NodeHash, a.Outbound, nil)
	pool.Get(node.Hash{1}, &noopOutbound{}, nil)
	if _, found := pool.transports.Load(a.Route.NodeHash); found {
		t.Fatal("route retained above capacity")
	}
	pool.CloseAll()
	close(finish)
	for _, r := range []*http.Response{held, accepted} {
		if b, err := io.ReadAll(r.Body); err != nil || string(b) != "ok" {
			t.Fatal("allowed stream disrupted")
		}
	}
	if dials.Load() != 1 || requests.Load() != 2 {
		t.Fatalf("HTTP/2 dials %d deliveries %d", dials.Load(), requests.Load())
	}
}

// Revoke B without consulting the router again while another stream holds HEADERS.
func TestReturnedHTTP2HeaderWait(t *testing.T) {
	for _, mode := range []string{"hard", "strict", "public", "none", "post", "body", "stream", "cancel", "other", "generation"} {
		t.Run(mode, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			var db, dc, wb, wc atomic.Int32
			server := func(received *atomic.Int32, status int) *httptest.Server {
				s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.ProtoMajor != 2 || r.TLS.NegotiatedProtocol != "h2" {
						t.Error("expected negotiated HTTP/2")
					}
					if r.URL.Path == "/next" {
						received.Add(1)
					}
					w.WriteHeader(status)
				}))
				s.EnableHTTP2 = true
				s.StartTLS()
				t.Cleanup(s.Close)
				return s
			}
			b, c := server(&wb, 204), server(&wc, 202)
			host := b.Listener.Addr().String()
			e := newProxyE2EEnv(t)
			setProxyE2EOutboundDialFunc(t, e, func(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
				db.Add(1)
				return (&net.Dialer{}).DialContext(ctx, network, host)
			})
			verifyAllocationNodes(e)
			p, _ := e.pool.GetPlatform("plat-id")
			p.AllocationPolicy = platform.AllocationPolicyLeastConnections
			var deny atomic.Bool
			if mode == "public" {
				p.EgressFilter.PublicListsClear = true
				p.EgressIntel = func(ip netip.Addr) (model.EgressIntel, bool) {
					pub := &model.PublicEgressEvidence{ListsUntil: time.Now().Add(time.Hour).Unix()}
					if deny.Load() && ip != netip.MustParseAddr("192.0.2.79") {
						pub.Hits = []string{"fixture"}
					}
					return model.EgressIntel{Public: pub}, true
				}
			}
			e.pool.RebuildPlatform(p)
			pool := newOutboundTransportPool()
			defer pool.CloseAll()
			get := func(r routedOutbound) *http.Transport {
				tr := pool.get(r.Route, r.Outbound, nil)
				if tr.TLSClientConfig == nil {
					tr.TLSClientConfig = b.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
				}
				return tr
			}
			send := func(ctx context.Context, id, method string, body io.Reader) (*routedHTTPTransport, <-chan error) {
				r, err := resolveRoutedOutbound(e.router, e.pool, p.Name, id, host)
				if err != nil {
					t.Fatal(err)
				}
				tx := &routedHTTPTransport{routedOutbound: r, router: e.router, pool: e.pool, platform: p.Name,
					account: id, target: host, transport: get, trace: newUpstreamRequestTrace()}
				req, _ := http.NewRequestWithContext(ctx, method, b.URL+"/"+id, body)
				done := make(chan error, 1)
				go func() {
					resp, err := tx.RoundTrip(req)
					if err == nil {
						_, err = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
					tx.release()
					done <- err
				}()
				return tx, done
			}
			locked, unlock := make(chan struct{}), make(chan struct{})
			busyCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteHeaders: func() {
				close(locked)
				select {
				case <-unlock:
				case <-ctx.Done():
				}
			}})
			_, busy := send(busyCtx, "busy", "GET", nil)
			select {
			case <-locked:
			case <-ctx.Done():
				t.Fatal("missing competing stream")
			}
			method := "GET"
			var body io.Reader
			switch mode {
			case "post", "generation":
				method, body = "POST", strings.NewReader("abc")
			case "body":
				body = strings.NewReader("abc")
			case "stream":
				reader, writer := io.Pipe()
				defer writer.Close()
				method, body = "POST", reader
			}
			client, cancel := context.WithCancel(ctx)
			defer cancel()
			next, done := send(client, "next", method, body)
			for !next.trace.gotConn.Load() {
				if ctx.Err() != nil {
					t.Fatal("stream never acquired the pooled connection")
				}
				time.Sleep(time.Millisecond)
			}
			if next.trace.wroteRequest.Load() || db.Load() != 1 || wb.Load() != 0 {
				t.Fatal("expected one connection and a waiting stream")
			}
			key := model.LeaseKey{PlatformID: p.ID, Account: "next"}
			lease := e.router.ReadLease(key)
			if lease == nil {
				t.Fatal("missing original lease")
			}
			if mode != "none" {
				addFailoverNode(t, e, `{"type":"stub","server":"alternate.invalid"}`, "192.0.2.79",
					func(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
						dc.Add(1)
						return (&net.Dialer{}).DialContext(ctx, network, c.Listener.Addr().String())
					})
				verifyAllocationNodes(e)
				e.pool.RebuildPlatform(p)
			}
			mark := next.Route
			switch mode {
			case "strict":
				mark.SelectedEntry().RecordEgressVerification(mark.EgressIP, time.Now(), false)
			case "public":
				deny.Store(true)
			case "cancel":
				cancel()
			default:
				if mode == "other" {
					mark.PlatformID = "unrelated"
				}
				if mode == "generation" {
					lease.CreatedAtNs++
					if err := e.router.UpsertLease(*lease); err != nil {
						t.Fatal(err)
					}
				}
				for range 2 {
					e.router.RecordTargetEgressFailure(mark, host, "timeout")
				}
			}
			close(unlock)
			err := <-done
			if busyErr := <-busy; busyErr != nil {
				t.Fatalf("competing stream interrupted: %v", busyErr)
			}
			var wantB, wantC int32
			var wantErr error
			switch mode {
			case "hard", "strict", "public":
				wantC = 1
			case "other":
				wantB = 1
			case "cancel":
				wantErr = context.Canceled
			default:
				wantErr = errStaleHTTPRoute
			}
			t.Logf("Q4 h2 mode=%s b_dial=%d b_read=%d c_dial=%d c_read=%d err=%v", mode, db.Load(), wb.Load(), dc.Load(), wc.Load(), err)
			if !errors.Is(err, wantErr) || db.Load() != 1 || wb.Load() != wantB || dc.Load() != wantC || wc.Load() != wantC {
				t.Fatal("wrong delivery or rejection")
			}
			if got := e.router.ReadLease(key); mode == "generation" && (got == nil || got.CreatedAtNs != lease.CreatedAtNs) {
				t.Fatal("newer lease was removed")
			}
			choices, _ := p.EgressIndex().Snapshot(netip.Addr{})
			for _, ip := range choices {
				if ip.Load != 0 {
					t.Fatal("active count leaked")
				}
			}
		})
	}
}

func TestReturnedPoolChurn(t *testing.T) {
	for _, order := range []string{"probe-first", "route-first", "replace"} {
		t.Run(order, func(t *testing.T) {
			p := NewOutboundTransportPool(OutboundTransportConfig{MaxTransports: 2})
			check := func(want int) {
				t.Helper()
				if n := p.transportCount(); n != want || n != len(p.order) {
					t.Fatalf("pool=%d order=%d want=%d", n, len(p.order), want)
				}
				for i, entry := range p.order {
					entries := p.transports
					if entry.probe {
						entries = p.probeTransports
					}
					got, ok := entries.Load(entry.hash)
					if !ok || got.transport != entry.transport || i > 0 && p.order[0].transport == got.transport {
						t.Fatal("stale or duplicate eviction slot")
					}
				}
			}
			for i := range 300 {
				h := node.Hash{byte(i), byte(i >> 8)}
				route := routing.RouteResult{NodeHash: h}
				ob := &mockOutbound{}
				if order == "probe-first" {
					p.Get(h, ob, nil)
					p.get(route, ob, nil)
				} else {
					p.get(route, ob, nil)
					p.Get(h, ob, nil)
					if order == "replace" {
						p.get(route, &mockOutbound{}, nil)
						p.Get(h, &mockOutbound{}, nil)
					}
				}
				check(2)
				if i%19 == 0 {
					p.Evict(h)
					check(0)
				}
			}
			p.CloseAll()
			check(0)
		})
	}
}

func TestReturnedPoolGeneration(t *testing.T) {
	e := newProxyE2EEnv(t)
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	const host = "pool.example"
	resolve := func() (routing.RouteResult, *http.Transport) {
		r, err := resolveRoutedOutbound(e.router, e.pool, "plat", "", host)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Use.Release()
		return r.Route, pool.get(r.Route, r.Outbound, nil)
	}
	first, original := resolve()
	probe := pool.Get(first.NodeHash, *first.SelectedOutbound(), nil)
	if _, same := resolve(); probe == original || same != original || probe != pool.Get(first.NodeHash, *first.SelectedOutbound(), nil) {
		t.Fatal("latency probes and routed requests did not retain separate pools")
	}
	entry := first.SelectedEntry()
	owner := *first.SelectedOutbound()
	entry.Outbound.Store(&owner)
	second, replaced := resolve()
	if replaced == original || e.router.IsRouteUsable(first, host) {
		t.Fatal("reused a retired outbound generation")
	}
	entry.SetEgressIP(netip.MustParseAddr("192.0.2.127"))
	if _, changed := resolve(); changed == replaced || e.router.IsRouteUsable(second, host) {
		t.Fatal("reused a different egress")
	}
	pool.Evict(first.NodeHash)
	if pool.transportCount() != 0 || len(pool.order) != 0 {
		t.Fatal("node eviction left a transport behind")
	}
}
