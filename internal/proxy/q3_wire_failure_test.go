package proxy

import (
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
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	M "github.com/sagernet/sing/common/metadata"
)

type delayedQAConn struct {
	net.Conn
	arm     *atomic.Bool
	wait    chan struct{}
	release chan struct{}
	ctx     context.Context
}

func (c *delayedQAConn) Write(b []byte) (int, error) {
	if len(b) > 40 && c.arm.CompareAndSwap(true, false) {
		close(c.wait)
		select {
		case <-c.release:
		case <-c.ctx.Done():
			return 0, c.ctx.Err()
		}
	}
	return c.Conn.Write(b)
}

func TestQ3WireWait(t *testing.T)    { testH2Wait(t, "wire", false) }
func TestQ3HeaderWait(t *testing.T)  { testH2Wait(t, "header", false) }
func TestQ3Alternative(t *testing.T) { testH2Wait(t, "wire", true) }
func TestQ3DataWait(t *testing.T)    { testH2Wait(t, "data", true) }

func testH2Wait(t *testing.T, block string, withC bool) {
	for _, mode := range []string{"hard", "strict", "public", "post", "body", "cancel", "other", "before"} {
		t.Run(mode, func(t *testing.T) {
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			var arm, revoked atomic.Bool
			var bytes, cBytes atomic.Int32
			var dials, delivered, others, headers, wrongProto atomic.Int32
			finish, locked, unlock := make(chan struct{}), make(chan struct{}), make(chan struct{})
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != 2 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h2" {
					wrongProto.Add(1)
				}
				switch r.URL.Path {
				case "/victim":
					delivered.Add(1)
					data, _ := io.ReadAll(r.Body)
					bytes.Add(int32(len(data)))
				case "/held":
					others.Add(1)
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
					select {
					case <-finish:
					case <-ctx.Done():
						return
					}
				default:
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
					others.Add(1)
				}
				io.WriteString(w, "ok")
			}))
			srv.EnableHTTP2 = true
			srv.StartTLS()
			defer srv.Close()
			defer stop()
			e := newProxyE2EEnv(t)
			setProxyE2EOutboundDialFunc(t, e, func(c context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
				dials.Add(1)
				x, err := (&net.Dialer{}).DialContext(c, network, srv.Listener.Addr().String())
				if err != nil {
					return nil, err
				}
				return &delayedQAConn{x, &arm, locked, unlock, ctx}, nil
			})
			verifyAllocationNodes(e)
			p, _ := e.pool.GetPlatform("plat-id")
			p.AllocationPolicy = platform.AllocationPolicyLeastConnections
			if mode == "public" {
				p.EgressFilter.PublicListsClear = true
				p.EgressIntel = func(ip netip.Addr) (model.EgressIntel, bool) {
					evidence := &model.PublicEgressEvidence{ListsUntil: time.Now().Add(time.Hour).Unix()}
					if revoked.Load() && ip != netip.MustParseAddr("192.0.2.79") {
						evidence.Hits = []string{"fixture"}
					}
					return model.EgressIntel{Public: evidence}, true
				}
			}
			e.pool.RebuildPlatform(p)
			secondPlatform := platform.NewPlatform("second-id", "second", nil, nil)
			secondPlatform.AllocationPolicy = platform.AllocationPolicyLeastConnections
			e.pool.BuildAndRegisterPlatform(secondPlatform)
			pool := newOutboundTransportPool()
			defer pool.CloseAll()
			host := srv.Listener.Addr().String()
			var ch node.Hash
			var cDial, cHit atomic.Int32
			second := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != 2 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h2" {
					wrongProto.Add(1)
				}
				cHit.Add(1)
				data, _ := io.ReadAll(r.Body)
				cBytes.Add(int32(len(data)))
				io.WriteString(w, "ok")
			}))
			second.EnableHTTP2 = true
			second.StartTLS()
			defer second.Close()
			get := func(r routedOutbound) *http.Transport {
				tr := pool.get(r.Route, r.Outbound, nil)
				if ch != node.Zero && r.Route.NodeHash == ch && tr.TLSClientConfig == nil {
					tr.TLSClientConfig = second.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
				}
				return tr
			}
			stream := func(plat, acct string) *routedHTTPTransport {
				r, err := resolveRoutedOutbound(e.router, e.pool, plat, acct, host)
				if err != nil {
					t.Fatal("no route")
				}
				return &routedHTTPTransport{routedOutbound: r, router: e.router, pool: e.pool, platform: plat, account: acct, target: host, transport: get, trace: newUpstreamRequestTrace()}
			}
			a, b, v := stream("second", "a"), stream("second", "b"), stream("plat", "v")
			orig := v.Route
			if withC {
				ch, _ = addFailoverNode(t, e, `{"type":"stub","server":"alternate.invalid"}`, "192.0.2.79", func(c context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
					cDial.Add(1)
					return (&net.Dialer{}).DialContext(c, network, second.Listener.Addr().String())
				})
				verifyAllocationNodes(e)
				e.pool.RebuildPlatform(p)
			}
			defer a.release()
			defer b.release()
			defer v.release()
			tr := get(a.routedOutbound)
			if tr != get(b.routedOutbound) || tr != get(v.routedOutbound) {
				t.Fatal("not shared")
			}
			tr.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			request := func(c context.Context, method, path string) *http.Request {
				var body io.Reader
				if path == "/victim" && (method == "POST" || mode == "body") {
					body = strings.NewReader("abc")
				}
				if method == "POST" && path != "/victim" {
					body = strings.NewReader(strings.Repeat("x", 1024))
				}
				req, err := http.NewRequestWithContext(c, method, srv.URL+path, body)
				if err != nil {
					t.Fatal(err)
				}
				return req
			}
			held, err := a.RoundTrip(request(ctx, "GET", "/held"))
			if err != nil {
				t.Fatal("held failed")
			}
			defer held.Body.Close()
			if held.ProtoMajor != 2 || held.TLS == nil || held.TLS.NegotiatedProtocol != "h2" {
				t.Fatal("no negotiated h2")
			}
			run := func(rt http.RoundTripper, req *http.Request) <-chan error {
				out := make(chan error, 1)
				go func() {
					r, err := rt.RoundTrip(req)
					if err == nil {
						defer r.Body.Close()
						var data []byte
						data, err = io.ReadAll(r.Body)
						if err == nil && (string(data) != "ok" || r.ProtoMajor != 2 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h2") {
							err = errors.New("wrong response or protocol")
						}
					}
					out <- err
				}()
				return out
			}
			busyCtx, busyMethod := ctx, "GET"
			switch block {
			case "wire":
				arm.Store(true)
			case "data":
				busyMethod = "POST"
				busyCtx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteHeaders: func() { arm.Store(true) }})
			case "header":
				busyCtx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteHeaders: func() {
					close(locked)
					select {
					case <-unlock:
					case <-ctx.Done():
					}
				}})
			}
			blockResult := run(b, request(busyCtx, busyMethod, "/busy/0123456789abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"))
			select {
			case <-locked:
			case <-ctx.Done():
				t.Fatal("header lock unavailable")
			}
			revoke := func() {
				mark := v.Route
				if mode == "other" {
					mark.PlatformID = "out-of-scope"
				}
				for range 2 {
					e.router.RecordTargetEgressFailure(mark, host, "timeout")
				}
			}
			if mode == "before" {
				revoke()
			}
			reqCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			wrote := make(chan struct{})
			reqCtx = httptrace.WithClientTrace(reqCtx, &httptrace.ClientTrace{WroteHeaders: func() {
				if headers.Add(1) == 1 {
					close(wrote)
				}
			}})
			method := "GET"
			if mode == "post" {
				method = "POST"
			}
			result := run(v, request(reqCtx, method, "/victim"))
			if mode != "before" {
				for !v.trace.gotConn.Load() {
					if ctx.Err() != nil {
						t.Fatal("no admission")
					}
					time.Sleep(time.Millisecond)
				}
				if delivered.Load() != 0 || headers.Load() != 0 || v.trace.wroteRequest.Load() || v.trace.dialStarted.Load() {
					t.Fatal("stream already written")
				}
				switch mode {
				case "public":
					revoked.Store(true)
				case "strict":
					entry := v.Route.SelectedEntry()
					entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), false)
				case "cancel":
					cancel()
				default:
					revoke()
				}
			}
			usable := e.router.IsRouteUsable(orig, host)
			if !usable && withC {
				fresh, use, fe := e.router.AcquireRoute("plat", "", host, nil)
				if fe != nil || fresh.NodeHash != ch {
					t.Fatal("C not eligible")
				}
				use.Release()
			}
			if usable != (mode == "other" || mode == "cancel") {
				t.Fatal("wrong mutation")
			}
			close(unlock)
			err = <-result
			close(finish)
			data, readErr := io.ReadAll(held.Body)
			busyErr := <-blockResult
			legal := busyErr == nil && readErr == nil && string(data) == "ok" && others.Load() == 2
			a.release()
			b.release()
			v.release()
			var wantB, wantC int32
			wantErr := errStaleHTTPRoute
			switch {
			case mode == "other":
				wantB, wantErr = 1, nil
			case mode == "cancel":
				wantErr = context.Canceled
			case withC && mode != "post" && mode != "body":
				wantC, wantErr = 1, nil
			}
			// HTTP/2 reads responses concurrently with the writer's trace hook.
			if wantB+wantC > 0 && err == nil {
				select {
				case <-wrote:
				case <-ctx.Done():
					t.Fatal("missing WroteHeaders for delivered request")
				}
			}
			t.Logf("Q4 block=%s alt=%t mode=%s h2=%t legal=%t b_dial=%d b_read=%d b_bytes=%d c_dial=%d c_read=%d c_bytes=%d headers=%d err=%v", block, withC, mode, wrongProto.Load() == 0, legal, dials.Load(), delivered.Load(), bytes.Load(), cDial.Load(), cHit.Load(), cBytes.Load(), headers.Load(), err)
			if !legal || wrongProto.Load() != 0 || dials.Load() != 1 || delivered.Load() != wantB || cDial.Load() != wantC || cHit.Load() != wantC || headers.Load() != wantB+wantC || bytes.Load() != 0 || cBytes.Load() != 0 || !errors.Is(err, wantErr) {
				t.Fatalf("wrong delivery or refusal, busy=%v held=%v want=%v", busyErr, readErr, wantErr)
			}
			for _, plat := range []*platform.Platform{p, secondPlatform} {
				choices, _ := plat.EgressIndex().Snapshot(netip.Addr{})
				if len(choices) == 0 {
					t.Fatal("missing active counters")
				}
				for _, ip := range choices {
					if ip.Load != 0 {
						t.Fatal("stream did not release its active count")
					}
				}
			}
		})
	}
}
