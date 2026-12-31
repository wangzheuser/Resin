package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

type partialH2Conn struct {
	net.Conn
	armed  *atomic.Bool
	prefix *atomic.Int32
}

func (c *partialH2Conn) Write(b []byte) (int, error) {
	if len(b) > 40 && c.armed.CompareAndSwap(true, false) {
		n, err := c.Conn.Write(b[:1])
		c.prefix.Store(int32(n))
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return n, err
	}
	return c.Conn.Write(b)
}

// An interrupted TLS write and a reset after receipt both leave the request non-replayable.
func TestQ3NoReplay(t *testing.T) {
	for _, mode := range []string{"partial", "reset"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var armed atomic.Bool
			var prefix, bd, br, cd, cr atomic.Int32
			server := func(received *atomic.Int32) *httptest.Server {
				s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.ProtoMajor != 2 || r.TLS == nil || r.TLS.NegotiatedProtocol != "h2" {
						t.Error("expected HTTP/2")
					}
					if r.URL.Path == "/warm" {
						w.WriteHeader(http.StatusNoContent)
						return
					}
					received.Add(1)
					panic(http.ErrAbortHandler)
				}))
				s.EnableHTTP2 = true
				s.StartTLS()
				t.Cleanup(s.Close)
				return s
			}
			b, c := server(&br), server(&cr)
			e := newProxyE2EEnv(t)
			host := b.Listener.Addr().String()
			setProxyE2EOutboundDialFunc(t, e, func(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
				bd.Add(1)
				x, err := (&net.Dialer{}).DialContext(ctx, network, host)
				if err != nil {
					return nil, err
				}
				return &partialH2Conn{x, &armed, &prefix}, nil
			})
			pool := newOutboundTransportPool()
			defer pool.CloseAll()
			send := func(path string) error {
				r, err := resolveRoutedOutbound(e.router, e.pool, "plat", "original", host)
				if err != nil {
					t.Fatal(err)
				}
				tx := &routedHTTPTransport{routedOutbound: r, router: e.router, pool: e.pool, platform: "plat", account: "original", target: host, trace: newUpstreamRequestTrace(),
					transport: func(r routedOutbound) *http.Transport {
						tr := pool.get(r.Route, r.Outbound, nil)
						if tr.TLSClientConfig == nil {
							tr.TLSClientConfig = b.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
						}
						return tr
					},
				}
				defer tx.release()
				req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, b.URL+path, nil)
				if reqErr != nil {
					t.Fatal(reqErr)
				}
				resp, sendErr := tx.RoundTrip(req)
				if sendErr == nil {
					resp.Body.Close()
				}
				if path != "/warm" && canRetryForwardRequest(req, tx.trace) {
					t.Fatal("failed write marked safe to replay")
				}
				return sendErr
			}
			if err := send("/warm"); err != nil {
				t.Fatal(err)
			}
			addFailoverNode(t, e, `{"type":"stub","server":"alternate.invalid"}`, "192.0.2.79", func(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
				cd.Add(1)
				return (&net.Dialer{}).DialContext(ctx, network, c.Listener.Addr().String())
			})
			p, _ := e.pool.GetPlatform("plat-id")
			e.pool.RebuildPlatform(p)
			if p.View().Size() != 2 {
				t.Fatal("expected an available alternative")
			}
			armed.Store(mode == "partial")
			err := send("/" + strings.Repeat("abcdefghijklmnopqrstuvwxyz", 4))
			t.Logf("Q4 h2 mode=%s b_dial=%d b_read=%d tls_prefix=%d c_dial=%d c_read=%d failed=%t", mode, bd.Load(), br.Load(), prefix.Load(), cd.Load(), cr.Load(), err != nil)
			if err == nil || ctx.Err() != nil || bd.Load() != 1 || cd.Load() != 0 || cr.Load() != 0 ||
				(mode == "partial" && (prefix.Load() != 1 || br.Load() != 0)) || (mode == "reset" && br.Load() != 1) {
				t.Fatal("unsafe retry or missing failure")
			}
		})
	}
}
