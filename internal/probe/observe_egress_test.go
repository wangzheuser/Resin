package probe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type identityTestOutbound struct {
	adapter.Outbound
	address string
	dials   atomic.Int32
}

func (o *identityTestOutbound) DialContext(ctx context.Context, network string, _ M.Socksaddr) (net.Conn, error) {
	o.dials.Add(1)
	var dialer net.Dialer
	return dialer.DialContext(ctx, network, o.address)
}

func TestObserveEgressRejectsProtocolDependentIdentity(t *testing.T) {
	for _, same := range []bool{true, false} {
		t.Run(fmt.Sprint(same), func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ip := "8.8.8.8"
				if requests.Add(1) == 2 && !same {
					ip = "1.1.1.1"
				}
				_, _ = fmt.Fprintf(w, "ip=%s\nloc=US\n", ip)
			}))
			defer srv.Close()
			address := srv.Listener.Addr().String()
			ob := &identityTestOutbound{address: address}
			wrapped := adapter.Outbound(ob)
			entry := node.NewNodeEntry(node.Hash{1}, nil, time.Now(), 1)
			entry.Outbound.Store(&wrapped)
			entry.SetEgressIP(netip.MustParseAddr("8.8.8.8"))
			ip, err := observeEgress(context.Background(), entry, 3*time.Second, srv.URL)
			if same && (err != nil || ip.String() != "8.8.8.8") {
				t.Fatalf("same identity: ip=%s err=%v", ip, err)
			}
			if result, stage := ObservationFailure(err); !same && (result != "protocol_mismatch" || stage != "alpn_compare") {
				t.Fatalf("unexpected identity result=%s stage=%s", result, stage)
			}
			if requests.Load() != 2 || ob.dials.Load() != 2 {
				t.Fatalf("fresh identity observations: requests=%d dials=%d", requests.Load(), ob.dials.Load())
			}
		})
	}
}

func TestObservationFailureStages(t *testing.T) {
	for _, tc := range []struct{ result, stage string }{
		{"parse_error", "http1_parse"},
		{"http_status", "alpn_http_403"},
		{"timeout", "http1_start"},
		{"canceled", "http1_start"},
		{"fetch_error", "http1_tls"},
	} {
		t.Run(tc.result, func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.result == "parse_error" {
					fmt.Fprintln(w, "ip=private-hostname")
				} else if requests.Add(1) == 1 {
					fmt.Fprintln(w, "ip=8.8.8.8")
				} else {
					w.WriteHeader(http.StatusForbidden)
				}
			}))
			defer srv.Close()
			wrapped := adapter.Outbound(&identityTestOutbound{address: srv.Listener.Addr().String()})
			entry := node.NewNodeEntry(node.Hash{1}, nil, time.Now(), 1)
			entry.Outbound.Store(&wrapped)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			timeout, url := time.Second, srv.URL
			switch tc.result {
			case "timeout":
				timeout = 0
			case "canceled":
				cancel()
			case "fetch_error":
				url = "https://example.test"
			}
			_, err := observeEgress(ctx, entry, timeout, url)
			if result, stage := ObservationFailure(err); result != tc.result || stage != tc.stage {
				t.Fatalf("result=%s stage=%s err=%v", result, stage, err)
			}
			var status *netutil.HTTPStatusError
			if tc.result == "http_status" && (!errors.As(err, &status) || status.StatusCode != 403) {
				t.Fatal("lost status cause")
			}
		})
	}
}

type traceHostOutbound struct {
	adapter.Outbound
	host chan string
}

func (o traceHostOutbound) DialContext(ctx context.Context, network string, dest M.Socksaddr) (net.Conn, error) {
	o.host <- dest.Fqdn
	return nil, errors.New("stop before network")
}

func TestObserveEgressRoundHosts(t *testing.T) {
	hosts := make(chan string, 2)
	e := node.NewNodeEntry(node.Hash{1}, nil, time.Now(), 1)
	var out adapter.Outbound = traceHostOutbound{host: hosts}
	e.Outbound.Store(&out)
	for i, want := range []string{"cloudflare.com", "www.cloudflare.com"} {
		if _, err := ObserveEgress(context.Background(), e, time.Second, i+1); err == nil {
			t.Fatal("missing dial error")
		}
		select {
		case got := <-hosts:
			if got != want {
				t.Fatalf("round %d host %q, want %q", i+1, got, want)
			}
		default:
			t.Fatal("missing dial")
		}
	}
}

func TestObservationTCPFailure(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wrapped := adapter.Outbound(&identityTestOutbound{address: listener.Addr().String()})
	listener.Close()
	entry := node.NewNodeEntry(node.Hash{1}, nil, time.Now(), 1)
	entry.Outbound.Store(&wrapped)
	_, err = observeEgress(context.Background(), entry, 3*time.Second, "http://example.org")
	if _, stage := ObservationFailure(err); stage != "http1_tcp" {
		t.Fatalf("expected TCP error, got %s", stage)
	}
}
