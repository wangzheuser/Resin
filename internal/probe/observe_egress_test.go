package probe

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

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
			if !same && err == nil {
				t.Fatal("accepted HTTP protocol-dependent identity")
			}
			if requests.Load() != 2 || ob.dials.Load() != 2 {
				t.Fatalf("fresh identity observations: requests=%d dials=%d", requests.Load(), ob.dials.Load())
			}
		})
	}
}
