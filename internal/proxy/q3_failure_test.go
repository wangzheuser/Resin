package proxy

import (
	"fmt"
	"net/http"
	"testing"
)

func TestQ3PoolBound(t *testing.T)   { testPoolBound(t, 2, 12, 2) }
func TestQ3PoolDefault(t *testing.T) { testPoolBound(t, 0, 300, 256) }

func testPoolBound(t *testing.T, configured, nodes, limit int) {
	for _, order := range []string{"probe-first", "route-first", "owner-change"} {
		t.Run(order, func(t *testing.T) {
			e := newProxyE2EEnv(t)
			p := NewOutboundTransportPool(OutboundTransportConfig{MaxTransports: configured})
			defer p.CloseAll()
			for i := range nodes {
				h, entry := addFailoverNode(t, e, fmt.Sprintf(`{"type":"stub","server":"local-%d.invalid"}`, i), fmt.Sprintf("198.18.%d.%d", i/254, 1+i%254), nil)
				account := fmt.Sprint(i)
				installStickyLease(t, e.router, account, h, entry.GetEgressIP())
				resolve := func() routedOutbound {
					r, err := resolveRoutedOutbound(e.router, e.pool, "plat", account, "pool.invalid")
					if err != nil || r.Route.NodeHash != h {
						t.Fatal("wrong route")
					}
					r.Use.Release()
					return r
				}
				rt := resolve()
				var probe, route *http.Transport
				if order == "probe-first" {
					probe = p.Get(h, rt.Outbound, nil)
					route = p.get(rt.Route, rt.Outbound, nil)
				} else {
					route = p.get(rt.Route, rt.Outbound, nil)
					probe = p.Get(h, rt.Outbound, nil)
					if order == "owner-change" {
						next := rt.Outbound
						entry.Outbound.Store(&next)
						now := resolve()
						old := route
						route = p.get(now.Route, now.Outbound, nil)
						if route == old || p.Get(h, rt.Outbound, nil) != probe {
							t.Fatal("owner change did not replace only the route")
						}
					}
				}
				if probe == route || p.transportCount() != min(limit, 2*(i+1)) || len(p.order) != p.transportCount() {
					t.Fatalf("node=%d pool=%d order=%d limit=%d", i, p.transportCount(), len(p.order), limit)
				}
			}
			seen := make(map[*http.Transport]bool)
			for _, slot := range p.order {
				entries := p.transports
				if slot.probe {
					entries = p.probeTransports
				}
				got, ok := entries.Load(slot.hash)
				if !ok || seen[slot.transport] || slot.transport != got.transport {
					t.Fatal("duplicate or detached eviction record")
				}
				seen[slot.transport] = true
			}
			t.Logf("QR cap=%d nodes=%d pool=%d order=%d probes=%d routes=%d", limit, nodes, p.transportCount(), len(p.order), p.probeTransports.Size(), p.transports.Size())
			p.CloseAll()
			if p.transportCount() != 0 || len(p.order) != 0 {
				t.Fatal("pool not drained")
			}
		})
	}
}
