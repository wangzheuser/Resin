package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type generationSwitchPool struct {
	outbound.PoolAccessor
	lookups int
	change  func(node.Hash)
}

func (p *generationSwitchPool) GetEntry(hash node.Hash) (*node.NodeEntry, bool) {
	p.lookups++
	p.change(hash)
	return p.PoolAccessor.GetEntry(hash)
}

func TestResolveRouteDoesNotMixNodeGenerations(t *testing.T) {
	for _, tc := range []struct {
		name                                       string
		changedIP, always, outboundOnly, blockedIP bool
	}{
		{name: "same_ip"},
		{name: "changed_ip", changedIP: true},
		{name: "bounded_reselection", always: true},
		{name: "outbound_owner_changed", outboundOnly: true},
		{name: "hard_exclusion", changedIP: true, blockedIP: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newProxyE2EEnv(t)
			raw := json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`)
			hash := node.HashFromRawOptions(raw)
			old, _ := env.pool.GetEntry(hash)
			oldIP := old.GetEgressIP()
			installStickyLease(t, env.router, "generation", hash, oldIP)
			var current *node.NodeEntry
			var currentOutbound adapter.Outbound
			newErr := errors.New("selected replacement outbound")
			pool := &generationSwitchPool{PoolAccessor: env.pool}
			pool.change = func(selected node.Hash) {
				if selected != hash {
					t.Fatal("unexpected selected node")
				}
				if !tc.always && pool.lookups != 1 {
					return
				}
				if !tc.outboundOnly {
					env.pool.RemoveNodeFromSub(hash, "sub-1")
					env.pool.AddNodeFromSub(hash, raw, "sub-1")
				}
				current, _ = env.pool.GetEntry(hash)
				currentOutbound = &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
					return nil, newErr
				}}
				ob := currentOutbound
				current.Outbound.Store(&ob)
				ip := oldIP
				if tc.changedIP {
					ip = netip.MustParseAddr("203.0.113.20")
				}
				current.SetEgressIP(ip)
				current.LastEgressUpdate.Store(time.Now().UnixNano())
				current.RecordEgressVerification(ip, time.Now(), true)
				current.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
				env.pool.RecordResult(hash, true)
				env.pool.NotifyNodeDirty(hash)
			}
			excluded := make(map[netip.Addr]struct{})
			wantLookups := 2
			if tc.blockedIP {
				excluded[netip.MustParseAddr("203.0.113.20")] = struct{}{}
				wantLookups = 1
			}
			routed, err := resolveRoutedOutboundExcluding(env.router, pool, "plat", "generation", "example.com:443", excluded)
			if pool.lookups != wantLookups {
				plat, _ := env.pool.GetPlatform("plat-id")
				t.Fatalf("pool lookups = %d, want two selections after node replacement: err=%v healthy=%t latency=%t view=%t enabled=%t by_ip=%t", pool.lookups, err, current.IsHealthy(), current.HasLatency(), plat.View().Contains(hash), current.HasEnabledSubscription(env.pool.MakeSubLookup()), plat.AllocationPolicy.ByIP())
			}
			if tc.always || tc.blockedIP {
				if err != ErrNoAvailableNodes {
					t.Fatalf("continually replaced route was accepted: %v", err)
				}
				if env.router.LeaseCount("plat-id") != 0 || len(env.router.SnapshotIPLoad("plat-id")) != 0 {
					t.Fatal("failed reselection retained its lease or lease load")
				}
				if tc.blockedIP && len(excluded) != 1 {
					t.Fatal("reselection changed the caller's hard exclusions")
				}
				return
			}
			if err != nil {
				t.Fatalf("replacement was not reselected: %v", err)
			}
			defer routed.Use.Release()
			if (current == old) != tc.outboundOnly || routed.Route.EgressIP != current.GetEgressIP() || routed.Outbound != currentOutbound {
				t.Fatal("selected route and outbound do not belong to the replacement")
			}
			if _, err := routed.Outbound.DialContext(context.Background(), "tcp", M.ParseSocksaddr("example.com:443")); !errors.Is(err, newErr) {
				t.Fatalf("wrong generation dialed: %v", err)
			}
			lease := env.router.ReadLease(model.LeaseKey{PlatformID: "plat-id", Account: "generation"})
			if lease == nil || lease.NodeHash != hash.Hex() || lease.EgressIP != current.GetEgressIP().String() {
				t.Fatal("replacement route did not commit its matching lease")
			}
			loads := env.router.SnapshotIPLoad("plat-id")
			if env.router.LeaseCount("plat-id") != 1 || len(loads) != 1 || loads[current.GetEgressIP()] != 1 {
				t.Fatalf("reselection corrupted lease accounting: %v", loads)
			}
		})
	}
}
