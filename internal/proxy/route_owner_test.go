package proxy

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

func TestRouteOwnerChangedAfterAdmission(t *testing.T) {
	for _, verified := range []bool{false, true} {
		name := "pending_replacement"
		if verified {
			name = "verified_replacement"
		}
		t.Run(name, func(t *testing.T) {
			env := newProxyE2EEnv(t)
			raw := []byte(`{"type":"stub","server":"127.0.0.1","server_port":1}`)
			hash := node.HashFromRawOptions(raw)
			entry, _ := env.pool.GetEntry(hash)
			entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
			plat := platform.NewPlatform("plat-id", "plat", nil, nil)
			plat.StickyTTLNs = int64(time.Hour)
			plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
			if err := env.pool.ReplacePlatform(plat); err != nil {
				t.Fatal(err)
			}
			replacement := adapter.Outbound(&mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
				return nil, errors.New("replacement owner")
			}})
			callbacks := 0
			router := routing.NewRouter(routing.RouterConfig{Pool: env.pool,
				NodeTagResolver: func(node.Hash) string {
					callbacks++
					if callbacks == 1 {
						entry.Outbound.Store(&replacement)
						if verified {
							entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
						}
						env.pool.NotifyNodeDirty(hash)
					}
					return "test-node"
				},
			})
			installStickyLease(t, router, "owner", hash, entry.GetEgressIP())
			key := model.LeaseKey{PlatformID: plat.ID, Account: "owner"}
			original := *router.ReadLease(key)
			routed, err := resolveRoutedOutbound(router, env.pool, plat.Name, key.Account, "example.com:443")
			if routed.Use != nil {
				defer routed.Use.Release()
			}
			if callbacks == 0 {
				t.Fatal("test did not change the outbound after route admission")
			}
			if verified {
				if err != nil || callbacks != 2 || routed.Outbound != replacement {
					t.Fatalf("verified replacement was borrowed without reselection: callbacks=%d err=%v", callbacks, err)
				}
				return
			}
			if err != ErrNoAvailableNodes {
				t.Fatal("old admission granted traffic to an unverified replacement")
			}
			lease := router.ReadLease(key)
			if lease == nil || lease.NodeHash != original.NodeHash || lease.EgressIP != original.EgressIP ||
				lease.CreatedAtNs != original.CreatedAtNs || lease.ExpiryNs != original.ExpiryNs || router.LeaseCount(plat.ID) != 1 {
				t.Fatal("owner verification pending destroyed the admitted lease")
			}
			entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
			env.pool.NotifyNodeDirty(hash)
			resumed, err := resolveRoutedOutbound(router, env.pool, plat.Name, key.Account, "example.com:443")
			if err != nil || resumed.Outbound != replacement || resumed.Route.LeaseCreated {
				t.Fatalf("validated owner did not resume the dormant lease: %v", err)
			}
			resumed.Use.Release()
		})
	}
}
