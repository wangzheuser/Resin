package routing

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

func routeIdentityFixture(t *testing.T, policy platform.AllocationPolicy) (*Router, *routerTestPool, *platform.Platform, *node.NodeEntry) {
	t.Helper()
	pool := newRouterTestPool()
	plat := newTestPlatform("identity", "identity")
	plat.AllocationPolicy = policy
	pool.addPlatform(plat)
	h, entry := newRoutableEntry(t, `{"secret":"route-identity-secret"}`, "203.0.113.51")
	entry.LastEgressUpdate.Store(time.Now().UnixNano())
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
	pool.addEntry(h, entry)
	pool.rebuildPlatformView(plat)
	return newTestRouter(pool, nil), pool, plat, entry
}

func TestRouteResultCapturesSelectedEntry(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{platform.AllocationPolicyBalanced, platform.AllocationPolicyPreferUnusedIP} {
		t.Run(string(policy), func(t *testing.T) {
			r, pool, plat, entry := routeIdentityFixture(t, policy)
			for _, account := range []string{"", "sticky", "sticky"} {
				route, err := r.RouteRequest(plat.Name, account, "example.com")
				if err != nil || route.SelectedEntry() != entry || route.SelectedOutbound() != entry.Outbound.Load() {
					t.Fatalf("selection lost its node instance: %v", err)
				}
				data, err := json.Marshal(route)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(data, &fields); err != nil || len(fields) != 9 {
					t.Fatalf("internal snapshot changed the JSON contract: %v", err)
				}
				for _, formatted := range []string{string(data), fmt.Sprintf("%v", route), fmt.Sprintf("%+v", route), fmt.Sprintf("%#v", route)} {
					if strings.Contains(formatted, "route-identity-secret") || strings.Contains(formatted, "RawOptions") {
						t.Fatal("node configuration leaked through route serialization or formatting")
					}
				}
			}
			h, replacement := newRoutableEntry(t, `{"id":"same-ip-rotation"}`, entry.GetEgressIP().String())
			replacement.LastEgressUpdate.Store(time.Now().UnixNano())
			replacement.RecordEgressVerification(replacement.GetEgressIP(), time.Now(), true)
			pool.addEntry(h, replacement)
			entry.CircuitOpenSince.Store(time.Now().UnixNano())
			pool.rebuildPlatformView(plat)
			route, err := r.RouteRequest(plat.Name, "sticky", "example.com")
			if err != nil || route.SelectedEntry() != replacement || route.SelectedOutbound() != replacement.Outbound.Load() || route.NodeHash != h || route.LeaseCreated {
				t.Fatalf("same-IP rotation lost its selected instance: %v", err)
			}
		})
	}
}

func TestDiscardRouteLeasePreservesAccountingAndNewerLease(t *testing.T) {
	r, _, plat, entry := routeIdentityFixture(t, platform.AllocationPolicyPreferUnusedIP)
	route, firstUse, err := r.AcquireRoute(plat.Name, "account", "example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer firstUse.Release()
	stats := r.ensurePlatformState(plat.ID).IPLoadStats
	ip := entry.GetEgressIP()
	if stats.Get(ip) != 1 || stats.active[ip] != 1 || !r.DiscardRouteLease(route, "account", "example.com", nil) {
		t.Fatal("stale route lease was not retracted")
	}
	if stats.Get(ip) != 0 || stats.total != 0 || stats.active[ip] != 1 {
		t.Fatal("lease discard changed active-request accounting")
	}
	if _, failed := r.targetEgress.failedLeaseEgress(plat.ID, "account"); failed {
		t.Fatal("stale instance was treated as a failed egress IP")
	}
	next, secondUse, err := r.AcquireRoute(plat.Name, "account", "example.com", nil)
	if err != nil || next.EgressIP != ip {
		t.Fatalf("same-IP replacement was excluded: %v", err)
	}
	defer secondUse.Release()
	firstUse.Release()
	secondUse.Release()
	firstUse.Release()
	secondUse.Release()
	if len(stats.active) != 0 || stats.Get(ip) != 1 || stats.total != 1 {
		t.Fatal("reselection leaked or double-released active load")
	}
	fresh := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: "account"})
	fresh.CreatedAtNs++
	if err := r.UpsertLease(*fresh); err != nil {
		t.Fatal(err)
	}
	if r.DiscardRouteLease(next, "account", "example.com", nil) || r.LeaseCount(plat.ID) != 1 {
		t.Fatal("old selection discarded a concurrently recreated same-node/IP lease")
	}
	if !r.DeleteLeaseIfMatch(plat.ID, "account", next.NodeHash, next.EgressIP) {
		t.Fatal("existing conditional removal stopped working")
	}
	if _, failed := r.targetEgress.failedLeaseEgress(plat.ID, "account"); !failed {
		t.Fatal("existing dial-failure IP exclusion was lost")
	}
	r.targetEgress.clearFailedLeaseEgress(plat.ID, "account")
	fresh.CreatedAtNs = 0
	if err := r.UpsertLease(*fresh); err != nil {
		t.Fatal(err)
	}
	legacy, err := r.RouteRequest(plat.Name, "account", "example.com")
	if err != nil || !r.DiscardRouteLease(legacy, "account", "example.com", nil) || r.LeaseCount(plat.ID) != 0 {
		t.Fatalf("zero-timestamp legacy lease was not matched exactly: %v", err)
	}
}
