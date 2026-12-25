package routing

import (
	"errors"
	"net/netip"
	"regexp"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/Resinat/Resin/internal/topology"
)

func coldLeaseFixture(t *testing.T) (*Router, *routerTestPool, *platform.Platform, *node.NodeEntry, model.Lease) {
	t.Helper()
	pool := newRouterTestPool()
	plat := newTestPlatform("cold-lease", "cold-lease")
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.addPlatform(plat)
	hash, entry := newRoutableEntry(t, `{"id":"cold-lease"}`, "203.0.113.91")
	now := time.Now()
	entry.LastEgressUpdate.Store(now.Add(-3 * time.Minute).UnixNano())
	pool.addEntry(hash, entry)
	pool.rebuildPlatformView(plat)
	if !entry.EgressVerification().CheckedAt.IsZero() || plat.View().Contains(hash) {
		t.Fatal("cold fixture must have metadata but no process-local verification")
	}
	lease := model.Lease{PlatformID: plat.ID, Account: "sticky", NodeHash: hash.Hex(), EgressIP: entry.GetEgressIP().String(),
		CreatedAtNs: now.Add(-2 * time.Minute).UnixNano(), ExpiryNs: now.Add(20 * time.Minute).UnixNano(), LastAccessedNs: now.Add(-time.Minute).UnixNano()}
	return newTestRouter(pool, nil), pool, plat, entry, lease
}

func TestPendingVerificationDoesNotRetainIneligibleLease(t *testing.T) {
	for _, reason := range []string{"disabled", "regex", "region"} {
		t.Run(reason, func(t *testing.T) {
			_, _, plat, entry, original := coldLeaseFixture(t)
			subs := topology.NewSubscriptionManager()
			oldSub := subscription.NewSubscription("sub-test", "old", "", true, false)
			newSub := subscription.NewSubscription("replacement", "eligible", "", true, false)
			subs.Register(oldSub)
			subs.Register(newSub)
			oldSub.ManagedNodes().StoreNode(entry.Hash, subscription.ManagedNode{Tags: []string{"keep"}})
			hash, replacement := newRoutableEntry(t, `{"id":"replacement"}`, "203.0.113.92")
			replacement.AddSubscriptionID(newSub.ID)
			newSub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"keep"}})
			entry.SetEgressRegion("us")
			replacement.SetEgressRegion("jp")
			replacement.RecordEgressVerification(replacement.GetEgressIP(), time.Now(), true)
			pool := topology.NewGlobalNodePool(topology.PoolConfig{
				SubLookup: subs.Lookup, MaxLatencyTableEntries: 16, MaxConsecutiveFailures: func() int { return 3 },
			})
			pool.LoadNodeFromBootstrap(entry)
			pool.LoadNodeFromBootstrap(replacement)
			switch reason {
			case "disabled":
				oldSub.SetEnabled(false)
			case "regex":
				plat.RegexFilters = []*regexp.Regexp{regexp.MustCompile("^eligible/keep$")}
			case "region":
				plat.RegionFilters = []string{"jp"}
			}
			pool.BuildAndRegisterPlatform(plat)
			if !entry.IsHealthy() || !entry.EgressVerification().CheckedAt.IsZero() ||
				pool.MatchesPlatformLabels(plat, entry, pool.MakeSubLookup()) ||
				!plat.View().Contains(hash) || plat.View().Contains(entry.Hash) {
				t.Fatal("fixture must have an ineligible pending lease and a verified replacement")
			}
			r := newTestRouter(pool, nil)
			if err := r.UpsertLease(original); err != nil {
				t.Fatal(err)
			}
			route, use, err := r.AcquireRoute(plat.Name, original.Account, "example.com", nil)
			if err != nil || use == nil {
				t.Fatalf("ineligible pending lease blocked a verified replacement: %v", err)
			}
			defer use.Release()
			if route.SelectedEntry() != replacement || !route.LeaseCreated {
				t.Fatal("ineligible pending lease was not replaced by the qualified route")
			}
			got := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account})
			loads := r.SnapshotIPLoad(plat.ID)
			if got == nil || got.NodeHash != hash.Hex() || got.EgressIP != replacement.GetEgressIP().String() ||
				r.LeaseCount(plat.ID) != 1 || loads[entry.GetEgressIP()] != 0 || loads[replacement.GetEgressIP()] != 1 {
				t.Fatal("replacement retained the stale lease or its load")
			}
		})
	}
}

func TestPendingVerificationRetainsLeaseAfterOutboundReplacement(t *testing.T) {
	r, pool, plat, entry, original := coldLeaseFixture(t)
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
	pool.rebuildPlatformView(plat)
	if err := r.UpsertLease(original); err != nil {
		t.Fatal(err)
	}
	previousOwner := entry.Outbound.Load()
	replacement := testutil.NewNoopOutbound()
	entry.Outbound.Store(&replacement)
	if entry.Outbound.Load() == previousOwner {
		t.Fatal("test did not replace the outbound owner")
	}
	pool.rebuildPlatformView(plat)
	_, use, err := r.AcquireRoute(plat.Name, original.Account, "example.com", nil)
	if !errors.Is(err, ErrNoAvailableNodes) || use != nil {
		t.Fatal("replacement outbound used its predecessor's verification")
	}
	got := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account})
	if got == nil || *got != original || r.LeaseCount(plat.ID) != 1 || r.SnapshotIPLoad(plat.ID)[entry.GetEgressIP()] != 1 {
		t.Fatal("pending replacement verification discarded the original lease")
	}
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
	pool.rebuildPlatformView(plat)
	route, use, err := r.AcquireRoute(plat.Name, original.Account, "example.com", nil)
	if err != nil || route.LeaseCreated || route.SelectedEntry() != entry {
		t.Fatalf("newly verified replacement did not resume the original lease: %v", err)
	}
	use.Release()
	got = r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account})
	if got == nil || got.CreatedAtNs != original.CreatedAtNs || got.ExpiryNs != original.ExpiryNs {
		t.Fatal("owner validation reset the original lease identity or TTL")
	}
}

func TestColdLeaseKeepsKnownInvalidations(t *testing.T) {
	for _, reason := range []string{"expired_stable", "expired_lease", "removed_node", "changed_ip", "unhealthy", "hard_exclusion", "target_circuit", "unstable"} {
		t.Run(reason, func(t *testing.T) {
			r, pool, plat, entry, original := coldLeaseFixture(t)
			excluded := map[netip.Addr]struct{}{}
			switch reason {
			case "expired_stable":
				entry.RecordEgressVerification(entry.GetEgressIP(), time.Now().Add(-2*time.Hour), true)
			case "expired_lease":
				original.ExpiryNs = time.Now().Add(-time.Minute).UnixNano()
			case "removed_node":
				pool.removeEntry(entry.Hash)
			case "changed_ip":
				entry.SetEgressIP(netip.MustParseAddr("203.0.113.92"))
			case "unhealthy":
				entry.CircuitOpenSince.Store(time.Now().UnixNano())
			case "hard_exclusion":
				excluded[entry.GetEgressIP()] = struct{}{}
			case "target_circuit":
				for range 2 {
					r.RecordTargetEgressFailure(RouteResult{PlatformID: plat.ID, EgressIP: entry.GetEgressIP()}, "example.com", "timeout")
				}
			case "unstable":
				entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), false)
			}
			pool.rebuildPlatformView(plat)
			if err := r.UpsertLease(original); err != nil {
				t.Fatal(err)
			}
			_, use, err := r.AcquireRoute(plat.Name, original.Account, "example.com", excluded)
			if !errors.Is(err, ErrNoAvailableNodes) || use != nil {
				t.Fatalf("invalid/unverified node carried proxy traffic: %v", err)
			}
			got := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account})
			if reason == "expired_stable" {
				if got == nil || *got != original || r.LeaseCount(plat.ID) != 1 {
					t.Fatal("a previously stable node's expired validation deleted its live lease")
				}
			} else if got != nil || r.LeaseCount(plat.ID) != 0 || len(r.SnapshotIPLoad(plat.ID)) != 0 {
				t.Fatal("known invalidation retained a stale lease or its load")
			}
		})
	}
}

func TestPendingVerificationRetainsRestoredLease(t *testing.T) {
	for _, loader := range []string{"restore", "upsert"} {
		t.Run(loader, func(t *testing.T) {
			r, pool, plat, entry, original := coldLeaseFixture(t)
			if loader == "restore" {
				r.RestoreLeases([]model.Lease{original})
			} else if err := r.UpsertLease(original); err != nil {
				t.Fatal(err)
			}
			if got := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account}); got == nil || *got != original {
				t.Fatal("bootstrap/upsert rejected dormant metadata")
			}
			for range 2 {
				_, use, err := r.AcquireRoute(plat.Name, original.Account, "example.com", nil)
				if !errors.Is(err, ErrNoAvailableNodes) || use != nil {
					t.Fatal("pending verification allowed proxy traffic")
				}
				got := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account})
				stats := r.ensurePlatformState(plat.ID).IPLoadStats
				if got == nil || *got != original || r.LeaseCount(plat.ID) != 1 || stats.Get(entry.GetEgressIP()) != 1 || stats.total != 1 || len(stats.active) != 0 {
					t.Fatal("pending verification discarded or modified the active sticky lease")
				}
			}
			entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
			pool.rebuildPlatformView(plat)
			route, use, err := r.AcquireRoute(plat.Name, original.Account, "example.com", nil)
			if err != nil || route.LeaseCreated || route.NodeHash != entry.Hash || route.EgressIP != entry.GetEgressIP() {
				t.Fatalf("validated node did not reuse its dormant lease: %v", err)
			}
			use.Release()
			got := r.ReadLease(model.LeaseKey{PlatformID: plat.ID, Account: original.Account})
			if got == nil || got.CreatedAtNs != original.CreatedAtNs || got.ExpiryNs != original.ExpiryNs || r.LeaseCount(plat.ID) != 1 {
				t.Fatal("resuming a verified lease changed its identity, expiry or accounting")
			}
		})
	}
}
