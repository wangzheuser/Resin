package egressintel

import (
	"context"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/Resinat/Resin/internal/topology"
)

func TestScanDeduplicatesClassifiesAndVerifies(t *testing.T) {
	repo, closer, err := state.PersistenceBootstrap(t.TempDir(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closer.Close() })
	shared := netip.MustParseAddr("1.1.1.1")
	changed := netip.MustParseAddr("1.0.0.1")
	var lookups int
	service := &Service{
		repo: repo.CacheRepo, limit: 1, ttl: time.Hour, records: make(map[netip.Addr]model.EgressIntel),
		lookup: func(_ context.Context, ip netip.Addr) (model.EgressIntel, error) {
			if ip != shared {
				t.Fatalf("unexpected lookup: %v", ip)
			}
			lookups++
			return model.EgressIntel{NetworkType: "residential"}, nil
		},
	}
	subs := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub", "subscription", "", true, false)
	subs.Register(sub)
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup: subs.Lookup, MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 },
	})
	plat := platform.NewPlatform("test", "Residential", nil, nil)
	plat.EgressFilter.ResidentialOnly = true
	plat.EgressIntel = service.Lookup
	pool.RegisterPlatform(plat)
	createEntry := func(server string) *node.NodeEntry {
		raw := []byte(`{"type":"ss","server":"` + server + `"}`)
		hash := node.HashFromRawOptions(raw)
		sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"unknown"}})
		pool.AddNodeFromSub(hash, raw, sub.ID)
		entry, _ := pool.GetEntry(hash)
		outbound := testutil.NewNoopOutbound()
		entry.Outbound.Store(&outbound)
		entry.SetEgressIP(shared)
		entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
		pool.RecordResult(hash, true)
		return entry
	}
	stable := createEntry("stable.example")
	rotating := createEntry("rotating.example")
	var stableSamples atomic.Int32
	var rotatingSamples atomic.Int32
	var retries atomic.Int32
	observe := func(_ context.Context, entry *node.NodeEntry) (netip.Addr, error) {
		if entry == rotating && rotatingSamples.Add(1) == 2 {
			return changed, nil
		}
		if entry == stable {
			stableSamples.Add(1)
		}
		return shared, nil
	}
	ctx := context.Background()
	service.scan(ctx, pool, observe, func(node.Hash) { retries.Add(1) })
	if lookups != 1 || stableSamples.Load() != 2 || rotatingSamples.Load() != 2 || retries.Load() != 1 ||
		!plat.View().Contains(stable.Hash) || plat.View().Contains(rotating.Hash) {
		t.Fatalf("lookups=%d samples=%d/%d retries=%d routable=%d",
			lookups, stableSamples.Load(), rotatingSamples.Load(), retries.Load(), plat.View().Size())
	}
	records, err := repo.LoadEgressIntel(time.Now().Unix())
	if err != nil || records[shared].NetworkType != "residential" {
		t.Fatalf("persisted cache unavailable: %v", err)
	}
	allowed, err := repo.TakeEgressIntelBudget(ctx, time.Now().UTC().Format(time.DateOnly), 1)
	if err != nil || allowed {
		t.Fatalf("daily quota was not persisted: allowed=%v err=%v", allowed, err)
	}
	pool.UpdateNodeEgressIP(stable.Hash, &changed, nil)
	if plat.View().Contains(stable.Hash) {
		t.Fatal("old classification survived real exit change")
	}
}
