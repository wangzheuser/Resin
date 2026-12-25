package routing

import (
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

func allocationFixture(t *testing.T, policy platform.AllocationPolicy, sizes ...int) (*Router, *routerTestPool, *platform.Platform) {
	t.Helper()
	pool := newRouterTestPool()
	plat := newTestPlatform("p", "test")
	plat.AllocationPolicy = policy
	pool.addPlatform(plat)
	for i, n := range sizes {
		for j := 0; j < n; j++ {
			h, e := newRoutableEntry(t, fmt.Sprintf(`{"i":%d,"j":%d}`, i, j), fmt.Sprintf("192.0.2.%d", i+1))
			e.RecordEgressVerification(e.GetEgressIP(), time.Now(), true)
			pool.addEntry(h, e)
		}
	}
	pool.rebuildPlatformView(plat)
	return newTestRouter(pool, nil), pool, plat
}

func TestAllocationDistinctIPs(t *testing.T) {
	for _, p := range []platform.AllocationPolicy{platform.AllocationPolicyRandomIP, platform.AllocationPolicyRoundRobinIP} {
		t.Run(string(p), func(t *testing.T) {
			r, _, plat := allocationFixture(t, p, 100, 10, 1)
			for _, exclude := range []bool{false, true} {
				excluded := map[netip.Addr]struct{}{}
				n, want, tolerance := 300, 100, 0
				if p == platform.AllocationPolicyRandomIP {
					n, want, tolerance = 30000, 10000, 500
				}
				if exclude {
					excluded[netip.MustParseAddr("192.0.2.1")] = struct{}{}
					want = n / 2
				}
				counts := map[netip.Addr]int{}
				for i := 0; i < n; i++ {
					res, err := r.RouteRequestExcluding(plat.Name, "", "example.com", excluded)
					if err != nil {
						t.Fatal(err)
					}
					counts[res.EgressIP]++
				}
				if len(counts) != n/want {
					t.Fatal(counts)
				}
				for ip, c := range counts {
					if _, bad := excluded[ip]; bad || c < want-tolerance || c > want+tolerance {
						t.Fatal(counts)
					}
				}
				t.Logf("%d allocations over %d IPs: %v", n, len(counts), counts)
			}
			if r.LeaseCount(plat.ID) != 0 {
				t.Fatal("anonymous request created a lease")
			}
		})
	}
}

func TestAllocationUnusedConcurrent(t *testing.T) {
	sizes := make([]int, 64)
	for i := range sizes {
		sizes[i] = 1
	}
	r, pool, plat := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, sizes...)
	for wave := 0; wave < 2; wave++ {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < 64; i++ {
			wg.Go(func() {
				<-start
				acct := strconv.Itoa(wave*64 + i)
				var err error
				if i%2 == 0 {
					_, err = r.CreateSessionLease(plat.Name, acct, time.Minute)
				} else {
					_, err = r.RouteRequest(plat.Name, acct, "example.com")
				}
				if err != nil {
					t.Error(err)
				}
			})
		}
		close(start)
		wg.Wait()
		loads := r.SnapshotIPLoad(plat.ID)
		if len(loads) != 64 {
			t.Fatalf("wave %d: %v", wave, loads)
		}
		for _, v := range loads {
			if v != int64(wave+1) {
				t.Fatal(loads)
			}
		}
		pool.rebuildPlatformView(plat)
	}
	r.DeleteAllLeases(plat.ID)
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if _, err := r.RouteRequest(plat.Name, "same", "example.com"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if r.LeaseCount(plat.ID) != 1 || len(r.SnapshotIPLoad(plat.ID)) != 1 {
		t.Fatal("same account reserved multiple IPs")
	}
}

func TestAllocationLeastConnections(t *testing.T) {
	r, pool, plat := allocationFixture(t, platform.AllocationPolicyLeastConnections, 10, 2, 1)
	var wg sync.WaitGroup
	uses := make([]*RouteUse, 30)
	for i := range uses {
		wg.Go(func() {
			_, u, err := r.AcquireRoute(plat.Name, "", "example.com", nil)
			if err != nil {
				t.Error(err)
			}
			uses[i] = u
		})
	}
	wg.Wait()
	stats := r.ensurePlatformState(plat.ID).IPLoadStats
	if len(stats.active) != 3 {
		t.Fatal(stats.active)
	}
	for _, n := range stats.active {
		if n != 10 {
			t.Fatal(stats.active)
		}
	}
	ip := uses[0].ip
	uses[0].Release()
	uses[0].Release()
	pool.rebuildPlatformView(plat)
	res, u, err := r.AcquireRoute(plat.Name, "", "example.com", nil)
	if err != nil || res.EgressIP != ip {
		t.Fatalf("want released IP %v; got %+v %v", ip, res, err)
	}
	u.Release()
	for _, x := range uses {
		x.Release()
	}
	if len(stats.active) != 0 {
		t.Fatal(stats.active)
	}
}

func TestAllocationStickyRotationAndExclusion(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{platform.AllocationPolicyRoundRobinIP, platform.AllocationPolicyRandomIP, platform.AllocationPolicyPreferUnusedIP, platform.AllocationPolicyLeastConnections} {
		t.Run(string(policy), func(t *testing.T) {
			r, pool, p := allocationFixture(t, policy, 2, 2)
			first, err := r.RouteRequest(p.Name, "a", "site.example")
			if err != nil {
				t.Fatal(err)
			}
			for range 3 {
				hit, u, err := r.AcquireRoute(p.Name, "a", "site.example", nil)
				if err != nil || hit.NodeHash != first.NodeHash || hit.LeaseCreated {
					t.Fatal(hit, err)
				}
				u.Release()
			}
			pool.removeEntry(first.NodeHash)
			rotated, err := r.RouteRequest(p.Name, "a", "site.example")
			if err != nil || rotated.EgressIP != first.EgressIP || rotated.NodeHash == first.NodeHash || rotated.LeaseCreated {
				t.Fatal(rotated, err)
			}
			next, err := r.RouteRequestExcluding(p.Name, "a", "site.example", map[netip.Addr]struct{}{first.EgressIP: {}})
			if err != nil || next.EgressIP == first.EgressIP || !next.LeaseCreated {
				t.Fatal(next, err)
			}
			if r.DeleteLeaseIfMatch(p.ID, "a", first.NodeHash, first.EgressIP) {
				t.Fatal("stale failure removed replacement")
			}
			r.RecordTargetEgressFailure(next, "site.example", "timeout")
			r.RecordTargetEgressFailure(next, "site.example", "timeout")
			if _, _, err = r.AcquireRoute(p.Name, "", "site.example", map[netip.Addr]struct{}{first.EgressIP: {}}); !errors.Is(err, ErrNoAvailableNodes) {
				t.Fatalf("ignored circuit: %v", err)
			}
			if _, err = r.RouteRequestExcluding(p.Name, "", "elsewhere.net", map[netip.Addr]struct{}{first.EgressIP: {}}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAllocationRestoreTTLAndAccountLimit(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 1, 1)
	a, err := r.CreateSessionLease(p.Name, "parent", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	l := r.ReadLease(model.LeaseKey{PlatformID: p.ID, Account: "parent"})
	if l.ExpiryNs-l.CreatedAtNs != int64(time.Minute) {
		t.Fatal(l)
	}
	l.Account = "child"
	if err := r.UpsertLease(*l); err != nil {
		t.Fatal(err)
	}
	if r.SnapshotIPLoad(p.ID)[a.EgressIP] != 2 {
		t.Fatal("inheritance not counted")
	}
	r.DeleteAllLeases(p.ID)
	expired := *l
	expired.Account = "expired"
	expired.ExpiryNs = time.Now().Add(-time.Minute).UnixNano()
	r.RestoreLeases([]model.Lease{*l, expired})
	if r.LeaseCount(p.ID) != 1 || r.SnapshotIPLoad(p.ID)[a.EgressIP] != 1 {
		t.Fatal("invalid restore")
	}
	r.maxStickyLeases = 1
	b, err := r.RouteRequest(p.Name, "overflow", "example.com")
	if err != nil || b.LeaseCreated || b.EgressIP == a.EgressIP {
		t.Fatal(b, err)
	}
	if _, err = r.CreateSessionLease(p.Name, "overflow", time.Minute); err == nil {
		t.Fatal("session without lease")
	}
}

func TestAllocationHotSwap(t *testing.T) {
	r, pool, p := allocationFixture(t, platform.AllocationPolicyBalanced, 1, 1)
	a, u, err := r.AcquireRoute(p.Name, "old", "example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	next := newTestPlatform(p.ID, p.Name)
	next.AllocationPolicy = platform.AllocationPolicyLeastConnections
	pool.rebuildPlatformView(next)
	pool.addPlatform(next)
	b, err := r.RouteRequest(p.Name, "", "example.com")
	if err != nil || a.EgressIP == b.EgressIP {
		t.Fatal("missed old in-flight request", b, err)
	}
	hit, err := r.RouteRequest(p.Name, "old", "example.com")
	if err != nil || hit.EgressIP != a.EgressIP {
		t.Fatal("sticky route lost", err)
	}
	u.Release()
	before := r.LeaseCount(p.ID)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for range 100 {
				_, u, err := r.AcquireRoute(p.Name, "", "example.com", nil)
				if err != nil {
					t.Error(err)
				}
				u.Release()
			}
		})
	}
	for range 50 {
		pool.rebuildPlatformView(next)
	}
	wg.Wait()
	if r.LeaseCount(p.ID) != before {
		t.Fatal("lease drift")
	}
}

func TestAllocationIPMigration(t *testing.T) {
	r, pool, p := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 2, 1)
	first, _ := r.RouteRequest(p.Name, "a", "example.com")
	entry, _ := pool.GetEntry(first.NodeHash)
	addr := netip.MustParseAddr("2001:db8::5")
	entry.SetEgressIP(addr)
	entry.RecordEgressVerification(addr, time.Now(), true)
	subLookup := func(string, node.Hash) (string, bool, []string, bool) { return "test", true, nil, true }
	p.NotifyDirty(first.NodeHash, pool.GetEntry, subLookup, nil)
	next, err := r.RouteRequestExcluding(p.Name, "b", "example.com", map[netip.Addr]struct{}{
		netip.MustParseAddr("192.0.2.1"): {}, netip.MustParseAddr("192.0.2.2"): {},
	})
	if err != nil || next.EgressIP != addr {
		t.Fatal(next, err)
	}
	pool.removeEntry(first.NodeHash)
	p.NotifyDirty(first.NodeHash, pool.GetEntry, subLookup, nil)
	if len(p.EgressIndex().Members(addr)) != 0 {
		t.Fatal("stale membership")
	}
}

func TestAllocationConcurrentCap(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 1, 1, 1)
	r.maxStickyLeases = 2
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			_, err := r.RouteRequest(p.Name, strconv.Itoa(i), "example.com")
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if r.LeaseCount(p.ID) != 2 || len(r.SnapshotIPLoad(p.ID)) != 2 {
		t.Fatal(r.SnapshotIPLoad(p.ID))
	}
}

func TestAllocationNoNormalPoolScan(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{platform.AllocationPolicyPreferUnusedIP, platform.AllocationPolicyRoundRobinIP, platform.AllocationPolicyRandomIP, platform.AllocationPolicyLeastConnections} {
		r, pool, p := allocationFixture(t, policy, 100, 100, 100)
		counter := &getEntryCountPool{inner: pool}
		r.pool = counter
		_, use, err := r.AcquireRoute(p.Name, "", "example.com", nil)
		if err != nil {
			t.Fatal(err)
		}
		use.Release()
		if counter.getCalls > 12 {
			t.Fatalf("%s: %d lookups", policy, counter.getCalls)
		}
	}
}

func TestAllocationCircuitScopeAndLastEligibleIP(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{"BALANCED", "PREFER_LOW_LATENCY", "PREFER_IDLE_IP", "PREFER_UNUSED_IP", "ROUND_ROBIN_IP", "RANDOM_IP", "LEAST_CONNECTIONS"} {
		t.Run(string(policy), func(t *testing.T) {
			r, _, plat := allocationFixture(t, policy, 12, 2, 1)
			now := time.Unix(1000, 0)
			r.targetEgress = newTargetEgressCircuitTracker(func() time.Time { return now }, 16)
			a := netip.MustParseAddr("192.0.2.1")
			b := netip.MustParseAddr("192.0.2.2")
			c := netip.MustParseAddr("192.0.2.3")
			target := "api.example.co.uk:443"
			for range 2 {
				r.targetEgress.recordFailure(plat.ID, a, "https://assets.example.co.uk/path", "timeout")
			}
			excluded := map[netip.Addr]struct{}{b: {}}
			for range 12 {
				got, use, err := r.AcquireRoute(plat.Name, "", target, excluded)
				if err != nil || got.EgressIP != c {
					t.Fatalf("last eligible: %v %v", got.EgressIP, err)
				}
				use.Release()
			}
			excluded[c] = struct{}{}
			if _, err := r.RouteRequestExcluding(plat.Name, "", target, excluded); !errors.Is(err, ErrNoAvailableNodes) {
				t.Fatalf("empty pool: %v", err)
			}
			if got, err := r.RouteRequestExcluding(plat.Name, "user", "other.co.uk:443", excluded); err != nil || got.EgressIP != a {
				t.Fatalf("unrelated target blocked: %v %v", got.EgressIP, err)
			}
			if _, err := r.RouteRequestExcluding(plat.Name, "user", target, excluded); !errors.Is(err, ErrNoAvailableNodes) {
				t.Fatalf("sticky bypass: %v", err)
			}
			now = now.Add(targetEgressOpenDuration)
			if got, err := r.RouteRequestExcluding(plat.Name, "", target, excluded); err != nil || got.EgressIP != a {
				t.Fatalf("expiry: %v %v", got.EgressIP, err)
			}
		})
	}
}

func TestAllocationCircuitOutsideViewDoesNotScan(t *testing.T) {
	r, pool, plat := allocationFixture(t, platform.AllocationPolicyBalanced, 150, 150, 150)
	counter := &getEntryCountPool{inner: pool}
	r.pool = counter
	for range 2 {
		r.targetEgress.recordFailure(plat.ID, netip.MustParseAddr("192.0.2.44"), "example.com", "timeout")
	}
	if _, err := r.RouteRequest(plat.Name, "", "api.example.com:443"); err != nil {
		t.Fatal(err)
	}
	if counter.getCalls > 8 {
		t.Fatalf("unrelated exit triggered %d lookups for one P2C pick", counter.getCalls)
	}
}

func TestHandshakePreference(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{"BALANCED", "PREFER_LOW_LATENCY", "PREFER_IDLE_IP", "PREFER_UNUSED_IP", "ROUND_ROBIN_IP", "RANDOM_IP", "LEAST_CONNECTIONS"} {
		r, _, p := allocationFixture(t, policy, 1, 1, 1)
		now := time.Unix(1000, 0)
		r.targetEgress = newTargetEgressCircuitTracker(func() time.Time { return now }, 16)
		bad, u, err := r.AcquireRoute(p.Name, "first", "example.org", nil)
		if err != nil {
			t.Fatal(err)
		}
		u.Release()
		r.RecordHandshakeStatus(bad, 200)
		if !r.DeleteLeaseIfMatch(p.ID, "first", bad.NodeHash, bad.EgressIP) {
			t.Fatal("lease missing")
		}
		others := map[netip.Addr]struct{}{}
		for i := 0; i < 120; i++ {
			v, use, e := r.AcquireRoute(p.Name, strconv.Itoa(i), "example.org", nil)
			if e != nil || v.NodeHash == bad.NodeHash {
				t.Fatalf("%s chose failed node: %v", policy, e)
			}
			use.Release()
			others[v.EgressIP] = struct{}{}
		}
		if len(others) != 2 {
			t.Fatalf("%s: %d alternatives", policy, len(others))
		}
		v, err := r.RouteRequestExcluding(p.Name, "", "example.org", others)
		if err != nil || v.NodeHash != bad.NodeHash {
			t.Fatalf("lost last eligible: %v", err)
		}
		now = now.Add(2 * time.Minute)
		if r.targetEgress.deferredNode(p.ID, bad.NodeHash, bad.EgressIP, "example.org") {
			t.Fatal("not restored")
		}
	}
}

func TestHandshakeBackoffScope(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 1, 1)
	now := time.Unix(1000, 0)
	r.targetEgress = newTargetEgressCircuitTracker(func() time.Time { return now }, 16)
	v, err := r.RouteRequest(p.Name, "", "example.org")
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{0, 101, 200, 301, 403, 404, 429, 503} {
		r.RecordHandshakeStatus(v, code)
		active := code != 0 && code != 101
		if r.targetEgress.deferredNode(p.ID, v.NodeHash, v.EgressIP, "example.org") != active || r.targetEgress.deferredNode("other", v.NodeHash, v.EgressIP, "example.org") {
			t.Fatalf("scope: %d", code)
		}
		now = now.Add(31 * time.Second)
		if r.targetEgress.deferredNode(p.ID, v.NodeHash, v.EgressIP, "example.org") != (active && code != 429) {
			t.Fatalf("delay: %d", code)
		}
		now = now.Add(2 * time.Minute)
		if r.TargetEgressStats().DeferredHandshakeNodes != 0 {
			t.Fatal("expired node retained")
		}
	}
}

func TestRecoverySpreadSoftFallbackAndReset(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 1, 1)
	now := time.Unix(1000, 0)
	tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 8)
	r.targetEgress = tr
	bad, e := r.RouteRequest(p.Name, "", "example.org")
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 2; i++ {
		r.RecordTargetEgressFailure(bad, "example.org", "timeout")
		if !r.RecordTargetEgressFailure(bad, "example.org", "timeout") {
			t.Fatal("not open")
		}
		now = now.Add(targetEgressOpenDuration)
		if tr.isOpenDomain(p.ID, bad.EgressIP, "example.org") {
			t.Fatal("hard limit extended")
		}
	}
	now = now.Add(time.Minute)
	for range 10 {
		other, e := r.RouteRequest(p.Name, "", "example.org")
		if e != nil || other.EgressIP == bad.EgressIP {
			t.Fatal("failed to prefer alternative")
		}
		last, e := r.RouteRequestExcluding(p.Name, "", "example.org", map[netip.Addr]struct{}{other.EgressIP: {}})
		if e != nil || last.EgressIP != bad.EgressIP {
			t.Fatal("soft suppression removed last eligible exit")
		}
	}
	if tr.deferredNode(p.ID, bad.NodeHash, bad.EgressIP, "elsewhere.org") {
		t.Fatal("unrelated target deferred")
	}
	r.RecordTargetEgressSuccess(bad, "example.org")
	if tr.deferredNode(p.ID, bad.NodeHash, bad.EgressIP, "example.org") {
		t.Fatal("success did not restore preference")
	}
}
