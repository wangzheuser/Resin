package routing

import (
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

func TestTargetQualityRouting(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{"BALANCED", "PREFER_LOW_LATENCY", "PREFER_IDLE_IP", "PREFER_UNUSED_IP", "ROUND_ROBIN_IP", "RANDOM_IP", "LEAST_CONNECTIONS"} {
		t.Run(string(policy), func(t *testing.T) {
			r, _, p := allocationFixture(t, policy, 1, 1, 1)
			now := time.Unix(1000, 0)
			r.targetEgress = newTargetEgressCircuitTracker(func() time.Time { return now }, 16)
			a, b, c := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2"), netip.MustParseAddr("192.0.2.3")
			const target = "api.example.org:443"
			exclude := map[netip.Addr]struct{}{a: {}}
			choose := func(want netip.Addr) {
				t.Helper()
				for range 8 {
					route, use, err := r.AcquireRoute(p.Name, "", target, exclude)
					if err != nil || route.EgressIP != want {
						t.Fatalf("unexpected retry selection: %v", err)
					}
					use.Release()
				}
			}
			good := RouteResult{PlatformID: p.ID, EgressIP: c}
			r.RecordTargetEgressSuccess(good, "www.example.org:443")
			choose(c)
			if r.RecordTargetEgressFailure(good, target, "timeout") {
				t.Fatal("opened on first failure")
			}
			if r.targetEgress.recentSuccess(p.ID, "example.org", c, node.Zero) {
				t.Fatal("failure retained stale success")
			}
			choose(b)
			for range 16 {
				got, err := r.RouteRequest(p.Name, "", target)
				if err != nil || got.EgressIP == c {
					t.Fatal("first allocation ignored recent failure")
				}
			}
			exclude[b] = struct{}{}
			choose(c)
			if !r.RecordTargetEgressFailure(good, target, "timeout") {
				t.Fatal("second failure did not open")
			}
			r.RecordTargetEgressSuccess(good, target)
			if _, err := r.RouteRequestExcluding(p.Name, "", target, exclude); !errors.Is(err, ErrNoAvailableNodes) {
				t.Fatal("bypassed hard exclusions")
			}
			now = now.Add(targetEgressOpenDuration)
			choose(c)
			if r.LeaseCount(p.ID) != 0 || len(r.SnapshotIPLoad(p.ID)) != 0 {
				t.Fatal("leaked load")
			}
		})
	}
}

func TestTargetQualityFallbackAndScope(t *testing.T) {
	r, pool, plat := allocationFixture(t, platform.AllocationPolicyRoundRobinIP, 1, 1, 1)
	now := time.Unix(1000, 0)
	tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 4)
	r.targetEgress = tr
	first, err := r.RouteRequest(plat.Name, "sticky", "example.org")
	if err != nil {
		t.Fatal(err)
	}
	r.RecordTargetEgressFailure(first, "example.org", "timeout")
	hit, err := r.RouteRequest(plat.Name, "sticky", "example.org")
	if err != nil || hit.EgressIP != first.EgressIP || hit.LeaseCreated {
		t.Fatal("soft failure broke sticky lease")
	}
	if tr.deferredNode(plat.ID, first.NodeHash, first.EgressIP, "elsewhere.org") || tr.deferredNode("other", first.NodeHash, first.EgressIP, "example.org") {
		t.Fatal("failure crossed scope")
	}
	now = now.Add(targetEgressFailureWindow)
	if tr.deferredNode(plat.ID, first.NodeHash, first.EgressIP, "example.org") {
		t.Fatal("failure did not decay")
	}
	r.RecordTargetEgressSuccess(first, "example.org")
	if first.entry.LastRouteSuccess.Load() == 0 {
		t.Fatal("missing traffic sample")
	}
	if !tr.recentSuccess(plat.ID, "example.org", first.EgressIP, first.NodeHash) || tr.hasSuccess("other", "example.org") || tr.hasSuccess(plat.ID, "elsewhere.org") {
		t.Fatal("success crossed scope")
	}
	for _, kind := range []string{"local_resource_exhausted", "canceled"} {
		if r.RecordTargetEgressFailure(first, "example.org", kind) || !tr.recentSuccess(plat.ID, "example.org", first.EgressIP, first.NodeHash) {
			t.Fatal("neutral outcome changed preference")
		}
	}
	entry, _ := pool.GetEntry(first.NodeHash)
	entry.RecordEgressVerification(first.EgressIP, time.Now(), false)
	got, err := r.RouteRequestExcluding(plat.Name, "", "example.org", map[netip.Addr]struct{}{netip.MustParseAddr("192.0.2.3"): {}})
	if err != nil || got.EgressIP == first.EgressIP {
		t.Fatal("preferred unverified exit or failed to fall back")
	}
	now = now.Add(targetEgressOpenDuration)
	if tr.recentSuccess(plat.ID, "example.org", first.EgressIP, first.NodeHash) {
		t.Fatal("success did not decay")
	}
}

func TestTargetQualityCapacity(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 1)
	ip := netip.MustParseAddr("192.0.2.1")
	tr.recordFailure("p", ip, "bad.example", "timeout")
	tr.recordFailure("p", ip, "bad.example", "timeout")
	now = now.Add(time.Second)
	tr.recordFailure("p", ip.Next(), "bad.example", "timeout")
	if tr.entryCount() != 1 || !tr.isOpenDomain("p", ip, "bad.example") {
		t.Fatal("soft failure displaced an open circuit")
	}
	tr.recordSuccess("p", ip, "first.example", node.Zero)
	tr.recordSuccess("p", ip, "second.example", node.Zero)
	if !tr.isOpenDomain("p", ip, "bad.example") || tr.successCount != 1 || tr.hasSuccess("p", "second.example") {
		t.Fatal("success evicted hard circuit or exceeded capacity")
	}
	now = now.Add(targetEgressOpenDuration)
	tr.recordSuccess("p", ip, "second.example", node.Zero)
	if tr.successCount != 1 || !tr.recentSuccess("p", "second.example", ip, node.Zero) || len(tr.successes) != 1 {
		t.Fatal("expired sample blocked new success")
	}
}

func TestTargetQualityStaleSelection(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{"PREFER_IDLE_IP", "BALANCED", "PREFER_LOW_LATENCY", "LEAST_CONNECTIONS"} {
		t.Run(string(policy), func(t *testing.T) {
			r, pool, p := allocationFixture(t, policy, 1, 1, 1)
			a := netip.MustParseAddr("192.0.2.1")
			b, c := a.Next(), a.Next().Next()
			const target = "example.org"
			r.RecordTargetEgressSuccess(RouteResult{PlatformID: p.ID, EgressIP: b}, target)
			r.RecordTargetEgressFailure(RouteResult{PlatformID: p.ID, EgressIP: c}, target, "timeout")
			// Flip the preferred node after load reservation, before final validation.
			r.onLeaseEvent = func(event LeaseEvent) {
				if event.Type == LeaseCreate && event.EgressIP == b {
					entry, _ := pool.GetEntry(event.NodeHash)
					entry.RecordHealth(false, 1)
				}
			}
			ex := map[netip.Addr]struct{}{a: {}}
			stats := r.ensurePlatformState(p.ID).IPLoadStats
			for range 4 {
				got, use, err := r.AcquireRoute(p.Name, "sticky", target, ex)
				if err != nil || got.EgressIP != c || stats.Get(b) != 0 || stats.Get(c) != 1 || stats.active[c] != 1 || len(stats.active) != 1 {
					t.Fatal("failed to recover a stale selection onto the only healthy exit")
				}
				use.Release()
				r.DeleteLease(p.ID, "sticky")
				if len(stats.active) != 0 || len(r.SnapshotIPLoad(p.ID)) != 0 {
					t.Fatal("stale selection leaked load")
				}
			}
			ex[c] = struct{}{}
			if _, _, err := r.AcquireRoute(p.Name, "sticky", target, ex); !errors.Is(err, ErrNoAvailableNodes) || r.LeaseCount(p.ID) != 0 {
				t.Fatal("admitted stale or excluded node")
			}
		})
	}
}

func TestTargetQualityConcurrentDiscard(t *testing.T) {
	r, _, plat, _ := routeIdentityFixture(t, platform.AllocationPolicyPreferUnusedIP)
	const target = "api.queue.example:443"
	selected, use, err := r.AcquireRoute(plat.Name, "acct", target, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.RecordTargetEgressFailure(selected, target, "timeout")
	if !r.IsRouteUsable(selected, target) || !r.RecordTargetEgressFailure(selected, target, "timeout") ||
		r.IsRouteUsable(selected, "www.queue.example:8443") || !r.IsRouteUsable(selected, "other.example") {
		t.Fatal("incorrect circuit scope or soft deferral blocked a lease")
	}
	key := model.LeaseKey{PlatformID: plat.ID, Account: "acct"}
	fresh := r.ReadLease(key)
	fresh.CreatedAtNs++
	if err := r.UpsertLease(*fresh); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			use.Release()
			if r.DiscardRouteLease(selected, key.Account, target, nil) {
				t.Error("discard removed a newer lease")
			}
		})
	}
	wg.Wait()
	stats := r.ensurePlatformState(plat.ID).IPLoadStats
	if got := r.ReadLease(key); got == nil || got.CreatedAtNs != fresh.CreatedAtNs || len(stats.active) != 0 || stats.Get(selected.EgressIP) != 1 {
		t.Fatal("stale route corrupted active load or lease generation")
	}
}

func TestTargetQualityConcurrentBound(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyBalanced, 1, 1, 1)
	r.targetEgress = newTargetEgressCircuitTracker(time.Now, 8)
	ip := netip.MustParseAddr("192.0.2.1")
	route := RouteResult{PlatformID: p.ID, EgressIP: ip}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			target := fmt.Sprintf("test%d.example", i%16)
			for range 8 {
				r.RecordTargetEgressSuccess(route, target)
				_, use, err := r.AcquireRoute(p.Name, "", target, map[netip.Addr]struct{}{ip: {}})
				if err != nil {
					t.Error(err)
					return
				}
				use.Release()
				r.RecordTargetEgressFailure(route, target, "timeout")
				r.RecordTargetEgressSuccess(route, target)
			}
		})
	}
	wg.Wait()
	tr := r.targetEgress
	count := 0
	for _, m := range tr.successes {
		count += len(m)
	}
	if count != tr.successCount || count > tr.maxEntries || len(tr.successes) > count || len(tr.entries) > tr.maxEntries {
		t.Fatalf("unbounded state: %d", count)
	}
}

func TestDefaultLeasePrefersSparseVerifiedExits(t *testing.T) {
	pool := newRouterTestPool()
	p := newTestPlatform(platform.DefaultPlatformID, platform.DefaultPlatformName)
	p.AllocationPolicy = platform.AllocationPolicyPreferIdleIP
	pool.addPlatform(p)
	var entries []*node.NodeEntry
	for i := 1; i <= 128; i++ {
		h, e := newRoutableEntry(t, fmt.Sprintf(`{"n":%d}`, i), fmt.Sprintf("192.0.2.%d", i))
		if i <= 3 {
			e.RecordEgressVerification(e.GetEgressIP(), time.Now(), true)
		}
		pool.addEntry(h, e)
		entries = append(entries, e)
	}
	pool.rebuildPlatformView(p)
	p.RefreshVerifiedView(entries)
	r := newTestRouter(pool, nil)
	const target = "example.org"
	a, b, c := entries[0].GetEgressIP(), entries[1].GetEgressIP(), entries[2].GetEgressIP()
	measure := func(prefix string, excluded map[netip.Addr]struct{}) map[netip.Addr]int {
		hits := map[netip.Addr]int{}
		for i := range 512 {
			route, err := r.RouteRequestExcluding("", fmt.Sprintf("%s%d", prefix, i), target, excluded)
			if err != nil {
				t.Fatal(err)
			}
			if _, bad := excluded[route.EgressIP]; bad {
				t.Fatal("retry ignored excluded exit")
			}
			hits[route.EgressIP]++
		}
		return hits
	}
	anonymous := 0
	for range 256 {
		route, err := r.RouteRequest("", "", target)
		if err != nil {
			t.Fatal(err)
		}
		if route.EgressIP == a || route.EgressIP == b || route.EgressIP == c {
			anonymous++
		}
	}
	if anonymous > 60 {
		t.Fatalf("anonymous traffic concentrated on verified pool: %d", anonymous)
	}
	hits := measure("first", nil)
	if hits[a] < 100 || hits[b] < 100 || hits[c] < 100 || hits[a]+hits[b]+hits[c] == 512 {
		t.Fatalf("missing preference, balance or exploration: %d/%d/%d", hits[a], hits[b], hits[c])
	}
	r.RecordTargetEgressSuccess(RouteResult{PlatformID: p.ID, EgressIP: entries[3].GetEgressIP()}, target)
	hits = measure("retry", map[netip.Addr]struct{}{a: {}})
	if hits[b] < 180 || hits[c] < 180 {
		t.Fatalf("pending success displaced verified retries: %d/%d", hits[b], hits[c])
	}
	entries[0].RecordEgressVerification(a, time.Now().Add(-platform.EgressVerificationTTL), true)
	r.RecordTargetEgressFailure(RouteResult{PlatformID: p.ID, EgressIP: b}, target, "timeout")
	hits = measure("stale", nil)
	if hits[b] != 0 || hits[a]+hits[c] > 80 {
		t.Fatalf("expired, deferred or sole exit pinned: %d/%d/%d", hits[a], hits[b], hits[c])
	}
	p.AllocationPolicy = platform.AllocationPolicyBalanced
	p.RefreshVerifiedView(entries)
	if p.VerifiedView() != nil {
		t.Fatal("another allocation policy inherited the idle preference")
	}
}

func TestIdleFirstDialPrefersMultipleRecentExits(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyPreferIdleIP, 1, 1, 1, 1)
	const target = "api.example.org:443"
	a, b := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	for _, ip := range []netip.Addr{a, b} {
		r.RecordTargetEgressSuccess(RouteResult{PlatformID: p.ID, EgressIP: ip}, target)
	}
	measure := func(host string) int {
		hits := 0
		for range 1024 {
			res, err := r.RouteRequest(p.Name, "", host)
			if err != nil {
				t.Fatal(err)
			}
			if res.EgressIP == a || res.EgressIP == b {
				hits++
			}
		}
		return hits
	}
	if hits := measure(target); hits < 850 || hits == 1024 {
		t.Fatalf("recent pair selected %d/1024, want preference with exploration", hits)
	}
	if hits := measure("unrelated.net:443"); hits > 700 {
		t.Fatalf("cross-target preference: %d", hits)
	}
	r.RecordTargetEgressFailure(RouteResult{PlatformID: p.ID, EgressIP: a}, target, "timeout")
	if hits := measure(target); hits > 600 {
		t.Fatalf("single success monopolized first dials: %d", hits)
	}
}

func TestNoReplyPrefersOtherNodeWithoutEvictingLease(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{"PREFER_IDLE_IP", "ROUND_ROBIN_IP"} {
		t.Run(string(policy), func(t *testing.T) {
			r, _, p := allocationFixture(t, policy, 2)
			now := time.Unix(1000, 0)
			tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 8)
			r.targetEgress = tr
			const domain = "example.org"
			a, err := r.RouteRequest(p.Name, "sticky", domain)
			if err != nil {
				t.Fatal(err)
			}
			finish := func(good bool) { r.BeginConnectObservation(a, domain, now).Finish(good, good, !good) }
			deferred := func() bool { return tr.deferredNode(p.ID, a.NodeHash, a.EgressIP, domain) }
			finish(false)
			finish(false)
			finish(true)
			finish(false)
			if deferred() {
				t.Fatal("isolated misses should decay")
			}
			finish(false)
			if r.TargetEgressStats().NoReplyDeferrals != 1 {
				t.Fatal("wrong deferral count")
			}
			if !deferred() || tr.deferredNode(p.ID, a.NodeHash, a.EgressIP, "other.org") || tr.deferredNode("other", a.NodeHash, a.EgressIP, domain) || tr.deferredNode(p.ID, a.NodeHash, netip.MustParseAddr("192.0.2.99"), domain) {
				t.Fatal("wrong deferral scope")
			}
			for range 10 {
				b, err := r.RouteRequest(p.Name, "", domain)
				if err != nil || b.NodeHash == a.NodeHash || b.EgressIP != a.EgressIP {
					t.Fatal("shared exit alternative lost", err)
				}
			}
			hit, err := r.RouteRequest(p.Name, "sticky", domain)
			if err != nil || hit.NodeHash != a.NodeHash || hit.LeaseCreated {
				t.Fatal("evicted sticky lease")
			}
			finish(true)
			if !deferred() {
				t.Fatal("single success cleared penalty")
			}
			finish(true)
			if deferred() {
				t.Fatal("successful transfers did not recover")
			}
			for range 3 {
				finish(false)
			}
			now = now.Add(targetEgressOpenDuration)
			if deferred() {
				t.Fatal("penalty did not expire")
			}
		})
	}
}

func TestNoReplyLastPathAndHardExclusion(t *testing.T) {
	r, _, p := allocationFixture(t, platform.AllocationPolicyPreferIdleIP, 1)
	a, err := r.RouteRequest(p.Name, "", "example.org")
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		r.BeginConnectObservation(a, "example.org", time.Now()).Finish(false, false, true)
	}
	b, err := r.RouteRequest(p.Name, "", "example.org")
	if err != nil || b.NodeHash != a.NodeHash || b.SelectionFallback != "soft_deferred" {
		t.Fatal("lost fallback", err)
	}
	if _, err = r.RouteRequestExcluding(p.Name, "", "example.org", map[netip.Addr]struct{}{a.EgressIP: {}}); !errors.Is(err, ErrNoAvailableNodes) {
		t.Fatal(err)
	}
}

func TestDriftedLeaseAndPendingFallback(t *testing.T) {
	r, pool, p := allocationFixture(t, platform.AllocationPolicyPreferIdleIP, 2)
	a, err := r.RouteRequest(p.Name, "sticky", "example.org")
	if err != nil {
		t.Fatal(err)
	}
	e, _ := pool.GetEntry(a.NodeHash)
	now := time.Now()
	if egressRank(e, now) != 1 {
		t.Fatal("stable path lost priority")
	}
	e.RecordEgressVerification(a.EgressIP, now, false)
	if egressRank(e, now) != 0 || !r.IsRouteUsable(a, "example.org") {
		t.Fatal("transient failure broke lease")
	}
	e.ApplyEgressVerification(node.EgressVerification{IP: a.EgressIP, CheckedAt: now, Drifted: true, Outbound: e.Outbound.Load()})
	if egressRank(e, now) != -1 || r.IsRouteUsable(a, "example.org") {
		t.Fatal("queued lease survived drift")
	}
	b, err := r.RouteRequest(p.Name, "sticky", "example.org")
	if err != nil || b.NodeHash == a.NodeHash || b.EgressIP != a.EgressIP || b.LeaseCreated {
		t.Fatal("same-IP replacement failed", err)
	}
	alt, _ := pool.GetEntry(b.NodeHash)
	alt.ApplyEgressVerification(node.EgressVerification{IP: b.EgressIP, CheckedAt: now, Drifted: true, Outbound: alt.Outbound.Load()})
	if _, err = r.RouteRequest(p.Name, "sticky", "example.org"); !errors.Is(err, ErrNoAvailableNodes) {
		t.Fatal("assigned a drifted account exit")
	}
	if _, err = r.RouteRequest(p.Name, "", "example.org"); err != nil {
		t.Fatal("anonymous fallback lost", err)
	}
}

func TestSharedExitSuccessStaysWithLastWorkingNode(t *testing.T) {
	now := time.Now()
	tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 1)
	ip := netip.MustParseAddr("192.0.2.1")
	a, b := node.Hash{1}, node.Hash{2}
	for _, h := range []node.Hash{a, b} {
		tr.recordSuccess("p", ip, "example.org", h)
		if !tr.recentSuccess("p", "example.org", ip, h) || tr.recentSuccess("p", "example.org", ip, node.Hash{3 - h[0]}) || tr.recentSuccess("p", "example.org", ip.Next(), h) || tr.successCount != 1 {
			t.Fatal("incorrect node or exit preference")
		}
	}
	now = now.Add(targetEgressOpenDuration)
	if tr.recentSuccess("p", "example.org", ip, b) {
		t.Fatal("expired preference")
	}
}

func TestLateTransferCannotPromoteChangedRoute(t *testing.T) {
	for _, change := range []string{"address", "outbound", "drift"} {
		t.Run(change, func(t *testing.T) {
			r, _, p := allocationFixture(t, platform.AllocationPolicyPreferIdleIP, 1)
			const target = "example.org"
			route, err := r.RouteRequest(p.Name, "sticky", target)
			if err != nil {
				t.Fatal(err)
			}
			e := route.entry
			switch change {
			case "address":
				e.SetEgressIP(route.EgressIP.Next())
			case "outbound":
				replacement := *route.outbound
				e.Outbound.Store(&replacement)
			case "drift":
				e.ApplyEgressVerification(node.EgressVerification{IP: route.EgressIP, CheckedAt: time.Now(), Drifted: true, Outbound: route.outbound})
			}
			r.RecordTargetEgressFailure(route, target, "timeout")
			r.RecordTargetEgressSuccess(route, target)
			if e.LastRouteSuccess.Load() != 0 || r.targetEgress.hasSuccess(p.ID, target) || !r.targetEgress.deferredNode(p.ID, route.NodeHash, route.EgressIP, target) {
				t.Fatal("late completion overrode current path evidence")
			}
		})
	}
}
