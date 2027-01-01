package routing

import (
	"bytes"
	"fmt"
	"log"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

func TestTargetEgressCircuitTracksDomainAndExpires(t *testing.T) {
	now := time.Unix(1_000, 0)
	tracker := newTargetEgressCircuitTracker(func() time.Time { return now }, 16)
	ip := netip.MustParseAddr("203.0.113.10")

	if tracker.recordFailure("plat", ip, "llm.atxp.ai:443", "timeout") {
		t.Fatal("first failure must not open the circuit")
	}
	now = now.Add(10 * time.Second)
	if !tracker.recordFailure("plat", ip, "https://llm.atxp.ai/v1", "eof") {
		t.Fatal("second failure inside the window must open the circuit")
	}
	if !tracker.isOpenDomain("plat", ip, netutil.ExtractDomain("llm.atxp.ai:443")) {
		t.Fatal("ATXP circuit should be open")
	}
	if tracker.isOpenDomain("plat", ip, netutil.ExtractDomain("api.example.com:443")) {
		t.Fatal("another target domain must remain available")
	}

	tracker.recordSuccess("plat", ip, "api.example.com:443", node.Zero)
	if !tracker.isOpenDomain("plat", ip, netutil.ExtractDomain("llm.atxp.ai:443")) {
		t.Fatal("success for another domain must not reset ATXP")
	}
	tracker.recordSuccess("plat", ip, "llm.atxp.ai:443", node.Zero)
	if !tracker.isOpenDomain("plat", ip, netutil.ExtractDomain("llm.atxp.ai:443")) {
		t.Fatal("in-flight success reset an active circuit")
	}

	tracker.recordFailure("plat", ip, "llm.atxp.ai:443", "timeout")
	tracker.recordFailure("plat", ip, "llm.atxp.ai:443", "timeout")
	now = now.Add(targetEgressOpenDuration + time.Second)
	if tracker.isOpenDomain("plat", ip, netutil.ExtractDomain("llm.atxp.ai:443")) {
		t.Fatal("expired circuit must be selectable again")
	}
}

func TestTargetEgressCircuitCleanupIsBounded(t *testing.T) {
	now := time.Unix(2_000, 0)
	tracker := newTargetEgressCircuitTracker(func() time.Time { return now }, 2)
	for _, raw := range []string{"203.0.113.1", "203.0.113.2", "203.0.113.3"} {
		tracker.recordFailure("plat", netip.MustParseAddr(raw), "llm.atxp.ai", "timeout")
		now = now.Add(time.Second)
	}
	if got := tracker.entryCount(); got != 2 {
		t.Fatalf("entry count = %d, want 2", got)
	}
	now = now.Add(targetEgressEntryTTL + time.Second)
	tracker.cleanup()
	if got := tracker.entryCount(); got != 0 {
		t.Fatalf("expired entry count = %d, want 0", got)
	}
}

func TestRouteRequestExcludingReplacesStickyEgressAndCASDeleteProtectsNewLease(t *testing.T) {
	pool := newRouterTestPool()
	plat := newTestPlatform("plat-exclude", "Plat-Exclude")
	pool.addPlatform(plat)

	firstHash, firstEntry := newRoutableEntry(t, `{"id":"first"}`, "203.0.113.20")
	secondHash, secondEntry := newRoutableEntry(t, `{"id":"second"}`, "203.0.113.21")
	pool.addEntry(firstHash, firstEntry)
	pool.addEntry(secondHash, secondEntry)
	pool.rebuildPlatformView(plat)
	router := newTestRouter(pool, nil)

	now := time.Now()
	if err := router.UpsertLease(model.Lease{
		PlatformID:     plat.ID,
		Account:        "acct",
		NodeHash:       firstHash.Hex(),
		EgressIP:       firstEntry.GetEgressIP().String(),
		CreatedAtNs:    now.UnixNano(),
		ExpiryNs:       now.Add(time.Hour).UnixNano(),
		LastAccessedNs: now.UnixNano(),
	}); err != nil {
		t.Fatalf("upsert first lease: %v", err)
	}

	if !router.DeleteLeaseIfMatch(plat.ID, "acct", firstHash, firstEntry.GetEgressIP()) {
		t.Fatal("matching lease should be deleted")
	}
	result, err := router.RouteRequestExcluding(
		plat.Name,
		"acct",
		"llm.atxp.ai:443",
		map[netip.Addr]struct{}{firstEntry.GetEgressIP(): {}},
	)
	if err != nil {
		t.Fatalf("route excluding failed egress: %v", err)
	}
	if result.NodeHash != secondHash || result.EgressIP != secondEntry.GetEgressIP() {
		t.Fatalf("replacement route = %s/%s, want %s/%s", result.NodeHash.Hex(), result.EgressIP, secondHash.Hex(), secondEntry.GetEgressIP())
	}
	if router.DeleteLeaseIfMatch(plat.ID, "acct", firstHash, firstEntry.GetEgressIP()) {
		t.Fatal("stale failure callback must not delete the replacement lease")
	}
}

func TestRouteRequestSkipsTargetCircuitOpenEgress(t *testing.T) {
	pool := newRouterTestPool()
	plat := newTestPlatform("plat-circuit", "Plat-Circuit")
	pool.addPlatform(plat)
	badHash, badEntry := newRoutableEntry(t, `{"id":"bad"}`, "203.0.113.30")
	goodHash, goodEntry := newRoutableEntry(t, `{"id":"good"}`, "203.0.113.31")
	pool.addEntry(badHash, badEntry)
	pool.addEntry(goodHash, goodEntry)
	pool.rebuildPlatformView(plat)
	router := newTestRouter(pool, nil)
	badRoute := RouteResult{
		PlatformID: plat.ID,
		NodeHash:   badHash,
		EgressIP:   badEntry.GetEgressIP(),
	}
	router.RecordTargetEgressFailure(badRoute, "llm.atxp.ai:443", "timeout")
	router.RecordTargetEgressFailure(badRoute, "llm.atxp.ai:443", "timeout")

	for i := 0; i < 20; i++ {
		result, err := router.RouteRequest(plat.Name, "", "llm.atxp.ai:443")
		if err != nil {
			t.Fatalf("route %d: %v", i, err)
		}
		if result.NodeHash != goodHash || result.EgressIP != goodEntry.GetEgressIP() {
			t.Fatalf("route selected circuit-open egress: %+v", result)
		}
	}
}

func TestTargetEgressCircuitLogDoesNotExposeRawIP(t *testing.T) {
	now := time.Unix(3_000, 0)
	tracker := newTargetEgressCircuitTracker(func() time.Time { return now }, 16)
	ip := netip.MustParseAddr("203.0.113.88")
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })

	tracker.recordFailure("plat", ip, "llm.atxp.ai", "timeout")
	tracker.recordFailure("plat", ip, "llm.atxp.ai", "timeout")
	if strings.Contains(output.String(), ip.String()) || strings.Contains(output.String(), "atxp.ai") {
		t.Fatalf("log leaked raw egress IP: %s", output.String())
	}
	for range 63 {
		now = now.Add(targetEgressOpenDuration + time.Second)
		tracker.recordSuccess("plat", ip, "llm.atxp.ai", node.Zero)
		tracker.recordFailure("plat", ip, "llm.atxp.ai", "timeout")
		tracker.recordFailure("plat", ip, "llm.atxp.ai", "timeout")
	}
	if got := tracker.snapshot(); got.CircuitOpens != 64 || got.CircuitResets != 63 || strings.Count(output.String(), "action=open") != 5 || strings.Count(output.String(), "action=reset") != 4 {
		t.Fatalf("sampling changed counts: %+v", got)
	}
	if !strings.Contains(output.String(), "egress_hash=") {
		t.Fatalf("log did not include egress hash: %s", output.String())
	}
}

func newTestPlatform(id, name string) *platform.Platform {
	plat := platform.NewPlatform(id, name, nil, nil)
	plat.StickyTTLNs = int64(time.Hour)
	return plat
}

func TestTargetEgressShadowDoesNotChangeRouting(t *testing.T) {
	now := time.Unix(5000, 0)
	tracker := newTargetEgressCircuitTracker(func() time.Time { return now }, 2)
	r := &Router{targetEgress: tracker}
	route := RouteResult{PlatformID: "a", EgressIP: netip.MustParseAddr("203.0.113.1")}
	fail := func() {
		r.BeginConnectObservation(route, "example.com:443", now).Finish(false, false, true)
		now = now.Add(10 * time.Second)
	}
	for range 4 {
		fail()
	}
	r.BeginConnectObservation(route, "example.com", now).Finish(true, true, false)
	for range 4 {
		fail()
	}
	if r.TargetEgressStats().ShadowWindows != 0 {
		t.Fatal("success did not reset observations")
	}
	fail()
	r.BeginConnectObservation(route, "other.test", now).Finish(true, true, false)
	alt := route
	alt.PlatformID = "b"
	r.BeginConnectObservation(alt, "example.com", now).Finish(true, true, false)
	r.BeginConnectObservation(route, "example.com", now).Finish(true, true, false)
	fail()
	s := r.TargetEgressStats()
	if s.ShadowWindows != 1 || s.ShadowHits != 2 || s.ShadowNetOK != 1 || s.ShadowNoIngress != 1 || s.Open != 0 || tracker.isOpenDomain("a", route.EgressIP, "example.com") {
		t.Fatalf("stats %+v", s)
	}
	late := r.BeginConnectObservation(route, "example.com", now)
	now = now.Add(3 * time.Minute)
	fail()
	if got := r.TargetEgressStats().ShadowHits; got != 2 {
		t.Fatal(got)
	}
	late.Finish(true, true, false)
	if s := r.TargetEgressStats(); s.ShadowHits != 3 || s.ShadowNetOK != 2 {
		t.Fatalf("lost late completion: %+v", s)
	}
	fail()
	now = now.Add(11 * time.Minute)
	r.TargetEgressStats()
	if len(tracker.shadow) != 0 {
		t.Fatal("expired observations retained")
	}
	r.RecordRouteFailover(nil)
	r.RecordFailoverCanceled()
	if s := r.TargetEgressStats(); s.FailoverAttempts != s.FailoverCanceled || s.FailoverCanceled != 1 {
		t.Fatalf("bad retry totals: %+v", s)
	}
}

func TestCircuitInflightFeedbackDoesNotMoveDeadline(t *testing.T) {
	now := time.Unix(1000, 0)
	tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 8)
	ip := netip.MustParseAddr("192.0.2.1")
	fail := func() bool { return tr.recordFailure("p", ip, "example.org", "timeout") }
	if fail() || !fail() {
		t.Fatal("expected one open")
	}
	now = now.Add(time.Minute)
	if fail() || fail() {
		t.Fatal("duplicate open")
	}
	tr.recordSuccess("p", ip, "example.org", node.Zero)
	if !tr.isOpenDomain("p", ip, "example.org") {
		t.Fatal("early reset")
	}
	now = now.Add(time.Minute)
	if tr.isOpenDomain("p", ip, "example.org") {
		t.Fatal("extended cooldown")
	}
}

func TestTargetEgressFirstFailureAfterExpiry(t *testing.T) {
	now := time.Unix(99, 0)
	tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 8)
	ip := netip.MustParseAddr("192.0.2.1")
	fail := func() bool { return tr.recordFailure("p", ip, "example.org", "timeout") }
	if fail() || !fail() {
		t.Fatal("setup")
	}
	now = now.Add(targetEgressOpenDuration + time.Second)
	if fail() {
		t.Fatal("first failure opened unexpectedly")
	}
	now = now.Add(time.Second)
	if tr.isOpenDomain("p", ip, "example.org") {
		t.Fatal("circuit was expected expired")
	}
	now = now.Add(time.Second)
	if !fail() {
		t.Error("query erased a valid failure recorded after expiry; did not open after 2 failures in 2s")
	}
}

func TestTargetEgressExpiryFeedbackOrdering(t *testing.T) {
	for _, offset := range []time.Duration{0, time.Nanosecond} {
		for _, query := range []string{"before", "after", "none"} {
			t.Run(fmt.Sprintf("%s/%s", offset, query), func(t *testing.T) {
				now := time.Unix(1000, 0)
				tr := newTargetEgressCircuitTracker(func() time.Time { return now }, 8)
				ip := netip.MustParseAddr("192.0.2.1")
				key := targetEgressKey("p", ip, "example.org")
				fail := func() bool { return tr.recordFailure("p", ip, "example.org", "timeout") }
				if fail() || !fail() {
					t.Fatal("expected initial open")
				}
				previous := tr.entries[key]
				now = previous.openUntil.Add(offset)
				if query == "before" && tr.isOpenDomain("p", ip, "example.org") {
					t.Fatal("expired circuit remained open")
				}
				if fail() {
					t.Fatal("first failure after expiry opened circuit")
				}
				current := tr.entries[key]
				if !current.openUntil.IsZero() || current.failureCount != 1 || !current.windowStart.Equal(now) {
					t.Fatalf("first failure did not start a fresh window: %+v", current)
				}
				if current.preferOthersUntil != previous.preferOthersUntil || current.repeatDelay != previous.repeatDelay {
					t.Fatal("expiry discarded soft preference history")
				}
				if query == "after" && tr.isOpenDomain("p", ip, "example.org") {
					t.Fatal("first failure unexpectedly open")
				}
				now = now.Add(time.Second)
				if !fail() {
					t.Fatal("second failure did not open new circuit")
				}
				current = tr.entries[key]
				if current.openUntil != now.Add(targetEgressOpenDuration) || current.repeatDelay != targetEgressOpenDuration {
					t.Fatal("repeat open lost cooldown or backoff")
				}
				openedUntil := current.openUntil
				now = now.Add(time.Second)
				if fail() {
					t.Fatal("inflight failure reopened circuit")
				}
				tr.recordSuccess("p", ip, "example.org", node.Zero)
				if tr.entries[key].openUntil != openedUntil {
					t.Fatal("inflight feedback changed cooldown")
				}
				now = openedUntil
				tr.recordSuccess("p", ip, "example.org", node.Zero)
				if _, ok := tr.entries[key]; ok {
					t.Fatal("success at expiry did not clear history")
				}
			})
		}
	}
}
