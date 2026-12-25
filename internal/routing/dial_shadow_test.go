package routing

import (
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

func TestDialShadowOnlyObserves(t *testing.T) {
	now := time.Unix(1000, 0)
	r, pool, plat := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 1, 1)
	r.dialShadow = newDialShadowTracker(func() time.Time { return now }, 2)
	a, err := r.RouteRequest(plat.Name, "sticky", "example.org")
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		r.BeginDialShadow(a).Finish(false, "timeout", false)
		now = now.Add(time.Second)
	}
	if !r.BeginDialShadow(a).Suspect {
		t.Fatal("missing experimental mark")
	}
	before, _ := pool.GetEntry(a.NodeHash)
	failures := before.FailureCount.Load()
	b, err := r.RouteRequest(plat.Name, "sticky", "example.org")
	if err != nil || b.NodeHash != a.NodeHash || before.FailureCount.Load() != failures {
		t.Fatal("shadow changed route or health")
	}
	if r.targetEgress.isOpenDomain(plat.ID, a.EgressIP, "example.org") {
		t.Fatal("shadow opened real circuit")
	}
	cross := a
	cross.PlatformID = "other"
	if r.BeginDialShadow(cross).Suspect {
		t.Fatal("cross-platform mark")
	}
	late := r.BeginDialShadow(a)
	now = now.Add(time.Second)
	r.BeginDialShadow(a).Finish(true, "", false)
	late.Finish(false, "timeout", false)
	if r.BeginDialShadow(a).Suspect {
		t.Fatal("late failure erased success")
	}
	for _, kind := range []string{"canceled", "local", "tls", "eof", ""} {
		r.BeginDialShadow(a).Finish(false, kind, true)
	}
	if r.BeginDialShadow(a).Suspect {
		t.Fatal("ambiguous evidence marked node")
	}
	for range 3 {
		now = now.Add(time.Second)
		r.BeginDialShadow(a).Finish(false, "http_status_error", false)
	}
	o := r.BeginDialShadow(a)
	o.Finish(false, "", true)
	if r.DialShadowStats().SuspectNoReply != 1 {
		t.Fatal("missing shadow no-reply")
	}
	now = now.Add(3 * time.Minute)
	if r.BeginDialShadow(a).Suspect {
		t.Fatal("experimental mark did not expire")
	}
	for i := range 100 {
		cross.NodeHash = node.HashFromRawOptions([]byte{byte(i)})
		r.BeginDialShadow(cross).Finish(false, "timeout", false)
	}
	if len(r.dialShadow.entries) > 2 {
		t.Fatal("unbounded observer")
	}
}
func TestEligibleAlternativesHonorsExclusions(t *testing.T) {
	r, _, plat := allocationFixture(t, platform.AllocationPolicyPreferUnusedIP, 1, 1, 1)
	a, err := r.RouteRequest(plat.Name, "acct", "example.org")
	if err != nil {
		t.Fatal(err)
	}
	if n := r.EligibleAlternatives(a, "example.org", nil); n != 2 {
		t.Fatal(n)
	}
	all := map[netip.Addr]struct{}{}
	for i := 1; i <= 3; i++ {
		all[netip.AddrFrom4([4]byte{192, 0, 2, byte(i)})] = struct{}{}
	}
	if n := r.EligibleAlternatives(a, "example.org", all); n != 0 {
		t.Fatal(n)
	}
}
