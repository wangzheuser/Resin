package platform

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/testutil"
)

func TestEgressEligibilityTracksIPAndExpiry(t *testing.T) {
	firstIP := netip.MustParseAddr("203.0.113.1")
	secondIP := netip.MustParseAddr("203.0.113.2")
	entry := node.NewNodeEntry(node.Zero, nil, time.Now(), 0)
	entry.SetEgressIP(firstIP)
	intel := model.EgressIntel{NetworkType: "residential", ExpiresAt: time.Now().Add(time.Hour).Unix()}
	plat := NewPlatform("id", "Residential", nil, nil)
	plat.EgressFilter.ResidentialOnly = true
	plat.EgressIntel = func(ip netip.Addr) (model.EgressIntel, bool) { return intel, ip == firstIP }
	if plat.AllowsEgress(entry, firstIP) {
		t.Fatal("allowed before sampling")
	}
	entry.RecordEgressVerification(firstIP, time.Now().Add(-2*time.Hour), true)
	if plat.AllowsEgress(entry, firstIP) {
		t.Fatal("allowed expired sample")
	}
	entry.RecordEgressVerification(firstIP, time.Now(), true)
	if !plat.AllowsEgress(entry, firstIP) {
		t.Fatal("fresh residential exit rejected")
	}
	intel.ExpiresAt = time.Now().Unix()
	if plat.AllowsEgress(entry, firstIP) {
		t.Fatal("allowed expired reputation")
	}
	intel.ExpiresAt = time.Now().Add(time.Hour).Unix()
	entry.SetEgressIP(secondIP)
	entry.RecordEgressVerification(firstIP, time.Now(), true)
	if plat.AllowsEgress(entry, firstIP) || plat.AllowsEgress(entry, secondIP) {
		t.Fatal("old sample inherited after IP change")
	}
}

func TestByIPRequiresRecentStableIdentityWithoutClassification(t *testing.T) {
	firstIP := netip.MustParseAddr("1.1.1.1")
	secondIP := netip.MustParseAddr("1.0.0.1")
	for _, policy := range allocationPolicies {
		t.Run(string(policy), func(t *testing.T) {
			entry := node.NewNodeEntry(node.Zero, nil, time.Now(), 0)
			entry.SetEgressIP(firstIP)
			entry.LastEgressUpdate.Store(time.Now().Add(-24 * time.Hour).UnixNano())
			plat := NewPlatform("id", "test", nil, nil)
			plat.AllocationPolicy = policy
			wantUnverified := !policy.ByIP()
			plat.EgressIntel = func(netip.Addr) (model.EgressIntel, bool) {
				t.Fatal("unclassified identity queried reputation")
				return model.EgressIntel{}, false
			}
			if got := plat.AllowsEgress(entry, firstIP); got != wantUnverified {
				t.Fatalf("pending identity allowed=%v by_ip=%v", got, policy.ByIP())
			}
			entry.RecordEgressVerification(firstIP, time.Now(), false)
			if got := plat.AllowsEgress(entry, firstIP); got != wantUnverified {
				t.Fatal("unstable identity changed policy eligibility")
			}
			entry.RecordEgressVerification(firstIP, time.Now().Add(-EgressVerificationTTL), true)
			if got := plat.AllowsEgress(entry, firstIP); got != wantUnverified {
				t.Fatal("expired identity changed policy eligibility")
			}
			entry.RecordEgressVerification(firstIP, time.Now(), true)
			if !plat.AllowsEgress(entry, firstIP) {
				t.Fatal("recent stable identity rejected without reputation")
			}
			entry.SetEgressIP(secondIP)
			if got := plat.AllowsEgress(entry, firstIP); got != wantUnverified {
				t.Fatal("old IP remained eligible after change")
			}
			if got := plat.AllowsEgress(entry, secondIP); got != wantUnverified {
				t.Fatal("new IP inherited old stable identity")
			}
		})
	}
}

func TestSameIPOutboundReplacementRequiresNewVerification(t *testing.T) {
	for _, classified := range []bool{false, true} {
		t.Run(fmt.Sprint(classified), func(t *testing.T) {
			ip := netip.MustParseAddr("1.1.1.1")
			entry := node.NewNodeEntry(node.Zero, nil, time.Now(), 0)
			first := testutil.NewNoopOutbound()
			entry.Outbound.Store(&first)
			entry.SetEgressIP(ip)
			entry.RecordEgressVerification(ip, time.Now(), true)
			plat := NewPlatform("test", "test", nil, nil)
			plat.AllocationPolicy = AllocationPolicyPreferUnusedIP
			plat.EgressFilter.ResidentialOnly = classified
			plat.EgressIntel = func(netip.Addr) (model.EgressIntel, bool) {
				return model.EgressIntel{NetworkType: "residential", ExpiresAt: time.Now().Add(time.Hour).Unix()}, true
			}
			if !plat.AllowsEgress(entry, ip) {
				t.Fatal("current verified owner rejected")
			}
			second := testutil.NewNoopOutbound()
			entry.Outbound.Store(&second)
			if plat.AllowsEgress(entry, ip) {
				t.Fatal("new same-IP owner inherited the old owner's stable credential")
			}
			entry.RecordEgressVerification(ip, time.Now(), true)
			if !plat.AllowsEgress(entry, ip) {
				t.Fatal("newly verified owner rejected")
			}
		})
	}
}
