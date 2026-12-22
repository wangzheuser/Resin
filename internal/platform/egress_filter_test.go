package platform

import (
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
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
