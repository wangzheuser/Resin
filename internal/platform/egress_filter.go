package platform

import (
	"fmt"
	"math"
	"net/netip"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
)

const EgressVerificationTTL = time.Hour

func ValidateEgressFilter(filter model.EgressFilter) error {
	if score := filter.MaxRiskScore; score != nil && (math.IsNaN(*score) || *score <= 0 || *score > 100) {
		return fmt.Errorf("max_risk_score: must be > 0 and <= 100")
	}
	return nil
}

// VerifiedEgress binds the verification to the current address and outbound.
func VerifiedEgress(entry *node.NodeEntry, ip netip.Addr, now time.Time) bool {
	if entry == nil || !ip.IsValid() || entry.GetEgressIP() != ip {
		return false
	}
	v := entry.EgressVerification()
	return v.IP == ip && v.Outbound == entry.Outbound.Load() && v.Stable &&
		now.Before(v.CheckedAt.Add(EgressVerificationTTL))
}

func (p *Platform) AllowsEgress(entry *node.NodeEntry, ip netip.Addr) bool {
	if !p.EgressFilter.Active() && !p.AllocationPolicy.ByIP() {
		return true
	}
	if !VerifiedEgress(entry, ip, time.Now()) {
		return false
	}
	if !p.EgressFilter.Active() {
		return true
	}
	if p.EgressIntel == nil {
		return false
	}
	intel, ok := p.EgressIntel(ip)
	return ok && intel.Matches(p.EgressFilter) && entry.GetEgressIP() == ip
}
