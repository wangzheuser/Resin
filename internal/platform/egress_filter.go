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

func (p *Platform) AllowsEgress(entry *node.NodeEntry, ip netip.Addr) bool {
	if !p.EgressFilter.Active() {
		return true
	}
	now := time.Now()
	verification := entry.EgressVerification()
	if p.EgressIntel == nil || !ip.IsValid() || verification.IP != ip || !verification.Stable ||
		!now.Before(verification.CheckedAt.Add(EgressVerificationTTL)) {
		return false
	}
	intel, ok := p.EgressIntel(ip)
	return ok && intel.Matches(p.EgressFilter) && entry.GetEgressIP() == ip
}
