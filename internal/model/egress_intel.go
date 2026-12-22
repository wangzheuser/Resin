package model

import "time"

type EgressFilter struct {
	ResidentialOnly      bool     `json:"residential_only"`
	MaxRiskScore         *float64 `json:"max_risk_score"`
	ResidentialCandidate bool     `json:"residential_candidate,omitempty"`
	PublicListsClear     bool     `json:"public_lists_clear,omitempty"`
}

func (f EgressFilter) Active() bool {
	return f.ResidentialOnly || f.MaxRiskScore != nil || f.UsesPublicData()
}

func (f EgressFilter) UsesPublicData() bool { return f.ResidentialCandidate || f.PublicListsClear }

type PublicEgressEvidence struct {
	Network        string   `json:"network,omitempty"`
	ASN            uint32   `json:"asn,omitempty"`
	NetworkBuild   int64    `json:"network_build,omitempty"`
	CandidateUntil int64    `json:"candidate_until,omitempty"`
	ListsUntil     int64    `json:"lists_until,omitempty"`
	Hits           []string `json:"hits,omitempty"`
}

type EgressIntel struct {
	Public      *PublicEgressEvidence `json:"public,omitempty"`
	NetworkType string                `json:"network_type,omitempty"`
	RiskScore   *float64              `json:"risk_score,omitempty"`
	RecentAbuse *bool                 `json:"recent_abuse,omitempty"`
	Proxy       *bool                 `json:"proxy,omitempty"`
	VPN         *bool                 `json:"vpn,omitempty"`
	Tor         *bool                 `json:"tor,omitempty"`
	CheckedAt   int64                 `json:"checked_at"`
	ExpiresAt   int64                 `json:"expires_at"`
}

func (i EgressIntel) HasEvidence(f EgressFilter) bool {
	now := time.Now().Unix()
	if f.ResidentialCandidate && (i.Public == nil || i.Public.CandidateUntil <= now) {
		return false
	}
	if f.PublicListsClear && (i.Public == nil || i.Public.ListsUntil <= now) {
		return false
	}
	if (f.ResidentialOnly || f.MaxRiskScore != nil) && i.ExpiresAt <= now {
		return false
	}
	if f.ResidentialOnly && i.NetworkType == "" {
		return false
	}
	return f.MaxRiskScore == nil || (i.RiskScore != nil && i.RecentAbuse != nil &&
		i.Proxy != nil && i.VPN != nil && i.Tor != nil)
}

func (i EgressIntel) Matches(f EgressFilter) bool {
	if !i.HasEvidence(f) || (f.ResidentialOnly && i.NetworkType != "residential") {
		return false
	}
	if f.ResidentialCandidate && i.Public.Network != "residential_isp" {
		return false
	}
	if f.UsesPublicData() && len(i.Public.Hits) > 0 {
		return false
	}
	return f.MaxRiskScore == nil || (*i.RiskScore < *f.MaxRiskScore &&
		!*i.RecentAbuse && !*i.Proxy && !*i.VPN && !*i.Tor)
}
