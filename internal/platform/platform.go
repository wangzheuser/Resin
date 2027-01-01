package platform

import (
	"net/netip"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
)

// DefaultPlatformID is the well-known UUID of the built-in Default platform.
const DefaultPlatformID = "00000000-0000-0000-0000-000000000000"

// DefaultPlatformName is the built-in platform name.
const DefaultPlatformName = "Default"

// GeoLookupFunc resolves an IP address to a lowercase ISO country code.
type GeoLookupFunc func(netip.Addr) string

// PoolRangeFunc iterates all nodes in the global pool.
type PoolRangeFunc func(fn func(node.Hash, *node.NodeEntry) bool)

// GetEntryFunc retrieves a node entry from the global pool by hash.
type GetEntryFunc func(node.Hash) (*node.NodeEntry, bool)

// Platform represents a routing platform with its filtered routable view.
type Platform struct {
	ID   string
	Name string

	// Filter configuration.
	RegexFilters  []*regexp.Regexp
	RegionFilters []string // lowercase ISO codes, supports negation "!xx"
	EgressFilter  model.EgressFilter
	EgressIntel   func(netip.Addr) (model.EgressIntel, bool)

	// Other config fields.
	StickyTTLNs                      int64
	ReverseProxyMissAction           string
	ReverseProxyEmptyAccountBehavior string
	ReverseProxyFixedAccountHeader   string
	ReverseProxyFixedAccountHeaders  []string
	AllocationPolicy                 AllocationPolicy
	PassiveCircuitBreakerDisabled    bool

	// Routable view & its lock.
	// viewMu serializes both FullRebuild and NotifyDirty.
	view     atomic.Pointer[RoutableView]
	verified atomic.Pointer[RoutableView]
	viewMu   sync.Mutex
}

// NewPlatform creates a Platform with an empty routable view.
func NewPlatform(id, name string, regexFilters []*regexp.Regexp, regionFilters []string) *Platform {
	plat := &Platform{
		ID:            id,
		Name:          name,
		RegexFilters:  regexFilters,
		RegionFilters: regionFilters,
	}
	plat.view.Store(NewRoutableView())
	return plat
}

// View returns the platform's routable view as a read-only interface.
// External callers cannot Add/Remove/Clear — only FullRebuild and NotifyDirty can mutate.
func (p *Platform) View() ReadOnlyView {
	return p.view.Load()
}

// RefreshVerifiedView indexes only live checks. Routing rechecks membership and identity.
func (p *Platform) RefreshVerifiedView(entries []*node.NodeEntry) {
	if p.ID != DefaultPlatformID || p.AllocationPolicy != AllocationPolicyPreferIdleIP || p.EgressFilter.Active() {
		p.verified.Store(nil)
		return
	}
	view, verified, now := p.View(), NewRoutableView(), time.Now()
	for _, e := range entries {
		if VerifiedEgress(e, e.GetEgressIP(), now) && view.Contains(e.Hash) {
			verified.Add(e.Hash)
		}
	}
	p.verified.Store(verified)
}

// UpdateVerifiedEntry publishes each check without waiting for slower peers.
func (p *Platform) UpdateVerifiedEntry(e *node.NodeEntry) {
	if v := p.verified.Load(); v != nil {
		if VerifiedEgress(e, e.GetEgressIP(), time.Now()) && p.View().Contains(e.Hash) {
			v.Add(e.Hash)
		} else {
			v.Remove(e.Hash)
		}
	}
}

// VerifiedView returns nil when the index cannot supply a pair.
func (p *Platform) VerifiedView() ReadOnlyView {
	if v := p.verified.Load(); v != nil && v.Size() >= 2 {
		return v
	}
	return nil
}

// FullRebuild clears the routable view and re-evaluates all nodes from the pool.
// Acquires viewMu — any concurrent NotifyDirty calls block until rebuild completes.
func (p *Platform) FullRebuild(
	poolRange PoolRangeFunc,
	subLookup node.SubLookupFunc,
	geoLookup GeoLookupFunc,
) {
	p.viewMu.Lock()
	defer p.viewMu.Unlock()

	view := NewRoutableView()
	if p.AllocationPolicy.ByIP() {
		view.egress = newEgressIndex(p.AllocationPolicy)
	}
	poolRange(func(h node.Hash, entry *node.NodeEntry) bool {
		if ip := p.routableIP(entry, subLookup, geoLookup); ip.IsValid() {
			view.Add(h)
			if view.egress != nil {
				view.egress.set(h, ip)
			}
		}
		return true
	})
	if view.egress != nil {
		view.egress.initOrder()
	}
	p.view.Store(view)
}

// NotifyDirty re-evaluates a single node and adds/removes it from the view.
// Acquires viewMu — serialized with FullRebuild.
func (p *Platform) NotifyDirty(
	h node.Hash,
	getEntry GetEntryFunc,
	subLookup node.SubLookupFunc,
	geoLookup GeoLookupFunc,
) {
	p.viewMu.Lock()
	defer p.viewMu.Unlock()

	view := p.view.Load()
	if p.AllocationPolicy.ByIP() && view.egress == nil {
		view = NewRoutableView()
		view.egress = newEgressIndex(p.AllocationPolicy)
		p.view.Store(view)
	}
	var ip netip.Addr
	if entry, ok := getEntry(h); ok {
		ip = p.routableIP(entry, subLookup, geoLookup)
	}
	if ip.IsValid() {
		view.Add(h)
	} else {
		view.Remove(h)
	}
	if view.egress != nil {
		view.egress.set(h, ip)
	}
}

func (p *Platform) EgressIndex() *EgressIndex { return p.view.Load().egress }

func (p *Platform) routableIP(entry *node.NodeEntry, subLookup node.SubLookupFunc, geoLookup GeoLookupFunc) netip.Addr {
	ip := entry.GetEgressIP()
	if !ip.IsValid() || entry.IsDisabledBySubscriptions(subLookup) || !entry.IsHealthy() ||
		!p.MatchesLabels(entry, subLookup, geoLookup) || !p.AllowsEgress(entry, ip) || !entry.HasLatency() || ip != entry.GetEgressIP() {
		return netip.Addr{}
	}
	return ip
}

func (p *Platform) MatchesLabels(entry *node.NodeEntry, lookup node.SubLookupFunc, geo GeoLookupFunc) bool {
	return entry.MatchRegexs(p.RegexFilters, lookup) &&
		(len(p.RegionFilters) == 0 || MatchRegionFilter(entry.GetRegion(geo), p.RegionFilters))
}

// MatchRegionFilter applies include/exclude region filters.
// Positive entries (xx) build an include set; negative entries (!xx) build an exclude set.
// Unknown regions never match when region filters are configured.
// Final result is: region known AND (include empty OR region in include) AND (region not in exclude).
func MatchRegionFilter(region string, filters []string) bool {
	if len(filters) == 0 {
		return true
	}
	if region == "" {
		return false
	}

	included := false
	hasInclude := false

	for _, filter := range filters {
		if len(filter) > 0 && filter[0] == '!' {
			if region == filter[1:] {
				return false
			}
			continue
		}
		hasInclude = true
		if region == filter {
			included = true
		}
	}

	if hasInclude && !included {
		return false
	}
	return true
}
