package routing

import (
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

var ErrNoAvailableNodes = errors.New("no available nodes")

var randomRouteRNGPool = sync.Pool{
	New: func() any {
		return rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	},
}

// randomRoute selects a routable node using P2C with latency/load scoring.
// It intentionally trusts Platform.View as the routable source of truth and
// does not do extra pool scans/availability validation on the hot path.
// Post-pick race handling (node removed right after selection) is handled by
// the caller in RouteRequest.
func randomRoute(
	plat *platform.Platform,
	stats *IPLoadStats,
	pool PoolAccessor,
	targetDomain string,
	authorities []string,
	p2cWindow time.Duration,
) (node.Hash, error) {
	return randomRouteFiltered(
		plat,
		stats,
		pool,
		targetDomain,
		authorities,
		p2cWindow,
		nil,
	)
}

// randomRouteFiltered uses the existing P2C score after applying a rare-path eligibility filter.
func randomRouteFiltered(
	plat *platform.Platform,
	stats *IPLoadStats,
	pool PoolAccessor,
	targetDomain string,
	authorities []string,
	p2cWindow time.Duration,
	eligible func(*node.NodeEntry) bool,
) (node.Hash, error) {
	view := plat.View()
	size := view.Size()
	if size == 0 {
		return node.Zero, ErrNoAvailableNodes
	}

	rng := randomRouteRNGPool.Get().(*rand.Rand)
	defer randomRouteRNGPool.Put(rng)
	// A normal pick checks only the drawn pair, not every failure or every node.
	h1, ok := view.RandomPick(rng)
	if !ok {
		return node.Zero, ErrNoAvailableNodes
	}
	if size == 1 {
		return h1, nil
	}
	h2 := h1
	for attempt := 0; attempt < 4 && h2 == h1; attempt++ {
		h2, ok = view.RandomPick(rng)
		if !ok {
			return h1, nil
		}
	}
	if h1 == h2 && eligible == nil {
		return h1, nil
	}
	e1, _ := pool.GetEntry(h1)
	e2, _ := pool.GetEntry(h2)
	if eligible != nil && (e1 == nil || e2 == nil || !eligible(e1) || !eligible(e2)) {
		// Sample two distinct eligible nodes without allocating a full-view slice.
		n := 0
		view.Range(func(h node.Hash) bool {
			e, ok := pool.GetEntry(h)
			if !ok || !eligible(e) {
				return true
			}
			n++
			j := rng.IntN(n)
			switch j {
			case 0:
				if n == 2 {
					h2, e2 = h1, e1
				}
				h1, e1 = h, e
			case 1:
				h2, e2 = h, e
			}
			return true
		})
		if n == 0 {
			return node.Zero, ErrNoAvailableNodes
		}
		if n == 1 {
			return h1, nil
		}
	}
	if h1 == h2 {
		return h1, nil
	}
	var lat1, lat2 time.Duration
	if plat.AllocationPolicy == platform.AllocationPolicyPreferIdleIP {
		now := time.Now()
		a, b := egressRank(e1, now), egressRank(e2, now)
		if a != b {
			if a > b {
				return h1, nil
			}
			return h2, nil
		}
	} else {
		lat1, lat2 = compareLatencies(e1, e2, targetDomain, authorities, p2cWindow)
	}
	if calculateScore(e1, lat1, plat, stats) < calculateScore(e2, lat2, plat, stats) {
		return h1, nil
	}
	return h2, nil
}

// Rank only the sampled pair so a small verified pool does not absorb all traffic.
func egressRank(entry *node.NodeEntry, now time.Time) int {
	if entry == nil {
		return -1
	}
	if entry.EgressDrifted() {
		return -1
	}
	if platform.VerifiedEgress(entry, entry.GetEgressIP(), now) {
		return 1
	}
	return 0
}

// Require two different proven exits so one success cannot pin new leases.
// Keep 1/8 of ordinary picks to discover new exits, and never scan the view here.
func (r *Router) recentIdlePair(plat *platform.Platform, stats *IPLoadStats, domain string, eligible func(*node.NodeEntry) bool) (node.Hash, *node.NodeEntry) {
	rng := randomRouteRNGPool.Get().(*rand.Rand)
	defer randomRouteRNGPool.Put(rng)
	if rng.IntN(8) == 0 {
		return node.Zero, nil
	}
	view := plat.View()
	var first *node.NodeEntry
	for range 64 {
		h, ok := view.RandomPick(rng)
		if !ok {
			break
		}
		e, ok := r.pool.GetEntry(h)
		if !ok {
			continue
		}
		ip := e.GetEgressIP()
		if !r.targetEgress.recentSuccess(plat.ID, domain, ip, h) || !eligible(e) {
			continue
		}
		if first == nil {
			first = e
			continue
		}
		if prev := first.GetEgressIP(); prev != ip {
			now := time.Now()
			a, b := egressRank(first, now), egressRank(e, now)
			if a > b || (a == b && stats.Get(prev) < stats.Get(ip)) {
				return first.Hash, first
			}
			return h, e
		}
	}
	return node.Zero, nil
}

// compareLatencies determines the latency values for h1 and h2.
// Implements the 3-level comparison logic:
// 1. Target domain present in both and recent.
// 2. Common authority domains present in both and recent.
// 3. Fallback to 0 (empty) for both.
func compareLatencies(
	e1, e2 *node.NodeEntry,
	target string,
	authorities []string,
	window time.Duration,
) (time.Duration, time.Duration) {
	if e1 == nil || e2 == nil || e1.LatencyTable == nil || e2.LatencyTable == nil {
		return 0, 0
	}

	now := time.Now()

	// 1. Target domain check.
	// target can be empty if extracted domain is invalid/empty, handle gracefully.
	lat1, ok1 := lookupRecentDomainLatency(e1, target, now, window)
	lat2, ok2 := lookupRecentDomainLatency(e2, target, now, window)
	if ok1 && ok2 {
		return lat1, lat2
	}

	// 2. Authority intersection check.
	lat1, lat2, ok := averageComparableAuthorityLatencies(e1, e2, authorities, now, window)
	if ok {
		return lat1, lat2
	}

	// 3. Fallback.
	return 0, 0
}

func isRecent(t time.Time, now time.Time, window time.Duration) bool {
	return now.Sub(t) <= window
}

// calculateScore computes the score for a node based on platform allocation policy.
// Lower is better.
func calculateScore(
	entry *node.NodeEntry,
	latency time.Duration,
	plat *platform.Platform,
	stats *IPLoadStats,
) float64 {
	if latency > 0 && plat.AllocationPolicy == platform.AllocationPolicyPreferLowLatency {
		return float64(latency)
	}
	// Lease count from stats.
	var leaseCount int64
	if entry != nil {
		ip := entry.GetEgressIP()
		if ip.IsValid() {
			leaseCount = stats.Get(ip)
		}
	}

	// If latency is 0 (empty/incompatible), score = LeaseCount strictly.
	if latency <= 0 || plat.AllocationPolicy == platform.AllocationPolicyPreferIdleIP {
		return float64(leaseCount)
	}
	return float64(leaseCount+1) * float64(latency)
}
