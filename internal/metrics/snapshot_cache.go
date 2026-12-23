package metrics

import (
	"maps"
	"sync"
	"time"
)

const (
	runtimeSnapshotCacheTTL     = 5 * time.Second
	runtimeSnapshotCacheEntries = 128
)

type snapshotCacheEntry[V any] struct {
	value     V
	expiresAt time.Time
}

type snapshotCacheCall[V any] struct {
	done  chan struct{}
	value V
	ok    bool
}

// snapshotCache coalesces concurrent loads per key and bounds both cached and
// in-flight keys. Values cross the cache boundary only through clone.
type snapshotCache[K comparable, V any] struct {
	mu         sync.Mutex
	ttl        time.Duration
	maxEntries int
	clone      func(V) V
	now        func() time.Time
	entries    map[K]snapshotCacheEntry[V]
	inFlight   map[K]*snapshotCacheCall[V]
}

func newSnapshotCache[K comparable, V any](ttl time.Duration, maxEntries int, clone func(V) V, now func() time.Time) *snapshotCache[K, V] {
	if clone == nil {
		clone = func(value V) V { return value }
	}
	if now == nil {
		now = time.Now
	}
	return &snapshotCache[K, V]{
		ttl:        ttl,
		maxEntries: maxEntries,
		clone:      clone,
		now:        now,
		entries:    make(map[K]snapshotCacheEntry[V]),
		inFlight:   make(map[K]*snapshotCacheCall[V]),
	}
}

func (c *snapshotCache[K, V]) get(key K, load func() (V, bool)) (V, bool) {
	var zero V
	if c.ttl <= 0 || c.maxEntries <= 0 {
		value, ok := load()
		if ok {
			return c.clone(value), true
		}
		return zero, false
	}

	now := c.now()
	c.mu.Lock()
	for cachedKey, entry := range c.entries {
		if !now.Before(entry.expiresAt) {
			delete(c.entries, cachedKey)
		}
	}
	if entry, ok := c.entries[key]; ok {
		value := entry.value
		c.mu.Unlock()
		return c.clone(value), true
	}
	if call, ok := c.inFlight[key]; ok {
		c.mu.Unlock()
		<-call.done
		if !call.ok {
			return zero, false
		}
		return c.clone(call.value), true
	}

	if len(c.entries)+len(c.inFlight) >= c.maxEntries {
		var oldestKey K
		var oldestExpiry time.Time
		found := false
		for cachedKey, entry := range c.entries {
			if !found || entry.expiresAt.Before(oldestExpiry) {
				oldestKey, oldestExpiry, found = cachedKey, entry.expiresAt, true
			}
		}
		if found {
			delete(c.entries, oldestKey)
		}
	}
	if len(c.entries)+len(c.inFlight) >= c.maxEntries {
		c.mu.Unlock()
		value, ok := load()
		if ok {
			return c.clone(value), true
		}
		return zero, false
	}

	call := &snapshotCacheCall[V]{done: make(chan struct{})}
	c.inFlight[key] = call
	c.mu.Unlock()

	value, ok := load()
	if ok {
		value = c.clone(value)
	}

	c.mu.Lock()
	delete(c.inFlight, key)
	call.value, call.ok = value, ok
	if ok {
		c.entries[key] = snapshotCacheEntry[V]{value: value, expiresAt: c.now().Add(c.ttl)}
	}
	close(call.done)
	c.mu.Unlock()

	if !ok {
		return zero, false
	}
	return c.clone(value), true
}

func (c *snapshotCache[K, V]) delete(key K) {
	c.mu.Lock()
	delete(c.entries, key)
	c.mu.Unlock()
}

type targetEgressCircuitStatsProvider interface {
	TargetEgressCircuitStats() (int, uint64, uint64, uint64)
}

type cachedRuntimeStatsProvider struct {
	source RuntimeStatsProvider

	totalNodes       *snapshotCache[struct{}, int]
	healthyNodes     *snapshotCache[struct{}, int]
	egressIPs        *snapshotCache[struct{}, int]
	healthyEgressIPs *snapshotCache[struct{}, int]
	leaseCounts      *snapshotCache[struct{}, map[string]int]
	routableNodes    *snapshotCache[string, int]
	platformEgressIP *snapshotCache[string, int]
	latencyEWMAs     *snapshotCache[string, []float64]
}

type cachedRuntimeStatsWithTargetEgress struct {
	*cachedRuntimeStatsProvider
	target targetEgressCircuitStatsProvider
	stats  *snapshotCache[struct{}, cachedTargetEgressStats]
}

type cachedTargetEgressStats struct {
	open      int
	attempts  uint64
	successes uint64
	failures  uint64
}

func newSnapshotCachedRuntimeStats(source RuntimeStatsProvider) RuntimeStatsProvider {
	return newSnapshotCachedRuntimeStatsWithClock(source, nil)
}

func newSnapshotCachedRuntimeStatsWithClock(source RuntimeStatsProvider, now func() time.Time) RuntimeStatsProvider {
	if source == nil {
		return nil
	}
	newIntCache := func() *snapshotCache[struct{}, int] {
		return newSnapshotCache[struct{}, int](runtimeSnapshotCacheTTL, runtimeSnapshotCacheEntries, nil, now)
	}
	cached := &cachedRuntimeStatsProvider{
		source:           source,
		totalNodes:       newIntCache(),
		healthyNodes:     newIntCache(),
		egressIPs:        newIntCache(),
		healthyEgressIPs: newIntCache(),
		leaseCounts: newSnapshotCache[struct{}, map[string]int](runtimeSnapshotCacheTTL, runtimeSnapshotCacheEntries,
			func(counts map[string]int) map[string]int { return maps.Clone(counts) }, now),
		routableNodes:    newSnapshotCache[string, int](runtimeSnapshotCacheTTL, runtimeSnapshotCacheEntries, nil, now),
		platformEgressIP: newSnapshotCache[string, int](runtimeSnapshotCacheTTL, runtimeSnapshotCacheEntries, nil, now),
		latencyEWMAs: newSnapshotCache[string, []float64](runtimeSnapshotCacheTTL, runtimeSnapshotCacheEntries,
			func(values []float64) []float64 { return append([]float64(nil), values...) }, now),
	}
	if target, ok := source.(targetEgressCircuitStatsProvider); ok {
		return &cachedRuntimeStatsWithTargetEgress{
			cachedRuntimeStatsProvider: cached,
			target:                     target,
			stats:                      newSnapshotCache[struct{}, cachedTargetEgressStats](runtimeSnapshotCacheTTL, runtimeSnapshotCacheEntries, nil, now),
		}
	}
	return cached
}

func (p *cachedRuntimeStatsProvider) TotalNodes() int {
	value, _ := p.totalNodes.get(struct{}{}, func() (int, bool) { return p.source.TotalNodes(), true })
	return value
}

func (p *cachedRuntimeStatsProvider) HealthyNodes() int {
	value, _ := p.healthyNodes.get(struct{}{}, func() (int, bool) { return p.source.HealthyNodes(), true })
	return value
}

func (p *cachedRuntimeStatsProvider) EgressIPCount() int {
	value, _ := p.egressIPs.get(struct{}{}, func() (int, bool) { return p.source.EgressIPCount(), true })
	return value
}

func (p *cachedRuntimeStatsProvider) UniqueHealthyEgressIPCount() int {
	value, _ := p.healthyEgressIPs.get(struct{}{}, func() (int, bool) { return p.source.UniqueHealthyEgressIPCount(), true })
	return value
}

func (p *cachedRuntimeStatsProvider) LeaseCountsByPlatform() map[string]int {
	counts, _ := p.leaseCounts.get(struct{}{}, func() (map[string]int, bool) {
		return p.source.LeaseCountsByPlatform(), true
	})
	return counts
}

func (p *cachedRuntimeStatsProvider) RoutableNodeCount(platformID string) (int, bool) {
	count, ok := p.routableNodes.get(platformID, func() (int, bool) {
		return p.source.RoutableNodeCount(platformID)
	})
	if !ok {
		p.invalidatePlatform(platformID)
	}
	return count, ok
}

func (p *cachedRuntimeStatsProvider) PlatformEgressIPCount(platformID string) (int, bool) {
	if _, ok := p.RoutableNodeCount(platformID); !ok {
		return 0, false
	}
	count, ok := p.platformEgressIP.get(platformID, func() (int, bool) {
		return p.source.PlatformEgressIPCount(platformID)
	})
	if !ok {
		p.invalidatePlatform(platformID)
	}
	return count, ok
}

func (p *cachedRuntimeStatsProvider) CollectNodeEWMAs(platformID string) []float64 {
	if platformID != "" {
		if _, ok := p.RoutableNodeCount(platformID); !ok {
			return nil
		}
	}
	values, _ := p.latencyEWMAs.get(platformID, func() ([]float64, bool) {
		return p.source.CollectNodeEWMAs(platformID), true
	})
	return values
}

func (p *cachedRuntimeStatsProvider) invalidatePlatform(platformID string) {
	p.routableNodes.delete(platformID)
	p.platformEgressIP.delete(platformID)
	p.latencyEWMAs.delete(platformID)
}

func (p *cachedRuntimeStatsWithTargetEgress) TargetEgressCircuitStats() (int, uint64, uint64, uint64) {
	stats, _ := p.stats.get(struct{}{}, func() (cachedTargetEgressStats, bool) {
		open, attempts, successes, failures := p.target.TargetEgressCircuitStats()
		return cachedTargetEgressStats{open: open, attempts: attempts, successes: successes, failures: failures}, true
	})
	return stats.open, stats.attempts, stats.successes, stats.failures
}
