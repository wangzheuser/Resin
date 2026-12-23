package metrics

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSnapshotCacheTTLAndCopyIsolation(t *testing.T) {
	now := time.Unix(100, 0)
	cache := newSnapshotCache[string, []int](5*time.Second, 4, func(values []int) []int {
		return append([]int(nil), values...)
	}, func() time.Time { return now })
	calls := 0
	backing := []int{1, 2}
	load := func() ([]int, bool) {
		calls++
		return backing, true
	}

	first, ok := cache.get("global", load)
	if !ok || len(first) != 2 {
		t.Fatalf("first load: got %v, ok=%v", first, ok)
	}
	first[0] = 99
	backing[1] = 88

	second, ok := cache.get("global", func() ([]int, bool) {
		calls++
		return []int{7}, true
	})
	if !ok || second[0] != 1 || second[1] != 2 {
		t.Fatalf("cached value was mutable: got %v, ok=%v", second, ok)
	}
	if calls != 1 {
		t.Fatalf("loader calls before expiry: got %d, want 1", calls)
	}

	now = now.Add(5 * time.Second)
	third, ok := cache.get("global", func() ([]int, bool) {
		calls++
		return []int{7}, true
	})
	if !ok || len(third) != 1 || third[0] != 7 {
		t.Fatalf("value at TTL expiry: got %v, ok=%v", third, ok)
	}
	if calls != 2 {
		t.Fatalf("loader calls after expiry: got %d, want 2", calls)
	}
}

func TestSnapshotCacheCoalescesConcurrentLoads(t *testing.T) {
	const requests = 32
	cache := newSnapshotCache[string, int](time.Minute, 8, nil, nil)
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	results := make(chan int, requests)
	var ready sync.WaitGroup
	ready.Add(requests)
	for range requests {
		go func() {
			ready.Done()
			value, ok := cache.get("same", func() (int, bool) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-release
				return 42, true
			})
			if !ok {
				results <- -1
				return
			}
			results <- value
		}()
	}
	ready.Wait()
	<-started
	close(release)
	for range requests {
		if got := <-results; got != 42 {
			t.Fatalf("concurrent result: got %d, want 42", got)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("loader calls: got %d, want 1", got)
	}
}

func TestSnapshotCacheDoesNotCacheFailedLoadsAndBoundsKeys(t *testing.T) {
	cache := newSnapshotCache[string, int](time.Minute, 2, nil, nil)
	if _, ok := cache.get("retry", func() (int, bool) { return 0, false }); ok {
		t.Fatal("failed load returned ok")
	}
	if got, ok := cache.get("retry", func() (int, bool) { return 9, true }); !ok || got != 9 {
		t.Fatalf("retry after failed load: got %d, ok=%v", got, ok)
	}
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		cache.get(key, func() (int, bool) { return len(key), true })
	}
	cache.mu.Lock()
	entryCount := len(cache.entries) + len(cache.inFlight)
	cache.mu.Unlock()
	if entryCount > 2 {
		t.Fatalf("cache grew beyond capacity: got %d entries, max 2", entryCount)
	}
}

type snapshotCacheTestProvider struct {
	mu sync.Mutex

	calls          map[string]int
	totalNodes     int
	healthyNodes   int
	egressIPs      int
	healthyEgress  int
	leaseCounts    map[string]int
	platformNodes  map[string]int
	platformEgress map[string]int
	platformEWMA   map[string][]float64
	globalEWMA     []float64
}

func newSnapshotCacheTestProvider() *snapshotCacheTestProvider {
	return &snapshotCacheTestProvider{
		calls:          make(map[string]int),
		totalNodes:     10,
		healthyNodes:   8,
		egressIPs:      6,
		healthyEgress:  5,
		leaseCounts:    map[string]int{"p1": 2},
		platformNodes:  map[string]int{"p1": 4},
		platformEgress: map[string]int{"p1": 3},
		platformEWMA:   map[string][]float64{"p1": {12, 18}},
		globalEWMA:     []float64{10, 20},
	}
}

func (p *snapshotCacheTestProvider) called(method string) {
	p.mu.Lock()
	p.calls[method]++
	p.mu.Unlock()
}

func (p *snapshotCacheTestProvider) callCount(method string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[method]
}

func (p *snapshotCacheTestProvider) TotalNodes() int {
	p.called("total")
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.totalNodes
}

func (p *snapshotCacheTestProvider) HealthyNodes() int {
	p.called("healthy")
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.healthyNodes
}

func (p *snapshotCacheTestProvider) EgressIPCount() int {
	p.called("egress")
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.egressIPs
}

func (p *snapshotCacheTestProvider) UniqueHealthyEgressIPCount() int {
	p.called("healthy-egress")
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.healthyEgress
}

func (p *snapshotCacheTestProvider) LeaseCountsByPlatform() map[string]int {
	p.called("leases")
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.leaseCounts
}

func (p *snapshotCacheTestProvider) RoutableNodeCount(platformID string) (int, bool) {
	p.called("routable:" + platformID)
	p.mu.Lock()
	defer p.mu.Unlock()
	count, ok := p.platformNodes[platformID]
	return count, ok
}

func (p *snapshotCacheTestProvider) PlatformEgressIPCount(platformID string) (int, bool) {
	p.called("platform-egress:" + platformID)
	p.mu.Lock()
	defer p.mu.Unlock()
	count, ok := p.platformEgress[platformID]
	return count, ok
}

func (p *snapshotCacheTestProvider) CollectNodeEWMAs(platformID string) []float64 {
	p.called("latency:" + platformID)
	p.mu.Lock()
	defer p.mu.Unlock()
	if platformID == "" {
		return append([]float64(nil), p.globalEWMA...)
	}
	return append([]float64(nil), p.platformEWMA[platformID]...)
}

type snapshotCacheTargetProvider struct {
	*snapshotCacheTestProvider
}

func (p *snapshotCacheTargetProvider) TargetEgressCircuitStats() (int, uint64, uint64, uint64) {
	p.called("target")
	return 2, 11, 7, 4
}

func TestManagerRuntimeStatsCachesGlobalSnapshotsAndCopiesLatency(t *testing.T) {
	source := newSnapshotCacheTestProvider()
	manager := NewManager(ManagerConfig{RuntimeStats: source})
	stats := manager.RuntimeStats()
	if stats == nil {
		t.Fatal("RuntimeStats returned nil")
	}
	for range 2 {
		if stats.TotalNodes() != 10 || stats.HealthyNodes() != 8 || stats.EgressIPCount() != 6 || stats.UniqueHealthyEgressIPCount() != 5 {
			t.Fatal("unexpected global node-pool snapshot")
		}
	}
	first := stats.CollectNodeEWMAs("")
	first[0] = 999
	second := stats.CollectNodeEWMAs("")
	if len(second) != 2 || second[0] != 10 || second[1] != 20 {
		t.Fatalf("latency snapshot was shared mutably: got %v", second)
	}
	leaseCounts := stats.LeaseCountsByPlatform()
	leaseCounts["p1"] = 99
	leaseCounts["injected"] = 1
	if got := stats.LeaseCountsByPlatform(); got["p1"] != 2 || got["injected"] != 0 {
		t.Fatalf("lease-count cache shares mutable map: %v", got)
	}
	for _, method := range []string{"total", "healthy", "egress", "healthy-egress", "latency:", "leases"} {
		if got := source.callCount(method); got != 1 {
			t.Errorf("%s calls: got %d, want 1", method, got)
		}
	}
	if _, ok := stats.(targetEgressCircuitStatsProvider); ok {
		t.Fatal("cache changed optional target stats response shape")
	}
}

func TestSnapshotCachedRuntimeStatsInvalidatesDeletedPlatform(t *testing.T) {
	source := newSnapshotCacheTestProvider()
	now := time.Unix(200, 0)
	stats := newSnapshotCachedRuntimeStatsWithClock(source, func() time.Time { return now })
	if got, ok := stats.RoutableNodeCount("p1"); !ok || got != 4 {
		t.Fatalf("initial routable count: got %d, ok=%v", got, ok)
	}
	if got, ok := stats.PlatformEgressIPCount("p1"); !ok || got != 3 {
		t.Fatalf("initial platform egress: got %d, ok=%v", got, ok)
	}
	if got := stats.CollectNodeEWMAs("p1"); len(got) != 2 || got[0] != 12 {
		t.Fatalf("initial platform latency: got %v", got)
	}
	if got := source.callCount("routable:p1"); got != 1 {
		t.Fatalf("routability source calls on cache hits: got %d, want 1", got)
	}

	source.mu.Lock()
	delete(source.platformNodes, "p1")
	delete(source.platformEgress, "p1")
	delete(source.platformEWMA, "p1")
	source.mu.Unlock()
	now = now.Add(runtimeSnapshotCacheTTL)
	if _, ok := stats.RoutableNodeCount("p1"); ok {
		t.Fatal("deleted platform still reported routable")
	}
	if _, ok := stats.PlatformEgressIPCount("p1"); ok {
		t.Fatal("deleted platform returned cached egress stats")
	}
	if got := stats.CollectNodeEWMAs("p1"); len(got) != 0 {
		t.Fatalf("deleted platform returned cached latency: %v", got)
	}
	if got := source.callCount("platform-egress:p1"); got != 1 {
		t.Fatalf("platform egress source calls after delete: got %d, want 1", got)
	}
	if got := source.callCount("latency:p1"); got != 1 {
		t.Fatalf("platform latency source calls after delete: got %d, want 1", got)
	}

	source.mu.Lock()
	source.platformNodes["p1"] = 2
	source.platformEgress["p1"] = 1
	source.platformEWMA["p1"] = []float64{33}
	source.mu.Unlock()
	if got, ok := stats.PlatformEgressIPCount("p1"); !ok || got != 1 {
		t.Fatalf("recreated platform egress: got %d, ok=%v", got, ok)
	}
	if got := stats.CollectNodeEWMAs("p1"); len(got) != 1 || got[0] != 33 {
		t.Fatalf("recreated platform latency: got %v", got)
	}
}

func TestSnapshotCachedRuntimeStatsPreservesOptionalTargetStats(t *testing.T) {
	source := &snapshotCacheTargetProvider{snapshotCacheTestProvider: newSnapshotCacheTestProvider()}
	stats := newSnapshotCachedRuntimeStats(source)
	target, ok := stats.(targetEgressCircuitStatsProvider)
	if !ok {
		t.Fatal("optional target stats method was dropped")
	}
	for range 2 {
		open, attempts, successes, failures := target.TargetEgressCircuitStats()
		if open != 2 || attempts != 11 || successes != 7 || failures != 4 {
			t.Fatalf("target stats: got %d/%d/%d/%d", open, attempts, successes, failures)
		}
	}
	if got := source.callCount("target"); got != 1 {
		t.Fatalf("target stats source calls: got %d, want 1", got)
	}
}
