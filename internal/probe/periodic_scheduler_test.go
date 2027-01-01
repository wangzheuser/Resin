package probe

import (
	"fmt"
	"net/netip"
	"sort"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/topology"
)

func TestPeriodicSchedulerReconcilesNodeLifecycle(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 8,
		MaxConsecutiveFailures: func() int { return 2 },
	})
	raw := []byte("{\"type\":\"scheduler-refresh\"}")
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub1")
	entry, ok := pool.GetEntry(hash)
	if !ok {
		t.Fatal("initial entry missing")
	}
	mgr := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1})
	defer mgr.Stop()

	mgr.scanEgress()
	if got := mgr.taskQueue.normal.len(); got != 0 {
		t.Fatalf("nil outbound queued %d probes", got)
	}

	storeOutbound(entry)
	forcePeriodicReconcile(mgr)
	mgr.scanEgress()
	if got := takePeriodicTask(t, mgr).key.hash; got != hash {
		t.Fatalf("refreshed node = %s, want %s", got.Hex(), hash.Hex())
	}

	pool.RemoveNodeFromSub(hash, "sub1")
	if _, ok := pool.GetEntry(hash); ok {
		t.Fatal("removed node is still in the pool")
	}
	forcePeriodicReconcile(mgr)
	mgr.scanEgress()
	if len(mgr.periodicScheduler.nodes) != 0 {
		t.Fatalf("stale scheduler entries = %d, want 0", len(mgr.periodicScheduler.nodes))
	}

	addedRaw := []byte("{\"type\":\"scheduler-added\"}")
	addedHash := node.HashFromRawOptions(addedRaw)
	pool.AddNodeFromSub(addedHash, addedRaw, "sub1")
	addedEntry, ok := pool.GetEntry(addedHash)
	if !ok {
		t.Fatal("added entry missing")
	}
	storeOutbound(addedEntry)
	forcePeriodicReconcile(mgr)
	mgr.scanEgress()
	if got := takePeriodicTask(t, mgr).key.hash; got != addedHash {
		t.Fatalf("added node = %s, want %s", got.Hex(), addedHash.Hex())
	}
}

func TestPeriodicSchedulerRebasesRuntimeInterval(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 8,
		MaxConsecutiveFailures: func() int { return 2 },
	})
	raw := []byte("{\"type\":\"scheduler-interval\"}")
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub1")
	entry, _ := pool.GetEntry(hash)
	storeOutbound(entry)
	entry.CircuitOpenSince.Store(0)
	entry.LastEgressUpdateAttempt.Store(time.Now().Add(-10 * time.Minute).UnixNano())

	interval := 24 * time.Hour
	mgr := NewProbeManager(ProbeConfig{
		Pool:                  pool,
		Concurrency:           1,
		MaxEgressTestInterval: func() time.Duration { return interval },
	})
	defer mgr.Stop()

	mgr.scanEgress()
	if got := mgr.taskQueue.normal.len(); got != 0 {
		t.Fatalf("long interval queued %d probes", got)
	}

	interval = 5 * time.Minute
	mgr.scanEgress()
	if got := takePeriodicTask(t, mgr).key.hash; got != hash {
		t.Fatalf("shortened interval scheduled %s, want %s", got.Hex(), hash.Hex())
	}
}

func forcePeriodicReconcile(mgr *ProbeManager) {
	mgr.periodicScheduler.mu.Lock()
	mgr.periodicScheduler.lastReconcile = time.Now().Add(-2 * periodicReconcilePeriod)
	mgr.periodicScheduler.mu.Unlock()
}

func BenchmarkPeriodicEgressScan10k(b *testing.B) {
	b.Run("legacy_full_range", func(b *testing.B) {
		b.StopTimer()
		pool := benchmarkProbePool(b, 10_000)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			legacyPeriodicEgressScan(pool, time.Now())
		}
	})

	b.Run("indexed_heap_no_due", func(b *testing.B) {
		b.StopTimer()
		pool := benchmarkProbePool(b, 10_000)
		mgr := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 16})
		mgr.scanEgress()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			mgr.scanEgress()
		}
		b.StopTimer()
		mgr.Stop()
	})
}

func benchmarkProbePool(b *testing.B, count int) *topology.GlobalNodePool {
	b.Helper()
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 1,
		MaxConsecutiveFailures: func() int { return 3 },
	})
	now := time.Now().UnixNano()
	for i := 0; i < count; i++ {
		raw := []byte(fmt.Sprintf("{\"type\":\"probe-bench-%d\"}", i))
		hash := node.HashFromRawOptions(raw)
		pool.AddNodeFromSub(hash, raw, "sub1")
		entry, _ := pool.GetEntry(hash)
		storeOutbound(entry)
		entry.CircuitOpenSince.Store(0)
		entry.LastEgressUpdateAttempt.Store(now)
		entry.LastLatencyProbeAttempt.Store(now)
	}
	return pool
}

type legacyProbeCandidate struct {
	hash        node.Hash
	lastAttempt int64
}

func legacyPeriodicEgressScan(pool *topology.GlobalNodePool, now time.Time) {
	const interval = 24 * time.Hour
	subLookup := pool.MakeSubLookup()
	var due [2][]legacyProbeCandidate
	pool.Range(func(hash node.Hash, entry *node.NodeEntry) bool {
		if entry.IsDisabledBySubscriptions(subLookup) || entry.Outbound.Load() == nil {
			return true
		}
		last := entry.LastEgressUpdateAttempt.Load()
		if entry.IsCircuitOpen() {
			if last > 0 && now.Before(time.Unix(0, last).Add(circuitRecoveryInterval).Add(-periodicLookahead)) {
				return true
			}
			due[1] = append(due[1], legacyProbeCandidate{hash, last})
			return true
		}
		if last > 0 && now.Before(time.Unix(0, last).Add(interval).Add(-periodicLookahead)) {
			return true
		}
		due[0] = append(due[0], legacyProbeCandidate{hash, last})
		return true
	})
	for i := range due {
		sort.Slice(due[i], func(a, b int) bool { return due[i][a].lastAttempt < due[i][b].lastAttempt })
	}
}

func TestBoundedRecoveryCredit(t *testing.T) {
	h := newPeriodicProbeHeap(false)
	a, b := &periodicProbeItem{}, &periodicProbeItem{recoveryCredit: int64(time.Hour)}
	b.hash[0] = 1
	h.add(a, time.Time{}, 1)
	h.add(b, time.Time{}, int64(30*time.Minute))
	if h.pop() != b {
		t.Fatal("recent recovery starved")
	}
	h.add(b, time.Time{}, int64(2*time.Hour))
	if h.pop() != a {
		t.Fatal("cold recovery starved")
	}
}

func TestPeriodicEgressEarlyFailureSchedulesOverdueRetry(t *testing.T) {
	pool, hashes := fairnessPool(t, 1)
	e, _ := pool.GetEntry(hashes[0])
	pool.RecordResult(e.Hash, true)
	e.SetEgressIP(netip.MustParseAddr("203.0.113.7"))
	now := time.Now()
	cfg := periodicProbeConfig{egressInterval: 24 * time.Hour, latencyInterval: time.Hour}
	e.LastEgressUpdate.Store(now.Add(-cfg.egressInterval + 10*time.Second).UnixNano())
	e.LastEgressUpdateAttempt.Store(now.UnixNano())
	s := newPeriodicProbeScheduler()
	s.prepareLocked(pool, now, cfg)
	s.promoteDueLocked(now.Add(time.Minute))
	if s.egressReady[0].Len() != 0 {
		t.Fatal("retried too soon")
	}
	later := now.Add(16 * time.Minute)
	s.prepareLocked(pool, later, cfg)
	s.promoteDueLocked(later)
	if s.egressReady[0].Len() != 1 {
		t.Fatal("missed overdue retry after early failure")
	}
	// A successful refresh must still wait for the normal interval.
	e.LastEgressUpdate.Store(later.UnixNano())
	e.LastEgressUpdateAttempt.Store(later.UnixNano())
	s.prepareLocked(pool, later.Add(time.Minute), cfg)
	s.promoteDueLocked(later.Add(time.Hour))
	if s.egressReady[0].Len() != 0 {
		t.Fatal("unexpected retry after success")
	}

	// A failed manual probe well before expiry must not cause a retry storm.
	e.LastEgressUpdateAttempt.Store(later.Add(time.Hour).UnixNano())
	s.prepareLocked(pool, later.Add(time.Hour), cfg)
	if got := s.nodes[e.Hash].egress.deadline; !got.Equal(later.Add(cfg.egressInterval - periodicLookahead)) {
		t.Fatalf("early manual probe shifted deadline to %v", got)
	}
}

func TestPeriodicProbeLocalResourceRetryUsesShortDelay(t *testing.T) {
	pool, hashes := fairnessPool(t, 1)
	pool.RecordResult(hashes[0], true)
	mgr := NewProbeManager(ProbeConfig{Pool: pool})
	now := time.Now()
	cfg := periodicProbeConfig{egressInterval: 24 * time.Hour, latencyInterval: time.Hour}
	mgr.periodicScheduler.prepareLocked(pool, now, cfg)

	mgr.retryPeriodicProbe(hashes[0], probeTaskKindEgress)
	state := mgr.periodicScheduler.nodes[hashes[0]]
	if state == nil || state.egress.queue != mgr.periodicScheduler.egressScheduled[0] {
		t.Fatalf("local resource egress probe was not scheduled for retry: hasConfig=%v circuit=%v queue=%p scheduled=%p ready=%p state=%+v",
			mgr.periodicScheduler.hasConfig, state.circuitOpen, state.egress.queue, mgr.periodicScheduler.egressScheduled[0], mgr.periodicScheduler.egressReady[0], state)
	}
	if delay := time.Until(state.egress.deadline); delay < 15*time.Second || delay > 25*time.Second {
		t.Fatalf("local resource retry delay = %v, want about %v", delay, periodicRetryDelay)
	}

	mgr.retryPeriodicProbe(hashes[0], probeTaskKindLatency)
	if state.latency.queue != mgr.periodicScheduler.latencyScheduled {
		t.Fatalf("local resource latency probe was not scheduled for retry: %+v", state.latency)
	}
}

func TestPeriodicColdCircuitRecovery(t *testing.T) {
	pool, hashes := fairnessPool(t, 4)
	now := time.Now()
	for i, h := range hashes {
		e, _ := pool.GetEntry(h)
		e.CircuitOpenSince.Store(now.Add(-48 * time.Hour).UnixNano())
		e.LastEgressUpdateAttempt.Store(now.Add(-time.Hour).UnixNano())
		switch i {
		case 1:
			e.LastEgressUpdate.Store(now.Add(-72 * time.Hour).UnixNano())
		case 2:
			e.CircuitOpenSince.Store(now.Add(-2 * time.Hour).UnixNano())
		case 3:
			e.LastEgressUpdateAttempt.Store(0)
		}
	}
	s := newPeriodicProbeScheduler()
	s.prepareLocked(pool, now, periodicProbeConfig{egressInterval: time.Hour})
	s.promoteDueLocked(now)
	if n := s.egressReady[1].Len() + s.firstRecoveryReady.Len(); n != 3 {
		t.Fatalf("got %d due, want 3", n)
	}
	s.promoteDueLocked(now.Add(23 * time.Hour))
	if n := s.egressReady[1].Len() + s.firstRecoveryReady.Len(); n != 4 {
		t.Fatalf("cold recovery starved: %d", n)
	}
}
