package probe

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/topology"
)

// Capture the real map's iteration order so these regressions do not depend
// on its random hash seed or on insertion order.
func fairnessPool(t *testing.T, count int) (*topology.GlobalNodePool, []node.Hash) {
	t.Helper()
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 16,
		MaxConsecutiveFailures: func() int { return 2 },
	})
	for i := 0; i < count; i++ {
		raw := []byte(fmt.Sprintf(`{"type":"fairness-%d"}`, i))
		hash := node.HashFromRawOptions(raw)
		pool.AddNodeFromSub(hash, raw, "sub1")
		entry, _ := pool.GetEntry(hash)
		storeOutbound(entry)
	}
	var order []node.Hash
	pool.Range(func(hash node.Hash, _ *node.NodeEntry) bool {
		order = append(order, hash)
		return true
	})
	return pool, order
}

func takePeriodicTask(t *testing.T, mgr *ProbeManager) probeTask {
	t.Helper()
	mgr.taskQueue.mu.Lock()
	length := mgr.taskQueue.normal.len() + mgr.taskQueue.high.len()
	mgr.taskQueue.mu.Unlock()
	if length != 1 {
		t.Fatalf("queued probes = %d, want 1", length)
	}
	task, _ := mgr.taskQueue.Dequeue()
	state, ok := mgr.markTaskRunning(task.key)
	if !ok {
		t.Fatal("queued task was not runnable")
	}
	mgr.finishTask(task.key, state)
	return task
}

func TestPeriodicFairnessOldestDue(t *testing.T) {
	for _, kind := range []probeTaskKind{probeTaskKindEgress, probeTaskKindLatency} {
		t.Run(fmt.Sprintf("kind-%d", kind), func(t *testing.T) {
			pool, order := fairnessPool(t, 32)
			for _, hash := range order {
				entry, _ := pool.GetEntry(hash)
				entry.LastEgressUpdateAttempt.Store(time.Now().Add(-10 * time.Minute).UnixNano())
				entry.LastLatencyProbeAttempt.Store(time.Now().Add(-2 * time.Hour).UnixNano())
				if kind == probeTaskKindLatency {
					entry.CircuitOpenSince.Store(0)
				}
			}
			oldest := order[len(order)-1]
			entry, _ := pool.GetEntry(oldest)
			entry.LastEgressUpdateAttempt.Store(time.Now().Add(-48 * time.Hour).UnixNano())
			entry.LastLatencyProbeAttempt.Store(time.Now().Add(-48 * time.Hour).UnixNano())
			mgr := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1})
			defer mgr.Stop()
			if kind == probeTaskKindEgress {
				mgr.scanEgress()
			} else {
				mgr.scanLatency()
			}
			if got := takePeriodicTask(t, mgr).key.hash; got != oldest {
				t.Fatal("oldest due node was starved by earlier map entries")
			}
		})
	}
}

func TestPeriodicFairnessEgressBalancesRecoveryAndRevalidation(t *testing.T) {
	pool, order := fairnessPool(t, 8)
	for i, hash := range order {
		entry, _ := pool.GetEntry(hash)
		entry.LastEgressUpdateAttempt.Store(time.Now().Add(-48 * time.Hour).UnixNano())
		if i >= 4 {
			entry.CircuitOpenSince.Store(0)
		}
	}
	mgr := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1})
	defer mgr.Stop()
	seen := make(map[node.Hash]bool)
	for round := 0; round < 8; round++ {
		mgr.scanEgress()
		task := takePeriodicTask(t, mgr)
		entry, _ := pool.GetEntry(task.key.hash)
		if entry.IsCircuitOpen() != (round%2 == 1) {
			t.Fatalf("round %d: recovery and healthy revalidation must share the bounded budget", round)
		}
		if seen[task.key.hash] {
			t.Fatal("repeated probe before covering older due nodes")
		}
		seen[task.key.hash] = true
		// Model a completed probe that becomes due again before the backlog
		// drains. It must not jump ahead of untouched, older candidates.
		entry.LastEgressUpdateAttempt.Store(time.Now().Add(-25 * time.Hour).UnixNano())
	}
}

func TestPeriodicFairnessSkipsDuplicateWithoutConsumingBatch(t *testing.T) {
	for _, kind := range []probeTaskKind{probeTaskKindEgress, probeTaskKindLatency} {
		t.Run(fmt.Sprintf("kind-%d", kind), func(t *testing.T) {
			pool, order := fairnessPool(t, 3)
			for _, hash := range order {
				entry, _ := pool.GetEntry(hash)
				entry.CircuitOpenSince.Store(0)
			}
			mgr := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1})
			defer mgr.Stop()
			mgr.enqueuePeriodicProbe(order[0], kind, probePriorityNormal)
			_, _ = mgr.taskQueue.Dequeue()
			state, ok := mgr.markTaskRunning(probeTaskKey{order[0], kind})
			if !ok {
				t.Fatal("task did not enter running state")
			}
			if kind == probeTaskKindEgress {
				mgr.scanEgress()
			} else {
				mgr.scanLatency()
			}
			if got := takePeriodicTask(t, mgr).key.hash; got == order[0] {
				t.Fatal("already running node consumed the new batch")
			}
			mgr.finishTask(probeTaskKey{order[0], kind}, state)
			if state.flags.Load() != 0 {
				t.Fatal("periodic duplicate scheduled a follow-up probe")
			}
		})
	}
}

func TestPeriodicFairnessFullQueuePreservesTurn(t *testing.T) {
	pool, order := fairnessPool(t, 3)
	healthy, _ := pool.GetEntry(order[2])
	healthy.CircuitOpenSince.Store(0)
	mgr := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1, QueueCapacity: 1})
	defer mgr.Stop()
	mgr.enqueuePeriodicProbe(order[0], probeTaskKindEgress, probePriorityNormal)
	mgr.scanEgress()
	if mgr.periodicQueueFullEgress.Load() != 1 {
		t.Fatal("full queue was not recorded")
	}
	takePeriodicTask(t, mgr)
	mgr.scanEgress()
	if got := takePeriodicTask(t, mgr).key.hash; got != order[2] {
		t.Fatal("rejected enqueue consumed the healthy revalidation turn")
	}
}

func TestEgressStaleProbeRetry(t *testing.T) {
	pool, order := fairnessPool(t, 1)
	e, _ := pool.GetEntry(order[0])
	e.CircuitOpenSince.Store(0)
	ip := netip.MustParseAddr("203.0.113.1")
	e.SetEgressIP(ip)
	now := time.Now()
	for _, tc := range []struct {
		age  time.Duration
		want string
	}{{time.Hour - time.Nanosecond, "fresh"}, {time.Hour, "due"}, {2 * time.Hour, "expired"}, {17 * 24 * time.Hour, "expired"}} {
		e.LastEgressUpdate.Store(now.Add(-tc.age).UnixNano())
		if got := e.EgressFreshness(now, time.Hour); got != tc.want {
			t.Errorf("age %v: %q", tc.age, got)
		}
	}
	m := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1})
	defer m.Stop()
	e.LastEgressUpdateAttempt.Store(now.Add(-16 * time.Minute).UnixNano())
	m.scanEgress()
	if got := takePeriodicTask(t, m).key.hash; got != order[0] {
		t.Fatal("missed stale retry")
	}
	pool.UpdateNodeEgressIP(order[0], nil, nil)
	if e.EgressFreshness(time.Now(), time.Hour) != "expired" {
		t.Fatal("attempt upgraded success")
	}
	m.scanEgress()
	pool.UpdateNodeEgressIP(order[0], &ip, nil)
	if e.EgressFreshness(time.Now(), time.Hour) != "fresh" {
		t.Fatal("same IP failed to refresh")
	}
	e.LastEgressUpdateAttempt.Store(now.Add(-16 * time.Minute).UnixNano())
	m.scanEgress()
	if m.taskQueue.normal.len() != 0 {
		t.Fatal("retried too soon")
	}
}

func TestEgressRecheckSuccessRequiresValidSample(t *testing.T) {
	pool, order := fairnessPool(t, 1)
	e, _ := pool.GetEntry(order[0])
	old := netip.MustParseAddr("203.0.113.8")
	e.SetEgressIP(old)
	e.LastEgressUpdate.Store(time.Now().Add(-17 * 24 * time.Hour).UnixNano())
	trace := "invalid"
	m := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 4, Fetcher: func(node.Hash, string) ([]byte, time.Duration, error) { return []byte(trace), 0, nil }})
	defer m.Stop()
	m.probeEgress(order[0], e)
	if e.LastEgressRecheckSuccess.Load() != 0 || e.GetEgressIP() != old {
		t.Fatal("invalid response changed egress")
	}
	trace = "ip=203.0.113.9\nloc=US"
	m.probeEgress(order[0], e)
	if e.LastEgressRecheckSuccess.Load() == 0 || e.GetEgressIP().String() != "203.0.113.9" {
		t.Fatal("missed changed egress on recheck")
	}
}

func TestPeriodicFairnessFirstRecoverySharesBacklog(t *testing.T) {
	pool, order := fairnessPool(t, 512)
	now := time.Now()
	for i, hash := range order {
		e, _ := pool.GetEntry(hash)
		e.CircuitOpenSince.Store(now.Add(-48 * time.Hour).UnixNano())
		e.LastEgressUpdateAttempt.Store(now.Add(-24 * time.Hour).UnixNano())
		if i < 3 {
			// A failed probe records the attempt just after opening the circuit.
			opened := now.Add(time.Duration(i-10) * time.Minute)
			e.CircuitOpenSince.Store(opened.UnixNano())
			e.LastEgressUpdateAttempt.Store(opened.Add(time.Millisecond).UnixNano())
			e.LastEgressUpdate.Store(now.Add(-30 * time.Hour).UnixNano())
		}
	}
	m := NewProbeManager(ProbeConfig{Pool: pool, Concurrency: 1, QueueCapacity: 1})
	defer m.Stop()
	m.enqueuePeriodicProbe(order[511], probeTaskKindLatency, probePriorityNormal)
	m.scanEgress()
	if m.periodicQueueFullEgress.Load() != 1 {
		t.Fatal("expected a rejected enqueue")
	}
	takePeriodicTask(t, m)
	for i := range 6 {
		m.scanEgress()
		got := takePeriodicTask(t, m).key.hash
		e, _ := pool.GetEntry(got)
		if i%2 == 0 && got != order[i/2] || i%2 == 1 && e.LastEgressUpdate.Load() != 0 {
			t.Fatalf("turn %d: first recoveries and long-term failures must alternate", i)
		}
		// A second failure is due again but must join the normal backlog.
		e.LastEgressUpdateAttempt.Store(now.Add(-6 * time.Minute).UnixNano())
		m.refreshPeriodicNode(got)
	}
	m.scanEgress()
	if e, _ := pool.GetEntry(takePeriodicTask(t, m).key.hash); e.LastEgressUpdate.Load() != 0 {
		t.Fatal("repeat failure retained first recovery priority")
	}
}
