package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

type trafficAccum struct {
	IngressBytes int64
	EgressBytes  int64
}

type requestAccum struct {
	Total   int64
	Success int64
}

type probeAccum struct {
	Total int64
}

type leaseLifeAccum struct {
	Samples []int64 // lifetime_ns values
}

// BucketFlushData holds the accumulated data for a completed bucket.
type BucketFlushData struct {
	BucketStartUnix int64

	// Global traffic accumulation.
	Traffic trafficAccum

	// Requests per scope.
	Requests map[string]requestAccum

	// Probe count (global only).
	Probes probeAccum

	// Lease lifetime samples per platform.
	LeaseLifetimes  map[string]*leaseLifeAccum
	LeaseIncomplete bool
}

// Writers hold a reference only through the counter update, never through I/O.
// The queue belongs to the window so late draining cannot move an expiry.
type metricWindow struct {
	start      int64
	writers    atomic.Int64
	counts     *Collector
	queue      chan leaseLifetimeSample
	mu         sync.Mutex
	leases     map[string]*leaseLifeAccum
	samples    int
	incomplete atomic.Bool
}

const maxLeaseSamplesPerBucket = 262144 // 2 MiB of raw int64 values before slice growth.

func (m *Manager) newWindow(start int64) *metricWindow {
	return &metricWindow{
		start:  start,
		counts: NewCollector(m.collector.global.latencyBinMs, m.collector.global.latencyOverMs),
		queue:  make(chan leaseLifetimeSample, leaseSampleQueueSize),
		leases: make(map[string]*leaseLifeAccum),
	}
}

func (m *Manager) rotate(now time.Time) {
	sec := now.Unix()
	width := int64(m.bucketSeconds)
	w := m.current.Load()
	if sec < w.start+width {
		return
	}
	m.rotateMu.Lock()
	defer m.rotateMu.Unlock()
	w = m.current.Load()
	if sec >= w.start+width {
		m.retired = append(m.retired, w)
		w = m.newWindow(sec / width * width)
		m.current.Store(w)
	}
}

func (m *Manager) beginEvent() *metricWindow {
	for {
		w := m.current.Load()
		w.writers.Add(1)
		if w == m.current.Load() {
			now := m.now()
			if now.Unix() < w.start+int64(m.bucketSeconds) {
				return w
			}
			w.writers.Add(-1)
			m.rotate(now)
		} else {
			w.writers.Add(-1)
		}
	}
}

func (m *Manager) dropLease(w *metricWindow) {
	w.incomplete.Store(true)
	m.droppedLeaseSamples.Add(1)
}

// Limit work to the current backlog even under continuous production.
func (m *Manager) drainLeases(w *metricWindow) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for range len(w.queue) {
		sample := <-w.queue
		if w.samples >= maxLeaseSamplesPerBucket {
			m.dropLease(w)
			continue
		}
		acc := w.leases[sample.PlatformID]
		if acc == nil {
			acc = &leaseLifeAccum{}
			w.leases[sample.PlatformID] = acc
		}
		acc.Samples = append(acc.Samples, sample.LifetimeNs)
		w.samples++
	}
}

func (w *metricWindow) leaseSamples(id string) []int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if acc := w.leases[id]; acc != nil {
		return append([]int64(nil), acc.Samples...)
	}
	return nil
}

func (w *metricWindow) snapshot(id string) CountersSnapshot {
	if id == "" {
		return w.counts.Snapshot()
	}
	if snap, ok := w.counts.PlatformSnapshot(id); ok {
		return snap
	}
	return CountersSnapshot{LatencyBuckets: make([]int64, len(w.counts.global.latencyBuckets))}
}

func (m *Manager) seal(w *metricWindow, force bool) {
	m.drainLeases(w)
	snap := w.counts.Snapshot()
	totalProbes := snap.ProbeEgress + snap.ProbeLatency
	if force && snap.IngressBytes == 0 && snap.EgressBytes == 0 && snap.Requests == 0 && totalProbes == 0 && w.samples == 0 {
		return
	}
	data := &BucketFlushData{
		BucketStartUnix: w.start, Traffic: trafficAccum{snap.IngressBytes, snap.EgressBytes},
		Probes: probeAccum{totalProbes}, Requests: map[string]requestAccum{"": {snap.Requests, snap.SuccessRequests}},
		LeaseLifetimes: w.leases, LeaseIncomplete: w.incomplete.Load(),
	}
	task := &persistTask{Bucket: data, GlobalLatency: snap.LatencyBuckets, PlatformLatency: make(map[string][]int64)}
	for id, s := range w.counts.PlatformSnapshots() {
		data.Requests[id] = requestAccum{s.Requests, s.SuccessRequests}
		task.PlatformLatency[id] = s.LatencyBuckets
	}
	if m.runtimeStats != nil {
		nodes := m.runtimeStats.NodeCounts()
		task.NodePool = &nodePoolSnapshot{nodes.Total, nodes.Healthy, m.runtimeStats.EgressIPCount()}
	}
	m.enqueuePersistTask(task)
}
