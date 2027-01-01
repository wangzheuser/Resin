package metrics

import (
	"fmt"
	"log"
	"maps"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/proxy"
)

// NodeCounts groups disjoint health categories from one pass over unique nodes.
type NodeCounts struct {
	Total, Healthy, SlowRecovery int
}

// RuntimeStatsProvider supplies node-pool/platform/lease/latency stats from
// the in-memory topology runtime.
//
// NodeCounts.Healthy and UniqueHealthyEgressIPCount use the product-level
// "healthy-and-enabled" semantics, not the raw node-entry local health check.
type RuntimeStatsProvider interface {
	NodeCounts() NodeCounts
	EgressIPCount() int
	UniqueHealthyEgressIPCount() int
	LeaseCountsByPlatform() map[string]int
	RoutableNodeCount(platformID string) (int, bool)
	PlatformEgressIPCount(platformID string) (int, bool)
	CollectNodeEWMAs(platformID string) []float64
}

// ManagerConfig configures the MetricsManager.
type ManagerConfig struct {
	Repo                        *MetricsRepo
	LatencyBinMs                int
	LatencyOverflowMs           int
	BucketSeconds               int
	ThroughputRealtimeCapacity  int
	ThroughputIntervalSec       int
	ConnectionsRealtimeCapacity int
	ConnectionsIntervalSec      int
	LeasesRealtimeCapacity      int
	LeasesIntervalSec           int
	RuntimeStats                RuntimeStatsProvider
}

// Manager is the central metrics coordinator.
// It owns the Collector, BucketAggregator, RealtimeRing, and MetricsRepo.
// Background tickers drive realtime sampling and bucket flushes.
type Manager struct {
	connectMu      sync.Mutex
	connect        ConnectStats
	connectPhases  [proxy.ConnectPhaseCount]struct{ count, totalNs atomic.Uint64 }
	tunnelOutcomes sync.Map // fixed proxy outcome names -> *atomic.Uint64
	collector      *Collector
	current        atomic.Pointer[metricWindow]
	now            func() time.Time
	rotateMu       sync.Mutex
	retired        []*metricWindow
	historyMu      sync.Mutex
	// Separate realtime rings keep per-metric sampling intervals independent.
	throughputRing  *RealtimeRing
	connectionsRing *RealtimeRing
	leasesRing      *RealtimeRing
	repo            *MetricsRepo

	runtimeStats  RuntimeStatsProvider
	snapshotStats RuntimeStatsProvider

	throughputInterval  time.Duration
	connectionsInterval time.Duration
	leasesInterval      time.Duration
	bucketSeconds       int

	// Previous cumulative byte counts for delta calculation (throughput B/s).
	prevIngressBytes int64
	prevEgressBytes  int64

	droppedLeaseSamples atomic.Int64

	// pendingTasks is an ordered retry queue for failed persistence writes.
	// Each task includes all writes for one bucket: primary bucket rows,
	// node-pool snapshot, and latency histograms.
	pendingMu    sync.Mutex
	pendingTasks []*persistTask
	persistMu    sync.Mutex

	stopCh chan struct{}
	wg     sync.WaitGroup
}

type persistTask struct {
	Bucket          *BucketFlushData
	rebased         bool
	NodePool        *nodePoolSnapshot
	GlobalLatency   []int64
	PlatformLatency map[string][]int64
}

type nodePoolSnapshot struct {
	TotalNodes    int
	HealthyNodes  int
	EgressIPCount int
}

type leaseLifetimeSample struct {
	PlatformID string
	LifetimeNs int64
}

const leaseSampleQueueSize = 8192

// NewManager creates a MetricsManager.
func NewManager(cfg ManagerConfig) *Manager {
	throughputSec := cfg.ThroughputIntervalSec
	if throughputSec <= 0 {
		throughputSec = 1
	}
	connectionsSec := cfg.ConnectionsIntervalSec
	if connectionsSec <= 0 {
		connectionsSec = 5
	}
	leasesSec := cfg.LeasesIntervalSec
	if leasesSec <= 0 {
		leasesSec = 5
	}
	bucketSec := cfg.BucketSeconds
	if bucketSec <= 0 {
		bucketSec = 300
	}
	m := &Manager{
		collector:           NewCollector(cfg.LatencyBinMs, cfg.LatencyOverflowMs),
		now:                 time.Now,
		throughputRing:      NewRealtimeRing(cfg.ThroughputRealtimeCapacity),
		connectionsRing:     NewRealtimeRing(cfg.ConnectionsRealtimeCapacity),
		leasesRing:          NewRealtimeRing(cfg.LeasesRealtimeCapacity),
		repo:                cfg.Repo,
		runtimeStats:        cfg.RuntimeStats,
		snapshotStats:       newSnapshotCachedRuntimeStats(cfg.RuntimeStats),
		throughputInterval:  time.Duration(throughputSec) * time.Second,
		connectionsInterval: time.Duration(connectionsSec) * time.Second,
		leasesInterval:      time.Duration(leasesSec) * time.Second,
		bucketSeconds:       bucketSec,
		stopCh:              make(chan struct{}),
	}
	sec := m.now().Unix()
	m.current.Store(m.newWindow(sec / int64(bucketSec) * int64(bucketSec)))
	return m
}

// Start launches background tickers for realtime sampling and bucket flushing.
func (m *Manager) Start() {
	m.wg.Add(1)
	go m.throughputLoop()

	m.wg.Add(1)
	go m.connectionsLoop()

	m.wg.Add(1)
	go m.leasesLoop()

	m.wg.Add(1)
	go m.bucketLoop()
}

// Stop signals background workers to stop, flushes any remaining bucket data, and waits.
func (m *Manager) Stop() {
	close(m.stopCh)
	m.wg.Wait()

	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w := m.advance()
	m.current.Store(m.newWindow(w.start))
	for w.writers.Load() != 0 {
		runtime.Gosched()
	}
	m.seal(w, true)

	// Drain pending tasks with bounded retries. Failure is non-fatal.
	m.drainPendingTasks(3, 500*time.Millisecond)
}

// --- Event handlers (hot-path, called by proxy/routing/probe) ---

// OnRequestFinished records request completion metrics.
func (m *Manager) OnRequestFinished(ev proxy.RequestFinishedEvent) {
	latencyMs := ev.DurationNs / 1e6
	w := m.beginEvent()
	w.counts.RecordRequest(ev.PlatformID, ev.NetOK, latencyMs, ev.IsConnect)
	w.writers.Add(-1)
	if ev.ConnectTimings != nil {
		if ev.ConnectTargetHash != "" {
			m.recordConnect(ev)
		}
		for i, d := range ev.ConnectTimings {
			if d.Observed {
				m.connectPhases[i].totalNs.Add(uint64(d.Elapsed))
				m.connectPhases[i].count.Add(1)
			}
		}
	}
	if ev.IsConnect && ev.TunnelOutcome != "" {
		counter, ok := m.tunnelOutcomes.Load(ev.TunnelOutcome)
		if !ok {
			counter, _ = m.tunnelOutcomes.LoadOrStore(ev.TunnelOutcome, new(atomic.Uint64))
		}
		counter.(*atomic.Uint64).Add(1)
	}
	m.collector.RecordRequest(ev.PlatformID, ev.NetOK, latencyMs, ev.IsConnect)
}

// OnTrafficDelta records global traffic bytes (implements proxy.MetricsEventSink).
func (m *Manager) OnTrafficDelta(ingressBytes, egressBytes int64) {
	w := m.beginEvent()
	w.counts.RecordTraffic(ingressBytes, egressBytes)
	w.writers.Add(-1)
	m.collector.RecordTraffic(ingressBytes, egressBytes)
}

// OnConnectionLifecycle records connection open/close (implements proxy.MetricsEventSink).
func (m *Manager) OnConnectionLifecycle(direction proxy.ConnectionDirection, op proxy.ConnectionOp) {
	var delta int64
	switch op {
	case proxy.ConnectionOpen:
		delta = 1
	case proxy.ConnectionClose:
		delta = -1
	default:
		return
	}
	m.collector.RecordConnection(direction, delta)
}

// OnProbeEvent records a probe attempt.
func (m *Manager) OnProbeEvent(ev ProbeEvent) {
	w := m.beginEvent()
	w.counts.RecordProbe(ev.Kind)
	w.writers.Add(-1)
	m.collector.RecordProbe(ev.Kind)
}

// OnLeaseEvent records lease lifecycle for metrics.
func (m *Manager) OnLeaseEvent(ev LeaseMetricEvent) {
	if !ev.Op.HasLifetimeSample() || ev.LifetimeNs <= 0 {
		return
	}
	w := m.beginEvent()
	select {
	case w.queue <- leaseLifetimeSample{ev.PlatformID, ev.LifetimeNs}:
	default:
		m.dropLease(w)
	}
	w.writers.Add(-1)
}

func (m *Manager) LeaseSampleStats() (int, int64, bool) {
	w := m.current.Load()
	return len(w.queue), m.droppedLeaseSamples.Load(), w.incomplete.Load()
}

// --- Query methods (for API handlers) ---

// Collector returns the underlying collector for snapshot access.
func (m *Manager) Collector() *Collector { return m.collector }

// ThroughputRing returns the realtime throughput ring buffer.
func (m *Manager) ThroughputRing() *RealtimeRing { return m.throughputRing }

// ConnectionsRing returns the realtime connections ring buffer.
func (m *Manager) ConnectionsRing() *RealtimeRing { return m.connectionsRing }

// LeasesRing returns the realtime leases ring buffer.
func (m *Manager) LeasesRing() *RealtimeRing { return m.leasesRing }

// Repo returns the metrics repo for historical queries.
func (m *Manager) Repo() *MetricsRepo { return m.repo }

// BucketSeconds returns the configured bucket duration in seconds.
func (m *Manager) BucketSeconds() int { return m.bucketSeconds }

// ThroughputIntervalSeconds returns the configured throughput realtime interval in seconds.
func (m *Manager) ThroughputIntervalSeconds() int { return int(m.throughputInterval.Seconds()) }

// ConnectionsIntervalSeconds returns the configured connections realtime interval in seconds.
func (m *Manager) ConnectionsIntervalSeconds() int { return int(m.connectionsInterval.Seconds()) }

// LeasesIntervalSeconds returns the configured leases realtime interval in seconds.
func (m *Manager) LeasesIntervalSeconds() int { return int(m.leasesInterval.Seconds()) }

// RuntimeStats returns the snapshot-cached runtime stats provider used by API handlers.
func (m *Manager) RuntimeStats() RuntimeStatsProvider { return m.snapshotStats }

// LiveStats exposes optional counters not implemented by the aggregate cache.
func (m *Manager) LiveStats() RuntimeStatsProvider { return m.runtimeStats }

// --- Background loops ---

func (m *Manager) throughputLoop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.throughputInterval)
	defer ticker.Stop()

	for {
		select {
		case ts := <-ticker.C:
			m.takeThroughputSample(ts)
		case <-m.stopCh:
			return
		}
	}
}

func (m *Manager) connectionsLoop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.connectionsInterval)
	defer ticker.Stop()

	for {
		select {
		case ts := <-ticker.C:
			m.takeConnectionsSample(ts)
		case <-m.stopCh:
			return
		}
	}
}

func (m *Manager) leasesLoop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.leasesInterval)
	defer ticker.Stop()

	for {
		select {
		case ts := <-ticker.C:
			m.takeLeasesSample(ts)
		case <-m.stopCh:
			return
		}
	}
}

func (m *Manager) bucketLoop() {
	defer m.wg.Done()
	drain := time.NewTicker(100 * time.Millisecond)
	defer drain.Stop()
	next := func() time.Duration {
		now := m.now()
		width := int64(m.bucketSeconds)
		return time.Unix((now.Unix()/width+1)*width, 0).Sub(now)
	}
	timer := time.NewTimer(next())
	defer timer.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-drain.C:
			m.drainLeases(m.current.Load())
		case <-timer.C:
			m.flushBucket()
			timer.Reset(next())
		}
	}
}

func (m *Manager) takeThroughputSample(ts time.Time) {
	snap := m.collector.Snapshot()

	// Compute per-sample delta and normalize to bytes-per-second.
	deltaIngress := snap.IngressBytes - m.prevIngressBytes
	deltaEgress := snap.EgressBytes - m.prevEgressBytes
	m.prevIngressBytes = snap.IngressBytes
	m.prevEgressBytes = snap.EgressBytes
	if deltaIngress < 0 {
		deltaIngress = 0
	}
	if deltaEgress < 0 {
		deltaEgress = 0
	}
	sampleSec := int64(m.throughputInterval / time.Second)
	if sampleSec <= 0 {
		sampleSec = 1
	}
	ingressBPS := deltaIngress / sampleSec
	egressBPS := deltaEgress / sampleSec

	m.throughputRing.Push(RealtimeSample{
		Timestamp:  ts,
		IngressBPS: ingressBPS,
		EgressBPS:  egressBPS,
	})
}

func (m *Manager) takeConnectionsSample(ts time.Time) {
	inboundMax, outboundMax := m.collector.SwapConnectionWindowMax()

	m.connectionsRing.Push(RealtimeSample{
		Timestamp:     ts,
		InboundConns:  inboundMax,
		OutboundConns: outboundMax,
	})
}

func (m *Manager) takeLeasesSample(ts time.Time) {
	var leases map[string]int
	if m.runtimeStats != nil {
		leases = maps.Clone(m.runtimeStats.LeaseCountsByPlatform())
	}

	m.leasesRing.Push(RealtimeSample{
		Timestamp:        ts,
		LeasesByPlatform: leases,
	})
}

func (m *Manager) flushBucket() {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	m.advance()
	m.flushPendingTasks("[metrics] bucket persistence failed, will retry next tick")
}

// Caller serializes history reads and persistence, never event writers.
func (m *Manager) advance() *metricWindow {
	m.rotate(m.now())
	m.rotateMu.Lock()
	old := m.retired
	m.retired = nil
	current := m.current.Load()
	m.rotateMu.Unlock()
	for _, w := range old {
		for w.writers.Load() != 0 {
			runtime.Gosched()
		}
		m.seal(w, false)
	}
	m.drainLeases(current)
	return current
}

func (m *Manager) flushPendingTasks(errPrefix string) {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	for {
		task, ok := m.peekPendingTask()
		if !ok {
			return
		}
		if err := m.writePersistTask(task); err != nil {
			if errPrefix != "" {
				log.Printf("%s: %v", errPrefix, err)
			}
			return
		}
		m.popPendingTask()
	}
}

func (m *Manager) writePersistTask(task *persistTask) error {
	if task == nil || task.Bucket == nil {
		return nil
	}
	if m.repo == nil {
		return fmt.Errorf("metrics repo is nil")
	}

	if !task.rebased {
		if err := m.repo.mergePreviousRun(task); err != nil {
			return fmt.Errorf("restore bucket baseline: %w", err)
		}
		task.rebased = true
	}
	if err := m.repo.WriteBucket(task.Bucket); err != nil {
		return fmt.Errorf("write bucket: %w", err)
	}
	if task.NodePool != nil {
		if err := m.repo.WriteNodePoolSnapshot(
			task.Bucket.BucketStartUnix,
			task.NodePool.TotalNodes,
			task.NodePool.HealthyNodes,
			task.NodePool.EgressIPCount,
		); err != nil {
			return fmt.Errorf("write node pool snapshot: %w", err)
		}
	}
	if err := m.repo.WriteLatencyBucket(task.Bucket.BucketStartUnix, "", task.GlobalLatency); err != nil {
		return fmt.Errorf("write global latency bucket: %w", err)
	}
	for pid, deltas := range task.PlatformLatency {
		if err := m.repo.WriteLatencyBucket(task.Bucket.BucketStartUnix, pid, deltas); err != nil {
			return fmt.Errorf("write platform latency bucket %s: %w", pid, err)
		}
	}
	return nil
}

func (m *Manager) enqueuePersistTask(task *persistTask) {
	if task == nil {
		return
	}
	m.pendingMu.Lock()
	m.pendingTasks = append(m.pendingTasks, task)
	m.pendingMu.Unlock()
}

func (m *Manager) peekPendingTask() (*persistTask, bool) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if len(m.pendingTasks) == 0 {
		return nil, false
	}
	return m.pendingTasks[0], true
}

func (m *Manager) popPendingTask() {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	if len(m.pendingTasks) == 0 {
		return
	}
	m.pendingTasks[0] = nil
	m.pendingTasks = m.pendingTasks[1:]
}

func (m *Manager) drainPendingTasks(maxAttempts int, retryDelay time.Duration) {
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	for {
		task, ok := m.peekPendingTask()
		if !ok {
			return
		}

		success := false
		for attempt := 0; attempt < maxAttempts; attempt++ {
			if err := m.writePersistTask(task); err != nil {
				log.Printf("[metrics] shutdown persistence attempt %d failed: %v", attempt+1, err)
				if attempt+1 < maxAttempts {
					time.Sleep(retryDelay)
				}
				continue
			}
			success = true
			break
		}
		if !success {
			return
		}
		m.popPendingTask()
	}
}

// ConnectStats covers finished routed HTTP CONNECTs only. A switch can fail
// before a second dial, and a prepared tunnel can still fail while relaying.
type ConnectStats struct {
	Requests      uint64                        `json:"requests"`
	FirstDials    uint64                        `json:"first_dials"`
	FirstOK       uint64                        `json:"first_ok"`
	Failovers     uint64                        `json:"failovers"`
	SecondDials   uint64                        `json:"second_dials"`
	SecondOK      uint64                        `json:"second_ok"`
	Bidirectional uint64                        `json:"bidirectional"`
	Canceled      uint64                        `json:"canceled"`
	Targets       map[string]ConnectTargetStats `json:"targets,omitempty"`
}

type ConnectTargetStats struct {
	Requests      uint64 `json:"requests"`
	Bidirectional uint64 `json:"bidirectional"`
}

const maxConnectTargets = 128

func (m *Manager) recordConnect(ev proxy.RequestFinishedEvent) {
	m.connectMu.Lock()
	defer m.connectMu.Unlock()
	s := &m.connect
	s.Requests++
	if ev.ConnectTimings[proxy.PhaseDialFirst].Observed {
		s.FirstDials++
		if ev.ConnectPrepared && !ev.ConnectFailover {
			s.FirstOK++
		}
	}
	if ev.ConnectFailover {
		s.Failovers++
	}
	if ev.ConnectTimings[proxy.PhaseDialSecond].Observed {
		s.SecondDials++
		if ev.ConnectPrepared {
			s.SecondOK++
		}
	}
	if s.Targets == nil {
		s.Targets = make(map[string]ConnectTargetStats)
	}
	key := ev.ConnectTargetHash
	if _, known := s.Targets[key]; !known && len(s.Targets) >= maxConnectTargets {
		key = "other"
	}
	t := s.Targets[key]
	t.Requests++
	switch ev.TunnelOutcome {
	case "bidirectional":
		s.Bidirectional++
		t.Bidirectional++
	case "canceled":
		s.Canceled++
	}
	s.Targets[key] = t
}

func (m *Manager) ConnectStats() ConnectStats {
	m.connectMu.Lock()
	defer m.connectMu.Unlock()
	s := m.connect
	s.Targets = maps.Clone(s.Targets)
	return s
}

func (m *Manager) TunnelOutcomes() map[string]uint64 {
	out := make(map[string]uint64)
	m.tunnelOutcomes.Range(func(k, v any) bool { out[k.(string)] = v.(*atomic.Uint64).Load(); return true })
	return out
}

func (m *Manager) ConnectPhaseStats() map[string]map[string]uint64 {
	names := [proxy.ConnectPhaseCount]string{
		proxy.PhaseRoute: "route", proxy.PhaseDialFirst: "dial_first", proxy.PhaseDialSecond: "dial_second",
		proxy.PhaseHandshake: "early_handshake", proxy.PhaseWrite200: "write_200",
		proxy.PhaseFirstUpload: "first_upload", proxy.PhaseFirstDownload: "first_download",
	}
	out := make(map[string]map[string]uint64, len(names))
	for i, name := range names {
		c := &m.connectPhases[i]
		out[name] = map[string]uint64{"count": c.count.Load(), "total_ns": c.totalNs.Load()}
	}
	return out
}
