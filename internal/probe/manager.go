package probe

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http/httptrace"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/scanloop"
	"github.com/Resinat/Resin/internal/topology"
	"github.com/puzpuzpuz/xsync/v4"
)

// Fetcher executes an HTTP request through the given node, returning
// response body and TLS handshake latency. This is injectable for testing.
type Fetcher func(hash node.Hash, url string) (body []byte, latency time.Duration, err error)

// ContextFetcher is the cancellation-aware probe fetcher used by runtime code.
type ContextFetcher func(ctx context.Context, hash node.Hash, url string) (body []byte, latency time.Duration, err error)

// EntryContextFetcher keeps runtime requests on the captured node instance.
type EntryContextFetcher func(ctx context.Context, entry *node.NodeEntry, url string) (body []byte, latency time.Duration, err error)

// ProbeConfig configures the ProbeManager.
// Field names align 1:1 with RuntimeConfig to prevent mis-wiring.
type ProbeConfig struct {
	Pool        *topology.GlobalNodePool
	Concurrency int // number of async probe workers
	// QueueCapacity is the per-priority async queue capacity.
	// If <= 0, defaults to max(1024, Concurrency*4).
	QueueCapacity int

	// Fetcher executes HTTP via node hash. Injectable for testing.
	Fetcher             Fetcher
	ContextFetcher      ContextFetcher
	EntryContextFetcher EntryContextFetcher

	// Interval thresholds — closures for hot-reload from RuntimeConfig.
	MaxEgressTestInterval           func() time.Duration
	MaxLatencyTestInterval          func() time.Duration
	MaxAuthorityLatencyTestInterval func() time.Duration

	LatencyTestURL     func() string
	LatencyAuthorities func() []string

	// OnProbeEvent is called after each probe attempt completes (egress or latency).
	// The kind parameter is "egress" or "latency".
	OnProbeEvent func(kind string)

	// ChooseNormalWhenBoth chooses whether to pop normal-priority queue when
	// both high and normal queues are non-empty.
	// Nil defaults to 10% chance.
	ChooseNormalWhenBoth func() bool
}

// ProbeManager schedules and executes active probes against nodes in the pool.
// It holds a direct reference to *topology.GlobalNodePool (no interface).
type ProbeManager struct {
	pool                *topology.GlobalNodePool
	stopCh              chan struct{}
	stopOnce            sync.Once
	wg                  sync.WaitGroup
	fetcher             Fetcher
	contextFetcher      ContextFetcher
	entryContextFetcher EntryContextFetcher
	probeCtx            context.Context
	cancelProbe         context.CancelFunc
	workerCount         int
	taskQueue           *probeTaskQueue
	taskStateMu         sync.Mutex // Serializes task flag changes with task-state deletion.
	taskStates          *xsync.Map[probeTaskKey, *probeTaskState]

	maxEgressTestInterval           func() time.Duration
	maxLatencyTestInterval          func() time.Duration
	maxAuthorityLatencyTestInterval func() time.Duration
	latencyTestURL                  func() string
	latencyAuthorities              func() []string
	onProbeEvent                    func(kind string)
	failureReporter                 *probeFailureReporter
	periodicScheduler               *periodicProbeScheduler
	probeStartMu                    sync.Mutex
	nextProbeStart                  time.Time
	periodicQueueFullEgress         atomic.Uint64
	periodicQueueFullLatency        atomic.Uint64
	periodicDuplicateEgress         atomic.Uint64
	periodicDuplicateLatency        atomic.Uint64
	egressRecoveryNext              bool // owned by the egress scan loop
	egressBacklogNext               bool
}

const (
	egressTraceURL          = "https://cloudflare.com/cdn-cgi/trace"
	egressTraceDomain       = "cloudflare.com"
	defaultLatencyTestURL   = "https://www.gstatic.com/generate_204"
	defaultProbeConcurrency = 16
	probeStartInterval      = 100 * time.Millisecond
	defaultQueueCap         = 1024
	probeFailureInterval    = time.Minute
	circuitRecoveryInterval = 5 * time.Minute
)

type probePriority uint8

const (
	probePriorityNormal probePriority = iota
	probePriorityHigh
)

type probeTaskKind uint8

const (
	probeTaskKindEgress probeTaskKind = iota
	probeTaskKindLatency
)

type probeTaskKey struct {
	hash node.Hash
	kind probeTaskKind
}

type probeTask struct {
	key     probeTaskKey
	request *egressProbeRequest
}

type probeTaskState struct {
	flags atomic.Uint32
}

type probeEnqueueOutcome uint8

const (
	probeEnqueueAccepted probeEnqueueOutcome = iota
	probeEnqueueDuplicate
	probeEnqueueQueueFull
)

const (
	taskFlagQueued uint32 = 1 << iota
	taskFlagRunning
	taskFlagDirty
	taskFlagDirtyHigh
	taskFlagQueuedHigh
)

type probeTaskBuffer struct {
	items []probeTask
	head  int
}

func (b *probeTaskBuffer) len() int {
	return len(b.items) - b.head
}

func (b *probeTaskBuffer) push(task probeTask) {
	b.items = append(b.items, task)
}

func (b *probeTaskBuffer) pop() probeTask {
	task := b.items[b.head]
	b.head++
	if b.head >= len(b.items) {
		b.items = nil
		b.head = 0
		return task
	}
	if b.head > 64 && b.head*2 >= len(b.items) {
		b.items = append([]probeTask(nil), b.items[b.head:]...)
		b.head = 0
	}
	return task
}

func (b *probeTaskBuffer) clear() {
	b.items = nil
	b.head = 0
}

type probeTaskQueue struct {
	mu                   sync.Mutex
	notEmpty             *sync.Cond
	high                 probeTaskBuffer
	normal               probeTaskBuffer
	highCap              int
	normalCap            int
	stopped              bool
	chooseNormalWhenBoth func() bool
}

func newProbeTaskQueue(highCap, normalCap int, chooseNormalWhenBoth func() bool) *probeTaskQueue {
	if highCap <= 0 {
		highCap = defaultQueueCap
	}
	if normalCap <= 0 {
		normalCap = defaultQueueCap
	}
	if chooseNormalWhenBoth == nil {
		chooseNormalWhenBoth = func() bool { return rand.IntN(10) == 0 }
	}
	q := &probeTaskQueue{
		highCap:              highCap,
		normalCap:            normalCap,
		chooseNormalWhenBoth: chooseNormalWhenBoth,
	}
	q.notEmpty = sync.NewCond(&q.mu)
	return q
}

func (q *probeTaskQueue) Enqueue(task probeTask, priority probePriority) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stopped {
		return false
	}

	switch priority {
	case probePriorityHigh:
		if q.high.len() >= q.highCap {
			return false
		}
		q.high.push(task)
	default:
		if q.normal.len() >= q.normalCap {
			return false
		}
		q.normal.push(task)
	}

	q.notEmpty.Signal()
	return true
}

func (q *probeTaskQueue) Dequeue() (probeTask, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for {
		if q.stopped {
			return probeTask{}, false
		}

		highLen := q.high.len()
		normalLen := q.normal.len()
		switch {
		case highLen > 0 && normalLen > 0:
			if q.chooseNormalWhenBoth() {
				return q.normal.pop(), true
			}
			return q.high.pop(), true
		case highLen > 0:
			return q.high.pop(), true
		case normalLen > 0:
			return q.normal.pop(), true
		default:
			q.notEmpty.Wait()
		}
	}
}

func (q *probeTaskQueue) StopDropPending() {
	q.mu.Lock()
	q.stopped = true
	q.high.clear()
	q.normal.clear()
	q.mu.Unlock()
	q.notEmpty.Broadcast()
}

type egressProbeErrorStage int

const (
	egressProbeNoError egressProbeErrorStage = iota
	egressProbeFetchError
	egressProbeParseError
	egressProbeLocalResource
)

// NewProbeManager creates a new ProbeManager.
func NewProbeManager(cfg ProbeConfig) *ProbeManager {
	conc := cfg.Concurrency
	if conc <= 0 {
		conc = defaultProbeConcurrency
	}
	queueCap := cfg.QueueCapacity
	if queueCap <= 0 {
		queueCap = conc * 4
		if queueCap < defaultQueueCap {
			queueCap = defaultQueueCap
		}
	}

	probeCtx, cancelProbe := context.WithCancel(context.Background())
	return &ProbeManager{
		pool:                            cfg.Pool,
		stopCh:                          make(chan struct{}),
		fetcher:                         cfg.Fetcher,
		contextFetcher:                  cfg.ContextFetcher,
		entryContextFetcher:             cfg.EntryContextFetcher,
		probeCtx:                        probeCtx,
		cancelProbe:                     cancelProbe,
		workerCount:                     conc,
		taskQueue:                       newProbeTaskQueue(queueCap, queueCap, cfg.ChooseNormalWhenBoth),
		taskStates:                      xsync.NewMap[probeTaskKey, *probeTaskState](),
		maxEgressTestInterval:           cfg.MaxEgressTestInterval,
		maxLatencyTestInterval:          cfg.MaxLatencyTestInterval,
		maxAuthorityLatencyTestInterval: cfg.MaxAuthorityLatencyTestInterval,
		latencyTestURL:                  cfg.LatencyTestURL,
		latencyAuthorities:              cfg.LatencyAuthorities,
		onProbeEvent:                    cfg.OnProbeEvent,
		failureReporter:                 &probeFailureReporter{},
		periodicScheduler:               newPeriodicProbeScheduler(),
	}
}

// SetOnProbeEvent sets the probe event callback. Must be called before Start.
func (m *ProbeManager) SetOnProbeEvent(fn func(kind string)) {
	m.onProbeEvent = fn
}

// Start launches the background probe workers.
func (m *ProbeManager) Start() {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.runFailureReporter()
	}()

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		scanloop.Run(m.stopCh, scanloop.DefaultMinInterval, scanloop.DefaultJitterRange, m.scanEgress)
	}()

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		scanloop.Run(m.stopCh, scanloop.DefaultMinInterval, scanloop.DefaultJitterRange, m.scanLatency)
	}()

	for i := 0; i < m.workerCount; i++ {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			m.runProbeWorker()
		}()
	}
}

// runFailureReporter flushes accumulated probe failures on a fixed cadence.
func (m *ProbeManager) runFailureReporter() {
	ticker := time.NewTicker(probeFailureInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.flushFailureSummary()
		}
	}
}

// flushFailureSummary emits one bounded log record for the current window.
func (m *ProbeManager) flushFailureSummary() {
	snapshot := m.failureReporter.Drain()
	periodicQueueFullEgress := m.periodicQueueFullEgress.Swap(0)
	periodicQueueFullLatency := m.periodicQueueFullLatency.Swap(0)
	periodicDuplicateEgress := m.periodicDuplicateEgress.Swap(0)
	periodicDuplicateLatency := m.periodicDuplicateLatency.Swap(0)
	periodicQueueDroppedEgress := periodicQueueFullEgress + periodicDuplicateEgress
	periodicQueueDroppedLatency := periodicQueueFullLatency + periodicDuplicateLatency
	if snapshot.Empty() && periodicQueueDroppedEgress == 0 && periodicQueueDroppedLatency == 0 {
		return
	}
	egressFetch := snapshot.buckets[probeFailureEgressFetch]
	egressParse := snapshot.buckets[probeFailureEgressParse]
	latency := snapshot.buckets[probeFailureLatency]
	localResource := snapshot.buckets[probeFailureLocalResource]
	log.Printf(
		"[probe] failure summary interval=%s egress_fetch=%d egress_parse=%d latency=%d local_resource=%d "+
			"periodic_queue_dropped_egress=%d periodic_queue_dropped_latency=%d "+
			"periodic_queue_full_egress=%d periodic_queue_full_latency=%d "+
			"periodic_duplicate_egress=%d periodic_duplicate_latency=%d "+
			"egress_fetch_sample_node=%s egress_fetch_sample=%q "+
			"egress_parse_sample_node=%s egress_parse_sample=%q "+
			"latency_sample_node=%s latency_sample=%q "+
			"local_resource_sample_node=%s local_resource_sample=%q",
		probeFailureInterval,
		egressFetch.count,
		egressParse.count,
		latency.count,
		localResource.count,
		periodicQueueDroppedEgress,
		periodicQueueDroppedLatency,
		periodicQueueFullEgress,
		periodicQueueFullLatency,
		periodicDuplicateEgress,
		periodicDuplicateLatency,
		egressFetch.sampleNode,
		egressFetch.sampleError,
		egressParse.sampleNode,
		egressParse.sampleError,
		latency.sampleNode,
		latency.sampleError,
		localResource.sampleNode,
		localResource.sampleError,
	)
}

// Stop signals all probe workers to stop and waits for completion.
//
// Design note:
//   - In-flight worker tasks are drained before Stop returns.
//   - Pending queued tasks are dropped on stop.
//   - We intentionally do not reject post-stop triggers via extra manager-global
//     state; expected ownership is that callers stop upstream event sources first.
func (m *ProbeManager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
		if m.cancelProbe != nil {
			m.cancelProbe()
		}
		m.taskQueue.StopDropPending()
	})
	m.wg.Wait()
	m.flushFailureSummary()
}

func (m *ProbeManager) fetch(ctx context.Context, entry *node.NodeEntry, url string) ([]byte, time.Duration, error) {
	ctx = netutil.WithBackgroundDial(ctx)
	if m.entryContextFetcher != nil {
		return m.entryContextFetcher(ctx, entry, url)
	}
	if m.contextFetcher != nil {
		return m.contextFetcher(ctx, entry.Hash, url)
	}
	if m.fetcher != nil {
		return m.fetcher(entry.Hash, url)
	}
	return nil, 0, fmt.Errorf("no probe fetcher configured")
}

// TriggerImmediateEgressProbe enqueues an async egress probe for a node.
// Caller returns immediately.
func (m *ProbeManager) TriggerImmediateEgressProbe(hash node.Hash) {
	m.enqueueProbe(hash, probeTaskKindEgress, probePriorityNormal)
}

// TriggerImmediateLatencyProbe enqueues an async latency probe for a node.
// Caller returns immediately.
func (m *ProbeManager) TriggerImmediateLatencyProbe(hash node.Hash) {
	m.enqueueProbe(hash, probeTaskKindLatency, probePriorityNormal)
}

// EgressProbeResult holds the results of a synchronous egress probe.
type EgressProbeResult struct {
	EgressIP      string  `json:"egress_ip"`
	Region        string  `json:"region,omitempty"`
	LatencyEwmaMs float64 `json:"latency_ewma_ms"`
}

// ProbeEgressSync performs a blocking egress probe and returns the results.
// Used by API action endpoints that must return probe data synchronously.
func (m *ProbeManager) ProbeEgressSync(hash node.Hash) (*EgressProbeResult, error) {
	return m.probeEgressSync(m.probeContext(), hash)
}

func (m *ProbeManager) probeEgressSync(ctx context.Context, hash node.Hash) (*EgressProbeResult, error) {
	if m.fetcher == nil && m.contextFetcher == nil && m.entryContextFetcher == nil {
		return nil, fmt.Errorf("no probe fetcher configured")
	}
	select {
	case <-m.stopCh:
		return nil, fmt.Errorf("probe manager stopped")
	default:
	}

	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return nil, fmt.Errorf("node not found")
	}
	if entry.Outbound.Load() == nil {
		return nil, fmt.Errorf("node outbound not ready")
	}
	if !m.waitForProbeStartContext(ctx) {
		return nil, context.Canceled
	}
	retryLocal := false
	defer func() {
		m.refreshPeriodicNode(hash)
		if retryLocal {
			m.retryPeriodicProbe(hash, probeTaskKindEgress)
		}
	}()

	// Record synchronous probe attempts for metrics parity with async paths.
	if m.onProbeEvent != nil {
		m.onProbeEvent("egress")
	}

	ip, stage, err := m.performEgressProbeForEntry(ctx, entry)
	if err != nil {
		if stage == egressProbeLocalResource {
			retryLocal = true
			return nil, fmt.Errorf("egress probe deferred: %w", err)
		}
		if stage == egressProbeParseError {
			return nil, fmt.Errorf("parse egress IP: %w", err)
		}
		return nil, fmt.Errorf("egress probe failed: %w", err)
	}

	// Read back EWMA for cloudflare.com from the latency table.
	var ewmaMs float64
	if entry.LatencyTable != nil {
		if stats, ok := entry.LatencyTable.GetDomainStats(egressTraceDomain); ok {
			ewmaMs = float64(stats.Ewma) / float64(time.Millisecond)
		}
	}

	return &EgressProbeResult{
		EgressIP:      ip.String(),
		LatencyEwmaMs: ewmaMs,
	}, nil
}

// LatencyProbeResult holds the results of a synchronous latency probe.
type LatencyProbeResult struct {
	LatencyEwmaMs float64 `json:"latency_ewma_ms"`
}

// ProbeLatencySync performs a blocking latency probe and returns the results.
func (m *ProbeManager) ProbeLatencySync(hash node.Hash) (*LatencyProbeResult, error) {
	if m.fetcher == nil && m.contextFetcher == nil && m.entryContextFetcher == nil {
		return nil, fmt.Errorf("no probe fetcher configured")
	}
	select {
	case <-m.stopCh:
		return nil, fmt.Errorf("probe manager stopped")
	default:
	}

	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return nil, fmt.Errorf("node not found")
	}
	if entry.Outbound.Load() == nil {
		return nil, fmt.Errorf("node outbound not ready")
	}
	if !m.waitForProbeStart() {
		return nil, fmt.Errorf("probe manager stopped")
	}
	retryLocal := false
	defer func() {
		m.refreshPeriodicNode(hash)
		if retryLocal {
			m.retryPeriodicProbe(hash, probeTaskKindLatency)
		}
	}()

	testURL := m.currentLatencyTestURL()
	domain := netutil.ExtractDomain(testURL)

	// Record synchronous probe attempts for metrics parity with async paths.
	if m.onProbeEvent != nil {
		m.onProbeEvent("latency")
	}

	if err := m.performLatencyProbe(entry, testURL); err != nil {
		if netutil.IsLocalResourceExhausted(err) {
			retryLocal = true
			return nil, fmt.Errorf("latency probe deferred: %w", err)
		}
		return nil, fmt.Errorf("latency probe failed: %w", err)
	}

	// Read back EWMA.
	var ewmaMs float64
	if entry.LatencyTable != nil {
		if stats, ok := entry.LatencyTable.GetDomainStats(domain); ok {
			ewmaMs = float64(stats.Ewma) / float64(time.Millisecond)
		}
	}

	return &LatencyProbeResult{
		LatencyEwmaMs: ewmaMs,
	}, nil
}

func (m *ProbeManager) egressInterval() time.Duration {
	if m.maxEgressTestInterval != nil {
		return m.maxEgressTestInterval()
	}
	return 24 * time.Hour
}

func (m *ProbeManager) currentPeriodicConfig() periodicProbeConfig {
	config := periodicProbeConfig{
		egressInterval:    24 * time.Hour,
		latencyInterval:   time.Hour,
		authorityInterval: 3 * time.Hour,
	}
	if m.maxEgressTestInterval != nil {
		config.egressInterval = m.maxEgressTestInterval()
	}
	if m.maxLatencyTestInterval != nil {
		config.latencyInterval = m.maxLatencyTestInterval()
	}
	if m.maxAuthorityLatencyTestInterval != nil {
		config.authorityInterval = m.maxAuthorityLatencyTestInterval()
	}
	if m.latencyAuthorities != nil {
		config.authorities = m.latencyAuthorities()
	}
	return config
}

func (m *ProbeManager) refreshPeriodicNode(hash node.Hash) {
	if m.pool == nil || m.periodicScheduler == nil {
		return
	}
	entry, ok := m.pool.GetEntry(hash)
	s := m.periodicScheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasConfig {
		return
	}
	if !ok || entry == nil {
		s.removeNodeLocked(hash)
		return
	}
	state := s.nodes[hash]
	if state == nil {
		return
	}
	if state.entry != entry {
		s.removeNodeLocked(hash)
		state = s.newNodeLocked(hash, entry)
	}
	if entry.IsDisabledBySubscriptions(m.pool.MakeSubLookup()) {
		s.gateNodeLocked(state)
		return
	}
	force := state.gated
	state.gated = false
	s.updateNodeLocked(state, time.Now(), force)
}

func (m *ProbeManager) retryPeriodicProbe(hash node.Hash, kind probeTaskKind) {
	if m.pool == nil || m.periodicScheduler == nil {
		return
	}
	s := m.periodicScheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasConfig {
		return
	}
	state := s.nodes[hash]
	if state == nil {
		return
	}
	now := time.Now()
	if kind == probeTaskKindEgress {
		s.retryEgressLocked(state, now)
		return
	}
	s.retryLatencyLocked(state, now)
}

// scanEgress drains due egress entries from the indexed deadline heaps.
func (m *ProbeManager) scanEgress() {
	if m.pool == nil {
		return
	}
	now := time.Now()
	s := m.periodicScheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prepareLocked(m.pool, now, m.currentPeriodicConfig())
	s.promoteDueLocked(now)
	subLookup := m.pool.MakeSubLookup()
	queued := 0
	for queued < m.periodicBatchLimit() {
		select {
		case <-m.stopCh:
			return
		default:
		}
		recovery := s.egressReady[1]
		if s.firstRecoveryReady.Len() > 0 && (!m.egressBacklogNext || recovery.Len() == 0) {
			recovery = s.firstRecoveryReady
		}
		group, ready := 0, s.egressReady[0]
		if ready.Len() == 0 || (m.egressRecoveryNext && recovery.Len() > 0) {
			group, ready = 1, recovery
		}
		item := ready.pop()
		if item == nil {
			return
		}
		state := s.nodes[item.hash]
		if state == nil || state.egress != item {
			continue
		}
		entry, ok := m.pool.GetEntry(item.hash)
		if !ok || entry == nil {
			s.removeNodeLocked(item.hash)
			continue
		}
		if state.entry != entry {
			s.removeNodeLocked(item.hash)
			state = s.newNodeLocked(item.hash, entry)
			s.updateNodeLocked(state, now, true)
			s.promoteDueLocked(now)
			continue
		}
		s.updateNodeLocked(state, now, false)
		if item.queue != nil {
			s.promoteDueLocked(now)
			continue
		}
		if !state.outbound {
			continue
		}
		if entry.IsDisabledBySubscriptions(subLookup) {
			s.gateNodeLocked(state)
			continue
		}
		switch m.enqueuePeriodicProbe(item.hash, probeTaskKindEgress, probePriorityNormal) {
		case probeEnqueueAccepted:
			queued++
			m.egressRecoveryNext = group == 0
			if group == 1 {
				m.egressBacklogNext = ready == s.firstRecoveryReady
			}
		case probeEnqueueQueueFull:
			m.periodicQueueFullEgress.Add(1)
			s.moveLocked(state.egress, s.egressScheduled[group], now, state.lastEgress)
			return
		case probeEnqueueDuplicate:
			m.periodicDuplicateEgress.Add(1)
			s.retryEgressLocked(state, now)
		}
	}
}

// scanLatency drains due latency entries from the indexed deadline heap.
func (m *ProbeManager) scanLatency() {
	if m.pool == nil {
		return
	}
	now := time.Now()
	s := m.periodicScheduler
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prepareLocked(m.pool, now, m.currentPeriodicConfig())
	s.promoteDueLocked(now)
	subLookup := m.pool.MakeSubLookup()
	queued := 0
	for queued < m.periodicBatchLimit() && len(s.latencyReady.items) > 0 {
		select {
		case <-m.stopCh:
			return
		default:
		}
		item := s.latencyReady.pop()
		if item == nil {
			return
		}
		state := s.nodes[item.hash]
		if state == nil || state.latency != item {
			continue
		}
		entry, ok := m.pool.GetEntry(item.hash)
		if !ok || entry == nil {
			s.removeNodeLocked(item.hash)
			continue
		}
		if state.entry != entry {
			s.removeNodeLocked(item.hash)
			state = s.newNodeLocked(item.hash, entry)
			s.updateNodeLocked(state, now, true)
			s.promoteDueLocked(now)
			continue
		}
		s.updateNodeLocked(state, now, false)
		if item.queue != nil {
			s.promoteDueLocked(now)
			continue
		}
		if !state.outbound || state.circuitOpen {
			continue
		}
		if entry.IsDisabledBySubscriptions(subLookup) {
			s.gateNodeLocked(state)
			continue
		}
		switch m.enqueuePeriodicProbe(item.hash, probeTaskKindLatency, probePriorityNormal) {
		case probeEnqueueAccepted:
			queued++
		case probeEnqueueQueueFull:
			m.periodicQueueFullLatency.Add(1)
			s.moveLocked(state.latency, s.latencyScheduled, now, state.lastLatency)
			return
		case probeEnqueueDuplicate:
			m.periodicDuplicateLatency.Add(1)
			s.retryLatencyLocked(state, now)
		}
	}
}

// periodicBatchLimit keeps each scan bounded while allowing every worker to
// receive work. Task de-duplication and the per-priority queue cap remain the
// final safeguards when a scan finds a large due set.
func (m *ProbeManager) periodicBatchLimit() int {
	limit := m.workerCount
	if limit < 1 {
		return 1
	}
	return limit
}

func (m *ProbeManager) runProbeWorker() {
	for {
		task, ok := m.taskQueue.Dequeue()
		if !ok {
			return
		}
		if task.request != nil {
			result, err := m.probeEgressSync(task.request.ctx, task.key.hash)
			task.request.done <- egressProbeReply{result, err}
			continue
		}

		state, ok := m.markTaskRunning(task.key)
		if !ok {
			continue
		}

		localResource := m.executeTask(task)
		m.finishTask(task.key, state)
		m.refreshPeriodicNode(task.key.hash)
		if localResource {
			m.retryPeriodicProbe(task.key.hash, task.key.kind)
		}
	}
}

func (m *ProbeManager) executeTask(task probeTask) bool {
	entry, ok := m.pool.GetEntry(task.key.hash)
	if !ok || entry.Outbound.Load() == nil {
		return false
	}
	if entry.IsDisabledBySubscriptions(m.pool.MakeSubLookup()) {
		return false
	}
	if !m.waitForProbeStart() {
		return false
	}

	localResource := false
	switch task.key.kind {
	case probeTaskKindEgress:
		localResource = m.probeEgress(task.key.hash, entry)
	case probeTaskKindLatency:
		localResource = m.probeLatency(task.key.hash, entry, m.currentLatencyTestURL())
	}
	return localResource
}

// waitForProbeStart reserves the next probe start slot for async and sync
// probes alike. A shared limiter bounds connection establishment across all
// workers and immediate API-triggered probes.
func (m *ProbeManager) waitForProbeStart() bool {
	return m.waitForProbeStartContext(m.probeContext())
}

func (m *ProbeManager) waitForProbeStartContext(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	m.probeStartMu.Lock()
	startAt := time.Now()
	if m.nextProbeStart.After(startAt) {
		startAt = m.nextProbeStart
	}
	m.nextProbeStart = startAt.Add(probeStartInterval)
	delay := time.Until(startAt)
	m.probeStartMu.Unlock()

	if delay <= 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-m.stopCh:
		return false
	case <-timer.C:
		return true
	}
}

func (m *ProbeManager) enqueueProbe(hash node.Hash, kind probeTaskKind, priority probePriority) bool {
	return m.enqueueProbeWithFollowUp(hash, kind, priority, true) == probeEnqueueAccepted
}

func (m *ProbeManager) enqueuePeriodicProbe(hash node.Hash, kind probeTaskKind, priority probePriority) probeEnqueueOutcome {
	return m.enqueueProbeWithFollowUp(hash, kind, priority, false)
}

func (m *ProbeManager) enqueueProbeWithFollowUp(
	hash node.Hash,
	kind probeTaskKind,
	priority probePriority,
	followUpOnDuplicate bool,
) probeEnqueueOutcome {
	m.taskStateMu.Lock()
	defer m.taskStateMu.Unlock()

	key := probeTaskKey{hash: hash, kind: kind}
	state, _ := m.taskStates.LoadOrCompute(key, func() (*probeTaskState, bool) {
		return &probeTaskState{}, false
	})
	allowQueuedHighUpgrade := priority == probePriorityHigh

	for {
		flags := state.flags.Load()
		if flags&taskFlagRunning != 0 {
			if !followUpOnDuplicate {
				return probeEnqueueDuplicate
			}
			next := flags | taskFlagDirty
			if priority == probePriorityHigh {
				next |= taskFlagDirtyHigh
			}
			if state.flags.CompareAndSwap(flags, next) {
				return probeEnqueueDuplicate
			}
			continue
		}

		if flags&taskFlagQueued != 0 {
			if !followUpOnDuplicate {
				return probeEnqueueDuplicate
			}
			// If a normal-priority task is already queued, add a high-priority token
			// so the next dequeue can observe the upgraded urgency. The stale normal
			// token will later no-op when it reaches a worker.
			if allowQueuedHighUpgrade && flags&taskFlagQueuedHigh == 0 {
				next := flags | taskFlagQueuedHigh
				if !state.flags.CompareAndSwap(flags, next) {
					continue
				}
				if m.taskQueue.Enqueue(probeTask{key: key}, probePriorityHigh) {
					return probeEnqueueAccepted
				}
				for {
					current := state.flags.Load()
					revert := current &^ taskFlagQueuedHigh
					if state.flags.CompareAndSwap(current, revert) {
						break
					}
				}
				allowQueuedHighUpgrade = false
				continue
			}

			next := flags | taskFlagDirty
			if priority == probePriorityHigh {
				next |= taskFlagDirtyHigh
			}
			if state.flags.CompareAndSwap(flags, next) {
				return probeEnqueueDuplicate
			}
			continue
		}

		next := flags | taskFlagQueued
		if priority == probePriorityHigh {
			next |= taskFlagQueuedHigh
		} else {
			next &^= taskFlagQueuedHigh
		}
		if !state.flags.CompareAndSwap(flags, next) {
			continue
		}

		if m.taskQueue.Enqueue(probeTask{key: key}, priority) {
			return probeEnqueueAccepted
		}

		m.clearDroppedState(state)
		m.tryDeleteTaskStateLocked(key, state)
		return probeEnqueueQueueFull
	}
}

func (m *ProbeManager) markTaskRunning(key probeTaskKey) (*probeTaskState, bool) {
	m.taskStateMu.Lock()
	defer m.taskStateMu.Unlock()

	state, ok := m.taskStates.Load(key)
	if !ok {
		return nil, false
	}

	for {
		flags := state.flags.Load()
		if flags&taskFlagQueued == 0 {
			m.tryDeleteTaskStateLocked(key, state)
			return nil, false
		}
		next := (flags | taskFlagRunning) &^ (taskFlagQueued | taskFlagQueuedHigh)
		if state.flags.CompareAndSwap(flags, next) {
			return state, true
		}
	}
}

func (m *ProbeManager) finishTask(key probeTaskKey, state *probeTaskState) {
	m.taskStateMu.Lock()
	defer m.taskStateMu.Unlock()

	requeue := false
	requeuePriority := probePriorityNormal

	for {
		flags := state.flags.Load()
		next := flags &^ taskFlagRunning
		requeue = false

		if flags&taskFlagDirty != 0 {
			requeue = true
			next |= taskFlagQueued
			next &^= taskFlagDirty
			if flags&taskFlagDirtyHigh != 0 {
				next |= taskFlagQueuedHigh
				next &^= taskFlagDirtyHigh
				requeuePriority = probePriorityHigh
			} else {
				next &^= taskFlagQueuedHigh
				requeuePriority = probePriorityNormal
			}
		} else {
			next &^= (taskFlagDirty | taskFlagDirtyHigh | taskFlagQueuedHigh)
		}

		if state.flags.CompareAndSwap(flags, next) {
			break
		}
	}

	if requeue {
		if !m.taskQueue.Enqueue(probeTask{key: key}, requeuePriority) {
			m.clearDroppedState(state)
		}
	}

	m.tryDeleteTaskStateLocked(key, state)
}

func (m *ProbeManager) clearDroppedState(state *probeTaskState) {
	for {
		flags := state.flags.Load()
		next := flags &^ (taskFlagQueued | taskFlagQueuedHigh | taskFlagDirty | taskFlagDirtyHigh)
		if state.flags.CompareAndSwap(flags, next) {
			return
		}
	}
}

func (m *ProbeManager) tryDeleteTaskStateLocked(key probeTaskKey, state *probeTaskState) {
	m.taskStates.Compute(key, func(current *probeTaskState, loaded bool) (*probeTaskState, xsync.ComputeOp) {
		if !loaded || current != state {
			return current, xsync.CancelOp
		}
		if current.flags.Load() != 0 {
			return current, xsync.CancelOp
		}
		return nil, xsync.DeleteOp
	})
}

// isLatencyProbeDue checks whether a node needs a latency probe, based on
// last probe-attempt timestamps (not latency-table timestamps).
func (m *ProbeManager) isLatencyProbeDue(
	entry *node.NodeEntry,
	now time.Time,
	maxLatencyInterval, maxAuthorityInterval time.Duration,
	authorities []string,
	lookahead time.Duration,
) bool {
	lastAny := entry.LastLatencyProbeAttempt.Load()
	if lastAny == 0 {
		return true
	}
	anyDeadline := time.Unix(0, lastAny).Add(maxLatencyInterval).Add(-lookahead)
	if !now.Before(anyDeadline) {
		return true
	}

	if len(authorities) == 0 {
		return false
	}

	lastAuthority := entry.LastAuthorityLatencyProbeAttempt.Load()
	if lastAuthority == 0 {
		return true
	}
	authorityDeadline := time.Unix(0, lastAuthority).Add(maxAuthorityInterval).Add(-lookahead)
	return !now.Before(authorityDeadline)
}

// probeEgress performs a single egress probe against a node via Cloudflare trace.
// Writes back: RecordResult, RecordLatency (cloudflare.com), UpdateNodeEgressIP.
func (m *ProbeManager) probeEgress(hash node.Hash, entry *node.NodeEntry) bool {
	if m.fetcher == nil && m.contextFetcher == nil && m.entryContextFetcher == nil {
		return false
	}

	if entry.Outbound.Load() == nil {
		return false
	}

	// Always record the probe attempt (success or failure).
	if m.onProbeEvent != nil {
		m.onProbeEvent("egress")
	}

	_, stage, err := m.performEgressProbeForEntry(m.probeContext(), entry)
	if err != nil {
		if stage == egressProbeLocalResource {
			m.failureReporter.Record(probeFailureLocalResource, hash, err)
			return true
		}
		if stage == egressProbeParseError {
			m.failureReporter.Record(probeFailureEgressParse, hash, err)
			return false
		}
		m.failureReporter.Record(probeFailureEgressFetch, hash, err)
		return false
	}
	return false
}

// probeLatency performs a latency probe against a node using the configured test URL.
// Writes back: RecordResult, RecordLatency.
func (m *ProbeManager) probeLatency(hash node.Hash, entry *node.NodeEntry, testURL string) bool {
	if m.fetcher == nil && m.contextFetcher == nil && m.entryContextFetcher == nil {
		return false
	}

	if entry.Outbound.Load() == nil {
		return false
	}

	// Always record the probe attempt (success or failure).
	if m.onProbeEvent != nil {
		m.onProbeEvent("latency")
	}

	if err := m.performLatencyProbe(entry, testURL); err != nil {
		if netutil.IsLocalResourceExhausted(err) {
			m.failureReporter.Record(probeFailureLocalResource, hash, err)
			return true
		}
		m.failureReporter.Record(probeFailureLatency, hash, err)
		return false
	}
	return false
}

type observationError struct {
	result, stage string
	cause         error
}

func (e *observationError) Error() string { return e.stage + ": " + e.result }
func (e *observationError) Unwrap() error { return e.cause }

// ObservationFailure returns only controlled labels. Network errors may contain private addresses.
func ObservationFailure(err error) (result, stage string) {
	var e *observationError
	if errors.As(err, &e) {
		return e.result, e.stage
	}
	return "probe_error", "unknown"
}

func ObserveEgress(ctx context.Context, entry *node.NodeEntry, timeout time.Duration, round int) (netip.Addr, error) {
	ctx = netutil.WithBackgroundDial(ctx)
	// Check both trace hosts on fresh connections without increasing the probe budget.
	url := egressTraceURL
	if round == 2 {
		url = "https://www.cloudflare.com/cdn-cgi/trace"
	}
	return observeEgress(ctx, entry, timeout, url)
}

func observeEgress(ctx context.Context, entry *node.NodeEntry, timeout time.Duration, url string) (netip.Addr, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out := entry.Outbound.Load()
	if out == nil {
		return netip.Addr{}, &observationError{"source_changed", "outbound", nil}
	}
	var identity netip.Addr
	for _, forceHTTP1 := range []bool{true, false} {
		protocol := "alpn_"
		if forceHTTP1 {
			protocol = "http1_"
		}
		if entry.Outbound.Load() != out {
			return netip.Addr{}, &observationError{"source_changed", protocol + "outbound", nil}
		}
		var phase atomic.Value
		mark := func(stage string) { phase.Store(stage) }
		mark("start")
		requestCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			TLSHandshakeStart: func() { mark("tls") },
			GotConn:           func(httptrace.GotConnInfo) { mark("http") },
		})
		body, _, err := netutil.HTTPGetViaOutbound(requestCtx, *out, url, netutil.OutboundHTTPOptions{
			RequireStatusOK: true, MaxResponseBytes: 8192, ForceHTTP1: forceHTTP1, OnSetupStage: mark,
		})
		if err != nil {
			step := phase.Load().(string)
			var op *net.OpError
			if step == "dial" && errors.As(err, &op) && op.Op == "dial" && (op.Net == "tcp" || op.Net == "tcp4" || op.Net == "tcp6") {
				step = "tcp"
			}
			stage := protocol + step
			result := "fetch_error"
			var status *netutil.HTTPStatusError
			var networkErr net.Error
			switch {
			case netutil.IsLocalResourceExhausted(err):
				result = "local_resource"
			case errors.Is(err, context.Canceled):
				result = "canceled"
			case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkErr) && networkErr.Timeout():
				result = "timeout"
			case errors.As(err, &status):
				result = "http_status"
				stage += fmt.Sprintf("_%d", status.StatusCode)
			}
			return netip.Addr{}, &observationError{result, stage, err}
		}
		ip, _, err := ParseCloudflareTrace(body)
		if err != nil {
			return netip.Addr{}, &observationError{"parse_error", protocol + "parse", err}
		}
		ip = ip.Unmap()
		if identity.IsValid() && identity != ip {
			return netip.Addr{}, &observationError{"protocol_mismatch", "alpn_compare", nil}
		}
		identity = ip
	}
	if entry.Outbound.Load() != out {
		return netip.Addr{}, &observationError{"source_changed", "outbound", nil}
	}
	return identity, nil
}

func (m *ProbeManager) performEgressProbeContext(ctx context.Context, hash node.Hash) (netip.Addr, egressProbeErrorStage, error) {
	entry, ok := m.pool.GetEntry(hash)
	if !ok {
		return netip.Addr{}, egressProbeFetchError, fmt.Errorf("node not found")
	}
	return m.performEgressProbeForEntry(ctx, entry)
}

func (m *ProbeManager) performEgressProbeForEntry(ctx context.Context, entry *node.NodeEntry) (netip.Addr, egressProbeErrorStage, error) {
	if err := ctx.Err(); err != nil {
		return netip.Addr{}, egressProbeFetchError, err
	}
	// shortcut: outbound checks are optimistic; add a shared swap/write lock if in-place rebuilds become concurrent.
	outbound := entry.Outbound.Load()
	current, ok := m.pool.GetEntry(entry.Hash)
	if !ok || current != entry || outbound == nil {
		return netip.Addr{}, egressProbeFetchError, fmt.Errorf("node changed before probe")
	}
	recovery := entry.IsCircuitOpen() && entry.LastEgressUpdateAttempt.Load() > 0
	body, latency, err := m.fetch(ctx, entry, egressTraceURL)
	if err != nil && netutil.IsLocalResourceExhausted(err) {
		return netip.Addr{}, egressProbeLocalResource, err
	}
	// User cancellation/shutdown is not evidence of a broken node.
	if ctx.Err() != nil {
		return netip.Addr{}, egressProbeFetchError, ctx.Err()
	}
	current, ok = m.pool.GetEntry(entry.Hash)
	if !ok || current != entry || entry.Outbound.Load() != outbound {
		return netip.Addr{}, egressProbeFetchError, fmt.Errorf("node changed during probe")
	}
	if recovery {
		entry.RecoveryAttempts.Add(1)
	}
	if err != nil {
		m.pool.RecordResultForEntry(entry, outbound, false)
		m.pool.UpdateNodeEgressIPForEntry(entry, outbound, nil, nil)
		return netip.Addr{}, egressProbeFetchError, err
	}

	ip, loc, err := ParseCloudflareTrace(body)
	if err != nil {
		// An error page is not a successful egress check. Preserve the last
		// valid IP and do not change node health. The trace endpoint can reject
		// otherwise usable exits, so an invalid trace is a target-level failure.
		m.pool.UpdateNodeEgressIPForEntry(entry, outbound, nil, nil)
		return netip.Addr{}, egressProbeParseError, err
	}
	now := time.Now()
	if entry.GetEgressIP().IsValid() && entry.EgressFreshness(now, m.egressInterval()) != "fresh" {
		entry.LastEgressRecheckSuccess.Store(now.UnixNano())
	}
	m.pool.UpdateNodeEgressIPForEntry(entry, outbound, &ip, loc)
	m.pool.RecordResultForEntry(entry, outbound, true)
	if latency > 0 {
		m.pool.RecordLatencyForEntry(entry, outbound, egressTraceDomain, &latency)
	}
	current, ok = m.pool.GetEntry(entry.Hash)
	if !ok || current != entry || entry.Outbound.Load() != outbound {
		return netip.Addr{}, egressProbeFetchError, fmt.Errorf("node changed during probe")
	}
	if recovery {
		entry.RecoverySuccesses.Add(1)
	}
	return ip, egressProbeNoError, nil
}

func (m *ProbeManager) performLatencyProbe(entry *node.NodeEntry, testURL string) error {
	ctx := m.probeContext()
	if err := ctx.Err(); err != nil {
		return err
	}
	outbound := entry.Outbound.Load()
	current, ok := m.pool.GetEntry(entry.Hash)
	if !ok || current != entry || outbound == nil {
		return fmt.Errorf("node changed before probe")
	}
	domain := netutil.ExtractDomain(testURL)
	_, latency, err := m.fetch(ctx, entry, testURL)
	if err != nil && netutil.IsLocalResourceExhausted(err) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	current, ok = m.pool.GetEntry(entry.Hash)
	if !ok || current != entry || entry.Outbound.Load() != outbound {
		return fmt.Errorf("node changed during probe")
	}
	if err != nil {
		m.pool.RecordLatencyForEntry(entry, outbound, domain, nil)
		return err
	}

	m.pool.RecordLatencyForEntry(entry, outbound, domain, &latency)
	current, ok = m.pool.GetEntry(entry.Hash)
	if !ok || current != entry || entry.Outbound.Load() != outbound {
		return fmt.Errorf("node changed during probe")
	}
	return nil
}

func (m *ProbeManager) probeContext() context.Context {
	if m.probeCtx == nil {
		m.probeCtx, m.cancelProbe = context.WithCancel(context.Background())
	}
	return m.probeCtx
}

func (m *ProbeManager) currentLatencyTestURL() string {
	testURL := defaultLatencyTestURL
	if m.latencyTestURL != nil {
		testURL = m.latencyTestURL()
	}
	return testURL
}
