package probe

import (
	"container/heap"
	"slices"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/topology"
)

const (
	periodicLookahead       = 15 * time.Second
	periodicReconcilePeriod = time.Minute
	periodicRetryDelay      = 20 * time.Second
)

type periodicProbeConfig struct {
	egressInterval    time.Duration
	latencyInterval   time.Duration
	authorityInterval time.Duration
	authorities       []string
}

func (c periodicProbeConfig) equal(other periodicProbeConfig) bool {
	return c.egressInterval == other.egressInterval &&
		c.latencyInterval == other.latencyInterval &&
		c.authorityInterval == other.authorityInterval &&
		slices.Equal(c.authorities, other.authorities)
}

type periodicProbeItem struct {
	hash           node.Hash
	entry          *node.NodeEntry
	deadline       time.Time
	lastAttempt    int64
	recoveryCredit int64
	sequence       uint64
	index          int
	queue          *periodicProbeHeap
}

type periodicProbeHeap struct {
	items      []*periodicProbeItem
	byHash     map[node.Hash]*periodicProbeItem
	byDeadline bool
}

func newPeriodicProbeHeap(byDeadline bool) *periodicProbeHeap {
	return &periodicProbeHeap{byHash: make(map[node.Hash]*periodicProbeItem), byDeadline: byDeadline}
}

func (h periodicProbeHeap) Len() int { return len(h.items) }

func (h periodicProbeHeap) Less(i, j int) bool {
	a, b := h.items[i], h.items[j]
	if h.byDeadline && !a.deadline.Equal(b.deadline) {
		return a.deadline.Before(b.deadline)
	}
	if !h.byDeadline && a.lastAttempt-a.recoveryCredit != b.lastAttempt-b.recoveryCredit {
		return a.lastAttempt-a.recoveryCredit < b.lastAttempt-b.recoveryCredit
	}
	return a.sequence < b.sequence
}

func (h periodicProbeHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].index = i
	h.items[j].index = j
}

func (h *periodicProbeHeap) Push(value any) {
	item := value.(*periodicProbeItem)
	item.index = len(h.items)
	h.items = append(h.items, item)
}

func (h *periodicProbeHeap) Pop() any {
	last := len(h.items) - 1
	item := h.items[last]
	h.items[last] = nil
	h.items = h.items[:last]
	item.index = -1
	return item
}

func (h *periodicProbeHeap) add(item *periodicProbeItem, deadline time.Time, lastAttempt int64) {
	item.deadline = deadline
	item.lastAttempt = lastAttempt
	if current := h.byHash[item.hash]; current != nil {
		current.deadline = deadline
		current.lastAttempt = lastAttempt
		heap.Fix(h, current.index)
		return
	}
	h.byHash[item.hash] = item
	heap.Push(h, item)
	item.queue = h
}

func (h *periodicProbeHeap) pop() *periodicProbeItem {
	if len(h.items) == 0 {
		return nil
	}
	item := heap.Pop(h).(*periodicProbeItem)
	delete(h.byHash, item.hash)
	item.queue = nil
	return item
}

func (h *periodicProbeHeap) remove(hash node.Hash) {
	item := h.byHash[hash]
	if item == nil {
		return
	}
	delete(h.byHash, hash)
	heap.Remove(h, item.index)
	item.queue = nil
}

type periodicNodeSchedule struct {
	entry       *node.NodeEntry
	egress      *periodicProbeItem
	latency     *periodicProbeItem
	lastEgress  int64
	lastSuccess int64
	lastLatency int64
	lastAuth    int64
	circuitOpen bool
	outbound    bool
	loaded      bool
	gated       bool
	generation  uint64
}

type periodicProbeScheduler struct {
	mu sync.Mutex

	nodes         map[node.Hash]*periodicNodeSchedule
	generation    uint64
	sequence      uint64
	lastReconcile time.Time
	config        periodicProbeConfig
	hasConfig     bool

	egressScheduled    [2]*periodicProbeHeap
	egressReady        [2]*periodicProbeHeap
	firstRecoveryReady *periodicProbeHeap
	latencyScheduled   *periodicProbeHeap
	latencyReady       *periodicProbeHeap
}

func newPeriodicProbeScheduler() *periodicProbeScheduler {
	return &periodicProbeScheduler{
		nodes:              make(map[node.Hash]*periodicNodeSchedule),
		egressScheduled:    [2]*periodicProbeHeap{newPeriodicProbeHeap(true), newPeriodicProbeHeap(true)},
		egressReady:        [2]*periodicProbeHeap{newPeriodicProbeHeap(false), newPeriodicProbeHeap(false)},
		firstRecoveryReady: newPeriodicProbeHeap(false),
		latencyScheduled:   newPeriodicProbeHeap(true),
		latencyReady:       newPeriodicProbeHeap(false),
	}
}

func (s *periodicProbeScheduler) prepareLocked(pool *topology.GlobalNodePool, now time.Time, config periodicProbeConfig) {
	configChanged := !s.hasConfig || !s.config.equal(config)
	fullReconcile := s.lastReconcile.IsZero() || now.Sub(s.lastReconcile) >= periodicReconcilePeriod
	if !fullReconcile && !configChanged {
		return
	}
	if configChanged {
		config.authorities = slices.Clone(config.authorities)
		s.config = config
		s.hasConfig = true
	}

	if !fullReconcile {
		for _, state := range s.nodes {
			s.updateNodeLocked(state, now, true)
		}
		return
	}

	s.generation++
	generation := s.generation
	subLookup := pool.MakeSubLookup()
	pool.Range(func(hash node.Hash, entry *node.NodeEntry) bool {
		state := s.nodes[hash]
		if state == nil || state.entry != entry {
			if state != nil {
				s.removeNodeLocked(hash)
			}
			state = s.newNodeLocked(hash, entry)
		}
		state.generation = generation
		if state.gated {
			if entry.IsDisabledBySubscriptions(subLookup) {
				s.updateNodeLocked(state, now, false)
				return true
			}
			state.gated = false
			s.updateNodeLocked(state, now, true)
			return true
		}
		s.updateNodeLocked(state, now, configChanged)
		return true
	})
	for hash, state := range s.nodes {
		if state.generation != generation {
			s.removeNodeLocked(hash)
		}
	}
	s.lastReconcile = now
}

func (s *periodicProbeScheduler) newNodeLocked(hash node.Hash, entry *node.NodeEntry) *periodicNodeSchedule {
	s.sequence++
	state := &periodicNodeSchedule{
		entry:   entry,
		egress:  &periodicProbeItem{hash: hash, entry: entry, sequence: s.sequence, index: -1},
		latency: &periodicProbeItem{hash: hash, entry: entry, sequence: s.sequence, index: -1},
	}
	s.nodes[hash] = state
	return state
}

func (s *periodicProbeScheduler) removeNodeLocked(hash node.Hash) {
	state := s.nodes[hash]
	if state == nil {
		return
	}
	s.moveLocked(state.egress, nil, time.Time{}, state.lastEgress)
	s.moveLocked(state.latency, nil, time.Time{}, state.lastLatency)
	delete(s.nodes, hash)
}

func (s *periodicProbeScheduler) moveLocked(item *periodicProbeItem, destination *periodicProbeHeap, deadline time.Time, lastAttempt int64) {
	if item.queue != nil && item.queue != destination {
		item.queue.remove(item.hash)
	}
	if destination == nil {
		if item.queue != nil {
			item.queue.remove(item.hash)
		}
		item.deadline = deadline
		item.lastAttempt = lastAttempt
		return
	}
	destination.add(item, deadline, lastAttempt)
}

func (s *periodicProbeScheduler) updateNodeLocked(state *periodicNodeSchedule, now time.Time, force bool) {
	entry := state.entry
	lastEgress := entry.LastEgressUpdateAttempt.Load()
	lastSuccess := entry.LastEgressUpdate.Load()
	lastLatency := entry.LastLatencyProbeAttempt.Load()
	lastAuth := entry.LastAuthorityLatencyProbeAttempt.Load()
	circuitOpen := entry.IsCircuitOpen()
	outbound := entry.Outbound.Load() != nil
	changed := force || !state.loaded || lastEgress != state.lastEgress || lastSuccess != state.lastSuccess ||
		lastLatency != state.lastLatency || lastAuth != state.lastAuth ||
		circuitOpen != state.circuitOpen || outbound != state.outbound
	state.lastEgress = lastEgress
	state.lastSuccess = lastSuccess
	state.lastLatency = lastLatency
	state.lastAuth = lastAuth
	state.circuitOpen = circuitOpen
	state.outbound = outbound
	state.loaded = true
	if !changed {
		return
	}
	if state.gated || !outbound {
		s.moveLocked(state.egress, nil, time.Time{}, lastEgress)
		s.moveLocked(state.latency, nil, time.Time{}, lastLatency)
		return
	}

	egressGroup := 0
	deadline := egressDeadline(lastEgress, s.config.egressInterval)
	state.egress.recoveryCredit = 0
	if circuitOpen {
		egressGroup = 1
		interval := circuitRecoveryInterval
		if entry.SlowRecovery() {
			interval = 24 * time.Hour
		}
		deadline = egressDeadline(lastEgress, interval)
		// Bound the head start: stale nodes still overtake recently working peers.
		if lastEgress > 0 && lastSuccess > 0 && now.Sub(time.Unix(0, lastSuccess)) < 24*time.Hour {
			state.egress.recoveryCredit = int64(time.Hour)
		}
	} else if lastEgress > lastSuccess && entry.GetEgressIP().IsValid() {
		// A failed early refresh must not extend the lifetime of the last good sample.
		deadline = egressDeadline(lastEgress, min(s.config.egressInterval, 15*time.Minute))
		if due := egressDeadline(lastSuccess, s.config.egressInterval); due.After(deadline) {
			deadline = due
		}
	}
	s.moveLocked(state.egress, s.egressScheduled[egressGroup], deadline, lastEgress)

	if circuitOpen {
		s.moveLocked(state.latency, nil, time.Time{}, lastLatency)
		return
	}
	s.moveLocked(state.latency, s.latencyScheduled, latencyDeadline(lastLatency, lastAuth, s.config), lastLatency)
}

func egressDeadline(lastAttempt int64, interval time.Duration) time.Time {
	if lastAttempt == 0 {
		return time.Time{}
	}
	return time.Unix(0, lastAttempt).Add(interval).Add(-periodicLookahead)
}

func latencyDeadline(lastLatency, lastAuthority int64, config periodicProbeConfig) time.Time {
	if lastLatency == 0 {
		return time.Time{}
	}
	anyDeadline := time.Unix(0, lastLatency).Add(config.latencyInterval).Add(-periodicLookahead)
	if len(config.authorities) == 0 {
		return anyDeadline
	}
	if lastAuthority == 0 {
		return time.Time{}
	}
	authorityDeadline := time.Unix(0, lastAuthority).Add(config.authorityInterval).Add(-periodicLookahead)
	if authorityDeadline.Before(anyDeadline) {
		return authorityDeadline
	}
	return anyDeadline
}

func (s *periodicProbeScheduler) promoteDueLocked(now time.Time) {
	for group := range s.egressScheduled {
		for len(s.egressScheduled[group].items) > 0 && !s.egressScheduled[group].items[0].deadline.After(now) {
			item := s.egressScheduled[group].pop()
			ready := s.egressReady[group]
			if group == 1 && item.entry.LastEgressUpdate.Load() > 0 {
				// A failed probe opens the circuit just before writing its attempt time.
				opened := item.entry.CircuitOpenSince.Load()
				if opened > 0 && item.lastAttempt <= opened+int64(periodicLookahead) {
					ready = s.firstRecoveryReady
				}
			}
			s.moveLocked(item, ready, item.deadline, item.lastAttempt)
		}
	}
	for len(s.latencyScheduled.items) > 0 && !s.latencyScheduled.items[0].deadline.After(now) {
		item := s.latencyScheduled.pop()
		s.moveLocked(item, s.latencyReady, item.deadline, item.lastAttempt)
	}
}

func (s *periodicProbeScheduler) gateNodeLocked(state *periodicNodeSchedule) {
	state.gated = true
	s.moveLocked(state.egress, nil, time.Time{}, state.lastEgress)
	s.moveLocked(state.latency, nil, time.Time{}, state.lastLatency)
}

func (s *periodicProbeScheduler) retryEgressLocked(state *periodicNodeSchedule, now time.Time) {
	group := 0
	if state.circuitOpen {
		group = 1
	}
	s.moveLocked(state.egress, s.egressScheduled[group], now.Add(periodicRetryDelay), state.lastEgress)
}

func (s *periodicProbeScheduler) retryLatencyLocked(state *periodicNodeSchedule, now time.Time) {
	s.moveLocked(state.latency, s.latencyScheduled, now.Add(periodicRetryDelay), state.lastLatency)
}
