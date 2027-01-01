package routing

import (
	"crypto/sha256"
	"encoding/hex"
	"log"
	"math/rand/v2"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
)

const (
	targetEgressFailureWindow = 30 * time.Second
	targetEgressOpenDuration  = 2 * time.Minute
	targetEgressEntryTTL      = 10 * time.Minute
	targetEgressMaxEntries    = 16_384
)

type targetEgressCircuitKey struct {
	platformID   string
	egressIP     netip.Addr
	targetDomain string
}

type targetEgressCircuitState struct {
	failureCount      int
	windowStart       time.Time
	openUntil         time.Time
	preferOthersUntil time.Time
	repeatDelay       time.Duration
	lastAccess        time.Time
}

type failedLeaseEgress struct {
	egressIP  netip.Addr
	expiresAt time.Time
}

// TargetEgressStats is the current in-memory target-egress circuit snapshot.
type TargetEgressStats struct {
	NoReplyDeferrals                                uint64
	DeferredHandshakeNodes                          int
	CircuitOpens, CircuitResets, CircuitExpirations uint64
	FailoverCanceled                                uint64
	ShadowWindows                                   uint64
	ShadowHits                                      uint64
	ShadowNetOK                                     uint64
	ShadowNoIngress                                 uint64
	Open                                            int
	FailoverAttempts                                uint64
	FailoverSuccesses                               uint64
	FailoverFailures                                uint64
}

type noReplyKey struct {
	targetEgressCircuitKey
	hash node.Hash
}

type noReplyState struct {
	first, until time.Time
	score        int
}

type handshakeKey struct {
	platform string
	hash     node.Hash
}

// RecordHandshakeStatus temporarily prefers other nodes on new allocations.
// A failed WS upgrade implicates the tunnel endpoint, not its shared exit IP.
func (r *Router) RecordHandshakeStatus(route RouteResult, status int) {
	if r == nil || route.NodeHash == node.Zero || route.PlatformID == "" {
		return
	}
	// Only ws.StatusError reaches here, never a normal HTTP response.
	// Even a 200 is a failed upgrade: the endpoint must switch protocols.
	if status < 100 || status > 599 || status == 101 {
		return
	}
	delay := targetEgressOpenDuration
	if status == 429 {
		delay = targetEgressFailureWindow
	}
	t := r.targetEgress
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	key := handshakeKey{route.PlatformID, route.NodeHash}
	if now.Before(t.handshakes[key]) {
		return
	}
	if len(t.handshakes) >= t.maxEntries {
		t.cleanupLocked(now)
	}
	if len(t.handshakes) < t.maxEntries {
		t.handshakes[key] = now.Add(delay)
		t.hasDeferred.Store(true)
	}
}

func (t *targetEgressCircuitTracker) deferredNode(platform string, h node.Hash, ip netip.Addr, domain string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	until := t.handshakes[handshakeKey{platform, h}]
	k := targetEgressCircuitKey{platform, ip, domain}
	return now.Before(until) || t.entries[k].deferred(now) || now.Before(t.noReply[noReplyKey{k, h}].until)
}

// A single failure affects new allocations only, without opening the circuit.
func (s targetEgressCircuitState) deferred(now time.Time) bool {
	return now.Before(s.preferOthersUntil) || (s.failureCount > 0 && now.Before(s.windowStart.Add(targetEgressFailureWindow)))
}

func (t *targetEgressCircuitTracker) hasSuccess(platform, domain string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.successes[targetScope{platform, domain}]) != 0
}

// Look up just the candidates under consideration, even on a large shared target.
func (t *targetEgressCircuitTracker) recentSuccess(platform, domain string, ip netip.Addr, hash node.Hash) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	hit := t.successes[targetScope{platform, domain}][ip]
	return (hit.hash == node.Zero || hit.hash == hash) && t.now().Before(hit.until)
}

type targetSuccess struct {
	hash  node.Hash
	until time.Time
}

type targetScope struct {
	platform, domain string
}

type targetEgressCircuitTracker struct {
	successes                                       map[targetScope]map[netip.Addr]targetSuccess
	successCount                                    int
	nextSuccessPrune                                time.Time
	noReply                                         map[noReplyKey]noReplyState
	hasDeferred                                     atomic.Bool
	handshakes                                      map[handshakeKey]time.Time
	mu                                              sync.Mutex
	now                                             func() time.Time
	maxEntries                                      int
	entries                                         map[targetEgressCircuitKey]targetEgressCircuitState
	failedLeases                                    map[string]failedLeaseEgress
	circuitOpens, circuitResets, circuitExpirations uint64
	failoverAttempts                                uint64
	failoverSuccesses                               uint64
	failoverFailures                                uint64
	failoverCanceled                                uint64
	shadow                                          map[targetEgressCircuitKey]shadowFailures
	noReplyDeferrals                                uint64
	shadowWindows                                   uint64
	shadowHits                                      uint64
	shadowNetOK                                     uint64
	shadowNoIngress                                 uint64
	lastShadowPrune                                 time.Time
}

// newTargetEgressCircuitTracker creates a bounded process-local circuit tracker.
func newTargetEgressCircuitTracker(now func() time.Time, maxEntries int) *targetEgressCircuitTracker {
	if now == nil {
		now = time.Now
	}
	if maxEntries <= 0 {
		maxEntries = targetEgressMaxEntries
	}
	return &targetEgressCircuitTracker{
		now:          now,
		successes:    make(map[targetScope]map[netip.Addr]targetSuccess),
		maxEntries:   maxEntries,
		handshakes:   make(map[handshakeKey]time.Time),
		entries:      make(map[targetEgressCircuitKey]targetEgressCircuitState),
		failedLeases: make(map[string]failedLeaseEgress),
		noReply:      make(map[noReplyKey]noReplyState),
		shadow:       make(map[targetEgressCircuitKey]shadowFailures),
	}
}

// markFailedLeaseEgress remembers the failed sticky egress until the account is rerouted once.
func (t *targetEgressCircuitTracker) markFailedLeaseEgress(platformID, account string, egressIP netip.Addr) {
	if t == nil || platformID == "" || account == "" || !egressIP.IsValid() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.cleanupLocked(now)
	t.failedLeases[platformID+"\x00"+account] = failedLeaseEgress{
		egressIP:  egressIP,
		expiresAt: now.Add(targetEgressOpenDuration),
	}
	for len(t.failedLeases) > t.maxEntries {
		var oldestKey string
		var oldest time.Time

		for key, state := range t.failedLeases {
			if oldest.IsZero() || state.expiresAt.Before(oldest) {
				oldestKey = key
				oldest = state.expiresAt
			}
		}
		delete(t.failedLeases, oldestKey)
	}
}

// failedLeaseEgress returns the short-lived egress excluded for the account's next route.
func (t *targetEgressCircuitTracker) failedLeaseEgress(platformID, account string) (netip.Addr, bool) {
	if t == nil || platformID == "" || account == "" {
		return netip.Addr{}, false
	}
	key := platformID + "\x00" + account
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	state, ok := t.failedLeases[key]
	if !ok {
		return netip.Addr{}, false
	}
	if !now.Before(state.expiresAt) {
		delete(t.failedLeases, key)
		return netip.Addr{}, false
	}
	return state.egressIP, true
}

// clearFailedLeaseEgress clears the one-shot exclusion after a different egress is selected.
func (t *targetEgressCircuitTracker) clearFailedLeaseEgress(platformID, account string) {
	if t == nil || platformID == "" || account == "" {
		return
	}
	t.mu.Lock()
	delete(t.failedLeases, platformID+"\x00"+account)
	t.mu.Unlock()
}

// recordFailure records one target-specific transport failure and reports whether it opened the circuit.
func (t *targetEgressCircuitTracker) recordFailure(platformID string, egressIP netip.Addr, target, failureKind string) bool {
	if t == nil || platformID == "" || !egressIP.IsValid() {
		return false
	}
	now := t.now()
	key := targetEgressKey(platformID, egressIP, target)
	if key.targetDomain == "" {
		return false
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	t.cleanupLocked(now)
	state := t.entries[key]
	// In-flight attempts must not extend an active cooldown.
	if now.Before(state.openUntil) {
		return false
	}
	// Start the next failure window before a route lookup can expire it.
	if !state.openUntil.IsZero() {
		state.openUntil = time.Time{}
		state.failureCount = 0
		state.windowStart = time.Time{}
	}
	scope := targetScope{platformID, key.targetDomain}
	m := t.successes[scope]
	if _, ok := m[egressIP]; ok {
		delete(m, egressIP)
		t.successCount--
		if len(m) == 0 {
			delete(t.successes, scope)
		}
	}
	t.hasDeferred.Store(true)
	state.lastAccess = now
	if state.windowStart.IsZero() || now.Sub(state.windowStart) > targetEgressFailureWindow {
		state.windowStart = now
		state.failureCount = 1
	} else {
		state.failureCount++
	}
	opened := false
	if state.failureCount >= 2 {
		state.openUntil = now.Add(targetEgressOpenDuration)
		// Stagger re-entry after the hard deadline. Only new allocations with
		// alternatives wait longer; a successful transfer clears this history.
		if !state.preferOthersUntil.IsZero() {
			state.repeatDelay = min(state.repeatDelay+targetEgressOpenDuration, 3*targetEgressOpenDuration)
		}
		state.preferOthersUntil = state.openUntil.Add(state.repeatDelay + rand.N(targetEgressOpenDuration))
		state.failureCount = 0
		state.windowStart = time.Time{}
		opened = true
		t.circuitOpens++
		if SampleRouteLog(t.circuitOpens) {
			log.Printf(
				"target_egress_circuit action=open platform_hash=%s target_hash=%s egress_hash=%s seconds=%d failure_kind=%s",
				RouteLogHash(platformID),
				RouteLogHash(key.targetDomain),
				RouteLogHash(egressIP.String()),
				int(targetEgressOpenDuration.Seconds()),
				failureKind,
			)
		}
	}
	t.entries[key] = state
	t.enforceBoundLocked(now)
	return opened
}

// recordSuccess clears target-specific failures after a complete network transfer.
func (t *targetEgressCircuitTracker) recordSuccess(platformID string, egressIP netip.Addr, target string, hash node.Hash) {
	if t == nil || platformID == "" || !egressIP.IsValid() {
		return
	}
	key := targetEgressKey(platformID, egressIP, target)
	if key.targetDomain == "" {
		return
	}
	t.mu.Lock()
	now := t.now()
	state, existed := t.entries[key]
	// A successful transfer finishing during the cooldown predates the open.
	if existed && now.Before(state.openUntil) {
		t.mu.Unlock()
		return
	}
	delete(t.entries, key)
	// Success samples cannot evict a hard circuit. Expire from completion, not reads.
	if !now.Before(t.nextSuccessPrune) {
		t.nextSuccessPrune = now.Add(time.Minute)
		for scope, m := range t.successes {
			for ip, hit := range m {
				if !now.Before(hit.until) {
					delete(m, ip)
					t.successCount--
				}
			}
			if len(m) == 0 {
				delete(t.successes, scope)
			}
		}
	}
	scope := targetScope{platformID, key.targetDomain}
	m := t.successes[scope]
	_, known := m[egressIP]
	if known || t.successCount < t.maxEntries {
		if m == nil {
			m = make(map[netip.Addr]targetSuccess)
			t.successes[scope] = m
		}
		if !known {
			t.successCount++
		}
		m[egressIP] = targetSuccess{hash, now.Add(targetEgressOpenDuration)}
	}
	if existed {
		t.circuitResets++
	}
	resets := t.circuitResets
	t.mu.Unlock()
	if existed && SampleRouteLog(resets) {
		log.Printf(
			"target_egress_circuit action=reset platform_hash=%s target_hash=%s egress_hash=%s",
			RouteLogHash(platformID),
			RouteLogHash(key.targetDomain),
			RouteLogHash(egressIP.String()),
		)
	}
}

// All route paths receive the domain already normalized by routePlatform.
func (t *targetEgressCircuitTracker) isOpenDomain(platformID string, egressIP netip.Addr, domain string) bool {
	if t == nil || platformID == "" || !egressIP.IsValid() || domain == "" {
		return false
	}
	key := targetEgressCircuitKey{platformID: platformID, egressIP: egressIP, targetDomain: domain}
	t.mu.Lock()
	defer t.mu.Unlock()
	state, ok := t.entries[key]
	if !ok {
		return false
	}
	now := t.now()
	state.lastAccess = now
	if !state.openUntil.IsZero() && !now.Before(state.openUntil) {
		state.openUntil = time.Time{}
		state.failureCount = 0
		state.windowStart = time.Time{}
		t.entries[key] = state
		t.circuitExpirations++
		if SampleRouteLog(t.circuitExpirations) {
			log.Printf(
				"target_egress_circuit action=expire platform_hash=%s target_hash=%s egress_hash=%s",
				RouteLogHash(platformID),
				RouteLogHash(key.targetDomain),
				RouteLogHash(egressIP.String()),
			)
		}
		return false
	}
	t.entries[key] = state
	return !state.openUntil.IsZero()
}

// cleanup removes inactive circuit entries.
func (t *targetEgressCircuitTracker) cleanup() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.cleanupLocked(t.now())
	t.mu.Unlock()
}

// entryCount returns the number of retained circuit entries for tests and diagnostics.
func (t *targetEgressCircuitTracker) entryCount() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.entries)
}

// snapshot returns current open circuits and cumulative failover counters.
func (t *targetEgressCircuitTracker) snapshot() TargetEgressStats {
	if t == nil {
		return TargetEgressStats{}
	}
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cleanupLocked(now)
	t.pruneShadow(now)
	open := 0
	for _, state := range t.entries {
		if !state.openUntil.IsZero() && now.Before(state.openUntil) {
			open++
		}
	}
	return TargetEgressStats{
		NoReplyDeferrals:       t.noReplyDeferrals,
		DeferredHandshakeNodes: len(t.handshakes),
		Open:                   open,
		CircuitOpens:           t.circuitOpens, CircuitResets: t.circuitResets, CircuitExpirations: t.circuitExpirations,
		FailoverAttempts:  t.failoverAttempts,
		FailoverSuccesses: t.failoverSuccesses,
		FailoverFailures:  t.failoverFailures,
		FailoverCanceled:  t.failoverCanceled, ShadowWindows: t.shadowWindows, ShadowHits: t.shadowHits, ShadowNetOK: t.shadowNetOK, ShadowNoIngress: t.shadowNoIngress,
	}
}

// recordFailover updates cumulative CONNECT pre-commit failover counters.
func (t *targetEgressCircuitTracker) recordFailover(success *bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if success == nil {
		t.failoverAttempts++
	} else if *success {
		t.failoverSuccesses++
	} else {
		t.failoverFailures++
	}
}

func (t *targetEgressCircuitTracker) cleanupLocked(now time.Time) {
	for k, until := range t.handshakes {
		if !now.Before(until) {
			delete(t.handshakes, k)
		}
	}
	deferred := len(t.handshakes) != 0
	for k, v := range t.noReply {
		if now.Before(v.until) {
			deferred = true
		} else if !v.until.IsZero() || now.Sub(v.first) >= targetEgressEntryTTL {
			delete(t.noReply, k)
		}
	}
	for key, state := range t.entries {
		if state.deferred(now) {
			deferred = true
		}
		if now.Sub(state.lastAccess) > targetEgressEntryTTL {
			delete(t.entries, key)
		}
	}
	t.hasDeferred.Store(deferred)
	for key, state := range t.failedLeases {
		if !now.Before(state.expiresAt) {
			delete(t.failedLeases, key)
		}
	}
}

func (t *targetEgressCircuitTracker) enforceBoundLocked(now time.Time) {
	for len(t.entries) > t.maxEntries {
		var oldestKey targetEgressCircuitKey
		var oldest time.Time
		for key, state := range t.entries {
			// A new entry is always a first failure, so there is a soft victim.
			if now.Before(state.openUntil) {
				continue
			}
			if oldest.IsZero() || state.lastAccess.Before(oldest) {
				oldestKey = key
				oldest = state.lastAccess
			}
		}
		delete(t.entries, oldestKey)
	}
}

func targetEgressKey(platformID string, egressIP netip.Addr, target string) targetEgressCircuitKey {
	return targetEgressCircuitKey{
		platformID:   platformID,
		egressIP:     egressIP,
		targetDomain: netutil.ExtractDomain(target),
	}
}

// SampleRouteLog keeps related messages for the same decision together.
func SampleRouteLog(sequence uint64) bool { return sequence <= 4 || sequence%64 == 0 }

func RouteLogHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:6])
}

// Shadow observations never participate in hasOpen/isOpen, lease eviction or routing.
type shadowFailures struct {
	first, until time.Time
	count        int
}

func (t *targetEgressCircuitTracker) pruneShadow(now time.Time) {
	t.lastShadowPrune = now
	for key, v := range t.shadow {
		if now.Sub(v.first) > targetEgressEntryTTL && !now.Before(v.until) {
			delete(t.shadow, key)
		}
	}
}

// Pin the decision when the route is selected, even if this CONNECT outlives the window.
type ConnectObservation struct {
	hash    node.Hash
	tracker *targetEgressCircuitTracker
	key     targetEgressCircuitKey
	hit     bool
}

func (r *Router) BeginConnectObservation(route RouteResult, target string, started time.Time) ConnectObservation {
	if r == nil || r.targetEgress == nil || route.PlatformID == "" || !route.EgressIP.IsValid() {
		return ConnectObservation{}
	}
	k := targetEgressKey(route.PlatformID, route.EgressIP.Unmap(), target)
	if k.targetDomain == "" {
		return ConnectObservation{}
	}
	t := r.targetEgress
	t.mu.Lock()
	until := t.shadow[k].until
	t.mu.Unlock()
	return ConnectObservation{tracker: t, key: k, hash: route.NodeHash, hit: !until.IsZero() && !started.Before(until.Add(-targetEgressOpenDuration)) && started.Before(until)}
}

func (o ConnectObservation) Finish(netOK, both, noIngress bool) {
	t, k := o.tracker, o.key
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if o.hit {
		t.shadowHits++
		if netOK {
			t.shadowNetOK++
		}
		if noIngress {
			t.shadowNoIngress++
		}
	}
	now := t.now()
	if o.hash != node.Zero && (noIngress || (netOK && both)) {
		t.observeReply(noReplyKey{k, o.hash}, now, noIngress)
	}
	v, ok := t.shadow[k]
	if ok && !v.until.IsZero() {
		if now.Before(v.until) {
			return
		}
		delete(t.shadow, k)
		ok = false
	}
	if both {
		delete(t.shadow, k)
		return
	}
	if !noIngress {
		return
	}
	if !ok || now.Sub(v.first) > targetEgressEntryTTL {
		if !ok && len(t.shadow) >= t.maxEntries {
			if now.Sub(t.lastShadowPrune) < time.Minute {
				return
			}
			t.pruneShadow(now)
			if len(t.shadow) >= t.maxEntries {
				return
			}
		}
		v = shadowFailures{first: now}
	}
	v.count++
	if v.count == 5 {
		v.until = now.Add(targetEgressOpenDuration)
		t.shadowWindows++
	}
	t.shadow[k] = v
}

func (r *Router) RecordFailoverCanceled() {
	if r == nil || r.targetEgress == nil {
		return
	}
	t := r.targetEgress
	t.mu.Lock()
	t.failoverCanceled++
	t.mu.Unlock()
}

// Only new allocations prefer another path. A shared exit may have healthy peers.
func (t *targetEgressCircuitTracker) observeReply(k noReplyKey, now time.Time, miss bool) {
	v, ok := t.noReply[k]
	if !v.until.IsZero() && !now.Before(v.until) {
		v = noReplyState{}
	}
	if miss && now.Before(v.until) {
		// Do not extend the cooldown on an in-flight miss.
		v.score = 2
		t.noReply[k] = v
		return
	}
	if !miss {
		if v.score <= 1 {
			delete(t.noReply, k)
		} else {
			v.score--
			t.noReply[k] = v
		}
		return
	}
	if !ok && len(t.noReply) >= t.maxEntries {
		return
	}
	if v.first.IsZero() || now.Sub(v.first) >= targetEgressEntryTTL {
		v = noReplyState{first: now}
	}
	v.score++
	if v.score >= 3 {
		v.until = now.Add(targetEgressOpenDuration)
		v.score = 2
		t.noReplyDeferrals++
		t.hasDeferred.Store(true)
	}
	t.noReply[k] = v
}
