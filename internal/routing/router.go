package routing

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net/netip"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sagernet/sing-box/adapter"
)

var (
	ErrPlatformNotFound = errors.New("platform not found")
	errPlatformChanged  = errors.New("platform replaced during allocation")
)

type PoolAccessor interface {
	GetEntry(hash node.Hash) (*node.NodeEntry, bool)
	GetPlatform(id string) (*platform.Platform, bool)
	GetPlatformByName(name string) (*platform.Platform, bool)
	RangePlatforms(fn func(*platform.Platform) bool)
}

// Router handles route selection and lease management.
type Router struct {
	pool            PoolAccessor
	states          *xsync.Map[string, *PlatformRoutingState]
	targetEgress    *targetEgressCircuitTracker
	dialShadow      *dialShadowTracker
	authorities     func() []string
	p2cWindow       func() time.Duration
	onLeaseEvent    LeaseEventFunc
	nodeTagResolver func(node.Hash) string
	maxStickyLeases int
}

// A caller that generates a fresh account ID for every request should not be
// able to grow one sticky-lease map without bound. Once this many distinct
// accounts are active for a platform, new accounts fall back to random routing
// until old leases expire or are reused.
const defaultMaxStickyLeasesPerPlatform = 8192

type RouterConfig struct {
	Pool        PoolAccessor
	Authorities func() []string
	P2CWindow   func() time.Duration
	// MaxStickyLeasesPerPlatform bounds distinct sticky accounts. A non-positive
	// value uses the production default.
	MaxStickyLeasesPerPlatform int
	// OnLeaseEvent is called synchronously; handlers must stay lightweight.
	OnLeaseEvent LeaseEventFunc
	// NodeTagResolver resolves a node hash to its display tag ("<Sub>/<Tag>").
	// If nil, NodeTag will be empty.
	NodeTagResolver func(node.Hash) string
}

func NewRouter(cfg RouterConfig) *Router {
	maxStickyLeases := cfg.MaxStickyLeasesPerPlatform
	if maxStickyLeases <= 0 {
		maxStickyLeases = defaultMaxStickyLeasesPerPlatform
	}
	return &Router{
		pool:            cfg.Pool,
		states:          xsync.NewMap[string, *PlatformRoutingState](),
		targetEgress:    newTargetEgressCircuitTracker(time.Now, targetEgressMaxEntries),
		dialShadow:      newDialShadowTracker(time.Now, targetEgressMaxEntries),
		authorities:     cfg.Authorities,
		p2cWindow:       cfg.P2CWindow,
		onLeaseEvent:    cfg.OnLeaseEvent,
		nodeTagResolver: cfg.NodeTagResolver,
		maxStickyLeases: maxStickyLeases,
	}
}

type RouteResult struct {
	PlatformID        string
	PlatformName      string
	NodeHash          node.Hash
	EgressIP          netip.Addr
	NodeTag           string // display tag: "<Subscription>/<Tag>" (DESIGN.md §601)
	LeaseCreated      bool
	SelectionLoad     int64
	SelectionMeasured bool
	SelectionFallback string
	entry             *node.NodeEntry
	outbound          *adapter.Outbound
	leaseCreatedAtNs  int64
}

// SelectedEntry is the node instance captured when this route was selected.
func (r RouteResult) SelectedEntry() *node.NodeEntry { return r.entry }

// SelectedOutbound is the owner admitted with the route, not a later node lookup.
func (r RouteResult) SelectedOutbound() *adapter.Outbound { return r.outbound }

const livePickAttempts = 2 // first pick + one retry

type leaseInvalidationReason int

const (
	leaseInvalidationNone leaseInvalidationReason = iota
	leaseInvalidationExpire
	leaseInvalidationRemove
)

func (r *Router) RouteRequest(platName, account, target string) (RouteResult, error) {
	return r.routeRequest(platName, account, target, routeOptions{})
}

// RouteRequestExcluding selects a route while excluding egress IPs already failed by this request.
func (r *Router) RouteRequestExcluding(
	platName, account, target string,
	excludedEgressIPs map[netip.Addr]struct{},
) (RouteResult, error) {
	return r.routeRequest(platName, account, target, routeOptions{excluded: excludedEgressIPs})
}

func (r *Router) routeRequest(platName, account, target string, opts routeOptions) (RouteResult, error) {
	for range livePickAttempts {
		plat, err := r.resolvePlatform(platName)
		if err != nil {
			return RouteResult{}, err
		}
		result, err := r.routePlatform(plat, account, target, opts)
		if err != errPlatformChanged {
			return result, err
		}
	}
	return RouteResult{}, ErrNoAvailableNodes
}

func (r *Router) routePlatform(plat *platform.Platform, account, target string, opts routeOptions) (RouteResult, error) {
	var err error
	targetDomain := netutil.ExtractDomain(target)
	state := r.ensurePlatformState(plat.ID)
	failedEgress, hasFailedEgress := r.targetEgress.failedLeaseEgress(plat.ID, account)
	if hasFailedEgress {
		excluded := make(map[netip.Addr]struct{}, len(opts.excluded)+1)
		maps.Copy(excluded, opts.excluded)
		excluded[failedEgress] = struct{}{}
		opts.excluded = excluded
	}
	var result RouteResult
	if account == "" || r.shouldBypassNewStickyLease(state, account) {
		if opts.ttl > 0 {
			return RouteResult{}, ErrNoAvailableNodes
		}
		result, err = r.allocate(plat, state, targetDomain, opts, false)
	} else {
		result, err = r.routeSticky(
			plat,
			state,
			account,
			targetDomain,
			time.Now(),
			opts,
		)
	}
	if err != nil {
		return RouteResult{}, err
	}
	if !r.validEgressRoute(plat, result, targetDomain) {
		r.DiscardRouteLease(withPlatformContext(plat, result), account, target, opts.excluded)
		// An IP picker may already have reserved active load. Undo it before repicking.
		if opts.use != nil && opts.use.stats != nil {
			opts.use.stats.changeActive(opts.use.ip, -1)
			opts.use.stats = nil
		}
		return RouteResult{}, errPlatformChanged
	}
	if hasFailedEgress && result.EgressIP != failedEgress {
		r.targetEgress.clearFailedLeaseEgress(plat.ID, account)
	}
	if opts.use != nil && opts.use.stats == nil {
		state.IPLoadStats.changeActive(result.EgressIP, 1)
		opts.use.stats, opts.use.ip = state.IPLoadStats, result.EgressIP
	}
	result = withPlatformContext(plat, result)
	if r.nodeTagResolver != nil {
		result.NodeTag = r.nodeTagResolver(result.NodeHash)
	}
	return result, nil
}

func (r *Router) shouldBypassNewStickyLease(state *PlatformRoutingState, account string) bool {
	if r == nil || state == nil || account == "" || r.maxStickyLeases <= 0 {
		return false
	}
	if _, exists := state.Leases.GetLease(account); exists {
		return false
	}
	return state.Leases.Size() >= r.maxStickyLeases
}

func withPlatformContext(plat *platform.Platform, res RouteResult) RouteResult {
	res.PlatformID = plat.ID
	res.PlatformName = plat.Name
	return res
}

func (r *Router) resolvePlatform(platName string) (*platform.Platform, error) {
	if platName == "" {
		if p, ok := r.pool.GetPlatform(platform.DefaultPlatformID); ok {
			return p, nil
		}
		return nil, ErrPlatformNotFound
	}
	p, ok := r.pool.GetPlatformByName(platName)
	if !ok {
		return nil, ErrPlatformNotFound
	}
	return p, nil
}

func (r *Router) RequiresClassifiedEgress(name string) bool {
	if r == nil || r.pool == nil || name == "" {
		return false
	}
	plat, err := r.resolvePlatform(name)
	return err == nil && plat.EgressFilter.Active()
}

func (r *Router) validEgressRoute(plat *platform.Platform, route RouteResult, domain string) bool {
	entry, ok := r.pool.GetEntry(route.NodeHash)
	return ok && entry == route.entry && route.outbound != nil && entry.Outbound.Load() == route.outbound &&
		entry.IsHealthy() && entry.GetEgressIP() == route.EgressIP && plat.View().Contains(route.NodeHash) &&
		(route.leaseCreatedAtNs == 0 || !entry.EgressDrifted()) &&
		plat.AllowsEgress(entry, route.EgressIP) && !r.targetEgress.isOpenDomain(plat.ID, route.EgressIP, domain) &&
		entry.Outbound.Load() == route.outbound && entry.GetEgressIP() == route.EgressIP
}

func (r *Router) IsRouteUsable(route RouteResult, target string) bool {
	plat, ok := r.pool.GetPlatform(route.PlatformID)
	return ok && r.validEgressRoute(plat, route, netutil.ExtractDomain(target))
}

func (r *Router) ensurePlatformState(platformID string) *PlatformRoutingState {
	state, _ := r.states.LoadOrCompute(platformID, func() (*PlatformRoutingState, bool) {
		return NewPlatformRoutingState(), false
	})
	return state
}

func (r *Router) allocate(plat *platform.Platform, state *PlatformRoutingState, target string, opts routeOptions, sticky bool) (RouteResult, error) {
	// Prefer a verified pair before a retry can pin a working but unverified path.
	if view := plat.VerifiedView(); sticky && view != nil {
		eligible := func(e *node.NodeEntry) bool {
			ip := e.GetEgressIP()
			return platform.VerifiedEgress(e, ip, time.Now()) && plat.View().Contains(e.Hash) &&
				!r.targetEgress.deferredNode(plat.ID, e.Hash, ip, target) && r.randomEligible(plat, e, target, opts, true)
		}
		if h, e := r.idlePair(view, state.IPLoadStats, eligible); e != nil {
			route := RouteResult{NodeHash: h, EgressIP: e.GetEgressIP(), LeaseCreated: true, entry: e, outbound: e.Outbound.Load()}
			if eligible(e) && e.GetEgressIP() == route.EgressIP && e.Outbound.Load() == route.outbound {
				return route, nil
			}
		}
	}
	// Retry within the same policy, keeping verification and hard exclusions intact.
	if len(opts.excluded) > 0 && r.targetEgress.hasSuccess(plat.ID, target) {
		opts.skip = func(h node.Hash, ip netip.Addr) bool {
			return !r.targetEgress.recentSuccess(plat.ID, target, ip, h) || r.targetEgress.deferredNode(plat.ID, h, ip, target)
		}
		result, err := r.pick(plat, state, target, opts, sticky)
		if !errors.Is(err, ErrNoAvailableNodes) {
			return result, err
		}
		opts.skip = nil
	}
	if !r.targetEgress.hasDeferred.Load() {
		return r.pick(plat, state, target, opts, sticky)
	}
	var skipped bool
	opts.skip = func(h node.Hash, ip netip.Addr) bool {
		if r.targetEgress.deferredNode(plat.ID, h, ip, target) {
			skipped = true
			return true
		}
		return false
	}
	result, err := r.pick(plat, state, target, opts, sticky)
	if skipped && errors.Is(err, ErrNoAvailableNodes) {
		// Soft preference only. Retry once with every hard exclusion intact.
		opts.skip = nil
		result, err = r.pick(plat, state, target, opts, sticky)
		result.SelectionFallback = "soft_deferred"
		return result, err
	}
	return result, err
}

func (r *Router) pick(plat *platform.Platform, state *PlatformRoutingState, target string, opts routeOptions, sticky bool) (RouteResult, error) {
	if plat.AllocationPolicy.ByIP() {
		return r.allocateIP(plat, state.IPLoadStats, target, opts, sticky)
	}
	h, entry, err := r.selectLiveRandomRoute(plat, state.IPLoadStats, target, opts, sticky)
	if err != nil {
		return RouteResult{}, err
	}
	ip := entry.GetEgressIP()
	return RouteResult{NodeHash: h, EgressIP: ip, LeaseCreated: sticky, entry: entry, outbound: entry.Outbound.Load()}, nil
}

func (r *Router) routeSticky(
	plat *platform.Platform,
	state *PlatformRoutingState,
	account string,
	targetDomain string,
	now time.Time,
	opts routeOptions,
) (RouteResult, error) {
	nowNs := now.UnixNano()
	var result RouteResult
	var routeErr error

	_, _ = state.Leases.leases.Compute(account, func(current Lease, loaded bool) (Lease, xsync.ComputeOp) {
		newLease, op, routeResult, err := r.decideStickyLease(
			plat,
			state,
			account,
			targetDomain,
			now,
			nowNs,
			current,
			loaded,
			opts,
		)
		if err != nil {
			routeErr = err
			return newLease, op
		}
		result = routeResult
		return newLease, op
	})

	return result, routeErr
}

func (r *Router) decideStickyLease(
	plat *platform.Platform,
	state *PlatformRoutingState,
	account string,
	targetDomain string,
	now time.Time,
	nowNs int64,
	current Lease,
	loaded bool,
	opts routeOptions,
) (Lease, xsync.ComputeOp, RouteResult, error) {
	hadPreviousLease := loaded
	invalidation := leaseInvalidationNone

	if loaded && current.IsExpired(now) {
		invalidation = leaseInvalidationExpire
		loaded = false
	}

	if loaded {
		if r.pendingLeaseVerification(plat, current, targetDomain, now, opts) {
			// Validation is process-local; keep the durable lease dormant, not usable.
			return current, xsync.CancelOp, RouteResult{}, ErrNoAvailableNodes
		}
		if newLease, hitResult, ok := r.tryLeaseHit(
			plat,
			account,
			current,
			targetDomain,
			nowNs,
			opts.excluded,
		); ok {
			return newLease, xsync.UpdateOp, hitResult, nil
		}
		_, explicitlyExcluded := opts.excluded[current.EgressIP]
		if !explicitlyExcluded && !r.targetEgress.isOpenDomain(plat.ID, current.EgressIP, targetDomain) {
			if newLease, rotatedResult, ok := r.tryLeaseSameIPRotation(plat, account, current, targetDomain, nowNs); ok {
				return newLease, xsync.UpdateOp, rotatedResult, nil
			}
		}
		invalidation = leaseInvalidationRemove
	}

	return r.createOrAbortStickyLease(
		plat,
		state,
		account,
		targetDomain,
		now,
		nowNs,
		current,
		hadPreviousLease,
		invalidation,
		opts,
	)
}

func (r *Router) pendingLeaseVerification(plat *platform.Platform, lease Lease, target string, now time.Time, opts routeOptions) bool {
	if (!plat.AllocationPolicy.ByIP() && !plat.EgressFilter.Active()) || !lease.EgressIP.IsValid() {
		return false
	}
	if _, excluded := opts.excluded[lease.EgressIP]; excluded || r.targetEgress.isOpenDomain(plat.ID, lease.EgressIP, target) {
		return false
	}
	entry, ok := r.pool.GetEntry(lease.NodeHash)
	if !ok || !entry.IsHealthy() || entry.GetEgressIP() != lease.EgressIP {
		return false
	}
	labels, ok := r.pool.(interface {
		IsNodeDisabled(node.Hash) bool
		MakeSubLookup() node.SubLookupFunc
		MatchesPlatformLabels(*platform.Platform, *node.NodeEntry, node.SubLookupFunc) bool
	})
	// A dormant lease still needs subscription/label eligibility, independent of the verified view.
	if !ok || labels.IsNodeDisabled(lease.NodeHash) || !labels.MatchesPlatformLabels(plat, entry, labels.MakeSubLookup()) {
		return false
	}
	verification := entry.EgressVerification()
	return verification.Outbound != entry.Outbound.Load() || verification.CheckedAt.IsZero() ||
		(verification.IP == lease.EgressIP && verification.Stable && !now.Before(verification.CheckedAt.Add(platform.EgressVerificationTTL)))
}

func (r *Router) createOrAbortStickyLease(
	plat *platform.Platform,
	state *PlatformRoutingState,
	account string,
	targetDomain string,
	now time.Time,
	nowNs int64,
	previous Lease,
	hadPreviousLease bool,
	invalidation leaseInvalidationReason,
	opts routeOptions,
) (Lease, xsync.ComputeOp, RouteResult, error) {
	// The IP-first picker commits load with the choice. Legacy P2C must
	// continue to score the prior lease until after its replacement is picked.
	if plat.AllocationPolicy.ByIP() {
		r.cleanupPreviousLease(state, previous, hadPreviousLease, invalidation, plat.ID, account)
	}
	newLease, createdResult, err := r.createLease(
		plat,
		state,
		targetDomain,
		now,
		nowNs,
		opts,
	)
	if !plat.AllocationPolicy.ByIP() {
		r.cleanupPreviousLease(state, previous, hadPreviousLease, invalidation, plat.ID, account)
		if err == nil {
			state.IPLoadStats.Inc(newLease.EgressIP)
		}
	}
	if err != nil || !createdResult.LeaseCreated {
		lease, op := abortLeaseCreate(previous, hadPreviousLease)
		return lease, op, createdResult, err
	}

	r.emitLeaseEvent(LeaseEvent{
		Type:       LeaseCreate,
		PlatformID: plat.ID,
		Account:    account,
		NodeHash:   newLease.NodeHash,
		EgressIP:   newLease.EgressIP,
	})
	return newLease, xsync.UpdateOp, createdResult, nil
}

func (r *Router) tryLeaseHit(
	plat *platform.Platform,
	account string,
	current Lease,
	targetDomain string,
	nowNs int64,
	excludedEgressIPs map[netip.Addr]struct{},
) (Lease, RouteResult, bool) {
	if _, excluded := excludedEgressIPs[current.EgressIP]; excluded {
		return Lease{}, RouteResult{}, false
	}
	if r.targetEgress.isOpenDomain(plat.ID, current.EgressIP, targetDomain) {
		return Lease{}, RouteResult{}, false
	}
	entry, ok := r.pool.GetEntry(current.NodeHash)
	if !ok || !entry.IsHealthy() || !plat.View().Contains(current.NodeHash) || entry.GetEgressIP() != current.EgressIP ||
		entry.EgressDrifted() || !plat.AllowsEgress(entry, current.EgressIP) {
		return Lease{}, RouteResult{}, false
	}

	newLease := current
	newLease.LastAccessedNs = nowNs
	r.emitLeaseEvent(LeaseEvent{
		Type:       LeaseTouch,
		PlatformID: plat.ID,
		Account:    account,
		NodeHash:   current.NodeHash,
		EgressIP:   current.EgressIP,
	})
	return newLease, RouteResult{
		NodeHash:         current.NodeHash,
		EgressIP:         current.EgressIP,
		LeaseCreated:     false,
		entry:            entry,
		outbound:         entry.Outbound.Load(),
		leaseCreatedAtNs: current.CreatedAtNs,
	}, true
}

func (r *Router) tryLeaseSameIPRotation(
	plat *platform.Platform,
	account string,
	current Lease,
	targetDomain string,
	nowNs int64,
) (Lease, RouteResult, bool) {
	bestHash, entry, ok := chooseSameIPRotationCandidate(
		plat,
		r.pool,
		current.EgressIP,
		targetDomain,
		r.authorities(),
		r.p2cWindow(),
	)
	if !ok {
		return Lease{}, RouteResult{}, false
	}

	newLease := current
	newLease.NodeHash = bestHash
	newLease.LastAccessedNs = nowNs
	r.emitLeaseEvent(LeaseEvent{
		Type:       LeaseReplace,
		PlatformID: plat.ID,
		Account:    account,
		NodeHash:   bestHash,
		EgressIP:   current.EgressIP,
	})
	return newLease, RouteResult{
		NodeHash:         bestHash,
		EgressIP:         current.EgressIP,
		LeaseCreated:     false,
		entry:            entry,
		outbound:         entry.Outbound.Load(),
		leaseCreatedAtNs: current.CreatedAtNs,
	}, true
}

func (r *Router) createLease(
	plat *platform.Platform,
	state *PlatformRoutingState,
	targetDomain string,
	now time.Time,
	nowNs int64,
	opts routeOptions,
) (Lease, RouteResult, error) {
	result, err := r.allocate(plat, state, targetDomain, opts, true)
	if err != nil {
		return Lease{}, RouteResult{}, err
	}
	ttl := plat.StickyTTLNs
	if opts.ttl > 0 {
		ttl = int64(opts.ttl)
	}
	if ttl <= 0 {
		ttl = int64(24 * time.Hour) // Default safeguard
	}

	lease := Lease{
		NodeHash:       result.NodeHash,
		EgressIP:       result.EgressIP,
		CreatedAtNs:    nowNs,
		ExpiryNs:       now.Add(time.Duration(ttl)).UnixNano(),
		LastAccessedNs: nowNs,
	}
	result.leaseCreatedAtNs = lease.CreatedAtNs
	return lease, result, nil
}

func (r *Router) cleanupPreviousLease(
	state *PlatformRoutingState,
	lease Lease,
	hadPreviousLease bool,
	invalidation leaseInvalidationReason,
	platformID string,
	account string,
) {
	if !hadPreviousLease {
		return
	}
	state.Leases.stats.Dec(lease.EgressIP)
	switch invalidation {
	case leaseInvalidationExpire:
		r.emitLeaseEvent(LeaseEvent{
			Type:        LeaseExpire,
			PlatformID:  platformID,
			Account:     account,
			NodeHash:    lease.NodeHash,
			EgressIP:    lease.EgressIP,
			CreatedAtNs: lease.CreatedAtNs,
		})
	case leaseInvalidationRemove:
		r.emitLeaseEvent(LeaseEvent{
			Type:        LeaseRemove,
			PlatformID:  platformID,
			Account:     account,
			NodeHash:    lease.NodeHash,
			EgressIP:    lease.EgressIP,
			CreatedAtNs: lease.CreatedAtNs,
		})
	}
}

func abortLeaseCreate(current Lease, hadPreviousLease bool) (Lease, xsync.ComputeOp) {
	if hadPreviousLease {
		return current, xsync.DeleteOp
	}
	return current, xsync.CancelOp
}

func (r *Router) emitLeaseEvent(event LeaseEvent) {
	if r.onLeaseEvent != nil {
		r.onLeaseEvent(event)
	}
}

func (r *Router) randomEligible(plat *platform.Platform, entry *node.NodeEntry, targetDomain string, opts routeOptions, sticky bool) bool {
	// RecordHealth can open a circuit before the platform view is refreshed.
	if !entry.IsHealthy() || (sticky && entry.EgressDrifted()) {
		return false
	}
	ip := entry.GetEgressIP()
	_, excluded := opts.excluded[ip]
	return !excluded && (opts.skip == nil || !opts.skip(entry.Hash, ip)) && plat.AllowsEgress(entry, ip) && !r.targetEgress.isOpenDomain(plat.ID, ip, targetDomain)
}

func (r *Router) selectLiveRandomRoute(
	plat *platform.Platform,
	stats *IPLoadStats,
	targetDomain string,
	opts routeOptions,
	sticky bool,
) (node.Hash, *node.NodeEntry, error) {
	var lastMissing node.Hash
	eligible := func(e *node.NodeEntry) bool { return r.randomEligible(plat, e, targetDomain, opts, sticky) }
	if len(opts.excluded) == 0 && plat.AllocationPolicy == platform.AllocationPolicyPreferIdleIP &&
		r.targetEgress.hasSuccess(plat.ID, targetDomain) {
		recent := func(e *node.NodeEntry) bool {
			return r.targetEgress.recentSuccess(plat.ID, targetDomain, e.GetEgressIP(), e.Hash) && eligible(e)
		}
		if h, entry := r.idlePair(plat.View(), stats, recent); entry != nil && eligible(entry) {
			return h, entry, nil
		}
	}
	for i := 0; i < livePickAttempts; i++ {
		h, err := randomRouteFiltered(
			plat,
			stats,
			r.pool,
			targetDomain,
			r.authorities(),
			r.p2cWindow(),
			eligible,
		)
		if err != nil {
			return node.Zero, nil, err
		}
		entry, ok := r.pool.GetEntry(h)
		if ok && eligible(entry) {
			return h, entry, nil
		}
		lastMissing = h
	}
	if lastMissing != node.Zero {
		return node.Zero, nil, fmt.Errorf("%w: selected node %s no longer in pool", ErrNoAvailableNodes, lastMissing.Hex())
	}
	return node.Zero, nil, ErrNoAvailableNodes
}

func chooseSameIPRotationCandidate(
	plat *platform.Platform,
	pool PoolAccessor,
	targetIP netip.Addr,
	targetDomain string,
	authorities []string,
	window time.Duration,
) (node.Hash, *node.NodeEntry, bool) {
	bestKnownHash := node.Zero
	var bestKnownEntry *node.NodeEntry
	bestKnownLatency := time.Duration(math.MaxInt64)
	fallbackHash := node.Zero
	var fallbackEntry *node.NodeEntry

	visit := func(h node.Hash) bool {
		entry, ok := pool.GetEntry(h)
		if !ok || !entry.IsHealthy() || entry.GetEgressIP() != targetIP || entry.EgressDrifted() || !plat.AllowsEgress(entry, targetIP) {
			return true
		}
		if fallbackHash == node.Zero {
			fallbackHash = h
			fallbackEntry = entry
		}

		latency, hasLatency := sameIPCandidateLatency(entry, targetDomain, authorities, window)
		if hasLatency && latency < bestKnownLatency {
			bestKnownLatency = latency
			bestKnownHash = h
			bestKnownEntry = entry
		}
		return true
	}
	if index := plat.EgressIndex(); index != nil {
		for _, h := range index.Members(targetIP) {
			visit(h)
		}
	} else {
		plat.View().Range(visit)
	}

	if bestKnownHash != node.Zero {
		return bestKnownHash, bestKnownEntry, true
	}
	if fallbackHash != node.Zero {
		return fallbackHash, fallbackEntry, true
	}
	return node.Zero, nil, false
}

func sameIPCandidateLatency(
	entry *node.NodeEntry,
	targetDomain string,
	authorities []string,
	window time.Duration,
) (time.Duration, bool) {
	now := time.Now()
	if latency, ok := lookupRecentDomainLatency(entry, targetDomain, now, window); ok {
		return latency, true
	}

	if latency, ok := averageRecentAuthorityLatency(entry, authorities, now, window); ok {
		return latency, true
	}
	return 0, false
}

// ReadLease implements weak persistence read.
func (r *Router) ReadLease(key model.LeaseKey) *model.Lease {
	state, ok := r.states.Load(key.PlatformID)
	if !ok {
		return nil
	}
	lease, ok := state.Leases.GetLease(key.Account)
	if !ok {
		return nil
	}
	return &model.Lease{
		PlatformID:     key.PlatformID,
		Account:        key.Account,
		NodeHash:       lease.NodeHash.Hex(),
		EgressIP:       lease.EgressIP.String(),
		CreatedAtNs:    lease.CreatedAtNs,
		ExpiryNs:       lease.ExpiryNs,
		LastAccessedNs: lease.LastAccessedNs,
	}
}

// UpsertLease writes or replaces a lease for (platform_id, account).
// It updates per-IP lease counters and emits LeaseCreate/LeaseReplace events.
func (r *Router) UpsertLease(ml model.Lease) error {
	platformID := strings.TrimSpace(ml.PlatformID)
	if platformID == "" {
		return errors.New("platform_id is required")
	}
	account := strings.TrimSpace(ml.Account)
	if account == "" {
		return errors.New("account is required")
	}

	h, err := node.ParseHex(ml.NodeHash)
	if err != nil {
		return fmt.Errorf("parse node_hash: %w", err)
	}
	ip, err := netip.ParseAddr(ml.EgressIP)
	if err != nil {
		return fmt.Errorf("parse egress_ip: %w", err)
	}

	state := r.ensurePlatformState(platformID)
	lease := Lease{
		NodeHash:       h,
		EgressIP:       ip.Unmap(),
		CreatedAtNs:    ml.CreatedAtNs,
		ExpiryNs:       ml.ExpiryNs,
		LastAccessedNs: ml.LastAccessedNs,
	}

	eventType := LeaseCreate
	_, _ = state.Leases.leases.Compute(account, func(current Lease, loaded bool) (Lease, xsync.ComputeOp) {
		if loaded {
			eventType = LeaseReplace
		}
		state.Leases.stats.replace(current.EgressIP, lease.EgressIP)
		return lease, xsync.UpdateOp
	})

	r.emitLeaseEvent(LeaseEvent{
		Type:       eventType,
		PlatformID: platformID,
		Account:    account,
		NodeHash:   lease.NodeHash,
		EgressIP:   lease.EgressIP,
	})
	return nil
}

// SnapshotIPLoad returns a best-effort point-in-time IP load snapshot for a platform.
// If the platform has no routing state yet, it returns an empty snapshot.
func (r *Router) SnapshotIPLoad(platformID string) map[netip.Addr]int64 {
	state, ok := r.states.Load(platformID)
	if !ok {
		return map[netip.Addr]int64{}
	}
	return state.IPLoadStats.Snapshot()
}

// RestoreLeases restores leases from persistence during bootstrap.
func (r *Router) RestoreLeases(leases []model.Lease) {
	now := time.Now().UnixNano()
	for _, ml := range leases {
		if ml.ExpiryNs < now {
			r.emitLeaseEvent(LeaseEvent{Type: LeaseExpire, PlatformID: ml.PlatformID, Account: ml.Account, CreatedAtNs: ml.CreatedAtNs})
			continue
		}
		h, err := node.ParseHex(ml.NodeHash)
		if err != nil {
			continue
		}
		ip, err := netip.ParseAddr(ml.EgressIP)
		if err != nil {
			continue
		}

		state, _ := r.states.LoadOrCompute(ml.PlatformID, func() (*PlatformRoutingState, bool) {
			return NewPlatformRoutingState(), false
		})

		l := Lease{
			NodeHash:       h,
			EgressIP:       ip.Unmap(),
			CreatedAtNs:    ml.CreatedAtNs,
			ExpiryNs:       ml.ExpiryNs,
			LastAccessedNs: ml.LastAccessedNs,
		}
		// Directly insert into table and stats
		state.Leases.CreateLease(ml.Account, l)
	}
}

// RangeLeases iterates over all leases for a platform.
// Returns false if the platform has no routing state.
func (r *Router) RangeLeases(platformID string, fn func(account string, lease Lease) bool) bool {
	state, ok := r.states.Load(platformID)
	if !ok {
		return false
	}
	state.Leases.Range(fn)
	return true
}

// LeaseCount returns the current number of leases for a platform.
func (r *Router) LeaseCount(platformID string) int {
	state, ok := r.states.Load(platformID)
	if !ok {
		return 0
	}
	return state.Leases.Size()
}

// DeleteLease removes a single lease by platform and account.
// Returns true if a lease was deleted. Emits a LeaseRemove event.
func (r *Router) DeleteLease(platformID, account string) bool {
	state, ok := r.states.Load(platformID)
	if !ok {
		return false
	}
	lease, deleted := state.Leases.DeleteLease(account)
	if !deleted {
		return false
	}
	r.emitLeaseEvent(LeaseEvent{
		Type:        LeaseRemove,
		PlatformID:  platformID,
		Account:     account,
		NodeHash:    lease.NodeHash,
		EgressIP:    lease.EgressIP,
		CreatedAtNs: lease.CreatedAtNs,
	})
	return true
}

// DeleteLeaseIfMatch removes a stale sticky lease only when node and egress still match.
func (r *Router) DeleteLeaseIfMatch(
	platformID, account string,
	nodeHash node.Hash,
	egressIP netip.Addr,
) bool {
	return r.deleteLeaseIfMatch(platformID, account, nodeHash, egressIP, 0, true, "", nil)
}

// DiscardRouteLease retracts a stale selection without treating its IP as a dial failure.
func (r *Router) DiscardRouteLease(route RouteResult, account, target string, excluded map[netip.Addr]struct{}) bool {
	return r.deleteLeaseIfMatch(route.PlatformID, account, route.NodeHash, route.EgressIP, route.leaseCreatedAtNs, false, netutil.ExtractDomain(target), excluded)
}

func (r *Router) deleteLeaseIfMatch(platformID, account string, nodeHash node.Hash, egressIP netip.Addr, createdAtNs int64, failed bool, target string, excluded map[netip.Addr]struct{}) bool {
	state, ok := r.states.Load(platformID)
	if !ok {
		return false
	}
	var removed Lease
	deleted := false
	_, _ = state.Leases.leases.Compute(account, func(current Lease, loaded bool) (Lease, xsync.ComputeOp) {
		if !loaded || current.NodeHash != nodeHash || current.EgressIP != egressIP || (!failed && current.CreatedAtNs != createdAtNs) {
			return current, xsync.CancelOp
		}
		if !failed {
			now := time.Now()
			if plat, ok := r.pool.GetPlatform(platformID); ok && !current.IsExpired(now) &&
				r.pendingLeaseVerification(plat, current, target, now, routeOptions{excluded: excluded}) {
				return current, xsync.CancelOp
			}
		}
		state.Leases.stats.Dec(current.EgressIP)
		removed = current
		deleted = true
		return current, xsync.DeleteOp
	})
	if deleted {
		if failed {
			r.targetEgress.markFailedLeaseEgress(platformID, account, removed.EgressIP)
		}
		r.emitLeaseEvent(LeaseEvent{
			Type:        LeaseRemove,
			PlatformID:  platformID,
			Account:     account,
			NodeHash:    removed.NodeHash,
			EgressIP:    removed.EgressIP,
			CreatedAtNs: removed.CreatedAtNs,
		})
	}
	return deleted
}

// RecordTargetEgressFailure records a target-specific network failure and reports a circuit opening.
func (r *Router) RecordTargetEgressFailure(route RouteResult, target, failureKind string) bool {
	if r == nil || failureKind == "canceled" || failureKind == "local_resource_exhausted" {
		return false
	}
	return r.targetEgress.recordFailure(route.PlatformID, route.EgressIP, target, failureKind)
}

// RecordTargetEgressSuccess clears target-specific failures after a complete transfer.
func (r *Router) RecordTargetEgressSuccess(route RouteResult, target string) {
	if r == nil {
		return
	}
	if e := route.entry; e != nil {
		// A late completion must not clear failures on a replacement path.
		if current, ok := r.pool.GetEntry(route.NodeHash); !ok || current != e || route.outbound == nil || e.Outbound.Load() != route.outbound || e.GetEgressIP() != route.EgressIP || e.EgressDrifted() {
			return
		}
		e.LastRouteSuccess.Store(time.Now().UnixNano())
	}
	r.targetEgress.recordSuccess(route.PlatformID, route.EgressIP, target, route.NodeHash)
}

// RecordRouteFailover records a CONNECT pre-commit retry outcome.
func (r *Router) RecordRouteFailover(success *bool) {
	if r == nil {
		return
	}
	r.targetEgress.recordFailover(success)
}

// TargetEgressStats returns current target circuit and cumulative failover counters.
func (r *Router) TargetEgressStats() TargetEgressStats {
	if r == nil {
		return TargetEgressStats{}
	}
	return r.targetEgress.snapshot()
}

// DeleteAllLeases removes all leases for a platform.
// Returns the number of leases deleted. Emits a LeaseRemove event for each.
func (r *Router) DeleteAllLeases(platformID string) int {
	state, ok := r.states.Load(platformID)
	if !ok {
		return 0
	}
	count := 0
	state.Leases.Range(func(account string, _ Lease) bool {
		removed, deleted := state.Leases.DeleteLease(account)
		if deleted {
			r.emitLeaseEvent(LeaseEvent{
				Type:        LeaseRemove,
				PlatformID:  platformID,
				Account:     account,
				NodeHash:    removed.NodeHash,
				EgressIP:    removed.EgressIP,
				CreatedAtNs: removed.CreatedAtNs,
			})
			count++
		}
		return true
	})
	return count
}
