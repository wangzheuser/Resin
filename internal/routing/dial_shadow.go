package routing

import (
	"net/netip"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/node"
)

// This short-window experiment observes node-level failures; it never filters routes.
type dialShadowState struct {
	first, until, success time.Time
	failures              int
}
type dialShadowTracker struct {
	mu        sync.Mutex
	now       func() time.Time
	limit     int
	lastPrune time.Time
	entries   map[handshakeKey]dialShadowState
	stats     DialShadowStats
}
type DialShadowStats struct{ Attempts, Suspect, SuspectOK, SuspectFailure, SuspectNoReply uint64 }
type DialShadowObservation struct {
	tracker *dialShadowTracker
	key     handshakeKey
	start   time.Time
	Suspect bool
}

func newDialShadowTracker(now func() time.Time, limit int) *dialShadowTracker {
	return &dialShadowTracker{now: now, limit: limit, entries: make(map[handshakeKey]dialShadowState)}
}
func (r *Router) BeginDialShadow(route RouteResult) DialShadowObservation {
	if r == nil || r.dialShadow == nil || route.NodeHash == node.Zero || route.PlatformID == "" {
		return DialShadowObservation{}
	}
	t := r.dialShadow
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if now.Sub(t.lastPrune) >= time.Minute {
		for k, v := range t.entries {
			last := v.first
			if v.success.After(last) {
				last = v.success
			}
			if v.until.After(last) {
				last = v.until
			}
			if now.Sub(last) > 2*time.Minute {
				delete(t.entries, k)
			}
		}
		t.lastPrune = now
	}
	k := handshakeKey{route.PlatformID, route.NodeHash}
	hit := now.Before(t.entries[k].until)
	t.stats.Attempts++
	if hit {
		t.stats.Suspect++
	}
	return DialShadowObservation{tracker: t, key: k, start: now, Suspect: hit}
}

// Finish accepts only setup failures or completed bidirectional successes as evidence.
func (o DialShadowObservation) Finish(success bool, failureKind string, noReply bool) {
	t := o.tracker
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if o.Suspect {
		if success {
			t.stats.SuspectOK++
		} else if noReply {
			t.stats.SuspectNoReply++
		} else if failureKind == "timeout" || failureKind == "http_status_error" {
			t.stats.SuspectFailure++
		}
	}
	if !success && failureKind != "timeout" && failureKind != "http_status_error" {
		return
	}
	v, ok := t.entries[o.key]
	if !ok && len(t.entries) >= t.limit {
		return
	}
	now := t.now()
	if success {
		v = dialShadowState{success: now}
	} else {
		if !v.success.IsZero() && !o.start.After(v.success) {
			return
		}
		if now.Sub(v.first) > 2*time.Minute || v.first.IsZero() {
			v.first = now
			v.failures = 0
		}
		v.failures++
		if v.failures >= 3 {
			v.until = now.Add(2 * time.Minute)
		}
	}
	t.entries[o.key] = v
}
func (r *Router) DialShadowStats() DialShadowStats {
	if r == nil || r.dialShadow == nil {
		return DialShadowStats{}
	}
	t := r.dialShadow
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stats
}

// EligibleAlternatives is diagnostic only; call it for a bounded sample.
func (r *Router) EligibleAlternatives(route RouteResult, target string, excluded map[netip.Addr]struct{}) int {
	plat, ok := r.pool.GetPlatform(route.PlatformID)
	if !ok {
		return 0
	}
	index := plat.EgressIndex()
	if index == nil {
		return 0
	}
	p := ipPick{router: r, plat: plat, index: index, target: target, excluded: excluded}
	choices, _ := index.Snapshot(netip.Addr{})
	count := 0
	for _, choice := range choices {
		entry := p.node(choice.IP)
		if choice.IP != route.EgressIP && entry != nil && !r.targetEgress.deferredNode(plat.ID, entry.Hash, choice.IP, target) {
			count++
		}
	}
	return count
}
