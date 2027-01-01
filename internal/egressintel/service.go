package egressintel

import (
	"context"
	"crypto/sha256"
	"errors"
	"log"
	"net/netip"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/topology"
)

const (
	scanInterval        = time.Minute
	classificationBatch = 8
	verificationBatch   = 8
	defaultBatch        = 2
)

type Service struct {
	Public     *PublicData
	repo       *state.CacheRepo
	lookup     func(context.Context, netip.Addr) (model.EgressIntel, error)
	limit      int
	ttl        time.Duration
	mu         sync.RWMutex
	records    map[netip.Addr]model.EgressIntel
	cancel     context.CancelFunc
	done       chan struct{}
	nextLookup time.Time
	budgetDay  string
	hints      map[string]int64
}

func New(repo *state.CacheRepo, key string, limit int, ttl time.Duration) (*Service, error) {
	if key == "" {
		return nil, nil
	}
	records, err := repo.LoadEgressIntel(time.Now().Add(-7 * 24 * time.Hour).Unix())
	if err != nil {
		return nil, err
	}
	return &Service{
		repo: repo, lookup: newIPQSClient(key).lookup, limit: limit, ttl: ttl, records: records,
	}, nil
}

func (s *Service) Lookup(ip netip.Addr) (model.EgressIntel, bool) {
	s.mu.RLock()
	result, ok := s.records[ip.Unmap()]
	s.mu.RUnlock()
	if s.Public != nil {
		result.Public = s.Public.lookup(ip.Unmap())
	}
	return result, ok || result.Public != nil
}

func (s *Service) Start(pool *topology.GlobalNodePool, observe func(context.Context, *node.NodeEntry, int) (netip.Addr, error), resample func(node.Hash)) {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		var updates sync.WaitGroup
		if s.Public != nil {
			s.hints = readVerificationHints(s.Public.dir)
			updates.Go(func() { s.Public.run(ctx) })
		}
		defer updates.Wait()
		ticker := time.NewTicker(scanInterval)
		defer ticker.Stop()
		for {
			s.scan(ctx, pool, observe, resample)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *Service) Stop() {
	if s.cancel != nil {
		s.cancel()
		<-s.done
	}
}

func retryDelay(failures uint8) time.Duration {
	switch failures {
	case 0, 1:
		return 5 * time.Minute
	case 2:
		return 15 * time.Minute
	case 3:
		return 30 * time.Minute
	default:
		return time.Hour
	}
}

func (s *Service) scan(ctx context.Context, pool *topology.GlobalNodePool, observe func(context.Context, *node.NodeEntry, int) (netip.Addr, error), resample func(node.Hash)) {
	now := time.Now()
	day := now.UTC().Format(time.DateOnly)
	if s.lookup != nil && day != s.budgetDay {
		if err := s.repo.PruneEgressIntel(ctx, now.Add(-7*24*time.Hour).Unix(), day); err != nil {
			log.Print("egress intelligence: cache pruning failed")
			return
		}
		s.budgetDay = day
	}
	s.mu.Lock()
	for ip, intel := range s.records {
		if intel.ExpiresAt <= now.Add(-7*24*time.Hour).Unix() {
			delete(s.records, ip)
		}
	}
	s.mu.Unlock()

	var defaultPlatform *platform.Platform
	var restricted, verificationPlatforms []*platform.Platform
	pool.RangePlatforms(func(plat *platform.Platform) bool {
		if plat.EgressFilter.Active() {
			restricted = append(restricted, plat)
		} else if plat.AllocationPolicy.ByIP() {
			verificationPlatforms = append(verificationPlatforms, plat)
		} else if plat.ID == platform.DefaultPlatformID {
			defaultPlatform = plat
		}
		return true
	})
	verificationPlatforms = append(verificationPlatforms, restricted...)
	ips := make(map[netip.Addr]struct{})
	nodes := make([]*node.NodeEntry, 0)
	subLookup := pool.MakeSubLookup()
	pool.Range(func(_ node.Hash, entry *node.NodeEntry) bool {
		ip := entry.GetEgressIP().Unmap()
		if isPublicIP(ip) && entry.IsHealthy() && !entry.IsDisabledBySubscriptions(subLookup) {
			ips[ip] = struct{}{}
			if len(verificationPlatforms) > 0 || defaultPlatform != nil {
				nodes = append(nodes, entry)
			}
		}
		return true
	})

	if s.lookup != nil {
		s.refreshIPQS(ctx, ips, restricted, now)
	}

	type candidate struct {
		entry      *node.NodeEntry
		ip         netip.Addr
		dueAt      time.Time
		lastSample int64
		renew      bool
		hinted     bool
		lastUse    int64
	}
	var candidates, samples []candidate
	verified := make(map[netip.Addr]bool)
	for _, entry := range nodes {
		ip := entry.GetEgressIP().Unmap()
		previous := entry.EgressVerification()
		if previous.IP != ip || previous.Outbound != entry.Outbound.Load() {
			previous = node.EgressVerification{}
		}
		checkAfter := retryDelay(previous.Failures)
		if previous.Stable {
			checkAfter = platform.EgressVerificationTTL * 3 / 4
			if now.Before(previous.CheckedAt.Add(platform.EgressVerificationTTL)) {
				verified[ip] = true
			}
		}
		if now.Before(previous.CheckedAt.Add(checkAfter)) {
			continue
		}
		required := false
		for _, plat := range verificationPlatforms {
			if !pool.MatchesPlatformLabels(plat, entry, subLookup) {
				continue
			}
			if plat.EgressFilter.Active() {
				intel, ok := s.Lookup(ip)
				if !ok || !intel.Matches(plat.EgressFilter) {
					continue
				}
			}
			required = true
			break
		}
		dueAt := previous.CheckedAt.Add(checkAfter)
		sample := entry.LastEgressUpdate.Load()
		// A failed check supersedes the older sample until the next successful probe.
		if !previous.Stable && !previous.CheckedAt.IsZero() && sample <= previous.CheckedAt.UnixNano() {
			sample = 0
		}
		// A previous process may prioritize a fresh check, never authorize a route.
		hinted := false
		if previous.CheckedAt.IsZero() && len(s.hints) > 0 {
			if checked := s.hints[hintKey(entry.Hash, ip)]; checked <= now.UnixNano() && checked > now.Add(-platform.EgressVerificationTTL).UnixNano() {
				sample = checked
				hinted = true
			} else if checked < 0 && -checked > now.Add(-platform.EgressVerificationTTL).UnixNano() && -checked <= now.UnixNano() && sample <= -checked {
				sample = 0
				dueAt = time.Unix(0, -checked)
			}
		}
		item := candidate{entry: entry, ip: ip, dueAt: dueAt, lastSample: sample, renew: previous.Stable, hinted: hinted}
		if required {
			candidates = append(candidates, item)
		} else if defaultPlatform != nil && defaultPlatform.View().Contains(entry.Hash) {
			item.lastUse = entry.LastRouteSuccess.Load()
			samples = append(samples, item)
		}
	}
	sort.SliceStable(candidates, func(left, right int) bool {
		if candidates[left].dueAt.Equal(candidates[right].dueAt) {
			return candidates[left].lastSample < candidates[right].lastSample
		}
		return candidates[left].dueAt.Before(candidates[right].dueAt)
	})
	if len(candidates) > verificationBatch {
		// Keep two oldest jobs, renew due identities, then sample recent distinct exits.
		batch := make([]candidate, 0, verificationBatch)
		pending := candidates[:0]
		for i, item := range candidates {
			if i < verificationBatch/4 || (item.renew && len(batch) < 3*verificationBatch/4) {
				batch = append(batch, item)
				verified[item.ip] = true
			} else {
				pending = append(pending, item)
			}
		}
		sort.SliceStable(pending, func(i, j int) bool {
			if pending[i].hinted != pending[j].hinted {
				return pending[i].hinted
			}
			return pending[i].lastSample > pending[j].lastSample
		})
		duplicates := pending[:0]
		for _, item := range pending {
			if verified[item.ip] {
				duplicates = append(duplicates, item)
				continue
			}
			verified[item.ip] = true
			batch = append(batch, item)
			if len(batch) == verificationBatch {
				break
			}
		}
		candidates = append(batch, duplicates[:verificationBatch-len(batch)]...)
	}
	run := func(ctx context.Context, candidates []candidate, scope string) {
		if len(candidates) == 0 {
			return
		}
		var workers sync.WaitGroup
		jobs := make(chan candidate, len(candidates))
		for _, item := range candidates {
			jobs <- item
		}
		close(jobs)
		for range 2 {
			workers.Go(func() {
				for item := range jobs {
					if ctx.Err() != nil {
						return
					}
					outbound := item.entry.Outbound.Load()
					started := time.Now()
					round := 1
					observed, err := observe(ctx, item.entry, round)
					if err == nil && ctx.Err() == nil && observed.Unmap() == item.ip && item.entry.GetEgressIP() == item.ip && item.entry.Outbound.Load() == outbound {
						round++
						observed, err = observe(ctx, item.entry, round)
					}
					current, ok := pool.GetEntry(item.entry.Hash)
					checkedAt := time.Now()
					stable, result, stage := false, "stable", "compare"
					switch {
					case ctx.Err() != nil:
						result = "canceled"
					case !ok || current != item.entry || outbound == nil || item.entry.Outbound.Load() != outbound || item.entry.GetEgressIP() != item.ip:
						result = "source_changed"
					default:
						stable = round == 2 && err == nil && observed.Unmap() == item.ip
						if err != nil {
							result, stage = probe.ObservationFailure(err)
						} else if !stable {
							result = "ip_mismatch"
						}
						drifted := result == "ip_mismatch" || result == "protocol_mismatch"
						applied := item.entry.ApplyEgressVerification(node.EgressVerification{IP: item.ip, CheckedAt: checkedAt, Stable: stable, Drifted: drifted, Outbound: outbound})
						if !applied {
							stable, result = false, "source_changed"
						} else {
							if defaultPlatform != nil {
								defaultPlatform.UpdateVerifiedEntry(item.entry)
							}
							// Consume only the activity we sampled, keeping newer transfers queued.
							if item.lastUse != 0 {
								item.entry.LastRouteSuccess.CompareAndSwap(item.lastUse, 0)
							}
							if drifted && resample != nil {
								resample(item.entry.Hash)
							}
						}
					}
					digest := sha256.Sum256([]byte(item.entry.Hash.Hex()))
					log.Printf("[egress_verify] node=%x stable=%t result=%s round=%d stage=%s checked=%s elapsed_ms=%d scope=%s", digest[:6], stable, result, round, stage, checkedAt.UTC().Format(time.RFC3339Nano), checkedAt.Sub(started).Milliseconds(), scope)
				}
			})
		}
		workers.Wait()
		if s.Public != nil && s.Public.dir != "" {
			if s.hints == nil {
				s.hints = make(map[string]int64)
			}
			for _, item := range candidates {
				v := item.entry.EgressVerification()
				if v.CheckedAt.Before(now) || v.IP != item.ip || v.Outbound != item.entry.Outbound.Load() {
					continue
				}
				stamp := v.CheckedAt.UnixNano()
				if !v.Stable {
					stamp = -stamp
				}
				s.hints[hintKey(item.entry.Hash, item.ip)] = stamp
			}
			s.saveVerificationHints(s.Public.dir, time.Now())
		}
	}
	if defaultPlatform != nil {
		defaultPlatform.RefreshVerifiedView(nodes)
	}
	run(ctx, candidates, "required")
	for _, plat := range verificationPlatforms {
		pool.RebuildPlatform(plat)
	}
	// Sample only uncovered default routes in the time left before the next scan.
	if len(samples) > 0 {
		sort.SliceStable(samples, func(i, j int) bool {
			a, b := samples[i], samples[j]
			if a.lastUse != b.lastUse {
				return a.lastUse > b.lastUse
			}
			if a.hinted != b.hinted {
				return a.hinted
			}
			return a.lastSample > b.lastSample
		})
		sampleCtx, cancel := context.WithDeadline(ctx, now.Add(scanInterval))
		defer cancel()
		run(sampleCtx, samples[:min(len(samples), defaultBatch)], "default")
	}
}

func (s *Service) refreshIPQS(ctx context.Context, ips map[netip.Addr]struct{}, restricted []*platform.Platform, now time.Time) {
	due := make([]netip.Addr, 0)
	refreshing := make(map[netip.Addr]bool)
	for ip := range ips {
		result, ok := s.records[ip]
		if !ok || result.ExpiresAt <= now.Add(2*scanInterval).Unix() {
			due = append(due, ip)
			for _, plat := range restricted {
				if ok && !plat.EgressFilter.UsesPublicData() && result.ExpiresAt > now.Unix() && result.Matches(plat.EgressFilter) {
					refreshing[ip] = true
					break
				}
			}
		}
	}
	sort.Slice(due, func(left, right int) bool {
		if refreshing[due[left]] != refreshing[due[right]] {
			return refreshing[due[left]]
		}
		leftIntel := s.records[due[left]]
		rightIntel := s.records[due[right]]
		if leftIntel.CheckedAt != rightIntel.CheckedAt {
			return leftIntel.CheckedAt < rightIntel.CheckedAt
		}
		return due[left].Compare(due[right]) < 0
	})
	for _, ip := range due[:min(len(due), classificationBatch)] {
		if ctx.Err() != nil || time.Now().Before(s.nextLookup) || !s.refresh(ctx, ip, time.Now().UTC().Format(time.DateOnly)) {
			break
		}
	}

}

func (s *Service) refresh(ctx context.Context, ip netip.Addr, day string) bool {
	now := time.Now()
	allowed, err := s.repo.TakeEgressIntelBudget(ctx, day, s.limit)
	if err != nil {
		log.Print("egress intelligence: failed to reserve lookup budget")
		return false
	}
	if !allowed {
		s.nextLookup = now.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour)
		return false
	}
	intel, err := s.lookup(ctx, ip)
	if err != nil {
		var response providerError
		s.nextLookup = now.Add(5 * time.Minute)
		if errors.As(err, &response) {
			if seconds, err := strconv.Atoi(response.retryAfter); err == nil && seconds > 300 {
				s.nextLookup = now.Add(time.Duration(min(seconds, 86400)) * time.Second)
			} else if date, err := time.Parse(time.RFC1123, response.retryAfter); err == nil && date.After(s.nextLookup) {
				s.nextLookup = date
			}
		}
		if ctx.Err() == nil {
			log.Printf("egress intelligence: %v", err)
		}
		return false
	}
	intel.CheckedAt = now.Unix()
	intel.ExpiresAt = now.Add(s.ttl).Unix()
	if err := s.repo.SaveEgressIntel(ctx, ip, intel); err != nil {
		log.Print("egress intelligence: failed to persist IP classification")
		return false
	}
	s.mu.Lock()
	s.records[ip] = intel
	s.mu.Unlock()
	return true
}

var sharedAddressSpace = netip.MustParsePrefix("100.64.0.0/10")

func isPublicIP(ip netip.Addr) bool {
	return ip.IsGlobalUnicast() && !ip.IsPrivate() && !sharedAddressSpace.Contains(ip)
}
