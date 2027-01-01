package egressintel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
	"github.com/Resinat/Resin/internal/topology"
)

func TestScanDeduplicatesClassifiesAndVerifies(t *testing.T) {
	repo, closer, err := state.PersistenceBootstrap(t.TempDir(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closer.Close() })
	shared := netip.MustParseAddr("1.1.1.1")
	changed := netip.MustParseAddr("1.0.0.1")
	var lookups int
	service := &Service{
		repo: repo.CacheRepo, limit: 1, ttl: time.Hour, records: make(map[netip.Addr]model.EgressIntel),
		lookup: func(_ context.Context, ip netip.Addr) (model.EgressIntel, error) {
			if ip != shared {
				t.Fatalf("unexpected lookup: %v", ip)
			}
			lookups++
			return model.EgressIntel{NetworkType: "residential"}, nil
		},
	}
	subs := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub", "subscription", "", true, false)
	subs.Register(sub)
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup: subs.Lookup, MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 },
	})
	plat := platform.NewPlatform("test", "Residential", nil, nil)
	plat.EgressFilter.ResidentialOnly = true
	plat.EgressIntel = service.Lookup
	pool.RegisterPlatform(plat)
	createEntry := func(server string) *node.NodeEntry {
		raw := []byte(`{"type":"ss","server":"` + server + `"}`)
		hash := node.HashFromRawOptions(raw)
		sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"unknown"}})
		pool.AddNodeFromSub(hash, raw, sub.ID)
		entry, _ := pool.GetEntry(hash)
		outbound := testutil.NewNoopOutbound()
		entry.Outbound.Store(&outbound)
		entry.SetEgressIP(shared)
		entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
		pool.RecordResult(hash, true)
		return entry
	}
	stable := createEntry("stable.example")
	rotating := createEntry("rotating.example")
	var stableSamples atomic.Int32
	var rotatingSamples atomic.Int32
	var retries atomic.Int32
	observe := func(_ context.Context, entry *node.NodeEntry, _ int) (netip.Addr, error) {
		if entry == rotating && rotatingSamples.Add(1) == 2 {
			return changed, nil
		}
		if entry == stable {
			stableSamples.Add(1)
		}
		return shared, nil
	}
	ctx := context.Background()
	service.scan(ctx, pool, observe, func(node.Hash) { retries.Add(1) })
	if lookups != 1 || stableSamples.Load() != 2 || rotatingSamples.Load() != 2 || retries.Load() != 1 ||
		!plat.View().Contains(stable.Hash) || plat.View().Contains(rotating.Hash) {
		t.Fatalf("lookups=%d samples=%d/%d retries=%d routable=%d",
			lookups, stableSamples.Load(), rotatingSamples.Load(), retries.Load(), plat.View().Size())
	}
	records, err := repo.LoadEgressIntel(time.Now().Unix())
	if err != nil || records[shared].NetworkType != "residential" {
		t.Fatalf("persisted cache unavailable: %v", err)
	}
	allowed, err := repo.TakeEgressIntelBudget(ctx, time.Now().UTC().Format(time.DateOnly), 1)
	if err != nil || allowed {
		t.Fatalf("daily quota was not persisted: allowed=%v err=%v", allowed, err)
	}
	pool.UpdateNodeEgressIP(stable.Hash, &changed, nil)
	if plat.View().Contains(stable.Hash) {
		t.Fatal("old classification survived real exit change")
	}
}

func TestScanPrioritizesNeverVerifiedNodes(t *testing.T) {
	ip := netip.MustParseAddr("1.1.1.1")
	s := &Service{records: map[netip.Addr]model.EgressIntel{
		ip: {NetworkType: "residential", ExpiresAt: time.Now().Add(time.Hour).Unix()},
	}}
	subs := topology.NewSubscriptionManager()
	sub := subscription.NewSubscription("sub", "verification fairness", "", true, false)
	subs.Register(sub)
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup: subs.Lookup, MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 },
	})
	classified := platform.NewPlatform("classified", "classified", nil, nil)
	classified.EgressFilter.ResidentialOnly = true
	classified.EgressIntel = s.Lookup
	pool.RegisterPlatform(classified)
	create := func(i int) *node.NodeEntry {
		raw := []byte(fmt.Sprintf(`{"type":"ss","server":"test-%d.example"}`, i))
		hash := node.HashFromRawOptions(raw)
		sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{Tags: []string{"test"}})
		pool.AddNodeFromSub(hash, raw, sub.ID)
		entry, _ := pool.GetEntry(hash)
		outbound := testutil.NewNoopOutbound()
		entry.Outbound.Store(&outbound)
		entry.SetEgressIP(ip)
		pool.RecordResult(hash, true)
		if !entry.IsHealthy() || entry.IsDisabledBySubscriptions(pool.MakeSubLookup()) || !pool.MatchesPlatformLabels(classified, entry, pool.MakeSubLookup()) {
			t.Fatalf("invalid fairness fixture: healthy=%v disabled=%v labels=%v", entry.IsHealthy(), entry.IsDisabledBySubscriptions(pool.MakeSubLookup()), pool.MatchesPlatformLabels(classified, entry, pool.MakeSubLookup()))
		}
		return entry
	}
	for i := 0; i < 40; i++ {
		create(i).RecordEgressVerification(ip, time.Now().Add(-6*time.Minute), false)
	}
	pending := create(40)
	intel, ok := s.Lookup(ip)
	if !ok || !intel.Matches(classified.EgressFilter) {
		t.Fatal("missing fixture intelligence")
	}
	var calls, firstChecks atomic.Int32
	observe := func(_ context.Context, entry *node.NodeEntry, _ int) (netip.Addr, error) {
		calls.Add(1)
		if entry == pending {
			firstChecks.Add(1)
		}
		return netip.Addr{}, errors.New("verification unavailable")
	}
	s.scan(context.Background(), pool, observe, nil)
	if calls.Load() != verificationBatch || firstChecks.Load() != 1 || pending.EgressVerification().CheckedAt.IsZero() {
		t.Fatalf("first verification starved: calls=%d first_checks=%d", calls.Load(), firstChecks.Load())
	}
	if pending.EgressVerification().Stable {
		t.Fatal("a failed first verification was marked stable")
	}
}

func TestByIPScanVerifiesWithoutClassificationAndResamplesMismatch(t *testing.T) {
	for _, policy := range []platform.AllocationPolicy{
		platform.AllocationPolicyPreferUnusedIP, platform.AllocationPolicyRoundRobinIP,
		platform.AllocationPolicyRandomIP, platform.AllocationPolicyLeastConnections,
	} {
		for _, outcome := range []string{"stable", "mismatch_first", "mismatch_second", "failure", "outbound_changed"} {
			t.Run(string(policy)+"/"+outcome, func(t *testing.T) {
				s := &Service{}
				pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
				plat := platform.NewPlatform("test", "ByIP", nil, nil)
				plat.AllocationPolicy = policy
				pool.RegisterPlatform(plat)
				raw := []byte(`{"type":"test-by-ip"}`)
				hash := node.HashFromRawOptions(raw)
				pool.AddNodeFromSub(hash, raw, "sub")
				entry, _ := pool.GetEntry(hash)
				outbound := testutil.NewNoopOutbound()
				entry.Outbound.Store(&outbound)
				ip := netip.MustParseAddr("1.1.1.1")
				entry.SetEgressIP(ip)
				entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
				pool.RecordResult(hash, true)
				var calls, resamples atomic.Int32
				observe := func(_ context.Context, got *node.NodeEntry, round int) (netip.Addr, error) {
					if got != entry {
						t.Error("verification changed node instance")
					}
					n := calls.Add(1)
					if round != int(n) {
						t.Errorf("round %d, want %d", round, n)
					}
					if outcome == "failure" {
						return netip.Addr{}, errors.New("probe failed")
					}
					if outcome == "outbound_changed" && n == 1 {
						replacement := testutil.NewNoopOutbound()
						entry.Outbound.Store(&replacement)
					}
					if outcome == "mismatch_first" || (outcome == "mismatch_second" && n == 2) {
						return netip.MustParseAddr("1.0.0.1"), nil
					}
					return ip, nil
				}
				s.scan(context.Background(), pool, observe, func(got node.Hash) {
					if got != hash {
						t.Error("resample changed node")
					}
					resamples.Add(1)
				})
				wantCalls := int32(2)
				if outcome == "failure" || outcome == "mismatch_first" || outcome == "outbound_changed" {
					wantCalls = 1
				}
				wantResamples := int32(0)
				if outcome == "mismatch_first" || outcome == "mismatch_second" {
					wantResamples = 1
				}
				stable := outcome == "stable"
				if entry.EgressDrifted() != (wantResamples == 1) {
					t.Fatal("wrong drift classification")
				}
				if calls.Load() != wantCalls || resamples.Load() != wantResamples || entry.EgressVerification().Stable != stable || plat.View().Contains(hash) != stable {
					t.Fatalf("identity outcome=%s calls=%d resamples=%d stable=%v routable=%v", outcome, calls.Load(), resamples.Load(), entry.EgressVerification().Stable, plat.View().Contains(hash))
				}
				if outcome == "outbound_changed" && !entry.EgressVerification().CheckedAt.IsZero() {
					t.Fatal("outbound generation inherited old verification")
				}
			})
		}
	}
}

func TestByIPServiceColdStartWarmsUpWithoutRoutingOrClassification(t *testing.T) {
	s := &Service{}
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	plat := platform.NewPlatform("test", "ByIP", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.RegisterPlatform(plat)
	raw := []byte(`{"type":"cold-by-ip"}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub")
	entry, _ := pool.GetEntry(hash)
	outbound := testutil.NewNoopOutbound()
	entry.Outbound.Store(&outbound)
	ip := netip.MustParseAddr("1.1.1.1")
	entry.SetEgressIP(ip)
	entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
	pool.RecordResult(hash, true)
	var calls atomic.Int32
	s.Start(pool, func(context.Context, *node.NodeEntry, int) (netip.Addr, error) {
		calls.Add(1)
		return ip, nil
	}, nil)
	t.Cleanup(s.Stop)
	deadline := time.Now().Add(2 * time.Second)
	for !plat.View().Contains(hash) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if calls.Load() != 2 || !entry.EgressVerification().Stable || !plat.View().Contains(hash) {
		t.Fatalf("cold identity did not warm up: calls=%d stable=%v routable=%v", calls.Load(), entry.EgressVerification().Stable, plat.View().Contains(hash))
	}
}

func TestVerificationCompletionLogIsAnonymous(t *testing.T) {
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })
	s := &Service{}
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	plat := platform.NewPlatform("test", "private-platform-label", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.RegisterPlatform(plat)
	raw := []byte(`{"type":"test","server":"192.0.2.9","auth_key":"test-auth-marker"}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "private-subscription-label")
	entry, _ := pool.GetEntry(hash)
	outbound := testutil.NewNoopOutbound()
	entry.Outbound.Store(&outbound)
	ip := netip.MustParseAddr("1.1.1.1")
	entry.SetEgressIP(ip)
	pool.RecordResult(hash, true)
	s.scan(context.Background(), pool, func(context.Context, *node.NodeEntry, int) (netip.Addr, error) {
		return netip.Addr{}, errors.New("test-auth-marker 192.0.2.9 https://test-user:test-auth-marker@example.test")
	}, nil)
	text := output.String()
	digest := sha256.Sum256([]byte(hash.Hex()))
	if !strings.Contains(text, fmt.Sprintf("node=%x", digest[:6])) || !strings.Contains(text, "stable=false") ||
		!strings.Contains(text, "result=probe_error") || !strings.Contains(text, "checked=") || strings.Count(text, "\n") != 1 {
		t.Fatal("missing one bounded verification completion record")
	}
	for _, private := range []string{hash.Hex(), ip.String(), "192.0.2.9", "test-auth-marker", "private-platform-label", "private-subscription-label", "test-user"} {
		if strings.Contains(text, private) {
			t.Fatal("verification completion leaked private source data")
		}
	}
}

func TestScanOrdersPendingBySuccessfulSampleAge(t *testing.T) {
	s := &Service{}
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	plat := platform.NewPlatform("test", "ByIP", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.RegisterPlatform(plat)
	ip := netip.MustParseAddr("1.1.1.1")
	create := func(i int, sample time.Time) *node.NodeEntry {
		raw := []byte(fmt.Sprintf(`{"type":"test","server":"warmup-%d.example"}`, i))
		hash := node.HashFromRawOptions(raw)
		pool.AddNodeFromSub(hash, raw, "sub")
		entry, _ := pool.GetEntry(hash)
		outbound := testutil.NewNoopOutbound()
		entry.Outbound.Store(&outbound)
		entry.SetEgressIP(ip)
		entry.LastEgressUpdate.Store(sample.UnixNano())
		entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
		pool.RecordResult(hash, true)
		return entry
	}
	for i := 0; i < 48; i++ {
		create(i, time.Now())
	}
	historical := create(48, time.Now().Add(-24*time.Hour))
	s.scan(context.Background(), pool, func(context.Context, *node.NodeEntry, int) (netip.Addr, error) {
		return ip, nil
	}, nil)
	if !historical.EgressVerification().Stable {
		t.Fatal("newly recovered inventory displaced the historical pending path")
	}
}

func TestScanRechecksSameIPOutboundOwnerImmediately(t *testing.T) {
	s := &Service{}
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	plat := platform.NewPlatform("test", "ByIP", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.RegisterPlatform(plat)
	raw := []byte(`{"type":"test-owner-recheck"}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub")
	entry, _ := pool.GetEntry(hash)
	first := testutil.NewNoopOutbound()
	entry.Outbound.Store(&first)
	ip := netip.MustParseAddr("1.1.1.1")
	entry.SetEgressIP(ip)
	entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
	pool.RecordResult(hash, true)
	entry.RecordEgressVerification(ip, time.Now(), true)
	second := testutil.NewNoopOutbound()
	entry.Outbound.Store(&second)
	var calls atomic.Int32
	s.scan(context.Background(), pool, func(context.Context, *node.NodeEntry, int) (netip.Addr, error) {
		calls.Add(1)
		return ip, nil
	}, nil)
	if calls.Load() != 2 || !plat.AllowsEgress(entry, ip) || !plat.View().Contains(hash) {
		t.Fatalf("fresh old-owner timestamp suppressed immediate recheck: calls=%d", calls.Load())
	}
}

func TestScanBalancesRenewalBacklogAndRecentDistinctSamples(t *testing.T) {
	s := &Service{}
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	plat := platform.NewPlatform("test", "ByIP", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.RegisterPlatform(plat)
	now := time.Now()
	add := func(id byte, address string, age time.Duration) *node.NodeEntry {
		hash := node.Hash{id}
		pool.AddNodeFromSub(hash, nil, "sub")
		entry, _ := pool.GetEntry(hash)
		out := testutil.NewNoopOutbound()
		entry.Outbound.Store(&out)
		entry.SetEgressIP(netip.MustParseAddr(address))
		entry.LastEgressUpdate.Store(now.Add(-age).UnixNano())
		pool.RecordResult(hash, true)
		return entry
	}
	oldest := add(1, "1.0.0.1", 48*time.Hour)
	for i := byte(2); i <= 20; i++ {
		add(i, "1.0.0.1", 24*time.Hour)
	}
	renew := add(21, "8.8.8.8", time.Hour)
	renew.RecordEgressVerification(renew.GetEgressIP(), now.Add(-50*time.Minute), true)
	fresh := add(22, "1.1.1.1", 15*time.Minute)
	for i := byte(23); i <= 40; i++ {
		add(i, "8.8.4.4", time.Second)
	}
	recovered := add(41, "1.1.1.2", 10*time.Minute)
	recovered.RecordEgressVerification(recovered.GetEgressIP(), now.Add(-20*time.Minute), false)
	for i := byte(42); i <= 50; i++ {
		failed := add(i, fmt.Sprintf("8.8.4.%d", i), 7*time.Minute)
		failed.RecordEgressVerification(failed.GetEgressIP(), now.Add(-6*time.Minute), false)
	}
	var calls atomic.Int32
	s.scan(context.Background(), pool, func(_ context.Context, entry *node.NodeEntry, _ int) (netip.Addr, error) {
		calls.Add(1)
		return entry.GetEgressIP(), nil
	}, nil)
	if calls.Load() != 2*verificationBatch {
		t.Fatalf("observations=%d", calls.Load())
	}
	for _, entry := range []*node.NodeEntry{oldest, renew, fresh, recovered} {
		v := entry.EgressVerification()
		if !v.Stable || v.CheckedAt.Before(now) {
			t.Errorf("missed node %d", entry.Hash[0])
		}
	}
}

func TestVerificationBackoffAndReset(t *testing.T) {
	e := node.NewNodeEntry(node.Hash{1}, nil, time.Now(), 0)
	ip := netip.MustParseAddr("1.1.1.1")
	e.SetEgressIP(ip)
	for _, minutes := range []int{5, 15, 30, 60, 60} {
		e.RecordEgressVerification(ip, time.Now(), false)
		if got := retryDelay(e.EgressVerification().Failures); got != time.Duration(minutes)*time.Minute {
			t.Fatalf("delay %v want %d min", got, minutes)
		}
	}
	e.RecordEgressVerification(ip, time.Now(), true)
	if e.EgressVerification().Failures != 0 {
		t.Fatal("success did not reset")
	}
	e.RecordEgressVerification(ip, time.Now(), false)
	out := testutil.NewNoopOutbound()
	e.Outbound.Store(&out)
	e.RecordEgressVerification(ip, time.Now(), false)
	if e.EgressVerification().Failures != 1 {
		t.Fatal("new outbound inherited failures")
	}
}

func TestColdHintIsOnlyPriority(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	p := platform.NewPlatform("p", "p", nil, nil)
	p.AllocationPolicy = platform.AllocationPolicyRandomIP
	pool.RegisterPlatform(p)
	now := time.Now()
	add := func(id byte, age time.Duration) *node.NodeEntry {
		h := node.Hash{id}
		pool.AddNodeFromSub(h, nil, "sub")
		e, _ := pool.GetEntry(h)
		out := testutil.NewNoopOutbound()
		e.Outbound.Store(&out)
		e.SetEgressIP(netip.AddrFrom4([4]byte{8, 8, 8, id}))
		e.LastEgressUpdate.Store(now.Add(-age).UnixNano())
		e.LatencyTable.Update("example.org", time.Millisecond, time.Minute)
		pool.RecordResult(h, true)
		return e
	}
	add(1, 24*time.Hour)
	add(2, 23*time.Hour)
	for i := byte(3); i < 18; i++ {
		add(i, time.Second)
	}
	warm := add(18, 2*time.Hour)
	warm.RecordEgressVerification(warm.GetEgressIP(), now.Add(-15*time.Minute), true)
	dir := t.TempDir()
	failed := add(19, 0)
	cold := &Service{hints: map[string]int64{
		hintKey(warm.Hash, warm.GetEgressIP()):       warm.EgressVerification().CheckedAt.UnixNano(),
		hintKey(failed.Hash, failed.GetEgressIP()):   -now.UnixNano(),
		hintKey(node.Hash{20}, failed.GetEgressIP()): now.Add(-2 * time.Hour).UnixNano(),
	}}
	cold.saveVerificationHints(dir, now)
	s := &Service{hints: readVerificationHints(dir)}
	if len(s.hints) != 2 {
		t.Fatal("missing hint")
	}
	out := testutil.NewNoopOutbound()
	warm.Outbound.Store(&out)
	pool.RebuildPlatform(p)
	if p.View().Contains(warm.Hash) {
		t.Fatal("hint granted access")
	}
	var calls atomic.Int32
	s.scan(context.Background(), pool, func(_ context.Context, e *node.NodeEntry, _ int) (netip.Addr, error) {
		if e == failed {
			t.Error("repeated a cold failure before fresh alternatives")
		}
		if e == warm {
			calls.Add(1)
			if p.View().Contains(warm.Hash) {
				t.Error("allowed before both rounds")
			}
		}
		return e.GetEgressIP(), nil
	}, nil)
	if calls.Load() != 2 || !p.View().Contains(warm.Hash) {
		t.Fatal("cold hint not reverified", calls.Load())
	}
}

func TestRepeatedFailureIsNotRetriedEarly(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	p := platform.NewPlatform("p", "p", nil, nil)
	p.AllocationPolicy = platform.AllocationPolicyRandomIP
	pool.RegisterPlatform(p)
	h := node.Hash{1}
	pool.AddNodeFromSub(h, nil, "sub")
	e, _ := pool.GetEntry(h)
	out := testutil.NewNoopOutbound()
	e.Outbound.Store(&out)
	ip := netip.MustParseAddr("1.1.1.1")
	e.SetEgressIP(ip)
	pool.RecordResult(h, true)
	for range 2 {
		e.RecordEgressVerification(ip, time.Now().Add(-10*time.Minute), false)
	}
	s := &Service{}
	s.scan(context.Background(), pool, func(context.Context, *node.NodeEntry, int) (netip.Addr, error) {
		t.Error("retried before 15 minutes")
		return ip, nil
	}, nil)
}

func TestDefaultSamplesKeepRequiredBudgetAndPrioritizeUsedNodes(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	def := platform.NewPlatform(platform.DefaultPlatformID, platform.DefaultPlatformName, nil, nil)
	def.AllocationPolicy = platform.AllocationPolicyPreferIdleIP
	pool.RegisterPlatform(def)
	strict := platform.NewPlatform("strict", "strict", nil, []string{"us"})
	strict.AllocationPolicy = platform.AllocationPolicyRandomIP
	pool.RegisterPlatform(strict)
	var used *node.NodeEntry
	for i := byte(1); i <= 16; i++ {
		h := node.Hash{i}
		pool.AddNodeFromSub(h, nil, "sub")
		e, _ := pool.GetEntry(h)
		out := testutil.NewNoopOutbound()
		e.Outbound.Store(&out)
		e.SetEgressIP(netip.AddrFrom4([4]byte{8, 8, 8, i}))
		e.SetEgressRegion("us")
		if i > 12 {
			e.SetEgressRegion("ca")
			used = e
		}
		e.LastEgressUpdate.Store(time.Now().Add(-time.Duration(i) * time.Minute).UnixNano())
		e.LatencyTable.Update("example.org", time.Millisecond, time.Minute)
		pool.RecordResult(h, true)
	}
	pool.RebuildPlatform(def)
	used.LastRouteSuccess.Store(time.Now().UnixNano())
	var required, sampled, resampled atomic.Int32
	s := &Service{}
	s.scan(context.Background(), pool, func(_ context.Context, e *node.NodeEntry, round int) (netip.Addr, error) {
		if round == 1 {
			if e.GetEgressRegion() == "us" {
				// With two workers the fourth start implies at least two completed checks.
				if required.Add(1) == 4 && def.VerifiedView() == nil {
					t.Error("verified pair unavailable while slower checks are still running")
				}
			} else {
				sampled.Add(1)
			}
		}
		if e == used {
			return netip.MustParseAddr("1.1.1.1"), nil
		}
		return e.GetEgressIP(), nil
	}, func(h node.Hash) {
		if h == used.Hash {
			resampled.Add(1)
		}
	})
	if v := def.VerifiedView(); v == nil || v.Size() != verificationBatch+defaultBatch-1 || v.Contains(used.Hash) {
		t.Fatal("default preference should include stable checks from both budgets only")
	}
	if required.Load() != verificationBatch || sampled.Load() != defaultBatch || !used.EgressDrifted() || resampled.Load() != 1 || strict.View().Contains(used.Hash) {
		t.Fatalf("required=%d sampled=%d resampled=%d drifted=%v", required.Load(), sampled.Load(), resampled.Load(), used.EgressDrifted())
	}
}

func TestDefaultDriftRefreshRetainsBackoff(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 4, MaxConsecutiveFailures: func() int { return 3 }})
	def := platform.NewPlatform(platform.DefaultPlatformID, platform.DefaultPlatformName, nil, nil)
	def.AllocationPolicy = platform.AllocationPolicyPreferIdleIP
	pool.RegisterPlatform(def)
	h := node.Hash{1}
	pool.AddNodeFromSub(h, nil, "sub")
	e, _ := pool.GetEntry(h)
	ob := testutil.NewNoopOutbound()
	e.Outbound.Store(&ob)
	ip := netip.MustParseAddr("8.8.8.8")
	e.SetEgressIP(ip)
	e.LatencyTable.Update("example.org", time.Millisecond, time.Minute)
	pool.RecordResult(h, true)
	pool.RebuildPlatform(def)
	e.LastRouteSuccess.Store(time.Now().UnixNano())
	s := &Service{}
	var calls atomic.Int32
	observe := func(_ context.Context, entry *node.NodeEntry, round int) (netip.Addr, error) {
		calls.Add(1)
		return ip.Next(), nil
	}
	s.scan(context.Background(), pool, observe, func(node.Hash) { e.SetEgressIP(ip.Next()) })
	if !e.EgressDrifted() || e.GetEgressIP() != ip.Next() || calls.Load() != 1 {
		t.Fatal("drift did not trigger a refresh")
	}
	s.scan(context.Background(), pool, observe, nil)
	if calls.Load() != 1 || e.EgressVerification().Failures != 1 || e.LastRouteSuccess.Load() != 0 {
		t.Fatal("refresh recycled recent use or bypassed drift backoff")
	}
	replacement := testutil.NewNoopOutbound()
	e.Outbound.Store(&replacement)
	e.LastRouteSuccess.Store(1)
	s.scan(context.Background(), pool, func(ctx context.Context, entry *node.NodeEntry, round int) (netip.Addr, error) {
		e.LastRouteSuccess.Store(2)
		return observe(ctx, entry, round)
	}, nil)
	if e.LastRouteSuccess.Load() != 2 {
		t.Fatal("verification consumed newer traffic")
	}
	if calls.Load() != 3 || !e.EgressVerification().Stable || e.EgressDrifted() {
		t.Fatal("replacement must pass two fresh rounds without inheriting backoff")
	}
}

func TestHintsStayReadableAfterRapidRestarts(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	s := &Service{hints: make(map[string]int64)}
	for i := range 650 {
		stamp := now.Add(-time.Duration(i) * time.Second).UnixNano()
		if i%2 == 1 {
			stamp = -stamp
		}
		s.hints[fmt.Sprintf("%064x", i)] = stamp
	}
	s.saveVerificationHints(dir, now)
	got := readVerificationHints(dir)
	if len(got) != 640 || got[fmt.Sprintf("%064x", 0)] <= 0 || got[fmt.Sprintf("%064x", 639)] >= 0 || got[fmt.Sprintf("%064x", 640)] != 0 {
		t.Fatal("lost recent hints or retained stale records")
	}
}
