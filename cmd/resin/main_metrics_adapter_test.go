package main

import (
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/testutil"
)

func TestNodePoolStatsAdapter_HealthyNodesRequiresOutbound(t *testing.T) {
	subMgr, pool := newBootstrapTestRuntime(config.NewDefaultRuntimeConfig())
	adapter := &runtimeStatsAdapter{pool: pool}

	enabledSub := subscription.NewSubscription("sub-enabled", "enabled", "https://example.com/enabled", true, false)
	disabledSub := subscription.NewSubscription("sub-disabled", "disabled", "https://example.com/disabled", false, false)
	subMgr.Register(enabledSub)
	subMgr.Register(disabledSub)

	healthyHash := node.HashFromRawOptions([]byte(`{"type":"direct","server":"1.1.1.1","port":443}`))
	healthy := node.NewNodeEntry(healthyHash, nil, time.Now(), 0)
	healthy.AddSubscriptionID(enabledSub.ID)
	enabledSub.ManagedNodes().StoreNode(healthyHash, subscription.ManagedNode{Tags: []string{"healthy"}})
	healthyOb := testutil.NewNoopOutbound()
	healthy.Outbound.Store(&healthyOb)
	healthy.SetEgressIP(netip.MustParseAddr("203.0.113.10"))
	pool.LoadNodeFromBootstrap(healthy)

	noOutboundHash := node.HashFromRawOptions([]byte(`{"type":"direct","server":"2.2.2.2","port":443}`))
	noOutbound := node.NewNodeEntry(noOutboundHash, nil, time.Now(), 0)
	noOutbound.AddSubscriptionID(enabledSub.ID)
	enabledSub.ManagedNodes().StoreNode(noOutboundHash, subscription.ManagedNode{Tags: []string{"no-outbound"}})
	noOutbound.SetEgressIP(netip.MustParseAddr("203.0.113.10"))
	pool.LoadNodeFromBootstrap(noOutbound)

	circuitOpenHash := node.HashFromRawOptions([]byte(`{"type":"direct","server":"3.3.3.3","port":443}`))
	circuitOpen := node.NewNodeEntry(circuitOpenHash, nil, time.Now(), 0)
	circuitOpen.AddSubscriptionID(enabledSub.ID)
	enabledSub.ManagedNodes().StoreNode(circuitOpenHash, subscription.ManagedNode{Tags: []string{"circuit-open"}})
	circuitOpenOb := testutil.NewNoopOutbound()
	circuitOpen.Outbound.Store(&circuitOpenOb)
	circuitOpen.SetEgressIP(netip.MustParseAddr("203.0.113.11"))
	circuitOpen.CircuitOpenSince.Store(time.Now().UnixNano())
	pool.LoadNodeFromBootstrap(circuitOpen)

	disabledHash := node.HashFromRawOptions([]byte(`{"type":"direct","server":"4.4.4.4","port":443}`))
	disabled := node.NewNodeEntry(disabledHash, nil, time.Now(), 0)
	disabled.AddSubscriptionID(disabledSub.ID)
	disabledSub.ManagedNodes().StoreNode(disabledHash, subscription.ManagedNode{Tags: []string{"disabled"}})
	disabledOb := testutil.NewNoopOutbound()
	disabled.Outbound.Store(&disabledOb)
	disabled.SetEgressIP(netip.MustParseAddr("203.0.113.12"))
	pool.LoadNodeFromBootstrap(disabled)

	if got, want := adapter.NodeCounts().Healthy, 1; got != want {
		t.Fatalf("healthy_nodes: got %d, want %d", got, want)
	}
	if got, want := adapter.UniqueHealthyEgressIPCount(), 1; got != want {
		t.Fatalf("unique_healthy_egress_ips: got %d, want %d", got, want)
	}

	if due, expired, only, _, _ := adapter.EgressAgeStats(""); due != 0 || expired != 1 || only != 1 {
		t.Fatalf("age %d %d %d", due, expired, only)
	}
	noOutbound.Outbound.Store(&healthyOb)
	for _, e := range []*node.NodeEntry{healthy, noOutbound, circuitOpen, disabled} {
		e.RecordEgressVerification(e.GetEgressIP(), time.Now(), true)
	}
	if _, _, _, _, count := adapter.EgressAgeStats(""); count != 1 {
		t.Fatalf("verified distinct healthy IPs: %d", count)
	}
	healthy.RecordEgressVerification(healthy.GetEgressIP(), time.Now().Add(-time.Hour), true)
	noOutbound.RecordEgressVerification(noOutbound.GetEgressIP(), time.Now(), false)
	if _, _, _, _, count := adapter.EgressAgeStats(""); count != 0 {
		t.Fatalf("counted expired or unstable IPs: %d", count)
	}
	noOutbound.LastEgressUpdate.Store(time.Now().UnixNano())
	noOutbound.LastEgressRecheckSuccess.Store(time.Now().UnixNano())
	if _, _, _, got, _ := adapter.EgressAgeStats(""); got != 1 {
		t.Fatalf("recheck count %d", got)
	}
	noOutbound.LastEgressRecheckSuccess.Store(time.Now().Add(-16 * time.Minute).UnixNano())
	if _, _, _, got, _ := adapter.EgressAgeStats(""); got != 0 {
		t.Fatalf("old recheck counted %d", got)
	}
	if _, expired, only, _, _ := adapter.EgressAgeStats(""); expired != 1 || only != 0 {
		t.Fatalf("fresh sibling ignored %d %d", expired, only)
	}
	adapter.egressInterval = func() time.Duration { return time.Minute }
	noOutbound.LastEgressUpdate.Store(time.Now().Add(-90 * time.Second).UnixNano())
	if due, expired, only, _, _ := adapter.EgressAgeStats(""); due != 1 || expired != 1 || only != 0 {
		t.Fatalf("hot interval %d %d %d", due, expired, only)
	}
}

func TestByIPRoutableStatsRejectStaleCachedView(t *testing.T) {
	subs, pool := newBootstrapTestRuntime(config.NewDefaultRuntimeConfig())
	sub := subscription.NewSubscription("sub", "test", "", true, false)
	subs.Register(sub)
	raw := []byte(`{"type":"by-ip-stats"}`)
	hash := node.HashFromRawOptions(raw)
	sub.ManagedNodes().StoreNode(hash, subscription.ManagedNode{})
	pool.AddNodeFromSub(hash, raw, sub.ID)
	entry, _ := pool.GetEntry(hash)
	outbound := testutil.NewNoopOutbound()
	entry.Outbound.Store(&outbound)
	entry.SetEgressIP(netip.MustParseAddr("1.1.1.1"))
	entry.LatencyTable.Update("example.com", time.Millisecond, time.Minute)
	pool.RecordResult(hash, true)
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
	plat := platform.NewPlatform("by-ip-stats", "ByIP stats", nil, nil)
	plat.AllocationPolicy = platform.AllocationPolicyPreferUnusedIP
	pool.BuildAndRegisterPlatform(plat)
	adapter := &runtimeStatsAdapter{pool: pool}
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), false)
	if count, _ := adapter.RoutableNodeCount(plat.ID); count != 0 {
		t.Fatal("pending cached ByIP view counted as eligible")
	}
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now(), true)
	if count, _ := adapter.RoutableNodeCount(plat.ID); count != 1 {
		t.Fatal("stable ByIP node disappeared from stats")
	}
	entry.RecordEgressVerification(entry.GetEgressIP(), time.Now().Add(-platform.EgressVerificationTTL), true)
	if count, _ := adapter.RoutableNodeCount(plat.ID); count != 0 {
		t.Fatal("expired cached ByIP view counted as eligible")
	}
}

func TestNodeCountsSlowRecovery(t *testing.T) {
	mgr, pool := newBootstrapTestRuntime(config.NewDefaultRuntimeConfig())
	adapter := &runtimeStatsAdapter{pool: pool}
	enabled := subscription.NewSubscription("a", "a", "", true, false)
	disabled := subscription.NewSubscription("b", "b", "", false, false)
	mgr.Register(enabled)
	mgr.Register(disabled)
	now := time.Now()
	var shared *node.NodeEntry
	for _, kind := range []string{"shared", "disabled", "building", "recent", "previously_successful"} {
		hash := node.HashFromRawOptions([]byte(kind))
		entry := node.NewNodeEntry(hash, nil, now, 0)
		entry.AddSubscriptionID(disabled.ID)
		disabled.ManagedNodes().StoreNode(hash, subscription.ManagedNode{})
		if kind != "disabled" {
			entry.AddSubscriptionID(enabled.ID)
			enabled.ManagedNodes().StoreNode(hash, subscription.ManagedNode{})
		}
		if kind != "building" {
			ob := testutil.NewNoopOutbound()
			entry.Outbound.Store(&ob)
		}
		entry.CircuitOpenSince.Store(now.Add(-24 * time.Hour).UnixNano())
		entry.LastEgressUpdateAttempt.Store(now.UnixNano())
		switch kind {
		case "shared":
			shared = entry
		case "recent":
			entry.LastEgressUpdateAttempt.Add(-1)
		case "previously_successful":
			entry.LastEgressUpdate.Store(now.Add(-48 * time.Hour).UnixNano())
		}
		pool.LoadNodeFromBootstrap(entry)
	}
	if counts := adapter.NodeCounts(); counts.Total != 5 || counts.Healthy != 0 || counts.SlowRecovery != 1 {
		t.Fatalf("before recovery: %+v", counts)
	}
	shared.LastEgressUpdate.Store(now.UnixNano())
	shared.CircuitOpenSince.Store(0)
	if counts := adapter.NodeCounts(); counts.Total != 5 || counts.Healthy != 1 || counts.SlowRecovery != 0 {
		t.Fatalf("after recovery: %+v", counts)
	}
}
