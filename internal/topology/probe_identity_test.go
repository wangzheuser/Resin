package topology

import (
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/testutil"
)

func TestProbeFeedbackForEntryIgnoresRemovedGeneration(t *testing.T) {
	calls := 0
	pool := NewGlobalNodePool(PoolConfig{MaxLatencyTableEntries: 8,
		MaxConsecutiveFailures: func() int { return 3 },
		OnNodeDynamicChanged:   func(node.Hash) { calls++ },
	})
	raw := []byte(`{"type":"feedback-generation"}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub")
	old, _ := pool.GetEntry(hash)
	oldOutbound := testutil.NewNoopOutbound()
	old.Outbound.Store(&oldOutbound)
	pool.RemoveNodeFromSub(hash, "sub")
	pool.AddNodeFromSub(hash, raw, "sub")
	current, _ := pool.GetEntry(hash)
	currentOutbound := testutil.NewNoopOutbound()
	current.Outbound.Store(&currentOutbound)
	if old == current {
		t.Fatal("node generation did not change")
	}
	ip := netip.MustParseAddr("203.0.113.8")
	latency := time.Millisecond
	pool.RecordResultForEntry(old, &oldOutbound, false)
	pool.UpdateNodeEgressIPForEntry(old, &oldOutbound, &ip, nil)
	pool.RecordLatencyForEntry(old, &oldOutbound, "cloudflare.com", &latency)
	pool.RecordResultForEntry(nil, &oldOutbound, false)
	pool.UpdateNodeEgressIPForEntry(nil, &oldOutbound, &ip, nil)
	pool.RecordLatencyForEntry(nil, &oldOutbound, "cloudflare.com", &latency)
	pool.RecordResultForEntry(current, &oldOutbound, false)
	pool.UpdateNodeEgressIPForEntry(current, &oldOutbound, &ip, nil)
	pool.RecordLatencyForEntry(current, &oldOutbound, "cloudflare.com", &latency)
	if calls != 0 || current.FailureCount.Load() != 0 || current.GetEgressIP().IsValid() ||
		current.LastEgressUpdateAttempt.Load() != 0 || current.LastLatencyProbeAttempt.Load() != 0 || current.HasLatency() {
		t.Fatal("obsolete feedback reached the new node generation")
	}
	pool.RecordResultForEntry(current, &currentOutbound, false)
	pool.UpdateNodeEgressIPForEntry(current, &currentOutbound, &ip, nil)
	pool.RecordLatencyForEntry(current, &currentOutbound, "cloudflare.com", &latency)
	if calls == 0 || current.FailureCount.Load() != 1 || current.GetEgressIP() != ip || !current.HasLatency() {
		t.Fatal("current-generation feedback was not applied")
	}
}
