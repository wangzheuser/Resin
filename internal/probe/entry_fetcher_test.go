package probe

import (
	"context"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/topology"
)

func TestEntryContextFetcherUsesCapturedEntryAndTakesPrecedence(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		MaxLatencyTableEntries: 8, MaxConsecutiveFailures: func() int { return 3 },
	})
	raw := []byte(`{"type":"entry-fetcher"}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub")
	entry, _ := pool.GetEntry(hash)
	storeOutbound(entry)
	calls := 0
	mgr := NewProbeManager(ProbeConfig{Pool: pool,
		EntryContextFetcher: func(ctx context.Context, got *node.NodeEntry, url string) ([]byte, time.Duration, error) {
			if got != entry || ctx.Err() != nil {
				t.Fatal("fetcher did not receive the captured live instance")
			}
			calls++
			return []byte("ip=203.0.113.8\nloc=US\n"), time.Millisecond, nil
		},
		ContextFetcher: func(context.Context, node.Hash, string) ([]byte, time.Duration, error) {
			t.Fatal("hash fetcher took precedence over instance fetcher")
			return nil, 0, nil
		},
		Fetcher: func(node.Hash, string) ([]byte, time.Duration, error) {
			t.Fatal("legacy fetcher took precedence over instance fetcher")
			return nil, 0, nil
		},
	})
	if _, err := mgr.ProbeEgressSync(hash); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ProbeLatencySync(hash); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || !entry.HasLatency() || entry.GetEgressIP().String() != "203.0.113.8" {
		t.Fatalf("instance fetcher did not preserve successful samples: calls=%d", calls)
	}
}
