package probe

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/topology"
)

func TestProbeResultDoesNotCrossNodeGeneration(t *testing.T) {
	for _, tc := range []struct {
		name, kind                               string
		fail, invalid, outboundOnly, beforeFetch bool
	}{
		{name: "egress_success", kind: "egress"},
		{name: "egress_fetch_failure", kind: "egress", fail: true},
		{name: "egress_parse_failure", kind: "egress", invalid: true},
		{name: "latency_success", kind: "latency"},
		{name: "latency_failure", kind: "latency", fail: true},
		{name: "egress_outbound_replaced", kind: "egress", outboundOnly: true},
		{name: "latency_outbound_replaced", kind: "latency", outboundOnly: true},
		{name: "egress_replaced_before_fetch", kind: "egress", beforeFetch: true},
		{name: "latency_replaced_before_fetch", kind: "latency", beforeFetch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 8, MaxConsecutiveFailures: func() int { return 3 }})
			raw := []byte(`{"type":"probe-generation"}`)
			hash := node.HashFromRawOptions(raw)
			pool.AddNodeFromSub(hash, raw, "sub")
			entry, _ := pool.GetEntry(hash)
			storeOutbound(entry)
			current := entry
			originalIP := netip.MustParseAddr("203.0.113.7")
			replace := func() {
				if tc.outboundOnly {
					storeOutbound(entry)
				} else {
					pool.RemoveNodeFromSub(hash, "sub")
					pool.AddNodeFromSub(hash, raw, "sub")
					current, _ = pool.GetEntry(hash)
					storeOutbound(current)
				}
				current.SetEgressIP(originalIP)
				current.LastEgressUpdate.Store(1)
				current.FailureCount.Store(2)
			}
			calls := 0
			mgr := NewProbeManager(ProbeConfig{Pool: pool,
				ContextFetcher: func(context.Context, node.Hash, string) ([]byte, time.Duration, error) {
					calls++
					if !tc.beforeFetch {
						replace()
					}
					if tc.fail {
						return nil, 0, errors.New("old outbound failed")
					}
					if tc.invalid {
						return []byte("<html>rejected</html>"), time.Millisecond, nil
					}
					return []byte("ip=203.0.113.8\nloc=US\n"), time.Millisecond, nil
				},
				OnProbeEvent: func(string) {
					if tc.beforeFetch {
						replace()
					}
				},
			})
			var err error
			if tc.kind == "egress" {
				_, err = mgr.ProbeEgressSync(hash)
			} else {
				_, err = mgr.ProbeLatencySync(hash)
			}
			if err == nil {
				t.Error("obsolete probe was reported as successful")
			}
			if current.GetEgressIP() != originalIP || current.LastEgressUpdate.Load() != 1 ||
				current.FailureCount.Load() != 2 || current.LastEgressUpdateAttempt.Load() != 0 ||
				current.LastLatencyProbeAttempt.Load() != 0 || current.HasLatency() {
				t.Fatalf("obsolete probe changed current generation: ip=%s failures=%d egress_attempt=%d latency_attempt=%d", current.GetEgressIP(), current.FailureCount.Load(), current.LastEgressUpdateAttempt.Load(), current.LastLatencyProbeAttempt.Load())
			}
			if tc.beforeFetch && calls != 0 {
				t.Fatalf("obsolete entry fetched through replacement: calls=%d", calls)
			}
		})
	}
}

func TestLatencyProbeCancellationDoesNotWriteAttempt(t *testing.T) {
	pool := topology.NewGlobalNodePool(topology.PoolConfig{MaxLatencyTableEntries: 8, MaxConsecutiveFailures: func() int { return 3 }})
	raw := []byte(`{"type":"latency-cancel"}`)
	hash := node.HashFromRawOptions(raw)
	pool.AddNodeFromSub(hash, raw, "sub")
	entry, _ := pool.GetEntry(hash)
	storeOutbound(entry)
	ctx, cancel := context.WithCancel(context.Background())
	mgr := NewProbeManager(ProbeConfig{Pool: pool,
		ContextFetcher: func(context.Context, node.Hash, string) ([]byte, time.Duration, error) {
			cancel()
			return nil, 0, context.Canceled
		},
	})
	mgr.probeCtx = ctx
	if _, err := mgr.ProbeLatencySync(hash); err == nil {
		t.Fatal("canceled latency probe succeeded")
	}
	if entry.LastLatencyProbeAttempt.Load() != 0 || entry.HasLatency() {
		t.Fatal("canceled latency probe changed node samples")
	}
}
