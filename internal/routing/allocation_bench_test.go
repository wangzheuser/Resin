package routing

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/testutil"
)

func benchmarkPool(n, unique int) *routerTestPool {
	pool := newRouterTestPool()
	ob := testutil.NewNoopOutbound()
	now := time.Now()
	for i := 1; i <= n; i++ {
		var h node.Hash
		binary.LittleEndian.PutUint64(h[:], uint64(i))
		ip := [4]byte{}
		binary.BigEndian.PutUint32(ip[:], 0x0a000000+uint32(i%unique))
		e := node.NewNodeEntry(h, nil, now, 1)
		e.AddSubscriptionID("test")
		e.Outbound.Store(&ob)
		e.SetEgressIP(netip.AddrFrom4(ip))
		e.RecordEgressVerification(e.GetEgressIP(), now, true)
		e.LatencyTable.LoadEntry("example.com", node.DomainLatencyStats{Ewma: time.Millisecond, LastUpdated: now})
		pool.addEntry(h, e)
	}
	return pool
}

func BenchmarkAllocation(b *testing.B) {
	for _, n := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			pool := benchmarkPool(n, n/10)
			for _, policy := range []platform.AllocationPolicy{"BALANCED", "PREFER_LOW_LATENCY", "PREFER_IDLE_IP", "PREFER_UNUSED_IP", "ROUND_ROBIN_IP", "RANDOM_IP", "LEAST_CONNECTIONS"} {
				if !policy.IsValid() {
					continue
				}
				plat := newTestPlatform("p", "bench")
				plat.AllocationPolicy = policy
				pool.addPlatform(plat)
				pool.rebuildPlatformView(plat)
				r := newTestRouter(pool, nil)
				b.Run(string(policy), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := r.RouteRequest(plat.Name, "", "example.com"); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
