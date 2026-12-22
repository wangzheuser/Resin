package platform

import (
	"math/rand/v2"
	"net/netip"
	"testing"

	"github.com/Resinat/Resin/internal/node"
)

func TestEgressIndexAgainstReference(t *testing.T) {
	for _, policy := range []AllocationPolicy{AllocationPolicyRandomIP, AllocationPolicyRoundRobinIP, AllocationPolicyPreferUnusedIP, AllocationPolicyLeastConnections} {
		t.Run(string(policy), func(t *testing.T) {
			x := newEgressIndex(policy)
			rng := rand.New(rand.NewPCG(1, 2))
			expected := map[node.Hash]netip.Addr{}
			for i := range 2000 {
				h := node.Hash{byte(1 + rng.IntN(100))}
				var ip netip.Addr
				if rng.IntN(4) > 0 {
					ip = netip.AddrFrom4([4]byte{192, 0, 2, byte(1 + rng.IntN(50))})
					expected[h] = ip
				} else {
					delete(expected, h)
				}
				x.set(h, ip)
				x.UpdateLoad(ip, int64(rng.IntN(10)), true)
				if len(x.byNode) != len(expected) || len(x.slots) != len(x.byIP) {
					t.Fatalf("size mismatch at step %d", i)
				}
				seen := 0
				for j, b := range x.slots {
					if b.slot != j || b != x.byIP[b.IP] || len(b.nodes) == 0 {
						t.Fatal("invalid slot")
					}
					if x.ranked() && j > 0 && x.slots.Less(j, (j-1)/2) {
						t.Fatal("heap order")
					}
					for k, n := range b.nodes {
						if b.IP != expected[n] || x.byNode[n] != (member{b, k}) {
							t.Fatal("invalid reverse index")
						}
						seen++
					}
				}
				if seen != len(expected) {
					t.Fatal("lost member")
				}
			}
		})
	}
}

func TestEgressIndexLegacyView(t *testing.T) {
	p := NewPlatform("id", "legacy", nil, nil)
	p.AllocationPolicy = AllocationPolicyPreferIdleIP
	p.FullRebuild(func(fn func(node.Hash, *node.NodeEntry) bool) {
		fn(node.Hash{1}, makeFullyRoutableEntry(node.Hash{1}, "s"))
	}, alwaysLookup, usGeoLookup)
	if p.EgressIndex() != nil || p.View().Size() != 1 {
		t.Fatal("legacy view should not allocate IP buckets")
	}
}
