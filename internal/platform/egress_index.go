package platform

import (
	"container/heap"
	"math/rand/v2"
	"net/netip"
	"slices"
	"sync"

	"github.com/Resinat/Resin/internal/node"
)

// EgressIndex belongs to one published view. Only the platform edits membership.
type EgressIndex struct {
	mu      sync.RWMutex
	policy  AllocationPolicy
	byNode  map[node.Hash]member
	byIP    map[netip.Addr]*ipBucket
	slots   ipSlots
	version uint64
	seq     uint64
}

type member struct {
	bucket *ipBucket
	pos    int
}

type ipBucket struct {
	IPChoice
	nodes []node.Hash
	slot  int
}

// IPChoice is a value snapshot, never a pointer to mutable membership.
type IPChoice struct {
	IP    netip.Addr
	Load  int64
	Order uint64
}

func (a IPChoice) Before(b IPChoice) bool {
	return a.Load < b.Load || a.Load == b.Load && a.Order < b.Order
}

type ipSlots []*ipBucket

func (s ipSlots) Len() int           { return len(s) }
func (s ipSlots) Less(i, j int) bool { return s[i].Before(s[j].IPChoice) }
func (s ipSlots) Swap(i, j int)      { s[i], s[j] = s[j], s[i]; s[i].slot = i; s[j].slot = j }
func (s *ipSlots) Push(x any)        { b := x.(*ipBucket); b.slot = len(*s); *s = append(*s, b) }
func (s *ipSlots) Pop() any {
	i := len(*s) - 1
	b := (*s)[i]
	(*s)[i] = nil
	*s = (*s)[:i]
	return b
}

func newEgressIndex(policy AllocationPolicy) *EgressIndex {
	return &EgressIndex{policy: policy, byNode: make(map[node.Hash]member), byIP: make(map[netip.Addr]*ipBucket)}
}

func (x *EgressIndex) ranked() bool {
	return x.policy == AllocationPolicyPreferUnusedIP || x.policy == AllocationPolicyLeastConnections
}

// Only called on an unpublished full rebuild.
func (x *EgressIndex) initOrder() {
	if x.policy == AllocationPolicyRoundRobinIP {
		slices.SortFunc(x.slots, func(a, b *ipBucket) int { return a.IP.Compare(b.IP) })
		for i, b := range x.slots {
			b.slot = i
		}
	}
}

func (x *EgressIndex) set(h node.Hash, ip netip.Addr) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if m, ok := x.byNode[h]; ok {
		b := m.bucket
		if b.IP == ip {
			return
		}
		last := len(b.nodes) - 1
		if m.pos != last {
			moved := b.nodes[last]
			b.nodes[m.pos] = moved
			x.byNode[moved] = member{b, m.pos}
		}
		b.nodes = b.nodes[:last]
		delete(x.byNode, h)
		if last == 0 {
			delete(x.byIP, b.IP)
			if x.ranked() {
				heap.Remove(&x.slots, b.slot)
			} else {
				x.slots.Swap(b.slot, len(x.slots)-1)
				x.slots.Pop()
			}
		}
	} else if !ip.IsValid() {
		return
	}
	x.version++
	if !ip.IsValid() {
		return
	}
	b := x.byIP[ip]
	if b == nil {
		b = &ipBucket{IPChoice: IPChoice{IP: ip}}
		x.byIP[ip] = b
		if x.ranked() {
			heap.Push(&x.slots, b)
		} else {
			x.slots.Push(b)
		}
	}
	x.byNode[h] = member{b, len(b.nodes)}
	b.nodes = append(b.nodes, h)
}

// UpdateLoad is called under the platform's routing lock. Newly added IPs
// start at the lower bound zero and are reconciled before selection.
func (x *EgressIndex) UpdateLoad(ip netip.Addr, load int64, selected bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if b := x.byIP[ip]; b != nil && x.ranked() && (b.Load != load || selected) {
		b.Load = load
		if selected {
			x.seq++
			b.Order = x.seq
		}
		heap.Fix(&x.slots, b.slot)
	}
}

func (x *EgressIndex) start(last netip.Addr) int {
	if x.policy == AllocationPolicyRoundRobinIP {
		if b := x.byIP[last]; b != nil {
			return (b.slot + 1) % len(x.slots)
		}
	}
	return 0
}

// First returns at most two tied heap minima, or one random/round-robin IP.
func (x *EgressIndex) First(last netip.Addr) (a, b IPChoice, version uint64) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	n := len(x.slots)
	if n == 0 {
		return a, b, x.version
	}
	i := x.start(last)
	if x.policy == AllocationPolicyRandomIP {
		i = rand.IntN(n)
	}
	a = x.slots[i].IPChoice
	if x.policy == AllocationPolicyLeastConnections && n > 1 {
		j := 1
		if n > 2 && x.slots.Less(2, 1) {
			j = 2
		}
		if x.slots[j].Load == a.Load {
			b = x.slots[j].IPChoice
		}
	}
	return a, b, x.version
}

// Snapshot is the exceptional path for excluded or stale candidates.
func (x *EgressIndex) Snapshot(last netip.Addr) ([]IPChoice, uint64) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	start := x.start(last)
	out := make([]IPChoice, len(x.slots))
	for i := range out {
		out[i] = x.slots[(start+i)%len(out)].IPChoice
	}
	return out, x.version
}

func (x *EgressIndex) Current(version uint64, h node.Hash, ip netip.Addr) bool {
	x.mu.RLock()
	defer x.mu.RUnlock()
	m, ok := x.byNode[h]
	return ok && m.bucket.IP == ip && version == x.version
}

func (x *EgressIndex) Sample(ip netip.Addr) (node.Hash, node.Hash) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	b := x.byIP[ip]
	if b == nil {
		return node.Zero, node.Zero
	}
	n := len(b.nodes)
	if n == 1 {
		return b.nodes[0], node.Zero
	}
	i := rand.IntN(n)
	j := (i + 1 + rand.IntN(n-1)) % n
	return b.nodes[i], b.nodes[j]
}

func (x *EgressIndex) Members(ip netip.Addr) []node.Hash {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if b := x.byIP[ip]; b != nil {
		return slices.Clone(b.nodes)
	}
	return nil
}
