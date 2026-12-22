package platform

import (
	"slices"
	"strings"
)

// AllocationPolicy controls how routing selects a node for a new allocation.
type AllocationPolicy string

const (
	AllocationPolicyBalanced         AllocationPolicy = "BALANCED"
	AllocationPolicyPreferLowLatency AllocationPolicy = "PREFER_LOW_LATENCY"
	AllocationPolicyPreferIdleIP     AllocationPolicy = "PREFER_IDLE_IP"
	AllocationPolicyPreferUnusedIP   AllocationPolicy = "PREFER_UNUSED_IP"
	AllocationPolicyRoundRobinIP     AllocationPolicy = "ROUND_ROBIN_IP"
	AllocationPolicyRandomIP         AllocationPolicy = "RANDOM_IP"
	AllocationPolicyLeastConnections AllocationPolicy = "LEAST_CONNECTIONS"
)

var allocationPolicies = []AllocationPolicy{
	AllocationPolicyBalanced, AllocationPolicyPreferLowLatency, AllocationPolicyPreferIdleIP,
	AllocationPolicyPreferUnusedIP, AllocationPolicyRoundRobinIP, AllocationPolicyRandomIP, AllocationPolicyLeastConnections,
}

func AllocationPolicyOptions() string {
	values := make([]string, len(allocationPolicies))
	for i, p := range allocationPolicies {
		values[i] = string(p)
	}
	return strings.Join(values, ", ")
}

func (p AllocationPolicy) ByIP() bool {
	switch p {
	case AllocationPolicyPreferUnusedIP, AllocationPolicyRoundRobinIP, AllocationPolicyRandomIP, AllocationPolicyLeastConnections:
		return true
	}
	return false
}

// ParseAllocationPolicy normalizes external string input into a supported policy.
// Unknown values fall back to BALANCED for compatibility.
func ParseAllocationPolicy(raw string) AllocationPolicy {
	p := AllocationPolicy(raw)
	if p.IsValid() {
		return p
	}
	return AllocationPolicyBalanced
}

func (p AllocationPolicy) IsValid() bool {
	return slices.Contains(allocationPolicies, p)
}
