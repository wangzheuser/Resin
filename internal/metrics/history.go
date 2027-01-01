package metrics

import (
	"encoding/json"
	"fmt"
	"sort"
)

func (m *Manager) prepareHistoryRead() (*metricWindow, error) {
	if m.repo == nil {
		return nil, fmt.Errorf("metrics repo is nil")
	}
	w := m.advance()
	m.flushPendingTasks("[metrics] history-triggered persistence failed, will retry next tick")
	if _, ok := m.peekPendingTask(); ok {
		return nil, fmt.Errorf("metrics persistence pending")
	}
	return w, nil
}

func (m *Manager) QueryHistoryTraffic(fromUnix, toUnix int64) ([]TrafficBucketRow, error) {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w, err := m.prepareHistoryRead()
	if err != nil {
		return nil, err
	}
	rows, err := m.repo.QueryTraffic(fromUnix, toUnix)
	if err != nil {
		return nil, err
	}

	snap := w.snapshot("")
	currentBucketStart, currentIngress, currentEgress := w.start, snap.IngressBytes, snap.EgressBytes
	if bucketInRangeUnix(currentBucketStart, fromUnix, toUnix) {
		merged := false
		for i := range rows {
			if rows[i].BucketStartUnix != currentBucketStart {
				continue
			}
			rows[i].IngressBytes += currentIngress
			rows[i].EgressBytes += currentEgress
			merged = true
			break
		}
		if !merged {
			rows = append(rows, TrafficBucketRow{
				BucketStartUnix: currentBucketStart,
				IngressBytes:    currentIngress,
				EgressBytes:     currentEgress,
			})
			sort.Slice(rows, func(i, j int) bool { return rows[i].BucketStartUnix < rows[j].BucketStartUnix })
		}
	}
	return rows, nil
}

func (m *Manager) QueryHistoryRequests(fromUnix, toUnix int64, platformID string) ([]RequestBucketRow, error) {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w, err := m.prepareHistoryRead()
	if err != nil {
		return nil, err
	}
	rows, err := m.repo.QueryRequests(fromUnix, toUnix, platformID)
	if err != nil {
		return nil, err
	}

	snap := w.snapshot(platformID)
	currentBucketStart, currentTotal, currentSuccess := w.start, snap.Requests, snap.SuccessRequests
	if bucketInRangeUnix(currentBucketStart, fromUnix, toUnix) {
		merged := false
		for i := range rows {
			if rows[i].BucketStartUnix != currentBucketStart {
				continue
			}
			rows[i].TotalRequests += currentTotal
			rows[i].SuccessRequests += currentSuccess
			if rows[i].SuccessRequests > rows[i].TotalRequests {
				rows[i].SuccessRequests = rows[i].TotalRequests
			}
			merged = true
			break
		}
		if !merged {
			rows = append(rows, RequestBucketRow{
				BucketStartUnix: currentBucketStart,
				PlatformID:      platformID,
				TotalRequests:   currentTotal,
				SuccessRequests: currentSuccess,
			})
			sort.Slice(rows, func(i, j int) bool { return rows[i].BucketStartUnix < rows[j].BucketStartUnix })
		}
	}
	return rows, nil
}

func (m *Manager) QueryHistoryAccessLatency(fromUnix, toUnix int64, platformID string) ([]AccessLatencyBucketRow, error) {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w, err := m.prepareHistoryRead()
	if err != nil {
		return nil, err
	}
	rows, err := m.repo.QueryAccessLatency(fromUnix, toUnix, platformID)
	if err != nil {
		return nil, err
	}

	currentBucketStart := w.start
	currentBuckets := w.snapshot(platformID).LatencyBuckets
	if bucketInRangeUnix(currentBucketStart, fromUnix, toUnix) {
		merged := false
		for i := range rows {
			if rows[i].BucketStartUnix != currentBucketStart {
				continue
			}
			persisted := decodeLatencyBucketsJSON(rows[i].BucketsJSON)
			rows[i].BucketsJSON = encodeLatencyBucketsJSON(mergeLatencyBuckets(persisted, currentBuckets))
			merged = true
			break
		}
		if !merged {
			rows = append(rows, AccessLatencyBucketRow{
				BucketStartUnix: currentBucketStart,
				PlatformID:      platformID,
				BucketsJSON:     encodeLatencyBucketsJSON(currentBuckets),
			})
			sort.Slice(rows, func(i, j int) bool { return rows[i].BucketStartUnix < rows[j].BucketStartUnix })
		}
	}
	return rows, nil
}

func (m *Manager) QueryHistoryProbes(fromUnix, toUnix int64) ([]ProbeBucketRow, error) {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w, err := m.prepareHistoryRead()
	if err != nil {
		return nil, err
	}
	rows, err := m.repo.QueryProbes(fromUnix, toUnix)
	if err != nil {
		return nil, err
	}

	snap := w.snapshot("")
	currentBucketStart, currentTotal := w.start, snap.ProbeEgress+snap.ProbeLatency
	if bucketInRangeUnix(currentBucketStart, fromUnix, toUnix) {
		merged := false
		for i := range rows {
			if rows[i].BucketStartUnix != currentBucketStart {
				continue
			}
			rows[i].TotalCount += currentTotal
			merged = true
			break
		}
		if !merged {
			rows = append(rows, ProbeBucketRow{
				BucketStartUnix: currentBucketStart,
				TotalCount:      currentTotal,
			})
			sort.Slice(rows, func(i, j int) bool { return rows[i].BucketStartUnix < rows[j].BucketStartUnix })
		}
	}
	return rows, nil
}

func (m *Manager) QueryHistoryNodePool(fromUnix, toUnix int64) ([]NodePoolBucketRow, error) {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w, err := m.prepareHistoryRead()
	if err != nil {
		return nil, err
	}
	rows, err := m.repo.QueryNodePool(fromUnix, toUnix)
	if err != nil {
		return nil, err
	}

	currentBucketStart := w.start
	if m.runtimeStats != nil && bucketInRangeUnix(currentBucketStart, fromUnix, toUnix) {
		nodes := m.runtimeStats.NodeCounts()
		totalNodes, healthyNodes := nodes.Total, nodes.Healthy
		egressIPCount := m.runtimeStats.EgressIPCount()
		merged := false
		for i := range rows {
			if rows[i].BucketStartUnix != currentBucketStart {
				continue
			}
			// Node-pool is a point-in-time snapshot; in-memory values override.
			rows[i].TotalNodes = totalNodes
			rows[i].HealthyNodes = healthyNodes
			rows[i].EgressIPCount = egressIPCount
			merged = true
			break
		}
		if !merged {
			rows = append(rows, NodePoolBucketRow{
				BucketStartUnix: currentBucketStart,
				TotalNodes:      totalNodes,
				HealthyNodes:    healthyNodes,
				EgressIPCount:   egressIPCount,
			})
			sort.Slice(rows, func(i, j int) bool { return rows[i].BucketStartUnix < rows[j].BucketStartUnix })
		}
	}
	return rows, nil
}

func (m *Manager) QueryHistoryLeaseLifetime(fromUnix, toUnix int64, platformID string) ([]LeaseLifetimeBucketRow, error) {
	m.historyMu.Lock()
	defer m.historyMu.Unlock()
	w, err := m.prepareHistoryRead()
	if err != nil {
		return nil, err
	}
	rows, err := m.repo.QueryLeaseLifetime(fromUnix, toUnix, platformID)
	if err != nil {
		return nil, err
	}

	currentBucketStart, samples := w.start, w.leaseSamples(platformID)
	currentSampleCount := len(samples)
	currentP1, currentP5, currentP50 := computePercentiles(samples)
	if bucketInRangeUnix(currentBucketStart, fromUnix, toUnix) {
		merged := false
		for i := range rows {
			if rows[i].BucketStartUnix != currentBucketStart {
				continue
			}
			rows[i].Incomplete = rows[i].Incomplete || w.incomplete.Load() || (rows[i].SampleCount > 0 && currentSampleCount > 0)
			if rows[i].SampleCount == 0 && currentSampleCount > 0 {
				rows[i].SampleCount = currentSampleCount
				rows[i].P1Ms = currentP1
				rows[i].P5Ms = currentP5
				rows[i].P50Ms = currentP50
			}
			merged = true
			break
		}
		if !merged {
			rows = append(rows, LeaseLifetimeBucketRow{
				BucketStartUnix: currentBucketStart,
				PlatformID:      platformID,
				SampleCount:     currentSampleCount, Incomplete: w.incomplete.Load(),
				P1Ms:  currentP1,
				P5Ms:  currentP5,
				P50Ms: currentP50,
			})
			sort.Slice(rows, func(i, j int) bool { return rows[i].BucketStartUnix < rows[j].BucketStartUnix })
		}
	}
	return rows, nil
}

func bucketInRangeUnix(bucketStartUnix, fromUnix, toUnix int64) bool {
	return bucketStartUnix >= fromUnix && bucketStartUnix <= toUnix
}

func decodeLatencyBucketsJSON(raw string) []int64 {
	if raw == "" {
		return nil
	}
	var buckets []int64
	_ = json.Unmarshal([]byte(raw), &buckets)
	return buckets
}

func encodeLatencyBucketsJSON(buckets []int64) string {
	payload, err := json.Marshal(buckets)
	if err != nil {
		return "[]"
	}
	return string(payload)
}

func mergeLatencyBuckets(base, delta []int64) []int64 {
	// Never add counts across incompatible bucket layouts after a restart.
	if len(base) > 0 && len(base) != len(delta) {
		return base
	}
	out := make([]int64, len(delta))
	copy(out, base)
	for i := range delta {
		out[i] += delta[i]
	}
	return out
}
