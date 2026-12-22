package metrics

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Resinat/Resin/internal/proxy"
)

func windowManager(t *testing.T) *Manager {
	t.Helper()
	repo, err := NewMetricsRepo(filepath.Join(t.TempDir(), "metrics.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { repo.Close() })
	return NewManager(ManagerConfig{Repo: repo, BucketSeconds: 3600})
}

func TestHistoryEventBuckets(t *testing.T) {
	m := windowManager(t)
	start := m.current.Load().start
	now := time.Unix(start+3600, -1)
	m.now = func() time.Time { return now }
	record := func(ok bool) {
		m.OnRequestFinished(proxy.RequestFinishedEvent{PlatformID: "a", NetOK: ok, DurationNs: 1})
		m.OnTrafficDelta(1, 2)
		m.OnProbeEvent(ProbeEvent{Kind: ProbeKindLatency})
		m.OnLeaseEvent(LeaseMetricEvent{PlatformID: "a", Op: LeaseOpExpire, LifetimeNs: 1e6})
	}
	record(true)
	m.flushBucket()
	now = now.Add(time.Nanosecond)
	record(false)
	now = now.Add(2 * time.Hour)
	record(true)
	now = now.Add(-time.Second)
	record(true)
	for _, id := range []string{"", "a"} {
		rows, err := m.QueryHistoryRequests(start, start+10800, id)
		if err != nil || len(rows) != 3 || rows[0].SuccessRequests != 1 || rows[1].SuccessRequests != 0 || rows[2].TotalRequests != 2 || rows[2].BucketStartUnix != start+10800 {
			t.Fatalf("rows %+v: %v", rows, err)
		}
		hist, err := m.QueryHistoryAccessLatency(start, start+10800, id)
		if err != nil || len(hist) != 3 || decodeLatencyBucketsJSON(hist[2].BucketsJSON)[0] != 2 {
			t.Fatalf("hist %+v %v", hist, err)
		}
	}
	probes, err := m.QueryHistoryProbes(start, start+10800)
	if err != nil || len(probes) != 3 || probes[0].TotalCount != 1 || probes[2].TotalCount != 2 {
		t.Fatalf("probes %+v %v", probes, err)
	}
	traffic, err := m.QueryHistoryTraffic(start, start+10800)
	if err != nil || len(traffic) != 3 || traffic[0].EgressBytes != 2 || traffic[2].IngressBytes != 2 {
		t.Fatalf("traffic %+v %v", traffic, err)
	}
	leases, err := m.QueryHistoryLeaseLifetime(start, start+10800, "a")
	if err != nil || len(leases) != 3 || leases[0].SampleCount != 1 || leases[2].SampleCount != 2 {
		t.Fatalf("leases %+v %v", leases, err)
	}
}

func TestHistoryRestartSameBucket(t *testing.T) {
	m := windowManager(t)
	at := m.current.Load().start
	for range 2 {
		m = NewManager(ManagerConfig{Repo: m.repo, BucketSeconds: 3600})
		m.current.Store(m.newWindow(at))
		m.now = func() time.Time { return time.Unix(at+20, 0) }
		m.OnTrafficDelta(1, 1)
		m.OnRequestFinished(proxy.RequestFinishedEvent{PlatformID: "p", NetOK: true})
		m.OnLeaseEvent(LeaseMetricEvent{PlatformID: "p", Op: LeaseOpRemove, LifetimeNs: 123})
		m.Stop()
	}
	for _, id := range []string{"", "p"} {
		rows, err := m.repo.QueryRequests(at, at, id)
		if err != nil || len(rows) != 1 || rows[0].SuccessRequests != 2 {
			t.Fatalf("rows %+v %v", rows, err)
		}
		hist, err := m.repo.QueryAccessLatency(at, at, id)
		if err != nil || len(hist) != 1 || decodeLatencyBucketsJSON(hist[0].BucketsJSON)[0] != 2 {
			t.Fatalf("hist %+v %v", hist, err)
		}
	}
	leases, err := m.repo.QueryLeaseLifetime(at, at, "p")
	if err != nil || len(leases) != 1 || leases[0].SampleCount != 1 || !leases[0].Incomplete {
		t.Fatalf("lease %+v %v", leases, err)
	}
}

func TestHistoryConcurrentRotation(t *testing.T) {
	m := windowManager(t)
	start := m.current.Load().start
	var hour atomic.Int64
	m.now = func() time.Time { return time.Unix(start+hour.Load()*3600, 0) }
	var wg sync.WaitGroup
	for id := range 8 {
		wg.Go(func() {
			for i := range 2000 {
				if id == 0 && i%200 == 0 {
					hour.Add(1)
				}
				m.OnRequestFinished(proxy.RequestFinishedEvent{PlatformID: "p", NetOK: i%2 == 0})
			}
		})
	}
	wg.Wait()
	m.Stop()
	for _, id := range []string{"", "p"} {
		rows, err := m.repo.QueryRequests(start, start+36000, id)
		if err != nil {
			t.Fatal(err)
		}
		var total, ok int64
		for _, row := range rows {
			total += row.TotalRequests
			ok += row.SuccessRequests
		}
		if total != 16000 || ok != 8000 {
			t.Fatalf("%s total=%d success=%d", id, total, ok)
		}
	}
}

func TestLeaseContinuousDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewManager(ManagerConfig{BucketSeconds: 3600})
		m.Start()
		for i := range 30000 {
			m.OnLeaseEvent(LeaseMetricEvent{PlatformID: "p", Op: LeaseOpExpire, LifetimeNs: int64(i+1) * 1e6})
			time.Sleep(time.Second / 100)
		}
		close(m.stopCh)
		m.wg.Wait()
		samples := m.advance().leaseSamples("p")
		a, b, c := computePercentiles(samples)
		if len(samples) != 30000 || a != 300 || b != 1500 || c != 15000 || m.droppedLeaseSamples.Load() != 0 {
			t.Fatalf("samples=%d %v %v %v", len(samples), a, b, c)
		}
	})
}

func TestLeaseOverloadBounded(t *testing.T) {
	m := windowManager(t)
	for range leaseSampleQueueSize + 5 {
		m.OnLeaseEvent(LeaseMetricEvent{PlatformID: "p", Op: LeaseOpExpire, LifetimeNs: 1})
	}
	if depth, n, partial := m.LeaseSampleStats(); depth != leaseSampleQueueSize || n != 5 || !partial {
		t.Fatalf("%d %d %v", depth, n, partial)
	}
	w := m.advance()
	if len(w.leaseSamples("p")) != leaseSampleQueueSize {
		t.Fatal("lost queued samples")
	}
	w.samples = maxLeaseSamplesPerBucket
	m.OnLeaseEvent(LeaseMetricEvent{PlatformID: "p", Op: LeaseOpExpire, LifetimeNs: 1})
	m.advance()
	if m.droppedLeaseSamples.Load() != 6 {
		t.Fatal("sample cap ignored")
	}
}

func TestHistoryReplayCompletionDistribution(t *testing.T) {
	m := windowManager(t)
	start := m.current.Load().start
	now := time.Unix(start, 0)
	m.now = func() time.Time { return now }
	counts := []int{1078, 659, 9524, 11402, 1196}
	success := []int{845, 306, 7611, 10091, 1118}
	for i, n := range counts {
		now = time.Unix(start+int64(i)*3600, 0)
		for j := range n {
			id := "p"
			if j%10 == 0 {
				id = ""
			}
			m.OnRequestFinished(proxy.RequestFinishedEvent{PlatformID: id, IsConnect: true, NetOK: j < success[i]})
		}
	}
	rows, err := m.QueryHistoryRequests(start, start+5*3600, "")
	if err != nil || len(rows) != len(counts) {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
	for i, row := range rows {
		if row.TotalRequests != int64(counts[i]) || row.SuccessRequests != int64(success[i]) || row.BucketStartUnix != start+int64(i)*3600 {
			t.Fatalf("bucket %d: %+v", i, row)
		}
	}
}

func TestHistoryMixedTwoHoursWithVirtualClock(t *testing.T) {
	m := windowManager(t)
	start := m.current.Load().start
	now := time.Unix(start, 0)
	m.now = func() time.Time { return now }
	for second := range 2*3600 + 900 {
		now = time.Unix(start+int64(second), 0)
		if second < 7200 {
			for j := range 8 {
				m.OnRequestFinished(proxy.RequestFinishedEvent{PlatformID: "app", NetOK: j != 0, IsConnect: j%2 == 0, DurationNs: 1e6})
				m.OnTrafficDelta(17, 2)
			}
			m.OnLeaseEvent(LeaseMetricEvent{PlatformID: "app", Op: LeaseOpExpire, LifetimeNs: 1e9})
			m.OnProbeEvent(ProbeEvent{Kind: ProbeKindEgress})
		}
		if second%15 == 0 {
			m.takeThroughputSample(now)
			m.drainLeases(m.current.Load())
		}
		if second%600 == 300 {
			m.flushBucket()
		}
	}
	m.Stop()
	rows, err := m.repo.QueryRequests(start, start+8100, "")
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
	for _, row := range rows {
		if row.TotalRequests != 28800 || row.SuccessRequests != 25200 {
			t.Fatalf("totals %+v", row)
		}
	}
	leases, err := m.repo.QueryLeaseLifetime(start, start+8100, "app")
	if err != nil || len(leases) != 2 || leases[0].SampleCount != 3600 || leases[1].SampleCount != 3600 || m.droppedLeaseSamples.Load() != 0 {
		t.Fatalf("%+v: %v", leases, err)
	}
}

func TestConnectPhaseCountsExcludeMissingBytes(t *testing.T) {
	m := windowManager(t)
	m.OnRequestFinished(proxy.RequestFinishedEvent{IsConnect: true, ConnectTimings: &proxy.ConnectTimings{proxy.PhaseDialFirst: {Elapsed: time.Second, Observed: true}, proxy.PhaseFirstUpload: {Observed: true}}})
	phases := m.ConnectPhaseStats()
	if phases["dial_first"]["total_ns"] != 1e9 || phases["first_download"]["count"] != 0 || phases["first_upload"]["count"] != 1 {
		t.Fatalf("wrong phase counts %+v", phases)
	}
}
