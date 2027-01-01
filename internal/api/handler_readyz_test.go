package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/metrics"
)

type readyStats struct {
	total, healthy, egress, healthyEgress, slow int
	platformNodes                               map[string]int
	platformEgress                              map[string]int
}

func (s readyStats) NodeCounts() metrics.NodeCounts {
	return metrics.NodeCounts{Total: s.total, Healthy: s.healthy, SlowRecovery: s.slow}
}
func (s readyStats) EgressIPCount() int                    { return s.egress }
func (s readyStats) UniqueHealthyEgressIPCount() int       { return s.healthyEgress }
func (s readyStats) LeaseCountsByPlatform() map[string]int { return nil }
func (s readyStats) RoutableNodeCount(platformID string) (int, bool) {
	v, ok := s.platformNodes[platformID]
	return v, ok
}
func (s readyStats) PlatformEgressIPCount(platformID string) (int, bool) {
	v, ok := s.platformEgress[platformID]
	return v, ok
}
func (s readyStats) CollectNodeEWMAs(string) []float64 { return nil }

func newReadyManager(stats metrics.RuntimeStatsProvider) *metrics.Manager {
	return metrics.NewManager(metrics.ManagerConfig{RuntimeStats: stats})
}

func TestReadyz_Returns503WhenPoolDegraded(t *testing.T) {
	cfg := &atomic.Pointer[config.RuntimeConfig]{}
	cfg.Store(config.NewDefaultRuntimeConfig())
	h := HandleReadyz(newReadyManager(readyStats{total: 100, healthy: 4, egress: 20, healthyEgress: 18}), cfg)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status: got %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestReadyz_Returns200WhenPoolMeetsThresholds(t *testing.T) {
	cfg := &atomic.Pointer[config.RuntimeConfig]{}
	cfg.Store(config.NewDefaultRuntimeConfig())
	h := HandleReadyz(newReadyManager(readyStats{total: 100, healthy: 20, egress: 20, healthyEgress: 10}), cfg)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestReadyz_UsesUpdatedThresholdsWithoutRestart(t *testing.T) {
	cfg := &atomic.Pointer[config.RuntimeConfig]{}
	initial := config.NewDefaultRuntimeConfig()
	initial.ReadyMinHealthyNodeRatio = 0.10
	initial.ReadyMinHealthyEgressRatio = 0.20
	cfg.Store(initial)
	h := HandleReadyz(newReadyManager(readyStats{total: 100, healthy: 8, egress: 20, healthyEgress: 10}), cfg)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("initial status: got %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}

	updated := *initial
	updated.ReadyMinHealthyNodeRatio = 0.05
	cfg.Store(&updated)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("updated status: got %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestReadyz_UsesPlatformScopeWhenRequested(t *testing.T) {
	cfg := &atomic.Pointer[config.RuntimeConfig]{}
	cfg.Store(config.NewDefaultRuntimeConfig())
	h := HandleReadyz(newReadyManager(readyStats{
		total: 100, healthy: 1, egress: 20, healthyEgress: 1,
		platformNodes:  map[string]int{"node": 20},
		platformEgress: map[string]int{"node": 10},
	}), cfg)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz?platform_id=node", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("platform status: got %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"scope":"platform"`) || !strings.Contains(rec.Body.String(), `"platform_id":"node"`) {
		t.Fatalf("platform scope missing: %s", rec.Body.String())
	}
}

func TestReadyz_UnknownPlatformIsNotReady(t *testing.T) {
	cfg := &atomic.Pointer[config.RuntimeConfig]{}
	cfg.Store(config.NewDefaultRuntimeConfig())
	h := HandleReadyz(newReadyManager(readyStats{}), cfg)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz?platform_id=missing", nil))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `platform_not_found`) {
		t.Fatalf("unknown platform response: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestReadyzSlowRecoveryIsDiagnosticOnly(t *testing.T) {
	for _, tc := range []struct {
		total, healthy, slow int
		ratio                any
	}{
		{100, 4, 90, 0.4}, {10, 0, 10, nil}, {0, 0, 0, nil},
	} {
		h := HandleReadyz(newReadyManager(readyStats{total: tc.total, healthy: tc.healthy, slow: tc.slow, egress: 1, healthyEgress: 1, platformNodes: map[string]int{"p": 1}, platformEgress: map[string]int{"p": 1}}), nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if rec.Code != http.StatusServiceUnavailable || body["total_nodes"] != float64(tc.total) || body["slow_recovery_nodes"] != float64(tc.slow) || body["nodes_excluding_slow_recovery"] != float64(tc.total-tc.slow) || body["healthy_node_ratio_excluding_slow_recovery"] != tc.ratio {
			t.Fatalf("unexpected global response %d %v", rec.Code, body)
		}
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz?platform_id=p", nil))
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "slow_recovery") {
			t.Fatalf("platform response %d %s", rec.Code, rec.Body.String())
		}
	}
}
