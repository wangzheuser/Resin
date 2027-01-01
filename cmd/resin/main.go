package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/netip"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/geoip"
	"github.com/Resinat/Resin/internal/metrics"
	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/probe"
	"github.com/Resinat/Resin/internal/proxy"
	"github.com/Resinat/Resin/internal/requestlog"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/topology"
)

type topologyRuntime struct {
	subManager            *topology.SubscriptionManager
	pool                  *topology.GlobalNodePool
	probeMgr              *probe.ProbeManager
	scheduler             *topology.SubscriptionScheduler
	ephemeralCleaner      *topology.EphemeralCleaner
	router                *routing.Router
	leaseCleaner          *routing.LeaseCleaner
	outboundMgr           *outbound.OutboundManager
	cachedOutboundBuilder *outbound.CachedBuilder
	singboxBuilder        *outbound.SingboxBuilder // for Close on shutdown
}

const downloadUserAgent = "clash.meta"

func main() {
	if err := run(); err != nil {
		fatalf("%v", err)
	}
}

func fatalf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	if supportsANSIColorOnStderr() {
		fmt.Fprintf(os.Stderr, "\x1b[31mfatal:\x1b[0m %s\n", message)
	} else {
		fmt.Fprintf(os.Stderr, "fatal: %s\n", message)
	}
	os.Exit(1)
}

func supportsANSIColorOnStderr() bool {
	if os.Getenv("NO_COLOR") != "" {
		return false
	}
	term := os.Getenv("TERM")
	if term == "" || term == "dumb" {
		return false
	}
	stat, err := os.Stderr.Stat()
	if err != nil {
		return false
	}
	return (stat.Mode() & os.ModeCharDevice) != 0
}

func startupWarnf(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	if supportsANSIColorOnStderr() {
		fmt.Fprintf(os.Stderr, "\x1b[33mwarning:\x1b[0m %s\n", message)
	} else {
		fmt.Fprintf(os.Stderr, "warning: %s\n", message)
	}
}

func authVersionStartupWarning(authVersion config.AuthVersion) string {
	if authVersion != config.AuthVersionLegacyV0 {
		return ""
	}
	return fmt.Sprintf(
		"RESIN_AUTH_VERSION=LEGACY_V0 enables legacy auth compatibility and will be removed in a future release. Migrate to V1. Migration guide: %s",
		config.AuthMigrationGuideURL,
	)
}

func inboundProtocolsStartupLabel(authVersion config.AuthVersion) string {
	switch authVersion {
	case config.AuthVersionV1:
		return "HTTP + SOCKS5"
	case config.AuthVersionLegacyV0:
		return "HTTP; SOCKS5 disabled under RESIN_AUTH_VERSION=LEGACY_V0"
	default:
		return "HTTP"
	}
}

func loadRuntimeConfig(engine *state.StateEngine) *config.RuntimeConfig {
	runtimeCfg, ver, err := engine.GetSystemConfig()
	if err != nil {
		fatalf("load system config: %v", err)
	}
	if runtimeCfg == nil {
		log.Println("No persisted runtime config found, using defaults")
		return config.NewDefaultRuntimeConfig()
	}
	config.NormalizeRuntimeConfig(runtimeCfg)
	log.Printf("Loaded persisted runtime config (version %d)", ver)
	return runtimeCfg
}

func newDirectDownloader(
	envCfg *config.EnvConfig,
) *netutil.DirectDownloader {
	return netutil.NewDirectDownloader(
		func() time.Duration {
			return envCfg.ResourceFetchTimeout
		},
		func() string {
			return currentDownloadUserAgent()
		},
	)
}

func currentDownloadUserAgent() string {
	return downloadUserAgent
}

func runtimeConfigSnapshot(runtimeCfg *atomic.Pointer[config.RuntimeConfig]) *config.RuntimeConfig {
	if runtimeCfg == nil {
		return config.NewDefaultRuntimeConfig()
	}
	cfg := runtimeCfg.Load()
	if cfg == nil {
		return config.NewDefaultRuntimeConfig()
	}
	return cfg
}

type requestLogRuntimeSettings struct {
	DBMaxBytes    int64
	DBRetainCount int
	QueueSize     int
	FlushBatch    int
	FlushInterval time.Duration
}

func deriveRequestLogRuntimeSettings(envCfg *config.EnvConfig) requestLogRuntimeSettings {
	return requestLogRuntimeSettings{
		DBMaxBytes:    int64(envCfg.RequestLogDBMaxMB) * 1024 * 1024,
		DBRetainCount: envCfg.RequestLogDBRetainCount,
		QueueSize:     envCfg.RequestLogQueueSize,
		FlushBatch:    envCfg.RequestLogQueueFlushBatchSize,
		FlushInterval: envCfg.RequestLogQueueFlushInterval,
	}
}

type metricsManagerSettings struct {
	LatencyBinMs                int
	LatencyOverflowMs           int
	BucketSeconds               int
	ThroughputIntervalSec       int
	ThroughputRealtimeCapacity  int
	ConnectionsIntervalSec      int
	ConnectionsRealtimeCapacity int
	LeasesIntervalSec           int
	LeasesRealtimeCapacity      int
}

func deriveMetricsManagerSettings(envCfg *config.EnvConfig) metricsManagerSettings {
	return metricsManagerSettings{
		LatencyBinMs:                envCfg.MetricLatencyBinWidthMS,
		LatencyOverflowMs:           envCfg.MetricLatencyBinOverflowMS,
		BucketSeconds:               envCfg.MetricBucketSeconds,
		ThroughputIntervalSec:       envCfg.MetricThroughputIntervalSeconds,
		ThroughputRealtimeCapacity:  realtimeCapacity(envCfg.MetricThroughputRetentionSeconds, envCfg.MetricThroughputIntervalSeconds),
		ConnectionsIntervalSec:      envCfg.MetricConnectionsIntervalSeconds,
		ConnectionsRealtimeCapacity: realtimeCapacity(envCfg.MetricConnectionsRetentionSeconds, envCfg.MetricConnectionsIntervalSeconds),
		LeasesIntervalSec:           envCfg.MetricLeasesIntervalSeconds,
		LeasesRealtimeCapacity:      realtimeCapacity(envCfg.MetricLeasesRetentionSeconds, envCfg.MetricLeasesIntervalSeconds),
	}
}

func realtimeCapacity(retentionSec, intervalSec int) int {
	if intervalSec <= 0 {
		intervalSec = 1
	}
	if retentionSec <= 0 {
		retentionSec = intervalSec
	}
	capacity := retentionSec / intervalSec
	if retentionSec%intervalSec != 0 {
		capacity++
	}
	if capacity <= 0 {
		capacity = 1
	}
	return capacity
}

func newGeoIPService(
	cacheDir string,
	updateSchedule string,
	downloader netutil.Downloader,
) *geoip.Service {
	geoSvc := geoip.NewService(geoip.ServiceConfig{
		CacheDir:       cacheDir,
		UpdateSchedule: updateSchedule,
		Downloader:     downloader,
		OpenDB:         geoip.MMDBOpen,
	})
	return geoSvc
}

func startGeoIPService(geoSvc *geoip.Service) {
	if err := geoSvc.Start(); err != nil {
		log.Printf("GeoIP service start (non-fatal): %v", err)
	}
	log.Println("GeoIP service initialized")
}

func newTopologyRuntime(
	engine *state.StateEngine,
	envCfg *config.EnvConfig,
	runtimeCfg *atomic.Pointer[config.RuntimeConfig],
	geoSvc *geoip.Service,
	downloader netutil.Downloader,
	probeTransportPool *proxy.OutboundTransportPool,
	onProbeConnLifecycle func(netutil.ConnLifecycleOp),
	onNodeRemoved func(node.Hash),
) (*topologyRuntime, error) {
	subManager := topology.NewSubscriptionManager()

	pool := topology.NewGlobalNodePool(topology.PoolConfig{
		SubLookup: subManager.Lookup,
		GeoLookup: geoSvc.Lookup,
		OnSubNodeChanged: func(subID string, hash node.Hash, added bool) {
			if added {
				engine.MarkSubscriptionNode(subID, hash.Hex())
			} else {
				engine.MarkSubscriptionNodeDelete(subID, hash.Hex())
			}
		},
		OnNodeDynamicChanged: func(hash node.Hash) {
			engine.MarkNodeDynamic(hash.Hex())
		},
		OnNodeLatencyChanged: func(hash node.Hash, domain string) {
			engine.MarkNodeLatency(hash.Hex(), domain)
		},
		MaxLatencyTableEntries: envCfg.MaxLatencyTableEntries,
		MaxConsecutiveFailures: func() int {
			return runtimeConfigSnapshot(runtimeCfg).MaxConsecutiveFailures
		},
		LatencyDecayWindow: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).LatencyDecayWindow)
		},
		LatencyAuthorities: func() []string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyAuthorities
		},
	})
	log.Println("Topology: GlobalNodePool initialized")
	relayPlatformResolver := newNodeRelayPlatformResolver(subManager)
	var probeMgr *probe.ProbeManager

	singboxBuilder, err := outbound.NewSingboxBuilderWithConfig(outbound.SingboxBuilderConfig{
		DNSUpstreams:           envCfg.NodeDNSUpstreams,
		RelayPool:              pool,
		ResolveRelayPlatformID: relayPlatformResolver,
		OnRelayCandidateFailure: func(hash node.Hash) {
			entry, ok := pool.GetEntry(hash)
			if probeMgr != nil && ok && shouldTriggerRelayCandidateProbe(entry) {
				probeMgr.TriggerImmediateEgressProbe(hash)
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("singbox builder: %w", err)
	}
	cachedBuilder := outbound.NewCachedBuilder(outbound.NewHybridBuilder(singboxBuilder), outbound.CacheConfig{
		MaxEntries:          envCfg.OutboundCacheMaxEntries,
		MaxWireGuardEntries: envCfg.OutboundCacheMaxWireGuardEntries,
		BuildConcurrency:    envCfg.OutboundBuildConcurrency,
		IdleTimeout:         envCfg.OutboundCacheIdleTimeout,
	})
	outboundMgr := outbound.NewOutboundManager(pool, cachedBuilder, relayPlatformResolver)

	probeMgr = probe.NewProbeManager(probe.ProbeConfig{
		Pool:        pool,
		Concurrency: envCfg.ProbeConcurrency,
		EntryContextFetcher: func(parent context.Context, entry *node.NodeEntry, url string) ([]byte, time.Duration, error) {
			ctx, cancel := context.WithTimeout(parent, envCfg.ProbeTimeout)
			defer cancel()
			outboundPtr := entry.Outbound.Load()
			if outboundPtr == nil {
				return nil, 0, outbound.ErrOutboundNotReady
			}
			// Egress identity must be sampled on a fresh connection, not an old pooled stream.
			if probeTransportPool == nil || url == "https://cloudflare.com/cdn-cgi/trace" {
				return netutil.HTTPGetViaOutbound(ctx, *outboundPtr, url, netutil.OutboundHTTPOptions{
					RequireStatusOK: false,
					OnConnLifecycle: onProbeConnLifecycle,
				})
			}
			return netutil.HTTPGetViaTransport(ctx, probeTransportPool.Get(entry.Hash, *outboundPtr, nil), url, netutil.OutboundHTTPOptions{
				RequireStatusOK: false,
			})
		},
		MaxEgressTestInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxEgressTestInterval)
		},
		MaxLatencyTestInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxLatencyTestInterval)
		},
		MaxAuthorityLatencyTestInterval: func() time.Duration {
			return time.Duration(runtimeConfigSnapshot(runtimeCfg).MaxAuthorityLatencyTestInterval)
		},
		LatencyTestURL: func() string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyTestURL
		},
		LatencyAuthorities: func() []string {
			return runtimeConfigSnapshot(runtimeCfg).LatencyAuthorities
		},
	})

	pool.SetOnNodeAdded(func(hash node.Hash) {
		engine.MarkNodeStatic(hash.Hex())
		outboundMgr.EnsureNodeOutbound(hash)
		// No NotifyNodeDirty here — AddNodeFromSub already notifies all platforms.
		// Do not start a probe for every node while a subscription is being
		// loaded. A large refresh can add tens of thousands of nodes at once;
		// putting one immediate task per node creates a connection burst and
		// leaves the periodic scanner fighting a long duplicate queue. The
		// scanner runs shortly after startup and applies the same health policy
		// with bounded batches. Explicit/manual probes and re-enabled nodes still
		// use the immediate path below.
	})
	pool.SetOnNodeRemoved(func(hash node.Hash, entry *node.NodeEntry) {
		markNodeRemovedDirty(engine, hash, entry)
		outboundMgr.RemoveNodeOutbound(entry)
		if entry != nil && entry.LatencyTable != nil {
			entry.LatencyTable.Close()
		}
		if onNodeRemoved != nil {
			onNodeRemoved(hash)
		}
	})
	log.Println("ProbeManager initialized")

	scheduler := topology.NewSubscriptionScheduler(topology.SchedulerConfig{
		SubManager:   subManager,
		Pool:         pool,
		Downloader:   downloader,
		OnSubUpdated: func(sub *subscription.Subscription) { engine.MarkSubscriptionRefresh(sub.ID) },
		OnSubReenabledNode: func(hash node.Hash) {
			outboundMgr.EnsureNodeOutbound(hash)
			probeMgr.TriggerImmediateEgressProbe(hash)
			probeMgr.TriggerImmediateLatencyProbe(hash)
		},
	})
	ephemeralCleaner := topology.NewEphemeralCleaner(
		subManager,
		pool,
	)
	ephemeralCleaner.SetOnNodeEvicted(func(subID string, hash node.Hash) {
		engine.MarkSubscriptionNode(subID, hash.Hex())
	})

	return &topologyRuntime{
		subManager:            subManager,
		pool:                  pool,
		probeMgr:              probeMgr,
		scheduler:             scheduler,
		ephemeralCleaner:      ephemeralCleaner,
		outboundMgr:           outboundMgr,
		cachedOutboundBuilder: cachedBuilder,
		singboxBuilder:        singboxBuilder,
	}, nil
}

func shouldTriggerRelayCandidateProbe(entry *node.NodeEntry) bool {
	return entry != nil && !entry.IsCircuitOpen()
}

// newNodeRelayPlatformResolver derives the scoped relay configuration from a
// node's subscription references and rejects inconsistent deduplicated state.
func newNodeRelayPlatformResolver(subManager *topology.SubscriptionManager) outbound.NodeRelayPlatformResolver {
	return func(entry *node.NodeEntry) (string, error) {
		if entry == nil || subManager == nil {
			return "", fmt.Errorf("node relay metadata is unavailable")
		}
		var (
			resolved string
			found    bool
		)
		for _, subID := range entry.SubscriptionIDs() {
			sub := subManager.Lookup(subID)
			if sub == nil {
				continue
			}
			platformID := sub.RelayPlatformID()
			if !found {
				resolved = platformID
				found = true
				continue
			}
			if resolved != platformID {
				return "", fmt.Errorf("node subscriptions reference conflicting relay platforms")
			}
		}
		if !found {
			return "", fmt.Errorf("node has no subscription relay metadata")
		}
		if expected := node.HashFromRawOptionsWithRelayPlatform(entry.RawOptions, resolved); expected != entry.Hash {
			return "", fmt.Errorf("node hash does not match its relay platform scope")
		}
		return resolved, nil
	}
}

func markNodeRemovedDirty(engine *state.StateEngine, hash node.Hash, entry *node.NodeEntry) {
	hashHex := hash.Hex()
	engine.MarkNodeStaticDelete(hashHex)
	engine.MarkNodeDynamicDelete(hashHex)

	if entry == nil || entry.LatencyTable == nil {
		return
	}
	entry.LatencyTable.Range(func(domain string, _ node.DomainLatencyStats) bool {
		engine.MarkNodeLatencyDelete(hashHex, domain)
		return true
	})
}

func bootstrapTopology(
	engine *state.StateEngine,
	subManager *topology.SubscriptionManager,
	pool *topology.GlobalNodePool,
	envCfg *config.EnvConfig,
) error {
	dbSubs, err := engine.ListSubscriptions()
	if err != nil {
		return fmt.Errorf("load subscriptions: %w", err)
	}
	for _, ms := range dbSubs {
		sub := subscription.NewSubscription(ms.ID, ms.Name, ms.URL, ms.Enabled, ms.Ephemeral)
		sub.SetFetchConfig(ms.URL, ms.UpdateIntervalNs)
		sub.SetDownloadConfig(ms.DownloadMode, ms.DownloadPlatformID)
		sub.SetSourceType(ms.SourceType)
		sub.SetContent(ms.Content)
		sub.SetRelayPlatformID(ms.RelayPlatformID)
		sub.SetIncrementalAliveNodes(ms.IncrementalAliveNodes)
		sub.SetEphemeralNodeEvictDelayNs(ms.EphemeralNodeEvictDelayNs)
		sub.CreatedAtNs = ms.CreatedAtNs
		sub.UpdatedAtNs = ms.UpdatedAtNs
		subManager.Register(sub)
	}
	history, err := engine.LoadSubscriptionRefresh()
	if err != nil {
		return fmt.Errorf("load subscription refresh history: %w", err)
	}
	for _, row := range history {
		if sub := subManager.Lookup(row.SubscriptionID); sub != nil {
			var history subscription.RefreshState
			if json.Unmarshal([]byte(row.StateJSON), &history) == nil {
				sub.RestoreRefreshState(history)
			}
		}
	}
	log.Printf("Loaded %d subscriptions from state.db", len(dbSubs))

	dbPlats, err := engine.ListPlatforms()
	if err != nil {
		return fmt.Errorf("load platforms: %w", err)
	}
	if envCfg != nil && envCfg.AuthVersion == config.AuthVersionV1 {
		if err := validatePersistedPlatformNamesForV1(dbPlats); err != nil {
			return fmt.Errorf("validate platform names for V1: %w", err)
		}
	}
	if err := ensureDefaultPlatform(engine, envCfg, dbPlats); err != nil {
		return fmt.Errorf("ensure default platform: %w", err)
	}
	dbPlats, err = engine.ListPlatforms()
	if err != nil {
		return fmt.Errorf("reload platforms: %w", err)
	}
	for _, mp := range dbPlats {
		plat, err := platform.BuildFromModel(mp)
		if err != nil {
			return err
		}
		plat.EgressIntel = pool.EgressIntel
		pool.RegisterPlatform(plat)
	}
	log.Printf("Loaded %d platforms from state.db", len(dbPlats))
	return nil
}

func validatePersistedPlatformNamesForV1(platformsInDB []model.Platform) error {
	var invalidPlatformNames []string
	for _, p := range platformsInDB {
		if err := platform.ValidatePlatformName(p.Name); err != nil {
			invalidPlatformNames = append(invalidPlatformNames, fmt.Sprintf("%q", p.Name))
		}
	}

	if len(invalidPlatformNames) > 0 {
		return fmt.Errorf(
			"%d platform(s) are incompatible with RESIN_AUTH_VERSION=V1: %s. Platform name rules: must be non-empty; must not be reserved name; must not contain any of \".:|/\\\\@?#%%~\"; must not contain spaces, tabs, newlines, or carriage returns. Please rename these platforms; you can temporarily start with RESIN_AUTH_VERSION=LEGACY_V0, rename them, then switch back to V1. Migration guide: %s",
			len(invalidPlatformNames),
			strings.Join(invalidPlatformNames, ", "),
			config.AuthMigrationGuideURL,
		)
	}
	return nil
}

func ensureDefaultPlatform(
	engine *state.StateEngine,
	envCfg *config.EnvConfig,
	platformsInDB []model.Platform,
) error {
	hasDefaultID := false
	for _, p := range platformsInDB {
		if p.ID == platform.DefaultPlatformID {
			hasDefaultID = true
		}
	}
	if hasDefaultID {
		return nil
	}

	defaultPlatform := model.Platform{
		ID:                               platform.DefaultPlatformID,
		Name:                             platform.DefaultPlatformName,
		StickyTTLNs:                      int64(envCfg.DefaultPlatformStickyTTL),
		RegexFilters:                     append([]string(nil), envCfg.DefaultPlatformRegexFilters...),
		RegionFilters:                    append([]string(nil), envCfg.DefaultPlatformRegionFilters...),
		ReverseProxyMissAction:           envCfg.DefaultPlatformReverseProxyMissAction,
		ReverseProxyEmptyAccountBehavior: envCfg.DefaultPlatformReverseProxyEmptyAccountBehavior,
		ReverseProxyFixedAccountHeader:   envCfg.DefaultPlatformReverseProxyFixedAccountHeader,
		AllocationPolicy:                 envCfg.DefaultPlatformAllocationPolicy,
		UpdatedAtNs:                      time.Now().UnixNano(),
	}
	if err := engine.UpsertPlatform(defaultPlatform); err != nil {
		return err
	}
	log.Println("Created built-in Default platform")
	return nil
}

var defaultFallbackAccountHeaders = []string{"Authorization", "x-api-key"}

func ensureDefaultAccountHeaderRule(engine *state.StateEngine) error {
	created, err := engine.EnsureAccountHeaderRule(model.AccountHeaderRule{
		URLPrefix:   "*",
		Headers:     append([]string(nil), defaultFallbackAccountHeaders...),
		UpdatedAtNs: time.Now().UnixNano(),
	})
	if err != nil {
		return fmt.Errorf("ensure default account header fallback rule: %w", err)
	}
	if created {
		log.Printf("Created built-in account header fallback rule %q", "*")
	}
	return nil
}

func newFlushReaders(
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
	router *routing.Router,
) state.CacheReaders {
	return state.CacheReaders{
		ReadNodeStatic: func(hash string) *model.NodeStatic {
			h, err := node.ParseHex(hash)
			if err != nil {
				return nil
			}
			entry, ok := pool.GetEntry(h)
			if !ok {
				return nil
			}
			return &model.NodeStatic{
				Hash:        hash,
				RawOptions:  append(json.RawMessage(nil), entry.RawOptions...),
				CreatedAtNs: entry.CreatedAt.UnixNano(),
			}
		},
		ReadNodeDynamic: func(hash string) *model.NodeDynamic {
			h, err := node.ParseHex(hash)
			if err != nil {
				return nil
			}
			entry, ok := pool.GetEntry(h)
			if !ok {
				return nil
			}
			egressIP := entry.GetEgressIP()
			egressStr := ""
			if egressIP.IsValid() {
				egressStr = egressIP.String()
			}
			return &model.NodeDynamic{
				Hash:                               hash,
				FailureCount:                       int(entry.FailureCount.Load()),
				CircuitOpenSince:                   entry.CircuitOpenSince.Load(),
				EgressIP:                           egressStr,
				EgressRegion:                       entry.GetEgressRegion(),
				EgressUpdatedAtNs:                  entry.LastEgressUpdate.Load(),
				LastLatencyProbeAttemptNs:          entry.LastLatencyProbeAttempt.Load(),
				LastAuthorityLatencyProbeAttemptNs: entry.LastAuthorityLatencyProbeAttempt.Load(),
				LastEgressUpdateAttemptNs:          entry.LastEgressUpdateAttempt.Load(),
			}
		},
		ReadNodeLatency: func(key model.NodeLatencyKey) *model.NodeLatency {
			h, err := node.ParseHex(key.NodeHash)
			if err != nil {
				return nil
			}
			entry, ok := pool.GetEntry(h)
			if !ok || entry.LatencyTable == nil {
				return nil
			}
			stats, ok := entry.LatencyTable.GetDomainStats(key.Domain)
			if !ok {
				return nil
			}
			return &model.NodeLatency{
				NodeHash:      key.NodeHash,
				Domain:        key.Domain,
				EwmaNs:        int64(stats.Ewma),
				LastUpdatedNs: stats.LastUpdated.UnixNano(),
			}
		},
		ReadLease: func(key model.LeaseKey) *model.Lease {
			return router.ReadLease(key)
		},
		ReadSubscriptionRefresh: func(id string) *model.SubscriptionRefresh {
			sub := subManager.Lookup(id)
			if sub == nil {
				return nil
			}
			data, err := json.Marshal(sub.RefreshSnapshot())
			if err != nil {
				return nil
			}
			return &model.SubscriptionRefresh{SubscriptionID: id, StateJSON: string(data)}
		},
		ReadSubscriptionNode: func(key model.SubscriptionNodeKey) *model.SubscriptionNode {
			h, err := node.ParseHex(key.NodeHash)
			if err != nil {
				return nil
			}
			sub := subManager.Lookup(key.SubscriptionID)
			if sub == nil {
				return nil
			}
			managed, ok := sub.ManagedNodes().LoadNode(h)
			if !ok {
				return nil
			}
			return &model.SubscriptionNode{
				SubscriptionID: key.SubscriptionID,
				NodeHash:       key.NodeHash,
				Tags:           append([]string(nil), managed.Tags...),
				Evicted:        managed.Evicted,
			}
		},
	}
}

func buildAccountMatcher(engine *state.StateEngine) *proxy.AccountMatcherRuntime {
	rules, err := engine.ListAccountHeaderRules()
	if err != nil {
		log.Printf("Warning: load account header rules: %v", err)
		return proxy.NewAccountMatcherRuntime(proxy.BuildAccountMatcher(nil))
	}
	if len(rules) > 0 {
		log.Printf("Loaded %d account header rules", len(rules))
	}
	return proxy.NewAccountMatcherRuntime(proxy.BuildAccountMatcher(rules))
}

// --- Metrics runtime stats adapter ---

// runtimeStatsAdapter implements metrics.RuntimeStatsProvider using
// GlobalNodePool + Router.
type runtimeStatsAdapter struct {
	admission      func() (int, int, int, uint64)
	egressInterval func() time.Duration
	pool           *topology.GlobalNodePool
	router         *routing.Router
	authorities    func() []string
}

func (a *runtimeStatsAdapter) InboundStats() (int, int, int, uint64) {
	if a.admission == nil {
		return 0, 0, 0, 0
	}
	return a.admission()
}

func (a *runtimeStatsAdapter) NodeCounts() metrics.NodeCounts {
	var counts metrics.NodeCounts
	lookup := a.pool.MakeSubLookup()
	a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		counts.Total++
		if entry.HasOutbound() && !entry.IsDisabledBySubscriptions(lookup) {
			if entry.IsHealthy() {
				counts.Healthy++
			} else if entry.SlowRecovery() {
				counts.SlowRecovery++
			}
		}
		return true
	})
	return counts
}

func (a *runtimeStatsAdapter) EgressIPCount() int {
	seen := make(map[netip.Addr]struct{})
	a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		if ip := entry.GetEgressIP(); ip.IsValid() {
			seen[ip] = struct{}{}
		}
		return true
	})
	return len(seen)
}

// Count an exit at risk only if every eligible path has an expired sample.
func (a *runtimeStatsAdapter) EgressAgeStats(platformID string) (due, expired, expiredOnly, rechecked, verified int) {
	now := time.Now()
	interval := 24 * time.Hour
	if a.egressInterval != nil {
		interval = a.egressInterval()
	}
	usable := make(map[netip.Addr]bool)
	stable := make(map[netip.Addr]struct{})
	add := func(entry *node.NodeEntry) {
		ip := entry.GetEgressIP()
		if !ip.IsValid() {
			return
		}
		if last := entry.LastEgressRecheckSuccess.Load(); last > 0 && last <= now.UnixNano() && last >= now.Add(-15*time.Minute).UnixNano() {
			rechecked++
		}
		state := entry.EgressFreshness(now, interval)
		switch state {
		case "due":
			due++
		case "expired":
			expired++
		}
		usable[ip] = usable[ip] || state != "expired"
		if platform.VerifiedEgress(entry, ip, now) {
			stable[ip] = struct{}{}
		}
	}
	if platformID == "" {
		healthy := a.pool.MakeHealthyAndEnabledEvaluator()
		a.pool.RangeNodes(func(_ node.Hash, e *node.NodeEntry) bool {
			if healthy(e) {
				add(e)
			}
			return true
		})
	} else if plat, ok := a.pool.GetPlatform(platformID); ok {
		plat.View().Range(func(h node.Hash) bool {
			if e, ok := a.pool.GetEntry(h); ok && e.IsHealthy() && plat.AllowsEgress(e, e.GetEgressIP()) {
				add(e)
			}
			return true
		})
	}
	verified = len(stable)
	for _, ok := range usable {
		if !ok {
			expiredOnly++
		}
	}
	return
}

func (a *runtimeStatsAdapter) UniqueHealthyEgressIPCount() int {
	seen := make(map[netip.Addr]struct{})
	isHealthyAndEnabled := a.pool.MakeHealthyAndEnabledEvaluator()
	a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
		if !isHealthyAndEnabled(entry) {
			return true
		}
		if ip := entry.GetEgressIP(); ip.IsValid() {
			seen[ip] = struct{}{}
		}
		return true
	})
	return len(seen)
}

// TargetEgressCircuitStats returns process-local target circuit and failover counters.
func (a *runtimeStatsAdapter) TargetEgressCircuitStats() routing.TargetEgressStats {
	if a == nil {
		return routing.TargetEgressStats{}
	}
	return a.router.TargetEgressStats()
}

func (a *runtimeStatsAdapter) LeaseCountsByPlatform() map[string]int {
	result := make(map[string]int)
	a.pool.RangePlatforms(func(plat *platform.Platform) bool {
		count := 0
		a.router.RangeLeases(plat.ID, func(_ string, _ routing.Lease) bool {
			count++
			return true
		})
		if count > 0 {
			result[plat.ID] = count
		}
		return true
	})
	return result
}

func (a *runtimeStatsAdapter) RoutableNodeCount(platformID string) (int, bool) {
	plat, ok := a.pool.GetPlatform(platformID)
	if !ok {
		return 0, false
	}
	if !plat.EgressFilter.Active() && !plat.AllocationPolicy.ByIP() {
		return plat.View().Size(), true
	}
	count := 0
	plat.View().Range(func(hash node.Hash) bool {
		if entry, ok := a.pool.GetEntry(hash); ok && plat.AllowsEgress(entry, entry.GetEgressIP()) {
			count++
		}
		return true
	})
	return count, true
}

func (a *runtimeStatsAdapter) PlatformEgressIPCount(platformID string) (int, bool) {
	plat, ok := a.pool.GetPlatform(platformID)
	if !ok {
		return 0, false
	}
	seen := make(map[netip.Addr]struct{})
	plat.View().Range(func(h node.Hash) bool {
		entry, ok := a.pool.GetEntry(h)
		if ok {
			if ip := entry.GetEgressIP(); ip.IsValid() && plat.AllowsEgress(entry, ip) {
				seen[ip] = struct{}{}
			}
		}
		return true
	})
	return len(seen), true
}

func (a *runtimeStatsAdapter) CollectNodeEWMAs(platformID string) []float64 {
	authorities := a.authorities()
	var ewmas []float64

	if platformID == "" {
		// Global: iterate all nodes.
		a.pool.RangeNodes(func(_ node.Hash, entry *node.NodeEntry) bool {
			if avg, ok := node.AverageEWMAForDomainsMs(entry, authorities); ok {
				ewmas = append(ewmas, avg)
			}
			return true
		})
	} else {
		// Platform-scoped: iterate only nodes routable by this platform.
		plat, ok := a.pool.GetPlatform(platformID)
		if !ok {
			return nil
		}
		plat.View().Range(func(h node.Hash) bool {
			entry, ok := a.pool.GetEntry(h)
			if ok {
				if avg, ok := node.AverageEWMAForDomainsMs(entry, authorities); ok {
					ewmas = append(ewmas, avg)
				}
			}
			return true
		})
	}
	return ewmas
}

// compositeEmitter dispatches proxy events to both requestlog and metrics.
type compositeEmitter struct {
	logSvc     *requestlog.Service
	metricsMgr *metrics.Manager
}

func (c compositeEmitter) EmitRequestFinished(ev proxy.RequestFinishedEvent) {
	c.metricsMgr.OnRequestFinished(ev)
}

func (c compositeEmitter) EmitRequestLog(ev proxy.RequestLogEntry) {
	c.logSvc.EmitRequestLog(ev)
}

func loadBootstrapNodeStatics(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	envCfg *config.EnvConfig,
) ([]node.Hash, error) {
	statics, err := engine.LoadAllNodesStatic()
	if err != nil {
		return nil, fmt.Errorf("load nodes_static: %w", err)
	}

	hashes := make([]node.Hash, 0, len(statics))
	bootstrapNowNs := time.Now().UnixNano()
	for _, ns := range statics {
		hash, err := node.ParseHex(ns.Hash)
		if err != nil {
			log.Printf("[bootstrap] skip node %s: %v", ns.Hash, err)
			continue
		}
		entry := &node.NodeEntry{
			Hash:       hash,
			RawOptions: append(json.RawMessage(nil), ns.RawOptions...),
			CreatedAt:  time.Unix(0, ns.CreatedAtNs),
		}
		// Bootstrap default: treat nodes as circuit-open unless a persisted
		// nodes_dynamic row later overrides this state.
		entry.CircuitOpenSince.Store(bootstrapNowNs)
		entry.LatencyTable = node.NewLatencyTable(envCfg.MaxLatencyTableEntries)
		pool.LoadNodeFromBootstrap(entry)
		hashes = append(hashes, hash)
	}
	log.Printf("Loaded %d static nodes from cache.db", len(statics))
	return hashes, nil
}

func warmupBootstrapOutbounds(
	hashes []node.Hash,
	outboundMgr *outbound.OutboundManager,
) {
	if len(hashes) == 0 {
		return
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 1 {
		workers = 1
	}
	hashCh := make(chan node.Hash, len(hashes))
	for _, h := range hashes {
		hashCh <- h
	}
	close(hashCh)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := range hashCh {
				outboundMgr.EnsureNodeOutbound(h)
			}
		}()
	}
	wg.Wait()
	log.Printf("Parallel outbound init complete (%d workers)", workers)
}

func restoreBootstrapSubscriptionBindings(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
) error {
	subNodes, err := engine.LoadAllSubscriptionNodes()
	if err != nil {
		return fmt.Errorf("load subscription_nodes: %w", err)
	}

	// Group by subscription ID for batch processing.
	subNodeMap := make(map[string][]model.SubscriptionNode)
	for _, sn := range subNodes {
		subNodeMap[sn.SubscriptionID] = append(subNodeMap[sn.SubscriptionID], sn)
	}
	for subID, nodes := range subNodeMap {
		sub, ok := subManager.Get(subID)
		if !ok {
			log.Printf("[bootstrap] subscription %s not found, skipping %d node bindings", subID, len(nodes))
			continue
		}
		managed := subscription.NewManagedNodes()
		for _, sn := range nodes {
			hash, err := node.ParseHex(sn.NodeHash)
			if err != nil {
				continue
			}
			managed.StoreNode(hash, subscription.ManagedNode{
				Tags:    append([]string(nil), sn.Tags...),
				Evicted: sn.Evicted,
			})
			// Restore runtime hold references only for non-evicted rows.
			if !sn.Evicted {
				if entry, ok := pool.GetEntry(hash); ok {
					entry.AddSubscriptionID(subID)
				}
			}
		}
		sub.SwapManagedNodes(managed)
	}
	log.Printf("Loaded %d subscription-node bindings from cache.db", len(subNodes))
	return nil
}

func restoreBootstrapNodeDynamics(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
) error {
	dynamics, err := engine.LoadAllNodesDynamic()
	if err != nil {
		return fmt.Errorf("load nodes_dynamic: %w", err)
	}

	for _, nd := range dynamics {
		hash, err := node.ParseHex(nd.Hash)
		if err != nil {
			continue
		}
		entry, ok := pool.GetEntry(hash)
		if !ok {
			continue
		}
		entry.FailureCount.Store(int32(nd.FailureCount))
		entry.CircuitOpenSince.Store(nd.CircuitOpenSince)
		entry.LastLatencyProbeAttempt.Store(nd.LastLatencyProbeAttemptNs)
		entry.LastAuthorityLatencyProbeAttempt.Store(nd.LastAuthorityLatencyProbeAttemptNs)
		entry.LastEgressUpdateAttempt.Store(nd.LastEgressUpdateAttemptNs)
		if nd.EgressIP != "" {
			if ip, err := netip.ParseAddr(nd.EgressIP); err == nil {
				entry.SetEgressIP(ip.Unmap())
			}
		}
		entry.SetEgressRegion(nd.EgressRegion)
		entry.LastEgressUpdate.Store(nd.EgressUpdatedAtNs)
	}
	log.Printf("Loaded %d node dynamic states from cache.db", len(dynamics))
	return nil
}

func restoreBootstrapNodeLatencies(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	maxRegularEntries int,
	latencyAuthorities []string,
) error {
	latencies, err := engine.LoadAllNodeLatency()
	if err != nil {
		return fmt.Errorf("load node_latency: %w", err)
	}

	if maxRegularEntries <= 0 {
		maxRegularEntries = 1
	}
	authoritySet := make(map[string]struct{}, len(latencyAuthorities))
	for _, authority := range latencyAuthorities {
		authority = strings.ToLower(strings.TrimSpace(authority))
		if authority == "" {
			continue
		}
		authoritySet[authority] = struct{}{}
	}
	isAuthority := func(domain string) bool {
		_, ok := authoritySet[strings.ToLower(strings.TrimSpace(domain))]
		return ok
	}

	byNode := make(map[string][]model.NodeLatency)
	for _, nl := range latencies {
		byNode[nl.NodeHash] = append(byNode[nl.NodeHash], nl)
	}

	loadedCount := 0
	trimmedCount := 0
	for nodeHash, rows := range byNode {
		hash, err := node.ParseHex(nodeHash)
		if err != nil {
			continue
		}
		entry, ok := pool.GetEntry(hash)
		if !ok || entry.LatencyTable == nil {
			continue
		}

		authorities := make([]model.NodeLatency, 0, len(rows))
		regular := make([]model.NodeLatency, 0, len(rows))
		for _, row := range rows {
			if isAuthority(row.Domain) {
				authorities = append(authorities, row)
			} else {
				regular = append(regular, row)
			}
		}
		sort.SliceStable(regular, func(i, j int) bool {
			if regular[i].LastUpdatedNs == regular[j].LastUpdatedNs {
				return regular[i].Domain < regular[j].Domain
			}
			return regular[i].LastUpdatedNs > regular[j].LastUpdatedNs
		})
		if len(regular) > maxRegularEntries {
			for _, dropped := range regular[maxRegularEntries:] {
				engine.MarkNodeLatencyDelete(dropped.NodeHash, dropped.Domain)
				trimmedCount++
			}
			regular = regular[:maxRegularEntries]
		}

		for _, row := range authorities {
			entry.LatencyTable.LoadEntryClassified(row.Domain, node.DomainLatencyStats{
				Ewma:        time.Duration(row.EwmaNs),
				LastUpdated: time.Unix(0, row.LastUpdatedNs),
			}, true)
			loadedCount++
		}
		// regular is sorted by LastUpdated desc (newest -> oldest).
		// Load in reverse so in-memory LRU order stays oldest -> newest.
		for i := len(regular) - 1; i >= 0; i-- {
			row := regular[i]
			entry.LatencyTable.LoadEntryClassified(row.Domain, node.DomainLatencyStats{
				Ewma:        time.Duration(row.EwmaNs),
				LastUpdated: time.Unix(0, row.LastUpdatedNs),
			}, false)
			loadedCount++
		}
	}
	log.Printf("Loaded %d latency entries from cache.db (trimmed=%d)", loadedCount, trimmedCount)
	return nil
}

// bootstrapNodes loads cached node data from persistence for bootstrap recovery.
// Direct outbounds warm first; restored health then builds relay candidate Views;
// relay-aware outbounds warm last so eager protocol startup can use candidates.
func bootstrapNodes(
	engine *state.StateEngine,
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
	outboundMgr *outbound.OutboundManager,
	envCfg *config.EnvConfig,
	latencyAuthorities []string,
) error {
	hashes, err := loadBootstrapNodeStatics(engine, pool, envCfg)
	if err != nil {
		return err
	}

	if err := restoreBootstrapSubscriptionBindings(engine, pool, subManager); err != nil {
		return err
	}

	directHashes, relayHashes := partitionBootstrapHashesByRelay(hashes, pool, subManager)
	warmupBootstrapOutbounds(directHashes, outboundMgr)
	if err := restoreBootstrapNodeDynamics(engine, pool); err != nil {
		return err
	}
	if err := restoreBootstrapNodeLatencies(
		engine,
		pool,
		envCfg.MaxLatencyTableEntries,
		latencyAuthorities,
	); err != nil {
		return err
	}

	// Populate relay candidate Views from restored direct-node health before
	// starting protocols that may eagerly use their detour during Build.
	pool.RebuildAllPlatforms()
	warmupBootstrapOutbounds(relayHashes, outboundMgr)
	return nil
}

// partitionBootstrapHashesByRelay separates direct and relayed identities so
// bootstrap can establish relay candidates before relay-aware outbounds start.
func partitionBootstrapHashesByRelay(
	hashes []node.Hash,
	pool *topology.GlobalNodePool,
	subManager *topology.SubscriptionManager,
) (direct []node.Hash, relayed []node.Hash) {
	resolver := newNodeRelayPlatformResolver(subManager)
	for _, hash := range hashes {
		entry, ok := pool.GetEntry(hash)
		if !ok {
			continue
		}
		relayPlatformID, err := resolver(entry)
		if err == nil && relayPlatformID == "" {
			direct = append(direct, hash)
			continue
		}
		relayed = append(relayed, hash)
	}
	return direct, relayed
}

func (a *runtimeStatsAdapter) DialShadowStats() routing.DialShadowStats {
	return a.router.DialShadowStats()
}
