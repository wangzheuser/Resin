// Package config handles environment-based configuration loading and runtime config models.
package config

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/robfig/cron/v3"
)

// EnvConfig holds all environment-variable-driven settings (not hot-updatable).
type EnvConfig struct {
	// Directories
	CacheDir string
	StateDir string
	LogDir   string

	// Network
	ListenAddress      string
	DebugListenAddress string

	// Ports
	ResinPort       int
	APIMaxBodyBytes int

	// Core
	MaxLatencyTableEntries                          int
	ProbeConcurrency                                int
	OutboundCacheMaxEntries                         int
	OutboundCacheMaxWireGuardEntries                int
	OutboundBuildConcurrency                        int
	OutboundCacheIdleTimeout                        time.Duration
	GeoIPUpdateSchedule                             string
	IPQSAPIKey                                      string
	EgressIntelDailyLimit                           int
	EgressIntelTTL                                  time.Duration
	DefaultPlatformStickyTTL                        time.Duration
	DefaultPlatformRegexFilters                     []string
	DefaultPlatformRegionFilters                    []string
	DefaultPlatformReverseProxyMissAction           string
	DefaultPlatformReverseProxyEmptyAccountBehavior string
	DefaultPlatformReverseProxyFixedAccountHeader   string
	DefaultPlatformAllocationPolicy                 string
	ProbeTimeout                                    time.Duration
	ResourceFetchTimeout                            time.Duration
	SubscriptionProxyURL                            string
	NodeDNSUpstreams                                []string
	ProxyTransportMaxIdleConns                      int
	ProxyTransportMaxIdleConnsPerHost               int
	ProxyTransportIdleConnTimeout                   time.Duration
	ProxyTransportMaxTransports                     int
	ProxyBypassRules                                []string
	ProxyConnectIdleTimeout                         time.Duration
	ProxyConnectMaxLifetime                         time.Duration
	MaxInboundConnections                           int
	OutboundDialRate                                int
	OutboundDialBurst                               int
	OutboundDialConcurrency                         int
	OutboundDialBackgroundConcurrency               int
	OutboundDialWaitTimeout                         time.Duration

	// Request log
	RequestLogQueueSize           int
	RequestLogQueueFlushBatchSize int
	RequestLogQueueFlushInterval  time.Duration
	RequestLogDBMaxMB             int
	RequestLogDBRetainCount       int

	// Auth
	AuthVersion AuthVersion
	AdminToken  string
	ProxyToken  string

	// Metrics
	MetricThroughputIntervalSeconds   int
	MetricThroughputRetentionSeconds  int
	MetricBucketSeconds               int
	MetricConnectionsIntervalSeconds  int
	MetricConnectionsRetentionSeconds int
	MetricLeasesIntervalSeconds       int
	MetricLeasesRetentionSeconds      int
	MetricLatencyBinWidthMS           int
	MetricLatencyBinOverflowMS        int
}

// DefaultNodeDNSUpstreams returns the default node DNS upstream URI list.
func DefaultNodeDNSUpstreams() []string {
	return []string{
		"https://doh.pub/dns-query",
		"https://dns.alidns.com/dns-query",
		"tls://223.5.5.5?sni=dns.alidns.com",
		"local",
	}
}

// LoadEnvConfig reads environment variables and returns a validated EnvConfig.
// Returns an error if any required variable is missing or any value is invalid.
func LoadEnvConfig() (*EnvConfig, error) {
	cfg := &EnvConfig{}
	var errs []string

	// --- Directories ---
	cfg.CacheDir = envStr("RESIN_CACHE_DIR", "/var/cache/resin")
	cfg.StateDir = envStr("RESIN_STATE_DIR", "/var/lib/resin")
	cfg.LogDir = envStr("RESIN_LOG_DIR", "/var/log/resin")
	cfg.ListenAddress = strings.TrimSpace(envStr("RESIN_LISTEN_ADDRESS", "0.0.0.0"))
	cfg.DebugListenAddress = strings.TrimSpace(envStr("RESIN_DEBUG_LISTEN_ADDRESS", ""))

	// --- Ports ---
	cfg.ResinPort = envInt("RESIN_PORT", 2260, &errs)
	cfg.APIMaxBodyBytes = envInt("RESIN_API_MAX_BODY_BYTES", 8<<20, &errs)

	// --- Core ---
	cfg.MaxLatencyTableEntries = envInt("RESIN_MAX_LATENCY_TABLE_ENTRIES", 12, &errs)
	cfg.ProbeConcurrency = envInt("RESIN_PROBE_CONCURRENCY", 16, &errs)
	cfg.OutboundCacheMaxEntries = envInt("RESIN_OUTBOUND_CACHE_MAX_ENTRIES", 512, &errs)
	cfg.OutboundCacheMaxWireGuardEntries = envInt("RESIN_OUTBOUND_CACHE_MAX_WIREGUARD_ENTRIES", 0, &errs)
	cfg.OutboundBuildConcurrency = envInt("RESIN_OUTBOUND_BUILD_CONCURRENCY", 4, &errs)
	cfg.OutboundCacheIdleTimeout = envDuration("RESIN_OUTBOUND_CACHE_IDLE_TIMEOUT", 5*time.Minute, &errs)
	cfg.GeoIPUpdateSchedule = envStr("RESIN_GEOIP_UPDATE_SCHEDULE", "0 7 * * *")
	cfg.IPQSAPIKey = strings.TrimSpace(envStr("RESIN_IPQS_API_KEY", ""))
	cfg.EgressIntelDailyLimit = envInt("RESIN_EGRESS_INTEL_DAILY_LIMIT", 50, &errs)
	cfg.EgressIntelTTL = envDuration("RESIN_EGRESS_INTEL_TTL", 72*time.Hour, &errs)
	validatePositive("RESIN_EGRESS_INTEL_DAILY_LIMIT", cfg.EgressIntelDailyLimit, &errs)
	if cfg.EgressIntelTTL < time.Minute || cfg.EgressIntelTTL > 7*24*time.Hour {
		errs = append(errs, "RESIN_EGRESS_INTEL_TTL must be between 1m and 168h")
	}
	cfg.DefaultPlatformStickyTTL = envDuration("RESIN_DEFAULT_PLATFORM_STICKY_TTL", 7*24*time.Hour, &errs)
	cfg.DefaultPlatformRegexFilters = envStringSlice("RESIN_DEFAULT_PLATFORM_REGEX_FILTERS", []string{}, &errs)
	cfg.DefaultPlatformRegionFilters = envStringSlice("RESIN_DEFAULT_PLATFORM_REGION_FILTERS", []string{}, &errs)
	cfg.DefaultPlatformReverseProxyMissAction = envStr(
		"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_MISS_ACTION",
		string(platform.ReverseProxyMissActionTreatAsEmpty),
	)
	cfg.DefaultPlatformReverseProxyEmptyAccountBehavior = envStr(
		"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_EMPTY_ACCOUNT_BEHAVIOR",
		string(platform.ReverseProxyEmptyAccountBehaviorAccountHeaderRule),
	)
	cfg.DefaultPlatformReverseProxyFixedAccountHeader = strings.TrimSpace(envStr(
		"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_FIXED_ACCOUNT_HEADER",
		"Authorization",
	))
	cfg.DefaultPlatformAllocationPolicy = envStr(
		"RESIN_DEFAULT_PLATFORM_ALLOCATION_POLICY",
		string(platform.AllocationPolicyBalanced),
	)
	cfg.ProbeTimeout = envDuration("RESIN_PROBE_TIMEOUT", 15*time.Second, &errs)
	cfg.SubscriptionProxyURL = strings.TrimSpace(os.Getenv("RESIN_SUBSCRIPTION_PROXY_URL"))
	if err := netutil.ValidateSubscriptionProxy(cfg.SubscriptionProxyURL); err != nil {
		errs = append(errs, err.Error())
	}
	cfg.ResourceFetchTimeout = envDuration("RESIN_RESOURCE_FETCH_TIMEOUT", 30*time.Second, &errs)
	cfg.NodeDNSUpstreams = envStringSlice("RESIN_NODE_DNS_UPSTREAMS", DefaultNodeDNSUpstreams(), &errs)
	cfg.ProxyTransportMaxIdleConns = envInt("RESIN_PROXY_TRANSPORT_MAX_IDLE_CONNS", 256, &errs)
	cfg.ProxyTransportMaxIdleConnsPerHost = envInt("RESIN_PROXY_TRANSPORT_MAX_IDLE_CONNS_PER_HOST", 16, &errs)
	cfg.ProxyTransportIdleConnTimeout = envDuration("RESIN_PROXY_TRANSPORT_IDLE_CONN_TIMEOUT", 60*time.Second, &errs)
	cfg.ProxyTransportMaxTransports = envInt("RESIN_PROXY_TRANSPORT_MAX_NODES", 256, &errs)
	cfg.ProxyBypassRules = envDelimitedStringSlice("RESIN_PROXY_BYPASS", []string{})
	cfg.ProxyConnectIdleTimeout = envDuration("RESIN_PROXY_CONNECT_IDLE_TIMEOUT", 2*time.Minute, &errs)
	cfg.ProxyConnectMaxLifetime = envDuration("RESIN_PROXY_CONNECT_MAX_LIFETIME", 30*time.Minute, &errs)
	// Keep the process-level admission cap below the host's typical local TCP
	// budget. Long-lived CONNECT clients are counted until their socket closes.
	cfg.MaxInboundConnections = envInt("RESIN_MAX_INBOUND_CONNECTIONS", 256, &errs)
	cfg.OutboundDialRate = envInt("RESIN_OUTBOUND_DIAL_RATE", 40, &errs)
	cfg.OutboundDialBurst = envInt("RESIN_OUTBOUND_DIAL_BURST", 80, &errs)
	cfg.OutboundDialConcurrency = envInt("RESIN_OUTBOUND_DIAL_CONCURRENCY", 64, &errs)
	cfg.OutboundDialBackgroundConcurrency = envInt("RESIN_OUTBOUND_DIAL_BACKGROUND_CONCURRENCY", 0, &errs)
	cfg.OutboundDialWaitTimeout = envDuration("RESIN_OUTBOUND_DIAL_WAIT_TIMEOUT", 2*time.Second, &errs)

	// --- Request log ---
	cfg.RequestLogQueueSize = envInt("RESIN_REQUEST_LOG_QUEUE_SIZE", 8192, &errs)
	cfg.RequestLogQueueFlushBatchSize = envInt("RESIN_REQUEST_LOG_QUEUE_FLUSH_BATCH_SIZE", 4096, &errs)
	cfg.RequestLogQueueFlushInterval = envDuration("RESIN_REQUEST_LOG_QUEUE_FLUSH_INTERVAL", 5*time.Minute, &errs)
	cfg.RequestLogDBMaxMB = envInt("RESIN_REQUEST_LOG_DB_MAX_MB", 128, &errs)
	cfg.RequestLogDBRetainCount = envInt("RESIN_REQUEST_LOG_DB_RETAIN_COUNT", 5, &errs)

	// --- Auth (must be defined; empty means auth disabled) ---
	authVersionRaw, hasAuthVersion := os.LookupEnv("RESIN_AUTH_VERSION")
	adminToken, hasAdminToken := os.LookupEnv("RESIN_ADMIN_TOKEN")
	proxyToken, hasProxyToken := os.LookupEnv("RESIN_PROXY_TOKEN")
	cfg.AuthVersion = NormalizeAuthVersion(authVersionRaw)
	cfg.AdminToken = adminToken
	cfg.ProxyToken = proxyToken

	// --- Metrics ---
	cfg.MetricThroughputIntervalSeconds = envInt("RESIN_METRIC_THROUGHPUT_INTERVAL_SECONDS", 2, &errs)
	cfg.MetricThroughputRetentionSeconds = envInt("RESIN_METRIC_THROUGHPUT_RETENTION_SECONDS", 3600, &errs)
	cfg.MetricBucketSeconds = envInt("RESIN_METRIC_BUCKET_SECONDS", 3600, &errs)
	cfg.MetricConnectionsIntervalSeconds = envInt("RESIN_METRIC_CONNECTIONS_INTERVAL_SECONDS", 15, &errs)
	cfg.MetricConnectionsRetentionSeconds = envInt("RESIN_METRIC_CONNECTIONS_RETENTION_SECONDS", 18000, &errs)
	cfg.MetricLeasesIntervalSeconds = envInt("RESIN_METRIC_LEASES_INTERVAL_SECONDS", 5, &errs)
	cfg.MetricLeasesRetentionSeconds = envInt("RESIN_METRIC_LEASES_RETENTION_SECONDS", 18000, &errs)
	cfg.MetricLatencyBinWidthMS = envInt("RESIN_METRIC_LATENCY_BIN_WIDTH_MS", 100, &errs)
	cfg.MetricLatencyBinOverflowMS = envInt("RESIN_METRIC_LATENCY_BIN_OVERFLOW_MS", 3000, &errs)

	// --- Validation ---
	if !hasAuthVersion {
		errs = append(
			errs,
			fmt.Sprintf(
				"RESIN_AUTH_VERSION must be defined (allowed: %s, %s). If you are upgrading from an older version, set RESIN_AUTH_VERSION=%s first for compatibility, then migrate and switch to %s. Migration guide: %s",
				AuthVersionLegacyV0,
				AuthVersionV1,
				AuthVersionLegacyV0,
				AuthVersionV1,
				AuthMigrationGuideURL,
			),
		)
	} else if cfg.AuthVersion == "" {
		errs = append(
			errs,
			fmt.Sprintf(
				"RESIN_AUTH_VERSION: invalid value %q (allowed: %s, %s)",
				authVersionRaw,
				AuthVersionLegacyV0,
				AuthVersionV1,
			),
		)
	}

	if !hasAdminToken {
		errs = append(errs, "RESIN_ADMIN_TOKEN must be defined (can be empty)")
	}
	if !hasProxyToken {
		errs = append(errs, "RESIN_PROXY_TOKEN must be defined (can be empty)")
	} else {
		if cfg.ProxyToken != "" {
			switch cfg.AuthVersion {
			case AuthVersionV1:
				if err := ValidateProxyTokenForV1(cfg.ProxyToken); err != nil {
					errs = append(
						errs,
						fmt.Sprintf(
							"RESIN_PROXY_TOKEN: %v. For migration, update RESIN_PROXY_TOKEN to a V1-compatible value. Migration guide: %s",
							err,
							AuthMigrationGuideURL,
						),
					)
				}
			case AuthVersionLegacyV0:
				if strings.Contains(cfg.ProxyToken, ":") || strings.Contains(cfg.ProxyToken, "@") {
					errs = append(errs, "RESIN_PROXY_TOKEN must not contain ':' or '@' when RESIN_AUTH_VERSION=LEGACY_V0")
				}
			default:
				// Keep validation deterministic even when auth version itself is invalid.
				if strings.Contains(cfg.ProxyToken, ":") || strings.Contains(cfg.ProxyToken, "@") {
					errs = append(errs, "RESIN_PROXY_TOKEN must not contain ':' or '@'")
				}
			}
		}
		if cfg.ProxyToken == "api" || cfg.ProxyToken == "healthz" || cfg.ProxyToken == "ui" {
			errs = append(errs, "RESIN_PROXY_TOKEN must not be reserved keyword: api, healthz, ui")
		}
	}
	if cfg.ListenAddress == "" {
		errs = append(errs, "RESIN_LISTEN_ADDRESS must not be empty")
	}

	if cfg.DebugListenAddress != "" {
		addr, err := netip.ParseAddrPort(cfg.DebugListenAddress)
		if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
			errs = append(errs, "RESIN_DEBUG_LISTEN_ADDRESS must be a loopback IP and nonzero port")
		}
	}
	validatePositive("RESIN_OUTBOUND_CACHE_MAX_ENTRIES", cfg.OutboundCacheMaxEntries, &errs)
	if cfg.OutboundCacheMaxWireGuardEntries == 0 {
		cfg.OutboundCacheMaxWireGuardEntries = max(1, cfg.OutboundCacheMaxEntries/16)
	}
	if cfg.OutboundCacheMaxWireGuardEntries < 1 || cfg.OutboundCacheMaxWireGuardEntries > cfg.OutboundCacheMaxEntries {
		errs = append(errs, "RESIN_OUTBOUND_CACHE_MAX_WIREGUARD_ENTRIES must be between 1 and RESIN_OUTBOUND_CACHE_MAX_ENTRIES")
	}
	validatePositive("RESIN_OUTBOUND_BUILD_CONCURRENCY", cfg.OutboundBuildConcurrency, &errs)
	if cfg.OutboundCacheMaxEntries > 100000 || cfg.OutboundBuildConcurrency > 128 {
		errs = append(errs, "outbound cache entries must be <= 100000 and build concurrency <= 128")
	}
	if cfg.OutboundCacheIdleTimeout <= 0 {
		errs = append(errs, "RESIN_OUTBOUND_CACHE_IDLE_TIMEOUT must be positive")
	}
	validatePort("RESIN_PORT", cfg.ResinPort, &errs)
	validatePositive("RESIN_API_MAX_BODY_BYTES", cfg.APIMaxBodyBytes, &errs)

	validatePositive("RESIN_MAX_LATENCY_TABLE_ENTRIES", cfg.MaxLatencyTableEntries, &errs)
	if cfg.MaxLatencyTableEntries > 32 {
		errs = append(errs, "RESIN_MAX_LATENCY_TABLE_ENTRIES must be <= 32")
	}
	validatePositive("RESIN_PROBE_CONCURRENCY", cfg.ProbeConcurrency, &errs)
	if cfg.ProbeConcurrency > 10000 {
		errs = append(errs, "RESIN_PROBE_CONCURRENCY must be <= 10000")
	}
	if _, err := cron.ParseStandard(cfg.GeoIPUpdateSchedule); err != nil {
		errs = append(errs, fmt.Sprintf("RESIN_GEOIP_UPDATE_SCHEDULE: invalid cron expression %q: %v", cfg.GeoIPUpdateSchedule, err))
	}
	if cfg.DefaultPlatformStickyTTL <= 0 {
		errs = append(errs, "RESIN_DEFAULT_PLATFORM_STICKY_TTL must be positive")
	}
	for _, pattern := range cfg.DefaultPlatformRegexFilters {
		if _, err := regexp.Compile(pattern); err != nil {
			errs = append(errs, fmt.Sprintf("RESIN_DEFAULT_PLATFORM_REGEX_FILTERS: invalid regex %q: %v", pattern, err))
		}
	}
	if err := platform.ValidateRegionFilters(cfg.DefaultPlatformRegionFilters); err != nil {
		errs = append(errs, fmt.Sprintf("RESIN_DEFAULT_PLATFORM_REGION_FILTERS: %v", err))
	}
	normalizedMissAction := platform.NormalizeReverseProxyMissAction(cfg.DefaultPlatformReverseProxyMissAction)
	if normalizedMissAction == "" {
		errs = append(errs, fmt.Sprintf(
			"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_MISS_ACTION: invalid value %q (allowed: %s, %s)",
			cfg.DefaultPlatformReverseProxyMissAction,
			platform.ReverseProxyMissActionTreatAsEmpty,
			platform.ReverseProxyMissActionReject,
		))
	} else {
		cfg.DefaultPlatformReverseProxyMissAction = string(normalizedMissAction)
	}
	if !platform.ReverseProxyEmptyAccountBehavior(cfg.DefaultPlatformReverseProxyEmptyAccountBehavior).IsValid() {
		errs = append(errs, fmt.Sprintf(
			"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_EMPTY_ACCOUNT_BEHAVIOR: invalid value %q (allowed: %s, %s, %s)",
			cfg.DefaultPlatformReverseProxyEmptyAccountBehavior,
			platform.ReverseProxyEmptyAccountBehaviorRandom,
			platform.ReverseProxyEmptyAccountBehaviorFixedHeader,
			platform.ReverseProxyEmptyAccountBehaviorAccountHeaderRule,
		))
	}
	normalizedFixedHeaders, fixedHeaders, fixedHeadersErr := platform.NormalizeFixedAccountHeaders(
		cfg.DefaultPlatformReverseProxyFixedAccountHeader,
	)
	if fixedHeadersErr != nil {
		errs = append(
			errs,
			fmt.Sprintf(
				"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_FIXED_ACCOUNT_HEADER: %v",
				fixedHeadersErr,
			),
		)
	} else {
		cfg.DefaultPlatformReverseProxyFixedAccountHeader = normalizedFixedHeaders
	}
	if cfg.DefaultPlatformReverseProxyEmptyAccountBehavior == string(platform.ReverseProxyEmptyAccountBehaviorFixedHeader) &&
		len(fixedHeaders) == 0 {
		errs = append(errs,
			"RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_FIXED_ACCOUNT_HEADER: required when RESIN_DEFAULT_PLATFORM_REVERSE_PROXY_EMPTY_ACCOUNT_BEHAVIOR is FIXED_HEADER",
		)
	}
	if !platform.AllocationPolicy(cfg.DefaultPlatformAllocationPolicy).IsValid() {
		errs = append(errs, fmt.Sprintf(
			"RESIN_DEFAULT_PLATFORM_ALLOCATION_POLICY: invalid value %q (allowed: %s)",
			cfg.DefaultPlatformAllocationPolicy,
			platform.AllocationPolicyOptions(),
		))
	}
	if cfg.ProbeTimeout <= 0 {
		errs = append(errs, "RESIN_PROBE_TIMEOUT must be positive")
	}
	if cfg.ResourceFetchTimeout <= 0 {
		errs = append(errs, "RESIN_RESOURCE_FETCH_TIMEOUT must be positive")
	}
	if len(cfg.NodeDNSUpstreams) == 0 {
		errs = append(errs, "RESIN_NODE_DNS_UPSTREAMS must contain at least one DNS upstream when defined")
	}
	for i, upstream := range cfg.NodeDNSUpstreams {
		if strings.TrimSpace(upstream) == "" {
			errs = append(errs, fmt.Sprintf("RESIN_NODE_DNS_UPSTREAMS[%d] must not be empty", i))
		}
	}
	validatePositive("RESIN_PROXY_TRANSPORT_MAX_IDLE_CONNS", cfg.ProxyTransportMaxIdleConns, &errs)
	validatePositive("RESIN_PROXY_TRANSPORT_MAX_IDLE_CONNS_PER_HOST", cfg.ProxyTransportMaxIdleConnsPerHost, &errs)
	if cfg.ProxyTransportIdleConnTimeout <= 0 {
		errs = append(errs, "RESIN_PROXY_TRANSPORT_IDLE_CONN_TIMEOUT must be positive")
	}
	validatePositive("RESIN_PROXY_TRANSPORT_MAX_NODES", cfg.ProxyTransportMaxTransports, &errs)
	if cfg.ProxyTransportMaxTransports > 100000 {
		errs = append(errs, "RESIN_PROXY_TRANSPORT_MAX_NODES must be <= 100000")
	}
	if cfg.ProxyConnectIdleTimeout <= 0 {
		errs = append(errs, "RESIN_PROXY_CONNECT_IDLE_TIMEOUT must be positive")
	}
	if cfg.ProxyConnectMaxLifetime <= 0 {
		errs = append(errs, "RESIN_PROXY_CONNECT_MAX_LIFETIME must be positive")
	}
	if cfg.ProxyConnectMaxLifetime < cfg.ProxyConnectIdleTimeout {
		errs = append(errs, "RESIN_PROXY_CONNECT_MAX_LIFETIME must be greater than or equal to RESIN_PROXY_CONNECT_IDLE_TIMEOUT")
	}
	validatePositive("RESIN_MAX_INBOUND_CONNECTIONS", cfg.MaxInboundConnections, &errs)
	if cfg.MaxInboundConnections > 100000 {
		errs = append(errs, "RESIN_MAX_INBOUND_CONNECTIONS must be <= 100000")
	}
	validatePositive("RESIN_OUTBOUND_DIAL_RATE", cfg.OutboundDialRate, &errs)
	validatePositive("RESIN_OUTBOUND_DIAL_BURST", cfg.OutboundDialBurst, &errs)
	validatePositive("RESIN_OUTBOUND_DIAL_CONCURRENCY", cfg.OutboundDialConcurrency, &errs)
	if cfg.OutboundDialBackgroundConcurrency == 0 {
		cfg.OutboundDialBackgroundConcurrency = max(1, cfg.OutboundDialConcurrency/4)
	}
	maxBackgroundConcurrency := max(1, cfg.OutboundDialConcurrency/4)
	if cfg.OutboundDialBackgroundConcurrency < 1 || cfg.OutboundDialBackgroundConcurrency > maxBackgroundConcurrency {
		errs = append(errs, "RESIN_OUTBOUND_DIAL_BACKGROUND_CONCURRENCY must be between 1 and one quarter of RESIN_OUTBOUND_DIAL_CONCURRENCY")
	}
	if cfg.OutboundDialRate > 100000 || cfg.OutboundDialBurst > 100000 || cfg.OutboundDialConcurrency > 100000 {
		errs = append(errs, "outbound dial limits must be <= 100000")
	}
	if cfg.OutboundDialWaitTimeout <= 0 {
		errs = append(errs, "RESIN_OUTBOUND_DIAL_WAIT_TIMEOUT must be positive")
	}
	if cfg.ProxyTransportMaxIdleConnsPerHost > cfg.ProxyTransportMaxIdleConns {
		errs = append(
			errs,
			"RESIN_PROXY_TRANSPORT_MAX_IDLE_CONNS_PER_HOST must be less than or equal to RESIN_PROXY_TRANSPORT_MAX_IDLE_CONNS",
		)
	}
	validatePositive("RESIN_REQUEST_LOG_QUEUE_SIZE", cfg.RequestLogQueueSize, &errs)
	validatePositive("RESIN_REQUEST_LOG_QUEUE_FLUSH_BATCH_SIZE", cfg.RequestLogQueueFlushBatchSize, &errs)
	validatePositive("RESIN_REQUEST_LOG_DB_MAX_MB", cfg.RequestLogDBMaxMB, &errs)
	validatePositive("RESIN_REQUEST_LOG_DB_RETAIN_COUNT", cfg.RequestLogDBRetainCount, &errs)
	validatePositive("RESIN_METRIC_THROUGHPUT_INTERVAL_SECONDS", cfg.MetricThroughputIntervalSeconds, &errs)
	validatePositive("RESIN_METRIC_THROUGHPUT_RETENTION_SECONDS", cfg.MetricThroughputRetentionSeconds, &errs)
	validatePositive("RESIN_METRIC_BUCKET_SECONDS", cfg.MetricBucketSeconds, &errs)
	validatePositive("RESIN_METRIC_CONNECTIONS_INTERVAL_SECONDS", cfg.MetricConnectionsIntervalSeconds, &errs)
	validatePositive("RESIN_METRIC_CONNECTIONS_RETENTION_SECONDS", cfg.MetricConnectionsRetentionSeconds, &errs)
	validatePositive("RESIN_METRIC_LEASES_INTERVAL_SECONDS", cfg.MetricLeasesIntervalSeconds, &errs)
	validatePositive("RESIN_METRIC_LEASES_RETENTION_SECONDS", cfg.MetricLeasesRetentionSeconds, &errs)
	validatePositive("RESIN_METRIC_LATENCY_BIN_WIDTH_MS", cfg.MetricLatencyBinWidthMS, &errs)
	validatePositive("RESIN_METRIC_LATENCY_BIN_OVERFLOW_MS", cfg.MetricLatencyBinOverflowMS, &errs)

	if cfg.RequestLogQueueFlushInterval <= 0 {
		errs = append(errs, "RESIN_REQUEST_LOG_QUEUE_FLUSH_INTERVAL must be positive")
	}

	// Queue size must be >= 2x batch size
	if cfg.RequestLogQueueSize < 2*cfg.RequestLogQueueFlushBatchSize {
		errs = append(errs, "RESIN_REQUEST_LOG_QUEUE_SIZE must be at least 2x RESIN_REQUEST_LOG_QUEUE_FLUSH_BATCH_SIZE")
	}

	if len(errs) > 0 {
		return nil, fmt.Errorf("config validation failed:\n  %s", strings.Join(errs, "\n  "))
	}

	return cfg, nil
}

// --- helpers ---

func envStr(key, defaultVal string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return defaultVal
}

func envInt(key string, defaultVal int, errs *[]string) int {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: invalid integer %q", key, v))
		return defaultVal
	}
	return n
}

func envDuration(key string, defaultVal time.Duration, errs *[]string) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: invalid duration %q", key, v))
		return defaultVal
	}
	return d
}

func envStringSlice(key string, defaultVal []string, errs *[]string) []string {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	var out []string
	if err := json.Unmarshal([]byte(v), &out); err != nil {
		*errs = append(*errs, fmt.Sprintf("%s: invalid JSON string array %q", key, v))
		return defaultVal
	}
	if out == nil {
		return []string{}
	}
	return out
}

func envDelimitedStringSlice(key string, defaultVal []string) []string {
	v := os.Getenv(key)
	if v == "" {
		return defaultVal
	}
	return splitDelimitedStringSlice(v)
}

func splitDelimitedStringSlice(raw string) []string {
	fields := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ';' || r == ',' || r == '\n' || r == '\r'
	})
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field != "" {
			out = append(out, field)
		}
	}
	if out == nil {
		return []string{}
	}
	return out
}

func validatePort(name string, value int, errs *[]string) {
	if value < 1 || value > 65535 {
		*errs = append(*errs, fmt.Sprintf("%s: port must be 1-65535, got %d", name, value))
	}
}

func validatePositive(name string, value int, errs *[]string) {
	if value <= 0 {
		*errs = append(*errs, fmt.Sprintf("%s: must be positive, got %d", name, value))
	}
}

const (
	v1ProxyTokenForbiddenChars   = ".:|/\\@?#%~"
	v1ProxyTokenForbiddenSpacing = " \t\r\n"
)

// ValidateProxyTokenForV1 validates proxy token constraints used by auth version V1.
func ValidateProxyTokenForV1(token string) error {
	if strings.ContainsAny(token, v1ProxyTokenForbiddenChars) {
		return fmt.Errorf("must not contain any of %q", v1ProxyTokenForbiddenChars)
	}
	if strings.ContainsAny(token, v1ProxyTokenForbiddenSpacing) {
		return fmt.Errorf("must not contain spaces, tabs, newlines, or carriage returns")
	}
	return nil
}
