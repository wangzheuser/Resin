package config

import (
	"strings"
	"testing"
	"time"
)

func TestOutboundCacheEnvDefaults(t *testing.T) {
	setEnvs(t, requiredEnvs())
	cfg, err := LoadEnvConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OutboundCacheMaxEntries != 512 || cfg.OutboundBuildConcurrency != 4 || cfg.OutboundCacheIdleTimeout != 5*time.Minute || cfg.DebugListenAddress != "" || cfg.OutboundDialRate != 40 || cfg.OutboundDialBurst != 80 || cfg.OutboundDialConcurrency != 64 || cfg.OutboundDialWaitTimeout != 2*time.Second {
		t.Fatalf("unexpected resource defaults: cache=%d build=%d idle=%v debug=%q dial=%d/%d/%d/%v", cfg.OutboundCacheMaxEntries, cfg.OutboundBuildConcurrency, cfg.OutboundCacheIdleTimeout, cfg.DebugListenAddress, cfg.OutboundDialRate, cfg.OutboundDialBurst, cfg.OutboundDialConcurrency, cfg.OutboundDialWaitTimeout)
	}
}

func TestOutboundCacheEnvOverrides(t *testing.T) {
	envs := requiredEnvs()
	envs["RESIN_OUTBOUND_CACHE_MAX_ENTRIES"] = "1024"
	envs["RESIN_OUTBOUND_BUILD_CONCURRENCY"] = "8"
	envs["RESIN_OUTBOUND_CACHE_IDLE_TIMEOUT"] = "2m"
	envs["RESIN_DEBUG_LISTEN_ADDRESS"] = "127.0.0.1:6060"
	envs["RESIN_OUTBOUND_DIAL_RATE"] = "20"
	envs["RESIN_OUTBOUND_DIAL_BURST"] = "30"
	envs["RESIN_OUTBOUND_DIAL_CONCURRENCY"] = "12"
	envs["RESIN_OUTBOUND_DIAL_WAIT_TIMEOUT"] = "750ms"
	setEnvs(t, envs)
	cfg, err := LoadEnvConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.OutboundCacheMaxEntries != 1024 || cfg.OutboundBuildConcurrency != 8 || cfg.OutboundCacheIdleTimeout != 2*time.Minute || cfg.DebugListenAddress != "127.0.0.1:6060" || cfg.OutboundDialRate != 20 || cfg.OutboundDialBurst != 30 || cfg.OutboundDialConcurrency != 12 || cfg.OutboundDialWaitTimeout != 750*time.Millisecond {
		t.Fatal("overrides not applied")
	}
}

func TestResourceEnvValidation(t *testing.T) {
	for _, tt := range []struct{ key, value string }{
		{"RESIN_OUTBOUND_CACHE_MAX_ENTRIES", "0"},
		{"RESIN_OUTBOUND_CACHE_MAX_ENTRIES", "100001"},
		{"RESIN_OUTBOUND_BUILD_CONCURRENCY", "0"},
		{"RESIN_OUTBOUND_BUILD_CONCURRENCY", "129"},
		{"RESIN_OUTBOUND_CACHE_IDLE_TIMEOUT", "0s"},
		{"RESIN_OUTBOUND_CACHE_IDLE_TIMEOUT", "-1m"},
		{"RESIN_OUTBOUND_DIAL_RATE", "0"},
		{"RESIN_OUTBOUND_DIAL_BURST", "0"},
		{"RESIN_OUTBOUND_DIAL_CONCURRENCY", "0"},
		{"RESIN_OUTBOUND_DIAL_WAIT_TIMEOUT", "0s"},
		{"RESIN_DEBUG_LISTEN_ADDRESS", "0.0.0.0:6060"},
		{"RESIN_DEBUG_LISTEN_ADDRESS", "[::]:6060"},
		{"RESIN_DEBUG_LISTEN_ADDRESS", "localhost:6060"},
		{"RESIN_DEBUG_LISTEN_ADDRESS", "127.0.0.1:0"},
	} {
		t.Run(tt.key+"/"+tt.value, func(t *testing.T) {
			envs := requiredEnvs()
			envs[tt.key] = tt.value
			setEnvs(t, envs)
			_, err := LoadEnvConfig()
			if err == nil {
				t.Fatal("invalid resource setting accepted")
			}
			if !strings.Contains(err.Error(), tt.key) && !strings.Contains(err.Error(), "outbound cache") {
				t.Fatalf("wrong validation: %v", err)
			}
		})
	}
}
