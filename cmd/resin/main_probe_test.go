package main

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/geoip"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/proxy"
	"github.com/Resinat/Resin/internal/state"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type probeRuntimeOutbound struct {
	adapter.Outbound
	dials atomic.Int32
}

func (o *probeRuntimeOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	o.dials.Add(1)
	return nil, errors.New("probe test dial")
}

func TestTopologyRuntime_ProbeTransportSelection(t *testing.T) {
	for _, kind := range []string{"egress", "latency"} {
		t.Run(kind, func(t *testing.T) {
			engine, closer, err := state.PersistenceBootstrap(t.TempDir(), t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = closer.Close() })
			env := newDefaultPlatformEnvConfig()
			env.ProbeTimeout = time.Second
			env.MaxLatencyTableEntries = 16
			var runtimeCfg atomic.Pointer[config.RuntimeConfig]
			runtimeCfg.Store(config.NewDefaultRuntimeConfig())
			transports := proxy.NewOutboundTransportPool(proxy.OutboundTransportConfig{MaxTransports: 1})
			t.Cleanup(transports.CloseAll)
			rt, err := newTopologyRuntime(engine, env, &runtimeCfg, geoip.NewService(geoip.ServiceConfig{}), nil, transports, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.cachedOutboundBuilder.Close() })
			t.Cleanup(rt.probeMgr.Stop)

			sentinelHash := node.Hash{1}
			sentinelOutbound := &probeRuntimeOutbound{}
			sentinel := transports.Get(sentinelHash, sentinelOutbound, nil)
			hash := node.Hash{2}
			entry := node.NewNodeEntry(hash, nil, time.Now(), 16)
			ob := adapter.Outbound(&probeRuntimeOutbound{})
			entry.Outbound.Store(&ob)
			rt.pool.LoadNodeFromBootstrap(entry)
			t.Cleanup(entry.LatencyTable.Close)
			for range 2 {
				if kind == "egress" {
					_, err = rt.probeMgr.ProbeEgressSync(hash)
				} else {
					_, err = rt.probeMgr.ProbeLatencySync(hash)
				}
				if err == nil {
					t.Fatal("expected the mock outbound's dial error")
				}
			}
			if got := ob.(*probeRuntimeOutbound).dials.Load(); got != 2 {
				t.Fatalf("probe dials = %d, want 2", got)
			}
			keptSentinel := transports.Get(sentinelHash, sentinelOutbound, nil) == sentinel
			if keptSentinel != (kind == "egress") {
				t.Fatalf("sentinel retained = %v: egress must bypass the pool, latency must still use it", keptSentinel)
			}
		})
	}
}
