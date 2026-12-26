package proxy

import (
	"context"
	"net"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type OutboundTransportConfig struct {
	MaxIdleConns        int
	MaxIdleConnsPerHost int
	IdleConnTimeout     time.Duration
	// MaxTransports bounds the number of per-node HTTP transports retained in
	// the shared pool. Per-transport idle limits are not process-wide caps.
	MaxTransports int
}

const (
	defaultTransportMaxIdleConns        = 1024
	defaultTransportMaxIdleConnsPerHost = 64
	defaultTransportIdleConnTimeout     = 90 * time.Second
	defaultTransportMaxTransports       = 256
	defaultTransportTLSHandshakeTimeout = 10 * time.Second
)

func normalizeOutboundTransportConfig(cfg OutboundTransportConfig) OutboundTransportConfig {
	if cfg.MaxIdleConns <= 0 {
		cfg.MaxIdleConns = defaultTransportMaxIdleConns
	}
	if cfg.MaxIdleConnsPerHost <= 0 {
		cfg.MaxIdleConnsPerHost = defaultTransportMaxIdleConnsPerHost
	}
	if cfg.IdleConnTimeout <= 0 {
		cfg.IdleConnTimeout = defaultTransportIdleConnTimeout
	}
	if cfg.MaxTransports <= 0 {
		cfg.MaxTransports = defaultTransportMaxTransports
	}
	return cfg
}

// OutboundTransportPool manages reusable outbound HTTP transports keyed by node hash.
// A single instance should be shared by forward/reverse proxies so keep-alive pools
// are reused and can be evicted on node removal.
type OutboundTransportPool struct {
	config      OutboundTransportConfig
	transports  *xsync.Map[node.Hash, transportEntry]
	mu          sync.Mutex
	order       []transportEntry
	defaultSink MetricsEventSink
}

type transportEntry struct {
	hash      node.Hash
	outbound  adapter.Outbound
	transport *http.Transport
}

func newOutboundTransportPool() *OutboundTransportPool {
	return NewOutboundTransportPool(OutboundTransportConfig{})
}

func newOutboundTransportPoolWithConfig(cfg OutboundTransportConfig) *OutboundTransportPool {
	return NewOutboundTransportPool(cfg)
}

// NewOutboundTransportPool creates a transport pool with normalized settings.
func NewOutboundTransportPool(cfg OutboundTransportConfig) *OutboundTransportPool {
	return &OutboundTransportPool{
		config:     normalizeOutboundTransportConfig(cfg),
		transports: xsync.NewMap[node.Hash, transportEntry](),
	}
}

// SetMetricsSink sets the sink used when callers do not provide one explicitly.
// It is applied to transports created after the call; existing transports keep
// their sink so connection accounting remains consistent for their lifetime.
func (p *OutboundTransportPool) SetMetricsSink(sink MetricsEventSink) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.defaultSink = sink
	p.mu.Unlock()
}

// Get reuses a transport only while its node hash and outbound instance match.
func (p *OutboundTransportPool) Get(
	hash node.Hash,
	ob adapter.Outbound,
	sink MetricsEventSink,
) *http.Transport {
	p.mu.Lock()
	current, ok := p.transports.Load(hash)
	// shortcut: uncomparable outbounds are not reused; add explicit identity if they need pooling.
	if ok && reflect.ValueOf(current.outbound).Comparable() && current.outbound == ob {
		p.mu.Unlock()
		return current.transport
	}
	var evicted []*http.Transport
	if ok {
		evicted = append(evicted, current.transport)
	}
	if sink == nil {
		sink = p.defaultSink
	}
	transport := p.newReusableOutboundTransport(ob, sink)
	entry := transportEntry{hash: hash, outbound: ob, transport: transport}
	p.transports.Store(hash, entry)
	p.order = slices.DeleteFunc(p.order, func(entry transportEntry) bool { return entry.hash == hash })
	p.order = append(p.order, entry)
	for len(p.order) > p.config.MaxTransports {
		oldest := p.order[0]
		p.order = p.order[1:]
		current, ok := p.transports.Load(oldest.hash)
		if !ok || current.transport != oldest.transport {
			continue
		}
		p.transports.Delete(oldest.hash)
		evicted = append(evicted, oldest.transport)
	}
	p.mu.Unlock()
	for _, old := range evicted {
		old.CloseIdleConnections()
	}
	return transport
}

// Evict closes idle connections for one node transport and removes it from pool.
func (p *OutboundTransportPool) Evict(hash node.Hash) {
	p.mu.Lock()
	entry, ok := p.transports.LoadAndDelete(hash)
	p.order = slices.DeleteFunc(p.order, func(entry transportEntry) bool { return entry.hash == hash })
	p.mu.Unlock()
	if !ok || entry.transport == nil {
		return
	}
	entry.transport.CloseIdleConnections()
}

// CloseAll closes idle connections and clears all pooled transports.
func (p *OutboundTransportPool) CloseAll() {
	p.mu.Lock()
	var transports []*http.Transport
	p.transports.Range(func(_ node.Hash, entry transportEntry) bool {
		if entry.transport != nil {
			transports = append(transports, entry.transport)
		}
		return true
	})
	p.transports.Clear()
	p.order = nil
	p.mu.Unlock()
	for _, transport := range transports {
		transport.CloseIdleConnections()
	}
}

func (p *OutboundTransportPool) transportCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := 0
	p.transports.Range(func(_ node.Hash, _ transportEntry) bool {
		count++
		return true
	})
	return count
}

func (p *OutboundTransportPool) newReusableOutboundTransport(ob adapter.Outbound, sink MetricsEventSink) *http.Transport {
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCtx, cancel := netutil.ApplyDialDeadline(ctx)
			defer cancel()
			conn, err := netutil.DialWithSetup(dialCtx, func(lifetime context.Context) (net.Conn, error) {
				conn, err := ob.DialContext(lifetime, network, M.ParseSocksaddr(addr))
				if err == nil {
					err = netutil.CompleteEarlyHandshake(lifetime, conn)
				}
				return conn, err
			})
			if err != nil {
				return nil, err
			}
			if sink != nil {
				sink.OnConnectionLifecycle(ConnectionOutbound, ConnectionOpen)
				conn = newCountingConn(conn, sink)
			}
			return conn, nil
		},
		DisableKeepAlives:   false,
		ForceAttemptHTTP2:   true,
		TLSHandshakeTimeout: defaultTransportTLSHandshakeTimeout,
		MaxIdleConns:        p.config.MaxIdleConns,
		MaxIdleConnsPerHost: p.config.MaxIdleConnsPerHost,
		IdleConnTimeout:     p.config.IdleConnTimeout,
	}
}

func newDirectHTTPTransport(cfg OutboundTransportConfig, sink MetricsEventSink) *http.Transport {
	cfg = normalizeOutboundTransportConfig(cfg)
	dialer := &net.Dialer{}
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCtx, cancel := netutil.ApplyDialDeadline(ctx)
			defer cancel()
			conn, err := netutil.DialWithSetup(dialCtx, func(lifetime context.Context) (net.Conn, error) {
				return dialer.DialContext(lifetime, network, addr)
			})
			if err != nil {
				return nil, err
			}
			if sink != nil {
				sink.OnConnectionLifecycle(ConnectionOutbound, ConnectionOpen)
				conn = newCountingConn(conn, sink)
			}
			return conn, nil
		},
		DisableKeepAlives:   false,
		ForceAttemptHTTP2:   true,
		TLSHandshakeTimeout: defaultTransportTLSHandshakeTimeout,
		MaxIdleConns:        cfg.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.MaxIdleConnsPerHost,
		IdleConnTimeout:     cfg.IdleConnTimeout,
	}
}
