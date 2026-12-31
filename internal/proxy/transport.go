package proxy

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type httpDialKey struct{}

var errStaleHTTPRoute = errors.New("HTTP route expired before request")

// The pool is shared across platforms. Bind admission to this request, never to a cached transport.
type routedHTTPTransport struct {
	routedOutbound
	router                    *routing.Router
	pool                      outbound.PoolAccessor
	platform, account, target string
	excluded                  map[netip.Addr]struct{}
	transport                 func(routedOutbound) *http.Transport
	trace                     *upstreamRequestTrace
	tlsHealth                 HealthRecorder
	cancel                    context.CancelCauseFunc
}

func (t *routedHTTPTransport) reselect() bool {
	next, err := resolveRoutedOutboundExcluding(t.router, t.pool, t.platform, t.account, t.target, t.excluded)
	if err != nil {
		return false
	}
	t.routedOutbound = next
	return true
}

// net/http may hand off an HTTP/1 connection before delivering the previous
// response headers. A rejection must not close it under that RoundTrip.
type routedConn struct {
	net.Conn
	handoff   sync.Mutex
	mu        sync.Mutex
	admit     func() bool
	h2Headers chan struct{}
}

// Go's HTTP/2 writer checks Done under the write lock before encoding
// headers. Other goroutines can also call Done, so this check can veto
// the stream but cannot prove that retrying it is safe.
type h2HeaderContext struct {
	context.Context
	pending atomic.Bool
	usable  func() bool
	cancel  context.CancelCauseFunc
}

func (c *h2HeaderContext) Done() <-chan struct{} {
	if c.pending.Load() && !c.usable() && c.pending.Load() {
		c.cancel(errStaleHTTPRoute)
	}
	return c.Context.Done()
}

func (c *routedConn) reserveHeaders(ctx context.Context) func() {
	c.mu.Lock()
	if c.h2Headers == nil {
		c.h2Headers = make(chan struct{}, 1)
	}
	gate := c.h2Headers
	c.mu.Unlock()
	select {
	case gate <- struct{}{}:
		return sync.OnceFunc(func() { <-gate })
	case <-ctx.Done():
		return nil
	}
}

func (c *routedConn) Write(b []byte) (int, error) {
	// HTTP/1 can enqueue a write even after GotConn cancels the request.
	c.mu.Lock()
	if c.admit != nil {
		if !c.admit() {
			c.mu.Unlock()
			return 0, errStaleHTTPRoute
		}
		c.admit = nil
	}
	gate := c.h2Headers
	c.mu.Unlock()
	// A DATA write can also hold the HTTP/2 writer. Let new streams wait
	// in GotConn, but never block the write that owns the header slot.
	if gate != nil {
		select {
		case gate <- struct{}{}:
			defer func() { <-gate }()
		default:
		}
	}
	return c.Conn.Write(b)
}

func (t *routedHTTPTransport) release() {
	if t.cancel != nil {
		t.cancel(nil)
	}
	t.Use.Release()
}

func (t *routedHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	router, target, trace := t.router, t.target, t.trace
	for pick := 0; ; pick++ {
		selected := t.Route
		attempt, cancel := context.WithCancelCause(ctx)
		t.cancel = cancel
		// Idle delivery and a detached dial can race for this request.
		var mu sync.Mutex
		claimed := false
		check := func(dialCtx context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			if claimed {
				return net.ErrClosed
			}
			usable := router.IsRouteUsable(selected, target)
			if err := attempt.Err(); err != nil {
				return err
			}
			if err := dialCtx.Err(); err != nil {
				return err
			}
			if !usable {
				return errStaleHTTPRoute
			}
			claimed = true
			trace.dialStarted.Store(true)
			return nil
		}
		admit := func() bool {
			// A second GotConn can be net/http retrying a partially written request.
			if trace.gotConn.Load() || !router.IsRouteUsable(selected, target) || attempt.Err() != nil {
				cancel(errStaleHTTPRoute)
				return false
			}
			trace.gotConn.Store(true)
			return true
		}
		var held *routedConn
		var releaseHeaders func()
		progress := &httptrace.ClientTrace{WroteRequest: trace.onWrite}
		// Run the admission check after any inherited trace hook, before net/http writes.
		requestCtx := httptrace.WithClientTrace(context.WithValue(attempt, httpDialKey{}, check), progress)
		var headers *h2HeaderContext
		if req.URL.Scheme == "https" {
			headers = &h2HeaderContext{Context: requestCtx, cancel: cancel,
				usable: func() bool { return router.IsRouteUsable(selected, target) }}
			requestCtx = headers
			field, wrote := progress.WroteHeaderField, progress.WroteHeaders
			progress.WroteHeaderField = func(name string, values []string) {
				if name == ":authority" {
					headers.pending.Store(false)
				}
				if field != nil {
					field(name, values)
				}
			}
			progress.WroteHeaders = func() {
				if wrote != nil {
					wrote()
				}
				if releaseHeaders != nil {
					releaseHeaders()
				}
			}
		}
		previous := progress.GotConn
		progress.GotConn = func(info httptrace.GotConnInfo) {
			mu.Lock()
			claimed = true
			mu.Unlock()
			if previous != nil {
				previous(info)
			}
			if held != nil {
				held.handoff.Unlock()
				held = nil
			}
			conn := info.Conn
			if tlsConn, ok := conn.(*tls.Conn); ok {
				if tlsConn.ConnectionState().NegotiatedProtocol == "h2" {
					if !admit() {
						return
					}
					releaseHeaders = tlsConn.NetConn().(*routedConn).reserveHeaders(attempt)
					if releaseHeaders == nil || attempt.Err() != nil {
						return
					}
					if !headers.usable() {
						// net/http cannot begin this stream until GotConn returns.
						trace.gotConn.Store(false)
						cancel(errStaleHTTPRoute)
						return
					}
					headers.pending.Store(true)
					return
				}
				conn = tlsConn.NetConn()
			}
			held = conn.(*routedConn)
			held.handoff.Lock()
			held.mu.Lock()
			held.admit = admit
			held.mu.Unlock()
			if trace.gotConn.Load() || !router.IsRouteUsable(selected, target) {
				cancel(errStaleHTTPRoute)
			}
		}
		if t.tlsHealth != nil && req.URL.Scheme == "https" {
			reporter := newReverseLatencyReporter(t.tlsHealth, selected.NodeHash, netutil.ExtractDomain(target))
			requestCtx = httptrace.WithClientTrace(requestCtx, reporter.clientTrace())
		}
		resp, err := t.transport(t.routedOutbound).RoundTrip(req.WithContext(requestCtx))
		if releaseHeaders != nil {
			releaseHeaders()
		}
		if held != nil {
			held.handoff.Unlock()
		}
		if err == nil && errors.Is(context.Cause(attempt), errStaleHTTPRoute) {
			resp.Body.Close()
			err = errStaleHTTPRoute
		}
		if err == nil {
			return resp, nil
		}
		cancel(err)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !errors.Is(context.Cause(attempt), errStaleHTTPRoute) {
			return nil, err
		}
		t.Use.Release()
		router.DiscardRouteLease(selected, t.account, target, t.excluded)
		if pick != 0 || trace.dialStarted.Load() || !canRetryForwardRequest(req, trace) || !t.reselect() {
			return nil, errStaleHTTPRoute
		}
		// WroteRequest can report a buffered request before the first socket write.
		trace.wroteRequest.Store(false)
	}
}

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
	config     OutboundTransportConfig
	transports *xsync.Map[node.Hash, transportEntry]
	// Legacy Get callers are latency/probe paths. Keep them isolated from
	// request transports so a probe cannot retire a live routed connection.
	probeTransports *xsync.Map[node.Hash, transportEntry]
	mu              sync.Mutex
	order           []transportEntry
	defaultSink     MetricsEventSink
}

type transportEntry struct {
	hash      node.Hash
	outbound  adapter.Outbound
	probe     bool
	owner     *adapter.Outbound
	entry     *node.NodeEntry
	egress    netip.Addr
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
		config:          normalizeOutboundTransportConfig(cfg),
		transports:      xsync.NewMap[node.Hash, transportEntry](),
		probeTransports: xsync.NewMap[node.Hash, transportEntry](),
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
	return p.lookup(transportEntry{hash: hash, outbound: ob, probe: true}, sink)
}

func (p *OutboundTransportPool) get(route routing.RouteResult, ob adapter.Outbound, sink MetricsEventSink) *http.Transport {
	return p.lookup(transportEntry{hash: route.NodeHash, outbound: ob, entry: route.SelectedEntry(),
		owner: route.SelectedOutbound(), egress: route.EgressIP}, sink)
}

func (p *OutboundTransportPool) entries(probe bool) *xsync.Map[node.Hash, transportEntry] {
	if probe {
		return p.probeTransports
	}
	return p.transports
}

func (p *OutboundTransportPool) lookup(next transportEntry, sink MetricsEventSink) *http.Transport {
	p.mu.Lock()
	entries := p.entries(next.probe)
	current, ok := entries.Load(next.hash)
	// shortcut: uncomparable outbounds are not reused; add explicit identity if they need pooling.
	if ok && current.entry == next.entry && current.owner == next.owner && current.egress == next.egress &&
		reflect.ValueOf(current.outbound).Comparable() && current.outbound == next.outbound {
		p.mu.Unlock()
		return current.transport
	}
	if ok {
		// A probe and a route can share a hash. Replace only this transport's slot.
		p.order = slices.DeleteFunc(p.order, func(e transportEntry) bool { return e.transport == current.transport })
	} else if len(p.order) == p.config.MaxTransports {
		current = p.order[0]
		p.order[0] = transportEntry{}
		p.order = p.order[1:]
		p.entries(current.probe).Delete(current.hash)
	}
	if sink == nil {
		sink = p.defaultSink
	}
	next.transport = p.newReusableOutboundTransport(next.outbound, sink)
	entries.Store(next.hash, next)
	p.order = append(p.order, next)
	p.mu.Unlock()
	if current.transport != nil {
		current.transport.CloseIdleConnections()
	}
	return next.transport
}

// Evict removes both probe and route transports for a node.
func (p *OutboundTransportPool) Evict(hash node.Hash) {
	p.mu.Lock()
	entry, ok := p.transports.LoadAndDelete(hash)
	probe, probeOK := p.probeTransports.LoadAndDelete(hash)
	p.order = slices.DeleteFunc(p.order, func(entry transportEntry) bool { return entry.hash == hash })
	p.mu.Unlock()
	if ok {
		entry.transport.CloseIdleConnections()
	}
	if probeOK {
		probe.transport.CloseIdleConnections()
	}
}

// CloseAll closes idle connections and clears all pooled transports.
func (p *OutboundTransportPool) CloseAll() {
	p.mu.Lock()
	entries := p.order
	p.transports.Clear()
	p.probeTransports.Clear()
	p.order = nil
	p.mu.Unlock()
	for _, entry := range entries {
		entry.transport.CloseIdleConnections()
	}
}

func (p *OutboundTransportPool) transportCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.transports.Size() + p.probeTransports.Size()
}

func (p *OutboundTransportPool) newReusableOutboundTransport(ob adapter.Outbound, sink MetricsEventSink) *http.Transport {
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCtx, cancel := netutil.ApplyDialDeadline(ctx)
			defer cancel()
			conn, err := netutil.DialWithSetup(dialCtx, func(lifetime context.Context) (net.Conn, error) {
				if check, ok := lifetime.Value(httpDialKey{}).(func(context.Context) error); ok {
					if err := check(dialCtx); err != nil {
						return nil, err
					}
				}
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
			return &routedConn{Conn: conn}, nil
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
