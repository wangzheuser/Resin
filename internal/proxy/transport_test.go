package proxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type transportMetricsSink struct {
	open  atomic.Int32
	close atomic.Int32
}

func (s *transportMetricsSink) OnTrafficDelta(int64, int64) {}
func (s *transportMetricsSink) OnConnectionLifecycle(_ ConnectionDirection, op ConnectionOp) {
	switch op {
	case ConnectionOpen:
		s.open.Add(1)
	case ConnectionClose:
		s.close.Add(1)
	}
}

type noopOutbound struct {
	adapter.Outbound
}

func (n *noopOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, errors.New("not used in transport-pool tests")
}

func (n *noopOutbound) Tag() string  { return "noop" }
func (n *noopOutbound) Type() string { return "noop" }

func TestOutboundTransportPool_ReusesByNodeHash(t *testing.T) {
	pool := newOutboundTransportPool()
	hash := node.Hash{1}
	ob := &noopOutbound{}

	t1 := pool.Get(hash, ob, nil)
	t2 := pool.Get(hash, ob, nil)

	if t1 != t2 {
		t.Fatal("expected same transport instance for identical node hash")
	}
}

func TestOutboundTransportPool_ReplacesChangedOutbound(t *testing.T) {
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	hash := node.Hash{1}
	oldErr, newErr := errors.New("old outbound"), errors.New("new outbound")
	old := &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, oldErr
	}}
	next := &mockOutbound{dialFunc: func(context.Context, string, M.Socksaddr) (net.Conn, error) {
		return nil, newErr
	}}
	oldTransport := pool.Get(hash, old, nil)
	transport := pool.Get(hash, next, nil)
	if _, err := transport.DialContext(context.Background(), "tcp", "example.test:443"); !errors.Is(err, newErr) {
		t.Fatalf("replacement transport dialed wrong outbound: %v", err)
	}
	if transport == oldTransport {
		t.Fatal("changed outbound reused old transport")
	}
	if pool.Get(hash, next, nil) != transport {
		t.Fatal("same outbound did not retain its transport")
	}
	if got := pool.transportCount(); got != 1 {
		t.Fatalf("transport count = %d, want 1", got)
	}
}

type uncomparableTransportOutbound struct {
	adapter.Outbound
	labels []string
	err    error
}

func (o uncomparableTransportOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, o.err
}

func TestOutboundTransportPool_UncomparableOutbound(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(map[bool]string{false: "slice_field", true: "nested_interface"}[nested], func(t *testing.T) {
			pool := newOutboundTransportPool()
			defer pool.CloseAll()
			hash := node.Hash{1}
			newErr := errors.New("new outbound")
			var old adapter.Outbound = uncomparableTransportOutbound{labels: []string{"old"}, err: errors.New("old outbound")}
			var next adapter.Outbound = uncomparableTransportOutbound{labels: []string{"new"}, err: newErr}
			if nested {
				// The outer struct type is comparable, but its interface value is not.
				old = struct{ adapter.Outbound }{old}
				next = struct{ adapter.Outbound }{next}
			}
			previous := pool.Get(hash, old, nil)
			transport := pool.Get(hash, next, nil)
			if _, err := transport.DialContext(context.Background(), "tcp", "example.test:443"); !errors.Is(err, newErr) {
				t.Fatalf("uncomparable replacement dialed wrong outbound: %v", err)
			}
			if previous == transport {
				t.Fatal("uncomparable outbound reused unverified transport identity")
			}
		})
	}
}

type transportCloseHookConn struct {
	net.Conn
	onClose func()
	once    sync.Once
}

func (c *transportCloseHookConn) Close() error {
	c.once.Do(c.onClose)
	return c.Conn.Close()
}

func TestOutboundTransportPool_ReplacementClosesIdleOutsideLock(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	closed := make(chan bool, 1)
	old := &mockOutbound{dialFunc: func(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, network, dst.String())
		if err != nil {
			return nil, err
		}
		return &transportCloseHookConn{Conn: conn, onClose: func() {
			unlocked := pool.mu.TryLock()
			if unlocked {
				pool.mu.Unlock()
			}
			closed <- unlocked
		}}, nil
	}}
	transport := pool.Get(node.Hash{1}, old, nil)
	if _, _, err := netutil.HTTPGetViaTransport(context.Background(), transport, srv.URL, netutil.OutboundHTTPOptions{}); err != nil {
		t.Fatal(err)
	}
	pool.Get(node.Hash{1}, &noopOutbound{}, nil)
	select {
	case unlocked := <-closed:
		if !unlocked {
			t.Fatal("old connection closed while pool mutex was held")
		}
	case <-time.After(time.Second):
		t.Fatal("replacement did not close old idle connection")
	}
}

func TestOutboundTransportPool_ReplacementPreservesActiveRequest(t *testing.T) {
	started, finish := make(chan struct{}), make(chan struct{})
	var release sync.Once
	releaseRequest := func() { release.Do(func() { close(finish) }) }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-finish
		_, _ = io.WriteString(w, "active response")
	}))
	defer srv.Close()
	defer releaseRequest()
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	old := &mockOutbound{dialFunc: func(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, dst.String())
	}}
	transport := pool.Get(node.Hash{1}, old, nil)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		body, _, err := netutil.HTTPGetViaTransport(ctx, transport, srv.URL, netutil.OutboundHTTPOptions{})
		if err == nil && string(body) != "active response" {
			err = errors.New("active request response was changed")
		}
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("active request did not start")
	}
	if next := pool.Get(node.Hash{1}, &noopOutbound{}, nil); next == transport {
		t.Fatal("replacement did not create a new transport")
	}
	releaseRequest()
	if err := <-done; err != nil {
		t.Fatalf("replacement interrupted active request: %v", err)
	}
}

func TestOutboundTransportPool_SetsDefaultMetricsSink(t *testing.T) {
	p := newOutboundTransportPool()
	sink := &transportMetricsSink{}
	p.SetMetricsSink(sink)
	p.mu.Lock()
	got := p.defaultSink
	p.mu.Unlock()
	if got != sink {
		t.Fatal("default metrics sink was not retained")
	}
}

func TestOutboundTransportPool_SplitsByNodeHash(t *testing.T) {
	pool := newOutboundTransportPool()
	ob := &noopOutbound{}
	hash1 := node.Hash{1}
	hash2 := node.Hash{2}

	base := pool.Get(hash1, ob, nil)
	byNodeHash := pool.Get(hash2, ob, nil)
	if base == byNodeHash {
		t.Fatal("expected different transport for different node hash")
	}
}

func TestOutboundTransportPool_UsesKeepAliveTransport(t *testing.T) {
	pool := newOutboundTransportPool()
	ob := &noopOutbound{}
	hash := node.Hash{1}

	transport := pool.Get(hash, ob, nil)
	if transport.DisableKeepAlives {
		t.Fatal("expected keep-alive enabled transport")
	}
}

func TestOutboundTransportPool_EvictRemovesNodeTransport(t *testing.T) {
	pool := newOutboundTransportPool()
	hash := node.Hash{1}
	ob := &noopOutbound{}

	t1 := pool.Get(hash, ob, nil)
	pool.Evict(hash)
	t2 := pool.Get(hash, ob, nil)

	if t1 == t2 {
		t.Fatal("expected a new transport after evict")
	}
}

func TestOutboundTransportPool_AppliesConfiguredLimits(t *testing.T) {
	pool := newOutboundTransportPoolWithConfig(OutboundTransportConfig{
		MaxIdleConns:        9,
		MaxIdleConnsPerHost: 3,
		IdleConnTimeout:     12 * time.Second,
		MaxTransports:       7,
	})
	ob := &noopOutbound{}
	hash := node.Hash{1}

	transport := pool.Get(hash, ob, nil)
	if transport.MaxIdleConns != 9 {
		t.Fatalf("MaxIdleConns: got %d, want %d", transport.MaxIdleConns, 9)
	}
	if transport.MaxIdleConnsPerHost != 3 {
		t.Fatalf("MaxIdleConnsPerHost: got %d, want %d", transport.MaxIdleConnsPerHost, 3)
	}
	if transport.IdleConnTimeout != 12*time.Second {
		t.Fatalf("IdleConnTimeout: got %s, want %s", transport.IdleConnTimeout, 12*time.Second)
	}
}

func TestOutboundTransportPool_BoundsRetainedNodeTransports(t *testing.T) {
	pool := newOutboundTransportPoolWithConfig(OutboundTransportConfig{MaxTransports: 2})
	ob := &noopOutbound{}
	first := pool.Get(node.Hash{1}, ob, nil)
	_ = pool.Get(node.Hash{2}, ob, nil)
	third := pool.Get(node.Hash{3}, ob, nil)

	if got := pool.transportCount(); got != 2 {
		t.Fatalf("retained transport count = %d, want 2", got)
	}
	if again := pool.Get(node.Hash{1}, ob, nil); again == first {
		t.Fatal("expected oldest node transport to be evicted")
	}
	if pool.Get(node.Hash{3}, ob, nil) != third {
		t.Fatal("newest node transport should remain pooled")
	}
}

func TestOutboundTransportPool_ReplacementKeepsOtherNodeTransport(t *testing.T) {
	pool := newOutboundTransportPoolWithConfig(OutboundTransportConfig{MaxTransports: 2})
	defer pool.CloseAll()
	otherOutbound := &noopOutbound{}
	other := pool.Get(node.Hash{1}, otherOutbound, nil)
	_ = pool.Get(node.Hash{2}, &noopOutbound{}, nil)
	for i := 0; i < 5; i++ {
		pool.Get(node.Hash{2}, &mockOutbound{}, nil)
	}
	if pool.Get(node.Hash{1}, otherOutbound, nil) != other {
		t.Fatal("replacing one node evicted an unrelated node transport")
	}
	if count := pool.transportCount(); count != 2 {
		t.Fatalf("transport count = %d, want 2", count)
	}
	pool.Evict(node.Hash{2})
	if len(pool.order) != 1 {
		t.Fatalf("transport order retained evicted node: %d entries", len(pool.order))
	}
}

func TestOutboundTransportPool_CloseAllClearsEntries(t *testing.T) {
	pool := newOutboundTransportPool()
	ob := &noopOutbound{}

	hashA := node.Hash{1}
	hashB := node.Hash{2}
	t1 := pool.Get(hashA, ob, nil)
	_ = pool.Get(hashB, ob, nil)

	pool.CloseAll()

	t2 := pool.Get(hashA, ob, nil)
	if t1 == t2 {
		t.Fatal("expected a new transport after CloseAll")
	}
}

func TestOutboundTransportPool_DialHonorsSetupBudget(t *testing.T) {
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	ob := &mockOutbound{dialFunc: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	transport := pool.Get(node.Hash{1}, ob, nil)
	start := time.Now()
	_, err := transport.DialContext(netutil.WithDialDeadline(context.Background(), start.Add(30*time.Millisecond)), "tcp", "example.test:443")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 250*time.Millisecond {
		t.Fatalf("outbound dial ignored setup budget: %v", err)
	}
	if transport.TLSHandshakeTimeout <= 0 {
		t.Fatal("TLS handshake has no timeout after HTTP transport detaches request cancellation")
	}
}

type transportEarlyConn struct {
	net.Conn
	ctx   context.Context
	ready bool
}

func (c *transportEarlyConn) NeedHandshake() bool { return !c.ready }
func (c *transportEarlyConn) Write(p []byte) (int, error) {
	if !c.ready {
		if err := c.ctx.Err(); err != nil {
			return 0, err
		}
		c.ready = true
	}
	if len(p) == 0 {
		return 0, nil
	}
	return c.Conn.Write(p)
}

func TestOutboundTransportPool_EarlyHandshakeAndReuse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	var dials atomic.Int32
	ob := &mockOutbound{dialFunc: func(ctx context.Context, network string, dst M.Socksaddr) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, network, dst.String())
		if err != nil {
			return nil, err
		}
		dials.Add(1)
		return &transportEarlyConn{Conn: conn, ctx: ctx}, nil
	}}
	tr := pool.Get(node.Hash{1}, ob, nil)
	for i := 0; i < 2; i++ {
		body, _, err := netutil.HTTPGetViaTransport(context.Background(), tr, srv.URL, netutil.OutboundHTTPOptions{})
		if err != nil || string(body) != "ok" {
			t.Fatalf("request %d: body=%q err=%v", i, body, err)
		}
	}
	if dials.Load() != 1 {
		t.Fatalf("dials=%d, want reused early-data connection", dials.Load())
	}
}
