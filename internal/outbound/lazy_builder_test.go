package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type lazyTestBuilder struct {
	mu         sync.Mutex
	calls      int
	active     int
	maxActive  int
	panicAt    int
	failAt     int
	early      bool
	started    chan struct{}
	unblock    <-chan struct{}
	outbounds  []*lazyTestOutbound
	closeCount atomic.Int32
}

func (b *lazyTestBuilder) Build(_ json.RawMessage, _ ...string) (adapter.Outbound, error) {
	b.mu.Lock()
	b.calls++
	id := b.calls
	b.active++
	if b.active > b.maxActive {
		b.maxActive = b.active
	}
	if b.started != nil {
		b.started <- struct{}{}
	}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.active--
		b.mu.Unlock()
	}()
	if b.unblock != nil {
		<-b.unblock
	}
	if b.panicAt == id {
		panic("synthetic builder panic")
	}
	if b.failAt == id {
		return nil, errors.New("synthetic build failure")
	}
	ob := &lazyTestOutbound{early: b.early}
	b.mu.Lock()
	b.outbounds = append(b.outbounds, ob)
	b.mu.Unlock()
	return ob, nil
}

func (b *lazyTestBuilder) Close() error {
	b.closeCount.Add(1)
	return nil
}

func (b *lazyTestBuilder) counts() (calls, maxActive int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls, b.maxActive
}

func (b *lazyTestBuilder) outboundAt(index int) *lazyTestOutbound {
	b.mu.Lock()
	defer b.mu.Unlock()
	if index >= len(b.outbounds) {
		return nil
	}
	return b.outbounds[index]
}

type lazyTestOutbound struct {
	closed atomic.Int32
	dials  atomic.Int32
	mu     sync.Mutex
	peers  []net.Conn
	early  bool
}

func (*lazyTestOutbound) Type() string           { return "vless" }
func (*lazyTestOutbound) Tag() string            { return "test" }
func (*lazyTestOutbound) Network() []string      { return []string{N.NetworkTCP, N.NetworkUDP} }
func (*lazyTestOutbound) Dependencies() []string { return nil }

func (o *lazyTestOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	o.dials.Add(1)
	conn, peer := net.Pipe()
	o.mu.Lock()
	o.peers = append(o.peers, peer)
	o.mu.Unlock()
	if o.early {
		return &lazyTestEarlyConn{Conn: conn}, nil
	}
	return conn, nil
}

func (o *lazyTestOutbound) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return &lazyTestPacketConn{}, nil
}

func (o *lazyTestOutbound) Close() error {
	o.closed.Add(1)
	return nil
}

func (o *lazyTestOutbound) closePeers() {
	o.mu.Lock()
	peers := append([]net.Conn(nil), o.peers...)
	o.mu.Unlock()
	for _, peer := range peers {
		_ = peer.Close()
	}
}

type lazyTestPacketConn struct {
	closed atomic.Int32
}

func (*lazyTestPacketConn) ReadFrom([]byte) (int, net.Addr, error)    { return 0, nil, nil }
func (*lazyTestPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }
func (c *lazyTestPacketConn) Close() error                            { c.closed.Add(1); return nil }
func (*lazyTestPacketConn) LocalAddr() net.Addr                       { return &net.UDPAddr{} }
func (*lazyTestPacketConn) SetDeadline(time.Time) error               { return nil }
func (*lazyTestPacketConn) SetReadDeadline(time.Time) error           { return nil }
func (*lazyTestPacketConn) SetWriteDeadline(time.Time) error          { return nil }

func testOptions(tag string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"type":"vless","tag":%q,"server":"127.0.0.1","server_port":443,"uuid":"test","network":"tcp"}`, tag))
}

func dialLazyTest(t *testing.T, ob adapter.Outbound) net.Conn {
	t.Helper()
	conn, err := ob.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	return conn
}

func waitForLazyTest(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func TestCachedBuilderDefersBuildAndReportsMetadata(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 32})
	defer cache.Close()

	options := json.RawMessage(`{"type":"vless","tag":"node","server":"example.com","server_port":443,"network":"udp","detour":"edge"}`)
	ob, err := cache.Build(options)
	if err != nil {
		t.Fatal(err)
	}
	if calls, _ := builder.counts(); calls != 0 {
		t.Fatalf("Build instantiated outbound early: calls=%d", calls)
	}
	if got := ob.Type(); got != "vless" {
		t.Fatalf("Type()=%q", got)
	}
	if got := ob.Tag(); got != "node" {
		t.Fatalf("Tag()=%q", got)
	}
	if got := ob.Network(); len(got) != 1 || got[0] != N.NetworkUDP {
		t.Fatalf("Network()=%v", got)
	}
	if got := ob.Dependencies(); len(got) != 1 || got[0] != "edge" {
		t.Fatalf("Dependencies()=%v", got)
	}
	ob.Network()[0] = "mutated"
	if got := ob.Network()[0]; got != N.NetworkUDP {
		t.Fatalf("Network() leaked mutable metadata: %q", got)
	}

	for i := 0; i < 1000; i++ {
		descriptor, err := cache.Build(testOptions(fmt.Sprintf("unused-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		_ = descriptor.Network()
	}
	if got := cache.Snapshot().Size; got != 0 {
		t.Fatalf("metadata descriptors pinned cache entries: size=%d", got)
	}
	if calls, _ := builder.counts(); calls != 0 {
		t.Fatalf("metadata inspection built outbound: calls=%d", calls)
	}
}

func TestLazyBuilderDefersBuildUntilDial(t *testing.T) {
	builder := &lazyTestBuilder{}
	lazy := NewLazyBuilder(builder)
	defer lazy.Close()
	ob, err := lazy.Build(testOptions("lazy"))
	if err != nil {
		t.Fatal(err)
	}
	if calls, _ := builder.counts(); calls != 0 {
		t.Fatalf("Build instantiated outbound early: calls=%d", calls)
	}
	conn := dialLazyTest(t, ob)
	if calls, _ := builder.counts(); calls != 1 {
		t.Fatalf("first DialContext build count=%d", calls)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if got := builder.outboundAt(0).closed.Load(); got != 1 {
		t.Fatalf("outbound Close count=%d", got)
	}
}

func TestCachedBuilderSingleflightAndReferenceCounting(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 64), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 32, BuildConcurrency: 4, IdleTimeout: time.Hour})
	defer cache.Close()
	ob, err := cache.Build(testOptions("shared"))
	if err != nil {
		t.Fatal(err)
	}

	const callers = 24
	results := make(chan net.Conn, callers)
	errors := make(chan error, callers)
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		go func() {
			<-start
			conn, err := ob.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
			if err != nil {
				errors <- err
				return
			}
			results <- conn
		}()
	}
	close(start)
	select {
	case <-builder.started:
	case <-time.After(2 * time.Second):
		t.Fatal("builder did not start")
	}
	waitForLazyTest(t, func() bool { return cache.Snapshot().Waiters == callers })
	close(unblock)

	conns := make([]net.Conn, 0, callers)
	for i := 0; i < callers; i++ {
		select {
		case err := <-errors:
			t.Fatal(err)
		case conn := <-results:
			conns = append(conns, conn)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for shared dial")
		}
	}
	if calls, _ := builder.counts(); calls != 1 {
		t.Fatalf("singleflight build calls=%d, want 1", calls)
	}
	if got := cache.Snapshot().Refs; got != callers {
		t.Fatalf("active refs=%d, want %d", got, callers)
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
	if got := cache.Snapshot().Refs; got != 0 {
		t.Fatalf("refs after connection close=%d", got)
	}
	builder.outboundAt(0).closePeers()
}

func TestCachedBuilderCapsBuildConcurrency(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 16), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 32, BuildConcurrency: 4, IdleTimeout: time.Hour})
	defer cache.Close()

	const nodes = 8
	results := make(chan net.Conn, nodes)
	errors := make(chan error, nodes)
	for i := 0; i < nodes; i++ {
		ob, err := cache.Build(testOptions(fmt.Sprintf("node-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		go func(ob adapter.Outbound) {
			conn, err := ob.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
			if err != nil {
				errors <- err
				return
			}
			results <- conn
		}(ob)
	}
	for i := 0; i < 4; i++ {
		select {
		case <-builder.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d builders started", i)
		}
	}
	time.Sleep(30 * time.Millisecond)
	if got := len(builder.started); got != 0 {
		t.Fatalf("more than four builds entered while blocked: %d additional", got)
	}
	if got := cache.Snapshot().Queue; got == 0 {
		t.Fatal("build queue metric remained empty while builders were blocked")
	}
	close(unblock)
	conns := make([]net.Conn, 0, nodes)
	for i := 0; i < nodes; i++ {
		select {
		case err := <-errors:
			t.Fatal(err)
		case conn := <-results:
			conns = append(conns, conn)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for queued builds")
		}
	}
	_, maxActive := builder.counts()
	if maxActive > 4 {
		t.Fatalf("maximum concurrent builds=%d, want <=4", maxActive)
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
	for i := 0; i < nodes; i++ {
		if ob := builder.outboundAt(i); ob != nil {
			ob.closePeers()
		}
	}
}

func TestCachedBuilderCapsWireGuardEntries(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{
		MaxEntries:          64,
		MaxWireGuardEntries: 2,
		IdleTimeout:         time.Hour,
	})
	defer cache.Close()

	for i := range 5 {
		raw := json.RawMessage(fmt.Sprintf(`{"type":"wireguard","tag":"wg-%d","server":"127.0.0.1","server_port":%d}`, i, 50000+i))
		ob, err := cache.Build(raw)
		if err != nil {
			t.Fatal(err)
		}
		conn := dialLazyTest(t, ob)
		_ = conn.Close()
	}
	waitForLazyTest(t, func() bool {
		snapshot := cache.Snapshot()
		return snapshot.Size == 2 && snapshot.HeavySize == 2
	})
	closed := 0
	for i := range 5 {
		if builder.outboundAt(i).closed.Load() == 1 {
			closed++
		}
	}
	if closed != 3 {
		t.Fatalf("evicted WireGuard instances = %d, want 3", closed)
	}
}

func TestCachedBuilderPanicCanRetry(t *testing.T) {
	builder := &lazyTestBuilder{panicAt: 1}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4})
	defer cache.Close()
	ob, err := cache.Build(testOptions("retry"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ob.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{}); err == nil {
		t.Fatal("first dial should expose recovered build panic")
	}
	conn := dialLazyTest(t, ob)
	_ = conn.Close()
	if calls, _ := builder.counts(); calls != 2 {
		t.Fatalf("build count after retry=%d, want 2", calls)
	}
	stats := cache.Snapshot()
	if stats.BuildErrors != 1 || stats.Builds != 2 {
		t.Fatalf("unexpected build stats: %+v", stats)
	}
	builder.outboundAt(0).closePeers()
}

func TestCachedBuilderDescriptorCloseAndTCPUDPPin(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4, IdleTimeout: time.Hour})
	ob, err := cache.Build(testOptions("tcp-udp"))
	if err != nil {
		t.Fatal(err)
	}
	tcpConn := dialLazyTest(t, ob)
	packetConn, err := ob.ListenPacket(context.Background(), M.Socksaddr{})
	if err != nil {
		t.Fatal(err)
	}
	rawPacket, ok := common.Cast[*lazyTestPacketConn](packetConn)
	if !ok {
		t.Fatal("common.Cast did not traverse PacketConn.Upstream")
	}
	if got := cache.Snapshot().Refs; got != 2 {
		t.Fatalf("active TCP/UDP refs=%d, want 2", got)
	}

	if err := ob.(interface{ Close() error }).Close(); err != nil {
		t.Fatal(err)
	}
	outbound := builder.outboundAt(0)
	if got := outbound.closed.Load(); got != 0 {
		t.Fatalf("active outbound closed before leases: %d", got)
	}
	_ = tcpConn.Close()
	_ = tcpConn.Close()
	if got := cache.Snapshot().Refs; got != 1 {
		t.Fatalf("refs after duplicate TCP close=%d, want 1", got)
	}
	if got := outbound.closed.Load(); got != 0 {
		t.Fatalf("outbound closed while UDP lease remained: %d", got)
	}
	_ = packetConn.Close()
	_ = packetConn.Close()
	if got := rawPacket.closed.Load(); got != 1 {
		t.Fatalf("packet Close count=%d, want 1", got)
	}
	if got := cache.Snapshot().Refs; got != 0 {
		t.Fatalf("refs after final Close=%d", got)
	}
	if got := outbound.closed.Load(); got != 1 {
		t.Fatalf("outbound Close count=%d, want 1", got)
	}
	if got := cache.Snapshot().Size; got != 0 {
		t.Fatalf("descriptor close left cache entry: %d", got)
	}
	_ = cache.Close()
	if got := builder.closeCount.Load(); got != 1 {
		t.Fatalf("underlying builder Close count=%d", got)
	}
	outbound.closePeers()
}

type lazyTestEarlyConn struct{ net.Conn }

func (*lazyTestEarlyConn) NeedHandshake() bool { return true }

func TestCachedBuilderActiveEntriesExceedCapThenFallBack(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 1, IdleTimeout: time.Hour})
	defer cache.Close()
	first, _ := cache.Build(testOptions("first"))
	firstConn := dialLazyTest(t, first)
	second, _ := cache.Build(testOptions("second"))
	secondConn := dialLazyTest(t, second)
	if got := cache.Snapshot().Size; got != 2 {
		t.Fatalf("active entries should temporarily exceed cap, got %d", got)
	}
	firstOut, secondOut := builder.outboundAt(0), builder.outboundAt(1)
	_ = secondConn.Close()
	if got := cache.Snapshot().Size; got != 1 {
		t.Fatalf("cache size after released item=%d, want 1", got)
	}
	if got := secondOut.closed.Load(); got != 1 {
		t.Fatalf("evicted idle outbound Close count=%d", got)
	}
	if got := firstOut.closed.Load(); got != 0 {
		t.Fatalf("active pinned outbound was evicted: %d", got)
	}
	_ = firstConn.Close()
	firstOut.closePeers()
	secondOut.closePeers()
}

func TestCachedBuilderIdleSweepClosesOnlyUnpinnedEntries(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 8, IdleTimeout: 60 * time.Millisecond})
	defer cache.Close()
	ob, err := cache.Build(testOptions("idle"))
	if err != nil {
		t.Fatal(err)
	}
	conn := dialLazyTest(t, ob)
	outbound := builder.outboundAt(0)
	_ = conn.Close()
	waitForLazyTest(t, func() bool { return cache.Snapshot().Size == 0 && outbound.closed.Load() == 1 })
	outbound.closePeers()
}

func TestCachedBuilderCloseWaitsForActiveOutboundRelease(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4})
	ob, err := cache.Build(testOptions("shutdown"))
	if err != nil {
		t.Fatal(err)
	}
	conn := dialLazyTest(t, ob)
	outbound := builder.outboundAt(0)
	closeDone := make(chan error, 1)
	go func() { closeDone <- cache.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before active connection release: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if got := outbound.closed.Load(); got != 0 {
		t.Fatalf("active outbound closed during shutdown: %d", got)
	}
	if got := builder.closeCount.Load(); got != 0 {
		t.Fatalf("base builder closed before active lease: %d", got)
	}
	_ = conn.Close()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not finish after active connection release")
	}
	if got := outbound.closed.Load(); got != 1 {
		t.Fatalf("outbound Close after lease release=%d", got)
	}
	if got := builder.closeCount.Load(); got != 1 {
		t.Fatalf("base builder Close after lease release=%d", got)
	}
	outbound.closePeers()
}

func TestCachedBuilderBoundsAdmissionQueue(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 1), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 1, BuildConcurrency: 1, IdleTimeout: time.Hour})
	defer cache.Close()

	first, err := cache.Build(testOptions("admission-first"))
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() {
		conn, err := first.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
		if err == nil {
			err = conn.Close()
		}
		firstDone <- err
	}()
	select {
	case <-builder.started:
	case <-time.After(2 * time.Second):
		t.Fatal("builder did not enter Build")
	}

	second, err := cache.Build(testOptions("admission-second"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = second.DialContext(ctx, N.NetworkTCP, M.Socksaddr{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second DialContext error=%v, want context deadline", err)
	}
	if got := cache.Snapshot().Size; got != 1 {
		t.Fatalf("cache entries while admission is blocked=%d, want 1", got)
	}
	if calls, _ := builder.counts(); calls != 1 {
		t.Fatalf("builder calls while capacity is full=%d, want 1", calls)
	}

	close(unblock)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first DialContext did not finish after build release")
	}
	_ = first.(interface{ Close() error }).Close()
	_ = second.(interface{ Close() error }).Close()
}

func TestCachedBuilderCloseWaitsForBlockedBuild(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 1), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4})
	ob, err := cache.Build(testOptions("blocked-shutdown"))
	if err != nil {
		t.Fatal(err)
	}
	dialDone := make(chan error, 1)
	go func() {
		_, err := ob.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
		dialDone <- err
	}()
	select {
	case <-builder.started:
	case <-time.After(2 * time.Second):
		t.Fatal("builder did not enter Build")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- cache.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned while Build was blocked: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if got := builder.closeCount.Load(); got != 0 {
		t.Fatalf("underlying builder closed during active Build: %d", got)
	}
	close(unblock)
	select {
	case err := <-dialDone:
		if err == nil {
			t.Fatal("Dial succeeded after cache shutdown")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Dial did not finish after releasing Build")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not finish after Build completed")
	}
	outbound := builder.outboundAt(0)
	if outbound == nil || outbound.closed.Load() != 1 {
		t.Fatalf("discarded build was not closed before Close returned: %+v", outbound)
	}
	if got := builder.closeCount.Load(); got != 1 {
		t.Fatalf("underlying builder Close count=%d after cache Close returned", got)
	}
	outbound.closePeers()
}

func TestCachedBuilderDescriptorCloseRacesBuildWithoutLeak(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 1), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4})
	ob, err := cache.Build(testOptions("race-close"))
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := ob.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
		result <- err
	}()
	select {
	case <-builder.started:
	case <-time.After(2 * time.Second):
		t.Fatal("builder did not enter Build")
	}
	_ = ob.(interface{ Close() error }).Close()
	close(unblock)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("Dial succeeded after descriptor close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Dial did not finish after build release")
	}
	outbound := builder.outboundAt(0)
	if outbound == nil || outbound.closed.Load() != 1 {
		t.Fatalf("discarded build was not closed exactly once: %+v", outbound)
	}
	if got := cache.Snapshot().Size; got != 0 {
		t.Fatalf("descriptor close race left cache entry: %d", got)
	}
	_ = cache.Close()
	if got := builder.closeCount.Load(); got != 1 {
		t.Fatalf("base builder Close count=%d", got)
	}
	outbound.closePeers()
}

func TestCachedBuilderWaiterCancellationDoesNotCancelOtherNode(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 4), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4, BuildConcurrency: 1, IdleTimeout: time.Hour})
	defer cache.Close()
	first, _ := cache.Build(testOptions("queue-1"))
	second, _ := cache.Build(testOptions("queue-2"))
	firstResult := make(chan net.Conn, 1)
	go func() {
		conn, _ := first.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
		firstResult <- conn
	}()
	select {
	case <-builder.started:
	case <-time.After(2 * time.Second):
		t.Fatal("first build did not start")
	}
	ctx, cancel := context.WithCancel(context.Background())
	secondResult := make(chan error, 1)
	go func() { _, err := second.DialContext(ctx, N.NetworkTCP, M.Socksaddr{}); secondResult <- err }()
	waitForLazyTest(t, func() bool { return cache.Snapshot().Queue == 1 })
	cancel()
	select {
	case err := <-secondResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter error=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled queued waiter did not return")
	}
	close(unblock)
	var conn net.Conn
	select {
	case conn = <-firstResult:
	case <-time.After(2 * time.Second):
		t.Fatal("first build did not complete")
	}
	if calls, _ := builder.counts(); calls != 1 {
		t.Fatalf("canceled queue item built unexpectedly: calls=%d", calls)
	}
	_ = conn.Close()
	builder.outboundAt(0).closePeers()
}

func TestCachedBuilderMetadataMapsHybridProtocols(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4})
	defer cache.Close()
	cases := []struct {
		name, raw string
		relayID   string
		network   []string
		deps      []string
	}{
		{name: "MASQUE", raw: `{"type":"masque","tag":"m","udp":true}`, relayID: "platform-a", network: []string{N.NetworkTCP, N.NetworkUDP}},
		{name: "VLESS XHTTP", raw: `{"type":"vless","tag":"x","udp":true,"transport":{"type":"xhttp"}}`, relayID: "platform-a", network: []string{N.NetworkTCP, N.NetworkUDP}},
		{name: "VLESS UDP detour", raw: `{"type":"vless","tag":"v","network":"udp","detour":"relay"}`, network: []string{N.NetworkUDP}, deps: []string{"relay"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ob, err := cache.Build(json.RawMessage(tc.raw), tc.relayID)
			if err != nil {
				t.Fatal(err)
			}
			if got := ob.Network(); fmt.Sprint(got) != fmt.Sprint(tc.network) {
				t.Fatalf("Network()=%v, want %v", got, tc.network)
			}
			if got := ob.Dependencies(); fmt.Sprint(got) != fmt.Sprint(tc.deps) {
				t.Fatalf("Dependencies()=%v, want %v", got, tc.deps)
			}
		})
	}
	if calls, _ := builder.counts(); calls != 0 {
		t.Fatalf("metadata mapping built outbound: %d", calls)
	}
}

func TestLazyOutboundPreservesEarlyConnThroughCommonCast(t *testing.T) {
	builder := &lazyTestBuilder{early: true}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 2})
	defer cache.Close()
	ob, err := cache.Build(testOptions("early-cast"))
	if err != nil {
		t.Fatal(err)
	}
	conn := dialLazyTest(t, ob)
	if early, ok := common.Cast[N.EarlyConn](conn); !ok || !early.NeedHandshake() {
		t.Fatal("common.Cast failed to reach the underlying EarlyConn")
	}
	_ = conn.Close()
	builder.outboundAt(0).closePeers()
}

func TestLeasedConnHalfClose(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	raw, err := net.DialTimeout("tcp4", listener.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	releases := 0
	var conn net.Conn = &leasedConn{Conn: raw, release: func() { releases++ }}
	defer conn.Close()
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	deadline := time.Now().Add(3 * time.Second)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}

	half, ok := conn.(interface {
		CloseWrite() error
		CloseRead() error
	})
	if !ok {
		t.Fatal("lease hides TCP half-close")
	}
	if err := half.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
	if _, err := peer.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	var response [2]byte
	if _, err := io.ReadFull(conn, response[:]); err != nil || string(response[:]) != "ok" {
		t.Fatalf("response after CloseWrite: %q, %v", response, err)
	}
	if err := half.CloseRead(); err != nil {
		t.Fatal(err)
	}
	if releases != 0 {
		t.Fatal("half-close released outbound")
	}
	conn.Close()
	conn.Close()
	if releases != 1 {
		t.Fatalf("releases = %d, want 1", releases)
	}
}

func TestLeasedConnHalfCloseUnsupported(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	conn := &leasedConn{Conn: a}
	if !errors.Is(conn.CloseWrite(), errors.ErrUnsupported) || !errors.Is(conn.CloseRead(), errors.ErrUnsupported) {
		t.Fatal("unsupported half-close should trigger the tunnel fallback")
	}
}

func TestCachedBuilderStaleDescriptorRetirement(t *testing.T) {
	unblock := make(chan struct{})
	builder := &lazyTestBuilder{started: make(chan struct{}, 2), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{})
	defer cache.Close()
	options := testOptions("same-key")
	winner, err := cache.Build(options)
	if err != nil {
		t.Fatal(err)
	}
	loser, err := cache.Build(options)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		c, e := winner.DialContext(context.Background(), "tcp", M.Socksaddr{})
		if c != nil {
			c.Close()
		}
		result <- e
	}()
	select {
	case <-builder.started:
	case <-time.After(time.Second):
		close(unblock)
		t.Fatal("build did not start")
	}
	_ = loser.(io.Closer).Close()
	close(unblock)
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("closing unused duplicate failed winner's dial: err=%v builderClosed=%t", err, cache.Snapshot().Closed)
		}
	case <-time.After(time.Second):
		t.Fatal("dial blocked")
	}
	if ob := builder.outboundAt(0); ob != nil {
		ob.closePeers()
	}
}

func TestCachedBuilderDuplicateOwnersKeepTCPUDPPins(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{IdleTimeout: time.Hour})
	defer cache.Close()
	raw := testOptions("owners-pinned")
	first, err := cache.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	second, err := cache.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	tcp := dialLazyTest(t, first)
	defer tcp.Close()
	udp, err := second.ListenPacket(context.Background(), M.Socksaddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	out := builder.outboundAt(0)
	defer out.closePeers()
	_ = first.(io.Closer).Close()
	if out.closed.Load() != 0 || cache.Snapshot().Size != 1 {
		t.Fatal("first owner retired shared outbound")
	}
	_ = second.(io.Closer).Close()
	if out.closed.Load() != 0 || cache.Snapshot().Size != 0 {
		t.Fatal("last owner closed pinned outbound or left it reusable")
	}
	_ = tcp.Close()
	if out.closed.Load() != 0 {
		t.Fatal("UDP pin did not retain outbound")
	}
	_ = udp.Close()
	if out.closed.Load() != 1 || cache.Snapshot().Refs != 0 {
		t.Fatal("final pin did not close retired outbound")
	}
	_ = second.(io.Closer).Close()
	cache.mu.Lock()
	owners := len(cache.owners)
	cache.mu.Unlock()
	if owners != 0 {
		t.Fatal("owners retained after duplicate Close")
	}
}

func TestCachedBuilderOldDescriptorAfterEvictionKeepsReplacement(t *testing.T) {
	builder := &lazyTestBuilder{}
	cache := NewCachedBuilder(builder, CacheConfig{IdleTimeout: time.Hour})
	defer cache.Close()
	raw := testOptions("old-generation")
	old, err := cache.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	conn := dialLazyTest(t, old)
	_ = conn.Close()
	first := builder.outboundAt(0)
	defer first.closePeers()
	cache.mu.Lock()
	tasks := cache.enforceLimitsLocked(time.Now().Add(2 * time.Hour))
	cache.mu.Unlock()
	cache.closeTasks(tasks)
	if first.closed.Load() != 1 || cache.Snapshot().Size != 0 {
		t.Fatal("old entry did not evict")
	}
	current, err := cache.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	conn = dialLazyTest(t, current)
	_ = conn.Close()
	replacement := builder.outboundAt(1)
	defer replacement.closePeers()
	_ = old.(io.Closer).Close()
	if cache.Snapshot().Size != 1 || replacement.closed.Load() != 0 {
		t.Fatal("old descriptor retired replacement")
	}
	conn = dialLazyTest(t, current)
	_ = conn.Close()
	if calls, _ := builder.counts(); calls != 2 {
		t.Fatalf("unnecessary rebuild: %d", calls)
	}
	_ = current.(io.Closer).Close()
	if replacement.closed.Load() != 1 || cache.Snapshot().Size != 0 {
		t.Fatal("last owner did not retire replacement")
	}
}

func TestCachedBuilderDuplicateCloseDuringQueuedBuild(t *testing.T) {
	unblock := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(unblock) })
	builder := &lazyTestBuilder{started: make(chan struct{}, 2), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{MaxEntries: 4, BuildConcurrency: 1, IdleTimeout: time.Hour})
	defer func() { release.Do(func() { close(unblock) }); _ = cache.Close() }()
	blocker, err := cache.Build(testOptions("owner-blocker"))
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	go func() {
		c, e := blocker.DialContext(context.Background(), "tcp", M.Socksaddr{})
		if c != nil {
			_ = c.Close()
		}
		results <- e
	}()
	select {
	case <-builder.started:
	case <-time.After(time.Second):
		release.Do(func() { close(unblock) })
		t.Fatal("blocker did not start")
	}
	winner, err := cache.Build(testOptions("owner-queued"))
	if err != nil {
		release.Do(func() { close(unblock) })
		t.Fatal(err)
	}
	duplicate, err := cache.Build(testOptions("owner-queued"))
	if err != nil {
		release.Do(func() { close(unblock) })
		t.Fatal(err)
	}
	go func() {
		c, e := winner.DialContext(context.Background(), "tcp", M.Socksaddr{})
		if c != nil {
			_ = c.Close()
		}
		results <- e
	}()
	waitForLazyTest(t, func() bool { return cache.Snapshot().Queue == 1 })
	_ = duplicate.(io.Closer).Close()
	release.Do(func() { close(unblock) })
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Fatal("queued build blocked")
		}
	}
	if calls, _ := builder.counts(); calls != 2 {
		t.Fatalf("unexpected build count: %d", calls)
	}
	for i := range 2 {
		builder.outboundAt(i).closePeers()
	}
	_ = blocker.(io.Closer).Close()
	_ = winner.(io.Closer).Close()
}

func TestCachedBuilderRejectsDescriptorAfterClose(t *testing.T) {
	cache := NewCachedBuilder(&lazyTestBuilder{}, CacheConfig{})
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if ob, err := cache.Build(testOptions("closed")); !errors.Is(err, ErrOutboundBuilderClosed) || ob != nil {
		t.Fatalf("Build after Close: %v, %v", ob, err)
	}
}

func TestCachedBuilderClosedOwnerDoesNotCancelSharedWaiter(t *testing.T) {
	unblock := make(chan struct{})
	var release sync.Once
	builder := &lazyTestBuilder{started: make(chan struct{}, 1), unblock: unblock}
	cache := NewCachedBuilder(builder, CacheConfig{IdleTimeout: time.Hour})
	defer func() { release.Do(func() { close(unblock) }); _ = cache.Close() }()
	raw := testOptions("shared-cancellation")
	first, err := cache.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	second, err := cache.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)
	dial := func(ob adapter.Outbound, done chan<- error) {
		c, e := ob.DialContext(context.Background(), "tcp", M.Socksaddr{})
		if c != nil {
			_ = c.Close()
		}
		done <- e
	}
	go dial(first, firstDone)
	select {
	case <-builder.started:
	case <-time.After(time.Second):
		t.Fatal("build did not start")
	}
	go dial(second, secondDone)
	waitForLazyTest(t, func() bool { return cache.Snapshot().Waiters == 2 })
	_ = first.(io.Closer).Close()
	release.Do(func() { close(unblock) })
	select {
	case err := <-firstDone:
		if !errors.Is(err, ErrOutboundBuilderClosed) {
			t.Fatalf("closed owner: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("closed owner blocked")
	}
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("live waiter: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("live waiter blocked")
	}
	if calls, _ := builder.counts(); calls != 1 {
		t.Fatalf("shared build duplicated: %d", calls)
	}
	out := builder.outboundAt(0)
	defer out.closePeers()
	if out.closed.Load() != 0 {
		t.Fatal("live waiter lost outbound")
	}
	_ = second.(io.Closer).Close()
	if out.closed.Load() != 1 {
		t.Fatal("last owner left outbound alive")
	}
}

type lateDialOutbound struct {
	adapter.Outbound
	conn   net.Conn
	cancel context.CancelFunc
	err    error
}

func (o lateDialOutbound) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	o.cancel()
	return o.conn, o.err
}

func TestDescriptorClosesLateDialBeforeRelease(t *testing.T) {
	for _, dialErr := range []error{nil, errors.New("incomplete handshake")} {
		ctx, cancel := context.WithCancel(context.Background())
		client, server := net.Pipe()
		defer server.Close()
		defer client.Close()
		released := 0
		d := outboundDescriptor{acquire: func(context.Context) (adapter.Outbound, func(), error) {
			return lateDialOutbound{conn: client, cancel: cancel, err: dialErr}, func() {
				released++
				_ = server.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
				if _, err := server.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
					t.Errorf("socket still open at release: %v", err)
				}
			}, nil
		}}
		conn, err := d.DialContext(ctx, "tcp", M.Socksaddr{})
		cancel()
		want := dialErr
		if want == nil {
			want = context.Canceled
		}
		if conn != nil || !errors.Is(err, want) || released != 1 {
			t.Errorf("conn=%t err=%v released=%d", conn != nil, err, released)
		}
	}
}
