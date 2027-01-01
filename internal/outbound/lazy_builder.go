package outbound

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const (
	DefaultOutboundCacheMaxEntries  = 512
	DefaultOutboundBuildConcurrency = 4
	DefaultOutboundCacheIdleTimeout = 5 * time.Minute
)

var ErrOutboundBuilderClosed = errors.New("outbound builder closed")

// CacheConfig controls the optional outbound instance cache.
type CacheConfig struct {
	MaxEntries          int
	MaxWireGuardEntries int
	BuildConcurrency    int
	IdleTimeout         time.Duration
}

// CacheSnapshot is a point-in-time view of the cached builder's activity.
type CacheSnapshot struct {
	Size         int
	HeavySize    int
	MaxHeavySize int
	Hits         uint64
	Misses       uint64
	Builds       uint64
	BuildErrors  uint64
	Evictions    uint64
	Refs         int
	Queue        int
	Waiters      int
	Closed       bool
}

type outboundMetadata struct {
	typeName     string
	tag          string
	network      []string
	dependencies []string
}

type rawOutboundMetadata struct {
	Type      string          `json:"type"`
	Tag       string          `json:"tag"`
	Network   json.RawMessage `json:"network"`
	Detour    string          `json:"detour"`
	Outbounds []string        `json:"outbounds"`
	UDP       bool            `json:"udp"`
	Transport struct {
		Type string `json:"type"`
	} `json:"transport"`
}

func parseOutboundMetadata(raw json.RawMessage, relayPlatformID string) (outboundMetadata, error) {
	var options rawOutboundMetadata
	if err := json.Unmarshal(raw, &options); err != nil {
		return outboundMetadata{}, fmt.Errorf("parse outbound metadata: %w", err)
	}

	network, err := metadataNetwork(options)
	if err != nil {
		return outboundMetadata{}, err
	}
	var deps []string
	switch options.Type {
	case "selector", "urltest":
		deps = append(deps, options.Outbounds...)
	case "masque":
		// HybridBuilder uses a direct relay dialer for MASQUE.
	case "vless":
		if options.Transport.Type != "xhttp" {
			deps = metadataDetour(options, relayPlatformID)
		}
	default:
		deps = metadataDetour(options, relayPlatformID)
	}
	return outboundMetadata{
		typeName:     options.Type,
		tag:          options.Tag,
		network:      network,
		dependencies: deps,
	}, nil
}

func isHeavyOutbound(raw json.RawMessage) bool {
	var header struct {
		Type string `json:"type"`
	}
	return json.Unmarshal(raw, &header) == nil && header.Type == "wireguard"
}

func metadataDetour(options rawOutboundMetadata, relayPlatformID string) []string {
	if relayPlatformID != "" {
		return []string{"resin-relay-platform-" + relayPlatformID}
	}
	if options.Detour != "" && supportsDialerDetour(options.Type) {
		return []string{options.Detour}
	}
	return nil
}

func metadataNetwork(options rawOutboundMetadata) ([]string, error) {
	if options.Type == "masque" || (options.Type == "vless" && options.Transport.Type == "xhttp") {
		network := []string{N.NetworkTCP}
		if options.UDP {
			network = append(network, N.NetworkUDP)
		}
		return network, nil
	}

	switch options.Type {
	case "http", "shadowtls", "ssh", "tor":
		return []string{N.NetworkTCP}, nil
	case "selector", "urltest", "anytls", "block", "direct", "dns", "hysteria", "hysteria2", "naive", "redir", "shadowsocks", "shadowsocksr", "socks", "trojan", "tuic", "vless", "vmess", "wireguard":
		return parseNetworkList(options.Network)
	default:
		// The current sing-box outbound registry defaults unknown protocols to
		// no advertised networks. Unsupported types still fail at first use.
		return nil, nil
	}
}

func parseNetworkList(raw json.RawMessage) ([]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return []string{N.NetworkTCP, N.NetworkUDP}, nil
	}
	var networks []string
	if err := json.Unmarshal(raw, &networks); err != nil {
		var network string
		if stringErr := json.Unmarshal(raw, &network); stringErr != nil {
			return nil, fmt.Errorf("parse outbound network metadata: %w", err)
		}
		networks = []string{network}
	}
	for _, network := range networks {
		if network != N.NetworkTCP && network != N.NetworkUDP {
			return nil, fmt.Errorf("parse outbound network metadata: unknown network %q", network)
		}
	}
	return networks, nil
}

func supportsDialerDetour(outboundType string) bool {
	switch outboundType {
	case "anytls", "direct", "hysteria", "hysteria2", "http", "naive", "redir", "shadowsocks", "shadowsocksr", "shadowtls", "socks", "ssh", "tor", "trojan", "tuic", "vless", "vmess", "wireguard":
		return true
	default:
		return false
	}
}

func (m outboundMetadata) networkList() []string {
	return append([]string(nil), m.network...)
}

func (m outboundMetadata) dependencyList() []string {
	return append([]string(nil), m.dependencies...)
}

type outboundDescriptor struct {
	metadata outboundMetadata
	acquire  func(context.Context) (adapter.Outbound, func(), error)
	onClose  func()

	mu      sync.Mutex
	closed  bool
	nextID  uint64
	cancels map[uint64]context.CancelFunc
}

func (d *outboundDescriptor) Type() string           { return d.metadata.typeName }
func (d *outboundDescriptor) Tag() string            { return d.metadata.tag }
func (d *outboundDescriptor) Network() []string      { return d.metadata.networkList() }
func (d *outboundDescriptor) Dependencies() []string { return d.metadata.dependencyList() }

func (d *outboundDescriptor) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	netutil.SetDialProtocol(ctx, d.Type())
	ob, release, err := d.getOutbound(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := ob.DialContext(ctx, network, destination)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		// A late socket still belongs to this lease until it has been closed.
		if conn != nil {
			_ = conn.Close()
		}
		release()
		return nil, err
	}
	if conn == nil {
		release()
		return nil, errors.New("outbound returned a nil connection")
	}
	return &leasedConn{Conn: conn, release: release}, nil
}

func (d *outboundDescriptor) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	ob, release, err := d.getOutbound(ctx)
	if err != nil {
		return nil, err
	}
	conn, err := ob.ListenPacket(ctx, destination)
	if err != nil {
		release()
		return nil, err
	}
	if conn == nil {
		release()
		return nil, errors.New("outbound returned a nil packet connection")
	}
	return &leasedPacketConn{PacketConn: conn, release: release}, nil
}

func (d *outboundDescriptor) getOutbound(ctx context.Context) (adapter.Outbound, func(), error) {
	acquireCtx, cancel := context.WithCancel(ctx)
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		cancel()
		return nil, nil, ErrOutboundBuilderClosed
	}
	d.nextID++
	id := d.nextID
	if d.cancels == nil {
		d.cancels = make(map[uint64]context.CancelFunc)
	}
	d.cancels[id] = cancel
	d.mu.Unlock()

	ob, release, err := d.acquire(acquireCtx)
	cancel()
	d.mu.Lock()
	delete(d.cancels, id)
	closed := d.closed
	d.mu.Unlock()
	if err != nil {
		// Closing the descriptor cancels acquisition, not the caller's request.
		if closed && ctx.Err() == nil {
			return nil, nil, ErrOutboundBuilderClosed
		}
		return nil, nil, err
	}
	if closed || ctx.Err() != nil {
		release()
		if closed {
			return nil, nil, ErrOutboundBuilderClosed
		}
		return nil, nil, ctx.Err()
	}
	return ob, release, nil
}

func (d *outboundDescriptor) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	for _, cancel := range d.cancels {
		cancel()
	}
	d.mu.Unlock()
	if d.onClose != nil {
		d.onClose()
	}
	return nil
}

// Upstream keeps common.Cast able to inspect optional sing upstream interfaces.
type leasedConn struct {
	net.Conn
	release func()
	once    sync.Once
}

func (c *leasedConn) Upstream() any { return c.Conn }

func (c *leasedConn) CloseWrite() error {
	if w, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return w.CloseWrite()
	}
	return errors.ErrUnsupported
}

func (c *leasedConn) CloseRead() error {
	if r, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return r.CloseRead()
	}
	return errors.ErrUnsupported
}

func (c *leasedConn) Close() error {
	var err error
	c.once.Do(func() {
		err = c.Conn.Close()
		c.release()
	})
	return err
}

type leasedPacketConn struct {
	net.PacketConn
	release func()
	once    sync.Once
}

func (c *leasedPacketConn) Upstream() any { return c.PacketConn }
func (c *leasedPacketConn) Close() error {
	var err error
	c.once.Do(func() {
		err = c.PacketConn.Close()
		c.release()
	})
	return err
}

// LazyBuilder defers construction until the first DialContext or ListenPacket
// call. Each returned connection owns and closes the outbound it used.
type LazyBuilder struct {
	builder OutboundBuilder

	mu         sync.Mutex
	closed     bool
	active     int
	baseClosed bool
	closeErr   error
}

func NewLazyBuilder(builder OutboundBuilder) *LazyBuilder {
	return &LazyBuilder{builder: builder}
}

func (b *LazyBuilder) Build(rawOptions json.RawMessage, relayPlatformID ...string) (adapter.Outbound, error) {
	relayID := firstRelayPlatformID(relayPlatformID)
	metadata, err := parseOutboundMetadata(rawOptions, relayID)
	if err != nil {
		return nil, err
	}
	raw := append(json.RawMessage(nil), rawOptions...)
	return &outboundDescriptor{
		metadata: metadata,
		acquire: func(ctx context.Context) (adapter.Outbound, func(), error) {
			if err := b.begin(); err != nil {
				return nil, nil, err
			}
			if err := ctx.Err(); err != nil {
				b.finish()
				return nil, nil, err
			}
			ob, err := buildOutboundSafely(b.builder, raw, relayID)
			if err != nil {
				b.finish()
				return nil, nil, err
			}
			if ob == nil {
				b.finish()
				return nil, nil, errors.New("outbound builder returned nil outbound")
			}
			var once sync.Once
			return ob, func() {
				once.Do(func() {
					closeOutbound(ob)
					b.finish()
				})
			}, nil
		},
	}, nil
}

func (b *LazyBuilder) begin() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrOutboundBuilderClosed
	}
	b.active++
	return nil
}

func (b *LazyBuilder) finish() {
	b.mu.Lock()
	b.active--
	closeBase := b.takeBaseCloserLocked()
	b.mu.Unlock()
	if closeBase != nil {
		b.setCloseError(closeBase())
	}
}

func (b *LazyBuilder) Close() error {
	b.mu.Lock()
	b.closed = true
	closeBase := b.takeBaseCloserLocked()
	b.mu.Unlock()
	if closeBase != nil {
		err := closeBase()
		b.setCloseError(err)
		return err
	}
	return nil
}

func (b *LazyBuilder) takeBaseCloserLocked() func() error {
	if !b.closed || b.active != 0 || b.baseClosed {
		return nil
	}
	b.baseClosed = true
	return outboundBuilderCloser(b.builder)
}

func (b *LazyBuilder) setCloseError(err error) {
	b.mu.Lock()
	b.closeErr = err
	b.mu.Unlock()
}

func outboundBuilderCloser(builder OutboundBuilder) func() error {
	if closer, ok := builder.(io.Closer); ok {
		return closer.Close
	}
	if hybrid, ok := builder.(*HybridBuilder); ok {
		if closer := outboundBuilderCloser(hybrid.fallback); closer != nil {
			return closer
		}
	}
	return nil
}

type cacheKey [32]byte

func makeCacheKey(raw json.RawMessage, relayID string) cacheKey {
	h := sha256.New()
	_, _ = h.Write(raw)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(relayID))
	var key cacheKey
	copy(key[:], h.Sum(nil))
	return key
}

type cachedOutbound struct {
	key       cacheKey
	outbound  adapter.Outbound
	ready     chan struct{}
	element   *list.Element
	building  bool
	readySet  bool
	retired   bool
	closed    bool
	err       error
	buildSlot bool
	refs      int
	waiters   int
	lastUsed  time.Time
	heavy     bool
}

// CachedBuilder lazily builds, coalesces and bounds heavy outbound instances.
type CachedBuilder struct {
	builder OutboundBuilder
	config  CacheConfig

	mu            sync.Mutex
	entries       map[cacheKey]*cachedOutbound
	owners        map[cacheKey]int
	lru           list.List
	buildSem      chan struct{}
	pendingBuilds int
	stop          chan struct{}
	done          chan struct{}
	shutdownDone  chan struct{}
	shutdownCond  *sync.Cond
	entryChanged  chan struct{}

	closed        bool
	baseClosed    bool
	closeErr      error
	refs          int
	heavyEntries  int
	queue         int
	waiters       int
	activeBuilds  int
	liveOutbounds int

	hits        uint64
	misses      uint64
	builds      uint64
	buildErrors uint64
	evictions   uint64
}

func NewCachedBuilder(builder OutboundBuilder, config CacheConfig) *CachedBuilder {
	if config.MaxEntries <= 0 {
		config.MaxEntries = DefaultOutboundCacheMaxEntries
	}
	if config.BuildConcurrency <= 0 {
		config.BuildConcurrency = DefaultOutboundBuildConcurrency
	}
	if config.IdleTimeout <= 0 {
		config.IdleTimeout = DefaultOutboundCacheIdleTimeout
	}
	if config.MaxWireGuardEntries <= 0 {
		config.MaxWireGuardEntries = max(1, config.MaxEntries/16)
	}
	b := &CachedBuilder{
		builder:      builder,
		config:       config,
		entries:      make(map[cacheKey]*cachedOutbound),
		owners:       make(map[cacheKey]int),
		buildSem:     make(chan struct{}, config.BuildConcurrency),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
		shutdownDone: make(chan struct{}),
		entryChanged: make(chan struct{}),
	}
	b.shutdownCond = sync.NewCond(&b.mu)
	go b.sweepLoop()
	return b
}

func (b *CachedBuilder) Build(rawOptions json.RawMessage, relayPlatformID ...string) (adapter.Outbound, error) {
	relayID := firstRelayPlatformID(relayPlatformID)
	metadata, err := parseOutboundMetadata(rawOptions, relayID)
	if err != nil {
		return nil, err
	}
	raw := append(json.RawMessage(nil), rawOptions...)
	key := makeCacheKey(raw, relayID)
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrOutboundBuilderClosed
	}
	b.owners[key]++
	b.mu.Unlock()
	return &outboundDescriptor{
		metadata: metadata,
		acquire: func(ctx context.Context) (adapter.Outbound, func(), error) {
			return b.acquire(ctx, key, raw, relayID)
		},
		onClose: func() { b.releaseDescriptor(key) },
	}, nil
}

func (b *CachedBuilder) acquire(ctx context.Context, key cacheKey, raw json.RawMessage, relayID string) (adapter.Outbound, func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, nil, ErrOutboundBuilderClosed
		}
		if entry := b.entries[key]; entry != nil {
			if !entry.building {
				if entry.outbound == nil || entry.closed {
					b.removeEntryLocked(entry)
					b.mu.Unlock()
					continue
				}
				b.hits++
				b.leaseLocked(entry)
				b.mu.Unlock()
				return entry.outbound, b.releaseFunc(entry), nil
			}

			entry.waiters++
			b.waiters++
			ready := entry.ready
			b.mu.Unlock()
			select {
			case <-ctx.Done():
				b.mu.Lock()
				entry.waiters--
				b.waiters--
				closeTasks := b.takeOutboundLocked(entry)
				closeTasks = append(closeTasks, b.enforceLimitsLocked(time.Now())...)
				b.mu.Unlock()
				b.closeTasks(closeTasks)
				return nil, nil, ctx.Err()
			case <-ready:
			}

			b.mu.Lock()
			entry.waiters--
			b.waiters--
			if err := ctx.Err(); err != nil {
				closeTasks := b.takeOutboundLocked(entry)
				closeTasks = append(closeTasks, b.enforceLimitsLocked(time.Now())...)
				b.mu.Unlock()
				b.closeTasks(closeTasks)
				return nil, nil, err
			}
			if errors.Is(entry.err, errOutboundBuildAborted) && !b.closed {
				closeTasks := b.enforceLimitsLocked(time.Now())
				b.mu.Unlock()
				b.closeTasks(closeTasks)
				continue
			}
			if entry.outbound != nil && !entry.closed {
				b.hits++
				b.leaseLocked(entry)
				b.mu.Unlock()
				return entry.outbound, b.releaseFunc(entry), nil
			}
			err := entry.err
			if err == nil {
				err = ErrOutboundBuilderClosed
			}
			closeTasks := b.takeOutboundLocked(entry)
			b.mu.Unlock()
			b.closeTasks(closeTasks)
			return nil, nil, err
		}

		if b.pendingBuilds >= b.config.MaxEntries {
			changed := b.entryChanged
			b.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-changed:
				continue
			}
		}

		heavy := isHeavyOutbound(raw)
		entry := &cachedOutbound{key: key, ready: make(chan struct{}), building: true, waiters: 1, lastUsed: time.Now(), heavy: heavy}
		entry.element = b.lru.PushFront(entry)
		entry.buildSlot = true
		b.pendingBuilds++
		b.entries[key] = entry
		if heavy {
			b.heavyEntries++
		}
		b.misses++
		b.waiters++
		b.queue++
		b.mu.Unlock()

		select {
		case b.buildSem <- struct{}{}:
		case <-ctx.Done():
			b.abortQueuedBuild(entry)
			return nil, nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			<-b.buildSem
			b.abortQueuedBuild(entry)
			return nil, nil, err
		}

		b.mu.Lock()
		b.queue--
		if b.closed || b.entries[key] != entry || entry.retired {
			entry.building = false
			b.releaseBuildSlotLocked(entry)
			if b.closed {
				entry.err = ErrOutboundBuilderClosed
			} else if entry.err == nil {
				entry.err = errOutboundBuildAborted
			}
			entry.waiters--
			b.waiters--
			b.signalReadyLocked(entry)
			closed := b.closed
			closeTasks := b.takeOutboundLocked(entry)
			b.mu.Unlock()
			<-b.buildSem
			b.closeTasks(closeTasks)
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			if !closed {
				continue
			}
			return nil, nil, ErrOutboundBuilderClosed
		}
		b.activeBuilds++
		b.builds++
		b.mu.Unlock()

		outbound, buildErr := buildOutboundSafely(b.builder, raw, relayID)
		<-b.buildSem
		if buildErr == nil && outbound == nil {
			buildErr = errors.New("outbound builder returned nil outbound")
		}

		b.mu.Lock()
		if buildErr != nil {
			b.releaseBuildSlotLocked(entry)
			b.activeBuilds--
			b.shutdownCond.Broadcast()
			b.buildErrors++
			entry.building = false
			entry.err = buildErr
			entry.retired = true
			if b.entries[key] == entry {
				b.removeEntryLocked(entry)
			}
			entry.waiters--
			b.waiters--
			b.signalReadyLocked(entry)
			b.mu.Unlock()
			return nil, nil, buildErr
		}
		if b.closed || b.entries[key] != entry || entry.retired {
			b.releaseBuildSlotLocked(entry)
			entry.building = false
			entry.retired = true
			if b.closed {
				entry.err = ErrOutboundBuilderClosed
			} else if entry.err == nil {
				entry.err = errOutboundBuildAborted
			}
			if b.entries[key] == entry {
				b.removeEntryLocked(entry)
			}
			entry.waiters--
			b.waiters--
			b.signalReadyLocked(entry)
			b.mu.Unlock()
			closeOutbound(outbound)
			b.mu.Lock()
			b.activeBuilds--
			b.shutdownCond.Broadcast()
			b.mu.Unlock()
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			return nil, nil, ErrOutboundBuilderClosed
		}

		b.releaseBuildSlotLocked(entry)
		b.activeBuilds--
		b.shutdownCond.Broadcast()
		entry.outbound = outbound
		entry.building = false
		b.signalEntryChangeLocked()
		entry.lastUsed = time.Now()
		b.liveOutbounds++
		ctxErr := ctx.Err()
		if ctxErr == nil {
			b.leaseLocked(entry)
		}
		entry.waiters--
		b.waiters--
		b.signalReadyLocked(entry)
		closeTasks := b.enforceLimitsLocked(time.Now())
		b.mu.Unlock()
		b.closeTasks(closeTasks)
		if ctxErr != nil {
			return nil, nil, ctxErr
		}
		return outbound, b.releaseFunc(entry), nil
	}
}

var errOutboundBuildAborted = errors.New("outbound build abandoned")

func (b *CachedBuilder) abortQueuedBuild(entry *cachedOutbound) {
	b.mu.Lock()
	b.releaseBuildSlotLocked(entry)
	b.queue--
	entry.waiters--
	b.waiters--
	entry.building = false
	entry.retired = true
	if b.closed {
		entry.err = ErrOutboundBuilderClosed
	} else {
		entry.err = errOutboundBuildAborted
	}
	if b.entries[entry.key] == entry {
		b.removeEntryLocked(entry)
	}
	b.signalReadyLocked(entry)
	b.mu.Unlock()
}

func (b *CachedBuilder) leaseLocked(entry *cachedOutbound) {
	entry.refs++
	b.refs++
	entry.lastUsed = time.Now()
	if entry.element != nil {
		b.lru.MoveToFront(entry.element)
	}
}

func (b *CachedBuilder) releaseFunc(entry *cachedOutbound) func() {
	var once sync.Once
	return func() {
		once.Do(func() { b.release(entry) })
	}
}

func (b *CachedBuilder) release(entry *cachedOutbound) {
	b.mu.Lock()
	entry.refs--
	b.refs--
	entry.lastUsed = time.Now()
	closeTasks := b.takeOutboundLocked(entry)
	closeTasks = append(closeTasks, b.enforceLimitsLocked(time.Now())...)
	b.mu.Unlock()
	b.closeTasks(closeTasks)
}

func (b *CachedBuilder) releaseDescriptor(key cacheKey) {
	b.mu.Lock()
	// Duplicate descriptors share the key; only the last owner retires its cache entry.
	b.owners[key]--
	if b.owners[key] > 0 {
		b.mu.Unlock()
		return
	}
	delete(b.owners, key)
	entry := b.entries[key]
	if entry == nil {
		b.mu.Unlock()
		return
	}
	entry.retired = true
	b.removeEntryLocked(entry)
	closeTasks := b.takeOutboundLocked(entry)
	b.mu.Unlock()
	b.closeTasks(closeTasks)
}

func (b *CachedBuilder) releaseBuildSlotLocked(entry *cachedOutbound) {
	if !entry.buildSlot {
		return
	}
	entry.buildSlot = false
	b.pendingBuilds--
	b.signalEntryChangeLocked()
}

func (b *CachedBuilder) removeEntryLocked(entry *cachedOutbound) {
	if b.entries[entry.key] == entry {
		delete(b.entries, entry.key)
		if entry.heavy {
			b.heavyEntries--
		}
		b.signalEntryChangeLocked()
	}
	if entry.element != nil {
		b.lru.Remove(entry.element)
		entry.element = nil
	}
}

func (b *CachedBuilder) takeOutboundLocked(entry *cachedOutbound) []adapter.Outbound {
	if entry.building || entry.refs != 0 || entry.waiters != 0 || !entry.retired || entry.outbound == nil || entry.closed {
		return nil
	}
	entry.closed = true
	outbound := entry.outbound
	entry.outbound = nil
	return []adapter.Outbound{outbound}
}

func (b *CachedBuilder) enforceLimitsLocked(now time.Time) []adapter.Outbound {
	var closeTasks []adapter.Outbound
	for element := b.lru.Back(); element != nil; {
		previous := element.Prev()
		entry := element.Value.(*cachedOutbound)
		if !entry.building && entry.refs == 0 && entry.waiters == 0 && now.Sub(entry.lastUsed) >= b.config.IdleTimeout {
			entry.retired = true
			b.removeEntryLocked(entry)
			b.evictions++
			closeTasks = append(closeTasks, b.takeOutboundLocked(entry)...)
		}
		element = previous
	}
	for len(b.entries) > b.config.MaxEntries || b.heavyEntries > b.config.MaxWireGuardEntries {
		var candidate *cachedOutbound
		for element := b.lru.Back(); element != nil; element = element.Prev() {
			entry := element.Value.(*cachedOutbound)
			if !entry.building && entry.refs == 0 && entry.waiters == 0 &&
				(len(b.entries) > b.config.MaxEntries || entry.heavy) {
				candidate = entry
				break
			}
		}
		if candidate == nil {
			break
		}
		candidate.retired = true
		b.removeEntryLocked(candidate)
		b.evictions++
		closeTasks = append(closeTasks, b.takeOutboundLocked(candidate)...)
	}
	return closeTasks
}

func (b *CachedBuilder) closeTasks(outbounds []adapter.Outbound) {
	for _, outbound := range outbounds {
		closeOutbound(outbound)
		b.mu.Lock()
		b.liveOutbounds--
		b.shutdownCond.Broadcast()
		b.mu.Unlock()
	}
}

func (b *CachedBuilder) signalEntryChangeLocked() {
	close(b.entryChanged)
	b.entryChanged = make(chan struct{})
}

func (b *CachedBuilder) signalReadyLocked(entry *cachedOutbound) {
	if !entry.readySet {
		entry.readySet = true
		close(entry.ready)
	}
}

func (b *CachedBuilder) sweepLoop() {
	interval := b.config.IdleTimeout / 2
	if interval > time.Minute {
		interval = time.Minute
	}
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	defer close(b.done)
	for {
		select {
		case <-b.stop:
			return
		case now := <-ticker.C:
			b.mu.Lock()
			closeTasks := b.enforceLimitsLocked(now)
			b.mu.Unlock()
			b.closeTasks(closeTasks)
		}
	}
}

func (b *CachedBuilder) Snapshot() CacheSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return CacheSnapshot{
		Size:         len(b.entries),
		HeavySize:    b.heavyEntries,
		MaxHeavySize: b.config.MaxWireGuardEntries,
		Hits:         b.hits,
		Misses:       b.misses,
		Builds:       b.builds,
		BuildErrors:  b.buildErrors,
		Evictions:    b.evictions,
		Refs:         b.refs,
		Queue:        b.queue,
		Waiters:      b.waiters,
		Closed:       b.closed,
	}
}

func (b *CachedBuilder) Close() error {
	b.mu.Lock()
	if b.closed {
		done := b.shutdownDone
		b.mu.Unlock()
		<-done
		b.mu.Lock()
		err := b.closeErr
		b.mu.Unlock()
		return err
	}
	b.closed = true
	close(b.stop)
	b.signalEntryChangeLocked()
	var closeTasks []adapter.Outbound
	for _, entry := range b.entries {
		entry.retired = true
		b.removeEntryLocked(entry)
		if entry.building {
			b.releaseBuildSlotLocked(entry)
			entry.err = ErrOutboundBuilderClosed
			entry.building = false
			b.signalReadyLocked(entry)
		}
		closeTasks = append(closeTasks, b.takeOutboundLocked(entry)...)
	}
	b.mu.Unlock()
	<-b.done
	b.closeTasks(closeTasks)

	b.mu.Lock()
	for b.activeBuilds != 0 || b.liveOutbounds != 0 {
		b.shutdownCond.Wait()
	}
	closeBase := b.takeBaseCloserLocked()
	b.mu.Unlock()
	if closeBase != nil {
		b.setCloseError(closeBase())
	}

	b.mu.Lock()
	err := b.closeErr
	close(b.shutdownDone)
	b.mu.Unlock()
	return err
}

func (b *CachedBuilder) takeBaseCloserLocked() func() error {
	if !b.closed || b.baseClosed || b.liveOutbounds != 0 || b.activeBuilds != 0 {
		return nil
	}
	b.baseClosed = true
	return outboundBuilderCloser(b.builder)
}

func (b *CachedBuilder) setCloseError(err error) {
	b.mu.Lock()
	b.closeErr = err
	b.mu.Unlock()
}
