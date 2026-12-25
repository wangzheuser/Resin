package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

func TestPrepareConnectTunnelKeepsEstablishedLifetime(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	conn, peer := net.Pipe()
	defer peer.Close()
	var lifetime context.Context
	var ob adapter.Outbound = &mockOutbound{dialFunc: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		lifetime = ctx
		context.AfterFunc(ctx, func() { _ = conn.Close() })
		return conn, nil
	}}
	entry.Outbound.Store(&ob)
	result := prepareConnectTunnel(context.Background(), tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", "example.com:443")
	if result.session == nil {
		conn.Close()
		t.Fatalf("CONNECT prepare failed: %v", result.upstreamErr)
	}
	defer result.session.use.Release()
	defer result.session.upstreamConn.Close()
	if err := lifetime.Err(); err != nil {
		t.Fatalf("successful CONNECT canceled its stream context: %v", err)
	}
	if _, ok := lifetime.Deadline(); ok {
		t.Fatal("established CONNECT stream retained a setup deadline")
	}
	_ = result.session.upstreamConn.SetDeadline(time.Now().Add(time.Second))
	go func() { _, _ = io.Copy(peer, peer) }()
	if _, err := result.session.upstreamConn.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	var reply [4]byte
	if _, err := io.ReadFull(result.session.upstreamConn, reply[:]); err != nil || string(reply[:]) != "ping" {
		t.Fatalf("CONNECT stream failed after setup: %q, %v", reply, err)
	}
	_ = result.session.upstreamConn.Close()
	if lifetime.Err() == nil {
		t.Fatal("CONNECT close did not release stream context")
	}
}

func TestOutboundTransportPoolKeepsEstablishedLifetime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(80 * time.Millisecond)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()
	pool := newOutboundTransportPool()
	defer pool.CloseAll()
	var dials atomic.Int32
	ob := &mockOutbound{dialFunc: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, network, destination.String())
		if err == nil {
			dials.Add(1)
			context.AfterFunc(ctx, func() { _ = conn.Close() })
		}
		return conn, err
	}}
	transport := pool.Get(node.Hash{1}, ob, nil)
	first, cancel := context.WithCancel(context.Background())
	defer cancel()
	first = netutil.WithDialDeadline(first, time.Now().Add(30*time.Millisecond))
	for i, ctx := range []context.Context{first, context.Background()} {
		body, _, err := netutil.HTTPGetViaTransport(ctx, transport, srv.URL, netutil.OutboundHTTPOptions{})
		if err != nil || string(body) != "ok" {
			t.Fatalf("pooled HTTP request %d lost stream lifetime: body=%q err=%v", i, body, err)
		}
		if i == 0 {
			cancel()
		}
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("request completion/cancellation broke pooled connection reuse: dials=%d", got)
	}
}

func TestPrepareConnectTunnelLifetimeOwnerCancellation(t *testing.T) {
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	upstream, upstreamPeer := net.Pipe()
	defer upstreamPeer.Close()
	var lifetime context.Context
	var ob adapter.Outbound = &mockOutbound{dialFunc: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		lifetime = ctx
		return upstream, nil
	}}
	entry.Outbound.Store(&ob)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := prepareConnectTunnel(ctx, tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", "example.com:443")
	if result.session == nil {
		upstream.Close()
		t.Fatalf("CONNECT prepare failed: %v", result.upstreamErr)
	}
	defer result.session.use.Release()
	defer result.session.upstreamConn.Close()
	client, clientPeer := net.Pipe()
	defer clientPeer.Close()
	done := make(chan tunnelRelayResult, 1)
	go func() {
		done <- pumpPreparedTunnelReader(client, client, result.session, tunnelPumpOptions{stop: ctx.Done()})
	}()
	cancel()
	select {
	case relay := <-done:
		if !relay.clientFault || relay.netOK || lifetime.Err() == nil {
			t.Fatalf("owner cancellation did not close its established stream: %+v, %v", relay, lifetime.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("CONNECT lifetime ignored caller cancellation")
	}
}
