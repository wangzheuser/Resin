//go:build with_grpc

package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/sagernet/sing-box/adapter"
	sbLog "github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/v2raygrpc"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type grpcLifetimeEchoHandler struct{}

func (grpcLifetimeEchoHandler) NewConnectionEx(_ context.Context, conn net.Conn, _, _ M.Socksaddr, onClose N.CloseHandlerFunc) {
	_, err := io.Copy(conn, conn)
	_ = conn.Close()
	onClose(err)
}

func TestPrepareConnectTunnelGRPCLifetime(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	opts := option.V2RayGRPCOptions{ServiceName: "lifetime-test"}
	server, err := v2raygrpc.NewServer(context.Background(), sbLog.NewNOPFactory().NewLogger("test"), opts, nil, grpcLifetimeEchoHandler{})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go func() { _ = server.Serve(listener) }()
	dialer := &mockOutbound{dialFunc: func(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, destination.String())
	}}
	client, err := v2raygrpc.NewClient(context.Background(), dialer, M.ParseSocksaddr(listener.Addr().String()), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	env := newProxyE2EEnv(t)
	hash := node.HashFromRawOptions(json.RawMessage(`{"type":"stub","server":"127.0.0.1","server_port":1}`))
	entry, _ := env.pool.GetEntry(hash)
	var ob adapter.Outbound = &mockOutbound{dialFunc: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
		return client.DialContext(ctx)
	}}
	entry.Outbound.Store(&ob)
	result := prepareConnectTunnel(context.Background(), tunnelDeps{router: env.router, pool: env.pool}, "plat", "acct", "example.com:443")
	if result.session == nil {
		t.Fatalf("gRPC CONNECT prepare failed: %v", result.upstreamErr)
	}
	defer result.session.use.Release()
	defer result.session.upstreamConn.Close()
	done := make(chan error, 1)
	go func() {
		_, err := result.session.upstreamConn.Write([]byte("ping"))
		if err == nil {
			var reply [4]byte
			_, err = io.ReadFull(result.session.upstreamConn, reply[:])
			if err == nil && string(reply[:]) != "ping" {
				t.Errorf("gRPC stream response = %q", reply)
			}
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("real gRPC stream canceled after CONNECT setup: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("real gRPC stream did not exchange data")
	}
}
