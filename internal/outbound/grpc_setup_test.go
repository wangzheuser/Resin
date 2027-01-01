//go:build with_grpc

package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	sbLog "github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/v2raygrpc"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type grpcReply struct{}

func (grpcReply) NewConnectionEx(_ context.Context, c net.Conn, _, _ M.Socksaddr, done N.CloseHandlerFunc) {
	var buf [512]byte
	_, err := c.Read(buf[:])
	if err == nil {
		_, err = c.Write([]byte{0, 0, 42})
	}
	done(err)
}

func TestGRPCSetupCancellationAndRetry(t *testing.T) {
	b := newTestSingboxBuilder(t)
	defer b.Close()
	var shutdown context.CancelFunc
	b.ctx, shutdown = context.WithCancel(b.ctx)
	defer shutdown()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	raw := json.RawMessage(fmt.Sprintf(`{"type":"vless","server":"127.0.0.1","server_port":%d,"uuid":"00000000-0000-4000-8000-000000000001","transport":{"type":"grpc","service_name":"test"}}`, ln.Addr().(*net.TCPAddr).Port))
	ob, err := b.Build(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer closeOutbound(ob)
	dest := M.ParseSocksaddr("example.org:443")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan error, 1)
	go func() {
		c, err := ob.DialContext(ctx, "tcp", dest)
		if c != nil {
			c.Close()
		}
		first <- err
	}()
	ln.SetDeadline(time.Now().Add(3 * time.Second))
	peer, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	ln.SetDeadline(time.Time{})
	peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	var preface [24]byte
	if _, err = io.ReadFull(peer, preface[:]); err != nil {
		t.Fatal(err)
	}
	waiter, del := context.WithTimeout(ctx, 50*time.Millisecond)
	defer del()
	if _, err := ob.ListenPacket(waiter, dest); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting packet dial: %v", err)
	}
	cancel()
	select {
	case err := <-first:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("first dial: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("gRPC is still dialing after cancellation")
	}
	if _, err := io.Copy(io.Discard, peer); err != nil {
		t.Fatalf("silent peer still open: %v", err)
	}
	server, err := v2raygrpc.NewServer(context.Background(), sbLog.NewNOPFactory().NewLogger("test"), option.V2RayGRPCOptions{ServiceName: "test"}, nil, grpcReply{})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go server.Serve(ln)
	for range 2 {
		retry, stop := context.WithTimeout(context.Background(), 3*time.Second)
		c, err := ob.DialContext(retry, "tcp", dest)
		if err != nil {
			stop()
			t.Fatalf("retry on the same outbound: %v", err)
		}
		if _, err = c.Write([]byte("ping")); err == nil {
			var reply [1]byte
			_, err = io.ReadFull(c, reply[:])
			if reply[0] != 42 {
				t.Errorf("unexpected reply %d", reply[0])
			}
		}
		c.Close()
		stop()
		if err != nil {
			t.Fatal(err)
		}
	}
}
