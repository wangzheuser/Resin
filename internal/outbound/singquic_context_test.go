//go:build with_quic

package outbound

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-quic/hysteria"
	"github.com/sagernet/sing-quic/hysteria2"
	"github.com/sagernet/sing-quic/tuic"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
)

type contextBlockingDialer struct {
	started chan struct{}
	release chan struct{}
}

func newContextBlockingDialer() *contextBlockingDialer {
	return &contextBlockingDialer{started: make(chan struct{}, 1), release: make(chan struct{})}
}

func (d *contextBlockingDialer) DialContext(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
	select {
	case d.started <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.release:
		return nil, errors.New("test dialer released")
	}
}

func (d *contextBlockingDialer) ListenPacket(ctx context.Context, _ M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("unexpected packet listen")
}

type testTLSConfig struct {
	protos []string
}

func (*testTLSConfig) ServerName() string            { return "example.com" }
func (*testTLSConfig) SetServerName(string)          {}
func (c *testTLSConfig) NextProtos() []string        { return append([]string(nil), c.protos...) }
func (c *testTLSConfig) SetNextProtos(next []string) { c.protos = append([]string(nil), next...) }
func (*testTLSConfig) Config() (*tls.Config, error) {
	return &tls.Config{ServerName: "example.com"}, nil
}
func (*testTLSConfig) Client(net.Conn) (aTLS.Conn, error) {
	return nil, errors.New("unexpected TLS client")
}
func (c *testTLSConfig) Clone() aTLS.Config {
	return &testTLSConfig{protos: append([]string(nil), c.protos...)}
}

func assertSetupContextCanceled(t *testing.T, start func(context.Context) (net.Conn, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		conn, err := start(ctx)
		if conn != nil {
			_ = conn.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("setup unexpectedly succeeded")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("setup ignored its per-call cancellation context")
	}
}

func TestSingQuicSetupUsesPerCallContext(t *testing.T) {
	for _, tc := range []struct {
		name      string
		newClient func(*contextBlockingDialer) interface {
			DialConn(context.Context, M.Socksaddr) (net.Conn, error)
		}
	}{
		{
			name: "hysteria2",
			newClient: func(d *contextBlockingDialer) interface {
				DialConn(context.Context, M.Socksaddr) (net.Conn, error)
			} {
				client, err := hysteria2.NewClient(hysteria2.ClientOptions{
					Context: context.Background(), Dialer: d, Logger: logger.NOP(),
					ServerAddress: M.ParseSocksaddr("127.0.0.1:443"), SendBPS: 1 << 20, ReceiveBPS: 1 << 20,
					TLSConfig: &testTLSConfig{}, Password: "test",
				})
				if err != nil {
					t.Fatal(err)
				}
				return client
			},
		},
		{
			name: "tuic",
			newClient: func(d *contextBlockingDialer) interface {
				DialConn(context.Context, M.Socksaddr) (net.Conn, error)
			} {
				client, err := tuic.NewClient(tuic.ClientOptions{
					Context: context.Background(), Dialer: d, ServerAddress: M.ParseSocksaddr("127.0.0.1:443"),
					TLSConfig: &testTLSConfig{}, Password: "test",
				})
				if err != nil {
					t.Fatal(err)
				}
				return client
			},
		},
		{
			name: "hysteria",
			newClient: func(d *contextBlockingDialer) interface {
				DialConn(context.Context, M.Socksaddr) (net.Conn, error)
			} {
				client, err := hysteria.NewClient(hysteria.ClientOptions{
					Context: context.Background(), Dialer: d, Logger: logger.NOP(), ServerAddress: M.ParseSocksaddr("127.0.0.1:443"),
					SendBPS: 1 << 20, ReceiveBPS: 1 << 20, TLSConfig: &testTLSConfig{}, Password: "test",
				})
				if err != nil {
					t.Fatal(err)
				}
				return client
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dialer := newContextBlockingDialer()
			client := tc.newClient(dialer)
			assertSetupContextCanceled(t, func(ctx context.Context) (net.Conn, error) {
				return client.DialConn(ctx, M.ParseSocksaddr("example.com:443"))
			})
			select {
			case <-dialer.started:
			default:
				t.Fatal("client did not attempt UDP setup")
			}
		})
	}
}

var _ N.Dialer = (*contextBlockingDialer)(nil)
