//go:build with_wireguard && with_gvisor

package outbound

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/wireguard-go/conn"
	"github.com/sagernet/wireguard-go/device"
	"github.com/sagernet/wireguard-go/tun"
)

func TestWireGuardCloseDrainsInboundBeforeClosingTUN(t *testing.T) {
	receiverTUN, senderTUN := newShutdownTUN(), newShutdownTUN()
	var unblock sync.Once
	stopping := make(chan struct{})
	logger := device.NewLogger(device.LogLevelSilent, "")
	logger.Verbosef = func(format string, _ ...any) {
		if format == "%v - Stopping" {
			close(stopping)
		}
	}
	receiver := device.NewDevice(context.Background(), receiverTUN, conn.NewStdNetBind(loopbackWireGuardListener{}), logger, 1)
	sender := device.NewDevice(context.Background(), senderTUN, conn.NewStdNetBind(loopbackWireGuardListener{}), device.NewLogger(device.LogLevelSilent, ""), 1)
	defer sender.Close()
	defer func() {
		unblock.Do(func() { close(receiverTUN.finishWrite) })
		receiver.Close()
	}()

	receiverKey := wireGuardTestKey(t)
	senderKey := wireGuardTestKey(t)
	if err := receiver.IpcSet(fmt.Sprintf("private_key=%x\npublic_key=%x\nallowed_ip=10.99.0.2/32\n", receiverKey.Bytes(), senderKey.PublicKey().Bytes())); err != nil {
		t.Fatal(err)
	}
	if err := receiver.Up(); err != nil {
		t.Fatal(err)
	}
	info, err := receiver.IpcGet()
	if err != nil {
		t.Fatal(err)
	}
	var port uint16
	for line := range strings.SplitSeq(info, "\n") {
		if n, _ := fmt.Sscanf(line, "listen_port=%d", &port); n == 1 {
			break
		}
	}
	if port == 0 {
		t.Fatal("receiver has no UDP port")
	}
	if err := sender.IpcSet(fmt.Sprintf("private_key=%x\npublic_key=%x\nendpoint=127.0.0.1:%d\nallowed_ip=10.99.0.1/32\n", senderKey.Bytes(), receiverKey.PublicKey().Bytes(), port)); err != nil {
		t.Fatal(err)
	}
	if err := sender.Up(); err != nil {
		t.Fatal(err)
	}
	packet := []byte{0x45, 0, 0, 0, 0, 0, 0, 0, 64, 253, 0, 0, 10, 99, 0, 2, 10, 99, 0, 1, 42}
	binary.BigEndian.PutUint16(packet[2:4], uint16(len(packet)))
	senderTUN.outbound <- packet
	waitWireGuardSignal(t, receiverTUN.writing, "receiver entered TUN write")

	var closing sync.WaitGroup
	for range 2 {
		closing.Go(receiver.Close)
	}
	waitWireGuardSignal(t, stopping, "receiver began to stop peer")
	select {
	case <-receiverTUN.closed:
		t.Fatal("TUN closed while the receive worker was writing an inbound packet")
	default:
	}
	unblock.Do(func() { close(receiverTUN.finishWrite) })
	waitWireGuardSignal(t, receiver.Wait(), "device closed")
	closing.Wait()
	if err := receiver.Up(); err != nil {
		t.Fatal(err)
	}
	waitWireGuardSignal(t, receiverTUN.closed, "TUN closed")
}

func wireGuardTestKey(t *testing.T) *ecdh.PrivateKey {
	t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func waitWireGuardSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

type loopbackWireGuardListener struct{}

func (loopbackWireGuardListener) ListenPacketCompat(network, address string) (net.PacketConn, error) {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	host := "127.0.0.1"
	if network == "udp6" {
		host = "::1"
	}
	return net.ListenPacket(network, net.JoinHostPort(host, port))
}

type shutdownTUN struct {
	closed      chan struct{}
	events      chan tun.Event
	outbound    chan []byte
	writing     chan struct{}
	finishWrite chan struct{}
}

func newShutdownTUN() *shutdownTUN {
	return &shutdownTUN{
		closed:      make(chan struct{}),
		events:      make(chan tun.Event),
		outbound:    make(chan []byte, 1),
		writing:     make(chan struct{}),
		finishWrite: make(chan struct{}),
	}
}

func (*shutdownTUN) File() *os.File             { return nil }
func (*shutdownTUN) MTU() (int, error)          { return 1420, nil }
func (*shutdownTUN) Name() (string, error)      { return "shutdown-test", nil }
func (*shutdownTUN) BatchSize() int             { return 1 }
func (d *shutdownTUN) Events() <-chan tun.Event { return d.events }

func (d *shutdownTUN) Read(bufs [][]byte, sizes []int, offset int) (int, error) {
	select {
	case packet := <-d.outbound:
		sizes[0] = copy(bufs[0][offset:], packet)
		return 1, nil
	case <-d.closed:
		return 0, os.ErrClosed
	}
}

func (d *shutdownTUN) Write(bufs [][]byte, _ int) (int, error) {
	close(d.writing)
	<-d.finishWrite
	return len(bufs), nil
}

func (d *shutdownTUN) Close() error {
	close(d.closed)
	close(d.events)
	return nil
}
