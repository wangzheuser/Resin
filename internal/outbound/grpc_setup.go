package outbound

import (
	"context"
	"net"

	"github.com/sagernet/sing-box/adapter"
	sbOutbound "github.com/sagernet/sing-box/adapter/outbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
)

func usesGRPC(opts any) bool {
	var t *option.V2RayTransportOptions
	switch o := opts.(type) {
	case *option.VLESSOutboundOptions:
		t = o.Transport
	case *option.VMessOutboundOptions:
		t = o.Transport
	case *option.TrojanOutboundOptions:
		t = o.Transport
	}
	return t != nil && t.Type == C.V2RayTransportTypeGRPC
}

// sing-box 1.12.21 blocks on the builder context for its first gRPC connection.
// Only that attempt owns cancellation. Once connected, streams share the client.
type grpcOutbound struct {
	sbOutbound.Adapter
	ctx    context.Context
	close  context.CancelFunc
	build  func(context.Context) (adapter.Outbound, error)
	setup  chan struct{}
	client adapter.Outbound
	cancel context.CancelFunc
	ready  bool
}

func newGRPCOutbound(parent context.Context, build func(context.Context) (adapter.Outbound, error)) (adapter.Outbound, error) {
	ctx, closeClient := context.WithCancel(parent)
	o := &grpcOutbound{ctx: ctx, close: closeClient, build: build, setup: make(chan struct{}, 1)}
	if err := o.reset(); err != nil {
		closeClient()
		return nil, err
	}
	c := o.client
	o.Adapter = sbOutbound.NewAdapter(c.Type(), c.Tag(), c.Network(), c.Dependencies())
	return o, nil
}

func (o *grpcOutbound) reset() error {
	ctx, cancel := context.WithCancel(o.ctx)
	c, err := o.build(ctx)
	if err != nil {
		cancel()
		return err
	}
	o.client, o.cancel = c, cancel
	return nil
}

func dialGRPC[T any](o *grpcOutbound, ctx context.Context, dial func(adapter.Outbound) (T, error)) (zero T, err error) {
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-o.ctx.Done():
		return zero, net.ErrClosed
	case o.setup <- struct{}{}:
	}
	if o.ctx.Err() != nil {
		<-o.setup
		return zero, net.ErrClosed
	}
	if o.ready {
		c := o.client
		<-o.setup
		return dial(c)
	}
	defer func() { <-o.setup }()
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if o.client == nil {
		if err = o.reset(); err != nil {
			return zero, err
		}
	}
	stop := context.AfterFunc(ctx, o.cancel)
	conn, err := dial(o.client)
	if !stop() || ctx.Err() != nil {
		err = ctx.Err()
	}
	if o.ctx.Err() != nil {
		err = net.ErrClosed
	}
	if err != nil {
		o.cancel()
		_ = common.Close(conn, o.client)
		o.client = nil
		return zero, err
	}
	o.ready = true
	return conn, nil
}

func (o *grpcOutbound) DialContext(ctx context.Context, network string, dest M.Socksaddr) (net.Conn, error) {
	return dialGRPC(o, ctx, func(c adapter.Outbound) (net.Conn, error) { return c.DialContext(ctx, network, dest) })
}

func (o *grpcOutbound) ListenPacket(ctx context.Context, dest M.Socksaddr) (net.PacketConn, error) {
	return dialGRPC(o, ctx, func(c adapter.Outbound) (net.PacketConn, error) { return c.ListenPacket(ctx, dest) })
}

func (o *grpcOutbound) Close() error {
	o.close()
	o.setup <- struct{}{}
	defer func() { <-o.setup }()
	err := common.Close(o.client)
	o.client = nil
	return err
}
