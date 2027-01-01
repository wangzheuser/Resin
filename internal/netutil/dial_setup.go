package netutil

import (
	"context"
	"errors"
	"net"
	"time"
)

func setupError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Timer delivery and cancellation propagation can lag the actual deadline.
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// DialWithSetup applies cancellation only until protocol setup finishes.
// HTTP transports and CONNECT pumps own the returned stream's lifetime.
func DialWithSetup(setup context.Context, dial func(context.Context) (net.Conn, error)) (net.Conn, error) {
	if err := setupError(setup); err != nil {
		return nil, err
	}
	permit, gateErr := acquireDefaultDialSlot(setup)
	if gateErr != nil {
		return nil, gateErr
	}
	lifetime, cancel := context.WithCancel(context.WithoutCancel(setup))
	if permit.gate != nil {
		lifetime = context.WithValue(lifetime, dialPermitKey{}, permit)
	}
	stop := context.AfterFunc(setup, cancel)
	type dialResult struct {
		conn net.Conn
		err  error
	}
	results := make(chan dialResult)
	// Some protocol handshakes ignore cancellation; reclaim their late connection.
	// shortcut: late cleanup needs a returning dialer; fix protocol cancellation for unbounded custom dialers.
	go func() {
		defer permit.Release()
		var conn net.Conn
		err := setupError(setup)
		if err == nil {
			conn, err = dial(lifetime)
		}
		select {
		case results <- dialResult{conn, err}:
		case <-setup.Done():
			cancel()
			if conn != nil {
				_ = conn.Close()
			}
		}
	}()
	var conn net.Conn
	var err error
	select {
	case result := <-results:
		conn, err = result.conn, result.err
		permit.Release()
	case <-setup.Done():
		permit.Abandon()
		stop()
		cancel()
		return nil, setup.Err()
	}
	stop()
	if setupErr := setupError(setup); setupErr != nil {
		err = setupErr
	}
	if err == nil && conn == nil {
		err = errors.New("outbound returned a nil connection")
	}
	if err != nil {
		cancel()
		if conn != nil {
			_ = conn.Close()
		}
		return nil, err
	}
	return &connCloseHook{Conn: conn, onClose: cancel}, nil
}

func (c *connCloseHook) Upstream() any { return c.Conn }

func (c *connCloseHook) CloseWrite() error {
	if conn, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return conn.CloseWrite()
	}
	return errors.ErrUnsupported
}

func (c *connCloseHook) CloseRead() error {
	if conn, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return conn.CloseRead()
	}
	return errors.ErrUnsupported
}
