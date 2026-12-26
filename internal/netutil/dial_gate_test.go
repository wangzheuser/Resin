package netutil

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestDialGateBoundsConcurrency(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: 20 * time.Millisecond})
	release, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = gate.Acquire(ctx)
	if !errors.Is(err, ErrDialGateBusy) {
		t.Fatalf("second acquire error = %v, want ErrDialGateBusy", err)
	}
}

func TestDialWithSetupUsesDefaultGateAndReleasesAfterSetup(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: 20 * time.Millisecond})
	SetDefaultDialGate(gate)
	t.Cleanup(func() { SetDefaultDialGate(nil) })

	conn, peer := net.Pipe()
	defer peer.Close()
	stream, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) {
		return conn, nil
	})
	if err != nil {
		t.Fatalf("first dial: %v", err)
	}
	defer stream.Close()

	other, otherPeer := net.Pipe()
	defer otherPeer.Close()
	second, err := DialWithSetup(context.Background(), func(context.Context) (net.Conn, error) {
		return other, nil
	})
	if err != nil {
		t.Fatalf("gate held after setup returned: %v", err)
	}
	_ = second.Close()
}

func TestDialWithSetupLateDialHoldsGateUntilReturn(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: 20 * time.Millisecond})
	SetDefaultDialGate(gate)
	t.Cleanup(func() { SetDefaultDialGate(nil) })

	started := make(chan struct{})
	releaseDial := make(chan struct{})
	setup, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := DialWithSetup(setup, func(context.Context) (net.Conn, error) {
		close(started)
		<-releaseDial
		return nil, errors.New("late dial")
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup error = %v, want context.DeadlineExceeded", err)
	}
	<-started
	if release, err := gate.Acquire(context.Background()); !errors.Is(err, ErrDialGateBusy) {
		t.Fatalf("gate released before late dial returned: release=%v err=%v", release != nil, err)
	}
	close(releaseDial)
	deadline := time.Now().Add(time.Second)
	for {
		release, err := gate.Acquire(context.Background())
		if err == nil {
			release()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("gate still held after late dial returned: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDialGateAcquireRespectsContext(t *testing.T) {
	gate := NewDialGate(DialGateConfig{Concurrency: 1, WaitTimeout: time.Second})
	release, err := gate.Acquire(context.Background())
	if err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = gate.Acquire(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled acquire error = %v, want context.Canceled", err)
	}
}
