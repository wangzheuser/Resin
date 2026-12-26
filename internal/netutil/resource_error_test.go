package netutil

import (
	"errors"
	"fmt"
	"syscall"
	"testing"
)

func TestIsLocalResourceExhausted(t *testing.T) {
	for _, err := range []error{
		ErrDialGateBusy,
		fmt.Errorf("wrapped: %w", syscall.EADDRNOTAVAIL),
		errors.New("connect: WSAENOBUFS"),
	} {
		if !IsLocalResourceExhausted(err) {
			t.Fatalf("IsLocalResourceExhausted(%v) = false", err)
		}
	}
	if IsLocalResourceExhausted(errors.New("remote refused connection")) {
		t.Fatal("remote connection error classified as local resource exhaustion")
	}
	if IsLocalResourceExhausted(errors.New("dial tcp 203.0.113.1:10048: i/o timeout")) {
		t.Fatal("target port number classified as local resource exhaustion")
	}
}
