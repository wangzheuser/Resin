package netutil

import (
	"errors"
	"strings"
	"syscall"
)

// IsLocalResourceExhausted identifies errors caused by the local socket or
// file-descriptor budget. These errors must not be fed back into node health.
func IsLocalResourceExhausted(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrDialGateBusy) {
		return true
	}
	for _, candidate := range []error{
		syscall.EADDRNOTAVAIL,
		syscall.EADDRINUSE,
		syscall.ENOBUFS,
		syscall.EMFILE,
		syscall.ENFILE,
	} {
		if errors.Is(err, candidate) {
			return true
		}
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"cannot assign requested address",
		"address already in use",
		"no buffer space available",
		"too many open files",
		"wsaeaddrinuse",
		"wsaeaddrnotavail",
		"wsaenobufs",
		"wsaemfile",
		"wsaenfile",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}
