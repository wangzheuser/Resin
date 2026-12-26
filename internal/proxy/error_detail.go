package proxy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"syscall"

	"github.com/Resinat/Resin/internal/netutil"
	ws "github.com/sagernet/ws"
)

const maxUpstreamErrMsgLen = 512

var (
	errTunnelZeroTraffic = errors.New("connect_zero_traffic")
	errTunnelNoIngress   = errors.New("connect_no_ingress_traffic")
	errTunnelNoEgress    = errors.New("connect_no_egress_traffic")
)

type upstreamErrorDetail struct {
	Kind    string
	Errno   string
	Message string
}

func summarizeUpstreamError(err error) upstreamErrorDetail {
	if err == nil {
		return upstreamErrorDetail{}
	}
	detail := upstreamErrorDetail{
		Errno:   extractErrnoCode(err),
		Message: sanitizeUpstreamErrMsg(err.Error()),
	}
	if status, ok := extractHTTPStatusCode(err); ok {
		detail.Kind = "http_status_error"
		detail.Errno = fmt.Sprintf("HTTP_%d", status)
		return detail
	}
	detail.Kind = classifyUpstreamErrKind(err, detail.Errno)
	return detail
}

// shouldRecordTargetEgressFailure excludes client cancellation and HTTP status responses from target circuits.
func shouldRecordTargetEgressFailure(detail upstreamErrorDetail) bool {
	switch detail.Kind {
	case "", "canceled", "http_status_error", "zero_traffic", "no_ingress_traffic", "no_egress_traffic", "local_resource_exhausted":
		return false
	default:
		return true
	}
}

func extractHTTPStatusCode(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	var statusErr ws.StatusError
	if !errors.As(err, &statusErr) {
		return 0, false
	}
	status := int(statusErr)
	return status, status >= 100 && status <= 599
}

func classifyUpstreamErrKind(err error, errno string) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, errTunnelZeroTraffic):
		return "zero_traffic"
	case errors.Is(err, errTunnelNoIngress):
		return "no_ingress_traffic"
	case errors.Is(err, errTunnelNoEgress):
		return "no_egress_traffic"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	if netutil.IsLocalResourceExhausted(err) {
		return "local_resource_exhausted"
	}
	if os.IsTimeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "eof"
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "dns_error"
	}

	var certInvalidErr x509.CertificateInvalidError
	if errors.As(err, &certInvalidErr) {
		return "tls_cert_invalid"
	}
	var unknownAuthErr x509.UnknownAuthorityError
	if errors.As(err, &unknownAuthErr) {
		return "tls_unknown_authority"
	}
	var hostnameErr x509.HostnameError
	if errors.As(err, &hostnameErr) {
		return "tls_hostname_invalid"
	}
	var recordHeaderErr tls.RecordHeaderError
	if errors.As(err, &recordHeaderErr) {
		return "tls_record_header"
	}

	switch errno {
	case "ECONNREFUSED":
		return "connection_refused"
	case "ECONNRESET":
		return "connection_reset"
	case "ECONNABORTED":
		return "connection_aborted"
	case "ENETUNREACH":
		return "network_unreachable"
	case "EHOSTUNREACH":
		return "host_unreachable"
	case "EPIPE":
		return "broken_pipe"
	case "ETIMEDOUT":
		return "timeout"
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		switch strings.ToLower(opErr.Op) {
		case "dial":
			return "dial_error"
		case "read":
			return "read_error"
		case "write":
			return "write_error"
		default:
			return "net_op_error"
		}
	}

	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return "url_error"
	}

	return "network_error"
}

func extractErrnoCode(err error) string {
	if err == nil {
		return ""
	}

	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return ""
	}
	return normalizeErrno(errno)
}

func normalizeErrno(errno syscall.Errno) string {
	switch errno {
	case syscall.ECONNREFUSED:
		return "ECONNREFUSED"
	case syscall.ECONNRESET:
		return "ECONNRESET"
	case syscall.ECONNABORTED:
		return "ECONNABORTED"
	case syscall.ENETUNREACH:
		return "ENETUNREACH"
	case syscall.EHOSTUNREACH:
		return "EHOSTUNREACH"
	case syscall.EPIPE:
		return "EPIPE"
	case syscall.ETIMEDOUT:
		return "ETIMEDOUT"
	default:
		return fmt.Sprintf("ERRNO_%d", int(errno))
	}
}

func sanitizeUpstreamErrMsg(raw string) string {
	raw = strings.Join(strings.Fields(strings.TrimSpace(raw)), " ")
	if raw == "" {
		return ""
	}
	if len(raw) > maxUpstreamErrMsgLen {
		return raw[:maxUpstreamErrMsgLen]
	}
	return raw
}

func isBenignTunnelCopyError(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed) || errors.Is(err, context.Canceled) {
		return true
	}
	// HTTP/2 uses a private sentinel for an explicit response Body.Close.
	// XHTTP surfaces it when closing a tunnel without half-close support.
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if cause.Error() == "http2: response body closed" {
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "closed network connection")
}

func isClientReadResetError(err error) bool {
	if err == nil {
		return false
	}

	switch extractErrnoCode(err) {
	case "ECONNRESET", "ECONNABORTED":
		return true
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "software caused connection abort") ||
		strings.Contains(msg, "forcibly closed by the remote host") ||
		strings.Contains(msg, "connection was aborted by the software in your host machine")
}
