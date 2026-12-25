package proxy

import (
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// XHTTP's HTTP/2 response reader reports a private error after Body.Close.
type http2BodyCloseConn struct {
	net.Conn
	closed atomic.Bool
}

func (c *http2BodyCloseConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if err != nil && c.closed.Load() {
		return n, errors.New("http2: response body closed")
	}
	return n, err
}

func (c *http2BodyCloseConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func TestPumpPreparedTunnelReader_HTTP2BodyClose(t *testing.T) {
	for _, response := range []bool{true, false} {
		name := "after-response"
		if !response {
			name = "without-response"
		}
		t.Run(name, func(t *testing.T) {
			client, clientPeer := net.Pipe()
			upstream, upstreamPeer := net.Pipe()
			defer client.Close()
			defer clientPeer.Close()
			defer upstream.Close()
			defer upstreamPeer.Close()
			_ = clientPeer.SetDeadline(time.Now().Add(time.Second))
			_ = upstreamPeer.SetDeadline(time.Now().Add(time.Second))
			resultCh := make(chan tunnelRelayResult, 1)
			go func() {
				resultCh <- pumpPreparedTunnelReader(client, client, &preparedTunnel{
					upstreamConn: &http2BodyCloseConn{Conn: upstream},
				}, tunnelPumpOptions{requireBidirectionalTraffic: true})
			}()
			serverDone := make(chan error, 1)
			go func() {
				buf := make([]byte, 7)
				_, err := io.ReadFull(upstreamPeer, buf)
				if err == nil && response {
					_, err = upstreamPeer.Write([]byte("response"))
				}
				serverDone <- err
			}()
			if _, err := clientPeer.Write([]byte("request")); err != nil {
				t.Fatal(err)
			}
			if response {
				if _, err := io.ReadFull(clientPeer, make([]byte, 8)); err != nil {
					t.Fatal(err)
				}
			}
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
			_ = clientPeer.Close()
			select {
			case got := <-resultCh:
				if !got.firstUpload.Observed || got.firstDownload.Observed != response {
					t.Fatalf("missing or invented first bytes: %+v", got)
				}
				if got.netOK != response {
					t.Fatalf("netOK=%v want=%v stage=%q err=%v", got.netOK, response, got.upstreamStage, got.upstreamErr)
				}
				if !response && got.upstreamStage != "connect_no_ingress_traffic" {
					t.Fatalf("missing response must remain a failure: stage=%q", got.upstreamStage)
				}
			case <-time.After(time.Second):
				t.Fatal("tunnel did not finish after client close")
			}
		})
	}
}

func TestPumpPreparedTunnelReader_FallsBackToFullCloseWhenHalfCloseUnavailable(t *testing.T) {
	clientBase, clientPeer := net.Pipe()
	upstreamBase, upstreamPeer := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()

	clientConn := &connCloseNotifier{
		Conn: clientBase,
		sink: newCountingConnTestSink(),
	}
	upstreamConn := newTLSLatencyConn(newCountingConn(upstreamBase, newCountingConnTestSink()), nil)

	clientPayloadDone := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(clientPeer)
		clientPayloadDone <- data
	}()

	done := make(chan struct{})
	go func() {
		_ = pumpPreparedTunnelReader(
			clientConn,
			clientConn,
			&preparedTunnel{
				upstreamConn: upstreamConn,
				recordResult: func(bool, string, bool) {},
			},
			tunnelPumpOptions{},
		)
		close(done)
	}()

	go func() {
		_, _ = upstreamPeer.Write([]byte("server-push"))
		_ = upstreamPeer.Close()
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("pumpPreparedTunnelReader should fall back to full close when CloseWrite is unavailable")
	}

	select {
	case payload := <-clientPayloadDone:
		if string(payload) != "server-push" {
			t.Fatalf("client payload: got %q, want %q", string(payload), "server-push")
		}
	case <-time.After(time.Second):
		t.Fatal("expected client peer to receive upstream payload and EOF")
	}
}

func TestPumpPreparedTunnelReader_ClientReadResetAfterIngressDoesNotFail(t *testing.T) {
	clientLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen client side: %v", err)
	}
	defer clientLn.Close()

	clientAccepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := clientLn.Accept()
		if acceptErr != nil {
			clientAccepted <- nil
			return
		}
		clientAccepted <- conn
	}()

	clientConn, err := net.Dial("tcp", clientLn.Addr().String())
	if err != nil {
		t.Fatalf("dial client side: %v", err)
	}
	clientTCP, ok := clientConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("client conn type: got %T, want *net.TCPConn", clientConn)
	}
	defer clientTCP.Close()

	proxyClientConn := <-clientAccepted
	if proxyClientConn == nil {
		t.Fatal("accept client side failed")
	}
	defer proxyClientConn.Close()

	upstreamLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen upstream side: %v", err)
	}
	defer upstreamLn.Close()

	upstreamAccepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := upstreamLn.Accept()
		if acceptErr != nil {
			upstreamAccepted <- nil
			return
		}
		upstreamAccepted <- conn
	}()

	upstreamPeer, err := net.Dial("tcp", upstreamLn.Addr().String())
	if err != nil {
		t.Fatalf("dial upstream side: %v", err)
	}
	defer upstreamPeer.Close()

	proxyUpstreamConn := <-upstreamAccepted
	if proxyUpstreamConn == nil {
		t.Fatal("accept upstream side failed")
	}
	defer proxyUpstreamConn.Close()

	resultCh := make(chan tunnelRelayResult, 1)
	go func() {
		resultCh <- pumpPreparedTunnelReader(
			proxyClientConn,
			proxyClientConn,
			&preparedTunnel{
				upstreamConn: proxyUpstreamConn,
				recordResult: func(bool, string, bool) {},
			},
			tunnelPumpOptions{},
		)
	}()

	const request = "client-hello"
	const response = "server-reply"
	upstreamDone := make(chan error, 1)
	go func() {
		defer close(upstreamDone)
		buf := make([]byte, len(request))
		if _, err := io.ReadFull(upstreamPeer, buf); err != nil {
			upstreamDone <- err
			return
		}
		if string(buf) != request {
			upstreamDone <- io.ErrUnexpectedEOF
			return
		}
		if _, err := upstreamPeer.Write([]byte(response)); err != nil {
			upstreamDone <- err
			return
		}
		_, _ = io.Copy(io.Discard, upstreamPeer)
		upstreamDone <- nil
	}()

	if _, err := clientTCP.Write([]byte(request)); err != nil {
		t.Fatalf("write client request: %v", err)
	}

	respBuf := make([]byte, len(response))
	if _, err := io.ReadFull(clientTCP, respBuf); err != nil {
		t.Fatalf("read client response: %v", err)
	}
	if string(respBuf) != response {
		t.Fatalf("response: got %q, want %q", string(respBuf), response)
	}

	if err := clientTCP.SetLinger(0); err != nil {
		t.Fatalf("set linger: %v", err)
	}
	if err := clientTCP.Close(); err != nil {
		t.Fatalf("close client with reset: %v", err)
	}

	select {
	case result := <-resultCh:
		if !result.netOK {
			t.Fatalf("netOK: got false, want true (stage=%q err=%v)", result.upstreamStage, result.upstreamErr)
		}
		if result.proxyErr != nil {
			t.Fatalf("proxyErr: got %+v, want nil", result.proxyErr)
		}
		if result.upstreamStage != "" {
			t.Fatalf("upstreamStage: got %q, want empty", result.upstreamStage)
		}
		if result.ingressBytes != int64(len(response)) {
			t.Fatalf("ingressBytes: got %d, want %d", result.ingressBytes, len(response))
		}
		if result.egressBytes != int64(len(request)) {
			t.Fatalf("egressBytes: got %d, want %d", result.egressBytes, len(request))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected tunnel relay result")
	}

	select {
	case err := <-upstreamDone:
		if err != nil {
			t.Fatalf("upstream side failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected upstream side to finish")
	}
}

func TestPumpPreparedTunnelReader_ClosesIdleTunnel(t *testing.T) {
	clientConn, clientPeer := net.Pipe()
	upstreamConn, upstreamPeer := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()

	resultCh := make(chan tunnelRelayResult, 1)
	go func() {
		resultCh <- pumpPreparedTunnelReader(clientConn, clientConn, &preparedTunnel{
			upstreamConn: upstreamConn,
			recordResult: func(bool, string, bool) {},
		}, tunnelPumpOptions{idleTimeout: 20 * time.Millisecond, maxLifetime: time.Second})
	}()

	select {
	case result := <-resultCh:
		if result.upstreamStage != "connect_idle_timeout" {
			t.Fatalf("upstream stage: got %q, want connect_idle_timeout", result.upstreamStage)
		}
	case <-time.After(time.Second):
		t.Fatal("idle tunnel was not closed")
	}
}

func TestPumpPreparedTunnelReader_TrafficResetsIdleTimeout(t *testing.T) {
	clientConn, clientPeer := net.Pipe()
	upstreamConn, upstreamPeer := net.Pipe()
	defer clientPeer.Close()
	defer upstreamPeer.Close()

	resultCh := make(chan tunnelRelayResult, 1)
	go func() {
		resultCh <- pumpPreparedTunnelReader(clientConn, clientConn, &preparedTunnel{
			upstreamConn: upstreamConn,
			recordResult: func(bool, string, bool) {},
		}, tunnelPumpOptions{idleTimeout: 120 * time.Millisecond, maxLifetime: 150 * time.Millisecond})
	}()

	for i := 0; i < 3; i++ {
		go func() {
			_, _ = clientPeer.Write([]byte("x"))
		}()
		buf := make([]byte, 1)
		if _, err := io.ReadFull(upstreamPeer, buf); err != nil {
			t.Fatalf("read forwarded traffic: %v", err)
		}
		time.Sleep(30 * time.Millisecond)
	}

	select {
	case result := <-resultCh:
		if result.upstreamStage != "connect_max_lifetime" {
			t.Fatalf("upstream stage: got %q, want connect_max_lifetime", result.upstreamStage)
		}
	case <-time.After(time.Second):
		t.Fatal("max lifetime did not close tunnel")
	}
}

func TestTunnelNeutralFeedbackKeepsRawResult(t *testing.T) {
	for _, tc := range []struct {
		stage        string
		in, out      int64
		ok           bool
		wantFeedback int
		wantOutcome  string
	}{
		{"connect_idle_timeout", 5, 6, false, 0, "policy_close"},
		{"connect_max_lifetime", 5, 6, false, 0, "policy_close"},
		{"connect_no_ingress_traffic", 0, 6, false, 0, "no_reply"},
		{"connect_no_egress_traffic", 6, 0, false, 0, "one_way"},
		{"connect_zero_traffic", 0, 0, false, 0, "zero_traffic"},
		{"connect_upstream_to_client_copy", 5, 6, false, -1, "other"},
		{"", 5, 6, true, 1, "bidirectional"},
		{"", 5, 0, true, 0, "one_way"},
	} {
		l := newRequestLifecycleFromMetadata(NoOpEventEmitter{}, "", "CONNECT", ProxyTypeForward, true)
		var feedback int
		observed := false
		session := &preparedTunnel{observeResult: func(ok, noReply bool) {
			observed = true
			if ok != (tc.ok && tc.in > 0 && tc.out > 0) || noReply != (tc.out > 0 && tc.in == 0) {
				t.Fatal("incorrect shadow evidence")
			}
		}, recordResult: func(ok bool, kind string, strong bool) {
			if ok {
				feedback++
			} else if strong {
				feedback--
			} else {
				t.Fatal("unexpected health feedback")
			}
		}}
		relay := tunnelRelayResult{netOK: tc.ok, upstreamStage: tc.stage, ingressBytes: tc.in, egressBytes: tc.out}
		if !tc.ok {
			relay.proxyErr = ErrUpstreamRequestFailed
			relay.upstreamErr = io.ErrUnexpectedEOF
		}
		l.finishTunnel(session, relay)
		l.finish()
		if !observed || l.log.NetOK != tc.ok || l.log.UpstreamStage != tc.stage || feedback != tc.wantFeedback || l.finished.TunnelOutcome != tc.wantOutcome {
			t.Fatalf("%+v: feedback=%d outcome=%q", tc, feedback, l.finished.TunnelOutcome)
		}
	}
}

type clientWriteErrorConn struct{ net.Conn }

func (*clientWriteErrorConn) Write([]byte) (int, error) { return 0, errors.New("client write error") }

func TestTunnelClientWriteFailureDoesNotBlameUpstream(t *testing.T) {
	client, peer := net.Pipe()
	defer peer.Close()
	server, source := net.Pipe()
	defer source.Close()
	session := &preparedTunnel{upstreamConn: server, observeResult: func(bool, bool) { t.Fatal("client write changed shadow evidence") }, recordResult: func(bool, string, bool) { t.Fatal("client write changed upstream health") }}
	go func() { _, _ = source.Write([]byte("data")) }()
	relay := pumpPreparedTunnelReader(&clientWriteErrorConn{client}, client, session, tunnelPumpOptions{requireBidirectionalTraffic: true, idleTimeout: time.Second})
	l := newRequestLifecycleFromMetadata(NoOpEventEmitter{}, "", "CONNECT", ProxyTypeForward, true)
	l.finishTunnel(session, relay)
	if l.finished.TunnelOutcome != "client_close" || l.log.NetOK || l.log.UpstreamStage != "connect_upstream_to_client_copy" {
		t.Fatalf("client error misattributed: %+v", relay)
	}
}

func TestIdleClosePreservesCauseWithoutTraffic(t *testing.T) {
	client, c := net.Pipe()
	defer c.Close()
	up, u := net.Pipe()
	defer u.Close()
	got := pumpPreparedTunnelReader(client, client, &preparedTunnel{upstreamConn: up}, tunnelPumpOptions{idleTimeout: 30 * time.Millisecond, maxLifetime: time.Second, requireBidirectionalTraffic: true})
	if got.upstreamStage != "connect_idle_timeout" {
		t.Fatalf("lost timeout: %s", got.upstreamStage)
	}
}
