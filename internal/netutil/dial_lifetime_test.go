package netutil

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

func TestHTTPGetViaOutboundKeepsEstablishedLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		defer peer.Close()
		defer client.Close()
		contexts := make(chan context.Context, 1)
		ob := &lazyHTTPOutbound{dial: func(ctx context.Context, _ string, _ M.Socksaddr) (net.Conn, error) {
			contexts <- ctx
			context.AfterFunc(ctx, func() { _ = client.Close() })
			return client, nil
		}}
		go func() {
			defer peer.Close()
			req, err := http.ReadRequest(bufio.NewReader(peer))
			if err != nil {
				t.Error(err)
				return
			}
			_ = req.Body.Close()
			// The request has crossed the established stream. Only the response is late.
			time.Sleep(80 * time.Millisecond)
			if _, err := io.WriteString(peer, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"); err != nil {
				t.Error(err)
			}
		}()
		deadline := time.Now().Add(30 * time.Millisecond)
		ctx := WithDialDeadline(context.Background(), deadline)
		body, _, err := HTTPGetViaOutbound(ctx, ob, "http://example.test/", OutboundHTTPOptions{})
		if err != nil || string(body) != "ok" || !time.Now().After(deadline) {
			t.Fatalf("expected response after setup deadline: body=%q err=%v", body, err)
		}
		lifetime := <-contexts
		if _, ok := lifetime.Deadline(); ok {
			t.Fatal("outbound stream retained the setup deadline")
		}
		synctest.Wait()
		if lifetime.Err() != context.Canceled {
			t.Fatal("HTTP connection close did not release lifetime context")
		}
	})
}
