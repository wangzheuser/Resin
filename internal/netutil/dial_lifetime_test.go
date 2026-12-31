package netutil

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type lifetimeHTTPOutbound struct {
	adapter.Outbound
	contexts chan context.Context
}

func (o *lifetimeHTTPOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, network, destination.String())
	if err != nil {
		return nil, err
	}
	o.contexts <- ctx
	context.AfterFunc(ctx, func() { _ = conn.Close() })
	return conn, nil
}

func TestHTTPGetViaOutboundKeepsEstablishedLifetime(t *testing.T) {
	deadline := time.Now().Add(300 * time.Millisecond)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(time.Until(deadline) + 50*time.Millisecond)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()
	ob := &lifetimeHTTPOutbound{contexts: make(chan context.Context, 1)}
	ctx := WithDialDeadline(context.Background(), deadline)
	body, _, err := HTTPGetViaOutbound(ctx, ob, srv.URL, OutboundHTTPOptions{})
	if err != nil || string(body) != "ok" {
		t.Fatalf("established HTTP stream was canceled by setup: body=%q err=%v", body, err)
	}
	lifetime := <-ob.contexts
	if _, ok := lifetime.Deadline(); ok {
		t.Fatal("outbound stream retained the setup deadline")
	}
	select {
	case <-lifetime.Done():
	case <-time.After(time.Second):
		t.Fatal("HTTP connection close did not release lifetime context")
	}
}
