package proxy

import (
	"net/http/httptrace"
	"sync/atomic"
)

// upstreamRequestTrace captures request-progress milestones reported by
// net/http transport so request-log egress bytes can be committed only when
// the request has actually been written to upstream.
type upstreamRequestTrace struct {
	dialStarted  atomic.Bool
	gotConn      atomic.Bool // Admitted to write, including any partial write.
	wroteRequest atomic.Bool
}

func newUpstreamRequestTrace() *upstreamRequestTrace {
	return &upstreamRequestTrace{}
}

func (t *upstreamRequestTrace) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) {
			t.gotConn.Store(true)
		},
		WroteRequest: t.onWrite,
	}
}

func (t *upstreamRequestTrace) onWrite(info httptrace.WroteRequestInfo) {
	if info.Err == nil {
		t.wroteRequest.Store(true)
	}
}

func (t *upstreamRequestTrace) attempted() bool {
	return t.dialStarted.Load() || t.gotConn.Load()
}

func (t *upstreamRequestTrace) shouldCommitEgress() bool {
	return t.gotConn.Load() && t.wroteRequest.Load()
}
