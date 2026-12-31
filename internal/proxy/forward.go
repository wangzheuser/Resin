package proxy

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/config"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/routing"
)

// ForwardProxyConfig holds dependencies for the forward proxy.
type ForwardProxyConfig struct {
	ProxyToken         string
	AuthVersion        string
	FixedPlatformName  string
	FixedAccount       string
	Router             *routing.Router
	Pool               outbound.PoolAccessor
	Health             HealthRecorder
	Events             EventEmitter
	MetricsSink        MetricsEventSink
	OutboundTransport  OutboundTransportConfig
	TransportPool      *OutboundTransportPool
	ProxyBypassRules   []string
	ConnectIdleTimeout time.Duration
	ConnectMaxLifetime time.Duration
}

// ForwardProxy implements an HTTP forward proxy with Proxy-Authorization
// authentication, HTTP request forwarding, and CONNECT tunneling.
type ForwardProxy struct {
	token             string
	authVersion       config.AuthVersion
	fixedPlatformName string
	fixedAccount      string
	router            *routing.Router
	pool              outbound.PoolAccessor
	health            HealthRecorder
	events            EventEmitter
	metricsSink       MetricsEventSink
	transportConfig   OutboundTransportConfig
	transportPool     *OutboundTransportPool
	tunnelOpts        tunnelPumpOptions
	transportPoolOnce sync.Once
	directTransport   *http.Transport
	directOnce        sync.Once
	bypass            *TargetBypassMatcher
}

// NewForwardProxy creates a new forward proxy handler.
func NewForwardProxy(cfg ForwardProxyConfig) *ForwardProxy {
	ev := cfg.Events
	if ev == nil {
		ev = NoOpEventEmitter{}
	}
	transportCfg := normalizeOutboundTransportConfig(cfg.OutboundTransport)
	transportPool := cfg.TransportPool
	if transportPool == nil {
		transportPool = NewOutboundTransportPool(transportCfg)
	}
	authVersion := config.NormalizeAuthVersion(cfg.AuthVersion)
	if authVersion == "" {
		authVersion = config.AuthVersionLegacyV0
	}
	return &ForwardProxy{
		token:             cfg.ProxyToken,
		authVersion:       authVersion,
		fixedPlatformName: cfg.FixedPlatformName,
		fixedAccount:      cfg.FixedAccount,
		router:            cfg.Router,
		pool:              cfg.Pool,
		health:            cfg.Health,
		events:            ev,
		metricsSink:       cfg.MetricsSink,
		transportConfig:   transportCfg,
		transportPool:     transportPool,
		tunnelOpts: normalizeTunnelPumpOptions(tunnelPumpOptions{
			idleTimeout: cfg.ConnectIdleTimeout,
			maxLifetime: cfg.ConnectMaxLifetime,
		}),
		bypass: NewTargetBypassMatcher(cfg.ProxyBypassRules),
	}
}

func (p *ForwardProxy) outboundHTTPTransport(routed routedOutbound) *http.Transport {
	p.transportPoolOnce.Do(func() {
		if p.transportPool == nil {
			p.transportPool = NewOutboundTransportPool(p.transportConfig)
		}
	})
	return p.transportPool.get(routed.Route, routed.Outbound, p.metricsSink)
}

func (p *ForwardProxy) directHTTPTransport() *http.Transport {
	p.directOnce.Do(func() {
		p.directTransport = newDirectHTTPTransport(p.transportConfig, p.metricsSink)
	})
	return p.directTransport
}

func (p *ForwardProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		p.handleCONNECT(w, r)
	} else {
		p.handleHTTP(w, r)
	}
}

func (p *ForwardProxy) effectiveAuthVersion() config.AuthVersion {
	if p == nil {
		return config.AuthVersionLegacyV0
	}
	if p.authVersion == config.AuthVersionV1 {
		return config.AuthVersionV1
	}
	return config.AuthVersionLegacyV0
}

// authenticate parses Proxy-Authorization and returns (platformName, account, error).
func (p *ForwardProxy) authenticate(r *http.Request) (string, string, *ProxyError) {
	if p.fixedPlatformName != "" || p.fixedAccount != "" {
		return p.fixedPlatformName, p.fixedAccount, nil
	}
	if p.effectiveAuthVersion() == config.AuthVersionV1 {
		return p.authenticateV1(r)
	}
	return p.authenticateLegacy(r)
}

func (p *ForwardProxy) authenticateLegacy(r *http.Request) (string, string, *ProxyError) {
	auth := r.Header.Get("Proxy-Authorization")

	// Empty configured proxy token means auth is intentionally disabled.
	// In this mode, Proxy-Authorization is optional; when present and parseable,
	// we still extract Platform:Account identity.
	// Accepted credential formats in Basic payload:
	// 1) "platform:account" (two fields)
	// 2) "token:platform:account" (legacy three-field shape)
	if p.token == "" {
		platName, account, ok := parseProxyAuthorizationIdentityWhenAuthDisabledLegacy(auth)
		if !ok {
			return "", "", nil
		}
		return platName, account, nil
	}

	user, pass, ok := parseProxyAuthorizationLegacy(auth)
	if !ok {
		return "", "", ErrAuthRequired
	}
	if user != p.token {
		return "", "", ErrAuthFailed
	}

	platName, account := parseLegacyPlatformAccountIdentity(pass)
	return platName, account, nil
}

// parseProxyAuthorizationLegacy parses legacy Basic payload:
// "PROXY_TOKEN:Platform:Account".
//
// This parser is intentionally legacy-only and must not be reused by V1 code.
func parseProxyAuthorizationLegacy(auth string) (user string, pass string, ok bool) {
	credential, ok := parseProxyAuthorizationCredentialLegacy(auth)
	if !ok {
		return "", "", false
	}

	// Legacy format: user:pass where user=PROXY_TOKEN, pass=Platform:Account.
	// Split on first ":" to get user and pass.
	colonIdx := strings.IndexByte(credential, ':')
	if colonIdx < 0 {
		return "", "", false
	}
	user = credential[:colonIdx]
	pass = credential[colonIdx+1:]
	return user, pass, true
}

func (p *ForwardProxy) authenticateV1(r *http.Request) (string, string, *ProxyError) {
	auth := r.Header.Get("Proxy-Authorization")
	if p.token == "" {
		credential, ok := parseProxyAuthorizationCredentialV1(auth)
		if !ok {
			return "", "", nil
		}
		platName, account := parseForwardCredentialV1WhenAuthDisabled(credential)
		return platName, account, nil
	}

	credential, ok := parseProxyAuthorizationCredentialV1(auth)
	if !ok {
		return "", "", ErrAuthRequired
	}
	token, platName, account := parseForwardCredentialV1(credential)
	if token != p.token {
		return "", "", ErrAuthFailed
	}
	return platName, account, nil
}

func parseProxyAuthorizationIdentityWhenAuthDisabledLegacy(auth string) (platName string, account string, ok bool) {
	credential, ok := parseProxyAuthorizationCredentialLegacy(auth)
	if !ok {
		return "", "", false
	}
	platName, account = parseLegacyAuthDisabledIdentityCredential(credential)
	return platName, account, true
}

// parseProxyAuthorizationCredentialLegacy decodes Basic credential for
// LEGACY_V0 forward-auth flows.
//
// This function intentionally duplicates V1 decoding logic so legacy and V1
// parsing paths remain structurally isolated for future legacy removal.
func parseProxyAuthorizationCredentialLegacy(auth string) (string, bool) {
	if auth == "" {
		return "", false
	}

	// Expect "<scheme> <base64>"; scheme is case-insensitive per RFC.
	authFields := strings.Fields(auth)
	if len(authFields) != 2 || !strings.EqualFold(authFields[0], "Basic") {
		return "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(authFields[1])
	if err != nil {
		return "", false
	}
	return string(decoded), true
}

// parseProxyAuthorizationCredentialV1 decodes Basic credential for V1
// forward-auth flows.
//
// This function intentionally duplicates legacy decoding logic so V1 remains
// independent from LEGACY_V0 parser implementation.
func parseProxyAuthorizationCredentialV1(auth string) (string, bool) {
	if auth == "" {
		return "", false
	}

	// Expect "<scheme> <base64>"; scheme is case-insensitive per RFC.
	authFields := strings.Fields(auth)
	if len(authFields) != 2 || !strings.EqualFold(authFields[0], "Basic") {
		return "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(authFields[1])
	if err != nil {
		return "", false
	}
	return string(decoded), true
}

// hop-by-hop headers that must not be forwarded to the next hop.
var hopByHopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"TE",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// stripHopByHopHeaders removes hop-by-hop headers from a header map,
// including any headers listed in the Connection header.
func stripHopByHopHeaders(header http.Header) {
	if header == nil {
		return
	}
	// Remove custom headers listed in Connection.
	for _, connHeaders := range header.Values("Connection") {
		for _, h := range strings.Split(connHeaders, ",") {
			if h = strings.TrimSpace(h); h != "" {
				header.Del(h)
			}
		}
	}
	for _, h := range hopByHopHeaders {
		header.Del(h)
	}
}

// copyEndToEndHeaders copies only end-to-end headers from src to dst and
// returns the canonical wire-format header length after filtering.
func copyEndToEndHeaders(dst, src http.Header) int64 {
	if dst == nil || src == nil {
		return 0
	}
	headers := src.Clone()
	stripHopByHopHeaders(headers)
	totalLen := headerWireLen(headers)
	for k, vv := range headers {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
	return totalLen
}

// prepareForwardOutboundRequest clones an inbound forward-proxy request into a
// client request suitable for http.Transport.RoundTrip.
func prepareForwardOutboundRequest(in *http.Request) *http.Request {
	req := in.Clone(in.Context())
	req.RequestURI = ""
	// Do not propagate client-side close semantics to upstream transport reuse.
	req.Close = false
	stripHopByHopHeaders(req.Header)
	return req
}

const forwardRetryAttemptBudget = 8 * time.Second

func forwardRequestReplaySafe(r *http.Request) bool {
	if r == nil {
		return false
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace:
		return r.Body == nil || r.Body == http.NoBody
	default:
		return false
	}
}

// canRetryForwardRequest reports whether the request can be sent to another
// node without replaying a request body or a request that may have reached the
// upstream. The proxy's high-cardinality callers primarily issue GET requests;
// keeping this list explicit prevents accidental replay of writes.
func canRetryForwardRequest(r *http.Request, trace *upstreamRequestTrace) bool {
	// Once admitted, a failed write may already have sent a prefix.
	if r == nil || trace == nil || trace.gotConn.Load() {
		return false
	}
	return forwardRequestReplaySafe(r)
}

func (p *ForwardProxy) handleHTTP(w http.ResponseWriter, r *http.Request) {
	decisionID := dialDecisionID.Add(1)
	platName, account, authErr := p.authenticate(r)
	if authErr != nil {
		writeProxyError(w, authErr)
		return
	}

	lifecycle := newRequestLifecycle(p.events, r, ProxyTypeForward, false)
	lifecycle.setTarget(r.Host, r.URL.String())
	defer lifecycle.finish()
	lifecycle.setAccount(account)

	var route, initialRoute routing.RouteResult
	var upstream routedHTTPTransport
	defer func() { upstream.release() }()
	var hasRoute bool
	var transport http.RoundTripper
	if p.bypass != nil && p.bypass.ShouldBypass(r.Host) {
		if p.router.RequiresClassifiedEgress(platName) {
			lifecycle.setProxyError(ErrEgressBypassConflict)
			lifecycle.setHTTPStatus(ErrEgressBypassConflict.HTTPCode)
			writeProxyError(w, ErrEgressBypassConflict)
			return
		}
		transport = p.directHTTPTransport()
	} else {
		routed, routeErr := resolveRoutedOutbound(p.router, p.pool, platName, account, r.Host)
		if routeErr != nil {
			lifecycle.setProxyError(routeErr)
			lifecycle.setHTTPStatus(routeErr.HTTPCode)
			writeProxyError(w, routeErr)
			return
		}
		upstream = routedHTTPTransport{routedOutbound: routed, router: p.router, pool: p.pool,
			platform: platName, account: account, target: r.Host, transport: p.outboundHTTPTransport}
		hasRoute = true
		transport = &upstream
	}
	var resp *http.Response
	var err error
	var upstreamTrace *upstreamRequestTrace
	excludedEgressIPs := make(map[netip.Addr]struct{}, 1)
	for attempt := 0; attempt < 2; attempt++ {
		attemptCtx := r.Context()
		if hasRoute && forwardRequestReplaySafe(r) {
			// Bound only connection setup. The request context remains intact so
			// a successful slow response or long-lived body is not truncated.
			deadline := time.Now().Add(forwardRetryAttemptBudget)
			if requested, ok := attemptCtx.Deadline(); ok && requested.Before(deadline) {
				deadline = requested
			}
			attemptCtx = netutil.WithDialDeadline(attemptCtx, deadline)
		}
		upstreamTrace = newUpstreamRequestTrace()
		upstream.trace = upstreamTrace
		outReq := prepareForwardOutboundRequest(r).WithContext(attemptCtx)
		if !hasRoute {
			outReq = outReq.WithContext(httptrace.WithClientTrace(outReq.Context(), upstreamTrace.clientTrace()))
		}
		pendingEgressHeaderBytes := headerWireLen(outReq.Header)
		var egressBodyCounter *countingReadCloser
		if outReq.Body != nil && outReq.Body != http.NoBody {
			egressBodyCounter = newCountingReadCloser(outReq.Body)
			outReq.Body = egressBodyCounter
		}

		resp, err = transport.RoundTrip(outReq)
		if hasRoute {
			route = upstream.Route
			lifecycle.setRouteResult(route)
			if attempt == 0 {
				initialRoute = route
			}
		}
		// A queued request can expire without acquiring a connection.
		attempted := upstreamTrace.attempted()
		if hasRoute && attempted && p.health != nil {
			go p.health.RecordLatency(route.NodeHash, netutil.ExtractDomain(r.Host), nil)
		}
		if upstreamTrace.shouldCommitEgress() {
			lifecycle.addEgressBytes(pendingEgressHeaderBytes)
			if egressBodyCounter != nil {
				lifecycle.addEgressBytes(egressBodyCounter.Total())
			}
		}
		if err == nil {
			if attempt > 0 {
				succeeded := true
				p.router.RecordRouteFailover(&succeeded)
				logRouteFailover("success", initialRoute, route, r.Host, "", decisionID)
			}
			break
		}

		err = requestFailure(r.Context(), err)
		proxyErr := classifyUpstreamError(err)
		if proxyErr == nil {
			if attempt > 0 {
				p.router.RecordFailoverCanceled()
			}
			lifecycle.markCanceled()
			return
		}
		if hasRoute && attempted && !localTransportFailure(err) {
			recordPassiveResultAsync(p.health, route, false)
			if status, ok := extractHTTPStatusCode(err); ok {
				p.router.RecordHandshakeStatus(route, status)
			}
			detail := summarizeUpstreamError(err)
			if shouldRecordTargetEgressFailure(detail) {
				opened := p.router.RecordTargetEgressFailure(
					route,
					r.Host,
					detail.Kind,
				)
				if opened && account != "" {
					p.router.DeleteLeaseIfMatch(route.PlatformID, account, route.NodeHash, route.EgressIP)
				}
			}
		}
		if attempt == 0 && hasRoute && attempted && r.Context().Err() == nil && !netutil.IsLocalResourceExhausted(err) && canRetryForwardRequest(r, upstreamTrace) {
			excludedEgressIPs[route.EgressIP] = struct{}{}
			p.router.RecordRouteFailover(nil)
			logRouteFailover("retry", initialRoute, routing.RouteResult{}, r.Host, summarizeUpstreamError(err).Kind, decisionID)
			upstream.release()
			upstream.excluded = excludedEgressIPs
			if upstream.reselect() {
				continue
			}
			failed := false
			p.router.RecordRouteFailover(&failed)
			logRouteFailover("failed", initialRoute, routing.RouteResult{}, r.Host, "route_unavailable", decisionID)
		}
		if attempt > 0 {
			failed := false
			p.router.RecordRouteFailover(&failed)
			logRouteFailover("failed", initialRoute, route, r.Host, summarizeUpstreamError(err).Kind, decisionID)
		}
		lifecycle.setProxyError(proxyErr)
		lifecycle.setUpstreamError("forward_roundtrip", err)
		lifecycle.setHTTPStatus(proxyErr.HTTPCode)
		writeProxyError(w, proxyErr)
		return
	}
	defer resp.Body.Close()

	lifecycle.setHTTPStatus(resp.StatusCode)
	lifecycle.setNetOK(true)

	// Copy end-to-end response headers and body.
	lifecycle.addIngressBytes(copyEndToEndHeaders(w.Header(), resp.Header))
	w.WriteHeader(resp.StatusCode)
	copiedBytes, copyErr := io.Copy(w, resp.Body)
	lifecycle.addIngressBytes(copiedBytes)
	if copyErr != nil {
		if shouldRecordForwardCopyFailure(r, copyErr) {
			lifecycle.setProxyError(ErrUpstreamRequestFailed)
			lifecycle.setUpstreamError("forward_upstream_to_client_copy", copyErr)
			lifecycle.setNetOK(false)
			if hasRoute {
				recordPassiveResultAsync(p.health, route, false)
				if copiedBytes == 0 {
					detail := summarizeUpstreamError(copyErr)
					opened := p.router.RecordTargetEgressFailure(
						route,
						r.Host,
						detail.Kind,
					)
					if opened && account != "" {
						p.router.DeleteLeaseIfMatch(route.PlatformID, account, route.NodeHash, route.EgressIP)
					}
				}
			}
		}
		return
	}

	// Full body transfer succeeded — count as network success even for 5xx HTTP.
	if hasRoute {
		recordPassiveResultAsync(p.health, route, true)
		p.router.RecordTargetEgressSuccess(route, r.Host)
	}
}

func (p *ForwardProxy) handleCONNECT(w http.ResponseWriter, r *http.Request) {
	target := r.Host
	platName, account, authErr := p.authenticate(r)
	if authErr != nil {
		writeProxyError(w, authErr)
		return
	}

	lifecycle := newRequestLifecycle(p.events, r, ProxyTypeForward, true)
	lifecycle.setTarget(target, "")
	defer lifecycle.finish()
	lifecycle.setAccount(account)

	lifecycle.finished.ConnectTimings = new(ConnectTimings)
	var observation routing.ConnectObservation
	prepare := prepareConnectTunnel(
		r.Context(),
		tunnelDeps{
			timings: lifecycle.finished.ConnectTimings,
			onRoute: func(route routing.RouteResult) {
				observation = p.router.BeginConnectObservation(route, target, lifecycle.startedAt)
			},
			router:      p.router,
			pool:        p.pool,
			health:      p.health,
			metricsSink: p.metricsSink,
			bypass:      p.bypass,
		},
		platName,
		account,
		target,
	)
	if lifecycle.finished.ConnectTimings[PhaseRoute].Observed {
		lifecycle.finished.ConnectTargetHash = routing.RouteLogHash(netutil.ExtractDomain(strings.ToLower(target)))
		lifecycle.finished.ConnectPrepared = prepare.session != nil
		lifecycle.finished.ConnectFailover = prepare.failover
	}
	if prepare.route.PlatformID != "" {
		lifecycle.setRouteResult(prepare.route)
		defer func() {
			if prepare.canceled || lifecycle.finished.TunnelOutcome == "client_close" {
				return
			}
			entry := &lifecycle.log
			both := entry.IngressBytes > 0 && entry.EgressBytes > 0
			noReply := entry.HTTPStatus == http.StatusOK && entry.UpstreamStage == "connect_no_ingress_traffic" && entry.EgressBytes > 0 && entry.IngressBytes == 0
			observation.Finish(entry.NetOK, both, noReply)
		}()
	}
	if prepare.session == nil {
		if prepare.proxyErr != nil {
			lifecycle.setProxyError(prepare.proxyErr)
			if prepare.upstreamStage != "" {
				lifecycle.setUpstreamError(prepare.upstreamStage, prepare.upstreamErr)
			}
			lifecycle.setHTTPStatus(prepare.proxyErr.HTTPCode)
			writeProxyError(w, prepare.proxyErr)
		} else if prepare.canceled {
			lifecycle.markCanceled()
		}
		return
	}

	defer prepare.session.use.Release()
	// Hijack the client connection.
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		prepare.session.upstreamConn.Close()
		lifecycle.setProxyError(ErrUpstreamRequestFailed)
		lifecycle.setUpstreamError("connect_hijack", errors.New("response writer does not support hijacking"))
		lifecycle.setHTTPStatus(ErrUpstreamRequestFailed.HTTPCode)
		writeProxyError(w, ErrUpstreamRequestFailed)
		return
	}

	clientConn, clientBuf, err := hijacker.Hijack()
	if err != nil {
		prepare.session.upstreamConn.Close()
		lifecycle.setProxyError(ErrUpstreamRequestFailed)
		lifecycle.setUpstreamError("connect_hijack", err)
		return
	}

	// Write the raw CONNECT success line with proper reason phrase.
	writeStart := time.Now()
	if _, err := clientBuf.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		prepare.session.upstreamConn.Close()
		clientConn.Close()
		lifecycle.setProxyError(ErrUpstreamRequestFailed)
		lifecycle.finished.TunnelOutcome = "client_close"
		lifecycle.setUpstreamError("connect_client_response_write", err)
		lifecycle.setNetOK(false)
		return
	}
	if err := clientBuf.Flush(); err != nil {
		prepare.session.upstreamConn.Close()
		clientConn.Close()
		lifecycle.setProxyError(ErrUpstreamRequestFailed)
		lifecycle.finished.TunnelOutcome = "client_close"
		lifecycle.setUpstreamError("connect_client_response_flush", err)
		lifecycle.setNetOK(false)
		return
	}
	lifecycle.finished.ConnectTimings[PhaseWrite200].add(time.Since(writeStart))
	lifecycle.setHTTPStatus(http.StatusOK)
	relay := pumpPreparedTunnel(clientConn, clientBuf.Reader, prepare.session, tunnelPumpOptions{
		stop:                        r.Context().Done(),
		requireBidirectionalTraffic: true,
		idleTimeout:                 p.tunnelOpts.idleTimeout,
		maxLifetime:                 p.tunnelOpts.maxLifetime,
	})
	lifecycle.finishTunnel(prepare.session, relay)
}

// shouldRecordForwardCopyFailure decides whether an HTTP response body copy
// error should be treated as an upstream/node failure.
func shouldRecordForwardCopyFailure(r *http.Request, copyErr error) bool {
	if copyErr == nil {
		return false
	}
	// Client-side cancellation while streaming should not penalise node health.
	if r != nil && errors.Is(r.Context().Err(), context.Canceled) {
		return false
	}
	return classifyUpstreamError(copyErr) != nil
}
