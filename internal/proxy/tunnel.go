package proxy

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/sagernet/sing/common"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var dialDecisionID atomic.Uint64

type tunnelDeps struct {
	timings     *ConnectTimings
	onRoute     func(routing.RouteResult)
	router      *routing.Router
	pool        outbound.PoolAccessor
	health      HealthRecorder
	metricsSink MetricsEventSink
	bypass      *TargetBypassMatcher
}

type preparedTunnel struct {
	observeResult func(bool, bool)
	use           *routing.RouteUse
	upstreamConn  net.Conn
	recordResult  func(bool, string, bool)
}

type tunnelPrepareResult struct {
	route         routing.RouteResult
	session       *preparedTunnel
	proxyErr      *ProxyError
	upstreamStage string
	upstreamErr   error
	canceled      bool
	failover      bool
}

type tunnelRelayResult struct {
	clientFault                bool
	firstUpload, firstDownload PhaseTiming
	ingressBytes               int64
	egressBytes                int64
	netOK                      bool
	proxyErr                   *ProxyError
	upstreamStage              string
	upstreamErr                error
}

type tunnelPumpOptions struct {
	stop                        <-chan struct{}
	requireBidirectionalTraffic bool
	idleTimeout                 time.Duration
	maxLifetime                 time.Duration
}

// The CONNECT setup deadline remains 15 seconds overall (ApplyDialDeadline),
// but a failed first route gets a bounded share so the second route can still
// be tried before the request expires.
const connectAttemptBudget = 7500 * time.Millisecond

const (
	defaultTunnelIdleTimeout = time.Minute
	defaultTunnelMaxLifetime = 30 * time.Minute
)

func normalizeTunnelPumpOptions(opts tunnelPumpOptions) tunnelPumpOptions {
	if opts.idleTimeout <= 0 {
		opts.idleTimeout = defaultTunnelIdleTimeout
	}
	if opts.maxLifetime <= 0 {
		opts.maxLifetime = defaultTunnelMaxLifetime
	}
	return opts
}

type tunnelActivityConn struct {
	firstRead, firstWrite time.Time
	writeFailed           bool
	net.Conn
	lastActivity *atomic.Int64
}

func newTunnelActivityConn(conn net.Conn, activity *atomic.Int64) *tunnelActivityConn {
	c := &tunnelActivityConn{Conn: conn, lastActivity: activity}
	return c
}

func (c *tunnelActivityConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		now := time.Now()
		if c.firstRead.IsZero() {
			c.firstRead = now
		}
		c.lastActivity.Store(now.UnixNano())
	}
	return n, err
}

func (c *tunnelActivityConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err != nil || n < len(p) {
		c.writeFailed = true
	}
	if n > 0 {
		now := time.Now()
		if c.firstWrite.IsZero() {
			c.firstWrite = now
		}
		c.lastActivity.Store(now.UnixNano())
	}
	return n, err
}

func (c *tunnelActivityConn) CloseWrite() error {
	return closeWriteErr(c.Conn)
}

func (c *tunnelActivityConn) CloseRead() error {
	return closeReadErr(c.Conn)
}

type tunnelActivityReader struct {
	readFailed bool
	io.Reader
	lastActivity *atomic.Int64
}

func (r *tunnelActivityReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && !isBenignTunnelCopyError(err) {
		r.readFailed = true
	}
	if n > 0 {
		r.lastActivity.Store(time.Now().UnixNano())
	}
	return n, err
}

func prepareConnectTunnel(
	ctx context.Context,
	deps tunnelDeps,
	platformName string,
	account string,
	target string,
) (result tunnelPrepareResult) {
	decisionID := dialDecisionID.Add(1)
	ctx, cancel := netutil.ApplyDialDeadline(ctx)
	defer cancel()
	if deps.bypass != nil && deps.bypass.ShouldBypass(target) {
		if deps.router.RequiresClassifiedEgress(platformName) {
			return tunnelPrepareResult{proxyErr: ErrEgressBypassConflict}
		}
		return prepareDirectConnectTunnel(ctx, deps, target)
	}

	excludedEgressIPs := make(map[netip.Addr]struct{}, 1)
	var initialRoute routing.RouteResult
	var initialProxyErr *ProxyError
	var initialUpstreamErr error
	var routed routedOutbound
	reselected := false
	var firstDeadline time.Time
	for attempt := 0; attempt < 2; {
		start := time.Now()
		var routeErr *ProxyError
		routed, routeErr = resolveRoutedOutboundExcluding(deps.router, deps.pool, platformName, account, target, excludedEgressIPs)
		if deps.timings != nil {
			deps.timings[PhaseRoute].add(time.Since(start))
		}
		if routeErr != nil {
			logDialDecision(decisionID, attempt, routed.Route, "route", "route_unavailable", false, -1)
			if attempt > 0 {
				failed := false
				deps.router.RecordRouteFailover(&failed)
				logRouteFailover("failed", initialRoute, routing.RouteResult{}, target, "route_unavailable", decisionID)
				return tunnelPrepareResult{
					route:         initialRoute,
					proxyErr:      initialProxyErr,
					upstreamStage: "connect_dial",
					upstreamErr:   initialUpstreamErr,
				}
			}
			return tunnelPrepareResult{route: initialRoute, proxyErr: routeErr}
		}
		if attempt == 0 {
			initialRoute = routed.Route
		}

		observation := deps.router.BeginDialShadow(routed.Route)
		alternatives := -1
		if routing.SampleRouteLog(decisionID) {
			alternatives = deps.router.EligibleAlternatives(routed.Route, netutil.ExtractDomain(target), excludedEgressIPs)
		}
		if deps.onRoute != nil {
			deps.onRoute(routed.Route)
		}
		domain := netutil.ExtractDomain(target)
		attemptCtx := ctx
		var attemptCancel context.CancelFunc
		if attempt == 0 {
			if firstDeadline.IsZero() {
				firstDeadline = time.Now().Add(connectAttemptBudget)
			}
			attemptCtx, attemptCancel = context.WithDeadline(ctx, firstDeadline)
		}
		start = time.Now()
		var setupState struct {
			sync.Mutex
			stage           string
			since           time.Time
			dial, handshake PhaseTiming
		}
		setupState.stage, setupState.since = "setup", start
		outbound, selected := routed.Outbound, routed.Route
		rawConn, err := netutil.DialWithSetup(attemptCtx, func(lifetime context.Context) (net.Conn, error) {
			// The gate can outlive the selected node or the request budget.
			usable := deps.router.IsRouteUsable(selected, target)
			setupState.Lock()
			if err := attemptCtx.Err(); err != nil {
				setupState.Unlock()
				return nil, err
			}
			if !usable {
				setupState.stage = "stale"
				setupState.Unlock()
				return nil, routing.ErrNoAvailableNodes
			}
			setupState.stage = "dial"
			setupState.Unlock()
			conn, err := outbound.DialContext(lifetime, "tcp", M.ParseSocksaddr(target))
			setupState.Lock()
			setupState.dial.add(time.Since(start))
			setupState.Unlock()
			if err == nil {
				err = lifetime.Err()
			}
			if err == nil {
				if earlyConn, ok := common.Cast[N.EarlyConn](conn); ok && earlyConn.NeedHandshake() {
					handshakeStart := time.Now()
					setupState.Lock()
					setupState.stage, setupState.since = "handshake", handshakeStart
					setupState.Unlock()
					// The lifetime context remains guarded by the setup budget until this returns.
					err = netutil.CompleteEarlyHandshake(lifetime, conn)
					setupState.Lock()
					setupState.handshake.add(time.Since(handshakeStart))
					setupState.Unlock()
				}
			}
			return conn, err
		})
		// Late dial completion must not mutate an already emitted request event.
		setupState.Lock()
		stage, dialTiming, handshakeTiming := setupState.stage, setupState.dial, setupState.handshake
		if stage == "dial" && !dialTiming.Observed {
			dialTiming.add(time.Since(setupState.since))
		} else if stage == "handshake" && !handshakeTiming.Observed {
			handshakeTiming.add(time.Since(setupState.since))
		}
		setupState.Unlock()
		if deps.timings != nil {
			if dialTiming.Observed {
				deps.timings[PhaseDialFirst+attempt].add(dialTiming.Elapsed)
			}
			if handshakeTiming.Observed {
				deps.timings[PhaseHandshake].add(handshakeTiming.Elapsed)
			}
		}
		if attemptCancel != nil {
			attemptCancel()
		}
		dialed := stage == "dial" || stage == "handshake"
		if dialed && deps.health != nil {
			go deps.health.RecordLatency(selected.NodeHash, domain, nil)
		}
		if err != nil {
			routed.Use.Release()
			if rawConn != nil {
				_ = rawConn.Close()
			}
			if stage == "stale" && ctx.Err() == nil {
				deps.router.DiscardRouteLease(selected, account, target, excludedEgressIPs)
				if !reselected {
					reselected = true
					continue
				}
				if attempt > 0 {
					failed := false
					deps.router.RecordRouteFailover(&failed)
					logRouteFailover("failed", initialRoute, routing.RouteResult{}, target, "route_unavailable", decisionID)
					return tunnelPrepareResult{route: initialRoute, proxyErr: initialProxyErr, upstreamStage: "connect_dial", upstreamErr: initialUpstreamErr}
				}
				return tunnelPrepareResult{proxyErr: ErrNoAvailableNodes}
			}
			err = requestFailure(ctx, err)
			proxyErr := classifyConnectError(err)
			if proxyErr == nil {
				if attempt > 0 {
					deps.router.RecordFailoverCanceled()
				}
				return tunnelPrepareResult{route: routed.Route, canceled: true}
			}
			detail := summarizeUpstreamError(err)
			kind := detail.Kind
			if localTransportFailure(err) {
				kind = "local"
			}
			if dialed {
				observation.Finish(false, kind, false)
			}
			logDialDecision(decisionID, attempt, routed.Route, stage, kind, observation.Suspect, alternatives)
			if dialed && !localTransportFailure(err) {
				recordPassiveResultAsync(deps.health, routed.Route, false)
				if status, ok := extractHTTPStatusCode(err); ok {
					deps.router.RecordHandshakeStatus(routed.Route, status)
				}
				if shouldRecordTargetEgressFailure(detail) {
					deps.router.RecordTargetEgressFailure(routed.Route, target, detail.Kind)
				}
				if account != "" {
					deps.router.DeleteLeaseIfMatch(
						routed.Route.PlatformID,
						account,
						routed.Route.NodeHash,
						routed.Route.EgressIP,
					)
				}
			}
			// The per-attempt budget can be spent while the overall setup
			// deadline remains available for one different route.
			if dialed && attempt == 0 && ctx.Err() == nil && !netutil.IsLocalResourceExhausted(err) {
				initialProxyErr = proxyErr
				initialUpstreamErr = err
				excludedEgressIPs[routed.Route.EgressIP] = struct{}{}
				deps.router.RecordRouteFailover(nil)
				// Count a switch even when the replacement route cannot be acquired.
				defer func() { result.failover = true }()
				logRouteFailover("retry", initialRoute, routing.RouteResult{}, target, detail.Kind, decisionID)
				attempt++
				reselected = false
				continue
			}
			if attempt > 0 {
				failed := false
				deps.router.RecordRouteFailover(&failed)
				logRouteFailover("failed", initialRoute, routed.Route, target, detail.Kind, decisionID)
			}
			return tunnelPrepareResult{
				route:         routed.Route,
				proxyErr:      proxyErr,
				upstreamStage: "connect_dial",
				upstreamErr:   err,
			}
		}
		if attempt > 0 {
			succeeded := true
			deps.router.RecordRouteFailover(&succeeded)
			logRouteFailover("success", initialRoute, routed.Route, target, "", decisionID)
		}

		logDialDecision(decisionID, attempt, routed.Route, "prepared", "", observation.Suspect, alternatives)
		recordResult := func(ok bool, failureKind string, targetFailure bool) {
			recordPassiveResultAsync(deps.health, routed.Route, ok)
			if ok {
				deps.router.RecordTargetEgressSuccess(routed.Route, target)
				return
			}
			if targetFailure && failureKind != "http_status_error" {
				opened := deps.router.RecordTargetEgressFailure(
					routed.Route,
					target,
					failureKind,
				)
				if opened && account != "" {
					deps.router.DeleteLeaseIfMatch(
						routed.Route.PlatformID,
						account,
						routed.Route.NodeHash,
						routed.Route.EgressIP,
					)
				}
			}
		}

		var upstreamBase net.Conn = rawConn
		if deps.metricsSink != nil {
			deps.metricsSink.OnConnectionLifecycle(ConnectionOutbound, ConnectionOpen)
			upstreamBase = newCountingConn(rawConn, deps.metricsSink)
		}

		upstreamConn := newTLSLatencyConn(upstreamBase, func(latency time.Duration) {
			if deps.health != nil {
				deps.health.RecordLatency(routed.Route.NodeHash, domain, &latency)
			}
		})

		return tunnelPrepareResult{
			route: routed.Route,
			session: &preparedTunnel{
				observeResult: func(ok, noReply bool) {
					observation.Finish(ok, "", noReply)
					if noReply {
						logDialDecision(decisionID, attempt, routed.Route, "relay", "no_reply", observation.Suspect, alternatives)
					}
				},
				upstreamConn: upstreamConn,
				use:          routed.Use,
				recordResult: recordResult,
			},
		}
	}
	return tunnelPrepareResult{route: initialRoute, proxyErr: ErrNoAvailableNodes}
}

func prepareDirectConnectTunnel(ctx context.Context, deps tunnelDeps, target string) tunnelPrepareResult {
	var dialer net.Dialer
	rawConn, err := netutil.DialWithSetup(ctx, func(lifetime context.Context) (net.Conn, error) {
		return dialer.DialContext(lifetime, "tcp", target)
	})
	if err != nil {
		err = requestFailure(ctx, err)
		proxyErr := classifyConnectError(err)
		if proxyErr == nil {
			return tunnelPrepareResult{canceled: true}
		}
		return tunnelPrepareResult{
			proxyErr:      proxyErr,
			upstreamStage: "connect_direct_dial",
			upstreamErr:   err,
		}
	}

	var upstreamConn net.Conn = rawConn
	if deps.metricsSink != nil {
		deps.metricsSink.OnConnectionLifecycle(ConnectionOutbound, ConnectionOpen)
		upstreamConn = newCountingConn(rawConn, deps.metricsSink)
	}
	return tunnelPrepareResult{
		session: &preparedTunnel{
			upstreamConn: upstreamConn,
			recordResult: func(bool, string, bool) {},
		},
	}
}

func logDialDecision(id uint64, attempt int, route routing.RouteResult, stage, kind string, suspect bool, alternatives int) {
	if !routing.SampleRouteLog(id) {
		return
	}
	log.Printf("route_decision id=%d attempt=%d platform_hash=%s node_hash=%s egress_hash=%s lease_created=%t load_known=%t load=%d fallback=%q stage=%s failure_kind=%s suspect=%t eligible_alternatives=%d", id, attempt, routing.RouteLogHash(route.PlatformID), routing.RouteLogHash(route.NodeHash.Hex()), hashRouteEgress(route.EgressIP), route.LeaseCreated, route.SelectionMeasured, route.SelectionLoad, route.SelectionFallback, stage, kind, suspect, alternatives)
}
func logRouteFailover(action string, initial, final routing.RouteResult, target, failureKind string, id uint64) {
	if !routing.SampleRouteLog(id) {
		return
	}
	log.Printf(
		"route_failover id=%d platform_hash=%s action=%s initial_node_hash=%s initial_egress_hash=%s final_node_hash=%s final_egress_hash=%s target_hash=%s failure_kind=%s",
		id, routing.RouteLogHash(initial.PlatformID), action,
		routing.RouteLogHash(initial.NodeHash.Hex()),
		hashRouteEgress(initial.EgressIP),
		routing.RouteLogHash(final.NodeHash.Hex()),
		hashRouteEgress(final.EgressIP),
		routing.RouteLogHash(netutil.ExtractDomain(target)),
		failureKind,
	)
}

func hashRouteEgress(ip netip.Addr) string {
	if !ip.IsValid() {
		return ""
	}
	return routing.RouteLogHash(ip.String())
}

func pumpPreparedTunnel(
	clientConn net.Conn,
	clientReader *bufio.Reader,
	session *preparedTunnel,
	opts tunnelPumpOptions,
) tunnelRelayResult {
	clientToUpstream, err := makeTunnelClientReader(clientConn, clientReader)
	if err != nil {
		if session != nil && session.upstreamConn != nil {
			_ = session.upstreamConn.Close()
		}
		if clientConn != nil {
			_ = clientConn.Close()
		}
		return tunnelRelayResult{
			proxyErr:      ErrUpstreamRequestFailed,
			upstreamStage: "connect_client_prefetch_drain",
			upstreamErr:   err,
		}
	}
	return pumpPreparedTunnelReader(clientConn, clientToUpstream, session, opts)
}

func pumpPreparedTunnelReader(
	clientConn net.Conn,
	clientToUpstream io.Reader,
	session *preparedTunnel,
	opts tunnelPumpOptions,
) tunnelRelayResult {
	if clientConn == nil || clientToUpstream == nil || session == nil || session.upstreamConn == nil {
		return tunnelRelayResult{}
	}
	opts = normalizeTunnelPumpOptions(opts)

	type copyResult struct {
		n   int64
		err error
	}
	var closeBothOnce sync.Once
	closeBoth := func() {
		closeBothOnce.Do(func() {
			_ = clientConn.Close()
			_ = session.upstreamConn.Close()
		})
	}
	now := time.Now()
	var activity atomic.Int64
	activity.Store(now.UnixNano())
	clientActivity := newTunnelActivityConn(clientConn, &activity)
	upstreamActivity := newTunnelActivityConn(session.upstreamConn, &activity)
	clientReader := &tunnelActivityReader{Reader: clientToUpstream, lastActivity: clientActivity.lastActivity}
	// Both sides share one activity timestamp so traffic in either direction
	// keeps the tunnel alive.
	lastActivity := &activity
	watchdogDone := make(chan struct{})
	timeoutCh := make(chan string, 1)
	var watchdogWG sync.WaitGroup
	watchdogWG.Add(1)
	go func() {
		defer watchdogWG.Done()
		timer := time.NewTimer(min(opts.idleTimeout, opts.maxLifetime))
		defer timer.Stop()
		for {
			select {
			case <-watchdogDone:
				return
			case <-opts.stop:
				closeBoth()
				return
			case <-timer.C:
				current := time.Now()
				left := opts.maxLifetime - current.Sub(now)
				idle := opts.idleTimeout - current.Sub(time.Unix(0, lastActivity.Load()))
				if left > 0 && idle > 0 {
					timer.Reset(min(left, idle))
					continue
				}
				if left <= 0 {
					timeoutCh <- "connect_max_lifetime"
				} else {
					timeoutCh <- "connect_idle_timeout"
				}
				closeBoth()
				return
			}
		}
	}()
	ingressBytesCh := make(chan copyResult, 1)
	egressBytesCh := make(chan copyResult, 1)
	go func() {
		n, copyErr := io.Copy(upstreamActivity, clientReader)
		if !isBenignTunnelCopyError(copyErr) || !closeWriteConn(upstreamActivity) {
			closeBoth()
		}
		egressBytesCh <- copyResult{n: n, err: copyErr}
	}()
	go func() {
		n, copyErr := io.Copy(clientActivity, upstreamActivity)
		if !isBenignTunnelCopyError(copyErr) || !closeWriteConn(clientActivity) {
			closeBoth()
		}
		ingressBytesCh <- copyResult{n: n, err: copyErr}
	}()

	ingressResult := <-ingressBytesCh
	egressResult := <-egressBytesCh
	close(watchdogDone)
	watchdogWG.Wait()
	closeBoth()

	ingressErrBenign := isBenignTunnelCopyError(ingressResult.err)
	egressErrBenign := isBenignTunnelCopyError(egressResult.err)
	// A client-side TCP reset after the upstream response has already started is
	// a shutdown artifact, not an upstream failure. This commonly happens when a
	// tunnel client exits immediately after consuming the response.
	if !egressErrBenign && clientReader.readFailed && ingressResult.n > 0 && isClientReadResetError(egressResult.err) {
		egressErrBenign = true
	}

	result := tunnelRelayResult{
		ingressBytes: ingressResult.n,
		egressBytes:  egressResult.n,
		netOK:        true,
	}
	if !upstreamActivity.firstWrite.IsZero() {
		result.firstUpload.add(upstreamActivity.firstWrite.Sub(now))
	}
	if !upstreamActivity.firstRead.IsZero() {
		result.firstDownload.add(upstreamActivity.firstRead.Sub(now))
	}
	select {
	case <-opts.stop:
		result.netOK = false
		result.clientFault = true
		return result
	case timeoutStage := <-timeoutCh:
		result.netOK = false
		result.proxyErr = ErrUpstreamRequestFailed
		result.upstreamStage = timeoutStage
		result.upstreamErr = context.DeadlineExceeded
		// Closing both pipes can cause secondary copy errors. Keep the original cause.
		return result
	default:
	}
	switch {
	case !ingressErrBenign:
		result.netOK = false
		result.proxyErr = ErrUpstreamRequestFailed
		result.clientFault = clientActivity.writeFailed
		result.upstreamStage = "connect_upstream_to_client_copy"
		result.upstreamErr = ingressResult.err
	case !egressErrBenign:
		result.netOK = false
		result.proxyErr = ErrUpstreamRequestFailed
		result.clientFault = clientReader.readFailed
		result.upstreamStage = "connect_client_to_upstream_copy"
		result.upstreamErr = egressResult.err
	case opts.requireBidirectionalTraffic && (ingressResult.n == 0 || egressResult.n == 0):
		result.netOK = false
		result.proxyErr = ErrUpstreamRequestFailed
		switch {
		case ingressResult.n == 0 && egressResult.n == 0:
			result.upstreamStage = "connect_zero_traffic"
			result.upstreamErr = errTunnelZeroTraffic
		case ingressResult.n == 0:
			result.upstreamStage = "connect_no_ingress_traffic"
			result.upstreamErr = errTunnelNoIngress
		default:
			result.upstreamStage = "connect_no_egress_traffic"
			result.upstreamErr = errTunnelNoEgress
		}
	}
	return result
}

func closeWriteConn(conn net.Conn) bool {
	return closeWriteErr(conn) == nil
}

// makeTunnelClientReader returns a reader for client->upstream copy that
// preserves any bytes already buffered by a protocol reader before tunneling.
func makeTunnelClientReader(clientConn net.Conn, buffered *bufio.Reader) (io.Reader, error) {
	if buffered == nil {
		return clientConn, nil
	}
	n := buffered.Buffered()
	if n == 0 {
		return clientConn, nil
	}
	prefetched := make([]byte, n)
	if _, err := io.ReadFull(buffered, prefetched); err != nil {
		return nil, err
	}
	return io.MultiReader(bytes.NewReader(prefetched), clientConn), nil
}

// Report the transport result verbatim. A policy close or an ambiguous
// one-way transfer must neither open nor reset a node/target circuit.
func (l *requestLifecycle) finishTunnel(session *preparedTunnel, relay tunnelRelayResult) {
	l.addIngressBytes(relay.ingressBytes)
	l.addEgressBytes(relay.egressBytes)
	if relay.proxyErr != nil {
		l.setProxyError(relay.proxyErr)
		l.setUpstreamError(relay.upstreamStage, relay.upstreamErr)
	}
	l.setNetOK(relay.netOK)
	if timings := l.finished.ConnectTimings; timings != nil {
		timings[PhaseFirstUpload] = relay.firstUpload
		timings[PhaseFirstDownload] = relay.firstDownload
	}
	if relay.clientFault {
		l.finished.TunnelOutcome = "client_close"
		return
	}
	both := relay.ingressBytes > 0 && relay.egressBytes > 0
	if session.observeResult != nil {
		session.observeResult(relay.netOK && both, relay.egressBytes > 0 && relay.ingressBytes == 0)
	}
	switch relay.upstreamStage {
	case "connect_idle_timeout", "connect_max_lifetime":
		if both {
			l.finished.TunnelOutcome = "policy_close"
		} else if relay.egressBytes > 0 && relay.ingressBytes == 0 {
			l.finished.TunnelOutcome = "no_reply"
		}
		return
	case "connect_no_ingress_traffic", "connect_no_egress_traffic", "connect_zero_traffic", "connect_client_prefetch_drain":
		return
	}
	if relay.netOK {
		if both {
			l.finished.TunnelOutcome = "bidirectional"
			session.recordResult(true, "", false)
		} else {
			l.finished.TunnelOutcome = "one_way"
			// SOCKS5 supports successful unidirectional transfers.
			if l.finished.ProxyType == ProxyTypeSocks5Forward && (relay.ingressBytes > 0 || relay.egressBytes > 0) {
				session.recordResult(true, "", false)
			}
		}
		return
	}
	detail := summarizeUpstreamError(relay.upstreamErr)
	if shouldRecordTargetEgressFailure(detail) {
		session.recordResult(false, detail.Kind, true)
	}
}
