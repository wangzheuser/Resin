package proxy

import (
	"net/netip"

	"github.com/Resinat/Resin/internal/outbound"
	"github.com/Resinat/Resin/internal/routing"
	"github.com/sagernet/sing-box/adapter"
)

type routedOutbound struct {
	Route    routing.RouteResult
	Use      *routing.RouteUse
	Outbound adapter.Outbound
}

// resolveRoutedOutboundExcluding resolves an outbound while excluding failed egress IPs.
func resolveRoutedOutboundExcluding(
	router *routing.Router,
	pool outbound.PoolAccessor,
	platformName string,
	account string,
	target string,
	excludedEgressIPs map[netip.Addr]struct{},
) (routedOutbound, *ProxyError) {
	for range 2 {
		result, use, err := router.AcquireRoute(platformName, account, target, excludedEgressIPs)
		if err != nil {
			return routedOutbound{}, mapRouteError(err)
		}
		entry := result.SelectedEntry()
		if entry != nil {
			obPtr := result.SelectedOutbound()
			current, ok := pool.GetEntry(result.NodeHash)
			if ok && current == entry && obPtr != nil && entry.Outbound.Load() == obPtr &&
				entry.IsHealthy() && entry.GetEgressIP() == result.EgressIP && router.IsRouteUsable(result, target) && entry.Outbound.Load() == obPtr {
				return routedOutbound{Route: result, Use: use, Outbound: *obPtr}, nil
			}
		}
		use.Release()
		router.DiscardRouteLease(result, account, target, excludedEgressIPs)
	}
	return routedOutbound{}, ErrNoAvailableNodes
}

func resolveRoutedOutbound(
	router *routing.Router,
	pool outbound.PoolAccessor,
	platformName string,
	account string,
	target string,
) (routedOutbound, *ProxyError) {
	return resolveRoutedOutboundExcluding(router, pool, platformName, account, target, nil)
}
