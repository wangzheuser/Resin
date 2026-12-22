package egressintel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/Resinat/Resin/internal/model"
)

type ipqsClient struct {
	key    string
	client *http.Client
}

type providerError struct {
	status     int
	retryAfter string
}

func (e providerError) Error() string {
	return fmt.Sprintf("IPQS lookup failed (HTTP %d)", e.status)
}

func (p ipqsClient) lookup(ctx context.Context, ip netip.Addr) (model.EgressIntel, error) {
	query := url.Values{"ip": {ip.String()}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://ipqualityscore.com/api/json/ip?"+query.Encode(), nil)
	if err != nil {
		return model.EgressIntel{}, err
	}
	req.Header.Set("IPQS-KEY", p.key)
	resp, err := p.client.Do(req)
	if err != nil {
		return model.EgressIntel{}, errors.New("IPQS transport failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return model.EgressIntel{}, providerError{resp.StatusCode, resp.Header.Get("Retry-After")}
	}
	return decodeIPQS(resp.Body)
}

func decodeIPQS(body io.Reader) (model.EgressIntel, error) {
	var result struct {
		Success     bool     `json:"success"`
		NetworkType string   `json:"connection_type"`
		RiskScore   *float64 `json:"fraud_score"`
		RecentAbuse *bool    `json:"recent_abuse"`
		Proxy       *bool    `json:"proxy"`
		VPN         *bool    `json:"vpn"`
		Tor         *bool    `json:"tor"`
	}
	if err := json.NewDecoder(io.LimitReader(body, 64<<10)).Decode(&result); err != nil || !result.Success {
		return model.EgressIntel{}, errors.New("IPQS returned an unsuccessful or invalid response")
	}
	var networkType string
	switch strings.ToLower(strings.TrimSpace(result.NetworkType)) {
	case "residential":
		networkType = "residential"
	case "mobile":
		networkType = "mobile"
	case "data center":
		networkType = "datacenter"
	case "corporate":
		networkType = "corporate"
	case "education":
		networkType = "education"
	}
	if result.RiskScore != nil && (*result.RiskScore < 0 || *result.RiskScore > 100) {
		result.RiskScore = nil
	}
	return model.EgressIntel{
		NetworkType: networkType, RiskScore: result.RiskScore, RecentAbuse: result.RecentAbuse,
		Proxy: result.Proxy, VPN: result.VPN, Tor: result.Tor,
	}, nil
}

func newIPQSClient(key string) ipqsClient {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return ipqsClient{key: key, client: &http.Client{
		Transport: transport,
		Timeout:   8 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}
