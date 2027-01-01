package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/state"
	"github.com/Resinat/Resin/internal/subscription"
	"github.com/Resinat/Resin/internal/topology"
)

// ------------------------------------------------------------------
// Subscription
// ------------------------------------------------------------------

// SubscriptionResponse is the API response for a subscription.
type SubscriptionResponse struct {
	DownloadMode            string                    `json:"download_mode"`
	DownloadPlatformID      string                    `json:"download_platform_id"`
	UpdateStatus            string                    `json:"update_status"`
	ConsecutiveFailures     int                       `json:"consecutive_failures"`
	NextRefresh             string                    `json:"next_refresh,omitempty"`
	LastErrorKind           string                    `json:"last_error_kind,omitempty"`
	DownloadAttempts        []netutil.DownloadAttempt `json:"download_attempts"`
	ID                      string                    `json:"id"`
	Name                    string                    `json:"name"`
	SourceType              string                    `json:"source_type"`
	URL                     string                    `json:"url"`
	Content                 string                    `json:"content"`
	RelayPlatformID         string                    `json:"relay_platform_id"`
	UpdateInterval          string                    `json:"update_interval"`
	NodeCount               int                       `json:"node_count"`
	HealthyNodeCount        int                       `json:"healthy_node_count"`
	HealthyEgressCount      int                       `json:"healthy_egress_count"`
	SlowRecoveryCount       int                       `json:"slow_recovery_count"`
	RecoveryAttempts        uint64                    `json:"recovery_attempts"`
	RecoverySuccesses       uint64                    `json:"recovery_successes"`
	PendingNodeCount        int                       `json:"pending_node_count"`
	FailedNodeCount         int                       `json:"failed_node_count"`
	BuildFailedNodeCount    int                       `json:"build_failed_node_count"`
	DisabledNodeCount       int                       `json:"disabled_node_count"`
	StaleNodeCount          int                       `json:"stale_node_count"`
	LastProbeAt             string                    `json:"last_probe_at,omitempty"`
	Ephemeral               bool                      `json:"ephemeral"`
	IncrementalAliveNodes   bool                      `json:"incremental_alive_nodes"`
	EphemeralNodeEvictDelay string                    `json:"ephemeral_node_evict_delay"`
	Enabled                 bool                      `json:"enabled"`
	CreatedAt               string                    `json:"created_at"`
	LastChecked             string                    `json:"last_checked,omitempty"`
	LastUpdated             string                    `json:"last_updated,omitempty"`
	LastError               string                    `json:"last_error,omitempty"`
}

func (s *ControlPlaneService) subToResponse(sub *subscription.Subscription) SubscriptionResponse {
	nodeCount := 0
	healthyNodeCount := 0
	exits := make(map[netip.Addr]struct{})
	var slow int
	var attempts, successes uint64
	pending, failed, buildFailed, disabled, stale := 0, 0, 0, 0, 0
	var lastProbe int64
	staleBefore := time.Now().Add(-24 * time.Hour).UnixNano()
	var isHealthyAndEnabled func(*node.NodeEntry) bool
	if sub.Enabled() && s != nil && s.Pool != nil {
		isHealthyAndEnabled = s.Pool.MakeHealthyAndEnabledEvaluator()
	}
	if managed := sub.ManagedNodes(); managed != nil {
		managed.RangeNodes(func(h node.Hash, n subscription.ManagedNode) bool {
			if n.Evicted {
				return true
			}
			nodeCount++
			var entry *node.NodeEntry
			if s != nil && s.Pool != nil {
				entry, _ = s.Pool.GetEntry(h)
			}
			if entry != nil {
				successes += entry.RecoverySuccesses.Load()
				attempts += entry.RecoveryAttempts.Load()
				attempt := entry.LastEgressUpdateAttempt.Load()
				lastProbe = max(lastProbe, attempt)
				if attempt > 0 && attempt < staleBefore {
					stale++
				}
			}
			// Keep these categories disjoint; unbuilt without an error is still pending.
			switch {
			case !sub.Enabled():
				disabled++
			case entry == nil:
				pending++
			case !entry.HasOutbound() && entry.GetLastError() != "":
				buildFailed++
			case !entry.HasOutbound():
				pending++
			case isHealthyAndEnabled != nil && isHealthyAndEnabled(entry):
				healthyNodeCount++
				if ip := entry.GetEgressIP(); ip.IsValid() {
					exits[ip] = struct{}{}
				}
			case entry.LastEgressUpdateAttempt.Load() == 0 && entry.FailureCount.Load() == 0:
				pending++
			default:
				failed++
				if entry.SlowRecovery() {
					slow++
				}
			}
			return true
		})
	}

	resp := SubscriptionResponse{
		ID:                      sub.ID,
		Name:                    sub.Name(),
		SourceType:              sub.SourceType(),
		URL:                     sub.URL(),
		Content:                 sub.Content(),
		RelayPlatformID:         sub.RelayPlatformID(),
		UpdateInterval:          time.Duration(sub.UpdateIntervalNs()).String(),
		NodeCount:               nodeCount,
		HealthyNodeCount:        healthyNodeCount,
		HealthyEgressCount:      len(exits),
		SlowRecoveryCount:       slow,
		RecoveryAttempts:        attempts,
		RecoverySuccesses:       successes,
		PendingNodeCount:        pending,
		FailedNodeCount:         failed,
		BuildFailedNodeCount:    buildFailed,
		DisabledNodeCount:       disabled,
		StaleNodeCount:          stale,
		Ephemeral:               sub.Ephemeral(),
		IncrementalAliveNodes:   sub.IncrementalAliveNodes(),
		EphemeralNodeEvictDelay: time.Duration(sub.EphemeralNodeEvictDelayNs()).String(),
		Enabled:                 sub.Enabled(),
		CreatedAt:               time.Unix(0, sub.CreatedAtNs).UTC().Format(time.RFC3339Nano),
	}
	if lastProbe > 0 {
		resp.LastProbeAt = time.Unix(0, lastProbe).UTC().Format(time.RFC3339Nano)
	}
	if lc := sub.LastCheckedNs.Load(); lc > 0 {
		resp.LastChecked = time.Unix(0, lc).UTC().Format(time.RFC3339Nano)
	}
	if lu := sub.LastUpdatedNs.Load(); lu > 0 {
		resp.LastUpdated = time.Unix(0, lu).UTC().Format(time.RFC3339Nano)
	}
	resp.DownloadMode, resp.DownloadPlatformID = sub.DownloadConfig()
	history := sub.RefreshSnapshot()
	resp.UpdateStatus = sub.RefreshStatus()
	resp.ConsecutiveFailures = history.ConsecutiveFailures
	resp.LastErrorKind = history.ErrorKind
	resp.DownloadAttempts = history.Attempts
	if resp.DownloadAttempts == nil {
		resp.DownloadAttempts = []netutil.DownloadAttempt{}
	}
	if history.NextRefreshNs > 0 {
		resp.NextRefresh = time.Unix(0, history.NextRefreshNs).UTC().Format(time.RFC3339Nano)
	}
	resp.LastError = sub.GetLastError()
	return resp
}

// ListSubscriptions returns all subscriptions, optionally filtered by enabled.
func (s *ControlPlaneService) ListSubscriptions(enabled *bool) ([]SubscriptionResponse, error) {
	var result []SubscriptionResponse
	s.SubMgr.Range(func(id string, sub *subscription.Subscription) bool {
		if enabled != nil && sub.Enabled() != *enabled {
			return true
		}
		result = append(result, s.subToResponse(sub))
		return true
	})
	if result == nil {
		result = []SubscriptionResponse{}
	}
	return result, nil
}

// GetSubscription returns a single subscription by ID.
func (s *ControlPlaneService) GetSubscription(id string) (*SubscriptionResponse, error) {
	sub := s.SubMgr.Lookup(id)
	if sub == nil {
		return nil, notFound("subscription not found")
	}
	r := s.subToResponse(sub)
	return &r, nil
}

// CreateSubscriptionRequest holds create subscription parameters.
type CreateSubscriptionRequest struct {
	DownloadMode            *string `json:"download_mode"`
	DownloadPlatformID      *string `json:"download_platform_id"`
	Name                    *string `json:"name"`
	SourceType              *string `json:"source_type"`
	URL                     *string `json:"url"`
	Content                 *string `json:"content"`
	RelayPlatformID         *string `json:"relay_platform_id"`
	UpdateInterval          *string `json:"update_interval"`
	Enabled                 *bool   `json:"enabled"`
	Ephemeral               *bool   `json:"ephemeral"`
	IncrementalAliveNodes   *bool   `json:"incremental_alive_nodes"`
	EphemeralNodeEvictDelay *string `json:"ephemeral_node_evict_delay"`
}

const minSubscriptionUpdateInterval = 30 * time.Second
const defaultSubscriptionEphemeralNodeEvictDelay = 72 * time.Hour

func parseSubscriptionSourceType(raw *string) (string, *ServiceError) {
	if raw == nil {
		return subscription.SourceTypeRemote, nil
	}
	value := strings.ToLower(strings.TrimSpace(*raw))
	switch value {
	case subscription.SourceTypeRemote, subscription.SourceTypeLocal:
		return value, nil
	default:
		return "", invalidArg("source_type: must be remote or local")
	}
}

// normalizeSubscriptionRelayPlatformID validates and canonicalizes a relay
// Platform reference. Empty input selects direct dialing.
func (s *ControlPlaneService) normalizeSubscriptionRelayPlatformID(raw string) (string, *ServiceError) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return "", nil
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return "", invalidArg("relay_platform_id: must be a valid UUID")
	}
	platformID := parsed.String()
	if s.Pool != nil {
		if _, ok := s.Pool.GetPlatform(platformID); !ok {
			return "", notFound("relay platform not found")
		}
		return platformID, nil
	}
	if s.Engine == nil {
		return "", notFound("relay platform not found")
	}
	if _, err := s.Engine.GetPlatform(platformID); err != nil {
		if errors.Is(err, state.ErrNotFound) {
			return "", notFound("relay platform not found")
		}
		return "", internal("get relay platform", err)
	}
	return platformID, nil
}

// CreateSubscription creates a new subscription.
func (s *ControlPlaneService) CreateSubscription(req CreateSubscriptionRequest) (*SubscriptionResponse, error) {
	if req.Name == nil || strings.TrimSpace(*req.Name) == "" {
		return nil, invalidArg("name is required")
	}
	name := strings.TrimSpace(*req.Name)

	sourceType, verr := parseSubscriptionSourceType(req.SourceType)
	if verr != nil {
		return nil, verr
	}

	subURL := ""
	content := ""
	switch sourceType {
	case subscription.SourceTypeRemote:
		if req.URL == nil || strings.TrimSpace(*req.URL) == "" {
			return nil, invalidArg("url is required for remote subscription")
		}
		subURL = strings.TrimSpace(*req.URL)
		if _, verr := parseHTTPAbsoluteURL("url", subURL); verr != nil {
			return nil, verr
		}
		if req.Content != nil && strings.TrimSpace(*req.Content) != "" {
			return nil, invalidArg("content is not allowed for remote subscription")
		}
	case subscription.SourceTypeLocal:
		if req.Content == nil || strings.TrimSpace(*req.Content) == "" {
			return nil, invalidArg("content is required for local subscription")
		}
		content = *req.Content
		if req.URL != nil && strings.TrimSpace(*req.URL) != "" {
			return nil, invalidArg("url is not allowed for local subscription")
		}
	default:
		return nil, invalidArg("source_type: must be remote or local")
	}

	updateInterval := 5 * time.Minute
	if req.UpdateInterval != nil {
		d, err := time.ParseDuration(*req.UpdateInterval)
		if err != nil {
			return nil, invalidArg("update_interval: " + err.Error())
		}
		if d < minSubscriptionUpdateInterval {
			return nil, invalidArg("update_interval: must be >= 30s")
		}
		updateInterval = d
	}

	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	ephemeral := false
	if req.Ephemeral != nil {
		ephemeral = *req.Ephemeral
	}
	incrementalAliveNodes := false
	if req.IncrementalAliveNodes != nil {
		incrementalAliveNodes = *req.IncrementalAliveNodes
	}
	ephemeralNodeEvictDelay := defaultSubscriptionEphemeralNodeEvictDelay
	if req.EphemeralNodeEvictDelay != nil {
		d, err := time.ParseDuration(*req.EphemeralNodeEvictDelay)
		if err != nil {
			return nil, invalidArg("ephemeral_node_evict_delay: " + err.Error())
		}
		if d < 0 {
			return nil, invalidArg("ephemeral_node_evict_delay: must be non-negative")
		}
		ephemeralNodeEvictDelay = d
	}
	relayPlatformID := ""
	if req.RelayPlatformID != nil {
		if strings.TrimSpace(*req.RelayPlatformID) != "" {
			s.relayReferenceMu.RLock()
			defer s.relayReferenceMu.RUnlock()
		}
		var relayErr *ServiceError
		relayPlatformID, relayErr = s.normalizeSubscriptionRelayPlatformID(*req.RelayPlatformID)
		if relayErr != nil {
			return nil, relayErr
		}
	}

	mode, downloadPlatform := "auto", ""
	if req.DownloadMode != nil {
		mode = *req.DownloadMode
	}
	if req.DownloadPlatformID != nil {
		downloadPlatform = *req.DownloadPlatformID
	}
	if mode == "platform" && (req.RelayPlatformID == nil || strings.TrimSpace(*req.RelayPlatformID) == "") {
		s.relayReferenceMu.RLock()
		defer s.relayReferenceMu.RUnlock()
	}
	mode, downloadPlatform, downloadErr := s.normalizeSubscriptionDownload(sourceType, mode, downloadPlatform)
	if downloadErr != nil {
		return nil, downloadErr
	}
	id := uuid.New().String()
	now := time.Now().UnixNano()

	ms := model.Subscription{
		ID:           id,
		DownloadMode: mode, DownloadPlatformID: downloadPlatform,
		Name:                      name,
		SourceType:                sourceType,
		URL:                       subURL,
		Content:                   content,
		RelayPlatformID:           relayPlatformID,
		UpdateIntervalNs:          int64(updateInterval),
		Enabled:                   enabled,
		Ephemeral:                 ephemeral,
		IncrementalAliveNodes:     incrementalAliveNodes,
		EphemeralNodeEvictDelayNs: int64(ephemeralNodeEvictDelay),
		CreatedAtNs:               now,
		UpdatedAtNs:               now,
	}
	if err := s.Engine.UpsertSubscription(ms); err != nil {
		return nil, internal("persist subscription", err)
	}

	sub := subscription.NewSubscription(id, name, subURL, enabled, ephemeral)
	sub.SetFetchConfig(subURL, int64(updateInterval))
	sub.SetDownloadConfig(mode, downloadPlatform)
	sub.SetSourceType(sourceType)
	sub.SetContent(content)
	sub.SetRelayPlatformID(relayPlatformID)
	sub.SetIncrementalAliveNodes(incrementalAliveNodes)
	sub.SetEphemeralNodeEvictDelayNs(int64(ephemeralNodeEvictDelay))
	sub.CreatedAtNs = now
	sub.UpdatedAtNs = now
	s.SubMgr.Register(sub)

	r := s.subToResponse(sub)
	return &r, nil
}

// UpdateSubscription applies a constrained partial patch to a subscription.
// This is not RFC 7396 JSON Merge Patch: patch must be a non-empty object and
// null values are rejected.
func (s *ControlPlaneService) UpdateSubscription(id string, patchJSON json.RawMessage) (*SubscriptionResponse, error) {
	patch, verr := parseMergePatch(patchJSON)
	if verr != nil {
		return nil, verr
	}
	if err := patch.validateFields(subscriptionPatchAllowedFields, func(key string) string {
		return fmt.Sprintf("field %q is read-only or unknown", key)
	}); err != nil {
		return nil, err
	}

	sub := s.SubMgr.Lookup(id)
	if sub == nil {
		return nil, notFound("subscription not found")
	}

	// Track what changed for side-effects.
	nameChanged := false
	enabledChanged := false
	urlChanged := false
	contentChanged := false
	relayPlatformChanged := false
	sourceType := sub.SourceType()

	newName := sub.Name()
	if nameStr, ok, err := patch.optionalNonEmptyString("name"); err != nil {
		return nil, err
	} else if ok {
		newName = nameStr
		if newName != sub.Name() {
			nameChanged = true
		}
	}

	newURL := sub.URL()
	if urlStr, ok, err := patch.optionalString("url"); err != nil {
		return nil, err
	} else if ok {
		if sourceType != subscription.SourceTypeRemote {
			return nil, invalidArg("url: field is not allowed for local subscription")
		}
		if _, verr := parseHTTPAbsoluteURL("url", urlStr); verr != nil {
			return nil, verr
		}
		newURL = urlStr
		if newURL != sub.URL() {
			urlChanged = true
		}
	}

	newContent := sub.Content()
	if contentStr, ok, err := patch.optionalString("content"); err != nil {
		return nil, err
	} else if ok {
		if sourceType != subscription.SourceTypeLocal {
			return nil, invalidArg("content: field is not allowed for remote subscription")
		}
		if strings.TrimSpace(contentStr) == "" {
			return nil, invalidArg("content: must be a non-empty string")
		}
		newContent = contentStr
		if newContent != sub.Content() {
			contentChanged = true
		}
	}

	newRelayPlatformID := sub.RelayPlatformID()
	if relayPlatformID, ok, err := patch.optionalString("relay_platform_id"); err != nil {
		return nil, err
	} else if ok {
		// Keep the referenced Platform stable until persistence and runtime state
		// publish the replacement value.
		s.relayReferenceMu.RLock()
		defer s.relayReferenceMu.RUnlock()
		normalized, relayErr := s.normalizeSubscriptionRelayPlatformID(relayPlatformID)
		if relayErr != nil {
			return nil, relayErr
		}
		newRelayPlatformID = normalized
		relayPlatformChanged = newRelayPlatformID != sub.RelayPlatformID()
	}

	mode, downloadPlatform := sub.DownloadConfig()
	oldMode, oldDownloadPlatform := mode, downloadPlatform
	if value, ok, err := patch.optionalString("download_mode"); err != nil {
		return nil, err
	} else if ok {
		mode = value
	}
	if value, ok, err := patch.optionalString("download_platform_id"); err != nil {
		return nil, err
	} else if ok {
		downloadPlatform = value
	}
	if _, relayPatched := patch["relay_platform_id"]; mode == "platform" && !relayPatched {
		s.relayReferenceMu.RLock()
		defer s.relayReferenceMu.RUnlock()
	}
	mode, downloadPlatform, downloadErr := s.normalizeSubscriptionDownload(sourceType, mode, downloadPlatform)
	if downloadErr != nil {
		return nil, downloadErr
	}
	downloadChanged := oldMode != mode || oldDownloadPlatform != downloadPlatform
	newInterval := sub.UpdateIntervalNs()
	if d, ok, err := patch.optionalDurationString("update_interval"); err != nil {
		return nil, err
	} else if ok {
		if d < minSubscriptionUpdateInterval {
			return nil, invalidArg("update_interval: must be >= 30s")
		}
		newInterval = int64(d)
	}

	intervalChanged := newInterval != sub.UpdateIntervalNs()
	newEnabled := sub.Enabled()
	if b, ok, err := patch.optionalBool("enabled"); err != nil {
		return nil, err
	} else if ok {
		if b != newEnabled {
			enabledChanged = true
		}
		newEnabled = b
	}

	newEphemeral := sub.Ephemeral()
	if b, ok, err := patch.optionalBool("ephemeral"); err != nil {
		return nil, err
	} else if ok {
		newEphemeral = b
	}

	newIncrementalAliveNodes := sub.IncrementalAliveNodes()
	if b, ok, err := patch.optionalBool("incremental_alive_nodes"); err != nil {
		return nil, err
	} else if ok {
		newIncrementalAliveNodes = b
	}

	newEphemeralNodeEvictDelay := sub.EphemeralNodeEvictDelayNs()
	if d, ok, err := patch.optionalDurationString("ephemeral_node_evict_delay"); err != nil {
		return nil, err
	} else if ok {
		if d < 0 {
			return nil, invalidArg("ephemeral_node_evict_delay: must be non-negative")
		}
		newEphemeralNodeEvictDelay = int64(d)
	}

	now := time.Now().UnixNano()
	ms := model.Subscription{
		DownloadMode: mode, DownloadPlatformID: downloadPlatform,
		ID:                        id,
		Name:                      newName,
		SourceType:                sourceType,
		URL:                       newURL,
		Content:                   newContent,
		RelayPlatformID:           newRelayPlatformID,
		UpdateIntervalNs:          newInterval,
		Enabled:                   newEnabled,
		Ephemeral:                 newEphemeral,
		IncrementalAliveNodes:     newIncrementalAliveNodes,
		EphemeralNodeEvictDelayNs: newEphemeralNodeEvictDelay,
		CreatedAtNs:               sub.CreatedAtNs,
		UpdatedAtNs:               now,
	}
	if err := s.Engine.UpsertSubscription(ms); err != nil {
		return nil, internal("persist subscription", err)
	}

	// Apply side-effects via scheduler.
	sub.SetFetchConfig(newURL, newInterval)
	sub.SetDownloadConfig(mode, downloadPlatform)
	sub.SetContent(newContent)
	if relayPlatformChanged {
		s.Scheduler.SetSubscriptionRelayPlatformID(sub, newRelayPlatformID)
	} else {
		sub.SetRelayPlatformID(newRelayPlatformID)
	}
	sub.SetEphemeral(newEphemeral)
	sub.SetIncrementalAliveNodes(newIncrementalAliveNodes)
	sub.SetEphemeralNodeEvictDelayNs(newEphemeralNodeEvictDelay)
	sub.UpdatedAtNs = now

	if nameChanged {
		s.Scheduler.RenameSubscription(sub, newName)
	}
	if enabledChanged {
		s.Scheduler.SetSubscriptionEnabled(sub, newEnabled)
	}
	if urlChanged || contentChanged || relayPlatformChanged || downloadChanged || intervalChanged || (enabledChanged && newEnabled) {
		s.Scheduler.CancelRefresh(sub)
		go s.Scheduler.UpdateSubscription(sub)
	}

	r := s.subToResponse(sub)
	return &r, nil
}

// DeleteSubscription deletes a subscription and evicts its nodes.
func (s *ControlPlaneService) DeleteSubscription(id string) error {
	sub := s.SubMgr.Lookup(id)
	if sub == nil {
		return notFound("subscription not found")
	}

	var (
		managedHashes []node.Hash
		deleteErr     error
	)

	// Keep delete atomic across persistence + in-memory runtime state:
	// if DB delete fails, do not mutate runtime subscription/node state.
	sub.WithOpLock(func() {
		// Re-check under lock in case another goroutine removed it between
		// the initial Lookup and lock acquisition.
		lockedSub := s.SubMgr.Lookup(id)
		if lockedSub == nil {
			deleteErr = notFound("subscription not found")
			return
		}

		lockedSub.ManagedNodes().RangeNodes(func(h node.Hash, _ subscription.ManagedNode) bool {
			managedHashes = append(managedHashes, h)
			return true
		})

		if err := s.Engine.DeleteSubscription(id); err != nil {
			if errors.Is(err, state.ErrNotFound) {
				deleteErr = notFound("subscription not found")
			} else {
				deleteErr = internal("delete subscription", err)
			}
			return
		}

		// Persist succeeded; now apply in-memory cleanup.
		for _, h := range managedHashes {
			s.Pool.RemoveNodeFromSub(h, id)
		}
		s.SubMgr.Unregister(id)
		s.Scheduler.CancelRefresh(sub)
		s.Engine.MarkSubscriptionRefreshDelete(id)
	})

	return deleteErr
}

// RefreshSubscription triggers an immediate subscription refresh (blocks).
func (s *ControlPlaneService) RefreshSubscription(id string) error {
	return s.RefreshSubscriptionContext(context.Background(), id)
}

// RefreshSubscriptionContext propagates the caller cancellation into the
// shared subscription refresh flight and downloader.
func (s *ControlPlaneService) RefreshSubscriptionContext(ctx context.Context, id string) error {
	sub := s.SubMgr.Lookup(id)
	if sub == nil {
		return notFound("subscription not found")
	}
	err := s.Scheduler.UpdateSubscriptionContext(ctx, sub)
	if err == nil {
		return nil
	}
	failure := netutil.ClassifySubscriptionError(err)
	code := "SUBSCRIPTION_FETCH_FAILED"
	switch failure.Kind {
	case "timeout":
		code = "SUBSCRIPTION_FETCH_TIMEOUT"
	case "no_route", "configuration", "cancelled":
		code = "SUBSCRIPTION_NO_ROUTE"
	case "parse":
		code = "SUBSCRIPTION_PARSE_FAILED"
	}
	return &ServiceError{Code: code, Message: failure.Message, Err: err}
}

// CleanupSubscriptionCircuitOpenNodes removes problematic nodes from a subscription.
// It marks nodes as evicted (while keeping managed hashes) for nodes currently
// circuit-open, and nodes with no outbound while carrying a non-empty last error.
func (s *ControlPlaneService) CleanupSubscriptionCircuitOpenNodes(id string) (int, error) {
	return s.cleanupSubscriptionCircuitOpenNodesWithHook(id, nil)
}

// cleanupSubscriptionCircuitOpenNodesWithHook performs cleanup with an optional
// hook between first scan and second confirmation scan. The hook is only used
// by tests to simulate TOCTOU recovery.
func (s *ControlPlaneService) cleanupSubscriptionCircuitOpenNodesWithHook(
	id string,
	betweenScans func(),
) (int, error) {
	sub := s.SubMgr.Lookup(id)
	if sub == nil {
		return 0, notFound("subscription not found")
	}

	var (
		cleanedCount int
		evicted      []node.Hash
		cleanupErr   error
	)

	sub.WithOpLock(func() {
		// Re-check under lock in case another goroutine deleted the subscription
		// between lookup and lock acquisition.
		lockedSub := s.SubMgr.Lookup(id)
		if lockedSub == nil {
			cleanupErr = notFound("subscription not found")
			return
		}

		cleanedCount, evicted = topology.CleanupSubscriptionNodesWithConfirmNoLock(
			lockedSub,
			s.Pool,
			shouldCleanupSubscriptionNode,
			betweenScans,
		)
	})
	if cleanupErr != nil {
		return 0, cleanupErr
	}

	if s.Engine != nil {
		for _, h := range evicted {
			s.Engine.MarkSubscriptionNode(id, h.Hex())
		}
	}

	return cleanedCount, nil
}

func shouldCleanupSubscriptionNode(entry *node.NodeEntry) bool {
	if entry == nil {
		return false
	}
	return entry.IsCircuitOpen() || (!entry.HasOutbound() && entry.GetLastError() != "")
}

func (s *ControlPlaneService) normalizeSubscriptionDownload(source, mode, id string) (string, string, *ServiceError) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	id = strings.TrimSpace(id)
	if mode == "" {
		mode = "auto"
	}
	switch mode {
	case "auto", "direct", "platform", "external_proxy":
	default:
		return "", "", invalidArg("download_mode: invalid mode")
	}
	if source == subscription.SourceTypeLocal && (mode != "auto" || id != "") {
		return "", "", invalidArg("local subscriptions do not use download routes")
	}
	if mode != "platform" {
		if id != "" {
			return "", "", invalidArg("download_platform_id requires platform mode")
		}
		return mode, "", nil
	}
	if id == "" {
		return "", "", invalidArg("download_platform_id is required")
	}
	normalized, err := s.normalizeSubscriptionRelayPlatformID(id)
	return mode, normalized, err
}
