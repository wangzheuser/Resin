export type TimeWindow = {
  from: string;
  to: string;
};

export type RealtimeThroughputItem = {
  ts: string;
  ingress_bps: number;
  egress_bps: number;
};

export type RealtimeConnectionsItem = {
  ts: string;
  inbound_connections: number;
  outbound_connections: number;
};

export type RealtimeLeasesItem = {
  ts: string;
  active_leases: number;
};

export type RealtimeSeriesResponse<T> = {
  step_seconds: number;
  items: T[];
};

export type RealtimeLeasesResponse = RealtimeSeriesResponse<RealtimeLeasesItem> & {
  platform_id: string;
};

export type HistoryTrafficItem = {
  bucket_start: string;
  bucket_end: string;
  ingress_bytes: number;
  egress_bytes: number;
};

export type HistoryRequestsItem = {
  bucket_start: string;
  bucket_end: string;
  total_requests: number;
  success_requests: number;
  success_rate: number;
};

export type LatencyBucket = {
  le_ms: number;
  count: number;
};

export type HistoryAccessLatencyItem = {
  bucket_start: string;
  bucket_end: string;
  sample_count: number;
  buckets: LatencyBucket[];
  overflow_count: number;
};

export type HistoryProbesItem = {
  bucket_start: string;
  bucket_end: string;
  total_count: number;
};

export type HistoryNodePoolItem = {
  bucket_start: string;
  bucket_end: string;
  total_nodes: number;
  healthy_nodes: number;
  egress_ip_count: number;
};

export type HistoryLeaseLifetimeItem = {
  incomplete?: boolean;
  bucket_start: string;
  bucket_end: string;
  sample_count: number;
  p1_ms: number;
  p5_ms: number;
  p50_ms: number;
};

export type HistoryResponse<T> = {
  bucket_seconds: number;
  items: T[];
};

export type HistoryAccessLatencyResponse = HistoryResponse<HistoryAccessLatencyItem> & {
  bin_width_ms: number;
  overflow_ms: number;
};

export type HistoryLeaseLifetimeResponse = HistoryResponse<HistoryLeaseLifetimeItem> & {
  platform_id: string;
};

export type EgressAgeStats = {
  egress_rechecked_nodes_15m?: number;
  egress_due_nodes?: number;
  egress_expired_nodes?: number;
  egress_expired_only_ips?: number;
};

export type RoutedConnectStats = {
  requests: number;
  first_dials: number;
  first_ok: number;
  failovers: number;
  second_dials: number;
  second_ok: number;
  bidirectional: number;
  canceled: number;
  targets?: Record<string, { requests: number; bidirectional: number }>;
};

export type SnapshotNodePool = EgressAgeStats & {
  verified_egress_ip_count?: number;
  routed_connect?: RoutedConnectStats;
  inbound_limit?: number;
  inbound_admitted_current?: number;
  inbound_admitted_peak?: number;
  inbound_rejected_limit_total?: number;
  lease_sample_queue_depth?: number;
  lease_samples_dropped_total?: number;
  lease_samples_incomplete?: boolean;
  no_ingress_shadow_windows?: number;
  no_ingress_shadow_hits?: number;
  no_ingress_shadow_net_ok?: number;
  no_ingress_shadow_no_reply?: number;
  route_failover_canceled?: number;
  tunnel_outcomes?: Record<string, number>;
  generated_at: string;
  total_nodes: number;
  healthy_nodes: number;
  egress_ip_count: number;
  healthy_egress_ip_count: number;
};

export type SnapshotPlatformNodePool = EgressAgeStats & {
  generated_at: string;
  platform_id: string;
  routable_node_count: number;
  egress_ip_count: number;
};

export type SnapshotNodeLatencyDistribution = {
  generated_at: string;
  scope: "global" | "platform";
  platform_id?: string;
  bin_width_ms: number;
  overflow_ms: number;
  sample_count: number;
  buckets: LatencyBucket[];
  overflow_count: number;
};

export type DashboardGlobalData = {
  realtime_throughput: RealtimeSeriesResponse<RealtimeThroughputItem>;
  realtime_connections: RealtimeSeriesResponse<RealtimeConnectionsItem>;
  realtime_leases: RealtimeLeasesResponse;
  history_traffic: HistoryResponse<HistoryTrafficItem>;
  history_requests: HistoryResponse<HistoryRequestsItem>;
  history_access_latency: HistoryAccessLatencyResponse;
  history_probes: HistoryResponse<HistoryProbesItem>;
  history_node_pool: HistoryResponse<HistoryNodePoolItem>;
  snapshot_node_pool: SnapshotNodePool;
  snapshot_latency_global: SnapshotNodeLatencyDistribution;
};

export type DashboardPlatformData = {
  realtime_leases: RealtimeLeasesResponse;
  history_lease_lifetime: HistoryLeaseLifetimeResponse;
  snapshot_platform_node_pool: SnapshotPlatformNodePool;
  snapshot_latency_platform: SnapshotNodeLatencyDistribution;
};
