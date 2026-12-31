import type { RoutedConnectStats } from "./types";

export function connectRates(s: RoutedConnectStats) {
  return {
    first: [s.first_ok, s.first_dials],
    failover: [s.second_ok, s.failovers],
    second: [s.second_ok, s.second_dials],
    final: [s.first_ok + s.second_ok, s.first_dials],
    transfer: [s.bidirectional, s.requests],
    canceled: [s.canceled, s.requests],
  } as const;
}
