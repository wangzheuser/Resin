import type { Subscription } from "./types";

export function allInSlowRecovery(s: Pick<Subscription, "enabled" | "node_count" | "slow_recovery_count">): boolean {
  return s.enabled && s.node_count > 0 && s.slow_recovery_count === s.node_count;
}

export function healthPercent(count: number, total: number): string {
  return total > 0 ? `${((100 * count) / total).toFixed(1)}%` : "—";
}
