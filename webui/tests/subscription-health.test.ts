import assert from "node:assert/strict";
import test from "node:test";
import { allInSlowRecovery, healthPercent } from "../src/features/subscriptions/health.ts";

test("subscription health distinguishes missing samples from failed recoveries", () => {
  assert.equal(healthPercent(0, 0), "—");
  assert.equal(healthPercent(0, 12), "0.0%");
  assert.equal(healthPercent(2, 3), "66.7%");
});

test("only nonempty enabled sources with every node in slow recovery are flagged", () => {
  const source = { enabled: true, node_count: 2, slow_recovery_count: 2 };
  assert.equal(allInSlowRecovery(source), true);
  assert.equal(allInSlowRecovery({ ...source, enabled: false }), false);
  assert.equal(allInSlowRecovery({ ...source, slow_recovery_count: 1 }), false);
  assert.equal(allInSlowRecovery({ enabled: true, node_count: 0, slow_recovery_count: 0 }), false);
});
