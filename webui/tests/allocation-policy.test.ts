import assert from "node:assert/strict";
import test from "node:test";
import { allocationPolicies, allocationPolicyLabel, allocationPolicyHint } from "../src/features/platforms/constants.ts";

test("allocation policies keep the original default and have distinct labels and hints", () => {
  assert.deepEqual(allocationPolicies, [
    "BALANCED", "PREFER_LOW_LATENCY", "PREFER_IDLE_IP",
    "PREFER_UNUSED_IP", "ROUND_ROBIN_IP", "RANDOM_IP", "LEAST_CONNECTIONS",
  ]);
  assert.equal(new Set(Object.values(allocationPolicyLabel)).size, allocationPolicies.length);
  for (const policy of allocationPolicies) {
    assert.ok(allocationPolicyLabel[policy]);
    assert.ok(allocationPolicyHint[policy]);
  }
});
