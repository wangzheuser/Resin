import assert from "node:assert/strict";
import test from "node:test";
import { healthPercent } from "../src/features/subscriptions/health.ts";

test("subscription health distinguishes missing samples from failed recoveries", () => {
  assert.equal(healthPercent(0, 0), "—");
  assert.equal(healthPercent(0, 12), "0.0%");
  assert.equal(healthPercent(2, 3), "66.7%");
});
