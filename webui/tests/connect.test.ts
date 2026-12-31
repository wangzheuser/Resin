import assert from "node:assert/strict";
import test from "node:test";
import { connectRates } from "../src/features/dashboard/connect.ts";

test("CONNECT rates separate unavailable backups, dial failures and transfer outcomes", () => {
  const stats = { requests: 10, first_dials: 9, first_ok: 5, failovers: 3, second_dials: 2,
    second_ok: 1, bidirectional: 4, canceled: 1 };
  assert.deepEqual(connectRates(stats), {
    first: [5, 9], failover: [1, 3], second: [1, 2], final: [6, 9], transfer: [4, 10], canceled: [1, 10],
  });
});
