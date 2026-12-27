import assert from "node:assert/strict";
import { test } from "node:test";
import { nextAction } from "./idempotency.ts";

test("recovery requires a consistent response and a known status and code", () => {
  for (const [status, code, action] of [
    [500, "outcome_unknown", "recover-original"],
    [409, "idempotency_in_progress", "wait"],
    [409, "version_conflict", "read-and-resolve"],
    [422, "idempotency_payload_mismatch", "check-original-intent"],
  ] as const) {
    assert.equal(nextAction(status, { status, code }), action);
    assert.equal(nextAction(503, { status, code }), "reconcile");
    assert.equal(nextAction(503, { status: 503, code }), "reconcile");
    assert.equal(nextAction(status, { status, code: "unknown" }), "reconcile");
    assert.equal(nextAction(status), "reconcile");
  }
});
