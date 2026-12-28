import assert from "node:assert/strict";
import { test } from "node:test";
import { nextAction, replayTimeLeft } from "./idempotency.ts";

test("recovery stays within the original window and the current guarantee", () => {
  const saved = { firstSend: 100, deadline: 150 };
  assert.equal(replayTimeLeft(saved, 50, 100), 50);
  assert.equal(replayTimeLeft(saved, 500, 149), 1);
  assert.equal(replayTimeLeft(saved, 500, 150), 0);
  assert.equal(replayTimeLeft(saved, 50, 99), 0);
  assert.equal(replayTimeLeft(saved, 49, 110), 0);
  assert.equal(replayTimeLeft({ ...saved, firstSend: NaN }, 50, 110), 0);
  assert.equal(replayTimeLeft({ ...saved, deadline: Infinity }, 50, 110), 0);
});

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
