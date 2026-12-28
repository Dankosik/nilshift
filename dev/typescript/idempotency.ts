export function newIdempotencyParams() {
  return { header: { "Idempotency-Key": JSON.stringify(crypto.randomUUID()) } };
}

export function replayTimeLeft(
  { firstSend, deadline }: { firstSend: number; deadline: number },
  windowMs: number,
  now: number,
) {
  if (!Number.isSafeInteger(firstSend) || !Number.isSafeInteger(deadline) ||
      !Number.isSafeInteger(windowMs) || !Number.isSafeInteger(now) ||
      firstSend > now || now >= deadline || deadline - firstSend > windowMs) return 0;
  return deadline - now;
}

type RecoveryProblem = { status: number; code: string };

export function nextAction(responseStatus: number, problem?: RecoveryProblem) {
  if (!problem || problem.status !== responseStatus) return "reconcile";
  if (responseStatus === 500 && problem.code === "outcome_unknown") return "recover-original";
  if (responseStatus === 409 && problem.code === "idempotency_in_progress") return "wait";
  if (responseStatus === 409 && problem.code === "version_conflict") return "read-and-resolve";
  if (responseStatus === 422 && problem.code === "idempotency_payload_mismatch") return "check-original-intent";
  return "reconcile";
}
