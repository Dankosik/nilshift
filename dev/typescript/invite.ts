import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { setTimeout as wait } from "node:timers/promises";
import createClient from "openapi-fetch";
import type { paths } from "./invitations.js";
import type { paths as mailPaths } from "./invitations-jobs.js";
import { newIdempotencyParams, nextAction } from "./idempotency.ts";

const [, , baseUrl, team, account, scenario] = process.argv;
assert.ok(team && account);
const budget = AbortSignal.timeout(10_000);
const client = createClient<paths & mailPaths>({
  baseUrl,
  headers: { Authorization: "Bearer " + readFileSync(0, "utf8") },
  redirect: "error",
  signal: budget,
});

const params = newIdempotencyParams();
const body = { email: "alex@example.test" };

function submit() {
  return client.POST("/v1/invitations", { params, body });
}

const created = await submit();
assert.equal(created.response.status, 201);
assert.ok(created.data);
assert.equal(created.response.headers.get("Location"), "/v1/invitations/" + created.data.id);

const replay = await submit();
assert.equal(replay.response.status, 201);
assert.equal(replay.data?.id, created.data.id);

const changed = await client.POST("/v1/invitations", { params, body: { email: "second@example.test" } });
assert.equal(changed.response.status, 422);
assert.equal(nextAction(changed.response.status, changed.error), "check-original-intent");

function newResend(id: string) {
  return {
    team, account,
    operation: "/v1/invitations/{id}/resends",
    params: { ...newIdempotencyParams(), path: { id } },
  } as const;
}

type Resend = ReturnType<typeof newResend>;
type Recovery = { window?: AbortSignal; receiptsIntact: boolean; budget: AbortSignal };
type Transport = (request: Request) => Promise<Response>;

class LostReply extends Error {}

function resend(command: Resend, signal = budget, transport: Transport = fetch) {
  return client.POST(command.operation, {
    params: command.params,
    signal,
    async fetch(request) {
      try {
        return await transport(request);
      } catch (error) {
        if (error instanceof TypeError) throw new LostReply();
        throw error;
      }
    },
  });
}

async function recover(command: Resend, recovery: Recovery, transport?: Transport) {
  if (!recovery.window || !recovery.receiptsIntact || command.team !== team || command.account !== account) {
    return "reconcile";
  }
  const signal = AbortSignal.any([recovery.window, recovery.budget]);
  for (let delay = 25; !signal.aborted; delay *= 2) {
    try {
      await wait(delay * (1 + Math.random()), undefined, { signal });
      if (signal.aborted || !recovery.receiptsIntact) break;
      const result = await resend(command, signal, transport);
      const { status } = result.response;
      if (status === 202 && result.data) return result;
      if (result.error?.status !== status) break;
      const { code } = result.error;
      if (status === 403 && code === "forbidden") return "stop";
      if ((status === 429 && code === "rate_limited") || (status === 503 && code === "unavailable")) continue;
      const action = nextAction(status, result.error);
      if (action !== "wait" && action !== "recover-original") return action;
    } catch (error) {
      if (signal.aborted || error instanceof SyntaxError || error instanceof TypeError) break;
      if (!(error instanceof LostReply)) throw error;
    }
  }
  return "reconcile";
}

const original = newResend(created.data.id);
const fixture: Recovery = { window: new AbortController().signal, receiptsIntact: true, budget };

function acceptance(reply: Awaited<ReturnType<typeof resend>>) {
  assert.equal(reply.response.status, 202);
  assert.ok(reply.data);
  assert.equal(reply.data.invitation_id, original.params.path.id);
  assert.match(reply.data.request_id, /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
  assert.equal(reply.response.headers.get("Location"), created.response.headers.get("Location"));
  return reply.data;
}

if (scenario === "two-intents") {
  const accepted = acceptance(await resend(original));

  const other = await resend(newResend(created.data.id));
  assert.equal(other.response.status, 429);
  assert.equal(other.error?.status, 429);
  assert.equal(other.error.code, "rate_limited");

  assert.deepEqual(acceptance(await resend(original)), accepted);
  process.stdout.write(accepted.request_id);
} else {
  await assert.rejects(resend(original), LostReply);
  const recovered = await recover(original, fixture);
  assert.ok(typeof recovered !== "string");
  process.stdout.write(acceptance(recovered).request_id);
}

if (scenario === "two-intents") {
  const noPost = async () => assert.fail("automatic resend must stop for reconciliation");
  for (const unsafe of [
    { ...fixture, window: undefined },
    { ...fixture, window: AbortSignal.abort() },
    { ...fixture, receiptsIntact: false },
    { ...fixture, budget: AbortSignal.abort() },
  ]) {
    assert.equal(await recover(original, unsafe, noPost), "reconcile");
  }
  assert.equal(await recover({ ...original, team: crypto.randomUUID() }, fixture, noPost), "reconcile");
  assert.equal(await recover({ ...original, account: crypto.randomUUID() }, fixture, noPost), "reconcile");

  for (const status of [403, 422]) {
    let attempts = 0;
    const outcome = await recover(original, fixture, async () => {
      assert.equal(++attempts, 1);
      const body = new ReadableStream({ start(controller) { controller.error(new TypeError("terminated")); } });
      return new Response(body, { status });
    });
    assert.equal(attempts, 1);
    assert.equal(outcome, "reconcile");
  }

  for (const [status, problemStatus, code, expected] of [
    [403, 403, "forbidden", "stop"],
    [422, 422, "idempotency_payload_mismatch", "check-original-intent"],
    [503, 503, "future_code", "reconcile"],
    [429, 503, "rate_limited", "reconcile"],
    [503, 503, "rate_limited", "reconcile"],
    [500, 500, "internal", "reconcile"],
  ] as const) {
    let attempts = 0;
    const outcome = await recover(original, fixture, async () => {
      assert.equal(++attempts, 1);
      return Response.json({ status: problemStatus, code, title: code }, { status });
    });
    assert.equal(attempts, 1);
    assert.equal(outcome, expected);
  }
}
