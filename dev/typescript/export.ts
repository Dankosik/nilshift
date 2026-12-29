import { readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import createClient from "openapi-fetch";
import type { components, paths } from "./tickets.js";
import { nextAction, replayTimeLeft } from "./idempotency.ts";

type Intent = {
  version: 1;
  owner: { api: string; tenant: string; issuer: string; subject: string };
  key: string;
  body: components["schemas"]["StartTicketExportRequest"];
  first_send: number;
  replay_until: number;
  decision: "awaiting" | "linked" | "stopped";
  location?: string;
  retry_at?: number;
};

const replayWindow = 86_400_000;

function replace(path: string, value: string | Uint8Array) {
  writeFileSync(path + ".tmp", value, { mode: 0o600, flush: true });
  renameSync(path + ".tmp", path);
}

function uuid(value: unknown): value is string {
  return typeof value === "string" && /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(value)
    && value !== "00000000-0000-0000-0000-000000000000";
}

let lockToRelease: string | undefined;

async function run() {
  const [action, dir, api, tenant, issuer, subject, budget = "10000"] = process.argv.slice(2);
  if (!dir || !api || !tenant || !issuer || !subject || new URL(api).origin !== api) return "reconcile";
  const owner = { api, tenant, issuer, subject };
  const path = join(dir, "intent.json");
  const lock = path + ".lock";
  try {
    writeFileSync(lock, "", { flag: "wx", mode: 0o600, flush: true });
    lockToRelease = lock;
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "EEXIST") return "reconcile";
    throw error;
  }

  let intent: Intent;
  if (action === "start") {
    const now = Date.now();
    intent = {
      version: 1, owner, key: crypto.randomUUID(), body: { format: "csv", filters: { status: "closed" } },
      first_send: now, replay_until: now + replayWindow, decision: "awaiting",
    };
    writeFileSync(path, JSON.stringify(intent), { flag: "wx", mode: 0o600, flush: true });
  } else if (action === "resume") {
    intent = JSON.parse(readFileSync(path, "utf8"));
    if (intent.version !== 1 || !isDeepStrictEqual(intent.owner, owner) || intent.decision === "stopped") return "reconcile";
  } else {
    return "reconcile";
  }

  function stop() {
    intent.decision = "stopped";
    try {
      replace(path, JSON.stringify(intent));
    } catch (error) {
      lockToRelease = undefined;
      throw error;
    }
    return "reconcile";
  }

  function refused(response: Response, error?: components["schemas"]["Problem"]) {
    if (response.status === 401 && error?.status === 401 && error.code === "unauthorized") return "authenticate";
    if (intent.decision === "linked" && error?.status === response.status) {
      if (error.status === 503 && (error.code === "unavailable" || error.code === "dependency_unavailable")) return "paused";
      if (error.status === 504 && error.code === "timeout") return "paused";
    }
    return stop();
  }

  const end = performance.now() + Number(budget);
  const cancel = new AbortController();
  process.once("SIGINT", () => cancel.abort());
  const signal = AbortSignal.any([cancel.signal, AbortSignal.timeout(Number(budget))]);
  const client = createClient<paths>({
    baseUrl: api, redirect: "manual", signal,
    headers: { Authorization: "Bearer " + readFileSync(0, "utf8") },
  });
  const status = intent.body?.filters?.status;
  if (!uuid(intent.key) || (status !== "open" && status !== "closed") ||
      !isDeepStrictEqual(intent.body, { format: "csv", filters: { status } })) return stop();

  function schedule(response: Response, fallback = "") {
    const seconds = response.headers.get("Retry-After") ?? fallback;
    const retry = Date.now() + Number(seconds) * 1000;
    const valid = /^[0-9]+$/.test(seconds) && Number(seconds) > 0 && Number.isSafeInteger(retry);
    intent.retry_at = valid ? retry : undefined;
    replace(path, JSON.stringify(intent));
    return valid;
  }

  let rechecked = false;
  while (!signal.aborted && performance.now() < end) {
    const now = Date.now();
    if (intent.decision === "awaiting" && (intent.location !== undefined ||
        !replayTimeLeft({ firstSend: intent.first_send, deadline: intent.replay_until }, replayWindow, now))) return stop();
    if (intent.retry_at !== undefined) {
      if (!Number.isSafeInteger(intent.retry_at)) return stop();
      const until = intent.decision === "awaiting" ? Math.min(intent.retry_at, intent.replay_until) : intent.retry_at;
      const delay = until - now;
      if (delay >= end - performance.now()) return "paused";
      if (delay > 0) {
        await wait(delay, undefined, { signal });
        continue;
      }
    }

    if (intent.decision === "awaiting") {
      let receivedStatus: number | undefined;
      const result = await client.POST("/v1/ticket-exports", {
        params: { header: { "Idempotency-Key": JSON.stringify(intent.key) } }, body: intent.body,
        fetch: async (request) => {
          const response = await fetch(request);
          receivedStatus = response.status;
          return response;
        },
      }).catch((error) => {
        if (receivedStatus === undefined || (receivedStatus === 202 && !(error instanceof SyntaxError))) throw error;
      });
      if (!result) return stop();
      const { response, data, error } = result;
      if (response.status === 202) {
        const location = response.headers.get("Location");
        if (!uuid(data?.export_id) || location !== "/v1/ticket-exports/" + data.export_id) return stop();
        intent.location = location;
        intent.decision = "linked";
        if (!schedule(response)) return "paused";
      } else {
        const next = nextAction(response.status, error);
        if (next !== "wait" && next !== "recover-original") return refused(response, error);
        if (!schedule(response, "1")) return "paused";
      }
      continue;
    }

    const id = intent.location?.slice("/v1/ticket-exports/".length);
    if (intent.decision !== "linked" || !uuid(id) || intent.location !== "/v1/ticket-exports/" + id) return stop();
    const params = { path: { id } };
    const { response, data, error } = await client.GET("/v1/ticket-exports/{id}", { params });
    if (response.status !== 200 || !data) return refused(response, error);
    if (data.status === "pending") {
      if (!schedule(response)) return "paused";
      continue;
    }
    if (data.status === "failed") {
      if (!["attempts_exhausted", "execution_lost", "result_too_large", "access_revoked"].includes(data.failure_code)) return stop();
      return "failed " + data.failure_code;
    }
    if (data.status !== "succeeded" || !data.result) return stop();
    const { availability, download_path, expires_at } = data.result;
    if (!["available", "expired", "unavailable"].includes(availability) || !Number.isFinite(Date.parse(expires_at))) {
      return stop();
    }
    if (download_path === undefined) return "succeeded " + availability + " " + new Date(expires_at).toISOString();
    if (availability !== "available" || download_path !== intent.location + "/file") return stop();

    const file = await client.GET("/v1/ticket-exports/{id}/file", { params, parseAs: "arrayBuffer" });
    const headers = file.response.headers;
    if (file.response.status === 409 && file.error?.status === 409 && file.error.code === "conflict") {
      if (rechecked) return "paused";
      rechecked = true;
      continue;
    }
    if (file.response.status === 410 && file.error?.status === 410 && file.error.code === "gone") {
      return "succeeded expired";
    }
    if (file.response.status !== 200 || !file.data) return refused(file.response, file.error);
    if (headers.get("Content-Length") !== String(file.data.byteLength) ||
        headers.get("Content-Disposition") !== 'attachment; filename="tickets.csv"' ||
        headers.get("Content-Type")?.split(";")[0] !== "text/csv") return stop();
    replace(join(dir, "tickets.csv"), new Uint8Array(file.data));
    return "succeeded downloaded";
  }
  return "paused";
}

try {
  const result = await run().finally(() => {
    if (lockToRelease) unlinkSync(lockToRelease);
  });
  console.log(result);
} catch (error) {
  if (error instanceof TypeError || error instanceof DOMException ||
      (error instanceof Error && error.name === "AbortError")) console.log("paused");
  else console.log("local-error");
}
