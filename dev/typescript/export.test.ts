import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type RequestListener, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";

const id = "019a0000-0000-7000-8000-000000000002";
const location = "/v1/ticket-exports/" + id;
const token = "synthetic-ticket-credential";

function reply(res: ServerResponse, status: number, body: object, delay?: string) {
  if (delay) res.setHeader("Retry-After", delay);
  if (status === 202) res.setHeader("Location", location);
  res.writeHead(status, { "Content-Type": status >= 400 ? "application/problem+json" : "application/json" });
  res.end(JSON.stringify(body));
}

async function setup(t: TestContext, handle: RequestListener) {
  const dir = mkdtempSync(join(tmpdir(), "ticket-export-"));
  const file = join(dir, "intent.json");
  const requests: string[] = [];
  const server = createServer((req, res) => {
    requests.push(req.method + " " + req.url);
    handle(req, res);
  });
  t.after(() => {
    server.close();
    rmSync(dir, { recursive: true });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const addr = server.address();
  assert.ok(addr && typeof addr !== "string");
  const identity = ["http://127.0.0.1:" + addr.port, "tenant", "issuer", "alice"];

  let cancel: () => void;
  function run(action: string, budget = 10000, scope = identity) {
    return new Promise<string>((resolve, reject) => {
      const child = execFile(process.execPath, ["export.ts", action, dir, ...scope, String(budget)],
        { cwd: import.meta.dirname, timeout: 15000 }, (err, stdout, stderr) => {
          if (err) return reject(err);
          assert.equal(stderr, "");
          assert.ok(!stdout.includes(token));
          resolve(stdout.trim());
        });
      cancel = () => child.kill("SIGINT");
      child.stdin!.end(token);
    });
  }

  return { dir, file, requests, identity, run, server, cancel: () => cancel(),
    read: () => JSON.parse(readFileSync(file, "utf8")),
    write: (record: unknown) => writeFileSync(file, JSON.stringify(record)),
  };
}

test("forbidden, conflicts and uncertain responses persist a stop across new sessions", async (t) => {
  for (const [status, code, bodyStatus] of [
    [403, "forbidden"], [422, "idempotency_payload_mismatch"], [499, "request_canceled"], [500, "internal"],
    [500, "new_code"], [503, "dependency_unavailable"], [504, "timeout"], [500, "outcome_unknown", 503],
  ] as const) {
    const site = await setup(t, (_, res) => {
      if (site.requests.length === 1) reply(res, status, { status: bodyStatus ?? status, code });
      else reply(res, 202, { export_id: id }, "60");
    });
    assert.equal(await site.run("start"), "reconcile");
    assert.equal(site.read().decision, "stopped");
    assert.equal(await site.run("resume"), "reconcile");
    assert.deepEqual(site.requests, ["POST /v1/ticket-exports"]);
  }
});

test("a broken 202 permits the original replay, a 410 on the saved path preserves success", async (t) => {
  const keys: string[] = [];
  const site = await setup(t, (req, res) => {
    if (req.method === "POST") {
      keys.push(String(req.headers["idempotency-key"]));
      if (keys.length > 1) return reply(res, 202, { export_id: id }, "1");
      res.writeHead(202, { Location: location, "Retry-After": "1", "Content-Length": 100, Connection: "close" });
      return res.end('{"export_id":');
    }
    if (req.url === location) return ready(res, location + "/file");
    reply(res, 410, { status: 410, code: "gone" });
  });
  assert.equal(await site.run("start"), "paused");
  assert.equal(site.read().decision, "awaiting");
  assert.equal(await site.run("resume"), "succeeded expired");
  assert.deepEqual(keys, Array(2).fill(JSON.stringify(site.read().key)));
  assert.deepEqual(site.requests, [
    "POST /v1/ticket-exports", "POST /v1/ticket-exports", "GET " + location, "GET " + location + "/file",
  ]);
  assert.ok(!existsSync(join(site.dir, "tickets.csv")));
});

test("overlapping resume cannot replace the accepted link", { timeout: 15000 }, async (t) => {
  const site = await setup(t, (_, res) => {
    if (site.requests.length > 1) reply(res, 503, { status: 503, code: "dependency_unavailable" });
  });
  const first = once(site.server, "request");
  const running = site.run("start");
  const [, res] = await first;
  const other = await site.run("resume");
  reply(res, 202, { export_id: id }, "60");
  assert.equal(await running, "paused");
  assert.equal(other, "reconcile");
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports"]);
  assert.equal(site.read().location, location);
});

test("a failed stop write cannot revive a refused POST after repair", async (t) => {
  const site = await setup(t, (_, res) => {
    if (site.requests.length === 1) {
      mkdirSync(site.file + ".tmp");
      return reply(res, 403, { status: 403, code: "forbidden" });
    }
    reply(res, 202, { export_id: id }, "60");
  });
  assert.equal(await site.run("start"), "local-error");
  rmSync(site.file + ".tmp", { recursive: true });
  assert.equal(await site.run("resume"), "reconcile");
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports"]);
});

test("interrupted replacement keeps the old intent, cancellation after replacement keeps the link", async (t) => {
  let original: object = {};
  const site = await setup(t, (req, res) => {
    if (site.requests.length === 1) {
      original = site.read();
      mkdirSync(site.file + ".tmp");
    }
    if (req.method === "POST") return reply(res, 202, { export_id: id }, "1");
    if (site.requests.length === 3) return site.cancel();
    reply(res, 200, { status: "failed", failure_code: "execution_lost" });
  });
  assert.equal(await site.run("start"), "local-error");
  assert.deepEqual(site.read(), original);
  rmSync(site.file + ".tmp", { recursive: true });
  assert.equal(await site.run("resume"), "paused");
  const { retry_at, ...linked } = site.read();
  assert.ok(Number.isSafeInteger(retry_at));
  assert.deepEqual(linked, { ...original, decision: "linked", location });
  assert.equal(await site.run("resume"), "failed execution_lost");
  assert.deepEqual(site.requests, [
    "POST /v1/ticket-exports", "POST /v1/ticket-exports", "GET " + location, "GET " + location,
  ]);
  assert.deepEqual(readdirSync(site.dir), ["intent.json"]);
  assert.ok(!readFileSync(site.file, "utf8").includes(token));
});

test("no new command when recovery data is absent or unreadable", async (t) => {
  const site = await setup(t, (_, res) => res.end());
  assert.equal(await site.run("resume"), "local-error");
  writeFileSync(site.file, '{"key":');
  assert.equal(await site.run("resume"), "local-error");
  assert.equal(await site.run("start"), "local-error");
  assert.deepEqual(site.requests, []);
});

test("network requests also spend the active budget", async (t) => {
  const site = await setup(t, (req, res) => {
    if (req.method === "POST") return reply(res, 202, { export_id: id }, "1");
  });
  assert.equal(await site.run("start", 2500), "paused");
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports", "GET " + location]);
  assert.equal(site.read().location, location);
});

test("unknown outcome and in-progress replays pause and keep the first request", async (t) => {
  const keys: string[] = [];
  const times: number[] = [];
  const site = await setup(t, (req, res) => {
    keys.push(String(req.headers["idempotency-key"]));
    times.push(Date.now());
    if (times.length === 1) reply(res, 500, { status: 500, code: "outcome_unknown" });
    else if (times.length === 2) reply(res, 409, { status: 409, code: "idempotency_in_progress" }, "1");
    else reply(res, 401, { status: 401, code: "unauthorized" });
  });
  assert.equal(await site.run("start"), "authenticate");
  const intent = site.read();
  assert.equal(intent.replay_until - intent.first_send, 86400000);
  assert.deepEqual(keys, Array(3).fill(JSON.stringify(intent.key)));
  assert.ok(times[1]! >= times[0]! + 1000 && times[2]! >= times[1]! + 1000);
  for (const [i] of site.identity.entries()) {
    const changed = site.identity.with(i, "different");
    if (i === 0) changed[0] = "https://example.invalid";
    assert.equal(await site.run("resume", 10000, changed), "reconcile");
  }
  assert.equal(keys.length, 3);
  assert.equal(await site.run("resume"), "authenticate");
  assert.deepEqual(keys, Array(4).fill(JSON.stringify(intent.key)));
});

test("replay expires during a wait even when a newer client offers longer recovery", async (t) => {
  let login = true;
  const site = await setup(t, (_, res) => {
    if (login) reply(res, 401, { status: 401, code: "unauthorized" });
    else reply(res, 409, { status: 409, code: "idempotency_in_progress" }, "5");
  });
  assert.equal(await site.run("start"), "authenticate");
  login = false;
  const saved = site.read();
  saved.replay_until = Date.now() + 4500;
  site.write(saved);
  assert.equal(await site.run("resume"), "reconcile");
  assert.equal(site.read().replay_until, saved.replay_until);
  assert.equal(site.read().decision, "stopped");
  for (const replay_until of [undefined, "unknown", Date.now() - 1, saved.first_send + 86400001]) {
    site.write({ ...saved, replay_until });
    assert.equal(await site.run("resume"), "reconcile");
    assert.equal(site.read().decision, "stopped");
  }
  assert.equal(site.requests.length, 2);
});

test("accepted and pending respect Retry-After even after a restart past the POST deadline", async (t) => {
  const times: number[] = [];
  const site = await setup(t, (_, res) => {
    times.push(Date.now());
    if (times.length === 1) reply(res, 202, { export_id: id }, "1");
    else if (times.length === 2) reply(res, 200, { status: "pending" }, "1");
    else reply(res, 200, { status: "failed", failure_code: "execution_lost" });
  });
  assert.equal(await site.run("start", 900), "paused");
  const saved = site.read();
  assert.equal(saved.location, location);
  site.write({ ...saved, first_send: 1, replay_until: 86400001 });
  assert.equal(await site.run("resume"), "failed execution_lost");
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports", "GET " + location, "GET " + location]);
  assert.ok(times[1]! >= times[0]! + 1000 && times[2]! >= times[1]! + 1000);
});

test("bad delays suspend polling, an unknown state stops recovery", async (t) => {
  const site = await setup(t, (_, res) => {
    switch (site.requests.length) {
      case 1: return reply(res, 202, { export_id: id }, "1.5");
      case 2: return reply(res, 200, { status: "pending" }, "0");
      default: return reply(res, 200, { status: "unknown" });
    }
  });
  assert.equal(await site.run("start"), "paused");
  assert.equal(await site.run("resume"), "paused");
  assert.equal(await site.run("resume"), "reconcile");
  assert.equal(site.read().decision, "stopped");
  assert.equal(site.read().location, location);
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports", "GET " + location, "GET " + location]);
});

function ready(res: ServerResponse, download_path: string) {
  reply(res, 200, {
    status: "succeeded", snapshot_at: "2026-12-26T14:00:00Z", finalized_at: "2026-12-26T14:00:10Z",
    result: { availability: "available", expires_at: "2026-12-27T14:00:10Z", download_path },
  });
}

test("a temporary read failure can resume by GET without reopening creation", async (t) => {
  const site = await setup(t, (req, res) => {
    if (req.method === "POST") return reply(res, 202, { export_id: id }, "1");
    if (site.requests.length === 2) return reply(res, 504, { status: 504, code: "timeout" });
    if (req.url === location) return ready(res, location + "/file");
    if (site.requests.length === 4) return reply(res, 503, { status: 503, code: "dependency_unavailable" });
    reply(res, 410, { status: 410, code: "gone" });
  });
  assert.equal(await site.run("start"), "paused");
  assert.equal(await site.run("resume"), "paused");
  assert.equal(await site.run("resume"), "succeeded expired");
  assert.deepEqual(site.requests, [
    "POST /v1/ticket-exports", "GET " + location, "GET " + location, "GET " + location + "/file",
    "GET " + location, "GET " + location + "/file",
  ]);
});

test("a conflicting download re-reads state, a truncated transfer leaves no CSV", async (t) => {
  const site = await setup(t, (req, res) => {
    if (req.method === "POST") return reply(res, 202, { export_id: id }, "1");
    if (req.url === location) return ready(res, location + "/file");
    if (site.requests.length === 3) return reply(res, 409, { status: 409, code: "conflict" });
    res.writeHead(200, {
      "Content-Length": "256", "Content-Type": "text/csv", "Content-Disposition": 'attachment; filename="tickets.csv"',
      Connection: "close",
    });
    res.end("partial");
  });
  assert.equal(await site.run("start"), "paused");
  assert.deepEqual(site.requests, [
    "POST /v1/ticket-exports", "GET " + location, "GET " + location + "/file",
    "GET " + location, "GET " + location + "/file",
  ]);
  assert.equal(site.read().location, location);
  assert.ok(!existsSync(join(site.dir, "tickets.csv")));
});

test("do not follow a foreign location, path or redirect, or a receipt for a different ID", async (t) => {
  const other = await setup(t, (_, res) => res.end());
  const foreign = other.identity[0] + location;
  for (const [status, target] of [[307, foreign], [202, foreign], [202, location + "1"]] as const) {
    const site = await setup(t, (_, res) => {
      res.writeHead(status, { Location: target, "Retry-After": "1" });
      res.end(JSON.stringify({ export_id: id }));
    });
    assert.equal(await site.run("start"), "reconcile");
    assert.equal(site.requests.length, 1);
  }
  const site = await setup(t, (req, res) => {
    if (req.method === "POST") return reply(res, 202, { export_id: id }, "1");
    ready(res, foreign + "/file");
  });
  assert.equal(await site.run("start"), "reconcile");
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports", "GET " + location]);
  assert.deepEqual(other.requests, []);
});

test("HTTP errors with HTML, broken bodies and malformed receipts cannot reopen POST", async (t) => {
  for (const [status, body, length] of [[503, "<html>gateway</html>"], [500, "{", 100], [202, "{"]] as const) {
    const site = await setup(t, (_, res) => {
      res.writeHead(status, { "Content-Length": length ?? body.length, Connection: "close" });
      res.end(body);
    });
    assert.equal(await site.run("start"), "reconcile");
    assert.equal(await site.run("resume"), "reconcile");
    assert.equal(site.requests.length, 1);
  }
});

test("unknown intent versions stop recovery without dispatch", async (t) => {
  const site = await setup(t, (_, res) => reply(res, 401, { status: 401, code: "unauthorized" }));
  assert.equal(await site.run("start"), "authenticate");
  const saved = site.read();
  assert.equal(saved.version, 1);
  site.write({ ...saved, version: 2 });
  assert.equal(await site.run("resume"), "reconcile");
  assert.deepEqual(site.requests, ["POST /v1/ticket-exports"]);
});
