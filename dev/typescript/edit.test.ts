import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import { test, type TestContext } from "node:test";
import { notesClient } from "./edit.ts";

const base = { revision: "7", title: "Draft" };
const receipt = { savedRevision: "8", href: "/v2/notes/42", replayed: true };

function json(body: unknown, status = 200) {
  return (res: ServerResponse) => {
    res.writeHead(status, { "Content-Type": status === 200 ? "application/json" : "application/problem+json" });
    res.end(JSON.stringify(body));
  };
}

async function site(t: TestContext) {
  const replies: ((res: ServerResponse) => void)[] = [];
  const requests: { method?: string; url?: string; token?: string; keys?: string[]; body: string }[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    req.setEncoding("utf8");
    for await (const chunk of req) body += chunk;
    requests.push({
      method: req.method, url: req.url, token: req.headers.authorization,
      keys: req.headersDistinct["idempotency-key"], body,
    });
    const reply = replies.shift();
    assert.ok(reply, "Unexpected request");
    reply(res);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.close(); server.closeAllConnections(); });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const baseUrl = "http://127.0.0.1:" + address.port;
  const session = { account: "editor", workspace: "team", token: "first-session" };
  const editor = { trustedOrigins: [baseUrl], baseUrl, id: "42", session: () => session };
  function hold() {
    return new Promise<ServerResponse>(resolve => replies.push(resolve));
  }
  return { requests, replies, session, editor, hold };
}

test("a broken 200 body leaves the frozen command available across instances", async t => {
  const first = await site(t);
  const second = await site(t);
  const client = notesClient(first.editor);
  const form = { base: { ...base, revision: "9007199254740993" }, title: "  Ж\n" };
  const { snapshot, save } = client.prepare(form.base, form.title);
  assert.ok(!snapshot.includes(first.session.token));
  const expected = { ...receipt, savedRevision: "9007199254740994" };
  first.replies.push(res => {
    const wire = JSON.stringify(expected);
    res.writeHead(200, { "Content-Length": wire.length + 1, Connection: "close" });
    res.end(wire);
  });
  form.base.revision = "9";
  form.title = "New draft";
  assert.deepEqual(await save(), { action: "recover-original", status: 200 });
  assert.throws(save, /already attempted/);
  assert.equal(first.requests.length, 1);
  const sent = first.requests[0]!;
  assert.equal(sent.method, "POST");
  assert.equal(sent.url, "/v2/notes/42/rename");
  assert.equal(sent.keys?.length, 1);
  assert.match(sent.keys[0]!, /^"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"$/);
  assert.equal(sent.body, JSON.stringify({ expected: "9007199254740993", title: "  Ж\n" }));
  assert.equal(sent.token, "Bearer first-session");

  const editor = { ...second.editor, trustedOrigins: [first.editor.baseUrl, second.editor.baseUrl] };
  const renewed = notesClient(editor);
  assert.equal((await notesClient(second.editor).recover(snapshot, "known")).action, "stop");
  assert.equal((await renewed.recover(snapshot, "unknown")).action, "stop");
  for (const change of [{ account: "another" }, { workspace: "another" }]) {
    const other = notesClient({ ...editor, session: () => ({ ...second.session, ...change }) });
    assert.equal((await other.recover(snapshot, "known")).action, "stop");
  }
  const expired = JSON.stringify({ ...JSON.parse(snapshot), deadline: Date.now() - 1 });
  assert.equal((await renewed.recover(expired, "known")).action, "stop");
  const extended = JSON.stringify({ ...JSON.parse(snapshot), deadline: Date.now() + 60_000 });
  assert.equal((await renewed.recover(extended, "known")).action, "stop");
  const missingStart = JSON.stringify({ ...JSON.parse(snapshot), firstSend: undefined });
  assert.equal((await renewed.recover(missingStart, "known")).action, "stop");
  assert.equal(second.requests.length, 0);
  second.session.token = "renewed";
  second.replies.push(json(expected));
  assert.deepEqual(await renewed.recover(snapshot, "known"), { action: "saved", status: 200, receipt: expected });
  assert.deepEqual(second.requests, [{ ...sent, token: "Bearer renewed" }]);
  assert.equal(form.title, "New draft");
});

test("a missing body leaves the result unknown and a changed session hides a late receipt", async t => {
  const { editor, replies, requests, session, hold } = await site(t);
  const client = notesClient(editor);
  replies.push(res => res.end());
  const { snapshot, save } = client.prepare(base, "Title");
  assert.equal((await save()).action, "recover-original");
  const late = hold();
  const recovering = client.recover(snapshot, "known");
  const response = await late;
  session.workspace = "other";
  json(receipt)(response);
  assert.deepEqual(await recovering, { action: "stop" });
  assert.equal(requests.length, 2);
});

test("the last revision is readable but cannot be the base of another save", async t => {
  const { editor, replies, requests } = await site(t);
  const client = notesClient(editor);
  const last = { revision: "9223372036854775807", title: "Final" };
  replies.push(
    json({ ...receipt, savedRevision: last.revision, replayed: false }),
    json(last),
  );
  const allowed = client.prepare({ ...base, revision: "9223372036854775806" }, last.title);
  assert.equal((await allowed.save()).action, "saved");
  const read = await client.read();
  assert.equal(read.action, "current");
  assert.deepEqual(read.note, last);
  const invalid = client.prepare(read.note, "Overflow");
  assert.equal((await invalid.save()).action, "reconcile");
  assert.equal((await client.recover(invalid.snapshot, "known")).action, "reconcile");
  assert.deepEqual(requests.map(r => r.method), ["POST", "GET"]);
});

test("invalid serialized keys and titles stop before recovery", async t => {
  const { editor, replies, requests } = await site(t);
  const client = notesClient(editor);
  const { snapshot } = client.prepare(base, "Ж".repeat(256));
  replies.push(json(receipt));
  for (const change of [
    { key: '"00000000-0000-0000-0000-000000000000"' },
    { title: "" }, { title: "a\0b" }, { title: "Ж".repeat(257) }, { title: "\ud800" },
  ]) {
    const invalid = JSON.stringify({ ...JSON.parse(snapshot), ...change });
    assert.equal((await client.recover(invalid, "known")).action, "reconcile");
  }
  assert.equal(requests.length, 0);
  assert.equal((await client.recover(snapshot, "known")).action, "saved");
});

test("a conflict preserves the reviewed base until an explicit new decision", async t => {
  const { editor, replies, requests } = await site(t);
  const client = notesClient(editor);
  const original = client.prepare(base, "My draft");
  const next = { revision: "8", title: "Another editor" };
  replies.push(json({ status: 409, code: "version_conflict", title: "Review" }, 409), json(next));
  assert.equal((await original.save()).action, "read-and-resolve");
  assert.equal(requests.length, 1);
  assert.equal((await client.read()).action, "current");
  assert.deepEqual(client.current, next);
  assert.deepEqual(JSON.parse(original.snapshot).base, base);
  assert.equal(JSON.parse(original.snapshot).title, "My draft");
  assert.deepEqual(requests.map(r => r.method), ["POST", "GET"]);
  replies.push(json({ ...receipt, savedRevision: "9", replayed: false }));
  assert.equal((await client.prepare(client.current, "Reviewed").save()).action, "saved");
  assert.notDeepEqual(requests[0]!.keys, requests[2]!.keys);
  assert.equal(requests[2]!.body, JSON.stringify({ expected: "8", title: "Reviewed" }));
});

test("confirmation closes only this save and a failed refresh needs only a GET", async t => {
  const { editor, replies, requests, hold, session } = await site(t);
  const client = notesClient(editor);
  const pending = hold();
  const save = client.prepare(base, "Original").save();
  const delayed = hold();
  await pending;
  const read = client.read();
  await delayed;
  const latest = { revision: "9", title: "Current" };
  replies.push(json(latest));
  await client.read();
  const newer = client.prepare(latest, "Unsubmitted");
  json(base)(await delayed);
  await read;
  json(receipt)(await pending);
  assert.deepEqual(await save, { action: "saved", status: 200, receipt });
  assert.deepEqual(client.current, latest);
  replies.push(res => res.destroy(), json(latest));
  assert.equal((await client.read()).action, "read-again");
  assert.equal((await client.read()).action, "current");
  assert.equal(JSON.parse(newer.snapshot).title, "Unsubmitted");
  assert.deepEqual(requests.map(r => r.method), ["POST", "GET", "GET", "GET", "GET"]);
  for (const request of requests.slice(1)) {
    assert.equal(request.url, receipt.href);
    assert.equal(request.keys, undefined);
  }
  const late = hold();
  const old = client.read();
  const response = await late;
  session.account = "other";
  json(latest)(response);
  assert.equal((await old).action, "stop");
  assert.equal(client.current, undefined);
  assert.equal((await newer.save()).action, "stop");
  assert.equal(requests.length, 6);
});

test("untrusted links, redirects and malformed receipts require reconciliation", async t => {
  const { editor, replies, requests } = await site(t);
  const other = await site(t);
  assert.throws(() => notesClient({ ...editor, baseUrl: other.editor.baseUrl }));
  const client = notesClient(editor);
  replies.push(
    json({ ...receipt, href: "/v2/notes/43" }),
    json({ ...receipt, href: other.editor.baseUrl + receipt.href }),
    json({ ...receipt, replayed: undefined }),
    json({ ...receipt, replayed: "false" }),
    json({ ...receipt, savedRevision: "9" }),
    json({ ...receipt, savedRevision: 8 }),
    res => res.end("{"),
    res => res.writeHead(307, { Location: other.editor.baseUrl }).end(),
  );
  const count = replies.length;
  for (let i = 0; i < count; i++) {
    assert.equal((await client.prepare(base, "Title").save()).action, "reconcile");
    assert.equal(requests.length, i + 1);
  }
  assert.equal(other.requests.length, 0);
});

test("only a matching status and code authorize recovery", async t => {
  const { editor, replies, requests } = await site(t);
  const client = notesClient(editor);
  for (const [status, code, action, problemStatus = status] of [
    [401, "unauthorized", "sign-in"], [403, "forbidden", "stop"], [404, "not_found", "stop"],
    [400, "invalid_request", "correct-input"], [408, "request_timeout", "reconcile"],
    [409, "idempotency_in_progress", "wait"], [409, "version_conflict", "reconcile", 500],
    [409, "unknown", "reconcile"], [422, "idempotency_payload_mismatch", "check-original-intent"],
    [500, "internal", "reconcile"], [503, "unavailable", "reconcile"], [504, "timeout", "reconcile"],
    [503, "outcome_unknown", "reconcile", 500], [500, "outcome_unknown", "recover-original"],
  ] as const) {
    const count = requests.length;
    replies.push(json({ status: problemStatus, code, title: "Problem" }, status));
    const attempt = client.prepare(base, "Title");
    assert.deepEqual(await attempt.save(), { action, status });
    assert.equal(requests.length, count + 1);
    if (action === "recover-original") {
      const saved = { ...receipt, replayed: false };
      replies.push(json(saved));
      assert.deepEqual(await client.recover(attempt.snapshot, "known"), { action: "saved", status: 200, receipt: saved });
      assert.deepEqual(requests.at(-1), requests.at(-2));
    }
  }
});

test("read maps auth and refusal errors and rejects malformed notes", async t => {
  const { editor, replies } = await site(t);
  const client = notesClient(editor);
  for (const [reply, want] of [
    [json({ status: 401, code: "unauthorized", title: "Auth" }, 401), { action: "sign-in", status: 401 }],
    [json({ status: 403, code: "forbidden", title: "Denied" }, 403), { action: "stop", status: 403 }],
    [json({ status: 404, code: "not_found", title: "Missing" }, 404), { action: "stop", status: 404 }],
    [json({ status: 503, code: "unavailable", title: "Busy" }, 503), { action: "read-again", status: 503 }],
    [json({ revision: "0", title: "Bad" }), { action: "reconcile", status: 200 }],
    [json({ revision: "7", title: "" }), { action: "reconcile", status: 200 }],
  ] as const) {
    replies.push(reply);
    assert.deepEqual(await client.read(), want);
  }
});
