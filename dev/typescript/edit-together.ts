import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { notesClient } from "./edit.ts";

const [, , first, second, id] = process.argv;
assert.ok(first && second && id);
const trustedOrigins = [first, second];
const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]();

async function receive(): Promise<string> {
  const line = await lines.next();
  assert.ok(!line.done);
  return line.value;
}

const alice = { account: "alice", workspace: "1", token: await receive() };
const bob = { account: "bob", workspace: "1", token: await receive() };
const a = notesClient({ trustedOrigins, baseUrl: first, id, session: () => alice });
const b = notesClient({ trustedOrigins, baseUrl: second, id, session: () => bob });
const initial = { action: "current", status: 200, note: { revision: "7", title: "Draft" } };
assert.deepEqual(await a.read(), initial);
assert.deepEqual(await b.read(), initial);
assert.ok(a.current && b.current);
const a1 = a.prepare(a.current, "Accepted");
const b1 = b.prepare(b.current, "Done");
const pending = a1.snapshot;
assert.deepEqual(await a1.save(), { action: "recover-original", status: undefined });
console.log("lost");

assert.equal(await receive(), "submit");
assert.deepEqual(await b1.save(), { action: "read-and-resolve", status: 409 });
console.log("conflict");

assert.equal(await receive(), "review");
assert.deepEqual(await b.read(), { action: "current", status: 200, note: { revision: "8", title: "Accepted" } });
const b2 = b.prepare(b.current, "Done");
assert.ok(JSON.parse(b1.snapshot).key !== JSON.parse(b2.snapshot).key);
const href = "/v2/notes/" + id;
assert.deepEqual(await b2.save(), {
  action: "saved", status: 200, receipt: { savedRevision: "9", replayed: false, href },
});
console.log("saved");

const decision = await receive();
const restored = notesClient({ trustedOrigins, baseUrl: second, id, session: () => alice });
const result = await restored.recover(pending, "known");
if (decision === "revoked") {
  assert.deepEqual(result, { action: "stop", status: 403 });
} else {
  assert.equal(decision, "recover");
  assert.deepEqual(result, {
    action: "saved", status: 200, receipt: { savedRevision: "8", replayed: true, href },
  });
  assert.deepEqual(await restored.read(), { action: "current", status: 200, note: { revision: "9", title: "Done" } });
}
console.log("finished");
