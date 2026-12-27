import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import createClient from "openapi-fetch";
import type { components, paths } from "./booking-internal-ownerapi.js";

type Page = components["schemas"]["ReservationPage"];
type Viewer = { account: string; office: string };

function advances(last: string | undefined, page: Page) {
  for (const { id } of page.items) {
    if (last !== undefined && id <= last) return false;
    last = id;
  }
  return true;
}

function reservations({ account, office }: Viewer) {
  let list: Page = { items: [] };
  return {
    get current() {
      return list;
    },
    select(next: Viewer) {
      if (account !== next.account || office !== next.office) {
        account = next.account;
        office = next.office;
        list = { items: [] };
      }
    },
    async read(baseUrl: string, bearer: string, size: number, action: "next" | "restart") {
      const before = list;
      const token = action === "next" ? before.next_page_token : undefined;
      if (action === "next" && !token) return "end";
      const client = createClient<paths>({ baseUrl, redirect: "error" });
      const { response, data, error } = await client.GET("/v1/reservations", {
        headers: { Authorization: "Bearer " + bearer },
        params: { header: { "Page-Size": size, ...(token && { "Page-Token": token }) } },
        signal: AbortSignal.timeout(10_000),
      });
      if (before !== list) return "superseded";
      if (response.status === 400 && error?.status === 400 && error.code === "invalid_cursor") {
        return "restart";
      }
      if (response.status !== 200 || !data) throw new Error("Cannot read reservations");
      const previous = token ? before.items : [];
      if (!advances(previous.at(-1)?.id, data)) return "restart";
      list = { items: previous.concat(data.items), next_page_token: data.next_page_token };
      return list.next_page_token ? "more" : "end";
    },
  };
}

const first = process.argv[2];
const second = process.argv[3];
assert.ok(first && second);
const bearer = readFileSync(0, "utf8");
const viewer = { account: "employee", office: "west" };
const mine = reservations(viewer);
const ids = () => mine.current.items.map(({ id }) => id);
const expected = [..."abcdef"].map((letter) => "00000000-0000-4000-8000-00000000000" + letter);

assert.equal(await mine.read(first, bearer, 2, "restart"), "more");
assert.deepEqual(ids(), expected.slice(0, 2));
const start = mine.current;
const originalToken = start.next_page_token;
assert.ok(originalToken);
assert.equal(await mine.read(second, bearer, 2, "next"), "restart");
assert.deepEqual(ids(), expected.slice(0, 2));
assert.ok(mine.current.next_page_token === originalToken);
await assert.rejects(mine.read(second, bearer, 2, "next"), TypeError);
assert.deepEqual(ids(), expected.slice(0, 2));
assert.ok(mine.current.next_page_token === originalToken);
assert.equal(await mine.read(second, bearer, 2, "next"), "more");
assert.deepEqual(ids(), expected.slice(0, 4));
const continued = mine.current.next_page_token;
assert.ok(continued);
mine.select({ ...viewer });
assert.equal(await mine.read(second, bearer, 2, "next"), "restart");
assert.ok(mine.current.next_page_token === continued);
assert.deepEqual(ids(), expected.slice(0, 4));

assert.equal(await mine.read(first, bearer, 1, "restart"), "more");
assert.deepEqual(ids(), expected.slice(0, 1));
assert.equal(await mine.read(first, bearer, 3, "next"), "more");
assert.equal(await mine.read(first, bearer, 2, "next"), "end");
assert.deepEqual(ids(), expected);
assert.equal(await mine.read(first, bearer, 2, "next"), "end");
assert.deepEqual(ids(), expected);

assert.equal(advances(expected[1], { items: [] }), true);
assert.equal(advances(expected[1], { items: start.items.slice(1) }), false);
assert.equal(advances(undefined, { items: start.items.toReversed() }), false);
assert.equal(advances(undefined, { items: start.items.concat(start.items.slice(1)) }), false);

for (const field of ["account", "office"] as const) {
  assert.equal(await mine.read(first, bearer, 2, "restart"), "more");
  const original = viewer[field];
  viewer[field] = "changed";
  mine.select(viewer);
  assert.deepEqual(ids(), []);
  assert.ok(!mine.current.next_page_token);
  viewer[field] = original;
  mine.select(viewer);
}
