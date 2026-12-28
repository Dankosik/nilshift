import createClient from "openapi-fetch";
import type { components, paths } from "./notes.js";
import { newIdempotencyParams, nextAction, replayTimeLeft } from "./idempotency.ts";

type Note = Readonly<components["schemas"]["Note"]>;
type Receipt = components["schemas"]["RenameReceipt"];
type Session = { account: string; workspace: string; token: string };
type Editor = {
  trustedOrigins: readonly string[];
  baseUrl: string;
  id: string;
  session: () => Session;
};
type Rename = Omit<Session, "token"> & {
  origin: string;
  id: string;
  base: Note;
  title: string;
  key: string;
  firstSend: number;
  deadline: number;
};
type Outcome =
  | { action: "saved"; status: 200; receipt: Receipt }
  | { action: ReturnType<typeof nextAction> | "sign-in" | "stop" | "correct-input"; status?: number };

const maxInt64 = 9223372036854775807n;
const replayWindow = 30_000;

function positiveDecimal(value: string, maximum = maxInt64) {
  return typeof value === "string" && /^[1-9][0-9]{0,18}$/.test(value) && BigInt(value) <= maximum;
}

function validTitle(value: string) {
  return typeof value === "string" && value.length > 0 && !/[\0\p{Surrogate}]/u.test(value) &&
    new TextEncoder().encode(value).length <= 512;
}

function failure(status: number, problem?: components["schemas"]["Problem"]): Outcome {
  if (problem?.status !== status || typeof problem.title !== "string") return { action: "reconcile", status };
  const { code } = problem;
  if (status === 401 && code === "unauthorized") return { action: "sign-in", status };
  if ((status === 403 && code === "forbidden") || (status === 404 && code === "not_found")) {
    return { action: "stop", status };
  }
  if ((status === 400 && code === "invalid_request") || (status === 405 && code === "method_not_allowed") ||
      (status === 413 && code === "too_large") || (status === 415 && code === "unsupported_media_type")) {
    return { action: "correct-input", status };
  }
  return { action: nextAction(status, problem), status };
}

export function notesClient({ trustedOrigins, baseUrl, id, session }: Editor) {
  const { account, workspace } = session();
  const url = new URL(baseUrl);
  if (!trustedOrigins.includes(baseUrl) || url.origin !== baseUrl ||
      (url.protocol !== "https:" && !(url.protocol === "http:" && url.hostname === "127.0.0.1"))) {
    throw new Error("Untrusted Notes API");
  }
  if (!account || !workspace || !positiveDecimal(id)) throw new Error("Invalid editor context");
  const client = createClient<paths>({ baseUrl, redirect: "manual", cache: "no-store" });
  let current: Note | undefined;

  function activeSession() {
    const live = session();
    if (live.account === account && live.workspace === workspace) return live;
  }

  async function read() {
    const live = activeSession();
    if (!live) return { action: "stop" } as const;
    const result = await client.GET("/v2/notes/{id}", {
      params: { path: { id } },
      headers: { Authorization: "Bearer " + live.token },
      signal: AbortSignal.timeout(10_000),
    }).catch(() => undefined);
    if (!activeSession()) return { action: "stop" } as const;
    if (!result) return { action: "read-again" } as const;
    const { response: { status }, data, error } = result;
    if (status !== 200) {
      const { action } = failure(status, error);
      if (action === "sign-in" || action === "stop") return { action, status } as const;
      return { action: "read-again", status } as const;
    }
    if (!data || !positiveDecimal(data.revision) || !validTitle(data.title)) {
      return { action: "reconcile", status } as const;
    }
    if (!current || BigInt(data.revision) > BigInt(current.revision)) current = Object.freeze(data);
    return { action: "current", status, note: current } as const;
  }

  async function submit(command: Rename): Promise<Outcome> {
    const live = activeSession();
    if (!live || command?.account !== account || command.workspace !== workspace ||
        command.id !== id || !trustedOrigins.includes(command.origin)) return { action: "stop" };
    const { base, title, key } = command;
    const remaining = replayTimeLeft(command, replayWindow, Date.now());
    if (!remaining) return { action: "stop" };
    if (!positiveDecimal(base?.revision, maxInt64 - 1n) || !validTitle(base.title) || !validTitle(title) ||
        typeof key !== "string" || key === '"00000000-0000-0000-0000-000000000000"' ||
        !/^"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"$/i.test(key)) {
      return { action: "reconcile" };
    }
    let status: number | undefined;
    try {
      const { data, error, response } = await client.POST("/v2/notes/{id}/rename", {
        params: { path: { id }, header: { "Idempotency-Key": key } },
        body: { expected: base.revision, title },
        headers: { Authorization: "Bearer " + live.token },
        signal: AbortSignal.timeout(Math.min(remaining, 10_000)),
        middleware: [{ onResponse({ response }) { status = response.status; } }],
      });
      if (!activeSession()) return { action: "stop" };
      if (response.status !== 200) return failure(response.status, error);
      if (data === undefined) return { action: "recover-original", status: 200 };
      if (!data || Object.keys(data).length !== 3 || typeof data.replayed !== "boolean" ||
          data.href !== "/v2/notes/" + id || data.savedRevision !== String(BigInt(base.revision) + 1n)) {
        return { action: "reconcile", status: 200 };
      }
      return { action: "saved", status: 200, receipt: data };
    } catch (error) {
      if (!activeSession()) return { action: "stop" };
      if (error instanceof SyntaxError || (status !== undefined && status !== 200)) {
        return { action: "reconcile", status };
      }
      return { action: "recover-original", status };
    }
  }

  function prepare(base: Note, title: string) {
    const firstSend = Date.now();
    const command: Rename = {
      account, workspace, origin: baseUrl, id, base: { revision: base.revision, title: base.title }, title,
      key: newIdempotencyParams().header["Idempotency-Key"], firstSend, deadline: firstSend + replayWindow,
    };
    let sent = false;
    function save() {
      if (sent) throw new Error("Save already attempted");
      sent = true;
      return submit(command);
    }
    return { snapshot: JSON.stringify(command), save };
  }

  async function recover(snapshot: string, window: "known" | "unknown"): Promise<Outcome> {
    if (window !== "known") return { action: "stop" };
    let command: Rename;
    try {
      command = JSON.parse(snapshot);
    } catch {
      return { action: "reconcile" };
    }
    return submit(command);
  }

  return { read, prepare, recover, get current() { return activeSession() ? current : undefined; } };
}
