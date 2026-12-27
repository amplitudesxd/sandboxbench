// https://www.promigence.ai/docs/llms-full.txt. Sends the same requests as its SDK (npm promigence 0.1.0-beta.27).
import { randomBytes, randomUUID } from "node:crypto";
import { http, HttpError, requireEnv, sleep, uniqueName } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://api.promigence.ai/v1";
const LIFE_MS = 3600_000; // the most a new account may ask for; the default is 15 min
const CHUNK = 16 << 20;
const MAX_OUTPUT = 32 << 20; // the most it allows; the default cuts output at 64 KiB

const headers = () => ({
  accept: "application/json",
  "accept-encoding": "gzip",
  "user-agent": `promigence/0.1.0-beta.27 node/${process.versions.node}`,
  authorization: `Bearer ${requireEnv("PROMIGENCE_API_KEY")}`,
});
const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;
const waiting = (state: string) => state === "queued" || state === "awaiting_capacity";

function errorCode(e: HttpError): string | undefined {
  try {
    return JSON.parse(e.body).error?.code;
  } catch {
    return undefined;
  }
}

const lost = (e: unknown) => !(e instanceof HttpError) || ((e.status === 502 || e.status === 504) && !errorCode(e));
const refused = (e: unknown) => e instanceof HttpError && (e.status === 429 || e.status === 503 || errorCode(e) === "idempotency_key_in_use");

async function retrying<T>(send: () => Promise<T>, again = (e: unknown) => lost(e) || refused(e)): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await send();
    } catch (e) {
      if (attempt >= 3 || !again(e)) throw e;
      await sleep(250 * 2 ** attempt * (0.5 + Math.random() / 2));
    }
  }
}

function get(path: string) {
  return retrying(() => http(API + path, { headers: headers(), signal: AbortSignal.timeout(30_000) }, "promigence get"));
}

function change(method: string, path: string, json: unknown, what: string, timeoutMs = 30_000) {
  // The key keeps a change from being made twice.
  const all = { ...headers(), "idempotency-key": `idk_${randomUUID()}` };
  return retrying(() => http(API + path, { method, json, headers: all, signal: AbortSignal.timeout(timeoutMs) }, `promigence ${what}`));
}

export const promigence: Adapter = {
  name: "promigence",
  // A sandbox has the size of its template, and none has 4 vCPU with 8 GiB. The default one, base, is 2 vCPU / 4 GiB.
  size: "polyglot template (4 vCPU / 16 GiB, 20 GiB disk)",

  async create(label) {
    const run = await change("POST", "/runs?wait_ms=5000", {
      snapshot: "polyglot",
      count: 1,
      spend_cap: 1, // in dollars; an hour costs 0.46
      timeout_ms: LIFE_MS,
      labels: { name: uniqueName(label) },
    }, "create", 35_000);
    try {
      let [box] = run.sandboxes;
      const end = performance.now() + 100_000;
      while (waiting(box.state)) {
        if (performance.now() > end) throw new Error(`promigence create: still ${box.state} after 100 s. ${box.queued_message ?? ""}`);
        [box] = (await get(`/runs/${run.run_id}/sandboxes?wait_ms=200`)).sandboxes;
      }
      if (box.state === "ended") throw new Error(`promigence create: the sandbox ended: ${box.outcome}`);
      return { id: box.sandbox_id };
    } catch (e) {
      await change("DELETE", `/runs/${run.run_id}`, undefined, "delete run").catch(() => {});
      throw e;
    }
  },

  async exec(h, command, timeoutSec = 120) {
    const timeoutMs = Math.max(1, Math.ceil(timeoutSec * 1000));
    const post = (path: string, json: unknown, extra = {}) =>
      http(`${API}/sandboxes/${h.id}/execs${path}`, { method: "POST", json, headers: { ...headers(), ...extra }, signal: AbortSignal.timeout(timeoutMs + 30_000) }, "promigence exec");
    let key = "";
    let r: any;
    try {
      r = await retrying(() => {
        key = randomBytes(16).toString("hex");
        return post("", { sh: command, timeout_ms: timeoutMs, max_output_bytes: MAX_OUTPUT }, { "promigence-exec-key": key });
      }, refused);
    } catch (e) {
      if (!lost(e)) throw e;
      // The command runs on for 2 min without a connection, and the key gets its result.
      const end = performance.now() + 150_000;
      while (!r) {
        try {
          r = await post("/attach", { key });
        } catch (e) {
          if (!(lost(e) || refused(e)) || performance.now() > end) throw e;
          await sleep(1000);
        }
      }
    }
    if (r.timed_out || r.reason === "timeout") throw new Error(`promigence exec: the command took over ${timeoutSec} s`);
    if (r.reason === "not_reattached") throw new Error("promigence exec: the connection dropped and the command was stopped");
    if (r.truncated) throw new Error("promigence exec: the output was cut at 32 MiB");
    return { exitCode: r.exit_code ?? (r.signal ? 128 + r.signal : null), stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
  },

  // Not its own background commands: a pause ends those.
  async spawnDetached(h, command) {
    const r = await this.exec(h, `setsid nohup sh -c ${quote(command)} >/dev/null 2>&1 </dev/null &`, 30);
    if (r.exitCode !== 0) throw new Error(`promigence spawn failed: ${r.stderr}`);
  },

  async writeFile(h, path, data, mode = 0o644) {
    let sent = 0;
    do {
      const part = data.subarray(sent, sent + CHUNK);
      const body = new FormData();
      body.set("path", path);
      body.set("mode", mode.toString(8));
      if (sent > 0) body.set("offset", String(sent));
      body.set("file", new Blob([part as BlobPart], { type: "application/octet-stream" }));
      const all = { ...headers(), "idempotency-key": `idk_${randomUUID()}` };
      await retrying(() => http(`${API}/sandboxes/${h.id}/files`, { method: "PUT", headers: all, body, signal: AbortSignal.timeout(900_000) }, "promigence write file"));
      sent += part.length;
    } while (sent < data.length);
  },

  async readFile(h, path) {
    return retrying(async () => {
      const res = await fetch(`${API}/sandboxes/${h.id}/files/read`, {
        method: "POST",
        headers: { ...headers(), accept: "application/octet-stream, application/json", "content-type": "application/json" },
        body: JSON.stringify({ path }),
        signal: AbortSignal.timeout(900_000),
      });
      if (res.ok) return new Uint8Array(await res.arrayBuffer());
      const text = await res.text();
      // Also the answer for a missing sandbox.
      if (res.status === 404 && (await this.status(h)).state !== "ended") return null;
      throw new HttpError(res.status, text, "promigence read file");
    });
  },

  async status(h) {
    const box = await get(`/sandboxes/${h.id}`);
    return { state: box.state, region: box.location_code ?? undefined };
  },

  // Keeps memory too, but it has to be resumed.
  async stop(h) {
    await change("POST", `/sandboxes/${h.id}/pause`, {}, "pause", 600_000);
  },

  async resume(h) {
    await change("POST", `/sandboxes/${h.id}/resume`, {}, "resume");
  },

  async destroy(h) {
    await change("DELETE", `/sandboxes/${h.id}`, undefined, "delete");
  },
};
