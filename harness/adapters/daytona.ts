// https://api.daytona.com/openapi.json. Sends the same requests as v2 of its SDK (npm @daytona/sdk 2.20.0).
import { randomUUID } from "node:crypto";
import { http, HttpError, requireEnv, sleep, uniqueName } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://api.daytona.com";
const ANALYTICS = "https://analytics.api.daytona.com";

const key = () => ({ authorization: "Bearer " + requireEnv("DAYTONA_API_KEY") });

interface Access {
  access_token: string;
  expires_at: number;
}
/** Not in the handle, so it can't be logged. */
const access = new WeakMap<Handle, Access>();

async function token(h: Handle) {
  let a = access.get(h);
  if (!a || a.expires_at < Date.now() + 60_000) {
    const r = await http(`${API}/sandboxes/${h.id}/access-token`, { method: "POST", headers: key(), json: {} }, "daytona access token");
    a = { access_token: r.access_token, expires_at: Date.parse(r.expires_at) };
    access.set(h, a);
  }
  return { authorization: "Bearer " + a.access_token };
}

async function toolbox(h: Handle, path: string, what: string, init: Parameters<typeof http>[1] = {}) {
  return http(`${h.toolbox}/${h.id}${path}`, { ...init, headers: { ...(await token(h)), ...(init.headers as Record<string, string>) } }, `daytona ${what}`);
}

async function until(h: Handle, status: string) {
  const end = Date.now() + 300_000;
  while (Date.now() < end) {
    const t = Date.now();
    const sb = await http(`${API}/sandboxes/${h.id}?wait=${status}&timeout_ms=30000`, { headers: key() }, "daytona wait");
    if (sb.status === status) return;
    if (/^(failed|lost|deleting|deleted)$/.test(sb.status)) throw new Error(`daytona: sandbox is ${sb.status} instead of ${status}: ${JSON.stringify(sb.error)}`);
    await sleep(Math.max(0, 200 - (Date.now() - t)));
  }
  throw new Error(`daytona: sandbox not ${status} within 5 min`);
}

export const daytona: Adapter = {
  name: "daytona",
  size: "v2 VM, zen3, up to 4 vCPU / 8 GiB (guarantees 0.125 cores / 1 GiB)",

  async create(label) {
    // Zen 3 for consistent hardware; CPU request matches Modal. Memory keeps the default guarantee. A core is 2 vCPUs.
    const json = {
      name: uniqueName(label),
      cpu_type: "zen3",
      cpu: 0.125,
      cores_max: 2,
      memory_max_mib: 8192,
      // Only these can be paused, but their disk is slower.
      persistent: label === "resume" || label === "check",
      lifecycle_policy: { timeout_seconds: 80 * 60, on_timeout: "delete" },
      wait_seconds: 60,
      idempotency_key: randomUUID(),
    };
    const sb = await http(`${API}/sandboxes`, { method: "POST", headers: key(), json }, "daytona create");
    const h: Handle = { id: sb.id, toolbox: sb.toolbox_proxy_url };
    if (sb.access_token) access.set(h, { access_token: sb.access_token, expires_at: sb.access_token_expires_at ? Date.parse(sb.access_token_expires_at) : Infinity });
    try {
      if (sb.status !== "running") await until(h, "running");
    } catch (e) {
      await this.destroy(h).catch(() => {});
      throw e;
    }
    return h;
  },

  async exec(h, command, timeoutSec = 120) {
    const end = Date.now() + timeoutSec * 1000;
    const json = { shellCommand: command, kind: "exec", stdin: "closed", keepLogs: "on_exit_ttl", timeoutMs: timeoutSec * 1000 };
    const p = await toolbox(h, `/processes?waitMs=${Math.min(30_000, timeoutSec * 1000)}&logs=text`, "exec", { method: "POST", json });
    let done = p.state === "terminal" ? p : undefined;
    while (!done) {
      if (Date.now() > end + 15_000) throw new Error(`daytona exec: the command took over ${timeoutSec} s`);
      const r = await toolbox(h, `/processes/${p.id}/wait?timeoutMs=30000`, "wait");
      if (r.reason !== "timed_out" || r.exitCode !== undefined) done = r;
    }
    const frames: { channel: string; data: string }[] = [];
    let page = p.state === "terminal" && p.logs ? p.logs : await toolbox(h, `/processes/${p.id}/logs`, "read output");
    for (;;) {
      frames.push(...page.frames);
      if (page.eof || !page.frames.length) break;
      page = await toolbox(h, `/processes/${p.id}/logs?${new URLSearchParams({ cursor: page.nextCursor })}`, "read output");
    }
    const text = (channel: string) => frames.filter((f) => f.channel === channel).map((f) => f.data).join("");
    return { exitCode: done.exitCode ?? null, stdout: text("stdout"), stderr: text("stderr") };
  },

  async spawnDetached(h, command) {
    await toolbox(h, "/processes", "spawn", { method: "POST", json: { shellCommand: command, kind: "exec", stdin: "closed", keepLogs: "on_exit_ttl" } });
  },

  async writeFile(h, path, data, mode) {
    const body = new FormData();
    body.append("path", path);
    body.append("file", new Blob([data as BlobPart]), path.split("/").pop());
    await toolbox(h, `/files/upload?${new URLSearchParams({ path })}`, "write file", { method: "POST", body });
    if (mode !== undefined) {
      const q = new URLSearchParams({ path, mode: mode.toString(8).padStart(4, "0") });
      await toolbox(h, `/files/permissions?${q}`, "set file mode", { method: "POST" });
    }
  },

  async readFile(h, path) {
    const res = await fetch(`${h.toolbox}/${h.id}/files/download?${new URLSearchParams({ path })}`, { headers: await token(h) });
    if (res.ok) return new Uint8Array(await res.arrayBuffer());
    const text = await res.text();
    // A missing sandbox is a 404 too.
    if (res.status === 404 && text.includes("FILE_NOT_FOUND")) return null;
    throw new HttpError(res.status, text, "daytona read file");
  },

  async status(h) {
    const sb = await http(`${API}/sandboxes/${h.id}`, { headers: key() }, "daytona get sandbox");
    return { state: sb.status, region: sb.region_id };
  },

  // A pause: keeps memory too, but it has to be resumed.
  async stop(h) {
    await http(`${API}/sandboxes/${h.id}/pause`, { method: "POST", headers: key() }, "daytona pause");
    await until(h, "paused");
  },

  async resume(h) {
    await http(`${API}/sandboxes/${h.id}/resume`, { method: "POST", headers: key(), json: {} }, "daytona resume");
    await until(h, "running");
  },

  async destroy(h) {
    // 409 while the sandbox changes state.
    for (let attempt = 0; ; attempt++) {
      try {
        await http(`${API}/sandboxes/${h.id}`, { method: "DELETE", headers: key() }, "daytona delete");
        return;
      } catch (e) {
        if (!(e instanceof HttpError && e.status === 409) || attempt >= 60) throw e;
        await sleep(1000);
      }
    }
  },

  // It reports windows of 5 min, so this takes their average for the time asked for.
  async usage(h, from, to) {
    const WINDOW = 300_000;
    const edge = (t: number) => new Date(t).toISOString();
    const q = new URLSearchParams({ from: edge(Math.floor(+from / WINDOW) * WINDOW), to: edge(Math.ceil(+to / WINDOW) * WINDOW) });
    const r = await http(`${ANALYTICS}/usage/spending/sandboxes/${h.id}?${q}`, { headers: key() }, "daytona usage");
    let cpu = 0, memory = 0, seconds = 0;
    for (const { usage: u } of r.windows) {
      cpu += u.billable_cpu_core_seconds;
      memory += u.billable_mem_gib_seconds;
      seconds += u.duration_seconds;
    }
    const share = (+to - +from) / 1000 / seconds;
    return seconds ? { cpu_s: cpu * share, memory_gb_s: memory * share } : undefined;
  },
};
