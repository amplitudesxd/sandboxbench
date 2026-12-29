// https://www.agent37.com/docs/llms-full.txt
import { randomUUID } from "node:crypto";
import { http, HttpError, requireEnv, sleep, uniqueName } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://api.agent37.com/v1/instances";
const EXEC = "https://sandbox.agent37.app/v1/instances";
// A request carries 1 MB, and an answer 512 KB of output. Both hold base64.
const UP = 720_000;
const DOWN = 360_000;

const headers = () => ({ authorization: "Bearer " + requireEnv("AGENT37_API_KEY") });
const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;

function run(h: Handle, json: object, timeoutSec: number) {
  return http(`${EXEC}/${h.id}/exec`, {
    method: "POST",
    headers: { "x-agent37-key": requireEnv("AGENT37_API_KEY") },
    json: { ...json, user: "root" },
    signal: AbortSignal.timeout((timeoutSec + 30) * 1000),
  }, "agent37 exec");
}

async function sh(h: Handle, command: string): Promise<string> {
  const r = await run(h, { command }, 120);
  if (r.exit_code !== 0) throw new Error(`agent37: ${r.stderr.slice(0, 200)}`);
  return r.stdout;
}

/** 409 try_again means another operation on it is still running. */
async function change(h: Handle, method: string, path: string, what: string) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await http(`${API}/${h.id}${path}`, { method, headers: headers() }, `agent37 ${what}`);
    } catch (e) {
      if (attempt >= 10 || !(e instanceof HttpError && e.status === 409 && e.body.includes("try_again"))) throw e;
      await sleep(1000);
    }
  }
}

export const agent37: Adapter = {
  name: "agent37",
  size: "default (4 vCPU / 8 GB, 20 GB disk)",

  async create(label) {
    const r = await http(API, {
      method: "POST",
      headers: { ...headers(), "idempotency-key": randomUUID() },
      json: { name: uniqueName(label), template: "agent37-base", type: "default", resources: { cpu: 4, memory: 8, disk: 20 } },
    }, "agent37 create");
    return { id: r.id };
  },

  async exec(h, command, timeoutSec = 120) {
    const r = await run(h, { command }, timeoutSec);
    return { exitCode: r.exit_code, stdout: r.stdout, stderr: r.stderr };
  },

  async spawnDetached(h, command) {
    await run(h, { command, background: true }, 30);
  },

  async writeFile(h, path, data, mode = 0o644) {
    const parts = Array.from({ length: Math.max(1, Math.ceil(data.length / UP)) }, (_, i) => `${path}.part${i}`);
    await Promise.all(parts.map((p, i) => sh(h, `base64 -d > ${quote(p)} <<'EOF'\n${Buffer.from(data.subarray(i * UP, (i + 1) * UP)).toString("base64")}\nEOF`)));
    const all = parts.map(quote).join(" ");
    await sh(h, `cat ${all} > ${quote(path)} && rm ${all} && chmod ${mode.toString(8)} ${quote(path)}`);
  },

  async readFile(h, path) {
    const read = (part: number) => `tail -c +${part * DOWN + 1} ${quote(path)} | head -c ${DOWN} | base64 -w0`;
    const [size, first] = (await sh(h, `[ -e ${quote(path)} ] || exit 0; stat -c %s ${quote(path)}; ${read(0)}`)).split("\n");
    if (!size) return null;
    const rest = Array.from({ length: Math.max(0, Math.ceil(Number(size) / DOWN) - 1) }, (_, i) => sh(h, read(i + 1)));
    return new Uint8Array(Buffer.concat([first, ...(await Promise.all(rest))].map((s) => Buffer.from(s, "base64"))));
  },

  async status(h) {
    const r = await http(`${API}/${h.id}`, { headers: headers() }, "agent37 get instance");
    return { state: r.status, region: r.subregion ?? r.region };
  },

  async stop(h) {
    await change(h, "POST", "/stop", "stop");
  },

  async resume(h) {
    await change(h, "POST", "/start", "start");
  },

  async sleepNow(h) {
    await change(h, "POST", "/sleep", "sleep");
  },

  async destroy(h) {
    await change(h, "DELETE", "", "delete");
  },
};
