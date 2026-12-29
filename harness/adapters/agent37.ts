// https://www.agent37.com/docs/llms.txt. Sends the same requests as its SDK (https://www.agent37.com/docs/node-sdk.md).
import { randomUUID } from "node:crypto";
import { http, HttpError, requireEnv, sleep, uniqueName } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://api.agent37.com/v1";
const SANDBOX = "https://sandbox.agent37.app/v1"; // goes straight to the machine the sandbox is on
const WRITE = 90_000; // bytes: in base64 it has to fit in one argument of sh, at most 128 KiB
const READ = 360_000; // bytes: in base64 it has to fit in the output, at most 512 KB
const AT_ONCE = 16; // it runs up to 48 commands at a time
const MISSING = 44;

const auth = () => ({ authorization: "Bearer " + requireEnv("AGENT37_API_KEY") });
const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;

function errorCode(e: unknown): string | undefined {
  try {
    const { error } = JSON.parse((e as HttpError).body);
    return typeof error === "string" ? error : error.code;
  } catch {
    return undefined;
  }
}

/** It did nothing yet. A 504 also says try_again, but then the command is still running. */
const refused = (e: unknown) => e instanceof HttpError && e.status !== 504 && /^(try_again|no_capacity|wake_failed|wake_timeout)$/.test(errorCode(e) ?? "");
/** No answer, so it may have worked. */
const lost = (e: unknown) => (e instanceof HttpError ? e.status === 502 && errorCode(e) === "upstream_unreachable" : (e as Error).name !== "TimeoutError");

async function retrying<T>(send: () => Promise<T>, again: (e: unknown) => boolean): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await send();
    } catch (e) {
      if (attempt >= 5 || !again(e)) throw e;
      await sleep(250 * 2 ** attempt);
    }
  }
}

function get(h: Handle) {
  return retrying(() => http(`${API}/instances/${h.id}`, { headers: auth(), signal: AbortSignal.timeout(30_000) }, "agent37 get"), (e) => lost(e) || refused(e));
}

/** Answers once it's done, unless the sandbox has to move to another machine. */
async function change(h: Handle, action: "start" | "stop" | "sleep", goal: string) {
  const r = await retrying(() => http(`${API}/instances/${h.id}/${action}`, { method: "POST", headers: auth(), signal: AbortSignal.timeout(280_000) }, `agent37 ${action}`), refused);
  await reach(h, r, goal);
}

async function reach(h: Handle, r: any, goal: string) {
  const end = performance.now() + 300_000;
  while (r.status !== goal) {
    if (r.status === "failed" || performance.now() > end) throw new Error(`agent37: the sandbox is ${r.status}, not ${goal}. ${r.status_reason?.message ?? ""}`);
    await sleep(250);
    r = await get(h);
  }
}

function run(h: Handle, json: Record<string, unknown>, timeoutSec: number, again: (e: unknown) => boolean) {
  return retrying(() => http(`${SANDBOX}/instances/${h.id}/exec`, {
    method: "POST",
    headers: { "x-agent37-key": requireEnv("AGENT37_API_KEY") },
    json,
    signal: AbortSignal.timeout(timeoutSec * 1000),
  }, "agent37 exec"), again);
}

async function sh(h: Handle, command: string) {
  const r = await agent37.exec(h, command, 120);
  if (r.exitCode !== 0) throw new Error(`agent37: ${r.stderr.slice(0, 200)}`);
  return r.stdout;
}

/** Runs `work` for 0 to n - 1, a few at a time. */
async function each<T>(n: number, work: (i: number) => Promise<T>): Promise<T[]> {
  const out: T[] = [];
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(n, AT_ONCE) }, async () => {
    while (next < n) {
      const i = next++;
      out[i] = await work(i);
    }
  }));
  return out;
}

export const agent37: Adapter = {
  name: "agent37",
  // The default type is for light use and can't run Docker. Only the VM template has Docker.
  size: "VM, agent37-ubuntu (4 vCPU / 8 GB, 20 GB disk)",

  async create(label) {
    const json = { template: "agent37-ubuntu", type: "vm", resources: { cpu: 4, memory: 8, disk: 20 }, name: uniqueName(label) };
    // The key keeps it from being made twice.
    const headers = { ...auth(), "idempotency-key": randomUUID() };
    const r = await retrying(() => http(`${API}/instances`, { method: "POST", headers, json, signal: AbortSignal.timeout(280_000) }, "agent37 create"), (e) => lost(e) || refused(e));
    const h: Handle = { id: r.id };
    try {
      await reach(h, r, "running");
      const { cpu, memory } = r.resources;
      if (cpu !== 4 || memory !== 8) throw new Error(`agent37 create: got ${cpu} vCPU / ${memory} GB`);
    } catch (e) {
      await this.destroy(h).catch(() => {});
      throw e;
    }
    return h;
  },

  async exec(h, command, timeoutSec = 120) {
    // With the same name, sending it again gets the result instead of running it twice.
    const r = await run(h, { command, name: randomUUID() }, timeoutSec, (e) => lost(e) || refused(e));
    if (r.truncated) throw new Error("agent37 exec: the output was cut at 512 KB");
    return { exitCode: r.exit_code ?? null, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
  },

  async spawnDetached(h, command) {
    await run(h, { command, background: true }, 30, refused);
  },

  // Only its agent templates have a file API. For the others its docs say to use commands, or SSH.
  async writeFile(h, path, data, mode = 0o644) {
    const put = (to: string, part: Uint8Array) => sh(h, `printf %s ${Buffer.from(part).toString("base64")} | base64 -d > ${quote(to)}`);
    const chmod = `chmod ${mode.toString(8)} ${quote(path)}`;
    if (data.length <= WRITE) {
      await put(path, data);
      await sh(h, chmod);
      return;
    }
    const parts = Array.from({ length: Math.ceil(data.length / WRITE) }, (_, i) => `${path}.part${i}`);
    await each(parts.length, (i) => put(parts[i], data.subarray(i * WRITE, (i + 1) * WRITE)));
    const all = parts.map(quote).join(" ");
    await sh(h, `cat ${all} > ${quote(path)} && rm ${all} && ${chmod}`);
    const size = Number(await sh(h, `stat -c %s ${quote(path)}`));
    if (size !== data.length) throw new Error(`agent37 write file: wrote ${size} of ${data.length} bytes`);
  },

  async readFile(h, path) {
    const file = quote(path);
    const first = await this.exec(h, `[ -e ${file} ] || exit ${MISSING}; stat -c %s ${file} && head -c ${READ} ${file} | base64`, 120);
    if (first.exitCode === MISSING) return null;
    if (first.exitCode !== 0) throw new Error(`agent37 read file: ${first.stderr.slice(0, 200)}`);
    const at = first.stdout.indexOf("\n");
    const size = Number(first.stdout.slice(0, at));
    const rest = await each(Math.max(0, Math.ceil(size / READ) - 1), (i) => sh(h, `tail -c +${(i + 1) * READ + 1} ${file} | head -c ${READ} | base64`));
    return new Uint8Array(Buffer.concat([first.stdout.slice(at + 1), ...rest].map((s) => Buffer.from(s, "base64"))));
  },

  async status(h) {
    const r = await get(h);
    return { state: r.status, region: r.subregion ?? r.region };
  },

  async stop(h) {
    await change(h, "stop", "stopped");
  },

  async resume(h) {
    await change(h, "start", "running");
  },

  async sleepNow(h) {
    await change(h, "sleep", "sleeping");
  },

  async destroy(h) {
    await retrying(() => http(`${API}/instances/${h.id}`, { method: "DELETE", headers: auth(), signal: AbortSignal.timeout(120_000) }, "agent37 delete"), refused);
  },
};
