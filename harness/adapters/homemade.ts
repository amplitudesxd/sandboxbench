// https://www.homemade.dev/docs/sandboxes and https://api.homemade.dev/openapi.json
// The plain base image (Ubuntu) at size "small": 4 vCPU, 8 GiB. HOMEMADE_API_URL is only for testing against another deployment.
import { http, HttpError, requireEnv, sleep } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const api = () => `${(process.env.HOMEMADE_API_URL || "https://api.homemade.dev").replace(/\/$/, "")}/api/sandboxes`;
const headers = () => ({ authorization: "Bearer " + requireEnv("HOMEMADE_API_KEY") });
const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;
// A request that may run twice. A broken connection (not an HTTP answer) gets one more try on a new one.
async function again<T>(call: () => Promise<T>): Promise<T> {
  try {
    return await call();
  } catch (e) {
    if (e instanceof HttpError) throw e;
    await sleep(1000);
    return await call();
  }
}
const get = async (h: Handle) => (await again(() => http(`${api()}/${h.id}`, { headers: headers() }, "homemade get"))).sandbox;
// A file call takes up to 10 MB as base64 in JSON; bigger files go up in parts.
const PART = 2 * 2 ** 20;
const put = (h: Handle, path: string, data: Uint8Array) =>
  again(() => http(`${api()}/${h.id}/files`, {
    method: "PUT",
    headers: headers(),
    json: { path, encoding: "base64", content: Buffer.from(data).toString("base64") },
  }, "homemade write file"));

async function waitForRunning(h: Handle, limitMs: number) {
  const deadline = Date.now() + limitMs;
  for (;;) {
    const sb = await get(h);
    if (sb.state === "running") return;
    if (Date.now() > deadline) throw new Error(`homemade: still ${sb.state} after ${limitMs / 1000} s`);
    await sleep(500);
  }
}

export const homemade: Adapter = {
  name: "homemade",
  size: "small (4 vCPU / 8 GiB)",

  async create(label) {
    // Deleted when the time to live runs out. Small needs the Pro plan.
    const json = { size: "small", ttlMinutes: 120, tags: { sandboxbench: label } };
    const r = await http(api(), { method: "POST", headers: headers(), json }, "homemade create");
    return { id: r.sandbox.id };
  },

  async exec(h, command, timeoutSec = 120) {
    // A command waits for a sandbox that is still starting. 600 s is the API's limit.
    // Streamed, so a long command isn't cut off by a proxy; the last frame has the result.
    const timeoutMs = Math.min(600, Math.max(1, Math.ceil(timeoutSec))) * 1000;
    const res = await fetch(`${api()}/${h.id}/exec?stream=1`, {
      method: "POST",
      headers: { ...headers(), "content-type": "application/json" },
      body: JSON.stringify({ command, timeoutMs }),
    });
    const text = await res.text();
    if (!res.ok) throw new HttpError(res.status, text, "homemade exec");
    const frames = text.split("\n").filter((l) => l.trim()).map((l) => JSON.parse(l));
    const err = frames.find((f) => f.type === "error");
    if (err) throw new Error(`homemade exec: ${err.error}`);
    const exit = frames.find((f) => f.type === "exit");
    if (!exit) throw new Error("homemade exec: stream ended without an exit frame");
    // The output frames have all of it; the exit frame keeps the last 500 KB.
    const join = (stream: string) => frames.filter((f) => f.type === "output" && f.stream === stream).map((f) => f.data).join("");
    const seen = frames.some((f) => f.type === "output");
    return {
      exitCode: exit.exitCode,
      stdout: seen ? join("stdout") : exit.stdout,
      stderr: seen ? join("stderr") : exit.stderr,
    };
  },

  async spawnDetached(h, command) {
    const r = await this.exec(h, `setsid nohup sh -c ${quote(command)} >/dev/null 2>&1 </dev/null &`, 30);
    if (r.exitCode !== 0) throw new Error(`homemade spawn failed: ${r.stderr}`);
  },

  async writeFile(h, path, data, mode) {
    const steps: string[] = [];
    if (data.length <= PART) {
      await put(h, path, data);
    } else {
      const parts: string[] = [];
      for (let i = 0; i * PART < data.length; i++) {
        parts.push(`${path}.sbpart.${i}`);
        await put(h, parts[i], data.subarray(i * PART, (i + 1) * PART));
      }
      const q = parts.map(quote).join(" ");
      steps.push(`cat ${q} > ${quote(path)}`, `rm -f ${q}`);
    }
    if (mode !== undefined) steps.push(`chmod ${mode.toString(8)} ${quote(path)}`);
    if (steps.length) {
      const r = await this.exec(h, steps.join(" && "), 60);
      if (r.exitCode !== 0) throw new Error(`homemade write file failed: ${r.stderr}`);
    }
  },

  async readFile(h, path) {
    const q = new URLSearchParams({ path, encoding: "base64" });
    const res = await again(() => fetch(`${api()}/${h.id}/files?${q}`, { headers: headers() }));
    const text = await res.text();
    if (res.ok) return new Uint8Array(Buffer.from(JSON.parse(text).content, "base64"));
    // A missing sandbox is a 404 too.
    if (res.status === 404 && text.includes("No file")) return null;
    throw new HttpError(res.status, text, "homemade read file");
  },

  async status(h) {
    const sb = await get(h);
    return { state: sb.state, region: sb.region };
  },

  // Pause: keeps the disk, and the memory when it is resumed soon after. Only a resume call brings it back.
  async stop(h) {
    await http(`${api()}/${h.id}/pause`, { method: "POST", headers: headers() }, "homemade pause");
    for (let i = 0; (await get(h)).state !== "asleep"; i++) {
      if (i === 600) throw new Error("homemade: not paused after 5 min");
      await sleep(500);
    }
  },

  async resume(h) {
    // Answers 202 while one paused for longer boots again from its disk.
    await http(`${api()}/${h.id}/resume`, { method: "POST", headers: headers() }, "homemade resume");
    await waitForRunning(h, 300_000);
  },

  async destroy(h) {
    await again(() => http(`${api()}/${h.id}`, { method: "DELETE", headers: headers() }, "homemade delete"));
  },
};
