// https://briq.cloud/docs/api/overview and https://api.briq.cloud/v1/openapi.json
// The stock sandbox recipe (ghcr.io/briq-cloud/sandbox, Ubuntu 24.04) at size "large".
import { http, HttpError, requireEnv, sleep, uniqueName } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://api.briq.cloud/v1";

const headers = () => ({ authorization: "Bearer " + requireEnv("BRIQ_API_KEY") });
const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;
const filesUrl = (h: Handle, path: string, raw = "") => `${API}/briqs/${h.id}/files${raw}?${new URLSearchParams({ path })}`;
const get = async (h: Handle) => (await http(`${API}/briqs/${h.id}`, { headers: headers() }, "briq get")).briq;

export const briq: Adapter = {
  name: "briq",
  size: "large (4 shared vCPU / 8 GB)",

  async create(label) {
    // It sleeps after an hour without a call, the default.
    const name = uniqueName(label);
    const json = { recipe: "sandbox", size: "large", name };
    // The same key on a repeat returns the sandbox already made, so a lost answer doesn't leave one behind.
    const init = { method: "POST", headers: { ...headers(), "idempotency-key": crypto.randomUUID() }, json };
    for (let attempt = 1; ; attempt++) {
      try {
        const r = await http(`${API}/briqs`, init, "briq create");
        return { id: r.briqs[0].id };
      } catch (e) {
        const answered = e instanceof HttpError && e.status < 500 && !e.body.includes("idempotency_in_progress");
        if (answered) throw e;
        if (attempt === 3) {
          // A server error can follow a create that went through. Hand it over, so it gets deleted.
          const { briqs } = await http(`${API}/briqs?name=${name}`, { headers: headers() }, "briq list");
          if (briqs.length) return { id: briqs[0].id };
          throw e;
        }
        await sleep(1000);
      }
    }
  },

  async exec(h, command, timeoutSec = 120) {
    // A call that waits for its command runs it for 60 s at most.
    const timeoutMs = Math.min(60, Math.max(1, Math.ceil(timeoutSec))) * 1000;
    const r = await http(`${API}/briqs/${h.id}/exec`, {
      method: "POST",
      headers: headers(),
      json: { cmd: ["bash", "-c", command], timeoutMs },
    }, "briq exec");
    return { exitCode: r.timedOut ? null : r.exitCode, stdout: r.stdout, stderr: r.stderr };
  },

  async spawnDetached(h, command) {
    const r = await this.exec(h, `setsid nohup sh -c ${quote(command)} >/dev/null 2>&1 </dev/null &`, 30);
    if (r.exitCode !== 0) throw new Error(`briq spawn failed: ${r.stderr}`);
  },

  async writeFile(h, path, data, mode) {
    await http(filesUrl(h, path), {
      method: "PUT",
      headers: { ...headers(), "content-type": "application/octet-stream" },
      body: data as BodyInit,
    }, "briq write file");
    if (mode !== undefined) {
      const r = await this.exec(h, `chmod ${mode.toString(8)} ${quote(path)}`, 30);
      if (r.exitCode !== 0) throw new Error(`briq chmod failed: ${r.stderr}`);
    }
  },

  async readFile(h, path) {
    const res = await fetch(filesUrl(h, path, "/raw"), { headers: headers() });
    if (res.ok) return new Uint8Array(await res.arrayBuffer());
    const text = await res.text();
    // A missing briq is a 404 too.
    if (res.status === 404 && text.includes("no such file")) return null;
    throw new HttpError(res.status, text, "briq read file");
  },

  async status(h) {
    const b = await get(h);
    return { state: b.state, region: b.region };
  },

  // Keeps memory as well as the disk. Only a start call brings it back.
  async stop(h) {
    let { briq: b } = await http(`${API}/briqs/${h.id}/stop`, { method: "POST", headers: headers() }, "briq stop");
    for (let i = 0; b.state !== "stopped"; i++) {
      if (i === 600) throw new Error(`briq: still ${b.state} after 5 min`);
      await sleep(500);
      b = await get(h);
    }
  },

  async resume(h) {
    await http(`${API}/briqs/${h.id}/start`, { method: "POST", headers: headers() }, "briq start");
  },

  async destroy(h) {
    let { briq: b } = await http(`${API}/briqs/${h.id}`, { method: "DELETE", headers: headers() }, "briq delete");
    // The call waits 30 s at most.
    for (let i = 0; b.state !== "destroyed"; i++) {
      if (i === 600) throw new Error(`briq: still ${b.state} after 5 min`);
      await sleep(500);
      // A failed check mustn't restart the delete, and its timing.
      b = await get(h).catch(() => b);
    }
  },
};
