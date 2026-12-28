// Phron Performance Devbox (a full Linux machine with its own kernel, on faster processors) through Phron's E2B-compatible API. Create takes the size directly, so no template build is needed.
import { http, HttpError, requireEnv, sleep } from "../lib.ts";
import { type Adapter, type Handle, Unsupported } from "./types.ts";

const API = "https://api.phronsandbox.com";
const HOUR = 3600; // the longest lifetime the benchmark asks for
// The cpu tier goes in the template name. The Performance Devbox is offered in Germany only, so the name has no Location suffix.
const TEMPLATE = "computer@cpu=performance";
const REGION = "fsn1";

interface PhronHandle extends Handle {
  token: string;
}

function key() {
  return { "x-api-key": requireEnv("PHRON_API_KEY") };
}

const envdUrl = (id: string) => `https://49983-${id}.phronsandbox.com`;
const envdHeaders = (h: Handle) => ({ "x-access-token": (h as PhronHandle).token });

const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;

// 503: busy, try again.
async function pause(h: Handle) {
  for (let attempt = 0; ; attempt++) {
    try {
      await http(`${API}/sandboxes/${h.id}/pause`, { method: "POST", headers: key(), json: { memory: true, requireHealthyGuest: true } }, "phron pause");
      break;
    } catch (e) {
      if (!(e instanceof HttpError && e.status === 503 && attempt < 10)) throw e;
      await sleep(1000);
    }
  }
  for (let i = 0; i < 300; i++) {
    const sb = await http(`${API}/sandboxes/${h.id}`, { headers: key() }, "phron get sandbox");
    if (sb.state === "paused") return;
    await sleep(1000);
  }
  throw new Error("phron: sandbox did not pause within 5 min");
}

async function createSandbox(label: string, templateID: string): Promise<Handle> {
  const sb = await http(
    `${API}/v2/sandboxes`,
    {
      method: "POST",
      headers: key(),
      json: {
        templateID,
        cpuCount: 4,
        memoryMB: 8192,
        timeout: HOUR,
        autoPause: true,
        autoResume: { enabled: true },
        pausedRetentionSeconds: HOUR,
      },
    },
    "phron create",
  );
  const h: PhronHandle = { id: sb.sandboxID, label, token: sb.envdAccessToken };
  return h;
}

async function sandboxState(h: Handle, region: string) {
  const sb = await http(`${API}/sandboxes/${h.id}`, { headers: key() }, "phron get sandbox");
  return { state: sb.state, region };
}

export const phron_performance: Adapter = {
  name: "phron_performance",
  size: "4 vCPU / 8 GiB (Performance Devbox)",

  create: (label) => createSandbox(label, TEMPLATE),

  async exec(h, command, timeoutSec = 120) {
    const msg = Buffer.from(JSON.stringify({ process: { cmd: "/bin/bash", args: ["-l", "-c", command] }, stdin: false }));
    const head = Buffer.alloc(5);
    head.writeUInt32BE(msg.length, 1);
    const res = await fetch(`${envdUrl(h.id)}/process.Process/Start`, {
      method: "POST",
      headers: {
        "content-type": "application/connect+json",
        "connect-protocol-version": "1",
        "connect-timeout-ms": String(Math.max(1, Math.ceil(timeoutSec)) * 1000),
        "keepalive-ping-interval": "50",
        ...envdHeaders(h),
      },
      body: Buffer.concat([head, msg]),
      signal: AbortSignal.timeout((timeoutSec + 15) * 1000),
    });
    if (!res.ok) throw new HttpError(res.status, await res.text(), "phron exec");
    const buf = Buffer.from(await res.arrayBuffer());
    const out: Buffer[] = [];
    const err: Buffer[] = [];
    let end: any;
    for (let at = 0; at + 5 <= buf.length; ) {
      const len = buf.readUInt32BE(at + 1);
      const m = JSON.parse(buf.toString("utf8", at + 5, at + 5 + len));
      if (buf[at] & 2) {
        if (m.error) throw new Error(`phron exec: ${m.error.code} ${m.error.message ?? ""}`);
      } else {
        const ev = m.event ?? {};
        if (ev.data?.stdout) out.push(Buffer.from(ev.data.stdout, "base64"));
        if (ev.data?.stderr) err.push(Buffer.from(ev.data.stderr, "base64"));
        if (ev.end) end = ev.end;
      }
      at += 5 + len;
    }
    if (!end) throw new Error("phron exec: stream ended without an exit status");
    return {
      exitCode: end.exited ? (end.exitCode ?? 0) : null,
      stdout: Buffer.concat(out).toString("utf8"),
      stderr: Buffer.concat(err).toString("utf8"),
    };
  },

  async spawnDetached(h, command) {
    const r = await this.exec(h, `setsid nohup sh -c ${quote(command)} >/dev/null 2>&1 </dev/null &`, 30);
    if (r.exitCode !== 0) throw new Error(`phron spawn failed: ${r.stderr}`);
  },

  async writeFile(h, path, data, mode) {
    await http(`${envdUrl(h.id)}/files?${new URLSearchParams({ path })}`, {
      method: "POST",
      headers: { ...envdHeaders(h), "content-type": "application/octet-stream" },
      body: data as BodyInit,
    }, "phron write file");
    if (mode !== undefined) {
      const r = await this.exec(h, `chmod ${mode.toString(8)} ${quote(path)}`, 30);
      if (r.exitCode !== 0) throw new Error(`phron chmod failed: ${r.stderr}`);
    }
  },

  async readFile(h, path) {
    const res = await fetch(`${envdUrl(h.id)}/files?${new URLSearchParams({ path })}`, { headers: envdHeaders(h) });
    if (res.status === 404) return null;
    if (!res.ok) throw new HttpError(res.status, await res.text(), "phron read file");
    return new Uint8Array(await res.arrayBuffer());
  },

  status: (h) => sandboxState(h, REGION),

  // Our pause always keeps memory, so a stop that drops it does not exist.
  async stop() {
    throw new Unsupported("phron pauses always keep memory: there is no stop without it");
  },

  async resume(h) {
    const sb = await http(`${API}/v2/sandboxes/${h.id}/connect`, { method: "POST", headers: key(), json: { timeout: HOUR } }, "phron resume");
    if (sb.envdAccessToken) (h as PhronHandle).token = sb.envdAccessToken;
  },

  async sleepNow(h) {
    await pause(h);
  },

  async destroy(h) {
    await http(`${API}/sandboxes/${h.id}`, { method: "DELETE", headers: key() }, "phron delete");
  },
};
