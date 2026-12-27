// https://docs.railway.com/sandboxes.md. Sends the same requests as its SDK (npm railway 3.26.0):
// GraphQL for the sandbox, WebSockets for commands and files.
import { randomUUID } from "node:crypto";
import { http, HttpError, now, requireEnv, since, sleep } from "../lib.ts";
import type { Adapter, ExecResult, Handle } from "./types.ts";

const API = "https://backboard.railway.com/graphql/v2";
const GATEWAY = "wss://ssh.railway.com:2226/ws";
const FIELDS = "id status networkIsolation domains { prefix port domain } environmentId region sleepAfterIdleMinutes destroyAfterIdleMinutes idleTimeoutMinutes: destroyAfterIdleMinutes createdAt image failureReason";
const SILENT_MS = 30_000;
const KB = 1024;

async function graphql(query: string, variables: Record<string, unknown> = {}) {
  const what = `railway ${query.match(/\w+ Railway(\w+)/)![1]}`;
  const r = await http(API, {
    method: "POST",
    headers: { accept: "application/json", authorization: "Bearer " + requireEnv("RAILWAY_API_TOKEN"), "user-agent": "railway-ts-sdk/3.26.0" },
    json: { query, variables },
    signal: AbortSignal.timeout(60_000),
  }, what);
  if (r?.errors?.length || !r?.data) throw new Error(`${what}: ${r?.errors?.[0]?.message ?? "no data"}`);
  return r.data;
}

const environmentId = requireEnv("RAILWAY_ENVIRONMENT_ID");

async function get(h: Handle) {
  const { sandbox } = await graphql(`query RailwaySandbox($environmentId: String!, $id: String!) { sandbox(environmentId: $environmentId, id: $id) { ${FIELDS} } }`, { id: h.id, environmentId });
  if (!sandbox) throw new HttpError(404, "no such sandbox", "railway get");
  return sandbox;
}

interface ExecSocket {
  ws: WebSocket;
  reuse: boolean;
  pipeline: boolean;
}
interface FilesSocket {
  ws: WebSocket;
  scope: string;
  requests: number;
  timer?: NodeJS.Timeout;
}
interface Links {
  tokens: Map<string, { jwt: string; until: number }>;
  exec: Set<ExecSocket>;
  files?: FilesSocket;
}
const links = new WeakMap<Handle, Links>();

function linksOf(h: Handle): Links {
  let l = links.get(h);
  if (!l) links.set(h, (l = { tokens: new Map(), exec: new Set() }));
  return l;
}

function hangUp(h: Handle) {
  const l = linksOf(h);
  for (const { ws } of l.exec) ws.close(1000);
  l.exec.clear();
  l.files?.ws.close(1000);
  l.files = undefined;
}

/** The connection was lost. For a command: before it started. */
class Dropped extends Error {
  /** By the gateway, on a socket that had been used before. */
  retired?: string;
}
/** The sandbox's answer to a file request. */
class Refused extends Error {}

const parse = (text: string): any => {
  try {
    return JSON.parse(text) ?? {};
  } catch {
    return {};
  }
};
const reasonOf = (e: CloseEvent) => `code ${e.code} ${e.reason}`.trim();

async function token(h: Handle, scope: string): Promise<string> {
  const { tokens } = linksOf(h);
  const known = tokens.get(scope);
  if (known && known.until > Date.now()) return known.jwt;
  const asked = Date.now();
  const input = { environmentId, instanceId: h.id, kind: "sandbox", scope };
  const { generateShellToken: jwt } = await graphql("mutation RailwayGenerateShellToken($input: ShellTokenInput!) { generateShellToken(input: $input) }", { input });
  const { exp, iat } = parse(Buffer.from(jwt.split(".")[1] ?? "", "base64url").toString());
  tokens.set(scope, { jwt, until: asked + (exp - iat) * 1000 - 60_000 });
  return jwt;
}

const PROCESS = Math.random().toString(36).slice(2, 10);
let dialled = 0;

async function dial(h: Handle, path: "exec" | "files", scope: string): Promise<WebSocket> {
  const jwt = await token(h, scope);
  const ws = new WebSocket(`${GATEWAY}/${path}`, ["railway-shell", `railway-conn.${PROCESS}.${++dialled}`, jwt]);
  ws.binaryType = "arraybuffer";
  await new Promise<void>((resolve, reject) => {
    ws.onopen = () => resolve();
    ws.onerror = ws.onclose = () => {
      linksOf(h).tokens.delete(scope);
      reject(new Dropped(`railway ${path}: could not connect`));
    };
  });
  return ws;
}

const RETIRED = ["idle timeout", "tunnel stream budget spent", "tunnel closed", "token_expired"];
const TRANSIENT = [1001, 1006, 1012, 1013];

async function openExec(h: Handle): Promise<ExecSocket> {
  const ws = await dial(h, "exec", "shell");
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error("railway exec: no answer from the gateway"));
      ws.close();
    }, 60_000);
    ws.onclose = (e) => {
      clearTimeout(timer);
      reject(new (TRANSIENT.includes(e.code) ? Dropped : Error)(`railway exec: refused (${reasonOf(e)})`));
    };
    ws.onmessage = (e) => {
      const { type, data } = parse(e.data);
      if (type !== "exec_capabilities") return;
      clearTimeout(timer);
      resolve({ ws, reuse: data?.reuse === true, pipeline: data?.pipeline === true });
    };
    ws.send(JSON.stringify({ type: "exec_hello", data: { reuse: true, pipeline: true } }));
  });
}

function runOn(h: Handle, socket: ExecSocket, used: boolean, init: object, timeoutSec: number, detach: boolean): Promise<ExecResult> {
  const { ws } = socket;
  const { exec } = linksOf(h);
  return new Promise((resolve, reject) => {
    const stdout: Buffer[] = [];
    const stderr: Buffer[] = [];
    let begun = false;
    let confirmed = !socket.pipeline;
    let named = false;
    let late: Error | undefined;
    const send = (type: string, data?: object) => ws.send(JSON.stringify({ type, data }));
    const fail = (e: Error) => {
      clearTimeout(timer);
      ws.onmessage = ws.onclose = null;
      ws.close(1000);
      reject(e);
    };
    const finish = (exitCode: number | null, keep: boolean) => {
      if (late) return fail(late);
      clearTimeout(timer);
      ws.onmessage = null;
      ws.onclose = () => exec.delete(socket);
      if (keep) exec.add(socket);
      else ws.close(1000);
      resolve({ exitCode, stdout: Buffer.concat(stdout).toString("utf8"), stderr: Buffer.concat(stderr).toString("utf8") });
    };
    let timer = setTimeout(() => fail(new Error("railway exec: the command did not start within 60 s")), 60_000);
    const started = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        late = new Error(`railway exec: the command took over ${timeoutSec} s`);
        send("signal", { signal: "TERM" });
        timer = setTimeout(() => {
          send("signal", { signal: "KILL" });
          timer = setTimeout(() => fail(late!), 5000);
        }, 5000);
      }, timeoutSec * 1000);
    };
    const lost = (reason: string, code?: number) => {
      const retired = used && RETIRED.includes(reason);
      if (begun || !(retired || TRANSIENT.includes(code!))) return fail(new Error(`railway exec: ended without an exit code (${reason})`));
      fail(Object.assign(new Dropped(`railway exec: dropped before it started (${reason})`), retired && { retired: reason }));
    };
    ws.onclose = (e) => lost(RETIRED.includes(e.reason) ? e.reason : reasonOf(e), e.code);
    ws.onmessage = (e) => {
      if (typeof e.data !== "string") {
        begun = true;
        const frame = Buffer.from(e.data);
        if (frame[0] === 1) stdout.push(frame.subarray(1));
        if (frame[0] === 3) stderr.push(frame.subarray(1));
        return;
      }
      const { type, data } = parse(e.data);
      if (type === "error") return lost(data?.code === "token_expired" ? data.code : `${data?.code}: ${data?.message}`);
      begun = true;
      if (type === "exec_started") {
        confirmed = true;
        started();
      } else if (type === "durable_session") named = true;
      else if (type === "exit") {
        if (Number.isInteger(data?.exit_code)) finish(data.exit_code, socket.reuse);
        else lost("no exit code");
        return;
      }
      if (detach && confirmed && named) finish(null, false);
    };
    send("init_exec", init);
    send("stdin_close");
    if (!socket.pipeline) started();
  });
}

async function run(h: Handle, command: string, timeoutSec: number, detach = false): Promise<ExecResult> {
  const { exec, tokens } = linksOf(h);
  const read = (shell: string) => quote(`{ [ -r "$HOME/.profile" ] && ${shell} -n "$HOME/.profile" && . "$HOME/.profile"; } >/dev/null 2>&1; ${command}`);
  const init = {
    command: `if command -v bash >/dev/null 2>&1; then exec bash -c ${read("bash")}; else exec sh -c ${read("sh")}; fi`,
    // Sending the same name again can't start it twice.
    durable_session_name: `sdk-${randomUUID()}`,
  };
  for (let attempt = 1; ; attempt++) {
    try {
      const idle = attempt === 1 ? [...exec].findLast((s) => s.ws.readyState === WebSocket.OPEN) : undefined;
      if (idle) exec.delete(idle);
      return await runOn(h, idle ?? (await openExec(h)), !!idle, init, timeoutSec, detach);
    } catch (e) {
      if (attempt === 2 || !(e instanceof Dropped)) throw e;
      if (!e.retired || e.retired === "token_expired") tokens.delete("shell");
      if (!e.retired) await sleep(250);
    }
  }
}

/** Sends a request over a files socket and passes on the replies, until one is the last. */
function ask(f: FilesSocket, type: string, data: object, isLast: (type: string | number, bytes: Buffer, wait: () => void) => boolean): Promise<void> {
  const id = ++f.requests;
  const what = `railway ${type}`;
  return new Promise((resolve, reject) => {
    let timer: NodeJS.Timeout | undefined;
    const end = (e?: Error) => {
      clearTimeout(timer);
      f.ws.onmessage = f.ws.onclose = null;
      if (e) reject(e);
      else resolve();
    };
    const wait = () => {
      clearTimeout(timer);
      timer = setTimeout(() => end(new Dropped(`${what}: silent for ${SILENT_MS / 1000} s`)), SILENT_MS);
    };
    f.ws.onclose = (e) => end(new Dropped(`${what}: ${reasonOf(e)}`));
    f.ws.onmessage = (e) => {
      if (typeof e.data === "string") {
        const m = parse(e.data);
        if (m.id !== String(id)) return;
        const why = m.data?.message || "unknown error";
        if (m.type === "error") end(new (/connection lost/i.test(why) ? Dropped : Refused)(`${what}: ${why}`));
        else if (isLast(m.type, Buffer.alloc(0), wait)) end();
      } else {
        // Request, kind, sequence number, length.
        const b = Buffer.from(e.data);
        if (b.length < 12 || b.readUInt16BE(0) !== id) return;
        wait();
        if (isLast(b.readUInt16BE(2), b.subarray(12, 12 + b.readUInt32BE(8)), wait)) end();
      }
    };
    wait();
    f.ws.send(JSON.stringify({ type, id: String(id), data }));
  });
}

const READ = "files:read";
const WRITE = "files:read files:write";

async function withFiles<T>(h: Handle, scope: string, use: (f: FilesSocket) => Promise<T>): Promise<T> {
  const l = linksOf(h);
  for (let attempt = 1; ; attempt++) {
    let f: FilesSocket | undefined;
    try {
      if (l.files?.ws.readyState === WebSocket.OPEN && [scope, WRITE].includes(l.files.scope)) {
        f = l.files;
        l.files = undefined;
        clearTimeout(f.timer);
      }
      f ??= { ws: await dial(h, "files", scope), scope, requests: 0 };
      const result = await use(f);
      l.files?.ws.close(1000);
      l.files = f;
      f.timer = setTimeout(() => f!.ws.close(1000), 2000);
      return result;
    } catch (e) {
      f?.ws.close(1000);
      if (attempt > 3 || !(e instanceof Dropped)) throw e;
      await sleep(300);
    }
  }
}

async function upload({ ws, requests }: FilesSocket, data: Uint8Array, wait: () => void) {
  for (let at = 0, seq = 0; at === 0 || at < data.length; seq++) {
    while (ws.bufferedAmount > 128 * KB && ws.readyState === WebSocket.OPEN) await sleep(10);
    if (ws.readyState !== WebSocket.OPEN) return;
    const chunk = data.subarray(at, at + 64 * KB);
    at += 64 * KB;
    const head = Buffer.alloc(12);
    head.writeUInt16BE(requests, 0);
    head.writeUInt16BE(at < data.length ? 3 : 4, 2);
    head.writeUInt32BE(seq, 4);
    head.writeUInt32BE(chunk.length, 8);
    ws.send(Buffer.concat([head, chunk]));
    wait();
  }
}

const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;

export const railway: Adapter = {
  name: "railway",
  size: "4 vCPU / 8 GB",

  async create() {
    const input = {
      environmentId,
      // The default is the workspace's own choice.
      region: "us-east4-eqdc4a",
      // The default is 30 min.
      destroyAfterIdleMinutes: 90,
      // For stop(). A running command counts as use, a detached one too.
      sleepAfterIdleMinutes: 1,
      resources: { cpu: 4, memoryGB: 8 },
    };
    let { sandboxCreate: sb } = await graphql(`mutation RailwaySandboxCreate($input: SandboxCreateInput!) { sandboxCreate(input: $input) { ${FIELDS} } }`, { input });
    const h: Handle = { id: sb.id };
    try {
      const t0 = now();
      for (let pause = 250; sb.status !== "RUNNING" && sb.status !== "SLEEPING"; pause = Math.min(pause * 2, 1000)) {
        if (sb.status !== "CREATING") throw new Error(`railway create: the sandbox is ${sb.status} ${sb.failureReason ?? ""}`);
        if (since(t0) > 300_000) throw new Error("railway create: not running after 5 min");
        await sleep(pause);
        sb = await get(h);
      }
    } catch (e) {
      await this.destroy(h).catch(() => {});
      throw e;
    }
    return h;
  },

  exec(h, command, timeoutSec = 120) {
    return run(h, command, timeoutSec);
  },

  // Not with &: the sandbox would fall asleep under it.
  async spawnDetached(h, command) {
    const r = await run(h, command, 30, true);
    if (r.exitCode) throw new Error(`railway spawn failed: ${r.stderr}`);
  },

  async writeFile(h, path, data, mode) {
    await withFiles(h, WRITE, (f) => ask(f, "write_start", { path, mode: mode ?? 0, size: data.length }, (type, _, wait) => {
      if (type === "write_ready") upload(f, data, wait);
      return type === "ok";
    }));
    if (mode === undefined) return;
    const r = await run(h, `chmod ${mode.toString(8).padStart(3, "0")} -- ${quote(path)}`, 30);
    if (r.exitCode !== 0) throw new Error(`railway chmod failed: ${r.stderr}`);
  },

  async readFile(h, path) {
    try {
      return await withFiles(h, READ, async (f) => {
        const parts: Buffer[] = [];
        let offset = 0;
        for (let length = 2048 * KB; ; ) {
          const t0 = now();
          let got = 0;
          await ask(f, "read", { path, offset, length }, (type, bytes) => {
            parts.push(bytes);
            got += bytes.length;
            return type === 2;
          });
          if (got < length) return new Uint8Array(Buffer.concat(parts));
          offset += got;
          // About 5 s each.
          length = Math.min(32 * KB * KB, length * 4, Math.max(256 * KB, Math.round((length * 5000) / Math.max(since(t0), 1))));
        }
      });
    } catch (e) {
      if (e instanceof Refused && /file does not exist|no such file|not found/i.test(e.message)) return null;
      throw e;
    }
  },

  async status(h) {
    const sb = await get(h);
    return { state: sb.status, region: sb.region };
  },

  // There is no call for it: it falls asleep after a minute without use, and loses its memory.
  async stop(h) {
    hangUp(h);
    const t0 = now();
    while ((await get(h)).status !== "SLEEPING") {
      if (since(t0) > 600_000) throw new Error("railway stop: still awake after 10 min");
      await sleep(2000);
    }
    // It refuses commands for a moment longer.
    await sleep(2000);
  },

  // The next command wakes it.
  async resume() {},

  async destroy(h) {
    hangUp(h);
    await graphql(`mutation RailwaySandboxDestroy($id: String!, $environmentId: String!) { sandboxDestroy(id: $id, environmentId: $environmentId) { ${FIELDS} } }`, { id: h.id, environmentId });
  },
};
