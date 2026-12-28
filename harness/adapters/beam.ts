// https://docs.beam.cloud/v2/sandbox/overview.md. Speaks the gRPC of its SDK (PyPI beam-client 0.2.245, beta9 0.1.303).
// Field numbers: beta9/clients/*/__init__.py in the beta9 wheel
import { createHash, randomUUID } from "node:crypto";
import { call, type CallOptions, DEADLINE_EXCEEDED, GrpcError, type Message, pb, sessions, UNAVAILABLE, type Value } from "../grpc.ts";
import { requireEnv, sleep } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://gateway.beam.cloud";
const CHUNK = 4 << 20;
const RETRY_MS = 120_000;
const PYTHON = "python3.11";

const quote = (s: string) => `'${s.replace(/'/g, `'\\''`)}'`;

function send(path: string, request: Uint8Array, opts?: CallOptions, headers: Record<string, string> = {}) {
  return call(API, path, {
    authorization: `Bearer ${requireEnv("BEAM_TOKEN")}`,
    "x-beta9-caller": "cli/0.1.303",
    ...headers,
  }, request, opts);
}

async function prepare() {
  const image = await send("/image.ImageService/VerifyImageBuild", pb([1, PYTHON], [12, true]));
  let imageId = image.str(1);
  if (!image.num(3)) {
    console.error("beam: building the image (first run only)…");
    let built: Message | undefined;
    let said = "";
    await send("/image.ImageService/BuildImage", pb([1, PYTHON], [12, true]), {
      timeoutMs: 600_000,
      onMessage: (m) => {
        said = m.str(2) || said;
        if (m.num(3)) built = m;
      },
    });
    if (!built?.num(4)) throw new Error(`beam image build failed: ${said.slice(0, 300)}`);
    imageId = built.str(1);
  }
  const stub = await send("/gateway.GatewayService/GetOrCreateStub", pb(
    [2, imageId],
    [3, "sandbox"],
    [4, "sandbox"],
    [5, PYTHON],
    [6, 4000],
    [7, 8192],
    // How long it lives, busy or not. The default is 10 min.
    [12, { float: 80 * 60 }],
    [13, 1],
    [15, 100],
    [17, true],
    [22, pb([1, "queue_depth"], [2, 1], [3, 1])],
    [23, pb([1, 3600], [2, 3])],
    [24, 1],
    [25, "{}"],
    [30, "tail"],
    [30, "-f"],
    [30, "/dev/null"],
    [33, "sbx-bench"],
    [50, true], // use_vm: a microVM instead of gVisor
  ));
  if (!stub.num(1)) throw new Error(`beam stub: ${stub.str(3)}`);
  return stub.str(2);
}

// Before anything is timed: the first image build can take a minute.
const stubId = await prepare();
sessions.get(API)?.session.close();
sessions.delete(API);

const RETRIED = new Set(["Failed to connect to sandbox", "Failed to get sandbox stdout", "Failed to get sandbox stderr", "Failed to get sandbox status"]);
const STARTING = /failed to connect to sandbox|process manager (is )?not ready|process manager failed to become ready|process manager client not ready|waiting for connections to become ready/i;
const answered = new Map<string, string[]>();

/** Tries again like the SDK. The id keeps a repeat from running twice, the ack lets Beam forget an earlier answer. */
async function ask(method: string, id: string, fields: [number, Value | undefined][] = [], timeoutMs = RETRY_MS): Promise<Message> {
  const requestId = randomUUID();
  const done = answered.get(id) ?? [];
  answered.set(id, done);
  const ack = done.shift();
  const headers = { "x-beta9-request-id": requestId, ...(ack && { "x-beta9-request-ack": ack }) };
  const path = method === "StopContainer" ? "/gateway.GatewayService/" : "/pod.PodService/";
  const end = performance.now() + RETRY_MS;
  for (let pause = 200; ; pause = Math.min(pause * 1.5, 2000)) {
    try {
      const r = await send(path + method, pb([1, id], ...fields), { timeoutMs }, headers);
      if (!RETRIED.has(r.str(2)) || performance.now() > end) {
        done.push(requestId);
        return r;
      }
    } catch (e) {
      if (!(e instanceof GrpcError) || (e.code !== UNAVAILABLE && e.code !== DEADLINE_EXCEEDED) || performance.now() > end) throw e;
    }
    await sleep(pause);
  }
}

function check(r: Message, what: string): Message {
  if (!r.num(1)) throw new Error(`beam ${what}: ${r.str(2).slice(0, 300) || "failed"}`);
  return r;
}

async function askWhenStarted(method: string, id: string, fields: [number, Value][], timeoutMs: number) {
  const end = performance.now() + 90_000;
  for (;;) {
    const r = await ask(method, id, fields, timeoutMs);
    if (r.num(1) || !STARTING.test(r.str(2)) || performance.now() > end) return check(r, method);
    await sleep(50);
  }
}

async function start(h: Handle, argv: string[]): Promise<number> {
  const r = await askWhenStarted("SandboxExec", h.id, [[2, argv.map(quote).join(" ")]], 15_000);
  const pid = r.num(3);
  if (!pid) throw new Error("beam SandboxExec: no process was started");
  return pid;
}

async function output(h: Handle, method: string, pid: number): Promise<string> {
  for (let all = ""; ; ) {
    const part = check(await ask(method, h.id, [[2, pid]], 30_000), method).str(3);
    if (!part) return all;
    all += part;
  }
}

async function run(h: Handle, argv: string[], timeoutSec: number) {
  const end = performance.now() + timeoutSec * 1000;
  const pid = await start(h, argv);
  // -1, which reads as a huge number, means still running.
  const poll = async () => (await askWhenStarted("SandboxStatus", h.id, [[2, pid]], 5000)).num(4) ?? 0;
  let exitCode = await poll();
  while (exitCode > 255) {
    if (performance.now() > end) {
      await ask("SandboxKill", h.id, [[2, pid]], 10_000).catch(() => {});
      throw new Error(`beam exec: the command took over ${timeoutSec} s`);
    }
    exitCode = await poll();
    if (exitCode > 255) await sleep(100);
  }
  const [stdout, stderr] = await Promise.all([output(h, "SandboxStdout", pid), output(h, "SandboxStderr", pid)]);
  return { exitCode, stdout, stderr };
}

async function createPod(request: Uint8Array) {
  // Not retried, or a second sandbox could be left behind.
  const r = await send("/pod.PodService/CreatePod", request, { timeoutMs: 180_000 });
  if (!r.num(1) || !r.str(2)) throw new Error(`beam create: ${r.str(3).slice(0, 300) || "no sandbox was returned"}`);
  return { id: r.str(2), stub: r.str(4) || stubId };
}

export const beam: Adapter = {
  name: "beam",
  size: "4 vCPU / 8 GiB",

  async create() {
    return createPod(pb([1, stubId]));
  },

  async exec(h, command, timeoutSec = 120) {
    return run(h, ["/bin/sh", "-c", command], timeoutSec);
  },

  async spawnDetached(h, command) {
    await start(h, ["/bin/sh", "-c", `exec >/dev/null 2>&1 </dev/null; ${command}`]);
  },

  async writeFile(h, path, data, mode = 0o644) {
    const staged = `${path}.beta9-${randomUUID().replaceAll("-", "")}`;
    for (let i = 0; i === 0 || i < data.length; i += CHUNK) {
      check(await ask("SandboxUploadFile", h.id, [[2, staged], [3, mode], [4, data.subarray(i, i + CHUNK)], [5, i]]), "write file");
    }
    const sum = await run(h, ["sha256sum", "--", staged], 120);
    if (sum.stdout.split(" ")[0] !== createHash("sha256").update(data).digest("hex")) throw new Error(`beam write file: ${path} arrived damaged ${sum.stderr.slice(0, 200)}`);
    const moved = await run(h, ["mv", "--", staged, path], 120);
    if (moved.exitCode !== 0) throw new Error(`beam write file failed: ${moved.stderr.slice(0, 200)}`);
  },

  async readFile(h, path) {
    const chunks: Buffer[] = [];
    for (let offset = 0; ; offset += CHUNK) {
      const r = await ask("SandboxDownloadFile", h.id, [[2, path], [3, offset], [4, CHUNK]]);
      if (!r.num(1) && /no such file/i.test(r.str(2))) return null;
      chunks.push(check(r, "read file").bytes(3));
      if (r.bytes(3).length < CHUNK) return new Uint8Array(Buffer.concat(chunks));
    }
  },

  async status(h) {
    return { state: check(await ask("SandboxStatus", h.id, [], 5000), "status").str(3) };
  },

  // A sandbox can't be paused: snapshot its memory and disk, then start a new one from that.
  async stop(h) {
    const r = check(await send("/pod.PodService/SandboxSnapshotMemory", pb([1, String(h.stub)], [2, h.id]), { timeoutMs: 600_000 }), "snapshot");
    if (!r.str(3)) throw new Error("beam stop: no snapshot was returned");
    h.checkpoint = r.str(3);
    await this.destroy(h);
    for (let i = 0; i < 120; i++) {
      if ((await this.status(h)).state === "exited") return;
      await sleep(500);
    }
    throw new Error("beam: the sandbox did not stop within 1 min");
  },

  async resume(h) {
    if (!h.checkpoint) throw new Error("beam resume: the sandbox was never stopped, so there is no snapshot to start from");
    Object.assign(h, await createPod(pb([3, String(h.checkpoint)])));
  },

  async destroy(h) {
    check(await ask("StopContainer", h.id), "delete");
  },
};
