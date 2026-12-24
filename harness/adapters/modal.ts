// Modal has no REST API, so this speaks the gRPC of its SDK (npm modal 0.12.1).
// Field numbers: modal_proto/*.proto in github.com/modal-labs/modal-client
import { randomUUID } from "node:crypto";
import { call, type CallOptions, DEADLINE_EXCEEDED, GrpcError, Message, pb, retrying, sessions, TRANSIENT, UNAUTHENTICATED, type Value } from "../grpc.ts";
import { requireEnv, sleep, uniqueName } from "../lib.ts";
import type { Adapter, Handle } from "./types.ts";

const API = "https://api.modal.com";
const APP = "sbx-bench";
const MISSING = 44; // exit code for a missing file
const HOUR = 3600;

// Image.debian_slim(), image builder 2026.10
const BUILDER = "2026.10";
const IMAGE = [
  "FROM python:3.13-slim-trixie",
  "RUN apt-get update",
  "RUN apt-get install -y gcc gfortran build-essential",
  "RUN pip install --upgrade pip wheel uv",
  "RUN echo 'debconf debconf/frontend select Noninteractive' | debconf-set-selections",
  'CMD ["sleep", "172800"]',
];

// Older clients get OMP_NUM_THREADS=1, which halves the CPUs tools use.
function plainControl(method: string, request: Uint8Array, headers: Record<string, string>, opts?: CallOptions) {
  return call(API, `/modal.client.ModalClient/${method}`, {
    "x-modal-client-type": "8",
    "x-modal-client-version": "1.0.0",
    "x-modal-libmodal-version": "modal-js/0.12.1",
    "x-modal-token-id": requireEnv("MODAL_TOKEN_ID"),
    "x-modal-token-secret": requireEnv("MODAL_TOKEN_SECRET"),
    ...headers,
  }, request, opts);
}

let auth = { token: "", renewAt: 0 };

async function authToken(): Promise<string> {
  if (Date.now() >= auth.renewAt) {
    const token = (await retrying(() => plainControl("AuthTokenGet", pb(), {}))).str(1);
    const { exp } = JSON.parse(Buffer.from(token.split(".")[1], "base64url").toString("utf8"));
    auth = { token, renewAt: (Date.now() + (exp ?? Date.now() / 1000 + 1200) * 1000) / 2 };
  }
  return auth.token;
}

async function control(method: string, request: Uint8Array, opts?: CallOptions) {
  return plainControl(method, request, { "x-modal-auth-token": await authToken() }, opts);
}

function checkBuild(result: Message) {
  if (result.num(1) !== 1) throw new Error(`modal image build failed (status ${result.num(1)}): ${result.str(2).slice(0, 300)}`);
}

async function prepare() {
  const app = await retrying(() => control("AppGetOrCreate", pb([1, APP], [3, 1]))); // 1 = create if missing
  const appId = app.str(1);
  const image = pb(...IMAGE.map((line): [number, Value] => [6, line]));
  const r = await retrying(() => control("ImageGetOrCreate", pb([2, image], [4, appId], [9, BUILDER])));
  const imageId = r.str(1);
  if (r.msg(2).num(1)) checkBuild(r.msg(2));
  else {
    console.error("modal: building the image (first run only)…");
    let result: Message | undefined;
    for (let entry = ""; !result; ) {
      await retrying(() => control("ImageJoinStreaming", pb([1, imageId], [2, { float: 55 }], [3, entry]), {
        timeoutMs: 70_000,
        onMessage: (m) => {
          if (m.str(3)) entry = m.str(3);
          if (m.msg(1).num(1)) result = m.msg(1);
        },
      }));
    }
    checkBuild(result);
  }
  return { appId, imageId };
}

// Before anything is timed: the first image build takes a minute.
const { appId, imageId } = await prepare();
sessions.get(API)?.session.close();
sessions.delete(API);

interface State {
  taskId: string;
  router: string;
  /** Not in the handle, so it can't be logged. */
  jwt: string;
  timeoutSecs: number;
  images: string[];
  memorySnapshots: string[];
  snapshotEnabled: boolean;
  stopped: boolean;
}
const states = new WeakMap<Handle, State>();

function stateOf(h: Handle): State {
  const s = states.get(h);
  if (!s) throw new Error(`modal: ${h.id} was not created by this process`);
  return s;
}

// Memory snapshots can lose background processes launched by exec. Have the
// entrypoint start them once the harness has uploaded the workload.
const LAUNCH = "/tmp/sbx-launch";
const ENTRYPOINT = ["/bin/sh", "-c", `
  [ -p ${LAUNCH} ] || mkfifo -m 600 ${LAUNCH} || exit 1
  while command=$(cat ${LAUNCH}); do sh -c "$command" </dev/null & done
`];

async function start(name: string, image: string, timeoutSecs: number, snapshotEnabled: boolean) {
  // Modal's default requests, so it bills what is used, with the same limits as everyone else.
  // Requests count cores, limits count vCPUs.
  const resources = pb([2, 128], [3, 125], [5, 8192], [7, 4000]); // memory, CPU, memory max, CPU max
  const definition = pb(
    ...(snapshotEnabled ? ENTRYPOINT : []).map((arg): [number, Value] => [1, arg]),
    [3, image],
    [5, resources],
    [7, timeoutSecs],
    [22, pb([1, 1])],
    [24, snapshotEnabled || undefined],
    [28, snapshotEnabled ? "vm" : undefined],
    [30, name],
  );
  // Not retried, or a second sandbox could be left behind.
  return sandboxAccess(await control("SandboxCreateV2", pb([1, appId], [2, definition])));
}

function sandboxAccess(r: Message) {
  const access = r.msg(5);
  return { id: r.str(1), taskId: r.str(3), jwt: access.str(1), router: access.str(2) };
}

async function router(h: Handle, method: string, request: Uint8Array | Iterable<Uint8Array>, opts?: CallOptions) {
  const s = stateOf(h);
  if (s.stopped) throw new Error(`modal: ${h.id} is stopped`);
  const send = () => call(new URL(s.router).origin, `/modal.task_command_router.TaskCommandRouter/${method}`, { authorization: `Bearer ${s.jwt}` }, request, opts);
  try {
    if (!s.router) throw new GrpcError(UNAUTHENTICATED, "no router access yet", `modal ${method}`);
    return await send();
  } catch (e) {
    if (!(e instanceof GrpcError) || e.code !== UNAUTHENTICATED) throw e;
    const r = await retrying(() => control("SandboxGetCommandRouterAccess", pb([1, h.id])));
    s.jwt = r.str(1);
    s.router = r.str(2);
    return await send();
  }
}

const PIPE = 1;
const DISCARD = 0;

async function startExec(h: Handle, argv: string[], output: number, timeoutSec?: number): Promise<string> {
  const execId = randomUUID().replaceAll("-", "");
  await retrying(() => router(h, "TaskExecStart", pb(
    [1, stateOf(h).taskId],
    [2, execId],
    ...argv.map((a): [number, Value] => [3, a]),
    [4, output],
    [5, output],
    [6, timeoutSec],
  )), 10, 10, TRANSIENT);
  return execId;
}

async function readOutput(h: Handle, execId: string, fd: number, deadline: number): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let offset = 0;
  for (let faults = 0; ; ) {
    try {
      await router(h, "TaskExecStdioRead", pb([1, stateOf(h).taskId], [2, execId], [3, offset], [4, fd]), {
        timeoutMs: Math.max(1, deadline - Date.now()),
        onMessage: (m) => {
          chunks.push(m.bytes(1));
          offset += m.bytes(1).length;
          faults = 0;
        },
      });
      return Buffer.concat(chunks);
    } catch (e) {
      if (!(e instanceof GrpcError) || !TRANSIENT.has(e.code) || ++faults > 8 || Date.now() > deadline) throw e;
      await sleep(10 * 2 ** faults);
    }
  }
}

async function waitExit(h: Handle, execId: string, deadline: number): Promise<number | null> {
  for (;;) {
    try {
      const r = await router(h, "TaskExecWait", pb([1, stateOf(h).taskId], [2, execId]), {
        timeoutMs: Math.min(60_000, Math.max(1, deadline - Date.now())),
      });
      const signal = r.num(2);
      return r.num(1) ?? (signal === undefined ? null : 128 + signal);
    } catch (e) {
      if (!(e instanceof GrpcError) || !TRANSIENT.has(e.code) || Date.now() > deadline) throw e;
      if (e.code !== DEADLINE_EXCEEDED) await sleep(1000);
    }
  }
}

function stdin(taskId: string, execId: string, data: Uint8Array): Iterable<Uint8Array> {
  return {
    *[Symbol.iterator]() {
      yield pb([1, pb([1, taskId], [2, execId])]);
      for (let i = 0; i < data.length; i += 256 * 1024) yield pb([2, data.subarray(i, i + 256 * 1024)]);
      yield pb([3, new Uint8Array(0)]);
    },
  };
}

async function run(h: Handle, argv: string[], timeoutSec: number, input?: Uint8Array) {
  const limit = Math.max(1, Math.ceil(timeoutSec));
  const execId = await startExec(h, argv, PIPE, limit);
  const deadline = Date.now() + (limit + 15) * 1000;
  const [exitCode, stdout, stderr] = await Promise.all([
    waitExit(h, execId, deadline),
    readOutput(h, execId, 0, deadline),
    readOutput(h, execId, 1, deadline),
    input && router(h, "TaskExecStdinWriteStream", stdin(stateOf(h).taskId, execId, input), { timeoutMs: limit * 1000 }),
  ]);
  return { exitCode, stdout, stderr };
}

// The harness may retry destroy after a partial cleanup.
async function remove(method: string, id: string) {
  try {
    await retrying(() => control(method, pb([1, id])));
  } catch (e) {
    if (!(e instanceof GrpcError && e.status === 404)) throw e;
  }
}

export const modal: Adapter = {
  name: "modal",
  size: "up to 4 vCPU / 8 GiB (requests 0.125 cores / 128 MiB)",

  async create(label) {
    const name = uniqueName(label);
    // The default life is 5 min, busy or not.
    const timeoutSecs = 80 * 60;
    const snapshotEnabled = label === "resume" || label === "check";
    const { id, ...access } = await start(name, imageId, timeoutSecs, snapshotEnabled);
    const h: Handle = { id, name };
    states.set(h, { ...access, timeoutSecs, images: [], memorySnapshots: [], snapshotEnabled, stopped: false });
    return h;
  },

  async exec(h, command, timeoutSec = 120) {
    const r = await run(h, ["/bin/sh", "-c", command], timeoutSec);
    return { exitCode: r.exitCode, stdout: r.stdout.toString("utf8"), stderr: r.stderr.toString("utf8") };
  },

  async spawnDetached(h, command) {
    if (stateOf(h).snapshotEnabled) {
      const r = await run(h, ["/bin/sh", "-c", `[ -p ${LAUNCH} ] && cat >${LAUNCH}`], 30, Buffer.from(command));
      if (r.exitCode !== 0) throw new Error("modal: could not send command to the entrypoint");
      return;
    }
    await startExec(h, ["/bin/sh", "-c", command], DISCARD);
  },

  async writeFile(h, path, data, mode) {
    const script = 'mkdir -p "$(dirname "$1")" && cat > "$1" && if [ -n "$2" ]; then chmod "$2" "$1"; fi';
    const r = await run(h, ["/bin/sh", "-c", script, "sh", path, mode?.toString(8) ?? ""], 300, data);
    if (r.exitCode !== 0) throw new Error(`modal write file failed: ${r.stderr.toString("utf8").slice(0, 200)}`);
  },

  async readFile(h, path) {
    const r = await run(h, ["/bin/sh", "-c", `[ -e "$1" ] || exit ${MISSING}; cat "$1"`, "sh", path], 300);
    if (r.exitCode === MISSING) return null;
    if (r.exitCode !== 0) throw new Error(`modal read file failed: ${r.stderr.toString("utf8").slice(0, 200)}`);
    return new Uint8Array(r.stdout);
  },

  async status(h) {
    const s = (await retrying(() => control("SandboxGetStatus", pb([1, h.id])))).msg(1);
    return { state: s.str(2) };
  },

  // A memory snapshot terminates the sandbox. Restore it only after the timed wake starts.
  async sleepNow(h) {
    const s = stateOf(h);
    const r = await router(h, "TaskSnapshotMemory", pb([1, s.taskId], [2, randomUUID()]), { timeoutMs: 300_000 });
    const snapshot = r.str(1);
    if (!snapshot) throw new Error("modal sleep: no memory snapshot was returned");
    s.memorySnapshots.push(snapshot);
    s.stopped = true;
    return async () => {
      const { id, ...access } = sandboxAccess(await control("SandboxRestoreV2", pb([1, snapshot])));
      h.id = id;
      Object.assign(s, access, { stopped: false });
    };
  },

  // Disk-only stop and resume.
  async stop(h) {
    const s = stateOf(h);
    const r = await router(h, "TaskSnapshotFilesystem", pb([1, s.taskId], [2, randomUUID()], [3, 24 * HOUR]), { timeoutMs: 300_000 });
    if (!r.str(1)) throw new Error("modal stop: no snapshot was returned");
    s.images.push(r.str(1));
    await remove("SandboxTerminateV2", h.id);
    s.stopped = true;
    for (let i = 0; i < 120; i++) {
      if ((await this.status(h)).state === "terminated") return;
      await sleep(500);
    }
    throw new Error("modal: sandbox did not terminate within 1 min");
  },

  async resume(h) {
    const s = stateOf(h);
    const snapshot = s.images.at(-1);
    if (!snapshot) throw new Error("modal resume: the sandbox was never stopped, so there is no disk to start from");
    const { id, ...access } = await start(String(h.name), snapshot, s.timeoutSecs, s.snapshotEnabled);
    h.id = id;
    Object.assign(s, access, { stopped: false });
  },

  async destroy(h) {
    const s = stateOf(h);
    if (!s.stopped) await remove("SandboxTerminateV2", h.id);
    for (const snapshot of s.memorySnapshots.toReversed()) await remove("SandboxSnapshotDelete", snapshot);
    for (const image of s.images) await remove("ImageDelete", image);
  },

  async usage(h, from, to) {
    const time = (d: Date) => pb([1, Math.floor(+d / 1000)], [2, (+d % 1000) * 1e6]);
    const r = await retrying(() => control("SandboxGetStats", pb([1, h.id], [2, time(from)], [3, time(to)])));
    // It counts whole samples of about 2 s, so scale to the time asked for.
    const covered = r.double(6) * HOUR;
    const scale = (+to - +from) / 1000 / covered;
    return covered ? { cpu_s: r.double(7) * scale, memory_gb_s: r.double(8) * scale } : undefined;
  },
};
