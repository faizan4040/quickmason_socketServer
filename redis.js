/* Optional Redis link for running 2+ copies of this socket server (Scaling Step 5).

   REDIS_URL set   → socket.io Redis adapter: an event emitted on ANY instance (chat, GPS, /emit pushes)
                     reaches users connected to ANY other instance. Also gives a cluster-wide lock
                     so the cron scheduler fires each job once, not once per instance.
   REDIS_URL empty → nothing changes: the normal in-memory adapter, one instance, exactly as before.

   Upstash: use the "rediss://default:<password>@<host>:6379" URL (TCP, not the REST URL).
   If Redis can't be reached at start-up the server still starts on the in-memory adapter. */

import { createAdapter } from "@socket.io/redis-adapter";
import { Redis } from "ioredis";

const PREFIX = String(process.env.REDIS_PREFIX || "qm:") + "socket";
const CONNECT_TIMEOUT_MS = 8000;

const state = { mode: "memory", error: null, since: new Date() };
let cmd = null; // a normal client for locks (the pub/sub clients can't run commands)

function makeClient(url, name) {
  const c = new Redis(url, {
    connectionName: `qm-socket-${name}`,
    maxRetriesPerRequest: null, // pub/sub must keep retrying, never give up
    connectTimeout: CONNECT_TIMEOUT_MS,
    retryStrategy: (n) => Math.min(n * 500, 10_000),
    lazyConnect: true,
  });
  c.on("error", (e) => {
    // ioredis reconnects on its own; just keep the last error for the health check
    state.error = e.message;
  });
  c.on("ready", () => { state.error = null; });
  return c;
}

export async function setupRedis(io, { log = console.log } = {}) {
  const url = String(process.env.REDIS_URL || "").trim();
  if (!url) {
    log("redis: off (REDIS_URL not set) → single instance, in-memory adapter");
    return;
  }
  const pub = makeClient(url, "pub");
  const sub = pub.duplicate({ connectionName: "qm-socket-sub" });
  const lock = pub.duplicate({ connectionName: "qm-socket-cmd", maxRetriesPerRequest: 1 });
  sub.on("error", (e) => { state.error = e.message; });
  lock.on("error", (e) => { state.error = e.message; });
  try {
    await Promise.race([
      Promise.all([pub.connect(), sub.connect(), lock.connect()]),
      new Promise((_, rej) => setTimeout(() => rej(new Error("connect timeout")), CONNECT_TIMEOUT_MS)),
    ]);
    io.adapter(createAdapter(pub, sub, { key: PREFIX, requestsTimeout: 3000 }));
    cmd = lock;
    state.mode = "redis";
    state.error = null;
    state.since = new Date();
    log("redis: on → socket.io Redis adapter (multi-instance ready)");
  } catch (e) {
    // never block start-up on Redis: fall back to one in-memory instance
    state.mode = "memory";
    state.error = e.message;
    for (const c of [pub, sub, lock]) c.disconnect();
    console.error("redis: could not connect, using in-memory adapter →", e.message);
  }
}

export const redisOn = () => state.mode === "redis";

/** Cluster-wide "only one instance does this" lock. True = you won it.
    Without Redis there is only one instance, so it is always yours.
    If Redis fails mid-run we answer true: the cron routes hold their own MongoDB lock,
    so a rare double call is harmless, while a skipped payment run is not. */
export async function claimOnce(name, ttlMs) {
  if (!cmd) return true;
  try {
    const ok = await cmd.set(`${PREFIX}:once:${name}`, String(process.pid), "PX", Math.max(1000, Math.floor(ttlMs)), "NX");
    return ok === "OK";
  } catch (e) {
    state.error = e.message;
    return true;
  }
}

export const redisStatus = () => ({ mode: state.mode, error: state.error, since: state.since });
