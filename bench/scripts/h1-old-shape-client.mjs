#!/usr/bin/env node
// Raw-TCP HTTP/1.1 old-shape workload client.
//
// Workloads:
//   d1    - C persistent keep-alive connections, depth 1 (one outstanding request each).
//   p16   - C persistent keep-alive connections, pipeline depth 16 (sliding window).
//   churn - C workers, each opening a fresh connection per request with Connection: close.
//
// Every point is duration-based: requests run until the deadline, then outstanding responses
// drain before the point completes. Every response must be HTTP/1.1 status 200 with
// Content-Length: 200 and a 200-byte body; any socket error, premature close, stall, malformed
// response, or zero-completion run fails the point with a nonzero exit.
//
// Output on success is one keyed line:
//   client workload=<d1|p16|churn> connections=<C> requests=<n> elapsed_ms=<n.n> req_s=<n.nn> errors=0
import net from "node:net";

const BODY_SIZE = 200;
const DEFAULT_DURATION_MS = 5000;
const DEFAULT_CONNECTIONS = 1;
const DEFAULT_HOST = "127.0.0.1";
const DEFAULT_PATH = "/";

const openSockets = new Set();

function usage() {
  return (
    "usage: node bench/scripts/h1-old-shape-client.mjs --port N " +
    "[--workload d1|p16|churn] [--connections N] [--duration-ms N] " +
    "[--host 127.0.0.1] [--path /]"
  );
}

function parseInteger(flag, raw, min, max) {
  if (!/^[0-9]+$/.test(raw)) {
    throw new Error(`${flag} expects an integer, got ${JSON.stringify(raw)}`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`${flag} expects an integer in ${min}..${max}, got ${JSON.stringify(raw)}`);
  }
  return value;
}

function parseArgs(argv) {
  const cfg = {
    host: DEFAULT_HOST,
    path: DEFAULT_PATH,
    port: null,
    workload: "d1",
    connections: DEFAULT_CONNECTIONS,
    durationMs: DEFAULT_DURATION_MS,
  };
  for (let i = 0; i < argv.length; i++) {
    let arg = argv[i];
    let inlineValue;
    const eq = arg.indexOf("=");
    if (arg.startsWith("--") && eq !== -1) {
      inlineValue = arg.slice(eq + 1);
      arg = arg.slice(0, eq);
    }
    const value = () => {
      if (inlineValue !== undefined) return inlineValue;
      if (i + 1 >= argv.length) throw new Error(`${arg} expects a value`);
      i += 1;
      return argv[i];
    };
    switch (arg) {
      case "--port":
        cfg.port = parseInteger("--port", value(), 1, 65535);
        break;
      case "--workload": {
        const workload = value();
        if (workload !== "d1" && workload !== "p16" && workload !== "churn") {
          throw new Error(
            `--workload expects d1, p16, or churn, got ${JSON.stringify(workload)}`,
          );
        }
        cfg.workload = workload;
        break;
      }
      case "--connections":
        cfg.connections = parseInteger("--connections", value(), 1, Number.MAX_SAFE_INTEGER);
        break;
      case "--duration-ms":
        cfg.durationMs = parseInteger("--duration-ms", value(), 1, Number.MAX_SAFE_INTEGER);
        break;
      case "--host": {
        const host = value();
        if (host.length === 0 || /[\s]/.test(host)) {
          throw new Error(`--host expects a non-empty host without whitespace, got ${JSON.stringify(host)}`);
        }
        cfg.host = host;
        break;
      }
      case "--path": {
        const path = value();
        if (!path.startsWith("/") || /[\s]/.test(path)) {
          throw new Error(`--path expects a path starting with / without whitespace, got ${JSON.stringify(path)}`);
        }
        cfg.path = path;
        break;
      }
      default:
        throw new Error(`unknown argument ${JSON.stringify(arg)}`);
    }
  }
  if (cfg.port === null) throw new Error("--port is required");
  return cfg;
}

function buildRequest(host, port, path, keepAlive) {
  const connection = keepAlive ? "keep-alive" : "close";
  return Buffer.from(
    `GET ${path} HTTP/1.1\r\nHost: ${host}:${port}\r\nConnection: ${connection}\r\n\r\n`,
    "latin1",
  );
}

// Try to parse one complete response from the front of buf. Returns
// { status: "incomplete" } | { status: "error", message } | { status: "ok", consumed }.
function tryParseResponse(buf) {
  const headEnd = buf.indexOf("\r\n\r\n");
  if (headEnd === -1) return { status: "incomplete" };
  const head = buf.subarray(0, headEnd).toString("latin1");
  const lines = head.split("\r\n");
  const statusLine = lines[0];
  if (!/^HTTP\/1\.1 200(?: |$)/.test(statusLine)) {
    return { status: "error", message: `unexpected status line ${JSON.stringify(statusLine)}` };
  }
  let contentLength = null;
  for (const line of lines.slice(1)) {
    const colon = line.indexOf(":");
    if (colon <= 0) {
      return { status: "error", message: `malformed header line ${JSON.stringify(line)}` };
    }
    const name = line.slice(0, colon).trim().toLowerCase();
    const value = line.slice(colon + 1).trim();
    if (name === "transfer-encoding") {
      return { status: "error", message: "transfer-encoded response refused" };
    }
    if (name === "content-length") {
      if (contentLength !== null) {
        return { status: "error", message: "duplicate Content-Length header" };
      }
      if (!/^[0-9]+$/.test(value) || Number(value) !== BODY_SIZE) {
        return { status: "error", message: `unexpected Content-Length ${JSON.stringify(value)}` };
      }
      contentLength = value;
    }
  }
  if (contentLength === null) {
    return { status: "error", message: "missing Content-Length header" };
  }
  const bodyStart = headEnd + 4;
  if (buf.length < bodyStart + BODY_SIZE) return { status: "incomplete" };
  return { status: "ok", consumed: bodyStart + BODY_SIZE };
}

function destroyOpenSockets() {
  for (const socket of openSockets) socket.destroy();
  openSockets.clear();
}

function runPersistent(cfg) {
  const { host, port, path, workload, connections, durationMs } = cfg;
  const stallMs = Math.max(5000, durationMs);
  const targetWindow = workload === "d1" ? 1 : 16;
  const request = buildRequest(host, port, path, true);

  return new Promise((resolve, reject) => {
    let settled = false;
    let stopping = false;
    let startedAt = 0;
    let connected = 0;
    let completed = 0;
    let deadlineTimer = null;
    const states = [];

    const fail = (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(deadlineTimer);
      for (const state of states) {
        state.closed = true;
        state.socket.destroy();
      }
      reject(error);
    };

    const maybeFinish = () => {
      if (settled || !stopping) return;
      if (!states.every((state) => state.closed && state.inFlight === 0)) return;
      if (completed === 0) {
        fail(new Error("completed zero requests"));
        return;
      }
      settled = true;
      clearTimeout(deadlineTimer);
      for (const state of states) state.socket.destroy();
      resolve({ completed, elapsedMs: performance.now() - startedAt });
    };

    const closeState = (state) => {
      if (state.closed) return;
      state.closed = true;
      state.socket.destroy();
      maybeFinish();
    };

    const sendWindow = (state) => {
      if (state.closed || stopping) return;
      const needed = targetWindow - state.inFlight;
      for (let i = 0; i < needed; i++) {
        state.inFlight += 1;
        state.socket.write(request);
      }
    };

    const drainResponses = (state) => {
      while (state.inFlight > 0) {
        const parsed = tryParseResponse(state.buffer);
        if (parsed.status === "incomplete") break;
        if (parsed.status === "error") {
          fail(new Error(`response on connection: ${parsed.message}`));
          return;
        }
        state.buffer = state.buffer.subarray(parsed.consumed);
        state.inFlight -= 1;
        completed += 1;
      }
      if (state.buffer.length > 0 && state.inFlight === 0) {
        fail(new Error("unexpected bytes after completed response"));
        return;
      }
      if (stopping) {
        if (state.inFlight === 0) closeState(state);
        return;
      }
      if (!state.closed && state.inFlight < targetWindow) sendWindow(state);
    };

    for (let i = 0; i < connections; i++) {
      const socket = net.createConnection({ host, port });
      openSockets.add(socket);
      const state = {
        socket,
        buffer: Buffer.alloc(0),
        inFlight: 0,
        closed: false,
      };
      states.push(state);
      socket.setNoDelay(true);
      socket.setTimeout(stallMs);
      socket.on("connect", () => {
        if (settled) return;
        connected += 1;
        if (connected !== connections) return;
        startedAt = performance.now();
        for (const s of states) {
          s.inFlight = targetWindow;
          for (let j = 0; j < targetWindow; j++) s.socket.write(request);
        }
        deadlineTimer = setTimeout(() => {
          stopping = true;
          for (const s of states) {
            if (!s.closed && s.inFlight === 0) closeState(s);
          }
          maybeFinish();
        }, durationMs);
      });
      socket.on("data", (chunk) => {
        if (settled || state.closed) return;
        state.buffer =
          state.buffer.length === 0 ? chunk : Buffer.concat([state.buffer, chunk]);
        drainResponses(state);
      });
      socket.on("error", (error) => fail(error));
      socket.on("timeout", () => fail(new Error(`connection stalled for ${stallMs} ms`)));
      socket.on("close", () => {
        openSockets.delete(socket);
        if (settled || state.closed) return;
        if (stopping && state.inFlight === 0 && state.buffer.length === 0) {
          state.closed = true;
          maybeFinish();
          return;
        }
        if (state.inFlight > 0) {
          fail(new Error(`connection closed with ${state.inFlight} outstanding response(s)`));
        } else if (state.buffer.length > 0) {
          fail(new Error("connection closed with buffered response bytes"));
        } else {
          fail(new Error("connection closed before the deadline"));
        }
      });
    }
  });
}

function oneChurnRequest(cfg) {
  const { host, port, path } = cfg;
  const stallMs = Math.max(5000, cfg.durationMs);
  const request = buildRequest(host, port, path, false);
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host, port });
    openSockets.add(socket);
    let buffer = Buffer.alloc(0);
    let settled = false;
    const finish = (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      openSockets.delete(socket);
      if (error) reject(error);
      else resolve();
    };
    const timer = setTimeout(
      () => finish(new Error(`churn request stalled for ${stallMs} ms`)),
      stallMs,
    );
    socket.setNoDelay(true);
    socket.on("connect", () => {
      if (!settled) socket.write(request);
    });
    socket.on("data", (chunk) => {
      if (settled) return;
      buffer = Buffer.concat([buffer, chunk]);
      const parsed = tryParseResponse(buffer);
      if (parsed.status === "incomplete") return;
      if (parsed.status === "error") {
        finish(new Error(`response: ${parsed.message}`));
        return;
      }
      if (parsed.consumed !== buffer.length) {
        finish(new Error("unexpected bytes after completed response"));
        return;
      }
      finish(null);
    });
    socket.on("error", (error) => finish(error));
    socket.on("close", () => {
      openSockets.delete(socket);
      if (settled) return;
      finish(new Error("connection closed before complete response"));
    });
  });
}

function runChurn(cfg) {
  const { connections, durationMs } = cfg;
  return new Promise((resolve, reject) => {
    let settled = false;
    let completed = 0;
    const startedAt = performance.now();
    const deadline = startedAt + durationMs;

    const fail = (error) => {
      if (settled) return;
      settled = true;
      destroyOpenSockets();
      reject(error);
    };

    const worker = async () => {
      while (!settled && performance.now() < deadline) {
        await oneChurnRequest(cfg);
        if (settled) return;
        completed += 1;
      }
    };

    const workers = [];
    for (let i = 0; i < connections; i++) workers.push(worker());
    Promise.all(workers).then(
      () => {
        if (settled) return;
        if (completed === 0) {
          fail(new Error("completed zero requests"));
          return;
        }
        settled = true;
        resolve({ completed, elapsedMs: performance.now() - startedAt });
      },
      (error) => fail(error),
    );
  });
}

async function main() {
  const cfg = parseArgs(process.argv.slice(2));
  const result =
    cfg.workload === "churn" ? await runChurn(cfg) : await runPersistent(cfg);
  if (result.completed <= 0) throw new Error("completed zero requests");
  if (!(result.elapsedMs > 0)) throw new Error("elapsed time was not positive");
  const reqPerSec = (result.completed * 1000) / result.elapsedMs;
  process.stdout.write(
    `client workload=${cfg.workload} connections=${cfg.connections} ` +
      `requests=${result.completed} elapsed_ms=${result.elapsedMs.toFixed(1)} ` +
      `req_s=${reqPerSec.toFixed(2)} errors=0\n`,
  );
}

main().catch((error) => {
  destroyOpenSockets();
  const message = error && error.message ? error.message : String(error);
  process.stderr.write(`h1-old-shape-client: ${message}\n${usage()}\n`);
  process.exit(1);
});
