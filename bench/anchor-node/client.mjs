// Anchor HTTP client in Node: single process, node:http (H1 keep-alive) or
// node:http2 (h2c prior knowledge), with fixed-duration same-process warmup
// and measured windows, validation of every response, and one keyed
// `cperf-client` row on stdout.
//
// Workload definitions (shared with bench/anchor-hyper):
//   bodyless     : GET `/` -> 200 Content-Length 0
//   small        : GET `/` -> 200 fixed 200-byte body
//   upload       : POST `/` body is 4096 bytes, byte k = k % 251; peer
//                  validates the body and returns 200 fixed 200-byte body
//   streaming    : GET `/` -> 8 x 512 B chunks, chunk i is 512 copies of
//                  0x41+i (offset k -> 0x41 + floor(k/512))
//   duplex (h2)  : POST `/` request body is 8 x 512 B chunks, chunk i is 512
//                  copies of 0x31+i; response is 8 x 512 B chunks, chunk i is
//                  512 copies of 0x71+i; both sides stream and validate
//   subscription : (h2) GET `/` -> 8 x 512 B message chunks, chunk i is 512
//                  copies of 0x61+i
//   backpressure : GET `/` -> 262144 bytes in 512 B chunks, byte k = k % 251
//   handshake    : client workload only; bodyless request with `--handshake
//                  cold` opening a fresh connection/session per operation or
//                  `reuse` over retained connections
//
// Row schema (one line, shared with bench/anchor-hyper --role client):
//   cperf-client client=node protocol=<h1|h2> workload=<name>
//     runtime=single workers=1 declared_workers=1 connections=<n>
//     max_connections=<default|n> m=<n> concurrency=<n> pending_limit=<n>
//     handshake=<cold|reuse|none> warmup_s=<f.3> measure_s=<f.3> wall_s=<f.3>
//     completed=<n> failed=<n> busy=0 req_s=<f.3> p50_ns=<n> p99_ns=<n>
// `wall_s` is the measured-window wall seconds (warmup end through the end of
// the measured loops). When `ANCHOR_METRICS_DIR` is set non-empty, the
// process writes `<dir>/<pid>.metrics` with window_cpu_s, pre_window_cpu_s,
// total_cpu_s, total_wall_s and measure_wall_s before printing the row.
// The row is printed after the measured window; the process then waits for
// stdin EOF before exiting (nonzero when any operation failed) so the
// orchestrator can sample process CPU before releasing stdin.
import fs from "node:fs";
import http from "node:http";
import http2 from "node:http2";
import { once } from "node:events";

const fixedBodySize = 200;
const bodyPrefix = "sc-http-lean bench-serving fixed 200-byte response body ";
const fixedBody = Buffer.from(
  bodyPrefix + "x".repeat(fixedBodySize - Buffer.byteLength(bodyPrefix, "utf8")),
  "utf8",
);
if (fixedBody.length !== fixedBodySize) {
  throw new Error(`fixed body is ${fixedBody.length} bytes, expected ${fixedBodySize}`);
}
const chunkSize = 512;
const chunkCount = 8;
const uploadSize = 4096;
const backpressureSize = 256 * 1024;
const patternMod = 251;

const emptyBody = Buffer.alloc(0);
const uploadBody = patternBuffer(uploadSize);
const backpressureBody = patternBuffer(backpressureSize);
const streamingBody = chunkedPattern(chunkCount * chunkSize, chunkSize, 0x41);
const subscriptionBody = chunkedPattern(chunkCount * chunkSize, chunkSize, 0x61);
const duplexRequestBody = chunkedPattern(chunkCount * chunkSize, chunkSize, 0x31);
const duplexRequestBodyChunks = Array.from({ length: chunkCount }, (_, i) =>
  duplexRequestBody.subarray(i * chunkSize, (i + 1) * chunkSize),
);
const duplexResponseBody = chunkedPattern(chunkCount * chunkSize, chunkSize, 0x71);

function patternBuffer(length) {
  const buffer = Buffer.allocUnsafe(length);
  for (let i = 0; i < length; i++) {
    buffer[i] = i % patternMod;
  }
  return buffer;
}

function chunkedPattern(length, chunkLength, base) {
  const buffer = Buffer.allocUnsafe(length);
  for (let i = 0; i < length; i++) {
    buffer[i] = base + Math.floor(i / chunkLength);
  }
  return buffer;
}

const usage = `usage: node client.mjs --proto <h1|h2> --port <n> [--host <addr>] [--workload <bodyless|small|upload|streaming|duplex|subscription|handshake|backpressure>] [--warmup-ms <n>|--warmup-seconds <s>] [--duration-ms <n>|--measure-seconds <s>] [--connections <n>] [--max-connections <n>] [--m <n>] [--concurrency <n>] [--handshake <cold|reuse|none>]
workloads: bodyless, small, upload, streaming, duplex (h2), subscription (h2), handshake (--handshake cold|reuse), backpressure
The client prints one \`cperf-client ...\` keyed row after the measured window, then waits for stdin EOF before exiting (nonzero on any failure).`;

function usageError(message) {
  fs.writeSync(2, `anchor-node client: ${message}\n${usage}\n`);
  process.exit(2);
}

function parsePositiveInteger(value, flag) {
  if (!/^[0-9]+$/.test(value ?? "")) {
    usageError(`${flag} expects a positive integer, got ${JSON.stringify(value)}`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) {
    usageError(`${flag} expects a positive integer, got ${JSON.stringify(value)}`);
  }
  return number;
}

function parseSeconds(value, flag, positive) {
  const number = Number(value);
  if (!Number.isFinite(number) || (positive ? number <= 0 : number < 0)) {
    usageError(`${flag} expects a ${positive ? "positive" : "non-negative"} number, got ${JSON.stringify(value)}`);
  }
  return number;
}

function parseMilliseconds(value, flag, positive) {
  const number = Number(value);
  if (!Number.isFinite(number) || (positive ? number <= 0 : number < 0)) {
    usageError(`${flag} expects a ${positive ? "positive" : "non-negative"} number of ms, got ${JSON.stringify(value)}`);
  }
  return number;
}

function parseArgs(argv) {
  const options = {
    proto: null,
    host: "127.0.0.1",
    port: null,
    workload: "bodyless",
    warmupMs: 2000,
    measureMs: 5000,
    connections: null,
    maxConnections: null,
    m: 8,
    concurrency: 1,
    handshake: null,
  };
  for (let i = 0; i < argv.length; i++) {
    const flag = argv[i];
    const value = () => {
      i += 1;
      if (i >= argv.length) {
        usageError(`${flag} requires a value`);
      }
      return argv[i];
    };
    switch (flag) {
      case "--proto": {
        const parsed = value();
        if (parsed !== "h1" && parsed !== "h2") {
          usageError(`unknown protocol ${JSON.stringify(parsed)} (expected h1 or h2)`);
        }
        options.proto = parsed;
        break;
      }
      case "--host":
        options.host = value();
        if (options.host.length === 0) {
          usageError("--host must not be empty");
        }
        break;
      case "--port": {
        const port = parsePositiveInteger(value(), "--port");
        if (port > 65535) {
          usageError("--port exceeds 65535");
        }
        options.port = port;
        break;
      }
      case "--workload": {
        const parsed = value();
        if (
          ![
            "bodyless",
            "small",
            "upload",
            "streaming",
            "duplex",
            "subscription",
            "handshake",
            "backpressure",
          ].includes(parsed)
        ) {
          usageError(`unknown workload ${JSON.stringify(parsed)}`);
        }
        options.workload = parsed;
        break;
      }
      case "--warmup-ms":
        options.warmupMs = parseMilliseconds(value(), "--warmup-ms", false);
        break;
      case "--warmup-seconds":
        options.warmupMs = parseSeconds(value(), "--warmup-seconds", false) * 1000;
        break;
      case "--duration-ms":
        options.measureMs = parseMilliseconds(value(), "--duration-ms", true);
        break;
      case "--measure-seconds":
        options.measureMs = parseSeconds(value(), "--measure-seconds", true) * 1000;
        break;
      case "--connections":
        options.connections = parsePositiveInteger(value(), "--connections");
        break;
      case "--max-connections": {
        const raw = value();
        options.maxConnections =
          raw === "default" ? null : parsePositiveInteger(raw, "--max-connections");
        break;
      }
      case "--m":
        options.m = parsePositiveInteger(value(), "--m");
        break;
      case "--concurrency":
        options.concurrency = parsePositiveInteger(value(), "--concurrency");
        break;
      case "--handshake": {
        const parsed = value();
        if (!["cold", "reuse", "none"].includes(parsed)) {
          usageError(
            `unknown handshake mode ${JSON.stringify(parsed)} (expected cold, reuse or none)`,
          );
        }
        options.handshake = parsed;
        break;
      }
      case "--runtime": {
        const parsed = value();
        if (parsed !== "single") {
          usageError(`anchor-node client is single process; runtime must be single, got ${JSON.stringify(parsed)}`);
        }
        break;
      }
      case "--help":
      case "-h":
        fs.writeSync(1, `${usage}\n`);
        process.exit(0);
        break;
      default:
        usageError(`unexpected argument ${JSON.stringify(flag)}`);
    }
  }
  if (options.proto === null) {
    usageError("--proto is required");
  }
  if (options.port === null) {
    usageError("--port is required");
  }
  if (options.handshake === null) {
    options.handshake = options.workload === "handshake" ? "cold" : "none";
  }
  if (options.workload === "handshake" && options.handshake === "none") {
    usageError("--workload handshake requires --handshake cold|reuse");
  }
  if (
    options.proto === "h1" &&
    (options.workload === "duplex" || options.workload === "subscription")
  ) {
    usageError("--workload duplex/subscription requires --proto h2");
  }
  if (
    options.connections !== null &&
    options.maxConnections !== null &&
    options.connections > options.maxConnections
  ) {
    usageError("--connections must not exceed --max-connections");
  }
  options.effectiveConnections =
    options.connections ?? options.maxConnections ?? 1;
  options.maxConnectionsLabel =
    options.maxConnections === null ? "default" : String(options.maxConnections);
  return options;
}

class Semaphore {
  constructor(permits) {
    this.available = permits;
    this.waiters = [];
  }

  acquire() {
    if (this.available > 0) {
      this.available -= 1;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.waiters.push(resolve);
    });
  }

  release() {
    const next = this.waiters.shift();
    if (next) {
      next();
    } else {
      this.available += 1;
    }
  }
}

function workloadSpec(workload) {
  switch (workload) {
    case "bodyless":
    case "handshake":
      return { method: "GET", body: null, expected: emptyBody };
    case "small":
      return { method: "GET", body: null, expected: fixedBody };
    case "upload":
      return { method: "POST", body: uploadBody, expected: fixedBody };
    case "streaming":
      return { method: "GET", body: null, expected: streamingBody };
    case "subscription":
      return { method: "GET", body: null, expected: subscriptionBody };
    case "duplex":
      return { method: "POST", body: null, duplex: true, expected: duplexResponseBody };
    case "backpressure":
      return { method: "GET", body: null, expected: backpressureBody };
    default:
      throw new Error(`unknown workload ${workload}`);
  }
}

function checkContentLength(headers, expectedLength) {
  const raw = headers["content-length"];
  if (raw === undefined) {
    return;
  }
  const value = Array.isArray(raw) ? raw[0] : raw;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 0) {
    throw new Error(`invalid content-length ${JSON.stringify(value)}`);
  }
  if (parsed !== expectedLength) {
    throw new Error(
      `content-length ${parsed} != expected body length ${expectedLength}`,
    );
  }
}

function makeBodyValidator(expected) {
  let offset = 0;
  return {
    update(chunk) {
      if (offset + chunk.length > expected.length) {
        throw new Error(
          `response body exceeds expected length ${expected.length}: got at least ${offset + chunk.length}`,
        );
      }
      const expectedSlice = expected.subarray(offset, offset + chunk.length);
      if (!expectedSlice.equals(chunk)) {
        throw new Error(`response body mismatch at offset ${offset}`);
      }
      offset += chunk.length;
    },
    finish() {
      if (offset !== expected.length) {
        throw new Error(
          `response body length ${offset} != expected ${expected.length}`,
        );
      }
    },
  };
}

function performH1Request(options, spec, agent, cold) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const fail = (error) => {
      if (!settled) {
        settled = true;
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    };
    const headers = {};
    if (spec.body) {
      headers["Content-Length"] = String(spec.body.length);
    }
    if (cold) {
      headers["Connection"] = "close";
    }
    const request = http.request({
      host: options.host,
      port: options.port,
      path: "/",
      method: spec.method,
      agent: cold ? false : agent,
      headers,
    });
    request.on("error", fail);
    request.on("response", (response) => {
      let validator;
      try {
        if (response.statusCode !== 200) {
          throw new Error(`unexpected status ${response.statusCode}`);
        }
        checkContentLength(response.headers, spec.expected.length);
        validator = makeBodyValidator(spec.expected);
      } catch (error) {
        response.resume();
        fail(error);
        return;
      }
      response.on("data", (chunk) => {
        if (settled) {
          return;
        }
        try {
          validator.update(chunk);
        } catch (error) {
          response.destroy();
          fail(error);
        }
      });
      response.on("error", fail);
      response.on("aborted", () => fail(new Error("response aborted")));
      response.on("end", () => {
        if (settled) {
          return;
        }
        try {
          validator.finish();
          settled = true;
          resolve();
        } catch (error) {
          fail(error);
        }
      });
    });
    if (spec.body) {
      request.end(spec.body);
    } else {
      request.end();
    }
  });
}

function connectH2Session(host, port) {
  return new Promise((resolve, reject) => {
    const session = http2.connect(`http://${host}:${port}`);
    const onConnect = () => {
      session.off("error", onError);
      // Keep a listener so a late session error does not crash the process;
      // active streams fail through their own error/close events.
      session.on("error", () => {});
      resolve(session);
    };
    const onError = (error) => {
      session.off("connect", onConnect);
      try {
        session.destroy();
      } catch {
        // ignore teardown error on a failed connect
      }
      reject(error);
    };
    session.once("connect", onConnect);
    session.once("error", onError);
  });
}

function performH2Request(options, spec, session) {
  return new Promise((resolve, reject) => {
    let settled = false;
    let stream = null;
    const fail = (error) => {
      if (!settled) {
        settled = true;
        reject(error instanceof Error ? error : new Error(String(error)));
      }
      if (stream !== null && !stream.destroyed) {
        stream.destroy();
      }
    };
    const headers = { ":method": spec.method, ":path": "/" };
    if (spec.body) {
      headers["content-length"] = String(spec.body.length);
    } else if (spec.duplex) {
      headers["content-length"] = String(duplexRequestBody.length);
    }
    stream = session.request(headers);
    let status = null;
    let responseStarted = false;
    let responseEnded = false;
    let requestFinished = !spec.duplex;
    const validator = makeBodyValidator(spec.expected);
    const finishIfDone = () => {
      if (settled || !responseEnded || !requestFinished) {
        return;
      }
      try {
        if (!responseStarted) {
          throw new Error("response completed without headers");
        }
        if (status !== 200) {
          throw new Error(`unexpected status ${status}`);
        }
        validator.finish();
        settled = true;
        resolve();
      } catch (error) {
        fail(error);
      }
    };
    stream.on("error", fail);
    stream.on("close", () => {
      if (!settled && !(responseEnded && requestFinished)) {
        fail(new Error("stream closed before completion"));
      }
    });
    stream.on("response", (responseHeaders) => {
      try {
        status = Number(responseHeaders[":status"]);
        if (status !== 200) {
          throw new Error(`unexpected status ${responseHeaders[":status"]}`);
        }
        checkContentLength(responseHeaders, spec.expected.length);
        responseStarted = true;
      } catch (error) {
        fail(error);
      }
    });
    stream.on("data", (chunk) => {
      if (settled) {
        return;
      }
      try {
        if (!responseStarted) {
          // Node emits `response` before any data; guard anyway.
          throw new Error("response data before response headers");
        }
        validator.update(chunk);
      } catch (error) {
        fail(error);
      }
    });
    stream.on("end", () => {
      responseEnded = true;
      finishIfDone();
    });
    if (spec.duplex) {
      stream.on("finish", () => {
        requestFinished = true;
        finishIfDone();
      });
      (async () => {
        try {
          // Stream the request body in 512 B pieces while the response is
          // consumed; write() backpressure is awaited with `drain`.
          for (const chunk of duplexRequestBodyChunks) {
            if (settled) {
              return;
            }
            if (!stream.write(chunk)) {
              await once(stream, "drain");
            }
          }
          if (!settled) {
            stream.end();
          }
        } catch (error) {
          fail(error);
        }
      })();
    } else if (spec.body) {
      stream.end(spec.body);
    } else {
      stream.end();
    }
  });
}

async function performColdOperation(options, spec) {
  if (options.proto === "h1") {
    await performH1Request(options, spec, null, true);
    return;
  }
  const session = await connectH2Session(options.host, options.port);
  try {
    await performH2Request(options, spec, session);
  } finally {
    // Teardown is not charged to the cold request latency; close gracefully.
    try {
      session.close();
    } catch {
      // ignore close error on a finished session
    }
  }
}

function runPooledOperation(options, spec, slot) {
  if (options.proto === "h1") {
    return performH1Request(options, spec, slot.agent, false);
  }
  return performH2Request(options, spec, slot.session);
}

async function runWorker(state, warmupEndNs, measureEndNs) {
  const stats = { completed: 0, failed: 0, latencies: [], errors: [] };
  while (true) {
    const now = process.hrtime.bigint();
    if (now >= measureEndNs) {
      break;
    }
    const counting = now >= warmupEndNs;
    const start = process.hrtime.bigint();
    try {
      if (state.cold) {
        await performColdOperation(state.options, state.spec);
      } else {
        const index = state.counter.next % state.pool.length;
        state.counter.next += 1;
        const slot = state.pool[index];
        await slot.semaphore.acquire();
        try {
          await runPooledOperation(state.options, state.spec, slot);
        } finally {
          slot.semaphore.release();
        }
      }
      if (counting) {
        stats.completed += 1;
        stats.latencies.push(Number(process.hrtime.bigint() - start));
      }
    } catch (error) {
      stats.failed += 1;
      if (stats.errors.length < 5) {
        stats.errors.push(error instanceof Error ? error.message : String(error));
      }
    }
  }
  return stats;
}

function percentile(sorted, percent) {
  if (sorted.length === 0) {
    return 0;
  }
  const rank = Math.ceil((percent / 100) * sorted.length);
  const index = Math.min(sorted.length - 1, Math.max(0, rank - 1));
  return sorted[index];
}

async function main() {
  const processStartNs = process.hrtime.bigint();
  const options = parseArgs(process.argv.slice(2));
  const spec = workloadSpec(options.workload);
  const cold = options.handshake === "cold";
  for (const [flag, value] of [
    ["warmup-ms", options.warmupMs],
    ["duration-ms", options.measureMs],
  ]) {
    if (!Number.isFinite(value) || value < 0) {
      usageError(`--${flag} produced an invalid window`);
    }
  }
  if (options.measureMs <= 0) {
    usageError("--duration-ms/--measure-seconds must be positive");
  }
  const state = {
    options,
    spec,
    cold,
    counter: { next: 0 },
    pool: null,
    sharedAgent: null,
  };
  if (!cold) {
    if (options.proto === "h1") {
      state.sharedAgent = new http.Agent({
        keepAlive: true,
        maxSockets: options.effectiveConnections,
        maxFreeSockets: options.effectiveConnections,
      });
      state.pool = Array.from({ length: options.effectiveConnections }, () => ({
        kind: "h1",
        semaphore: new Semaphore(1),
        agent: state.sharedAgent,
      }));
    } else {
      const sessions = [];
      try {
        for (let i = 0; i < options.effectiveConnections; i++) {
          sessions.push(await connectH2Session(options.host, options.port));
        }
      } catch (error) {
        for (const session of sessions) {
          session.destroy();
        }
        fs.writeSync(
          2,
          `anchor-node client connection failed: ${error instanceof Error ? error.message : String(error)}\n`,
        );
        process.exit(1);
      }
      state.pool = sessions.map((session) => ({
        kind: "h2",
        semaphore: new Semaphore(options.m),
        session,
      }));
    }
  }

  const t0 = process.hrtime.bigint();
  const warmupEndNs = t0 + BigInt(Math.round(options.warmupMs * 1e6));
  const measureEndNs =
    warmupEndNs + BigInt(Math.round(options.measureMs * 1e6));
  const preCpuPromise = new Promise((resolve) => {
    if (options.warmupMs === 0) {
      resolve(process.cpuUsage());
      return;
    }
    setTimeout(() => resolve(process.cpuUsage()), options.warmupMs);
  });
  const workers = [];
  for (let i = 0; i < options.concurrency; i++) {
    workers.push(runWorker(state, warmupEndNs, measureEndNs));
  }
  const results = await Promise.all(workers);
  const endNs = process.hrtime.bigint();
  const endCpu = process.cpuUsage();
  const preCpu = await preCpuPromise;
  const wallSeconds = Number(endNs - warmupEndNs) / 1e9;
  const totalWallSeconds = Number(endNs - processStartNs) / 1e9;
  const microsToSeconds = (micros) => micros / 1e6;
  const windowCpuSeconds = Math.max(
    0,
    microsToSeconds(endCpu.user + endCpu.system - (preCpu.user + preCpu.system)),
  );
  const preWindowCpuSeconds = microsToSeconds(preCpu.user + preCpu.system);
  const totalCpuSeconds = microsToSeconds(endCpu.user + endCpu.system);

  let completed = 0;
  let failed = 0;
  const latencies = [];
  const errors = [];
  for (const result of results) {
    completed += result.completed;
    failed += result.failed;
    for (const latency of result.latencies) {
      latencies.push(latency);
    }
    for (const error of result.errors) {
      if (errors.length < 5) {
        errors.push(error);
      }
    }
  }
  latencies.sort((a, b) => a - b);
  const p50 = percentile(latencies, 50);
  const p99 = percentile(latencies, 99);
  const measureSeconds = options.measureMs / 1000;
  const warmupSeconds = options.warmupMs / 1000;
  const reqPerSecond = completed / measureSeconds;

  if (state.pool !== null) {
    for (const slot of state.pool) {
      if (slot.kind === "h2") {
        try {
          slot.session.close();
        } catch {
          // ignore close error on a finished session
        }
      }
    }
  }
  if (state.sharedAgent !== null) {
    state.sharedAgent.destroy();
  }

  for (const error of errors) {
    fs.writeSync(2, `anchor-node client failure: ${error}\n`);
  }
  const metricsDir = process.env.ANCHOR_METRICS_DIR || "";
  if (metricsDir.length > 0) {
    fs.mkdirSync(metricsDir, { recursive: true });
    const metricsText =
      `window_cpu_s=${windowCpuSeconds.toFixed(3)}\n` +
      `pre_window_cpu_s=${preWindowCpuSeconds.toFixed(3)}\n` +
      `total_cpu_s=${totalCpuSeconds.toFixed(3)}\n` +
      `total_wall_s=${totalWallSeconds.toFixed(3)}\n` +
      `measure_wall_s=${wallSeconds.toFixed(3)}\n`;
    fs.writeFileSync(`${metricsDir}/${process.pid}.metrics`, metricsText, "utf8");
  }
  const row =
    `cperf-client client=node protocol=${options.proto} workload=${options.workload} runtime=single workers=1 declared_workers=1 connections=${options.effectiveConnections} max_connections=${options.maxConnectionsLabel} m=${options.m} concurrency=${options.concurrency} pending_limit=${options.concurrency} handshake=${options.handshake} warmup_s=${warmupSeconds.toFixed(3)} measure_s=${measureSeconds.toFixed(3)} wall_s=${wallSeconds.toFixed(3)} completed=${completed} failed=${failed} busy=0 req_s=${reqPerSecond.toFixed(3)} p50_ns=${p50} p99_ns=${p99}`;
  const exitCode = failed > 0 ? 1 : 0;
  process.stdout.write(`${row}\n`, () => {
    let finished = false;
    const finish = () => {
      if (finished) {
        return;
      }
      finished = true;
      process.exit(exitCode);
    };
    process.stdin.once("end", finish);
    process.stdin.once("close", finish);
    process.stdin.once("error", finish);
    process.stdin.resume();
  });
}

main().catch((error) => {
  fs.writeSync(
    2,
    `anchor-node client failed: ${error instanceof Error ? error.stack ?? error.message : String(error)}\n`,
  );
  process.exit(1);
});
