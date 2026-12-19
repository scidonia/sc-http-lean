#!/usr/bin/env node
// Exact-N sequential keep-alive HTTP/2 (h2c) client.
//
// Connects one HTTP/2 connection to the given loopback port, optionally prints READY and waits
// for a single GO line on standard input (the callgrind instrumentation gate), then sends exactly
// N requests one at a time on the same connection, reading and validating one complete response
// before sending the next. Every response must be status 200 with Content-Length: 200 and a
// 200-byte body; any error fails the run.
//
// Output line:
//   DONE requests=<N> completed=<n> errors=<e>
// On success DONE is printed and flushed immediately after the final response completes, while
// the keep-alive connection is still open. With --gate-stdin the client then waits for standard
// input EOF before closing the session, so the caller can turn instrumentation off before the
// client GOAWAY/close and server shutdown. Without --gate-stdin it closes and exits right after
// DONE. Any error prints DONE with errors=1 and exits 1 immediately without waiting for stdin EOF.
// Exit status is 0 only when completed == N and errors == 0.
import fs from "node:fs";
import http2 from "node:http2";

const BODY_SIZE = 200;
const RESPONSE_STALL_MS = 60000;
const CONNECT_TIMEOUT_MS = 30000;

function usage() {
  return (
    "usage: node bench/scripts/h2-sequential-client.mjs --port N --requests N " +
    "[--path /bench] [--host 127.0.0.1] [--gate-stdin]"
  );
}

function parsePositiveInteger(flag, raw) {
  if (!/^[0-9]+$/.test(raw)) {
    throw new Error(`${flag} expects a positive integer, got ${JSON.stringify(raw)}`);
  }
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new Error(`${flag} expects a positive integer, got ${JSON.stringify(raw)}`);
  }
  return value;
}

function parseArgs(argv) {
  const cfg = {
    host: "127.0.0.1",
    path: "/bench",
    port: null,
    requests: null,
    gateStdin: false,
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
      case "--port": {
        const port = parsePositiveInteger("--port", value());
        if (port > 65535) throw new Error(`--port expects an integer in 1..65535, got ${port}`);
        cfg.port = port;
        break;
      }
      case "--requests":
        cfg.requests = parsePositiveInteger("--requests", value());
        break;
      case "--path": {
        const path = value();
        if (!path.startsWith("/") || /\s/.test(path)) {
          throw new Error(
            `--path expects a path starting with / without whitespace, got ${JSON.stringify(path)}`,
          );
        }
        cfg.path = path;
        break;
      }
      case "--host": {
        const host = value();
        if (host.length === 0 || /\s/.test(host)) {
          throw new Error(
            `--host expects a non-empty host without whitespace, got ${JSON.stringify(host)}`,
          );
        }
        cfg.host = host;
        break;
      }
      case "--gate-stdin":
        if (inlineValue !== undefined) throw new Error("--gate-stdin takes no value");
        cfg.gateStdin = true;
        break;
      default:
        throw new Error(`unknown argument ${JSON.stringify(arg)}`);
    }
  }
  if (cfg.port === null) throw new Error("--port is required");
  if (cfg.requests === null) throw new Error("--requests is required");
  return cfg;
}

// Connect one h2c session with prior knowledge and wait until the server's initial SETTINGS
// have arrived, so TCP connect and the HTTP/2 handshake precede READY and the GO gate.
function connect(cfg) {
  return new Promise((resolve, reject) => {
    let session;
    try {
      session = http2.connect(`http://${cfg.host}:${cfg.port}`);
    } catch (error) {
      reject(error);
      return;
    }
    let done = false;
    let connected = false;
    let remoteSettings = false;
    const finish = (error) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      session.off("connect", onConnect);
      session.off("remoteSettings", onRemoteSettings);
      session.off("error", onError);
      session.off("close", onClose);
      if (error) {
        session.destroy();
        reject(error);
      } else {
        resolve(session);
      }
    };
    const maybeResolve = () => {
      if (connected && remoteSettings) finish(null);
    };
    const onConnect = () => {
      connected = true;
      maybeResolve();
    };
    const onRemoteSettings = () => {
      remoteSettings = true;
      maybeResolve();
    };
    const onError = (error) => finish(error);
    const onClose = () => finish(new Error("connection closed before the HTTP/2 handshake completed"));
    const timer = setTimeout(
      () => finish(new Error(`connect timed out after ${CONNECT_TIMEOUT_MS} ms`)),
      CONNECT_TIMEOUT_MS,
    );
    session.once("connect", onConnect);
    session.once("remoteSettings", onRemoteSettings);
    session.once("error", onError);
    session.once("close", onClose);
  });
}

class SessionState {
  constructor(session) {
    this.session = session;
    this.failure = null;
    this.allowClose = false;
    this.waiters = new Set();
    session.on("error", (error) => this.fail(error));
    session.on("close", () => {
      if (!this.allowClose) this.fail(new Error("connection closed before all responses completed"));
    });
    session.on("goaway", (errorCode) => {
      if (!this.allowClose) this.fail(new Error(`server sent GOAWAY with error code ${errorCode}`));
    });
  }

  fail(error) {
    if (this.failure) return;
    this.failure = error;
    const waiters = Array.from(this.waiters);
    this.waiters.clear();
    for (const waiter of waiters) waiter(this.failure);
  }

  watch(callback) {
    if (this.failure) {
      callback(this.failure);
      return;
    }
    this.waiters.add(callback);
  }

  unwatch(callback) {
    this.waiters.delete(callback);
  }
}

function parseContentLength(headers) {
  const raw = headers["content-length"];
  if (raw === undefined) throw new Error("response missing Content-Length header");
  if (Array.isArray(raw)) throw new Error("duplicate Content-Length header");
  const value = String(raw);
  if (!/^[0-9]+$/.test(value) || Number(value) !== BODY_SIZE) {
    throw new Error(`unexpected Content-Length ${JSON.stringify(value)}`);
  }
}

function requestOnce(state, path) {
  return new Promise((resolve, reject) => {
    let settled = false;
    let ended = false;
    let responseSeen = false;
    let bodyLength = 0;
    let stream = null;
    let timer;

    const cleanup = () => {
      clearTimeout(timer);
      state.unwatch(onSessionFailure);
      if (stream) {
        stream.off("response", onResponse);
        stream.off("data", onData);
        stream.off("end", onEnd);
        stream.off("error", onError);
        stream.off("aborted", onAborted);
        stream.off("close", onClose);
      }
    };
    const fail = (error) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (stream) {
        try {
          stream.close(http2.constants.NGHTTP2_CANCEL);
        } catch (_error) {
          // The stream may already be closed; the awaited rejection carries the failure.
        }
      }
      reject(error);
    };
    const succeed = () => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve();
    };
    const onSessionFailure = (error) => fail(error);
    const onResponse = (headers) => {
      responseSeen = true;
      const status = Number(headers[":status"]);
      if (!Number.isInteger(status) || status !== 200) {
        fail(new Error(`unexpected :status ${JSON.stringify(headers[":status"])}`));
        return;
      }
      try {
        parseContentLength(headers);
      } catch (error) {
        fail(error);
      }
    };
    const onData = (chunk) => {
      bodyLength += chunk.length;
      if (bodyLength > BODY_SIZE) {
        fail(new Error(`response body exceeded ${BODY_SIZE} bytes`));
      }
    };
    const onEnd = () => {
      ended = true;
      if (settled) return;
      if (!responseSeen) {
        fail(new Error("response ended without headers"));
        return;
      }
      if (bodyLength !== BODY_SIZE) {
        fail(new Error(`response body was ${bodyLength} bytes, expected ${BODY_SIZE}`));
        return;
      }
      succeed();
    };
    const onError = (error) => fail(error);
    const onAborted = () => fail(new Error("response stream was aborted"));
    const onClose = () => {
      if (!settled && !ended) fail(new Error("response ended before all body bytes arrived"));
    };

    state.watch(onSessionFailure);
    if (state.failure) return;
    try {
      stream = state.session.request({ ":method": "GET", ":path": path });
    } catch (error) {
      fail(error);
      return;
    }
    stream.on("response", onResponse);
    stream.on("data", onData);
    stream.on("end", onEnd);
    stream.on("error", onError);
    stream.on("aborted", onAborted);
    stream.on("close", onClose);
    timer = setTimeout(
      () => fail(new Error(`response stalled for ${RESPONSE_STALL_MS} ms`)),
      RESPONSE_STALL_MS,
    );
    stream.end();
  });
}

function waitForGo() {
  return new Promise((resolve, reject) => {
    let buffer = "";
    const cleanup = () => {
      process.stdin.off("data", onData);
      process.stdin.off("end", onEnd);
      process.stdin.off("error", onError);
      process.stdin.pause();
    };
    const onData = (chunk) => {
      buffer += chunk.toString("utf8");
      const newline = buffer.indexOf("\n");
      if (newline === -1) return;
      const line = buffer.slice(0, newline).replace(/\r$/, "");
      cleanup();
      if (line === "GO") resolve();
      else reject(new Error(`expected GO gate line, got ${JSON.stringify(line)}`));
    };
    const onEnd = () => {
      cleanup();
      reject(new Error("standard input reached EOF before the GO gate line"));
    };
    const onError = (error) => {
      cleanup();
      reject(error);
    };
    process.stdin.setEncoding("utf8");
    process.stdin.on("data", onData);
    process.stdin.on("end", onEnd);
    process.stdin.on("error", onError);
    process.stdin.resume();
  });
}

function waitForStdinEof() {
  return new Promise((resolve, reject) => {
    if (process.stdin.readableEnded || process.stdin.destroyed) {
      resolve();
      return;
    }
    const cleanup = () => {
      process.stdin.off("end", onEnd);
      process.stdin.off("error", onError);
      process.stdin.pause();
    };
    const onEnd = () => {
      cleanup();
      resolve();
    };
    const onError = (error) => {
      cleanup();
      reject(error);
    };
    process.stdin.on("end", onEnd);
    process.stdin.on("error", onError);
    process.stdin.resume();
  });
}

function writeStdoutLine(line) {
  fs.writeSync(1, `${line}\n`);
}

function closeGracefully(session) {
  return new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      session.off("close", finish);
      resolve();
    };
    const timer = setTimeout(() => {
      session.destroy();
      finish();
    }, 2000);
    session.once("close", finish);
    try {
      session.close();
    } catch (_error) {
      session.destroy();
      finish();
    }
  });
}

async function main() {
  const cfg = parseArgs(process.argv.slice(2));
  let session = null;
  let state = null;
  let completed = 0;
  let failure = null;
  try {
    session = await connect(cfg);
    state = new SessionState(session);
    if (cfg.gateStdin) {
      writeStdoutLine("READY");
      await waitForGo();
    }
    for (let i = 0; i < cfg.requests; i++) {
      await requestOnce(state, cfg.path);
      completed += 1;
    }
  } catch (error) {
    failure = error;
    if (state) state.allowClose = true;
    if (session) session.destroy();
    session = null;
    state = null;
  }
  if (failure) {
    const message = failure && failure.message ? failure.message : String(failure);
    process.stderr.write(`h2-sequential-client: ${message}\n`);
    writeStdoutLine(`DONE requests=${cfg.requests} completed=${completed} errors=1`);
    if (cfg.gateStdin) process.stdin.destroy();
    process.exit(1);
  }
  writeStdoutLine(`DONE requests=${cfg.requests} completed=${completed} errors=0`);
  if (cfg.gateStdin) {
    try {
      await waitForStdinEof();
    } catch (error) {
      const message = error && error.message ? error.message : String(error);
      process.stderr.write(`h2-sequential-client: ${message}\n`);
      if (state) state.allowClose = true;
      if (session) session.destroy();
      process.exit(1);
    }
  }
  if (state) state.allowClose = true;
  await closeGracefully(session);
  session = null;
  state = null;
  if (cfg.gateStdin) process.stdin.destroy();
  process.exit(0);
}

try {
  main().catch((error) => {
    const message = error && error.message ? error.message : String(error);
    process.stderr.write(`h2-sequential-client: ${message}\n${usage()}\n`);
    process.exit(1);
  });
} catch (error) {
  const message = error && error.message ? error.message : String(error);
  process.stderr.write(`h2-sequential-client: ${message}\n${usage()}\n`);
  process.exit(1);
}
