#!/usr/bin/env node
// Exact-N sequential keep-alive HTTP/1.1 client.
//
// Connects one TCP connection to the given loopback port, optionally prints READY and waits for
// a single GO line on standard input (the callgrind instrumentation gate), then sends exactly N
// requests one at a time on the same connection, reading and validating one complete response
// before sending the next. Every response must be HTTP/1.1 status 200 with Content-Length: 200
// and a 200-byte body; any error fails the run.
//
// Output line:
//   DONE requests=<N> completed=<n> errors=<e>
// On success DONE is printed and flushed immediately after the final response completes, while
// the keep-alive connection is still open. With --gate-stdin the client then waits for standard
// input EOF before closeGracefully, so the caller can turn instrumentation off before the client
// FIN/close and server shutdown. Without --gate-stdin it closes gracefully and exits right after
// DONE. Any error prints DONE with errors=1 and exits 1 immediately without waiting for stdin EOF.
// Exit status is 0 only when completed == N and errors == 0.
import fs from "node:fs";
import net from "node:net";

const BODY_SIZE = 200;
const RESPONSE_STALL_MS = 60000;

function usage() {
  return (
    "usage: node bench/scripts/h1-sequential-client.mjs --port N --requests N " +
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
          throw new Error(`--path expects a path starting with / without whitespace, got ${JSON.stringify(path)}`);
        }
        cfg.path = path;
        break;
      }
      case "--host": {
        const host = value();
        if (host.length === 0 || /\s/.test(host)) {
          throw new Error(`--host expects a non-empty host without whitespace, got ${JSON.stringify(host)}`);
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

function buildRequest(host, port, path) {
  return Buffer.from(
    `GET ${path} HTTP/1.1\r\nHost: ${host}:${port}\r\nConnection: keep-alive\r\n\r\n`,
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

function connect(cfg) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host: cfg.host, port: cfg.port });
    let done = false;
    const finish = (error) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      socket.off("connect", onConnect);
      socket.off("error", onError);
      if (error) {
        socket.destroy();
        reject(error);
      } else {
        socket.setNoDelay(true);
        resolve(socket);
      }
    };
    const onConnect = () => finish(null);
    const onError = (error) => finish(error);
    const timer = setTimeout(() => finish(new Error("connect timed out after 30000 ms")), 30000);
    socket.once("connect", onConnect);
    socket.once("error", onError);
  });
}

class ResponseReader {
  constructor(socket) {
    this.buffer = Buffer.alloc(0);
    this.waiter = null;
    this.failure = null;
    socket.on("data", (chunk) => {
      this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
      this.tryResolve();
    });
    socket.on("error", (error) => {
      this.failure = this.failure || error;
      this.tryResolve();
    });
    socket.on("close", () => {
      this.failure = this.failure || new Error("connection closed before complete response");
      this.tryResolve();
    });
  }

  tryResolve() {
    if (!this.waiter) return;
    const waiter = this.waiter;
    const parsed = tryParseResponse(this.buffer);
    if (parsed.status === "incomplete") {
      if (this.failure) {
        this.waiter = null;
        waiter.reject(this.failure);
      }
      return;
    }
    if (parsed.status === "error") {
      this.waiter = null;
      waiter.reject(new Error(`response: ${parsed.message}`));
      return;
    }
    this.buffer = this.buffer.subarray(parsed.consumed);
    if (this.buffer.length > 0) {
      this.waiter = null;
      waiter.reject(new Error("unexpected bytes after completed response"));
      return;
    }
    this.waiter = null;
    waiter.resolve();
  }

  next() {
    return new Promise((resolve, reject) => {
      if (this.waiter) {
        reject(new Error("concurrent response wait"));
        return;
      }
      this.waiter = { resolve, reject };
      this.tryResolve();
    });
  }
}

async function requestOnce(socket, reader, request) {
  const response = reader.next();
  let timer = null;
  const timeout = new Promise((_resolve, reject) => {
    timer = setTimeout(
      () => reject(new Error(`response stalled for ${RESPONSE_STALL_MS} ms`)),
      RESPONSE_STALL_MS,
    );
  });
  socket.write(request);
  try {
    await Promise.race([response, timeout]);
  } finally {
    clearTimeout(timer);
  }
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

function closeGracefully(socket) {
  return new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      socket.off("close", finish);
      resolve();
    };
    const timer = setTimeout(() => {
      socket.destroy();
      finish();
    }, 2000);
    socket.once("close", finish);
    socket.end();
  });
}

async function main() {
  const cfg = parseArgs(process.argv.slice(2));
  const request = buildRequest(cfg.host, cfg.port, cfg.path);
  let socket = null;
  let completed = 0;
  let failure = null;
  try {
    socket = await connect(cfg);
    const reader = new ResponseReader(socket);
    if (cfg.gateStdin) {
      writeStdoutLine("READY");
      await waitForGo();
    }
    for (let i = 0; i < cfg.requests; i++) {
      await requestOnce(socket, reader, request);
      completed += 1;
    }
  } catch (error) {
    failure = error;
    if (socket) socket.destroy();
    socket = null;
  }
  if (failure) {
    const message = failure && failure.message ? failure.message : String(failure);
    process.stderr.write(`h1-sequential-client: ${message}\n`);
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
      process.stderr.write(`h1-sequential-client: ${message}\n`);
      if (socket) socket.destroy();
      process.exit(1);
    }
  }
  await closeGracefully(socket);
  socket = null;
  if (cfg.gateStdin) process.stdin.destroy();
  process.exit(0);
}

try {
  main().catch((error) => {
    const message = error && error.message ? error.message : String(error);
    process.stderr.write(`h1-sequential-client: ${message}\n${usage()}\n`);
    process.exit(1);
  });
} catch (error) {
  const message = error && error.message ? error.message : String(error);
  process.stderr.write(`h1-sequential-client: ${message}\n${usage()}\n`);
  process.exit(1);
}
