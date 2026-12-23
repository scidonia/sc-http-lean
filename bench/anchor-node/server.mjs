// Anchor HTTP server in Node: serves the fixed 200-byte body on loopback with
// http1 or cleartext h2c (prior knowledge). Prints `PORT <n>` followed by one
// `serve-server runtime=<single|cluster> workers=<n> declared_workers=<n>`
// line before serving, and exits 0 when stdin reaches EOF.
//
// Usage:
//   node bench/anchor-node/server.mjs --proto <h1|h2>
//        [--workers <positive integer>] [--execution <single|cluster>]
//
// The default `--execution single --workers 1` runs one process and event loop.
// `--execution cluster --workers N` forks N Node cluster workers, each running
// the same server over the cluster-shared loopback listener on one announced
// ephemeral port. Only the primary prints `PORT` and `serve-server`, after all
// N workers report listening. Stdin EOF on the primary disconnects the workers
// and exits 0 when they all exit cleanly; worker or primary failures exit
// nonzero.
import cluster from "node:cluster";
import http from "node:http";
import http2 from "node:http2";

const fixedBodySize = 200;
const bodyPrefix = "sc-http-lean bench-serving fixed 200-byte response body ";
const body = Buffer.from(
  bodyPrefix + "x".repeat(fixedBodySize - Buffer.byteLength(bodyPrefix, "utf8")),
  "utf8",
);
if (body.length !== fixedBodySize) {
  throw new Error(`fixed body is ${body.length} bytes, expected ${fixedBodySize}`);
}

const usage =
  "usage: node bench/anchor-node/server.mjs --proto <h1|h2> [--workers <positive integer>] [--execution <single|cluster>]";

function refuseUsage(message) {
  process.stderr.write(`${message}\n${usage}\n`);
  process.exit(2);
}

const args = process.argv.slice(2);
let proto = null;
let workers = 1;
let execution = "single";
for (let i = 0; i < args.length; i++) {
  const arg = args[i];
  if (arg === "--proto") {
    if (i + 1 >= args.length) refuseUsage("missing value for --proto");
    proto = args[++i];
  } else if (arg === "--workers") {
    if (i + 1 >= args.length) refuseUsage("missing value for --workers");
    const raw = args[++i];
    if (!/^[0-9]+$/.test(raw) || !Number.isSafeInteger(Number(raw)) || Number(raw) < 1) {
      refuseUsage(`--workers requires a positive integer, got ${JSON.stringify(raw)}`);
    }
    workers = Number(raw);
  } else if (arg === "--execution") {
    if (i + 1 >= args.length) refuseUsage("missing value for --execution");
    execution = args[++i];
    if (execution !== "single" && execution !== "cluster") {
      refuseUsage(`--execution requires single or cluster, got ${JSON.stringify(execution)}`);
    }
  } else {
    refuseUsage(`unexpected argument ${JSON.stringify(arg)}`);
  }
}
if (proto !== "h1" && proto !== "h2") {
  refuseUsage("--proto requires h1 or h2");
}
if (execution === "single" && workers !== 1) {
  refuseUsage(`--workers ${workers} requires --execution cluster`);
}

function makeServer() {
  if (proto === "h1") {
    return http.createServer((_req, res) => {
      res.writeHead(200, { "Content-Length": body.length });
      res.end(body);
    });
  }
  const server = http2.createServer();
  server.on("stream", (stream) => {
    stream.respond({ ":status": 200, "content-length": body.length });
    stream.end(body);
  });
  return server;
}

function runSingle() {
  const server = makeServer();
  server.on("error", (err) => {
    process.stderr.write(`server.mjs: ${err?.stack ?? err}\n`);
    process.exit(1);
  });
  server.listen(0, "127.0.0.1", () => {
    const { port } = server.address();
    process.stdout.write(
      `PORT ${port}\nserve-server runtime=single workers=1 declared_workers=1\n`,
    );
  });
  let shuttingDown = false;
  const shutdown = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    server.close(() => process.exit(0));
  };
  process.stdin.on("end", shutdown);
  process.stdin.on("error", (err) => {
    process.stderr.write(`server.mjs: stdin error: ${err?.message ?? err}\n`);
    process.exit(1);
  });
  process.stdin.resume();
}

function runWorker() {
  const server = makeServer();
  const sockets = new Set();
  const sessions = new Set();
  let shuttingDown = false;

  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
  });
  if (proto === "h2") {
    server.on("session", (session) => {
      sessions.add(session);
      session.on("close", () => sessions.delete(session));
    });
  }

  const failWorker = (err) => {
    if (shuttingDown) return;
    shuttingDown = true;
    process.stderr.write(`server.mjs worker: ${err?.stack ?? err}\n`);
    try {
      server.close();
    } catch {}
    process.exit(1);
  };

  server.on("error", failWorker);
  process.on("uncaughtException", failWorker);
  process.on("unhandledRejection", failWorker);

  const shutdownWorker = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    try {
      server.close(() => process.exit(0));
    } catch {
      process.exit(0);
    }
    if (typeof server.closeIdleConnections === "function") {
      server.closeIdleConnections();
    }
    for (const session of sessions) {
      try {
        session.close();
      } catch {}
    }
    setTimeout(() => {
      for (const session of sessions) {
        try {
          session.destroy();
        } catch {}
      }
      for (const socket of sockets) {
        try {
          socket.destroy();
        } catch {}
      }
      setTimeout(() => process.exit(0), 100);
    }, 2000);
  };

  process.on("disconnect", shutdownWorker);
  process.on("message", (message) => {
    if (message && message.type === "shutdown") shutdownWorker();
  });
  process.on("SIGTERM", shutdownWorker);

  server.listen(0, "127.0.0.1", () => {
    if (shuttingDown) return;
    if (typeof process.send !== "function" || !process.connected) {
      failWorker(new Error("cluster worker has no IPC channel to the primary"));
      return;
    }
    process.send({ type: "listening", port: server.address().port }, (err) => {
      if (err) failWorker(err);
    });
  });
}

function runPrimary() {
  const liveWorkers = new Set();
  const readyWorkers = new Set();
  let port = null;
  let announced = false;
  let shuttingDown = false;
  let failed = false;
  let shutdownFailed = false;
  let shutdownTimer = null;
  let failureTimer = null;

  const terminateWorkers = (signal) => {
    for (const worker of liveWorkers) {
      try {
        worker.kill(signal);
      } catch {}
    }
  };

  const exitFailure = () => {
    clearTimeout(failureTimer);
    clearTimeout(shutdownTimer);
    process.exit(1);
  };

  const failPrimary = (message) => {
    if (failed) return;
    failed = true;
    shuttingDown = true;
    process.stderr.write(`server.mjs: ${message}\n`);
    terminateWorkers("SIGTERM");
    if (liveWorkers.size === 0) {
      exitFailure();
      return;
    }
    failureTimer = setTimeout(() => {
      terminateWorkers("SIGKILL");
      exitFailure();
    }, 1000);
  };

  const finishShutdown = () => {
    clearTimeout(shutdownTimer);
    process.exit(shutdownFailed ? 1 : 0);
  };

  const announcePort = () => {
    if (announced || shuttingDown || failed) return;
    announced = true;
    process.stdout.write(
      `PORT ${port}\nserve-server runtime=cluster workers=${workers} declared_workers=${workers}\n`,
    );
  };

  for (let i = 0; i < workers; i++) {
    const worker = cluster.fork();
    liveWorkers.add(worker);

    worker.on("message", (message) => {
      if (!message || message.type !== "listening") return;
      if (!Number.isInteger(message.port) || message.port < 1) {
        failPrimary(`cluster worker reported invalid port ${JSON.stringify(message.port)}`);
        return;
      }
      if (port === null) {
        port = message.port;
      } else if (port !== message.port) {
        failPrimary(
          `cluster workers reported different ports ${port} and ${message.port}`,
        );
        return;
      }
      readyWorkers.add(worker);
      if (readyWorkers.size === workers) announcePort();
    });

    worker.on("error", (err) => {
      failPrimary(`cluster worker error: ${err?.stack ?? err}`);
    });

    worker.on("exit", (code, signal) => {
      liveWorkers.delete(worker);
      readyWorkers.delete(worker);
      if (failed) {
        if (liveWorkers.size === 0) exitFailure();
        return;
      }
      if (shuttingDown) {
        if (code !== 0 || signal !== null) {
          shutdownFailed = true;
          process.stderr.write(
            `server.mjs: cluster worker exited uncleanly during shutdown (code=${code}, signal=${signal})\n`,
          );
        }
        if (liveWorkers.size === 0) finishShutdown();
        return;
      }
      failPrimary(
        `cluster worker exited before shutdown (code=${code}, signal=${signal})`,
      );
    });
  }

  cluster.on("error", (err) => {
    failPrimary(`cluster error: ${err?.stack ?? err}`);
  });

  let shuttingDownRequested = false;
  const shutdown = () => {
    if (shuttingDownRequested) return;
    shuttingDownRequested = true;
    if (failed) return;
    shuttingDown = true;
    if (liveWorkers.size === 0) {
      process.exit(0);
      return;
    }
    for (const worker of liveWorkers) {
      try {
        if (worker.isConnected()) worker.send({ type: "shutdown" });
      } catch {}
    }
    try {
      cluster.disconnect(() => {
        if (liveWorkers.size === 0) finishShutdown();
      });
    } catch (err) {
      failPrimary(`cluster disconnect failed: ${err?.stack ?? err}`);
      return;
    }
    shutdownTimer = setTimeout(() => {
      process.stderr.write("server.mjs: cluster shutdown timed out; terminating workers\n");
      shutdownFailed = true;
      terminateWorkers("SIGKILL");
      setTimeout(exitFailure, 200);
    }, 5000);
  };

  process.stdin.on("end", shutdown);
  process.stdin.on("error", (err) => {
    failPrimary(`stdin error: ${err?.message ?? err}`);
  });
  process.stdin.resume();
}

if (execution === "single") {
  runSingle();
} else if (cluster.isPrimary) {
  runPrimary();
} else {
  runWorker();
}
