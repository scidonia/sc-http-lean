#!/usr/bin/env node
// Loopback delayed-token SSE upstream fixture for the four-cell proxy bench.
//
// Consumes the shared deterministic workload `fixtures/proxy/sse-tokens.json` and serves the same
// status, headers, ordered token events and trailers over:
//   * HTTP/1.1 chunked responses with trailers on a loopback ephemeral port, and
//   * cleartext HTTP/2 (h2c prior knowledge) on a second loopback ephemeral port.
//
// It prints three lines on stdout: `PID <pid>`, `H1_PORT <port>`, `H2_PORT <port>`, then serves
// until terminated. Each response emits its headers immediately, writes one workload token per
// delayed step in fixed order, and ends with the workload trailers. No real network beyond
// 127.0.0.1 is used.
import fs from "node:fs";
import http from "node:http";
import http2 from "node:http2";

const args = process.argv.slice(2);
let tokensPath = null;
let delayMs = 2;
for (let i = 0; i < args.length; i += 1) {
  const arg = args[i];
  if (arg === "--token-delay-ms") {
    const value = Number.parseInt(args[i + 1] ?? "", 10);
    if (!Number.isFinite(value) || value < 0) {
      console.error("proxy-upstream: --token-delay-ms expects a non-negative integer");
      process.exit(2);
    }
    delayMs = value;
    i += 1;
  } else if (tokensPath === null) {
    tokensPath = arg;
  } else {
    console.error(`proxy-upstream: unexpected argument ${arg}`);
    process.exit(2);
  }
}

if (tokensPath === null) {
  console.error("usage: node bench/scripts/proxy-upstream.mjs <sse-tokens.json> [--token-delay-ms N]");
  process.exit(2);
}

let workload;
try {
  workload = JSON.parse(fs.readFileSync(tokensPath, "utf8"));
} catch (error) {
  console.error(`proxy-upstream: could not read workload ${tokensPath}: ${error}`);
  process.exit(2);
}

const tokens = Array.isArray(workload.tokens) ? workload.tokens : [];
if (tokens.length === 0 || tokens.some((token) => typeof token.sse !== "string")) {
  console.error("proxy-upstream: workload tokens are missing or malformed");
  process.exit(2);
}

const status = Number.isInteger(workload.status) ? workload.status : 200;
const headerPairs = Array.isArray(workload.headers) ? workload.headers : [];
const trailerPairs = Array.isArray(workload.trailers) ? workload.trailers : [];

const headerObject = {};
for (const [name, value] of headerPairs) {
  headerObject[name] = String(value);
}
const trailerObject = {};
for (const [name, value] of trailerPairs) {
  trailerObject[name] = String(value);
}
const trailerNames = trailerPairs.map(([name]) => name).join(", ");

function scheduleTokens({ write, finish, isClosed }) {
  let index = 0;
  let timer = null;
  const stop = () => {
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
  };
  const step = () => {
    timer = null;
    if (isClosed()) {
      return;
    }
    if (index < tokens.length) {
      write(tokens[index].sse);
      index += 1;
      timer = setTimeout(step, delayMs);
    } else {
      finish();
    }
  };
  timer = setTimeout(step, delayMs);
  return stop;
}

const h1Server = http.createServer((req, res) => {
  let closed = false;
  let stop = () => {};
  res.on("error", () => {
    closed = true;
    stop();
  });
  res.on("close", () => {
    closed = true;
    stop();
  });
  req.on("error", () => {
    closed = true;
    stop();
  });
  const headers = { ...headerObject };
  if (trailerNames.length > 0) {
    headers.trailer = trailerNames;
  }
  res.writeHead(status, headers);
  res.flushHeaders();
  stop = scheduleTokens({
    isClosed: () => closed || res.destroyed,
    write: (chunk) => {
      if (!closed && !res.destroyed) {
        res.write(chunk);
      }
    },
    finish: () => {
      if (!closed && !res.destroyed) {
        res.addTrailers(trailerObject);
        res.end();
      }
    },
  });
});

const h2Server = http2.createServer();
h2Server.on("stream", (stream) => {
  let closed = false;
  let stop = () => {};
  stream.on("error", () => {
    closed = true;
    stop();
  });
  stream.on("close", () => {
    closed = true;
    stop();
  });
  stream.respond({ ":status": status, ...headerObject }, { waitForTrailers: true });
  stream.once("wantTrailers", () => {
    try {
      stream.sendTrailers(trailerObject);
    } catch {
      // The peer may have closed while the last token was in flight.
    }
  });
  stop = scheduleTokens({
    isClosed: () => closed || stream.destroyed,
    write: (chunk) => {
      if (!closed && !stream.destroyed) {
        stream.write(chunk);
      }
    },
    finish: () => {
      if (!closed && !stream.destroyed) {
        stream.end();
      }
    },
  });
});

function listen(server, label) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.off("error", reject);
      const address = server.address();
      if (address === null || typeof address === "string") {
        reject(new Error(`${label} did not bind a loopback TCP address`));
        return;
      }
      resolve(address.port);
    });
  });
}

let h1ServerHandle;
let h2ServerHandle;
try {
  const [h1Port, h2Port] = await Promise.all([
    listen(h1Server, "h1"),
    listen(h2Server, "h2"),
  ]);
  h1ServerHandle = h1Server;
  h2ServerHandle = h2Server;
  console.log(`PID ${process.pid}`);
  console.log(`H1_PORT ${h1Port}`);
  console.log(`H2_PORT ${h2Port}`);
} catch (error) {
  console.error(`proxy-upstream: could not start loopback servers: ${error}`);
  process.exit(1);
}

let shuttingDown = false;
function shutdown() {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  h1ServerHandle?.close();
  h2ServerHandle?.close();
  setTimeout(() => process.exit(0), 20).unref();
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
