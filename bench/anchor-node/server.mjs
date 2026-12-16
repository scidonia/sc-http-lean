// Anchor HTTP server in Node: serves the fixed 200-byte body on loopback with
// http1 or cleartext h2c (prior knowledge). Prints `PORT <n>` before serving
// and exits 0 when stdin reaches EOF.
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

const args = process.argv.slice(2);
let proto = null;
for (let i = 0; i < args.length; i++) {
  if (args[i] === "--proto") {
    proto = args[++i] ?? null;
  } else {
    throw new Error(`unexpected argument ${JSON.stringify(args[i])}`);
  }
}
if (proto !== "h1" && proto !== "h2") {
  throw new Error("usage: node server.mjs --proto <h1|h2>");
}

let server;
if (proto === "h1") {
  server = http.createServer((_req, res) => {
    res.writeHead(200, { "Content-Length": body.length });
    res.end(body);
  });
} else {
  server = http2.createServer();
  server.on("stream", (stream) => {
    stream.respond({ ":status": 200, "content-length": body.length });
    stream.end(body);
  });
}

server.listen(0, "127.0.0.1", () => {
  const { port } = server.address();
  process.stdout.write(`PORT ${port}\n`);
});

const shutdown = () => {
  server.close(() => process.exit(0));
};
process.stdin.on("end", shutdown);
process.stdin.resume();
