#!/usr/bin/env bash
# shellcheck disable=SC2329
# Contract: the hyper anchor serves the focused client-performance workloads
# and the Node/hyper client anchors run bounded short-window loops against it,
# emitting one keyed `cperf-client` row per run.
#
# Actor: a caller running from the repository root inside the dev shell,
# starting anchor processes on loopback with FIFO-held stdin and driving
# bounded client runs.
# Boundary: the process boundary — CLI arguments, stdout/stderr, exit status,
# announced `PORT <n>`, keyed `cperf-client` rows, stdin-EOF hold/exit behavior,
# and the response bodies/status validated by the probe and client processes.
# Nothing inside the anchors or their frameworks is reached.
# Outcome: each workload server mode announces its port, serves the protocol-
# valid response with strict status/body validation (including upload and
# malformed-duplex rejection and H2 advertised max concurrent streams), and
# exits 0 on stdin
# EOF; each client run holds until stdin EOF, prints exactly one row in the
# pinned key order with matching construction fields, completed > 0, failed = 0,
# busy = 0, p50_ns <= p99_ns, and exits 0 on stdin EOF; synthetic row-parser
# controls reject malformed rows; refused arguments exit nonzero with no row and
# `--help` exits 0 with no row or process start. A client stdout write/flush
# failure (`/dev/full`) and an unreachable loopback endpoint each exit nonzero
# within a bounded timeout with contextual stderr and no accepted row, while the
# peer still exits 0 on stdin EOF; `set_nodelay` failure and stdin read errors
# are not externally inducible at the process boundary and are recorded as
# limits rather than asserted. Measured values are never asserted.
# Run from the repository root inside one dev-shell invocation:
#   nix develop "path:$PWD" -c bash bench/contracts/anchor-workloads.sh
set -u

fail=0
WORKDIR=""
ACTIVE_SERVER_PID=""
ACTIVE_CLIENT_PID=""
SERVER_PID=""
SERVER_PORT=""
BIN="bench/anchor-hyper/target/release/anchor-hyper"
EXPECTED_WARMUP="0.020"
EXPECTED_MEASURE="0.150"
ROW_KEYS="client protocol workload runtime workers declared_workers connections max_connections m concurrency pending_limit handshake warmup_s measure_s wall_s completed failed busy req_s p50_ns p99_ns"

cleanup_all() {
  exec 3>&- || true
  exec 4>&- || true
  if [ -n "$ACTIVE_CLIENT_PID" ] && kill -0 "$ACTIVE_CLIENT_PID" 2>/dev/null; then
    kill "$ACTIVE_CLIENT_PID" 2>/dev/null || true
  fi
  if [ -n "$ACTIVE_SERVER_PID" ] && kill -0 "$ACTIVE_SERVER_PID" 2>/dev/null; then
    kill "$ACTIVE_SERVER_PID" 2>/dev/null || true
  fi
  if [ -n "$ACTIVE_CLIENT_PID" ]; then
    wait "$ACTIVE_CLIENT_PID" 2>/dev/null || true
  fi
  if [ -n "$ACTIVE_SERVER_PID" ]; then
    wait "$ACTIVE_SERVER_PID" 2>/dev/null || true
  fi
  if [ -n "$WORKDIR" ]; then
    rm -rf "$WORKDIR"
  fi
}
trap cleanup_all EXIT INT TERM

if [ ! -f bench/anchor-hyper/Cargo.toml ] || [ ! -f bench/anchor-node/client.mjs ]; then
  printf 'FAIL setup: run from the repository root\n' >&2
  exit 1
fi

WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/anchor-workloads.XXXXXX")"

BUILD_LOG="$WORKDIR/build.log"
if ! timeout 180s cargo build --release --offline --manifest-path bench/anchor-hyper/Cargo.toml \
  >"$BUILD_LOG" 2>&1; then
  printf 'FAIL build: anchor-hyper release build failed\n' >&2
  tail -n 20 "$BUILD_LOG" >&2
  exit 1
fi
if [ ! -x "$BIN" ]; then
  printf 'FAIL build: %s missing after build\n' "$BIN" >&2
  exit 1
fi
printf 'PASS build: %s\n' "$BIN"

# Fixed Node probe program (a program constant, not an expression of this
# shell). Validates one response for a named workload on H1 or H2, or reads
# the H2 peer's advertised maxConcurrentStreams.
# shellcheck disable=SC2016
probe_js='
const http = require("node:http");
const http2 = require("node:http2");

const proto = process.argv[1];
const url = new URL(process.argv[2]);
const probe = process.argv[3];
const host = url.hostname;
const port = Number(url.port);

function patternBuffer(length) {
  const buffer = Buffer.allocUnsafe(length);
  for (let i = 0; i < length; i++) buffer[i] = i % 251;
  return buffer;
}

function chunkedPattern(total, chunkSize, base) {
  const buffer = Buffer.allocUnsafe(total);
  for (let i = 0; i < total; i++) buffer[i] = base + Math.floor(i / chunkSize);
  return buffer;
}

const fixed = (() => {
  const prefix = "sc-http-lean bench-serving fixed 200-byte response body ";
  const body = Buffer.from(prefix + "x".repeat(200 - Buffer.byteLength(prefix)), "utf8");
  if (body.length !== 200) throw new Error(`fixed body is ${body.length} bytes`);
  return body;
})();

const duplexResponseBody = chunkedPattern(4096, 512, 0x71);
const duplexRequestPrefix = chunkedPattern(4096, 512, 0x31);

function specFor(name) {
  switch (name) {
    case "default":
    case "small":
      return { method: "GET", expected: fixed, status: 200 };
    case "bodyless":
      return { method: "GET", expected: Buffer.alloc(0), status: 200 };
    case "upload":
      return { method: "POST", body: patternBuffer(4096), expected: fixed, status: 200 };
    case "upload-bad":
      return {
        method: "POST",
        body: Buffer.alloc(4096),
        expected: Buffer.from("bad upload"),
        status: 400,
      };
    case "streaming":
      return { method: "GET", expected: chunkedPattern(4096, 512, 0x41), status: 200 };
    case "duplex":
    case "duplex-after-malformed":
      return {
        method: "POST",
        duplex: true,
        expected: duplexResponseBody,
        status: 200,
      };
    case "duplex-concurrent":
      return {
        method: "POST",
        duplexConcurrent: true,
        expected: duplexResponseBody,
        status: 200,
      };
    case "duplex-bad-zero":
      return {
        method: "POST",
        body: Buffer.alloc(4096),
        status: 400,
        malformed: true,
      };
    case "duplex-bad-first":
      return {
        method: "POST",
        body: Buffer.alloc(512),
        status: 400,
        malformed: true,
      };
    case "duplex-empty":
      return {
        method: "POST",
        body: Buffer.alloc(0),
        status: 400,
        malformed: true,
      };
    case "duplex-bad-declared-short":
      return {
        method: "POST",
        body: duplexRequestPrefix.subarray(0, 1024),
        status: 400,
        malformed: true,
      };
    case "duplex-bad-short":
      return { method: "POST", truncatedPrefix: 2, noContentLength: true };
    case "duplex-truncated-512":
      return { method: "POST", truncatedPrefix: 1, noContentLength: true };
    case "duplex-bad-later":
      return { method: "POST", laterMismatch: true };
    case "subscription":
      return { method: "GET", expected: chunkedPattern(4096, 512, 0x61), status: 200 };
    case "backpressure":
      return { method: "GET", expected: patternBuffer(256 * 1024), status: 200 };
    default:
      throw new Error(`unknown probe ${name}`);
  }
}

function checkHeaders(status, headers, spec) {
  if (status !== spec.status) {
    throw new Error(`status ${status} != ${spec.status}`);
  }
  const raw = headers["content-length"];
  if (raw !== undefined) {
    const text = Array.isArray(raw) ? raw[0] : raw;
    if (!/^[0-9]+$/.test(text)) throw new Error(`invalid content-length ${text}`);
    if (Number(text) !== spec.expected.length) {
      throw new Error(`content-length ${text} != ${spec.expected.length}`);
    }
  }
}

function checkBody(body, spec) {
  if (!body.equals(spec.expected)) {
    throw new Error(`body mismatch: got ${body.length} bytes, expected ${spec.expected.length}`);
  }
}

function checkMalformedDuplex(status, headers, body) {
  if (status !== 400) {
    throw new Error(`status ${status} != 400`);
  }
  const raw = headers["content-length"];
  if (raw !== undefined) {
    const text = Array.isArray(raw) ? raw[0] : raw;
    if (!/^[0-9]+$/.test(text)) throw new Error(`invalid content-length ${text}`);
    if (Number(text) !== body.length) {
      throw new Error(`content-length ${text} != ${body.length}`);
    }
  }
  if (body.length === 0) {
    throw new Error("error body is empty");
  }
  if (body.equals(duplexResponseBody)) {
    throw new Error("error body equals the 4096-byte duplex response");
  }
  if (!body.equals(Buffer.from("bad duplex"))) {
    throw new Error(`error body ${JSON.stringify(body.toString("utf8"))} != "bad duplex"`);
  }
}

function checkNotCleanDuplexSuccess(observation) {
  if (observation.kind !== "end" || observation.status !== 200) return;
  if (!observation.body.equals(duplexResponseBody)) return;
  throw new Error(
    `observed a clean HTTP 200 completion of the exact ${duplexResponseBody.length}-byte duplex response`,
  );
}

function runH1(spec) {
  return new Promise((resolve, reject) => {
    const headers = {};
    if (spec.body) headers["Content-Length"] = String(spec.body.length);
    const request = http.request({
      host,
      port,
      path: "/",
      method: spec.method,
      headers,
      agent: false,
    });
    request.on("error", reject);
    request.on("response", (response) => {
      const chunks = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("error", reject);
      response.on("end", () => {
        try {
          checkHeaders(response.statusCode, response.headers, spec);
          checkBody(Buffer.concat(chunks), spec);
          resolve();
        } catch (error) {
          reject(error);
        }
      });
    });
    request.end(spec.body ?? undefined);
  });
}

function connectH2() {
  return new Promise((resolve, reject) => {
    const session = http2.connect(`http://${host}:${port}`);
    const onError = (error) => {
      session.off("connect", onConnect);
      try {
        session.destroy();
      } catch {
        // ignore teardown error
      }
      reject(error);
    };
    const onConnect = () => {
      session.off("error", onError);
      session.on("error", () => {});
      resolve(session);
    };
    session.once("connect", onConnect);
    session.once("error", onError);
  });
}

async function runH2(spec, validate = null) {
  const session = await connectH2();
  await new Promise((resolve, reject) => {
    let settled = false;
    const finish = (fn, arg) => {
      if (settled) return;
      settled = true;
      try {
        session.close();
      } catch {
        // ignore close error
      }
      fn(arg);
    };
    const fail = (error) =>
      finish(reject, error instanceof Error ? error : new Error(String(error)));
    const headers = { ":method": spec.method, ":path": "/" };
    if (spec.body) headers["content-length"] = String(spec.body.length);
    if (spec.duplex) headers["content-length"] = String(8 * 512);
    const stream = session.request(headers);
    const chunks = [];
    let responseHeaders = null;
    let status = 0;
    let responseEnded = false;
    let requestFinished = !spec.duplex;
    const maybeDone = () => {
      if (settled || !responseEnded || !requestFinished) return;
      try {
        const body = Buffer.concat(chunks);
        if (validate) {
          validate(status, responseHeaders || {}, body);
        } else if (spec.malformed) {
          checkMalformedDuplex(status, responseHeaders || {}, body);
        } else {
          checkHeaders(status, responseHeaders || {}, spec);
          checkBody(body, spec);
        }
        finish(resolve);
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
    stream.on("response", (headerBlock) => {
      responseHeaders = headerBlock;
      try {
        status = Number(headerBlock[":status"]);
      } catch (error) {
        fail(error);
      }
    });
    stream.on("data", (chunk) => chunks.push(chunk));
    stream.on("end", () => {
      responseEnded = true;
      maybeDone();
    });
    if (spec.duplex) {
      stream.on("finish", () => {
        requestFinished = true;
        maybeDone();
      });
      const requestBody = chunkedPattern(4096, 512, 0x31);
      (async () => {
        try {
          for (let i = 0; i < 8; i++) {
            const piece = requestBody.subarray(i * 512, (i + 1) * 512);
            if (!stream.write(piece)) {
              await new Promise((resume, abort) => {
                stream.once("drain", resume);
                stream.once("error", abort);
              });
            }
          }
          if (!settled) stream.end();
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

function runH2Concurrent(spec) {
  return new Promise(async (resolve, reject) => {
    let session;
    try {
      session = await connectH2();
    } catch (error) {
      reject(error);
      return;
    }
    let settled = false;
    let timer = null;
    const finish = (fn, arg) => {
      if (settled) return;
      settled = true;
      if (timer !== null) clearTimeout(timer);
      try {
        session.destroy();
      } catch {
        // ignore teardown error
      }
      fn(arg);
    };
    const fail = (error) =>
      finish(reject, error instanceof Error ? error : new Error(String(error)));
    const armTimeout = (message, ms) => {
      if (timer !== null) clearTimeout(timer);
      timer = setTimeout(() => fail(new Error(message)), ms);
    };
    const stream = session.request({
      ":method": "POST",
      ":path": "/",
      "content-length": String(8 * 512),
    });
    const chunks = [];
    let responseHeaders = null;
    let status = 0;
    let responseEnded = false;
    let requestEnded = false;
    let remainderSent = false;
    let midRequestChunkObserved = false;
    const maybeDone = () => {
      if (settled || !responseEnded || !requestEnded) return;
      try {
        if (!midRequestChunkObserved) {
          throw new Error("no response chunk arrived before remaining request chunks");
        }
        const body = Buffer.concat(chunks);
        checkHeaders(status, responseHeaders || {}, spec);
        checkBody(body, spec);
        finish(resolve);
      } catch (error) {
        fail(error);
      }
    };
    const sendRemainder = async () => {
      try {
        for (let i = 1; i < 8; i++) {
          const piece = duplexRequestPrefix.subarray(i * 512, (i + 1) * 512);
          if (!stream.write(piece)) {
            await new Promise((resume, abort) => {
              stream.once("drain", resume);
              stream.once("error", abort);
            });
          }
        }
        if (!settled) stream.end();
      } catch (error) {
        fail(error);
      }
    };
    stream.on("error", fail);
    stream.on("response", (headerBlock) => {
      responseHeaders = headerBlock;
      status = Number(headerBlock[":status"]);
    });
    stream.on("data", (chunk) => {
      chunks.push(chunk);
      if (!remainderSent && chunk.length > 0) {
        if (status !== 200) {
          fail(new Error(`status ${status} != 200 before remaining request chunks`));
          return;
        }
        if (!chunk.equals(spec.expected.subarray(0, chunk.length))) {
          fail(new Error("first response chunk does not match the duplex response prefix"));
          return;
        }
        remainderSent = true;
        midRequestChunkObserved = true;
        console.log(
          `INTERLEAVED ${proto} ${probe}: first response chunk ${chunk.length} bytes before remaining request chunks`,
        );
        armTimeout(
          "duplex did not complete after remaining request chunks within bounded timeout",
          4000,
        );
        sendRemainder();
      }
    });
    stream.on("finish", () => {
      requestEnded = true;
      maybeDone();
    });
    stream.on("end", () => {
      responseEnded = true;
      maybeDone();
    });
    stream.on("close", () => {
      if (!settled && !(responseEnded && requestEnded)) {
        fail(new Error("stream closed before duplex completion"));
      }
    });
    armTimeout("no response data chunk before remaining request chunks within bounded timeout", 4000);
    stream.write(duplexRequestPrefix.subarray(0, 512));
  });
}

function runH2FailureProbe(spec) {
  return new Promise(async (resolve, reject) => {
    let session;
    try {
      session = await connectH2();
    } catch (error) {
      reject(error);
      return;
    }
    let settled = false;
    let timer = null;
    const finish = (fn, arg) => {
      if (settled) return;
      settled = true;
      if (timer !== null) clearTimeout(timer);
      try {
        session.destroy();
      } catch {
        // ignore teardown error
      }
      fn(arg);
    };
    const fail = (error) =>
      finish(reject, error instanceof Error ? error : new Error(String(error)));
    const headers = { ":method": "POST", ":path": "/" };
    if (!spec.noContentLength) headers["content-length"] = String(8 * 512);
    const stream = session.request(headers);
    const chunks = [];
    let responseHeaders = null;
    let status = 0;
    let sentTail = false;
    const observe = (kind, detail) => {
      const observation = {
        kind,
        status,
        headers: responseHeaders || {},
        body: Buffer.concat(chunks),
        detail,
      };
      try {
        checkNotCleanDuplexSuccess(observation);
      } catch (error) {
        fail(error);
        return;
      }
      console.log(
        `NON-SUCCESS ${proto} ${probe}: ${kind} status=${observation.status} body_bytes=${observation.body.length} ${detail}`,
      );
      finish(resolve);
    };
    const sendTail = () => {
      if (spec.laterMismatch) {
        stream.write(Buffer.alloc(7 * 512, 0x00));
        stream.end();
        return;
      }
      if (spec.truncatedPrefix > 1) {
        stream.write(duplexRequestPrefix.subarray(512, 1024));
      }
      stream.end();
    };
    timer = setTimeout(() => {
      fail(
        new Error(
          `no terminal failure observation within bounded timeout (status=${status} tail_sent=${sentTail} body_bytes=${Buffer.concat(chunks).length})`,
        ),
      );
    }, 5000);
    stream.on("error", (error) => {
      if (!sentTail) {
        fail(new Error(`stream errored before truncated remainder was sent: ${error.message}`));
        return;
      }
      observe("error", error.message);
    });
    stream.on("response", (headerBlock) => {
      responseHeaders = headerBlock;
      status = Number(headerBlock[":status"]);
    });
    stream.on("data", (chunk) => {
      chunks.push(chunk);
      if (!sentTail && chunk.length > 0) {
        if (status !== 200) {
          fail(new Error(`valid first request chunk received status ${status}, expected 200`));
          return;
        }
        sentTail = true;
        sendTail();
      }
    });
    stream.on("end", () => {
      if (!sentTail) {
        fail(new Error("response ended before truncated remainder was sent"));
        return;
      }
      observe("end", "response completed cleanly");
    });
    stream.on("close", () => {
      if (settled) return;
      if (!sentTail) {
        fail(new Error("stream closed before truncated remainder was sent"));
        return;
      }
      observe("close", "stream closed before clean completion");
    });
    stream.write(duplexRequestPrefix.subarray(0, 512));
  });
}

function runSettings(expectation) {
  return new Promise((resolve, reject) => {
    const session = http2.connect(`http://${host}:${port}`);
    let done = false;
    session.on("remoteSettings", (settings) => {
      if (done) return;
      done = true;
      const max = settings.maxConcurrentStreams;
      try {
        session.close();
      } catch {
        // ignore close error
      }
      if (expectation === "8" && max !== 8) {
        reject(new Error(`maxConcurrentStreams ${max} != 8`));
        return;
      }
      if (expectation === "not8" && max === 8) {
        reject(new Error("default maxConcurrentStreams is 8, expected a different default"));
        return;
      }
      console.log(`SETTINGS maxConcurrentStreams=${max}`);
      resolve();
    });
    session.on("error", (error) => {
      if (!done) {
        done = true;
        reject(error);
      }
    });
  });
}

(async () => {
  if (probe === "settings8") {
    await runSettings("8");
    return;
  }
  if (probe === "settings-not8") {
    await runSettings("not8");
    return;
  }
  if (probe === "duplex-malformed-control") {
    const validSpec = specFor("duplex");
    await runH2(validSpec, (status, headers, body) => {
      let reason = null;
      try {
        checkMalformedDuplex(status, headers, body);
      } catch (error) {
        reason = error instanceof Error ? error.message : String(error);
      }
      if (reason === null) {
        throw new Error(
          `malformed-duplex check accepted status ${status} with ${body.length}-byte body`,
        );
      }
      console.log(`CONTROL-PASS ${proto} ${probe}: rejected ${reason}`);
    });
    return;
  }
  if (probe === "duplex-nonsuccess-control") {
    let observation = null;
    await runH2(specFor("duplex"), (status, headers, body) => {
      observation = { kind: "end", status, headers, body: Buffer.from(body) };
    });
    let reason = null;
    try {
      checkNotCleanDuplexSuccess(observation);
    } catch (error) {
      reason = error instanceof Error ? error.message : String(error);
    }
    if (reason === null) {
      throw new Error("non-success duplex check accepted a clean 200 exact response");
    }
    console.log(`CONTROL-PASS ${proto} ${probe}: rejected ${reason}`);
    return;
  }
  const spec = specFor(probe);
  if (proto === "h1") {
    await runH1(spec);
  } else if (proto === "h2") {
    if (spec.duplexConcurrent) {
      await runH2Concurrent(spec);
    } else if (spec.truncatedPrefix || spec.laterMismatch) {
      await runH2FailureProbe(spec);
    } else {
      await runH2(spec);
    }
  } else {
    throw new Error(`unknown protocol ${proto}`);
  }
  console.log(`PROBE-PASS ${proto} ${probe}`);
})().catch((error) => {
  console.error(
    `PROBE-FAIL ${proto} ${probe}: ${error instanceof Error ? error.message : String(error)}`,
  );
  process.exit(1);
});
'

row_error() {
  printf 'row invalid: %s\n' "$*" >&2
  return 1
}

# Validate one `cperf-client` row's syntax, pinned key order, numeric formats,
# and construction relations against the expected invocation fields:
# $1 line, $2 client, $3 protocol, $4 workload, $5 runtime,
# $6 declared_workers, $7 connections, $8 max_connections, $9 m,
# $10 concurrency, $11 handshake.
check_row() {
  local line="$1" e_client="$2" e_proto="$3" e_workload="$4" e_runtime="$5"
  local e_declared="$6" e_conns="$7" e_maxconns="$8" e_m="$9" e_conc="${10}" e_handshake="${11}"
  if [[ $line == *$'\n'* ]]; then
    row_error "line contains a newline"
    return 1
  fi
  local -a toks keys
  read -r -a toks <<<"$line"
  read -r -a keys <<<"$ROW_KEYS"
  if [ "${toks[0]:-}" != "cperf-client" ]; then
    row_error "missing cperf-client prefix"
    return 1
  fi
  if [ "${#toks[@]}" -ne "$((${#keys[@]} + 1))" ]; then
    row_error "expected $((${#keys[@]} + 1)) tokens, got ${#toks[@]}"
    return 1
  fi
  local -A v=()
  local i key tok val
  for ((i = 0; i < ${#keys[@]}; i++)); do
    key="${keys[$i]}"
    tok="${toks[$((i + 1))]}"
    case "$tok" in
    "$key="*) ;;
    *)
      row_error "position $((i + 1)) expected ${key}=<value>, got ${tok}"
      return 1
      ;;
    esac
    val="${tok#"$key="}"
    if [ -z "$val" ]; then
      row_error "empty value for ${key}"
      return 1
    fi
    v["$key"]="$val"
  done

  local int_re='^[0-9]+$' dec_re='^[0-9]+\.[0-9]{3}$'
  local k
  for k in workers declared_workers connections m concurrency pending_limit completed failed busy p50_ns p99_ns; do
    if ! [[ ${v[$k]} =~ $int_re ]]; then
      row_error "$k is not an unsigned integer: ${v[$k]}"
      return 1
    fi
  done
  for k in warmup_s measure_s wall_s req_s; do
    if ! [[ ${v[$k]} =~ $dec_re ]]; then
      row_error "$k is not a three-decimal number: ${v[$k]}"
      return 1
    fi
  done
  if ! [[ ${v[handshake]} =~ ^(cold|reuse|none)$ ]]; then
    row_error "handshake is not cold|reuse|none: ${v[handshake]}"
    return 1
  fi
  if ! [[ ${v[max_connections]} =~ ^(default|[0-9]+)$ ]]; then
    row_error "max_connections is not default or an integer: ${v[max_connections]}"
    return 1
  fi

  for k in workers declared_workers connections m concurrency pending_limit; do
    if [ "$((10#${v[$k]}))" -lt 1 ]; then
      row_error "$k must be >= 1: ${v[$k]}"
      return 1
    fi
  done
  if [ "$((10#${v[completed]}))" -le 0 ]; then
    row_error "completed must be > 0: ${v[completed]}"
    return 1
  fi
  if [ "$((10#${v[failed]}))" -ne 0 ]; then
    row_error "failed must be 0: ${v[failed]}"
    return 1
  fi
  if [ "$((10#${v[busy]}))" -ne 0 ]; then
    row_error "busy must be 0: ${v[busy]}"
    return 1
  fi
  if [ "$((10#${v[p50_ns]}))" -gt "$((10#${v[p99_ns]}))" ]; then
    row_error "p50_ns > p99_ns: ${v[p50_ns]} > ${v[p99_ns]}"
    return 1
  fi

  if [ "${v[client]}" != "$e_client" ]; then
    row_error "client ${v[client]} != ${e_client}"
    return 1
  fi
  if [ "${v[protocol]}" != "$e_proto" ]; then
    row_error "protocol ${v[protocol]} != ${e_proto}"
    return 1
  fi
  if [ "${v[workload]}" != "$e_workload" ]; then
    row_error "workload ${v[workload]} != ${e_workload}"
    return 1
  fi
  if [ "${v[runtime]}" != "$e_runtime" ]; then
    row_error "runtime ${v[runtime]} != ${e_runtime}"
    return 1
  fi
  if [ "${v[declared_workers]}" != "$e_declared" ] || [ "${v[workers]}" != "$e_declared" ]; then
    row_error "workers ${v[workers]}/${v[declared_workers]} != declared ${e_declared}"
    return 1
  fi
  if [ "${v[connections]}" != "$e_conns" ]; then
    row_error "connections ${v[connections]} != ${e_conns}"
    return 1
  fi
  if [ "${v[max_connections]}" != "$e_maxconns" ]; then
    row_error "max_connections ${v[max_connections]} != ${e_maxconns}"
    return 1
  fi
  if [ "${v[m]}" != "$e_m" ]; then
    row_error "m ${v[m]} != ${e_m}"
    return 1
  fi
  if [ "${v[concurrency]}" != "$e_conc" ]; then
    row_error "concurrency ${v[concurrency]} != ${e_conc}"
    return 1
  fi
  if [ "${v[pending_limit]}" != "${v[concurrency]}" ]; then
    row_error "pending_limit ${v[pending_limit]} != concurrency ${v[concurrency]}"
    return 1
  fi
  if [ "${v[handshake]}" != "$e_handshake" ]; then
    row_error "handshake ${v[handshake]} != ${e_handshake}"
    return 1
  fi
  if [ "${v[warmup_s]}" != "$EXPECTED_WARMUP" ]; then
    row_error "warmup_s ${v[warmup_s]} != ${EXPECTED_WARMUP}"
    return 1
  fi
  if [ "${v[measure_s]}" != "$EXPECTED_MEASURE" ]; then
    row_error "measure_s ${v[measure_s]} != ${EXPECTED_MEASURE}"
    return 1
  fi
  return 0
}

# Synthetic detector controls run in the same invocation as the real rows.
synthetic_control() {
  local label="$1" line="$2" expect="$3"
  local -a expect_args=(node h1 bodyless single 1 1 default 8 1 none)
  if [ "$expect" = accept ]; then
    if ! check_row "$line" "${expect_args[@]}"; then
      printf 'FAIL control %s: detector rejected a valid synthetic row\n' "$label" >&2
      fail=1
    else
      printf 'PASS control %s: detector accepts the synthetic row\n' "$label"
    fi
  else
    if check_row "$line" "${expect_args[@]}" >/dev/null 2>&1; then
      printf 'FAIL control %s: detector accepted a malformed synthetic row\n' "$label" >&2
      fail=1
    else
      printf 'PASS control %s: detector rejects the synthetic row\n' "$label"
    fi
  fi
}

synthetic_valid='cperf-client client=node protocol=h1 workload=bodyless runtime=single workers=1 declared_workers=1 connections=1 max_connections=default m=8 concurrency=1 pending_limit=1 handshake=none warmup_s=0.020 measure_s=0.150 wall_s=0.200 completed=10 failed=0 busy=0 req_s=100.000 p50_ns=1000 p99_ns=2000'
synthetic_control valid "$synthetic_valid" accept
synthetic_control missing "${synthetic_valid/ m=8/}" reject
synthetic_control duplicate "$synthetic_valid m=8" reject
synthetic_control wrong-order "${synthetic_valid/completed=10 failed=0/failed=0 completed=10}" reject
synthetic_control mismatched-construction "${synthetic_valid/concurrency=1 pending_limit=1/concurrency=2 pending_limit=2}" reject
synthetic_control p50-gt-p99 "${synthetic_valid/p50_ns=1000 p99_ns=2000/p50_ns=9000 p99_ns=2000}" reject
synthetic_control nonzero-failed "${synthetic_valid/failed=0/failed=1}" reject
synthetic_control zero-completed "${synthetic_valid/completed=10/completed=0}" reject
synthetic_control bad-number "${synthetic_valid/warmup_s=0.020/warmup_s=0.02}" reject
synthetic_control pending-mismatch "${synthetic_valid/pending_limit=1/pending_limit=2}" reject

start_server() {
  local label="$1"
  shift
  local out="$WORKDIR/server-$label.out"
  local fifo="$WORKDIR/server-$label.fifo"
  rm -f "$out" "$fifo"
  mkfifo "$fifo"
  "$@" <"$fifo" >"$out" 2>&1 &
  SERVER_PID=$!
  ACTIVE_SERVER_PID=$SERVER_PID
  SERVER_PORT=""
  exec 4>"$fifo"
  local i=0 port=""
  while [ "$i" -lt 200 ]; do
    port="$(sed -n 's/^PORT \([0-9]\{1,5\}\)$/\1/p' "$out" 2>/dev/null | head -n 1)"
    if [ -n "$port" ]; then
      break
    fi
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
      break
    fi
    i=$((i + 1))
    sleep 0.05
  done
  if [ -z "$port" ]; then
    printf 'FAIL server %s: no PORT line within the bounded wait\n' "$label" >&2
    sed -n '1,5p' "$out" >&2
    exec 4>&- || true
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    ACTIVE_SERVER_PID=""
    SERVER_PID=""
    fail=1
    return 1
  fi
  SERVER_PORT="$port"
  printf 'PASS server %s: PORT %s\n' "$label" "$SERVER_PORT"
}

stop_server() {
  local label="$1"
  exec 4>&- || true
  local i=0
  while [ "$i" -lt 100 ] && kill -0 "$SERVER_PID" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.05
  done
  if kill -0 "$SERVER_PID" 2>/dev/null; then
    printf 'FAIL server %s: did not exit after stdin EOF within the bounded wait\n' "$label" >&2
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    ACTIVE_SERVER_PID=""
    SERVER_PID=""
    fail=1
    return 1
  fi
  wait "$SERVER_PID" 2>/dev/null
  local rc=$?
  ACTIVE_SERVER_PID=""
  SERVER_PID=""
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL server %s: exit status %d after stdin EOF\n' "$label" "$rc" >&2
    fail=1
    return 1
  fi
  printf 'PASS server %s: clean exit 0 after stdin EOF\n' "$label"
}

probe_server() {
  local label="$1" proto="$2" probe="$3" out=""
  if ! out="$(timeout 10s node -e "$probe_js" "$proto" "http://127.0.0.1:$SERVER_PORT/" "$probe" </dev/null 2>&1)"; then
    printf 'FAIL probe %s %s: %s\n' "$label" "$probe" "$out" >&2
    fail=1
    return 1
  fi
  printf 'PASS probe %s %s: %s\n' "$label" "$probe" "$(printf '%s' "$out" | tr '\n' ' ')"
}

run_client_case() {
  local label="$1" kind="$2" proto="$3" workload="$4" runtime="$5" declared="$6"
  local conns="$7" maxconns="$8" m="$9" conc="${10}" handshake="${11}" port="${12}"
  local out="$WORKDIR/client-$label.out"
  local err="$WORKDIR/client-$label.err"
  local fifo="$WORKDIR/client-$label.fifo"
  rm -f "$out" "$err" "$fifo"
  mkfifo "$fifo"
  local -a cmd
  if [ "$kind" = node ]; then
    cmd=(node bench/anchor-node/client.mjs --proto "$proto" --port "$port"
      --workload "$workload" --warmup-ms 20 --duration-ms 150
      --connections "$conns" --m "$m" --concurrency "$conc" --handshake "$handshake")
  elif [ "$kind" = hyper ]; then
    cmd=("$BIN" --role client --proto "$proto" --port "$port" --runtime "$runtime"
      --workload "$workload" --warmup-ms 20 --duration-ms 150
      --connections "$conns" --m "$m" --concurrency "$conc" --handshake "$handshake")
    if [ "$runtime" = multi ]; then
      cmd+=(--tokio-workers "$declared")
    fi
  else
    printf 'FAIL client %s: unknown client kind %s\n' "$label" "$kind" >&2
    fail=1
    return 1
  fi
  if [ "$maxconns" != default ]; then
    cmd+=(--max-connections "$maxconns")
  fi

  "${cmd[@]}" <"$fifo" >"$out" 2>"$err" &
  local pid=$!
  ACTIVE_CLIENT_PID=$pid
  exec 3>"$fifo"

  local row_line="" i=0
  while [ "$i" -lt 200 ]; do
    row_line="$(grep -m1 '^cperf-client ' "$out" 2>/dev/null || true)"
    if [ -n "$row_line" ]; then
      break
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      break
    fi
    i=$((i + 1))
    sleep 0.05
  done
  if [ -z "$row_line" ]; then
    printf 'FAIL client %s: no cperf-client row within the bounded wait\n' "$label" >&2
    sed -n '1,5p' "$out" >&2
    sed -n '1,5p' "$err" >&2
    exec 3>&- || true
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    ACTIVE_CLIENT_PID=""
    fail=1
    return 1
  fi
  if ! kill -0 "$pid" 2>/dev/null; then
    printf 'FAIL client %s: exited after printing its row without waiting for stdin EOF\n' "$label" >&2
    exec 3>&- || true
    wait "$pid" 2>/dev/null || true
    ACTIVE_CLIENT_PID=""
    fail=1
    return 1
  fi
  sleep 0.05
  if ! kill -0 "$pid" 2>/dev/null; then
    printf 'FAIL client %s: exited while stdin was still open after printing its row\n' "$label" >&2
    exec 3>&- || true
    wait "$pid" 2>/dev/null || true
    ACTIVE_CLIENT_PID=""
    fail=1
    return 1
  fi
  exec 3>&- || true
  i=0
  while [ "$i" -lt 100 ] && kill -0 "$pid" 2>/dev/null; do
    i=$((i + 1))
    sleep 0.05
  done
  if kill -0 "$pid" 2>/dev/null; then
    printf 'FAIL client %s: did not exit after stdin EOF within the bounded wait\n' "$label" >&2
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    ACTIVE_CLIENT_PID=""
    fail=1
    return 1
  fi
  wait "$pid" 2>/dev/null
  local rc=$?
  ACTIVE_CLIENT_PID=""
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL client %s: exit status %d\n' "$label" "$rc" >&2
    sed -n '1,5p' "$err" >&2
    fail=1
    return 1
  fi
  local row_count line_count
  row_count="$(grep -c '^cperf-client ' "$out" 2>/dev/null || true)"
  line_count="$(wc -l <"$out" | tr -d '[:space:]')"
  if [ "$row_count" -ne 1 ] || [ "$line_count" -ne 1 ]; then
    printf 'FAIL client %s: expected exactly one cperf-client line, got row_count=%s line_count=%s\n' \
      "$label" "$row_count" "$line_count" >&2
    sed -n '1,5p' "$out" >&2
    fail=1
    return 1
  fi
  row_line="$(grep -m1 '^cperf-client ' "$out")"
  if ! check_row "$row_line" "$kind" "$proto" "$workload" "$runtime" "$declared" \
    "$conns" "$maxconns" "$m" "$conc" "$handshake"; then
    printf 'FAIL client %s: row validation failed\n  row: %s\n' "$label" "$row_line" >&2
    fail=1
    return 1
  fi
  printf 'PASS client %s: %s\n' "$label" "$row_line"
}

run_help_case() {
  local label="$1"
  shift
  local out="$WORKDIR/help-$label.out"
  local err="$WORKDIR/help-$label.err"
  timeout 5s "$@" </dev/null >"$out" 2>"$err"
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    printf 'FAIL help %s: exit status %d\n' "$label" "$rc" >&2
    sed -n '1,5p' "$out" >&2
    sed -n '1,5p' "$err" >&2
    fail=1
    return 1
  fi
  if grep -q '^cperf-client ' "$out" || grep -q '^PORT ' "$out"; then
    printf 'FAIL help %s: started work or emitted a row\n' "$label" >&2
    fail=1
    return 1
  fi
  if ! grep -Eiq 'usage' "$out"; then
    printf 'FAIL help %s: usage text missing from stdout\n' "$label" >&2
    fail=1
    return 1
  fi
  printf 'PASS help %s: exit 0 with usage and no row\n' "$label"
}

expect_cli_reject() {
  local label="$1" pattern="$2"
  shift 2
  local out="$WORKDIR/reject-$label.out"
  local err="$WORKDIR/reject-$label.err"
  timeout 5s "$@" </dev/null >"$out" 2>"$err"
  local rc=$?
  local combined
  combined="$(cat "$out" "$err")"
  if [ "$rc" -eq 0 ]; then
    printf 'FAIL refusal %s: exited 0, expected nonzero\n' "$label" >&2
    fail=1
    return 1
  fi
  if [ "$rc" -eq 124 ]; then
    printf 'FAIL refusal %s: timed out instead of rejecting arguments\n' "$label" >&2
    fail=1
    return 1
  fi
  if grep -q '^cperf-client ' "$out"; then
    printf 'FAIL refusal %s: emitted a cperf-client row\n' "$label" >&2
    fail=1
    return 1
  fi
  if [ -z "$combined" ]; then
    printf 'FAIL refusal %s: no usage or validation message\n' "$label" >&2
    fail=1
    return 1
  fi
  if [ -n "$pattern" ] && ! printf '%s\n' "$combined" | grep -Eiq "$pattern"; then
    printf 'FAIL refusal %s: message did not match %s\n' "$label" "$pattern" >&2
    printf '%s\n' "$combined" >&2
    fail=1
    return 1
  fi
  printf 'PASS refusal %s: exit %d with no cperf-client row\n' "$label" "$rc"
}

# --- Help and argument validation without starting a peer or client ---------
run_help_case node-client node bench/anchor-node/client.mjs --help
run_help_case hyper-anchor "$BIN" --help

expect_cli_reject node-h1-duplex 'duplex' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --workload duplex
expect_cli_reject node-h1-subscription 'subscription' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --workload subscription
expect_cli_reject hyper-h1-duplex 'duplex' \
  "$BIN" --role client --proto h1 --port 1 --workload duplex
expect_cli_reject hyper-h1-subscription 'subscription' \
  "$BIN" --role client --proto h1 --port 1 --workload subscription
expect_cli_reject server-h1-duplex 'duplex|h2' \
  "$BIN" --proto h1 --workload duplex
expect_cli_reject server-h1-subscription 'subscription|h2' \
  "$BIN" --proto h1 --workload subscription
expect_cli_reject node-invalid-duration 'duration|positive' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --duration-ms 0
expect_cli_reject node-negative-warmup 'warmup|non-negative' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --warmup-ms -1
expect_cli_reject hyper-invalid-duration 'duration|positive' \
  "$BIN" --role client --proto h1 --port 1 --duration-ms 0
expect_cli_reject hyper-invalid-measure-seconds 'positive|measure' \
  "$BIN" --role client --proto h1 --port 1 --measure-seconds 0
expect_cli_reject hyper-invalid-runtime 'runtime' \
  "$BIN" --role client --proto h1 --port 1 --runtime bogus
expect_cli_reject node-invalid-runtime 'single|runtime' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --runtime multi
expect_cli_reject node-invalid-protocol 'protocol' \
  node bench/anchor-node/client.mjs --proto h3 --port 1
expect_cli_reject hyper-invalid-protocol 'protocol' \
  "$BIN" --role client --proto h3 --port 1
expect_cli_reject node-invalid-workload 'workload' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --workload bogus
expect_cli_reject hyper-invalid-workload 'workload' \
  "$BIN" --role client --proto h1 --port 1 --workload bogus
expect_cli_reject server-invalid-workload 'workload' \
  "$BIN" --proto h1 --workload bogus
expect_cli_reject server-invalid-max-streams 'max-streams|positive' \
  "$BIN" --proto h2 --max-streams 0
expect_cli_reject server-handshake-workload 'client-only|handshake' \
  "$BIN" --proto h1 --workload handshake
expect_cli_reject node-connections-exceed-max 'exceed|max-connections' \
  node bench/anchor-node/client.mjs --proto h1 --port 1 --connections 4 --max-connections 2
expect_cli_reject hyper-connections-exceed-max 'exceed|max-connections' \
  "$BIN" --role client --proto h1 --port 1 --connections 4 --max-connections 2
expect_cli_reject hyper-single-tokio-workers 'tokio-workers' \
  "$BIN" --role client --proto h1 --port 1 --runtime single --tokio-workers 2
expect_cli_reject hyper-handshake-none 'handshake' \
  "$BIN" --role client --proto h1 --port 1 --workload handshake --handshake none
expect_cli_reject hyper-invalid-role 'role' \
  "$BIN" --role bogus --proto h1

# --- H1 server workloads and clients --------------------------------------
if start_server h1-default "$BIN" --proto h1; then
  probe_server h1-default h1 default
  stop_server h1-default
fi

if start_server h1-bodyless "$BIN" --proto h1 --workload bodyless; then
  probe_server h1-bodyless h1 bodyless
  run_client_case node-h1-bodyless node h1 bodyless single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case node-h1-bodyless-c4 node h1 bodyless single 1 2 2 8 4 none "$SERVER_PORT"
  run_client_case hyper-h1-single-bodyless hyper h1 bodyless single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h1-multi-bodyless hyper h1 bodyless multi 2 1 default 8 1 none "$SERVER_PORT"
  run_client_case node-h1-handshake-cold node h1 handshake single 1 1 default 8 1 cold "$SERVER_PORT"
  run_client_case node-h1-handshake-reuse node h1 handshake single 1 2 default 8 2 reuse "$SERVER_PORT"
  run_client_case hyper-h1-single-handshake-cold hyper h1 handshake single 1 1 default 8 1 cold "$SERVER_PORT"
  run_client_case hyper-h1-single-handshake-reuse hyper h1 handshake single 1 2 default 8 2 reuse "$SERVER_PORT"
  stop_server h1-bodyless
fi

if start_server h1-small "$BIN" --proto h1 --workload small; then
  probe_server h1-small h1 small
  run_client_case node-h1-small-c2 node h1 small single 1 2 2 8 4 none "$SERVER_PORT"
  run_client_case hyper-h1-single-small hyper h1 small single 1 2 2 8 4 none "$SERVER_PORT"
  run_client_case hyper-h1-multi-small hyper h1 small multi 2 1 default 8 2 none "$SERVER_PORT"
  stop_server h1-small
fi

if start_server h1-upload "$BIN" --proto h1 --workload upload; then
  probe_server h1-upload h1 upload
  probe_server h1-upload h1 upload-bad
  run_client_case node-h1-upload node h1 upload single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h1-single-upload hyper h1 upload single 1 1 default 8 1 none "$SERVER_PORT"
  stop_server h1-upload
fi

if start_server h1-streaming "$BIN" --proto h1 --workload streaming; then
  probe_server h1-streaming h1 streaming
  run_client_case node-h1-streaming node h1 streaming single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h1-single-streaming hyper h1 streaming single 1 1 default 8 1 none "$SERVER_PORT"
  stop_server h1-streaming
fi

if start_server h1-backpressure "$BIN" --proto h1 --workload backpressure; then
  probe_server h1-backpressure h1 backpressure
  run_client_case node-h1-backpressure node h1 backpressure single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h1-single-backpressure hyper h1 backpressure single 1 1 default 8 1 none "$SERVER_PORT"
  stop_server h1-backpressure
fi

# --- H2 server workloads and clients --------------------------------------
if start_server h2-default "$BIN" --proto h2; then
  probe_server h2-default h2 default
  probe_server h2-default h2 settings-not8
  stop_server h2-default
fi

if start_server h2-bodyless "$BIN" --proto h2 --workload bodyless; then
  probe_server h2-bodyless h2 bodyless
  run_client_case node-h2-bodyless node h2 bodyless single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case node-h2-handshake-cold node h2 handshake single 1 1 default 8 1 cold "$SERVER_PORT"
  run_client_case node-h2-handshake-reuse node h2 handshake single 1 2 default 8 4 reuse "$SERVER_PORT"
  run_client_case hyper-h2-single-bodyless hyper h2 bodyless single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h2-multi-bodyless hyper h2 bodyless multi 2 1 default 8 8 none "$SERVER_PORT"
  run_client_case hyper-h2-single-handshake-cold hyper h2 handshake single 1 1 default 8 1 cold "$SERVER_PORT"
  run_client_case hyper-h2-single-handshake-reuse hyper h2 handshake single 1 2 default 8 4 reuse "$SERVER_PORT"
  stop_server h2-bodyless
fi

if start_server h2-small "$BIN" --proto h2 --workload small; then
  probe_server h2-small h2 small
  run_client_case node-h2-small-c8 node h2 small single 1 1 default 8 8 none "$SERVER_PORT"
  run_client_case hyper-h2-single-small hyper h2 small single 1 1 default 8 8 none "$SERVER_PORT"
  run_client_case hyper-h2-multi-small hyper h2 small multi 2 1 default 8 2 none "$SERVER_PORT"
  stop_server h2-small
fi

if start_server h2-upload "$BIN" --proto h2 --workload upload; then
  probe_server h2-upload h2 upload
  probe_server h2-upload h2 upload-bad
  run_client_case node-h2-upload node h2 upload single 1 1 default 8 2 none "$SERVER_PORT"
  run_client_case hyper-h2-single-upload hyper h2 upload single 1 1 default 8 2 none "$SERVER_PORT"
  stop_server h2-upload
fi

if start_server h2-streaming "$BIN" --proto h2 --workload streaming; then
  probe_server h2-streaming h2 streaming
  run_client_case node-h2-streaming node h2 streaming single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h2-single-streaming hyper h2 streaming single 1 1 default 8 1 none "$SERVER_PORT"
  stop_server h2-streaming
fi

if start_server h2-duplex "$BIN" --proto h2 --workload duplex; then
  probe_server h2-duplex h2 duplex
  probe_server h2-duplex h2 duplex-concurrent
  probe_server h2-duplex h2 duplex-bad-zero
  probe_server h2-duplex h2 duplex-bad-first
  probe_server h2-duplex h2 duplex-empty
  probe_server h2-duplex h2 duplex-bad-declared-short
  probe_server h2-duplex h2 duplex-bad-short
  probe_server h2-duplex h2 duplex-truncated-512
  probe_server h2-duplex h2 duplex-bad-later
  probe_server h2-duplex h2 duplex-after-malformed
  probe_server h2-duplex h2 duplex-malformed-control
  probe_server h2-duplex h2 duplex-nonsuccess-control
  run_client_case node-h2-duplex node h2 duplex single 1 1 default 8 2 none "$SERVER_PORT"
  run_client_case hyper-h2-single-duplex hyper h2 duplex single 1 1 default 8 2 none "$SERVER_PORT"
  run_client_case hyper-h2-multi-duplex hyper h2 duplex multi 2 1 default 8 2 none "$SERVER_PORT"
  stop_server h2-duplex
fi

if start_server h2-subscription "$BIN" --proto h2 --workload subscription; then
  probe_server h2-subscription h2 subscription
  run_client_case node-h2-subscription node h2 subscription single 1 1 default 8 2 none "$SERVER_PORT"
  run_client_case hyper-h2-single-subscription hyper h2 subscription single 1 1 default 8 2 none "$SERVER_PORT"
  stop_server h2-subscription
fi

if start_server h2-backpressure "$BIN" --proto h2 --workload backpressure; then
  probe_server h2-backpressure h2 backpressure
  run_client_case node-h2-backpressure node h2 backpressure single 1 1 default 8 1 none "$SERVER_PORT"
  run_client_case hyper-h2-single-backpressure hyper h2 backpressure single 1 1 default 8 1 none "$SERVER_PORT"
  stop_server h2-backpressure
fi

if start_server h2-max-streams "$BIN" --proto h2 --workload bodyless --max-streams 8; then
  probe_server h2-max-streams h2 bodyless
  probe_server h2-max-streams h2 settings8
  run_client_case node-h2-max-streams node h2 bodyless single 1 1 default 8 8 none "$SERVER_PORT"
  run_client_case hyper-h2-max-streams hyper h2 bodyless single 1 1 default 8 8 none "$SERVER_PORT"
  stop_server h2-max-streams
fi

# --- Hyper client anchor failure paths -------------------------------------
# Real loopback anchor-hyper processes at the process boundary only. Limits:
# - `set_nodelay` failure is not inducible at the process boundary without
#   fault injection (a healthy loopback socket accepts TCP_NODELAY), so it is
#   not asserted here.
# - A stdin read error (EIO) is not inducible through ordinary stdio
#   redirection: EOF is the normal path and must still exit 0 (asserted below),
#   and a directory redirect is rejected by the shell before the client runs.
#   The hold/stdin-error path is therefore recorded as a limit, not claimed.
if start_server h1-client-failure-paths "$BIN" --proto h1 --workload bodyless; then
  # (a) Normal client row: stdin at EOF still prints one valid row and exits 0.
  cf_normal_out="$WORKDIR/client-failure-normal.out"
  cf_normal_err="$WORKDIR/client-failure-normal.err"
  timeout 20s "$BIN" --role client --proto h1 --port "$SERVER_PORT" --runtime single \
    --workload bodyless --warmup-ms 20 --duration-ms 150 \
    </dev/null >"$cf_normal_out" 2>"$cf_normal_err"
  cf_rc=$?
  cf_row="$(grep -m1 '^cperf-client ' "$cf_normal_out" 2>/dev/null || true)"
  cf_rows="$(grep -c '^cperf-client ' "$cf_normal_out" 2>/dev/null || true)"
  cf_lines="$(wc -l <"$cf_normal_out" | tr -d '[:space:]')"
  if [ "$cf_rc" -ne 0 ] || [ -z "$cf_row" ] || [ "$cf_rows" -ne 1 ] || [ "$cf_lines" -ne 1 ]; then
    printf 'FAIL client-failure normal: exit %d rows=%s lines=%s\n' \
      "$cf_rc" "$cf_rows" "$cf_lines" >&2
    sed -n '1,5p' "$cf_normal_err" >&2
    fail=1
  elif ! check_row "$cf_row" hyper h1 bodyless single 1 1 default 8 1 none; then
    printf 'FAIL client-failure normal: row validation failed\n  row: %s\n' "$cf_row" >&2
    fail=1
  else
    printf 'PASS client-failure normal: exit 0 on stdin EOF with valid row %s\n' "$cf_row"
  fi

  # (b) Unwritable stdout: redirect stdout to /dev/full against a live peer.
  # The client must fail within the bounded timeout with nonzero status, no
  # accepted row, and stdout write/flush context on stderr; the peer stays up
  # and exits 0 cleanly on stdin EOF below.
  if [ -e /dev/full ] && [ -w /dev/full ]; then
    cf_full_err="$WORKDIR/client-failure-stdout-full.err"
    timeout 20s "$BIN" --role client --proto h1 --port "$SERVER_PORT" --runtime single \
      --workload bodyless --warmup-ms 20 --duration-ms 150 \
      </dev/null >/dev/full 2>"$cf_full_err"
    cf_rc=$?
    if [ "$cf_rc" -eq 124 ]; then
      printf 'FAIL client-failure stdout-unwritable: timed out instead of failing on stdout error\n' >&2
      fail=1
    elif [ "$cf_rc" -eq 0 ]; then
      printf 'FAIL client-failure stdout-unwritable: exited 0 after stdout write failure\n' >&2
      sed -n '1,5p' "$cf_full_err" >&2
      fail=1
    elif grep -q '^cperf-client ' "$cf_full_err"; then
      printf 'FAIL client-failure stdout-unwritable: emitted a cperf-client row\n' >&2
      fail=1
    elif ! grep -Eiq 'stdout.*(write|flush)' "$cf_full_err"; then
      printf 'FAIL client-failure stdout-unwritable: stderr lacks stdout write/flush context\n' >&2
      sed -n '1,5p' "$cf_full_err" >&2
      fail=1
    else
      printf 'PASS client-failure stdout-unwritable: exit %d with stdout write/flush context and no accepted row\n' \
        "$cf_rc"
    fi
  else
    printf 'FAIL client-failure stdout-unwritable: /dev/full unavailable on this host\n' >&2
    fail=1
  fi

  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    printf 'FAIL client-failure stdout-unwritable: peer exited before stdin EOF\n' >&2
    fail=1
  fi
  cf_closed_port="$SERVER_PORT"
  stop_server h1-client-failure-paths

  # (c) Unreachable endpoint: the just-stopped loopback port is closed, so the
  # client must fail nonzero within the bounded timeout with connect/endpoint
  # context naming the endpoint and no cperf-client row.
  cf_unreach_out="$WORKDIR/client-failure-unreachable.out"
  cf_unreach_err="$WORKDIR/client-failure-unreachable.err"
  timeout 20s "$BIN" --role client --proto h1 --port "$cf_closed_port" --runtime single \
    --workload bodyless --warmup-ms 20 --duration-ms 150 \
    </dev/null >"$cf_unreach_out" 2>"$cf_unreach_err"
  cf_rc=$?
  if [ "$cf_rc" -eq 124 ]; then
    printf 'FAIL client-failure unreachable: timed out instead of failing on connect\n' >&2
    fail=1
  elif [ "$cf_rc" -eq 0 ]; then
    printf 'FAIL client-failure unreachable: exited 0 against closed port %s\n' "$cf_closed_port" >&2
    sed -n '1,5p' "$cf_unreach_err" >&2
    fail=1
  elif grep -q '^cperf-client ' "$cf_unreach_out"; then
    printf 'FAIL client-failure unreachable: emitted a cperf-client row\n' >&2
    fail=1
  elif ! grep -Eiq 'connect|connection' "$cf_unreach_err" ||
    ! grep -Fq "127.0.0.1:${cf_closed_port}" "$cf_unreach_err"; then
    printf 'FAIL client-failure unreachable: stderr lacks connect/endpoint context for 127.0.0.1:%s\n' \
      "$cf_closed_port" >&2
    sed -n '1,5p' "$cf_unreach_err" >&2
    fail=1
  else
    printf 'PASS client-failure unreachable: exit %d with connect/endpoint context for 127.0.0.1:%s and no row\n' \
      "$cf_rc" "$cf_closed_port"
  fi
fi
printf 'LIMIT client-failure set-nodelay: failure not inducible at the process boundary without fault injection; not asserted\n'
printf 'LIMIT client-failure stdin-read-error: EIO not inducible via ordinary stdio redirection; not asserted\n'

exit "$fail"
