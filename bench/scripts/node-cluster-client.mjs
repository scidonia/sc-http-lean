// Multi-process Node cluster anchor: spawns N child processes of the existing
// single-process bench/anchor-node/client.mjs, holds each child's stdin open
// through its measured window, collects one `cperf-client` row per child,
// aggregates them into one `cscale` row plus one `cscale-child` row per child,
// and exits nonzero if any child fails.
//
// The wrapper observes established loopback TCP connections to the peer port
// from /proc/net/tcp and /proc/net/tcp6 while the children run, and joins
// socket inodes from each child's /proc/<pid>/fd so per-child connection
// observations are recorded alongside the declared per-child connections.
// No data-path relay is used.
//
// Options:
//   --proto <h1|h2>              required protocol
//   --port <n> | --peer-port <n> required loopback peer port
//   --host <addr>                peer host (default 127.0.0.1)
//   --workload <name>            bodyless small upload streaming duplex
//                                subscription handshake backpressure
//                                (default bodyless)
//   --warmup-seconds <s>         non-negative warmup seconds (default 2)
//   --warmup-ms <n>              non-negative warmup milliseconds
//   --measure-seconds <s>        positive measured seconds (default 5)
//   --duration-ms <n>            positive measured milliseconds
//   --processes <n>              child process count (default 1)
//   --connections <n>            per-child connections; defaults to the
//                                effective max-connections for h1, 1 for h2
//   --max-connections <default|n> per-child max-connections cap (default default)
//   --m <n>                      per-connection stream/operation concurrency
//                                (h1 fixed at 1, h2 default 8)
//   --concurrency <n>            total offered concurrency distributed over
//                                the processes (floor/remainder split); must be
//                                at least processes; defaults to processes
//   --handshake <cold|reuse|none> handshake workload requires cold|reuse,
//                                other workloads use none (default: cold for
//                                workload handshake, otherwise none)
//   --arm <name>                 optional node-<h1|h2>[-cluster-cN] arm name;
//                                derived from proto and processes when omitted
//   --round <n>                  non-negative round label (default 0)
//   --peer-pid <n>               optional server PID for server process-tree CPU;
//                                server_cpu_s is none when omitted
//   --pinning <value>            `none` or `server=<list|none>;client=<list|none>`
//   --observe-interval-ms <n>    connection sample interval in ms (default 25)
//   --source-row <path|none>     value echoed in the aggregate row (default none)
//   --pidfile <path>             optional path to write one `slot pid` line per
//                                child as it is spawned
//   -h, --help                   print this usage and exit 0
//
// Aggregate definitions:
//   workers=declared_workers=processes=N; connections=sum(child connections);
//   concurrency=sum(child concurrency); completed/failed=sum(child);
//   busy=0; req_s=sum of child reported req_s formatted to three decimals;
//   p50_ns/p99_ns=completed-weighted mean of child percentiles rounded to an
//   integer (declared by p50_agg=completed_weighted_mean and
//   p99_agg=completed_weighted_mean); wall_s=max child wall_s;
//   processes start independently without a claimed barrier; each child row
//   records its spawn offset in start_offset_ms and warmup absorbs startup skew.
//
// Connection observations: samples span the child run (spawn through row
// collection, including warmup and measured windows), sampled every
// --observe-interval-ms with the upper median (sorted[floor(count/2)]) for
// observed_connections_median; counts are established loopback connections to
// the peer port. LeanIn worker threads share one process, so per-worker
// distribution for LeanIn rows is declared while these Node rows observe each
// child PID directly.
//
// Row schema (fixed key order):
//   cscale round arm client execution protocol workload runtime workers
//     declared_workers processes clients connections max_connections m
//     concurrency pending_limit handshake warmup_s measure_s wall_s completed
//     failed busy req_s p50_ns p99_ns p50_agg p99_agg client_cpu_s server_cpu_s
//     cpu_construction load_before load_after peer_port pinning
//     declared_construction observed_connections_samples
//     observed_connections_min observed_connections_median
//     observed_connections_max observation_source observation_window duplex_211
//     backpressure_construction source_harness source_row
//   cscale-child round arm slot pid status connections max_connections m
//     concurrency handshake warmup_s measure_s wall_s completed failed busy
//     req_s p50_ns p99_ns observed_connections_samples
//     observed_connections_min observed_connections_median
//     observed_connections_max start_offset_ms
//
// The aggregate row is printed first, then one cscale-child row per child in
// slot order 1..N. The process then waits for stdin EOF before releasing the
// children and exiting, matching the hold semantics of the single-process
// clients so the orchestrator can sample process-tree CPU before EOF.
// Exit status: 0 when every child printed a valid row with failed=0 and exited
// 0; 1 on child/runtime failure; 2 on usage errors.
import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const clkTck = 100;
const childPath = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
  "anchor-node",
  "client.mjs",
);

const workloads = [
  "bodyless",
  "small",
  "upload",
  "streaming",
  "duplex",
  "subscription",
  "handshake",
  "backpressure",
];

const cscaleKeys = [
  "round",
  "arm",
  "client",
  "execution",
  "protocol",
  "workload",
  "runtime",
  "workers",
  "declared_workers",
  "processes",
  "clients",
  "connections",
  "max_connections",
  "m",
  "concurrency",
  "pending_limit",
  "handshake",
  "warmup_s",
  "measure_s",
  "wall_s",
  "completed",
  "failed",
  "busy",
  "req_s",
  "p50_ns",
  "p99_ns",
  "p50_agg",
  "p99_agg",
  "client_cpu_s",
  "server_cpu_s",
  "cpu_construction",
  "load_before",
  "load_after",
  "peer_port",
  "pinning",
  "declared_construction",
  "observed_connections_samples",
  "observed_connections_min",
  "observed_connections_median",
  "observed_connections_max",
  "observation_source",
  "observation_window",
  "duplex_211",
  "backpressure_construction",
  "source_harness",
  "source_row",
];

const childKeys = [
  "round",
  "arm",
  "slot",
  "pid",
  "status",
  "connections",
  "max_connections",
  "m",
  "concurrency",
  "handshake",
  "warmup_s",
  "measure_s",
  "wall_s",
  "completed",
  "failed",
  "busy",
  "req_s",
  "p50_ns",
  "p99_ns",
  "observed_connections_samples",
  "observed_connections_min",
  "observed_connections_median",
  "observed_connections_max",
  "start_offset_ms",
];

const childRowKeys = [
  "client",
  "protocol",
  "workload",
  "runtime",
  "workers",
  "declared_workers",
  "connections",
  "max_connections",
  "m",
  "concurrency",
  "pending_limit",
  "handshake",
  "warmup_s",
  "measure_s",
  "wall_s",
  "completed",
  "failed",
  "busy",
  "req_s",
  "p50_ns",
  "p99_ns",
];

const usage = `usage: node bench/scripts/node-cluster-client.mjs --proto <h1|h2> (--port <n>|--peer-port <n>) [options]
Multi-process Node cluster anchor wrapper. Spawns --processes children of
bench/anchor-node/client.mjs, collects one cperf-client row per child, prints
one cscale aggregate row and one cscale-child row per child, then holds until
stdin EOF. Exits nonzero if any child fails.

options:
  --proto <h1|h2>               required protocol
  --port <n> | --peer-port <n>  required peer port
  --host <addr>                 peer host (default 127.0.0.1)
  --workload <name>             ${workloads.join(" ")}
                                (default bodyless)
  --warmup-seconds <s>          non-negative warmup seconds (default 2)
  --warmup-ms <n>               non-negative warmup milliseconds
  --measure-seconds <s>         positive measured seconds (default 5)
  --duration-ms <n>             positive measured milliseconds
  --processes <n>               child process count (default 1)
  --connections <n>             per-child connections (default effective
                                max-connections for h1, 1 for h2)
  --max-connections <default|n> per-child max-connections cap (default default)
  --m <n>                       per-connection concurrency (h1 fixed 1, h2 default 8)
  --concurrency <n>             total offered concurrency split across children
                                floor/remainder; >= processes; default processes
  --handshake <cold|reuse|none> handshake workload requires cold|reuse; other
                                workloads use none (default cold for handshake)
  --arm <name>                  node-<h1|h2>[-cluster-cN]; derived if omitted
  --round <n>                   non-negative round label (default 0)
  --peer-pid <n>                optional server PID for server CPU
                                (server_cpu_s is none when omitted)
  --pinning <value>             none or server=<list|none>;client=<list|none>
  --observe-interval-ms <n>     connection sample interval ms (default 25)
  --source-row <path|none>      aggregate source_row value (default none)
  --pidfile <path>              write one "slot pid" line per spawned child
  -h, --help                    print this usage and exit 0

aggregation: sum completed/failed/req_s over children; p50_ns/p99_ns are the
completed-weighted mean of child percentiles (p50_agg=completed_weighted_mean,
p99_agg=completed_weighted_mean); wall_s is the maximum child wall_s; children
start independently (spawn offsets recorded as start_offset_ms; no barrier).
Observed connection counts come from /proc/net/tcp and /proc/net/tcp6 state 01
connections to the peer port sampled every --observe-interval-ms during the
child run, with per-child socket inode joins from /proc/<pid>/fd; median is the
upper median. cpu_construction=proc-tree labels process-tree CPU sampling.
`;

function fail(message, code = 1) {
  fs.writeSync(2, `FAIL node-cluster-client: ${message}\n`);
  process.exit(code);
}

function usageError(message) {
  fs.writeSync(2, `FAIL node-cluster-client: ${message}\n${usage}`);
  process.exit(2);
}

function parsePositiveInt(value, flag) {
  if (!/^[0-9]+$/.test(value ?? "")) {
    usageError(`${flag} expects a positive integer, got ${JSON.stringify(value)}`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) {
    usageError(`${flag} expects a positive integer, got ${JSON.stringify(value)}`);
  }
  return number;
}

function parseNonnegativeInt(value, flag) {
  if (!/^[0-9]+$/.test(value ?? "")) {
    usageError(`${flag} expects a nonnegative integer, got ${JSON.stringify(value)}`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 0) {
    usageError(`${flag} expects a nonnegative integer, got ${JSON.stringify(value)}`);
  }
  return number;
}

function parseSeconds(value, flag, positive) {
  if (!/^[0-9]+([.][0-9]{1,3})?$/.test(value ?? "")) {
    usageError(`${flag} expects seconds with up to three decimals, got ${JSON.stringify(value)}`);
  }
  const number = Number(value);
  if (!Number.isFinite(number) || (positive ? number <= 0 : number < 0)) {
    usageError(
      `${flag} expects a ${positive ? "positive" : "non-negative"} number, got ${JSON.stringify(value)}`,
    );
  }
  return { text: number.toFixed(3), ms: number * 1000 };
}

function parseMilliseconds(value, flag, positive) {
  if (!/^[0-9]+$/.test(value ?? "")) {
    usageError(`${flag} expects an integer number of milliseconds, got ${JSON.stringify(value)}`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number) || (positive ? number <= 0 : number < 0)) {
    usageError(
      `${flag} expects a ${positive ? "positive" : "non-negative"} integer of milliseconds, got ${JSON.stringify(value)}`,
    );
  }
  return { text: (number / 1000).toFixed(3), ms: number };
}

function parseCpuListPart(part) {
  return /^(none|[0-9]+(-[0-9]+)?(,[0-9]+(-[0-9]+)?)*)$/.test(part);
}

function parseArgs(argv) {
  const options = {
    proto: null,
    host: "127.0.0.1",
    port: null,
    workload: "bodyless",
    warmup: { text: "2.000", ms: 2000 },
    measure: { text: "5.000", ms: 5000 },
    processes: 1,
    connections: null,
    maxConnections: null,
    maxConnectionsLabel: "default",
    m: null,
    concurrency: null,
    handshake: null,
    arm: null,
    round: 0,
    peerPid: null,
    pinning: "none",
    observeIntervalMs: 25,
    sourceRow: "none",
    pidfile: null,
    help: false,
  };
  for (let i = 0; i < argv.length; i++) {
    let flag = argv[i];
    let inlineValue = null;
    const eq = flag.indexOf("=");
    if (flag.startsWith("--") && eq > 2) {
      inlineValue = flag.slice(eq + 1);
      flag = flag.slice(0, eq);
    }
    const value = () => {
      if (inlineValue !== null) {
        const v = inlineValue;
        inlineValue = null;
        return v;
      }
      i += 1;
      if (i >= argv.length) {
        usageError(`${flag} requires a value`);
      }
      return argv[i];
    };
    switch (flag) {
      case "--help":
      case "-h":
        options.help = true;
        break;
      case "--proto": {
        const parsed = value();
        if (parsed !== "h1" && parsed !== "h2") {
          usageError(`unknown protocol ${JSON.stringify(parsed)} (expected h1 or h2)`);
        }
        options.proto = parsed;
        break;
      }
      case "--port":
      case "--peer-port": {
        const port = parsePositiveInt(value(), flag);
        if (port > 65535) {
          usageError(`${flag} exceeds 65535`);
        }
        if (options.port !== null && options.port !== port) {
          usageError(`conflicting port values: ${options.port} and ${port}`);
        }
        options.port = port;
        break;
      }
      case "--host": {
        const host = value();
        if (host.length === 0) {
          usageError("--host must not be empty");
        }
        options.host = host;
        break;
      }
      case "--workload": {
        const parsed = value();
        if (!workloads.includes(parsed)) {
          usageError(`unknown workload ${JSON.stringify(parsed)}`);
        }
        options.workload = parsed;
        break;
      }
      case "--warmup-seconds":
        options.warmup = parseSeconds(value(), flag, false);
        break;
      case "--warmup-ms":
        options.warmup = parseMilliseconds(value(), flag, false);
        break;
      case "--measure-seconds":
      case "--duration-seconds":
        options.measure = parseSeconds(value(), flag, true);
        break;
      case "--duration-ms":
      case "--measure-ms":
        options.measure = parseMilliseconds(value(), flag, true);
        break;
      case "--processes":
        options.processes = parsePositiveInt(value(), flag);
        break;
      case "--connections":
        options.connections = parsePositiveInt(value(), flag);
        break;
      case "--max-connections": {
        const raw = value();
        if (raw === "default") {
          options.maxConnections = null;
          options.maxConnectionsLabel = "default";
        } else {
          options.maxConnections = parsePositiveInt(raw, flag);
          options.maxConnectionsLabel = String(options.maxConnections);
        }
        break;
      }
      case "--m":
        options.m = parsePositiveInt(value(), flag);
        break;
      case "--concurrency":
        options.concurrency = parsePositiveInt(value(), flag);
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
      case "--arm": {
        const arm = value();
        if (!/^node-(h1|h2)(-cluster-c[1-9][0-9]*)?$/.test(arm)) {
          usageError(`invalid --arm ${JSON.stringify(arm)} (expected node-<h1|h2>[-cluster-cN])`);
        }
        options.arm = arm;
        break;
      }
      case "--round":
        options.round = parseNonnegativeInt(value(), flag);
        break;
      case "--peer-pid":
        options.peerPid = parsePositiveInt(value(), flag);
        break;
      case "--pinning": {
        const raw = value();
        if (raw !== "none") {
          const match = /^server=([^;]+);client=([^;]+)$/.exec(raw);
          if (
            !match ||
            !parseCpuListPart(match[1]) ||
            !parseCpuListPart(match[2]) ||
            /\s/.test(raw)
          ) {
            usageError(
              `--pinning expects none or server=<list|none>;client=<list|none>, got ${JSON.stringify(raw)}`,
            );
          }
        }
        options.pinning = raw;
        break;
      }
      case "--observe-interval-ms":
        options.observeIntervalMs = parsePositiveInt(value(), flag);
        break;
      case "--source-row": {
        const source = value();
        if (source.length === 0 || /\s/.test(source)) {
          usageError("--source-row must be non-empty without whitespace");
        }
        options.sourceRow = source;
        break;
      }
      case "--pidfile": {
        const pidfile = value();
        if (pidfile.length === 0) {
          usageError("--pidfile must not be empty");
        }
        options.pidfile = pidfile;
        break;
      }
      default:
        usageError(`unexpected argument ${JSON.stringify(argv[i])}`);
    }
  }
  if (options.help) {
    return options;
  }
  if (options.proto === null) {
    usageError("--proto is required");
  }
  if (options.port === null) {
    usageError("--port or --peer-port is required");
  }
  if (options.workload === "duplex" || options.workload === "subscription") {
    if (options.proto === "h1") {
      usageError(`--workload ${options.workload} requires --proto h2`);
    }
  }
  if (options.handshake === null) {
    options.handshake = options.workload === "handshake" ? "cold" : "none";
  }
  if (options.workload === "handshake") {
    if (options.handshake !== "cold" && options.handshake !== "reuse") {
      usageError("--workload handshake requires --handshake cold|reuse");
    }
  } else if (options.handshake !== "none") {
    usageError(`--handshake ${options.handshake} applies only to --workload handshake`);
  }
  if (options.m === null) {
    options.m = options.proto === "h1" ? 1 : 8;
  }
  if (options.proto === "h1" && options.m !== 1) {
    usageError(`--m for h1 must be 1, got ${options.m}`);
  }
  const effectiveMax =
    options.maxConnections === null ? 1 : options.maxConnections;
  if (options.connections === null) {
    options.connections = options.proto === "h1" ? effectiveMax : 1;
  }
  if (options.connections > effectiveMax && options.maxConnections !== null) {
    usageError(
      `--connections ${options.connections} exceeds --max-connections ${options.maxConnections}`,
    );
  }
  if (options.concurrency === null) {
    options.concurrency = options.processes;
  }
  if (options.concurrency < options.processes) {
    usageError(
      `--concurrency ${options.concurrency} is below processes ${options.processes}; each child needs at least one offered concurrency`,
    );
  }
  const derivedArm =
    options.processes === 1
      ? `node-${options.proto}`
      : `node-${options.proto}-cluster-c${options.processes}`;
  if (options.arm === null) {
    options.arm = derivedArm;
  } else {
    const protoInArm = options.arm.includes("-h1") ? "h1" : "h2";
    if (protoInArm !== options.proto) {
      usageError(`--arm ${options.arm} does not match --proto ${options.proto}`);
    }
    const cluster = /^node-(h1|h2)-cluster-c([0-9]+)$/.exec(options.arm);
    if (cluster) {
      if (Number(cluster[2]) !== options.processes) {
        usageError(
          `--arm ${options.arm} requires --processes ${cluster[2]}, got ${options.processes}`,
        );
      }
    } else if (options.processes !== 1) {
      usageError(`--arm ${options.arm} requires --processes 1, got ${options.processes}`);
    }
  }
  // Split offered concurrency across children with floor/remainder quotas.
  const base = Math.floor(options.concurrency / options.processes);
  const remainder = options.concurrency % options.processes;
  options.childConcurrency = Array.from(
    { length: options.processes },
    (_, index) => base + (index < remainder ? 1 : 0),
  );
  if (options.childConcurrency.some((quota) => quota < 1)) {
    usageError("--concurrency must give every child process at least one slot");
  }
  return options;
}

function formatSeconds(ms) {
  return (ms / 1000).toFixed(3);
}

function readProcTicks(pid) {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const close = stat.lastIndexOf(") ");
    if (close < 0) {
      return 0;
    }
    const fields = stat
      .slice(close + 2)
      .trim()
      .split(/\s+/);
    const utime = Number(fields[11]);
    const stime = Number(fields[12]);
    if (!Number.isFinite(utime) || !Number.isFinite(stime)) {
      return 0;
    }
    return utime + stime;
  } catch {
    return 0;
  }
}

function peerSocketSnapshot(port) {
  const hexPort = port.toString(16).toUpperCase().padStart(4, "0");
  const inodes = new Map();
  for (const file of ["/proc/net/tcp", "/proc/net/tcp6"]) {
    let text;
    try {
      text = fs.readFileSync(file, "utf8");
    } catch {
      continue;
    }
    for (const line of text.split("\n").slice(1)) {
      const fields = line.trim().split(/\s+/);
      if (fields.length < 10 || fields[3] !== "01") {
        continue;
      }
      const remote = fields[2];
      const colon = remote.lastIndexOf(":");
      if (colon < 0) {
        continue;
      }
      const remotePort = remote.slice(colon + 1).toUpperCase();
      if (remotePort !== hexPort) {
        continue;
      }
      const inode = fields[9];
      const key = String(inode);
      inodes.set(key, (inodes.get(key) ?? 0) + 1);
    }
  }
  return inodes;
}

function childConnectionCount(pid, peerInodes) {
  let count = 0;
  let entries;
  try {
    entries = fs.readdirSync(`/proc/${pid}/fd`);
  } catch {
    return 0;
  }
  const seen = new Set();
  for (const entry of entries) {
    let target;
    try {
      target = fs.readlinkSync(`/proc/${pid}/fd/${entry}`);
    } catch {
      continue;
    }
    const match = /^socket:\[([0-9]+)\]$/.exec(target);
    if (!match) {
      continue;
    }
    const inode = match[1];
    if (peerInodes.has(inode) && !seen.has(inode)) {
      seen.add(inode);
      count += 1;
    }
  }
  return count;
}

function upperMedian(sorted) {
  if (sorted.length === 0) {
    return 0;
  }
  return sorted[Math.floor(sorted.length / 2)];
}

function summarize(samples) {
  if (samples.length === 0) {
    return { count: 0, min: 0, median: 0, max: 0 };
  }
  const sorted = [...samples].sort((a, b) => a - b);
  return {
    count: sorted.length,
    min: sorted[0],
    median: upperMedian(sorted),
    max: sorted[sorted.length - 1],
  };
}

function parseKeyedRow(line, expectedKeys, label) {
  const tokens = line.trim().split(/\s+/);
  if (tokens.join(" ") !== line.trim()) {
    throw new Error(`${label}: irregular whitespace`);
  }
  if (tokens.length !== expectedKeys.length + 1) {
    throw new Error(
      `${label}: expected ${expectedKeys.length + 1} tokens, got ${tokens.length}`,
    );
  }
  const values = new Map();
  for (let i = 0; i < expectedKeys.length; i++) {
    const key = expectedKeys[i];
    const token = tokens[i + 1];
    if (!token.startsWith(`${key}=`)) {
      throw new Error(`${label}: position ${i + 2} expected ${key}=<value>, got ${token}`);
    }
    const value = token.slice(key.length + 1);
    if (value.length === 0) {
      throw new Error(`${label}: empty value for ${key}`);
    }
    values.set(key, value);
  }
  return values;
}

function validateChildRowText(line, expected, label) {
  const values = parseKeyedRow(line, childRowKeys, label);
  const get = (key) => values.get(key);
  if (get("client") !== "node") {
    throw new Error(`${label}: client=${get("client")} expected node`);
  }
  if (get("protocol") !== expected.proto) {
    throw new Error(`${label}: protocol=${get("protocol")} expected ${expected.proto}`);
  }
  if (get("workload") !== expected.workload) {
    throw new Error(`${label}: workload=${get("workload")} expected ${expected.workload}`);
  }
  if (get("runtime") !== "single") {
    throw new Error(`${label}: runtime=${get("runtime")} expected single`);
  }
  if (get("workers") !== "1" || get("declared_workers") !== "1") {
    throw new Error(`${label}: workers/declared_workers expected 1/1`);
  }
  if (get("connections") !== String(expected.connections)) {
    throw new Error(
      `${label}: connections=${get("connections")} expected ${expected.connections}`,
    );
  }
  if (get("max_connections") !== expected.maxConnectionsLabel) {
    throw new Error(
      `${label}: max_connections=${get("max_connections")} expected ${expected.maxConnectionsLabel}`,
    );
  }
  if (get("m") !== String(expected.m)) {
    throw new Error(`${label}: m=${get("m")} expected ${expected.m}`);
  }
  if (get("concurrency") !== String(expected.concurrency)) {
    throw new Error(
      `${label}: concurrency=${get("concurrency")} expected ${expected.concurrency}`,
    );
  }
  if (get("pending_limit") !== String(expected.concurrency)) {
    throw new Error(
      `${label}: pending_limit=${get("pending_limit")} expected ${expected.concurrency}`,
    );
  }
  if (get("handshake") !== expected.handshake) {
    throw new Error(`${label}: handshake=${get("handshake")} expected ${expected.handshake}`);
  }
  if (get("warmup_s") !== expected.warmupText) {
    throw new Error(`${label}: warmup_s=${get("warmup_s")} expected ${expected.warmupText}`);
  }
  if (get("measure_s") !== expected.measureText) {
    throw new Error(`${label}: measure_s=${get("measure_s")} expected ${expected.measureText}`);
  }
  for (const key of [
    "connections",
    "m",
    "concurrency",
    "pending_limit",
    "completed",
    "failed",
    "busy",
    "p50_ns",
    "p99_ns",
  ]) {
    if (!/^[0-9]+$/.test(get(key))) {
      throw new Error(`${label}: ${key} is not an unsigned integer: ${get(key)}`);
    }
  }
  for (const key of ["warmup_s", "measure_s", "wall_s", "req_s"]) {
    if (!/^[0-9]+\.[0-9]{3}$/.test(get(key))) {
      throw new Error(`${label}: ${key} is not a three-decimal number: ${get(key)}`);
    }
  }
  if (get("busy") !== "0") {
    throw new Error(`${label}: busy=${get("busy")} expected 0`);
  }
  if (Number(get("p50_ns")) > Number(get("p99_ns"))) {
    throw new Error(`${label}: p50_ns > p99_ns`);
  }
  if (Number(get("completed")) <= 0 && Number(get("failed")) === 0) {
    throw new Error(`${label}: completed and failed are both zero`);
  }
  return {
    row: get,
    connections: Number(get("connections")),
    maxConnections: get("max_connections"),
    m: Number(get("m")),
    concurrency: Number(get("concurrency")),
    handshake: get("handshake"),
    warmupText: get("warmup_s"),
    measureText: get("measure_s"),
    wallSeconds: Number(get("wall_s")),
    wallText: get("wall_s"),
    completed: Number(get("completed")),
    failed: Number(get("failed")),
    busy: Number(get("busy")),
    reqRate: Number(get("req_s")),
    reqText: get("req_s"),
    p50: Number(get("p50_ns")),
    p99: Number(get("p99_ns")),
  };
}

function constructionLabel(proto, cluster) {
  if (cluster) {
    return proto === "h1"
      ? "node-cluster-h1-sum-of-child-connections"
      : "node-cluster-h2-sum-of-child-connections";
  }
  return proto === "h1" ? "node-single-h1-effective-max-connections" : "node-single-h2-connections";
}

async function main() {
  let options;
  try {
    options = parseArgs(process.argv.slice(2));
  } catch (error) {
    fail(error instanceof Error ? error.message : String(error));
  }
  if (options.help) {
    process.stdout.write(usage);
    return;
  }
  if (!fs.existsSync(childPath)) {
    fail(`missing child client ${childPath}`);
  }
  const cluster = /-cluster-c[0-9]+$/.test(options.arm);
  const warmupText = options.warmup.text;
  const measureText = options.measure.text;
  const warmupMs = options.warmup.ms;
  const measureMs = options.measure.ms;
  const rowTimeoutMs = Math.max(1000, Math.ceil(warmupMs + measureMs + 60000));
  const launchStartNs = process.hrtime.bigint();
  const selfTicksStart = readProcTicks(process.pid);
  const peerTicksStart = options.peerPid === null ? 0 : readProcTicks(options.peerPid);
  const loadBefore = readLoadOne();

  const children = [];
  const rowPromises = [];
  const rowArrivals = [];
  const spawnOffsets = [];
  const sampler = {
    totalSamples: [],
    perChildSamples: [],
    timer: null,
  };
  if (options.processes > 0) {
    for (let i = 0; i < options.processes; i++) {
      sampler.perChildSamples.push([]);
    }
  }
  let pidfileFd = null;
  if (options.pidfile !== null) {
    try {
      pidfileFd = fs.openSync(options.pidfile, "w");
    } catch (error) {
      fail(`could not open --pidfile ${options.pidfile}: ${error.message}`);
    }
  }

  function stopSampler() {
    if (sampler.timer !== null) {
      clearInterval(sampler.timer);
      sampler.timer = null;
    }
  }

  function takeSample() {
    const peerInodes = peerSocketSnapshot(options.port);
    let total = 0;
    for (const count of peerInodes.values()) {
      total += count;
    }
    sampler.totalSamples.push(total);
    for (let slot = 0; slot < options.processes; slot++) {
      const child = children[slot];
      const pid = child && child.pid ? child.pid : null;
      const count = pid === null ? 0 : childConnectionCount(pid, peerInodes);
      sampler.perChildSamples[slot].push(count);
    }
  }

  let failure = null;
  let shuttingDown = false;

  function anyChildAlive() {
    return children.some((child) => child && child.process && child.process.exitCode === null);
  }

  async function waitChildrenExit(timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    while (anyChildAlive() && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    return !anyChildAlive();
  }

  async function shutdownChildren(signal = "SIGTERM") {
    for (const child of children) {
      if (!child || !child.process || child.process.exitCode !== null) {
        continue;
      }
      try {
        child.process.kill(signal);
      } catch {
        // already gone
      }
    }
    if (!(await waitChildrenExit(3000))) {
      for (const child of children) {
        if (child && child.process && child.process.exitCode === null) {
          try {
            child.process.kill("SIGKILL");
          } catch {
            // ignore
          }
        }
      }
      await waitChildrenExit(1000);
    }
  }

  function cleanupSync() {
    stopSampler();
    for (const child of children) {
      if (child && child.process && child.process.exitCode === null) {
        try {
          child.process.kill("SIGTERM");
        } catch {
          // ignore
        }
      }
    }
    if (pidfileFd !== null) {
      try {
        fs.closeSync(pidfileFd);
      } catch {
        // ignore
      }
      pidfileFd = null;
    }
  }

  process.on("SIGINT", () => {
    cleanupSync();
    process.exit(130);
  });
  process.on("SIGTERM", () => {
    cleanupSync();
    process.exit(143);
  });
  process.on("exit", () => {
    cleanupSync();
  });

  for (let slot = 0; slot < options.processes; slot++) {
    const quota = options.childConcurrency[slot];
    const childArgs = [
      childPath,
      "--proto",
      options.proto,
      "--host",
      options.host,
      "--port",
      String(options.port),
      "--workload",
      options.workload,
      "--warmup-seconds",
      warmupText,
      "--measure-seconds",
      measureText,
      "--connections",
      String(options.connections),
      "--max-connections",
      options.maxConnectionsLabel,
      "--m",
      String(options.m),
      "--concurrency",
      String(quota),
      "--handshake",
      options.handshake,
    ];
    const proc = spawn(process.execPath, childArgs, {
      stdio: ["pipe", "pipe", "pipe"],
    });
    const childState = {
      slot: slot + 1,
      process: proc,
      pid: proc.pid,
      quota,
      stdout: "",
      stderr: "",
      row: null,
      rowValidated: null,
      exitCode: null,
      exitSignal: null,
      settled: false,
    };
    children.push(childState);
    spawnOffsets.push(Number(process.hrtime.bigint() - launchStartNs) / 1e6);
    if (pidfileFd !== null && proc.pid !== undefined) {
      fs.writeSync(pidfileFd, `${slot + 1} ${proc.pid}\n`);
    }
    const rowPromise = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (!childState.settled) {
          childState.settled = true;
          reject(new Error(`child slot ${slot + 1} did not print a cperf-client row within ${rowTimeoutMs}ms`));
        }
      }, rowTimeoutMs);
      const failChild = (message) => {
        if (childState.settled) {
          return;
        }
        childState.settled = true;
        clearTimeout(timer);
        reject(new Error(message));
      };
      proc.stdout.setEncoding("utf8");
      proc.stdout.on("data", (chunk) => {
        childState.stdout += chunk;
        let newline = childState.stdout.indexOf("\n");
        while (newline >= 0) {
          const line = childState.stdout.slice(0, newline);
          childState.stdout = childState.stdout.slice(newline + 1);
          if (line.startsWith("cperf-client ")) {
            if (childState.row !== null) {
              failChild(`child slot ${slot + 1} printed more than one cperf-client row`);
              return;
            }
            childState.row = line;
            rowArrivals.push(Number(process.hrtime.bigint() - launchStartNs) / 1e6);
            try {
              childState.rowValidated = validateChildRowText(line, {
                proto: options.proto,
                workload: options.workload,
                connections: options.connections,
                maxConnectionsLabel: options.maxConnectionsLabel,
                m: options.m,
                concurrency: quota,
                handshake: options.handshake,
                warmupText,
                measureText,
              }, `child slot ${slot + 1}`);
            } catch (error) {
              failChild(error instanceof Error ? error.message : String(error));
              return;
            }
            childState.settled = true;
            clearTimeout(timer);
            resolve(childState);
            return;
          } else if (line.length > 0) {
            failChild(`child slot ${slot + 1} printed unexpected stdout line: ${line.slice(0, 80)}`);
            return;
          }
          newline = childState.stdout.indexOf("\n");
        }
      });
      proc.stderr.setEncoding("utf8");
      proc.stderr.on("data", (chunk) => {
        if (childState.stderr.length < 65536) {
          childState.stderr += chunk;
        }
      });
      proc.on("error", (error) => {
        failChild(`child slot ${slot + 1} spawn error: ${error.message}`);
      });
      proc.on("exit", (code, signal) => {
        childState.exitCode = code;
        childState.exitSignal = signal;
        if (childState.row === null) {
          failChild(
            `child slot ${slot + 1} exited before printing a cperf-client row (code=${code}, signal=${signal}, stderr=${childState.stderr.trim().slice(0, 300)})`,
          );
        } else if (!childState.settled) {
          // Row was seen but validation returned already; treat as delivered.
        }
      });
    });
    rowPromises.push(rowPromise);
  }

  takeSample();
  sampler.timer = setInterval(takeSample, options.observeIntervalMs);

  try {
    await Promise.all(rowPromises);
  } catch (error) {
    failure = error instanceof Error ? error.message : String(error);
    stopSampler();
    await shutdownChildren();
    for (const child of children) {
      if (child.stderr.trim().length > 0) {
        fs.writeSync(2, `node-cluster-client child slot ${child.slot} stderr: ${child.stderr.trim().slice(0, 500)}\n`);
      }
    }
    fail(failure);
  }

  try {
    if (failure) {
      throw new Error(failure);
    }
    const validated = children.map((child) => child.rowValidated);
    const completedSum = validated.reduce((sum, row) => sum + row.completed, 0);
    const failedSum = validated.reduce((sum, row) => sum + row.failed, 0);
    const busySum = validated.reduce((sum, row) => sum + row.busy, 0);
    const reqSum = validated.reduce((sum, row) => sum + row.reqRate, 0);
    const wallMax = Math.max(...validated.map((row) => row.wallSeconds));
    const weighted = (field) => {
      if (completedSum === 0) {
        return 0;
      }
      const total = validated.reduce((sum, row) => sum + row.row(field) * row.completed, 0);
      return Math.round(total / completedSum);
    };
    const p50 = weighted("p50_ns");
    const p99 = weighted("p99_ns");
    const connectionsSum = validated.reduce((sum, row) => sum + row.connections, 0);
    const concurrencySum = validated.reduce((sum, row) => sum + row.concurrency, 0);

    stopSampler();
    takeSample();
    const totalStats = summarize(sampler.totalSamples);
    const childStats = sampler.perChildSamples.map((samples) => summarize(samples));
    const clientTicksEnd = readProcTicks(process.pid) +
      children.reduce((sum, child) => sum + (child.pid ? readProcTicks(child.pid) : 0), 0);
    const clientTicks = Math.max(0, clientTicksEnd - selfTicksStart);
    const clientCpu = (clientTicks / clkTck).toFixed(3);
    let serverCpu = "none";
    if (options.peerPid !== null) {
      const peerTicksEnd = readProcTicks(options.peerPid);
      const peerTicks = Math.max(0, peerTicksEnd - peerTicksStart);
      serverCpu = (peerTicks / clkTck).toFixed(3);
    }
    const loadAfter = readLoadOne();
    const runtime = cluster ? "multi-process" : "single";
    const aggregateValues = new Map([
      ["round", String(options.round)],
      ["arm", options.arm],
      ["client", "node"],
      ["execution", "anchor"],
      ["protocol", options.proto],
      ["workload", options.workload],
      ["runtime", runtime],
      ["workers", String(options.processes)],
      ["declared_workers", String(options.processes)],
      ["processes", String(options.processes)],
      ["clients", "1"],
      ["connections", String(connectionsSum)],
      ["max_connections", options.maxConnectionsLabel],
      ["m", String(options.m)],
      ["concurrency", String(concurrencySum)],
      ["pending_limit", String(concurrencySum)],
      ["handshake", options.handshake],
      ["warmup_s", warmupText],
      ["measure_s", measureText],
      ["wall_s", wallMax.toFixed(3)],
      ["completed", String(completedSum)],
      ["failed", String(failedSum)],
      ["busy", String(busySum)],
      ["req_s", reqSum.toFixed(3)],
      ["p50_ns", String(p50)],
      ["p99_ns", String(p99)],
      ["p50_agg", "completed_weighted_mean"],
      ["p99_agg", "completed_weighted_mean"],
      ["client_cpu_s", clientCpu],
      ["server_cpu_s", serverCpu],
      ["cpu_construction", "proc-tree"],
      ["load_before", loadBefore],
      ["load_after", loadAfter],
      ["peer_port", String(options.port)],
      ["pinning", options.pinning],
      ["declared_construction", constructionLabel(options.proto, cluster)],
      ["observed_connections_samples", String(totalStats.count)],
      ["observed_connections_min", String(totalStats.min)],
      ["observed_connections_median", String(totalStats.median)],
      ["observed_connections_max", String(totalStats.max)],
      ["observation_source", "node-cluster-client-proc"],
      ["observation_window", "child-run"],
      ["duplex_211", options.workload === "duplex" ? "anchor-unaffected" : "not-applicable"],
      ["backpressure_construction", options.workload === "backpressure" ? "anchor-full-256KiB" : "none"],
      ["source_harness", "node-cluster-client"],
      ["source_row", options.sourceRow],
    ]);
    const aggregateTokens = ["cscale"];
    for (const key of cscaleKeys) {
      aggregateTokens.push(`${key}=${aggregateValues.get(key)}`);
    }
    const lines = [aggregateTokens.join(" ")];
    for (let index = 0; index < validated.length; index++) {
      const child = children[index];
      const row = validated[index];
      const stats = childStats[index];
      const status = row.failed === 0 ? "ok" : "failed";
      const values = new Map([
        ["round", String(options.round)],
        ["arm", options.arm],
        ["slot", String(child.slot)],
        ["pid", String(child.pid)],
        ["status", status],
        ["connections", String(row.connections)],
        ["max_connections", row.maxConnections],
        ["m", String(row.m)],
        ["concurrency", String(row.concurrency)],
        ["handshake", row.handshake],
        ["warmup_s", row.warmupText],
        ["measure_s", row.measureText],
        ["wall_s", row.wallText],
        ["completed", String(row.completed)],
        ["failed", String(row.failed)],
        ["busy", String(row.busy)],
        ["req_s", row.reqText],
        ["p50_ns", String(row.p50)],
        ["p99_ns", String(row.p99)],
        ["observed_connections_samples", String(stats.count)],
        ["observed_connections_min", String(stats.min)],
        ["observed_connections_median", String(stats.median)],
        ["observed_connections_max", String(stats.max)],
        ["start_offset_ms", spawnOffsets[index].toFixed(3)],
      ]);
      const tokens = ["cscale-child"];
      for (const key of childKeys) {
        tokens.push(`${key}=${values.get(key)}`);
      }
      lines.push(tokens.join(" "));
    }
    const output = `${lines.join("\n")}\n`;
    await new Promise((resolve) => {
      process.stdout.write(output, resolve);
    });
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) {
          return;
        }
        done = true;
        resolve();
      };
      process.stdin.once("end", finish);
      process.stdin.once("close", finish);
      process.stdin.once("error", finish);
      process.stdin.resume();
    });
    for (const child of children) {
      try {
        child.process.stdin.end();
      } catch {
        // ignore if already closed
      }
    }
    if (!(await waitChildrenExit(30000))) {
      for (const child of children) {
        if (child.process.exitCode === null) {
          try {
            child.process.kill("SIGTERM");
          } catch {
            // ignore
          }
        }
      }
      await waitChildrenExit(2000);
    }
    stopSampler();
    if (pidfileFd !== null) {
      try {
        fs.closeSync(pidfileFd);
      } catch {
        // ignore
      }
      pidfileFd = null;
    }
    let exitCode = 0;
    for (const child of children) {
      if (child.stderr.trim().length > 0) {
        fs.writeSync(2, `node-cluster-client child slot ${child.slot} stderr: ${child.stderr.trim().slice(0, 500)}\n`);
      }
      if (child.rowValidated.failed > 0 || child.process.exitCode !== 0) {
        exitCode = 1;
      }
    }
    if (exitCode !== 0) {
      fs.writeSync(2, `FAIL node-cluster-client: one or more child processes failed\n`);
    }
    process.exit(exitCode);
  } catch (error) {
    stopSampler();
    await shutdownChildren();
    fail(error instanceof Error ? error.message : String(error));
  }
}

function readLoadOne() {
  try {
    const text = fs.readFileSync("/proc/loadavg", "utf8").trim();
    const first = text.split(/\s+/)[0];
    if (/^[0-9]+([.][0-9]+)?$/.test(first)) {
      return first;
    }
  } catch {
    // fall through
  }
  return "0";
}

main().catch((error) => {
  try {
    fs.writeSync(
      2,
      `FAIL node-cluster-client: ${error instanceof Error ? error.message : String(error)}\n`,
    );
  } catch {
    // ignore
  }
  process.exit(1);
});
