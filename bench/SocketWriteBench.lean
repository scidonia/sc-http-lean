/-
  Socket-write path micro-driver: resolves the socket-write row's loopback-path and
  setup-versus-write decomposition by timing the same write stream to (a) a real draining loopback
  peer and (b) a draining peer on the host's non-loopback interface address at the same response
  payload size.

  Actor: a driver script that starts one external draining peer (the tracked `socket-write-peer.c`
  helper) bound to `127.0.0.1` and, when the host has an up non-loopback IPv4 interface, one bound
  to that interface address; reads the announced port from each; and invokes this executable with
  `--loopback <ipv4>:<port>` and `--nonloopback <ipv4>:<port>`.

  Boundary: this executable's stdout (keyed `socketwrite-meta ...`, `socketwrite row ...` lines),
  its exit status, and the TCP connections it opens through `LeanIn.Runtime.Io.connect` to the
  draining peers.

  Measurement construction: the payload is the exact encoded fixed response frame pair the
  `bench-serving` h2-serve route writes for its fixed 200-byte body (HEADERS block plus the
  END_STREAM DATA frame), built through the public HTTP/2 codec. For each peer path the executable
  opens a fresh connection and measures:

  * `setup_ns` — from just before `Io.connect` until the connection is established (the
    libuv/handshake setup on the path, with the peer already listening);
  * `first_write_ns` — the first `Conn.send` call's own duration;
  * `write_p50`, `write_p99`, `write_min`, `write_max` — per-`Conn.send`-call durations over
    `--iterations` writes;
  * `write_total_ns` — the sum of all write-call durations;
  * `drain_total_ns` — from the first write until the peer has read every octet and sent its one
    completion octet back;
  * `write_share_pct` — `write_total_ns / drain_total_ns` as a percentage.

  A write path whose call durations are a small share of the drain elapsed time queues into the
  kernel socket buffers (the call returns after the copy, the peer drains concurrently); a share
  approaching 100% means the write calls block until the peer drains them. Setup cost is reported
  separately so a loopback or libuv setup charge is not confused with the write path. The
  non-loopback arm runs on the same host over a different interface address (no second host is
  available); the row's peer label states the address it measured.

  Metadata and honesty: `timestamp`, `lean_version`, and `git_head` follow the other bench
  executables' keyed meta convention, and the caveat line is printed unconditionally: these are
  workstation development-loop baselines and canonical figures come from the leased reference
  gcloud instance.
-/
import Http.H2
import Http.H2.Codec
import Http.Server
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error

open Http

namespace SocketWriteBench

/-- The exact byte count of the fixed response body: 200 bytes. -/
def fixedBodySize : Nat := 200

/-- The fixed 200-byte body `bench-serving` serves. -/
def fixedBody : ByteArray :=
  let baseText := "sc-http-lean bench-serving fixed 200-byte response body "
  (baseText ++ String.ofList (List.replicate (fixedBodySize - baseText.length) 'x')).toUTF8

/-- The fixed response status: 200. -/
def fixedStatus : Http.Status := { code := 200 }

/-- The fixed response headers: one exact `Content-Length: 200` field. -/
def fixedResponseHeaders : Array Http.Header :=
  #[Http.Header.ofValid "Content-Length" "200" (by decide)]

/-- Encode the fixed response the h2-serve route writes: the response HEADERS frame with
END_HEADERS plus the END_STREAM DATA frame carrying the 200-byte body. -/
def fixedResponseBytes : IO ByteArray := do
  let block := Http.H2.Server.encodeResponseHead fixedStatus fixedResponseHeaders
  let headerFrame : Http.H2.Codec.Frame :=
    { frameType := .headers
      flags := Http.H2.Codec.Flags.endHeaders
      streamId := 1
      payload := block }
  let dataFrame : Http.H2.Codec.Frame :=
    { frameType := .data
      flags := Http.H2.Codec.Flags.endStream
      streamId := 1
      payload := fixedBody }
  let mut bytes := ByteArray.empty
  for frame in #[headerFrame, dataFrame] do
    match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
    | .ok encoded => bytes := bytes ++ encoded
    | .error error =>
        throw (IO.userError
          s!"socket-write: fixed response frame encode refused: {reprStr error}")
  if bytes.isEmpty then
    throw (IO.userError "socket-write: fixed response encoded to zero octets")
  pure bytes

/-- One peer endpoint given as `ipv4:port`. -/
structure Endpoint where
  label : String
  address : Std.Net.SocketAddress
  host : String
  port : Nat

/-- Parse a dotted-quad IPv4 address into four octets. -/
def parseIPv4 (text : String) : Option (UInt8 × UInt8 × UInt8 × UInt8) := do
  match text.splitOn "." with
  | [a, b, c, d] =>
      match a.toNat?, b.toNat?, c.toNat?, d.toNat? with
      | some an, some bn, some cn, some dn =>
          if an ≤ 255 && bn ≤ 255 && cn ≤ 255 && dn ≤ 255 then
            pure (an.toUInt8, bn.toUInt8, cn.toUInt8, dn.toUInt8)
          else none
      | _, _, _, _ => none
  | _ => none

/-- Parse `<label>=<ipv4>:<port>` into an endpoint. -/
def parseEndpoint (label spec : String) : IO Endpoint := do
  match spec.splitOn ":" with
  | [host, portText] =>
      match parseIPv4 host, portText.toNat? with
      | some (a, b, c, d), some port =>
          if port > 65535 then
            throw (IO.userError s!"{label}: port {port} is out of range")
          else
            pure
              { label := label
                address := .v4 ⟨⟨#v[a, b, c, d]⟩, port.toUInt16⟩
                host := host
                port := port }
      | _, _ =>
          throw (IO.userError s!"{label}: expects <ipv4>:<port>, got {reprStr spec}")
  | _ => throw (IO.userError s!"{label}: expects <ipv4>:<port>, got {reprStr spec}")

/-- Parsed command-line options. -/
structure Options where
  iterations : Nat := 2000
  loopback? : Option String := none
  nonloopback? : Option String := none

def usage : String :=
  "usage: bench-socket-write --iterations <n> --loopback <ipv4>:<port> [--nonloopback <ipv4>:<port>]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none =>
      throw (IO.userError s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (options : Options) : IO Options := do
  match args with
  | [] => pure options
  | "--iterations" :: value :: rest => do
      let iterations ← parseNatural "--iterations" value
      if iterations == 0 then
        throw (IO.userError "--iterations must be positive")
      parseArgsAux rest { options with iterations := iterations }
  | "--loopback" :: value :: rest =>
      parseArgsAux rest { options with loopback? := some value }
  | "--nonloopback" :: value :: rest =>
      parseArgsAux rest { options with nonloopback? := some value }
  | "-h" :: _ => throw (IO.userError usage)
  | "--help" :: _ => throw (IO.userError usage)
  | arg :: _ => throw (IO.userError s!"unknown argument {arg}\n{usage}")

def parseArgs (args : List String) : IO Options :=
  parseArgsAux args {}

/-! ## Measurement -/

structure Measurement where
  setupNs : Nat
  firstWriteNs : Nat
  writeDurations : Array Nat
  writeTotalNs : Nat
  drainTotalNs : Nat

/-- Lift one IO action into the failing async computation. -/
private def eio {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α := monadLift act

/-- Measure one peer path inside a fresh carrier loop: connect setup, then `iterations` writes of
the fixed response bytes to the draining peer, then write shutdown and wait for the peer's one
octet completion ack; the drain elapsed time runs from the first write to that ack. -/
def measurePeer (iterations : Nat) (payload : ByteArray) (endpoint : Endpoint) :
    IO Measurement := do
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let program : LeanIn.Task.EAsync IO.Error Measurement := do
      let hooks ← eio LeanIn.Runtime.Hooks.new
      let setupStart ← eio IO.monoNanosNow
      let client ← LeanIn.Runtime.Io.connect endpoint.address 10000
      let setupEnd ← eio IO.monoNanosNow
      let firstWriteStart ← eio IO.monoNanosNow
      let mut writeDurations : Array Nat := #[]
      let mut writeTotal := 0
      let mut firstWrite := 0
      for index in [0:iterations] do
        let writeStart ← eio IO.monoNanosNow
        LeanIn.Runtime.Conn.send client hooks payload
        let writeEnd ← eio IO.monoNanosNow
        let duration := writeEnd - writeStart
        if index == 0 then firstWrite := duration
        writeDurations := writeDurations.push duration
        writeTotal := writeTotal + duration
      LeanIn.Runtime.Conn.shutdown client hooks
      let ack ← LeanIn.Runtime.Conn.recv client hooks 1
      let drainEnd ← eio IO.monoNanosNow
      let acked := match ack with
        | some bytes => bytes.size == 1
        | none => false
      if !acked then
        throw (IO.userError
          s!"socket-write {endpoint.label}: the draining peer did not return its completion octet")
      eio (LeanIn.Runtime.Io.close client)
      pure
        { setupNs := setupEnd - setupStart
          firstWriteNs := firstWrite
          writeDurations := writeDurations
          writeTotalNs := writeTotal
          drainTotalNs := drainEnd - firstWriteStart }
    let outcome : Except IO.Error Measurement ←
      try
        LeanIn.Runtime.runOn lp executor program
      catch error => pure (.error error)
    executor.stop
    match outcome with
    | .ok result => pure result
    | .error error =>
        throw (IO.userError s!"socket-write {endpoint.label}: {error}")

/-! ## Formatting -/

private def padLeft3 (n : Nat) : String :=
  let text := toString n
  if text.length >= 3 then text
  else if text.length == 2 then "0" ++ text
  else if text.length == 1 then "00" ++ text
  else text

private def padLeft2 (n : Nat) : String :=
  let text := toString n
  if text.length >= 2 then text else "0" ++ text

def formatLatencyNanos (nanos : Nat) : String :=
  if nanos < 1000 then
    s!"{nanos}ns"
  else if nanos < 1_000_000 then
    s!"{nanos / 1000}.{padLeft3 (nanos % 1000)}us"
  else if nanos < 1_000_000_000 then
    let millis := nanos / 1_000_000
    let fraction := (nanos % 1_000_000) / 1000
    s!"{millis}.{padLeft3 fraction}ms"
  else
    let seconds := nanos / 1_000_000_000
    let fraction := (nanos % 1_000_000_000) / 1_000_000
    s!"{seconds}.{padLeft3 fraction}s"

def formatPercent (numerator denominator : Nat) : String :=
  if denominator == 0 then
    "0.00"
  else
    let scaled := (numerator * 10_000) / denominator
    s!"{scaled / 100}.{padLeft2 (scaled % 100)}"

def percentile (sorted : Array Nat) (percent : Nat) : Nat :=
  if sorted.isEmpty then
    0
  else
    let n := sorted.size
    let rank := (percent * n + 99) / 100
    let index := if rank == 0 then 0 else rank - 1
    sorted[index.min (n - 1)]!

def runMetaCommand (label cmd : String) (args : Array String) : IO String := do
  let stdout ← IO.Process.output { cmd := cmd, args := args }
  if stdout.exitCode != 0 then
    throw (IO.userError
      s!"{label}: command {cmd} exited {stdout.exitCode}: {stdout.stderr}")
  match stdout.stdout.splitOn "\n" with
  | line :: _ =>
      if line.isEmpty then
        throw (IO.userError s!"{label}: command {cmd} printed no output")
      pure line
  | [] => throw (IO.userError s!"{label}: command {cmd} printed no output")

def run (options : Options) : IO UInt32 := do
  let payload ← fixedResponseBytes
  match options.loopback? with
  | none => throw (IO.userError s!"--loopback is required\n{usage}")
  | some loopbackSpec =>
      let loopback ← parseEndpoint "loopback" loopbackSpec
      let mut endpoints : List Endpoint := [loopback]
      match options.nonloopback? with
      | some nonloopbackSpec =>
          let nonloopback ← parseEndpoint "nonloopback" nonloopbackSpec
          endpoints := endpoints ++ [nonloopback]
      | none => pure ()
      let timestamp ← runMetaCommand "timestamp" "date" #["-u", "+%Y-%m-%dT%H:%M:%SZ"]
      let leanVersion ← runMetaCommand "lean_version" "lean" #["--version"]
      let gitHead ← runMetaCommand "git_head" "git" #["rev-parse", "--short", "HEAD"]
      IO.println s!"socketwrite-meta timestamp={timestamp}"
      IO.println s!"socketwrite-meta lean_version={leanVersion}"
      IO.println s!"socketwrite-meta git_head={gitHead}"
      IO.println s!"socketwrite-meta iterations={options.iterations}"
      IO.println s!"socketwrite-meta payload=<encoded-fixed-response-frames> bytes={payload.size}"
      IO.println "socketwrite-meta peers=loopback peer on 127.0.0.1; nonloopback peer on the host's non-loopback interface address (same host, different path)"
      IO.println "socketwrite-meta caveat=these are workstation development-loop baselines; canonical figures come from the leased reference gcloud instance"
      (← IO.getStdout).flush
      for endpoint in endpoints do
        let measurement ← measurePeer options.iterations payload endpoint
        let sorted := (measurement.writeDurations.toList.mergeSort (· ≤ ·)).toArray
        let p50 := percentile sorted 50
        let p99 := percentile sorted 99
        let minNs := sorted[0]!
        let maxNs := sorted[sorted.size - 1]!
        IO.println s!"socketwrite row peer={endpoint.label} addr={endpoint.host}:{endpoint.port} size={payload.size} iterations={options.iterations} setup_ns={measurement.setupNs} first_write_ns={measurement.firstWriteNs} write_p50={formatLatencyNanos p50} write_p99={formatLatencyNanos p99} write_min_ns={minNs} write_max_ns={maxNs} write_total_ns={measurement.writeTotalNs} drain_total_ns={measurement.drainTotalNs} write_share_pct={formatPercent measurement.writeTotalNs measurement.drainTotalNs}"
        (← IO.getStdout).flush
      pure 0

end SocketWriteBench

open SocketWriteBench

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← run options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-socket-write: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)
