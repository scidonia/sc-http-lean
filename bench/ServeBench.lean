/-
  The serving-route server executable: one process per serving arm.

  Actor: a benchmark driver that starts this executable, reads the announced port, drives requests
  with an HTTP client, and closes the process's standard input to end the run.

  Boundary: the executable's stdout (`PORT <n>` and its `serve-server ...` metadata row), its exit
  status, and the loopback listener it
  binds through one public `http-server-leanin` route.

  Modes use a five-axis vocabulary: topology (`single` or `carrier-group`), connection placement
  (`pinned` or `queued`), handler contract (`streaming` or `buffered`), protocol (`h1` or `h2`),
  and worker/accept count `n` (`carrier-group`: `n` workers = `n` carriers = `n` acceptors, one
  acceptor per carrier/worker sharing the group-bound listener/port; `single`: one acceptor and
  either one worker with worker 0 named or, for `serveH1SingleQueuedBuffered`, one dedicated
  acceptor on the caller-owned loop plus `n` queued pool workers).
  `h1-carrier-group-pinned-streaming` drives
  `HttpServerLeanin.serveH1CarrierGroupPinnedStreaming` on one carrier
  (carrier-group / pinned / streaming / h1), `h1-single-pinned-buffered` drives
  `serveH1SinglePinnedBuffered` on the caller-owned loop with a `ServerContext` (single / pinned /
  buffered / h1; one acceptor and one worker, the acceptor is worker 0),
  `h1-carrier-group-queued-buffered` drives `serveH1CarrierGroupQueuedBuffered` on N carriers
  (`N = 1` by default, `--workers` overrides it; carrier-group / queued / buffered / h1, with each
  accepted connection body queued on the shared work pool and `N` workers = `N` carriers = `N`
  acceptors), `h1-carrier-group-pinned-buffered` drives `serveH1CarrierGroupPinnedBuffered` on N
  carriers (`N = 1` by default, `--workers` overrides it; carrier-group / pinned / buffered / h1,
  with each accepted connection body pinned to its accepting carrier's loop and `N` workers = `N`
  carriers = `N` acceptors), `h1-single-pinned-streaming` drives
  `serveH1SinglePinnedStreaming` on the caller-owned loop with one acceptor on that loop and
  worker 0 on that loop, and each accepted connection body pinned to worker 0's owner lane
  (single / pinned / streaming / h1; one acceptor and one worker, the acceptor is worker 0),
  `h1-single-queued-buffered` drives `serveH1SingleQueuedBuffered` on the caller-owned loop with
  one dedicated acceptor and `N` queued pool workers on the caller's executor (`N = 1` by default,
  `--workers` overrides it; single / queued / buffered / h1, with each accepted connection body
  queued on the pool's shared work pool and the dedicated acceptor not one of the `N` workers),
  `h1-carrier-group-pinned-dispatch-inline-1` and
  `h1-carrier-group-pinned-dispatch-inline-4` drive `serveH1CarrierGroupPinnedDispatch`'s inline
  selection on one and N carriers (carrier-group / pinned / streaming / h1; `N = 4` by default,
  `--workers` overrides it), `h1-carrier-group-pinned-dispatch-mailbox` drives
  `serveH1CarrierGroupPinnedDispatch`'s mailbox selection on one carrier through a
  `RequestMailbox` whose defaults are one mailbox of capacity 64 (carrier-group / pinned /
  buffered / h1), `h2-carrier-group-pinned-streaming` drives the h2c
  `serveH2CarrierGroupPinnedStreaming` route with its default mailbox dispatch on N carriers
  (carrier-group / pinned / streaming / h2, stream work queued on the shared work pool; `N = 1`
  by default, `--workers` overrides it), `h2-carrier-group-pinned-streaming-dispatch-inline`
  drives `serveH2CarrierGroupPinnedStreaming`'s inline dispatch selection on N carriers
  (carrier-group / pinned / streaming / h2; `N = 1` by default, `--workers` overrides it),
  `h2-carrier-group-pinned-streaming-inline` drives the h2c
  `serveH2CarrierGroupPinnedStreamingInline` route (carrier-group / pinned / streaming / h2 with
  fixed inline dispatch, `N = 1` by default, `--workers` overrides it), and
  `h1-carrier-group-pinned-streaming-upgrade` drives `serveH1CarrierGroupPinnedStreamingUpgrade`
  on one pinned carrier with an RFC 6455 handshake and an echo continuation over the upgrade
  channel. Legacy mode tokens (`h1-serve`, `h1-shared`, `h1-shared-group`, `h1-pinned-buffered`,
  `h1-single-pinned`, `h1-single-queued`, `h1-dispatched-1`, `h1-dispatched-n`,
  `h1-dispatched-mailbox`, `h2-serve`, `h2-inline`, `h2-shared`, `ws-serve`) are accepted as
  deprecated input aliases and map to the same modes; emitted `mode=` labels are canonical.
  Every HTTP mode binds `127.0.0.1` on an ephemeral port,
  announces `PORT <n>` and its `serve-server mode=<mode> runtime=leanin workers=<n>
  declared_workers=<n>` metadata row on stdout before serving, and answers every request with
  status 200, a fixed
  200-byte body, an explicit `Content-Length` naming that body, and the route's keep-alive reuse
  policy. `h1-carrier-group-pinned-streaming-upgrade` answers a validated upgrade with
  `101 Switching Protocols` and echoes client data frames over the upgraded connection.
  `h2-carrier-group-pinned-streaming-dispatch-inline` and
  `h2-carrier-group-pinned-streaming-inline` opt into the bounded inline response prefetch fast
  path (`inlineResponsePrefetch := true`) and measure that opt-in path, while
  `h2-carrier-group-pinned-streaming`'s mailbox dispatch stays on the unchanged streaming response
  machine and default routes remain streaming unless they opt in.
  `serveH1CarrierGroupQueuedBuffered` is the carrier-group / queued-placement / buffered / h1
  route, `serveH1CarrierGroupPinnedBuffered` is the carrier-group / pinned-placement / buffered /
  h1 route, and `serveH1SingleQueuedBuffered` is the single / queued-placement / buffered / h1
  route with one dedicated acceptor on the caller-owned loop plus `n` queued pool workers.
  `serveH1SinglePinnedStreaming` is the single / pinned-placement / streaming / h1 route with one
  acceptor on the caller-owned loop and worker 0 on that loop.
  `h1-carrier-group-queued-buffered`, `h1-carrier-group-pinned-buffered`,
  `h1-single-pinned-streaming`, `h1-single-queued-buffered`, and
  `h2-carrier-group-pinned-streaming-inline` install the
  optional accepted-connection observer and, after the route returns and carrier snapshots are
  printed and before executor stop, emit sorted `serve-connection` rows plus a
  `serve-connection-total` row; other modes emit none.


  Termination: the process serves until its standard input reaches EOF. A monitor thread reading
  stdin calls `LeanIn.Runtime.Io.stop` on EOF, which aborts the route's parked accept; the route
  then returns through its normal result path (its own carrier/pool teardown on return, then the
  registered executor stop) and the process exits 0. `--count <n>` maps to the routes' `count?`
  so a run can bound accepts without a client and without the stdin monitor. SIGTERM and SIGINT
  keep their default dispositions as the backstop.
-/
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace ServeBench

/-! ## The fixed response -/

/-- The exact byte count of the fixed response body: 200 bytes. -/
def fixedBodySize : Nat := 200

/-- The fixed 200-byte body every mode serves, constructed from a prefix padded to the exact length. -/
def fixedBody : ByteArray :=
  let baseText := "sc-http-lean bench-serving fixed 200-byte response body "
  (baseText ++ String.ofList (List.replicate (fixedBodySize - baseText.length) 'x')).toUTF8

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response and
concurrent requests each pull the same bytes. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- Build the one response every route returns: status 200, the fixed 200-byte body with its exact
declared length as `Content-Length`, and no connection-specific header so the route's keep-alive
reuse policy leaves ordinary HTTP/1.1 connections reusable. -/
def makeResponse : IO Http.Server.Response := do
  if fixedBody.size != fixedBodySize then
    throw (IO.userError
      s!"the fixed body is {fixedBody.size} bytes, expected {fixedBodySize}")
  let contentLength ←
    match Http.Header.of? "Content-Length" (toString fixedBody.size) with
    | .ok header => pure header
    | .error error =>
      throw (IO.userError
        s!"the fixed Content-Length header is invalid: {reprStr error}")
  pure
    { status := { code := 200 }
      headers := #[contentLength]
      body := some
        { length := some fixedBody.size
          openReader := onePieceReader fixedBody } }

/-- The caller's handler context: the prebuilt response each handler returns, ignoring the
request. -/
structure HandlerContext where
  response : Http.Server.Response

/-! ## Handlers -/

/-- The pinned-route handler: ignores the request and answers the fixed response. -/
def pinnedHandler : PinnedStreamingHandler HandlerContext :=
  fun context _request => pure context.response

/-- The dispatched-route inline handler: ignores the request and answers the fixed response. -/
def dispatchHandler : DispatchHandler HandlerContext :=
  fun context _request => pure context.response

/-- The dispatched-route mailbox handler: ignores the buffered request and answers the fixed
response. -/
def mailboxHandler : MailboxHandler HandlerContext :=
  fun context _request => pure context.response

/-- Report one mailbox handler failure as a single stderr line. -/
def mailboxFailureLine (error : IO.Error) : IO Unit :=
  IO.eprintln s!"bench-serving mailbox handler failure: {error}"

/-- The HTTP/2 route handler: ignores the request and answers the fixed response. -/
def h2Handler : H2StreamingHandler HandlerContext :=
  fun context _request => pure context.response

/-- The caller-owned `serveH1SinglePinnedBuffered` handler: the route supplies its
`ServerContext` as the handler context; the response is fixed, so the context is ignored. -/
def sharedHandler (response : Http.Server.Response) :
    BufferedHandler (ServerContext 256) :=
  fun _context _request => pure response

/-- The group-route `serveH1CarrierGroupQueuedBuffered` handler: ignores its caller-provided
context and request and answers the fixed response. -/
def sharedGroupHandler : BufferedHandler HandlerContext :=
  fun context _request => pure context.response

/-- Report one HTTP/2 failure as a single stderr line and return; connection disconnects are
normal noise on this benchmark route. -/
def h2FailureLine : H2Failure → IO Unit
  | .stream streamId detail =>
      IO.eprintln s!"bench-serving h2 stream {streamId} failure: {detail}"
  | .connection detail =>
      IO.eprintln s!"bench-serving h2 connection failure: {detail}"

/-! ## WebSocket upgrade handler and echo continuation -/

/-- Build the `101 Switching Protocols` fields from a validated server handshake: `Upgrade:
websocket`, `Connection: Upgrade`, `Sec-WebSocket-Accept`, and the selected subprotocol when the
server chose one. No body and no `Content-Length` or `Transfer-Encoding` field is included. -/
private def wsHandshakeHeaders
    (handshake : Http.WebSocket.Handshake.ServerHandshake) :
    Except String (Array Http.Header) := do
  let mut fields : Array (String × String) :=
    #[("Upgrade", "websocket"),
      ("Connection", "Upgrade"),
      ("Sec-WebSocket-Accept", handshake.acceptValue)]
  match handshake.selectedProtocol with
  | some protocol => fields := fields.push ("Sec-WebSocket-Protocol", protocol)
  | none => pure ()
  let mut headers : Array Http.Header := #[]
  for (name, value) in fields do
    match Http.Header.of? name value with
    | .ok header => headers := headers.push header
    | .error error =>
        throw s!"the 101 response field {name} is invalid: {reprStr error}"
  pure headers

/-- Write one server frame on the upgrade channel, reporting an encode refusal as a named failure. -/
private def wsSendServerFrame (channel : UpgradeChannel 256) (frame : Http.WebSocket.Frame) :
    LeanIn.Runtime.Pinned Unit := do
  match Http.WebSocket.encodeServer frame with
  | .error error =>
      throw (.userError s!"bench-serving h1-carrier-group-pinned-streaming-upgrade: frame encode refused: {reprStr error}")
  | .ok bytes => UpgradeChannel.send channel bytes

/-- Echo loop over the upgrade channel: decode client frames from the accumulated buffer,
buffering partial frames across channel reads, echoing data frames with the same FIN and opcode,
answering a ping with its pong payload, answering a close with a close frame and returning, and
ignoring pong frames. -/
private partial def wsEchoLoop (channel : UpgradeChannel 256) (buffer : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match Http.WebSocket.decodeClient buffer with
  | .error error =>
      throw (.userError s!"bench-serving h1-carrier-group-pinned-streaming-upgrade: client frame refused: {reprStr error}")
  | .ok .incomplete =>
      match ← UpgradeChannel.recv channel 65536 with
      | some bytes => wsEchoLoop channel (buffer ++ bytes)
      | none => pure ()
  | .ok (.complete frame rest) =>
      match frame.opcode with
      | .ping =>
          wsSendServerFrame channel
            { fin := true, opcode := .pong, payload := frame.payload }
          wsEchoLoop channel rest
      | .pong =>
          wsEchoLoop channel rest
      | .close =>
          let closeFrame : Http.WebSocket.Frame :=
            match Http.WebSocket.encodeServer
                { fin := true, opcode := .close, payload := frame.payload } with
            | .ok _ => { fin := true, opcode := .close, payload := frame.payload }
            | .error _ => { fin := true, opcode := .close, payload := ByteArray.empty }
          wsSendServerFrame channel closeFrame
      | .text | .binary | .continuation =>
          wsSendServerFrame channel
            { fin := frame.fin, opcode := frame.opcode, payload := frame.payload }
          wsEchoLoop channel rest

/-- The pinned handover continuation: start from the bytes already read past the request head
and run the echo loop on the upgrade channel. -/
private def wsEchoContinuation (afterHead : ByteArray) (channel : UpgradeChannel 256) :
    LeanIn.Runtime.Pinned Unit :=
  wsEchoLoop channel afterHead

/-- The upgrade route handler: validate the RFC 6455 handshake request, answer with the computed
`101` fields and no body, and hand over to the pinned echo continuation. -/
def wsUpgradeHandler : PinnedStreamingUpgradeHandler HandlerContext (UpgradeChannel 256) :=
  fun _context request => do
    match Http.WebSocket.Handshake.validateServerRequest request.head with
    | .error error =>
        throw (.userError
          s!"bench-serving h1-carrier-group-pinned-streaming-upgrade: handshake request refused: {reprStr error}")
    | .ok handshake =>
        match wsHandshakeHeaders handshake with
        | .error message =>
            throw (.userError
              s!"bench-serving h1-carrier-group-pinned-streaming-upgrade: {message}")
        | .ok headers =>
            pure (.handover
              { response :=
                  { status := { code := 101 }, headers := headers, body := none }
                continuation := wsEchoContinuation })

/-! ## Command line -/

/-- The serving arm selected by `--mode`. -/
inductive Mode where
  | h1Serve
  | h1Shared
  | h1SharedGroup
  | h1PinnedBuffered
  | h1SinglePinned
  | h1SingleQueued
  | h1Dispatched1
  | h1DispatchedN
  | h1DispatchedMailbox
  | h2Serve
  | h2Inline
  | h2Shared
  | wsServe
deriving BEq, Repr

def Mode.name : Mode → String
  | .h1Serve => "h1-carrier-group-pinned-streaming"
  | .h1Shared => "h1-single-pinned-buffered"
  | .h1SharedGroup => "h1-carrier-group-queued-buffered"
  | .h1PinnedBuffered => "h1-carrier-group-pinned-buffered"
  | .h1SinglePinned => "h1-single-pinned-streaming"
  | .h1SingleQueued => "h1-single-queued-buffered"
  | .h1Dispatched1 => "h1-carrier-group-pinned-dispatch-inline-1"
  | .h1DispatchedN => "h1-carrier-group-pinned-dispatch-inline-4"
  | .h1DispatchedMailbox => "h1-carrier-group-pinned-dispatch-mailbox"
  | .h2Serve => "h2-carrier-group-pinned-streaming"
  | .h2Inline => "h2-carrier-group-pinned-streaming-dispatch-inline"
  | .h2Shared => "h2-carrier-group-pinned-streaming-inline"
  | .wsServe => "h1-carrier-group-pinned-streaming-upgrade"

def parseMode? : String → Option Mode
  | "h1-carrier-group-pinned-streaming" | "h1-serve" => some .h1Serve
  | "h1-single-pinned-buffered" | "h1-shared" => some .h1Shared
  | "h1-carrier-group-queued-buffered" | "h1-shared-group" => some .h1SharedGroup
  | "h1-carrier-group-pinned-buffered" | "h1-pinned-buffered" => some .h1PinnedBuffered
  | "h1-single-pinned-streaming" | "h1-single-pinned" => some .h1SinglePinned
  | "h1-single-queued-buffered" | "h1-single-queued" => some .h1SingleQueued
  | "h1-carrier-group-pinned-dispatch-inline-1" | "h1-dispatched-1" => some .h1Dispatched1
  | "h1-carrier-group-pinned-dispatch-inline-4" | "h1-dispatched-n" => some .h1DispatchedN
  | "h1-carrier-group-pinned-dispatch-mailbox" | "h1-dispatched-mailbox" =>
      some .h1DispatchedMailbox
  | "h2-carrier-group-pinned-streaming" | "h2-serve" => some .h2Serve
  | "h2-carrier-group-pinned-streaming-dispatch-inline" | "h2-inline" => some .h2Inline
  | "h2-carrier-group-pinned-streaming-inline" | "h2-shared" => some .h2Shared
  | "h1-carrier-group-pinned-streaming-upgrade" | "ws-serve" => some .wsServe
  | _ => none

/-- The default carrier count of the `h1-carrier-group-pinned-dispatch-inline-4` arm. -/
def defaultDispatchedWorkers : Nat := 4

/-- The default carrier count of the `h2-carrier-group-pinned-streaming` arm. -/
def defaultH2Workers : Nat := 1

/-- The parsed command-line options: the required mode, the optional carrier count (defaulting per
mode), and the optional accept bound mapping to the routes' `count?`. -/
structure Options where
  mode : Mode
  workers : Option Nat := none
  count? : Option Nat := none
  metered : Bool := false

/-- The carrier count for a mode whose default is `default`: `--workers` when given, otherwise
`default`. -/
def Options.workersOrDefault (options : Options) (default : Nat) : Nat :=
  options.workers.getD default

def usage : String :=
  "usage: bench-serving --mode <h1-carrier-group-pinned-streaming|h1-single-pinned-buffered|h1-carrier-group-queued-buffered|h1-carrier-group-pinned-buffered|h1-single-pinned-streaming|h1-single-queued-buffered|h1-carrier-group-pinned-dispatch-inline-1|h1-carrier-group-pinned-dispatch-inline-4|h1-carrier-group-pinned-dispatch-mailbox|h2-carrier-group-pinned-streaming|h2-carrier-group-pinned-streaming-dispatch-inline|h2-carrier-group-pinned-streaming-inline|h1-carrier-group-pinned-streaming-upgrade> [--workers N] [--count N] [--metered]"

private def parseNatural (flag value : String) : IO Nat := do
  match value.toNat? with
  | some n => pure n
  | none =>
      throw (IO.userError
        s!"{flag} expects a natural number, got {reprStr value}")

private def parseArgsAux (args : List String) (mode? : Option Mode) (workers : Option Nat)
    (count? : Option Nat) (metered : Bool) : IO Options := do
  match args with
  | [] =>
      match mode? with
      | some mode =>
          pure { mode := mode, workers := workers, count? := count?, metered := metered }
      | none =>
          throw (IO.userError s!"--mode is required\n{usage}")
  | "--mode" :: value :: rest => do
      match parseMode? value with
      | some mode => parseArgsAux rest (some mode) workers count? metered
      | none =>
          throw (IO.userError
            s!"unknown mode {reprStr value}\n{usage}")
  | "--workers" :: value :: rest => do
      let n ← parseNatural "--workers" value
      parseArgsAux rest mode? (some n) count? metered
  | "--count" :: value :: rest => do
      let n ← parseNatural "--count" value
      parseArgsAux rest mode? workers (some n) metered
  | "--metered" :: rest =>
      parseArgsAux rest mode? workers count? true
  | arg :: _ =>
      throw (IO.userError
        s!"missing value or unexpected argument {reprStr arg}\n{usage}")

def parseArgs (args : List String) : IO Options :=
  parseArgsAux args none none none false

/-! ## Shutdown on stdin EOF -/

/-- Why the process is shutting down. -/
inductive StopCause where
  | none
  | stdinEof
  | monitorFailed (error : IO.Error)

/-- The process-wide shutdown state: the recorded cause, the executor teardown action (registered
by the active route), whether that teardown already ran, whether it must run before
`LeanIn.Runtime.Io.stop`, whether `Io.stop` already ran, and the monitor task handle. -/
structure Shutdown where
  cause : IO.Ref StopCause
  executorStop : IO.Ref (Option (IO Unit))
  executorStopped : IO.Ref Bool
  stopExecutorFirst : IO.Ref Bool
  ioStopped : IO.Ref Bool
  monitor : IO.Ref (Option (_root_.Task (Except IO.Error Unit)))

def Shutdown.new : IO Shutdown := do
  pure
    { cause := ← IO.mkRef .none
      executorStop := ← IO.mkRef none
      executorStopped := ← IO.mkRef false
      stopExecutorFirst := ← IO.mkRef false
      ioStopped := ← IO.mkRef false
      monitor := ← IO.mkRef none }

/-- Register the active route's executor teardown action. `stopExecutorFirst` selects whether the
stdin-EOF monitor must run it before `LeanIn.Runtime.Io.stop`: the pinned group routes settle a
parked accept through the executor's owner push, which is admitted from a foreign thread only once
the executor is stopping, while `serveH1SinglePinnedBuffered` runs on the caller-owned loop whose
parked accept settles through the shared route. -/
def Shutdown.registerExecutor (shutdown : Shutdown) (stop : IO Unit) (stopExecutorFirst : Bool) :
    IO Unit := do
  shutdown.executorStop.set (some stop)
  shutdown.stopExecutorFirst.set stopExecutorFirst

/-- Stop the registered executor once, whichever thread asks first. -/
def Shutdown.stopExecutorOnce (shutdown : Shutdown) : IO Unit := do
  let already ← shutdown.executorStopped.modifyGet fun stopped => (stopped, true)
  unless already do
    match ← shutdown.executorStop.get with
    | some stop => stop
    | none => pure ()

/-- Stop the runtime's registered carrier loops and default loop once, whichever thread asks
first. -/
def Shutdown.stopRuntimeOnce (shutdown : Shutdown) : IO Unit := do
  let already ← shutdown.ioStopped.modifyGet fun stopped => (stopped, true)
  unless already do
    LeanIn.Runtime.Io.stop

/-- Read stdin to EOF, record the cause, and stop the runtime so the route's parked accept
aborts and the route returns through its normal result path. -/
private def stdinEofMonitor (shutdown : Shutdown) : IO Unit := do
  let stdin ← IO.getStdin
  try
    let mut reading := true
    while reading do
      let chunk ← stdin.read 4096
      if chunk.isEmpty then
        reading := false
    shutdown.cause.set .stdinEof
  catch error =>
    shutdown.cause.set (.monitorFailed error)
    IO.eprintln s!"bench-serving: stdin monitor failed: {error}"
  if ← shutdown.stopExecutorFirst.get then
    shutdown.stopExecutorOnce
  shutdown.stopRuntimeOnce

/-- The `announce` callback every route takes: print the bound ephemeral port and the mode's
server metadata line (`serve-server mode=<mode> runtime=leanin workers=<actual>
declared_workers=<actual|requested>`) on stdout and flush both before serving starts, and on the
first announcement start the stdin-EOF monitor when the run is not bounded by `--count`.
`workers` is the executor/route worker count the mode actually uses, and `declared_workers` is
the `--workers` value when one was given, otherwise `workers`. -/
def announcePort (options : Options) (workers : Nat) (shutdown : Shutdown) (watchStdin : Bool)
    (address : Std.Net.SocketAddress) (_route : LeanIn.Runtime.ListenerRoute) : IO Unit := do
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  let declared := options.workers.getD workers
  IO.println s!"PORT {port}"
  IO.println s!"serve-server mode={options.mode.name} runtime=leanin workers={workers} declared_workers={declared}"
  (← IO.getStdout).flush
  if watchStdin then do
    let task ← IO.asTask (stdinEofMonitor shutdown) _root_.Task.Priority.dedicated
    shutdown.monitor.set (some task)

/-- Wait for the stdin monitor to finish after a stdin-EOF shutdown so its `Io.stop` drain
completes before the process exits. -/
def Shutdown.awaitMonitor (shutdown : Shutdown) : IO Unit := do
  match ← shutdown.cause.get with
  | .none => pure ()
  | _ =>
      match ← shutdown.monitor.get with
      | none => pure ()
      | some task =>
          match ← IO.wait task with
          | .ok () => pure ()
          | .error error =>
              IO.eprintln s!"bench-serving: stdin monitor task failed: {error}"

/-- Print one carrier snapshot row per worker, in worker order, read from the active route's
executor after the route returns and before executor stop. Each field is an independent
approximate read; no value is part of the route's measurement. -/
def printCarrierSnapshots {cap : Nat} (mode : Mode) (metered : Bool)
    (executor : LeanIn.Sched.Executor LeanIn.Task.Item cap) : IO Unit := do
  let snapshots ← LeanIn.Sched.Executor.carrierSnapshots executor
  let mut index := 0
  for snapshot in snapshots do
    IO.println s!"serve-carrier mode={mode.name} carrier={index} worker_index={snapshot.workerIndex} park_count={snapshot.parkCount} unpark_count={snapshot.unparkCount} queue_depth={snapshot.queueDepth} pinned_depth={snapshot.pinnedDepth} metered={metered} cadence=after-route-return-before-executor-stop"
    index := index + 1

/-- Accepted-connection observation for modes that install the optional `onAccepted?` callback:
a mutex-guarded list with one entry per accepted connection, keyed by the runtime's accepting
loop identity (`none` when the route reports none). -/
structure ConnectionCounts where
  accepted : Std.Mutex (List (Option Nat))

def ConnectionCounts.new : IO ConnectionCounts := do
  pure { accepted := ← Std.Mutex.new ([] : List (Option Nat)) }

/-- Record one accepted connection's observing-loop value. -/
def ConnectionCounts.observe (counts : ConnectionCounts) (loopId? : Option Nat) : IO Unit := do
  counts.accepted.atomically do
    let current ← get
    set (loopId? :: current)

private def optionNatLt (a b : Option Nat) : Bool :=
  match a, b with
  | none, none => false
  | none, some _ => true
  | some _, none => false
  | some x, some y => x < y

private def insertLoopId (key : Option Nat) : List (Option Nat) → List (Option Nat)
  | [] => [key]
  | head :: tail =>
      if key == head then head :: tail
      else if optionNatLt key head then key :: head :: tail
      else head :: insertLoopId key tail

private def loopIdText : Option Nat → String
  | some id => toString id
  | none => "none"

/-- Print one sorted `serve-connection` row per observed accepted loop id, then the
`serve-connection-total` row, after the route returns and carrier snapshots are printed and before
executor stop. The values are observations, never asserted targets. -/
def printConnectionCounts (mode : Mode) (counts : ConnectionCounts) : IO Unit := do
  let entries ← counts.accepted.atomically do pure (← get)
  let mut keys : List (Option Nat) := []
  for entry in entries do
    keys := insertLoopId entry keys
  for key in keys do
    let connections := (entries.filter fun entry => entry == key).length
    IO.println s!"serve-connection mode={mode.name} accepted_loop={loopIdText key} connections={connections} cadence=after-route-return-before-executor-stop"
  IO.println s!"serve-connection-total mode={mode.name} connections={entries.length} cadence=after-route-return-before-executor-stop"

/-! ## The route runners -/

/-- The pinned group-carrier `serveH1CarrierGroupPinnedStreaming` route on `p` carriers, where `p`
is `--workers` when given and otherwise one. -/
def runH1Serve (options : Options) (context : HandlerContext) (shutdown : Shutdown)
    (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let p := options.workersOrDefault 1
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor context p
      (LeanIn.Runtime.loopback 0) pinnedHandler
      (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
  printCarrierSnapshots options.mode options.metered executor
  shutdown.stopExecutorOnce
  pure outcome

/-- The caller-owned `serveH1SinglePinnedBuffered` route on the calling thread's carrier loop,
with the one `ServerContext` built over that loop and its executor. -/
def runH1Shared (options : Options) (response : Http.Server.Response) (shutdown : Shutdown)
    (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  shutdown.registerExecutor executor.stop false
  let outcome ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let serverContext ←
      HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    HttpServerLeanin.serveH1SinglePinnedBuffered serverContext (LeanIn.Runtime.loopback 0)
      options.count?
      (announcePort options 1 shutdown watchStdin) (sharedHandler response) {}
      (fun error => IO.eprintln s!"bench-serving serveShared body failure: {error}")
  printCarrierSnapshots options.mode options.metered executor
  shutdown.stopExecutorOnce
  pure outcome

/-- The carrier-group queued-placement buffered `serveH1CarrierGroupQueuedBuffered` route on `p`
carriers: one group-bound listener/port shared across `p` carrier loops, one acceptor on each
carrier/worker, and accepted connection bodies queued on the shared work pool with no
per-connection pinned delivery route installed. -/
def runH1SharedGroup (p : Nat) (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let counts ← ConnectionCounts.new
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupQueuedBuffered executor context p
      (LeanIn.Runtime.loopback 0)
      sharedGroupHandler
      (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
      (onBodyFailure := fun error =>
        IO.eprintln s!"bench-serving serveSharedGroup body failure: {error}")
      (onAccepted? := some counts.observe)
  printCarrierSnapshots options.mode options.metered executor
  printConnectionCounts options.mode counts
  shutdown.stopExecutorOnce
  pure outcome

/-- The carrier-group pinned-placement buffered `serveH1CarrierGroupPinnedBuffered` route on `p`
carriers: one group-bound listener/port shared across `p` carrier loops, one acceptor on each
carrier/worker, and each accepted connection body pinned to its accepting carrier's loop. -/
def runH1PinnedBuffered (p : Nat) (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let counts ← ConnectionCounts.new
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupPinnedBuffered executor context p
      (LeanIn.Runtime.loopback 0)
      sharedGroupHandler
      (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
      (onBodyFailure := fun error =>
        IO.eprintln s!"bench-serving servePinnedBufferedGroup body failure: {error}")
      (onAccepted? := some counts.observe)
  printCarrierSnapshots options.mode options.metered executor
  printConnectionCounts options.mode counts
  shutdown.stopExecutorOnce
  pure outcome

/-- The single-acceptor pinned streaming `serveH1SinglePinnedStreaming` route on the caller-owned
loop with one acceptor on that loop and worker 0 on that loop: the route adopts LeanIn's
caller-owned pinned serving route, accepts on worker 0's owner lane and pins each accepted
connection body to that same owner lane, with the route's blocking pool serving response body
sources. -/
def runH1SinglePinned (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  shutdown.registerExecutor executor.stop false
  let counts ← ConnectionCounts.new
  let outcome ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let outcome ←
      HttpServerLeanin.serveH1SinglePinnedStreaming loop executor context
        (LeanIn.Runtime.loopback 0) pinnedHandler
        (count? := options.count?)
        (announce := announcePort options 1 shutdown watchStdin)
        (onBodyFailure := fun error =>
          IO.eprintln s!"bench-serving serveSinglePinnedStreaming body failure: {error}")
        (onAccepted? := some counts.observe)
    pure outcome
  printCarrierSnapshots options.mode options.metered executor
  printConnectionCounts options.mode counts
  shutdown.stopExecutorOnce
  match outcome with
  | .ok () => pure (.ok ())
  | .error failure => pure (.error (.userError (reprStr failure)))

/-- The single-acceptor queued buffered `serveH1SingleQueuedBuffered` route on the caller-owned
loop with `n` queued pool workers: one dedicated acceptor on the caller's loop accepts
connections and queues each accepted connection body on the pool executor's shared work pool;
the acceptor is not one of the `n` pool workers, and the route stops and joins its pool carriers
before returning. -/
def runH1SingleQueued (n : Nat) (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 n
  shutdown.registerExecutor executor.stop false
  let counts ← ConnectionCounts.new
  let outcome ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let (_carriers, outcome) ←
      HttpServerLeanin.serveH1SingleQueuedBuffered loop executor context n
        (LeanIn.Runtime.loopback 0) sharedGroupHandler
        (count? := options.count?)
        (announce := announcePort options n shutdown watchStdin)
        (onBodyFailure := fun error =>
          IO.eprintln s!"bench-serving serveSingleQueuedBuffered body failure: {error}")
        (onAccepted? := some counts.observe)
    pure outcome
  printCarrierSnapshots options.mode options.metered executor
  printConnectionCounts options.mode counts
  shutdown.stopExecutorOnce
  pure outcome

/-- The pinned `serveH1CarrierGroupPinnedDispatch` route with the inline selection on `p`
carriers. -/
def runH1Dispatched (p : Nat) (options : Options) (context : HandlerContext) (shutdown : Shutdown)
    (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let selection : DispatchSelection HandlerContext := .inline dispatchHandler
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupPinnedDispatch executor context p
      (LeanIn.Runtime.loopback 0) selection
      (options := {}) (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
  printCarrierSnapshots options.mode options.metered executor
  shutdown.stopExecutorOnce
  pure outcome

/-- The pinned `serveH1CarrierGroupPinnedDispatch` route with the mailbox selection on one
carrier, using the `RequestMailbox` defaults: one bounded mailbox of capacity 64. -/
def runH1DispatchedMailbox (options : Options) (context : HandlerContext) (shutdown : Shutdown)
    (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let p := 1
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let mailbox ←
    RequestMailbox.new HandlerContext executor mailboxHandler mailboxFailureLine
  let selection : DispatchSelection HandlerContext := .mailbox mailbox
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupPinnedDispatch executor context p
      (LeanIn.Runtime.loopback 0) selection
      (options := {}) (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
  printCarrierSnapshots options.mode options.metered executor
  shutdown.stopExecutorOnce
  pure outcome

/-- The pinned `serveH1CarrierGroupPinnedStreamingUpgrade` route on one carrier: validates the
handshake request, writes the `101` head, and runs the echo continuation over the accepted
connection. -/
def runWsServe (options : Options) (context : HandlerContext) (shutdown : Shutdown)
    (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let p := 1
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor context p
      (LeanIn.Runtime.loopback 0)
      wsUpgradeHandler
      (fun refusal =>
        IO.eprintln s!"bench-serving h1-carrier-group-pinned-streaming-upgrade: handover refused: {reprStr refusal}")
      (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
  printCarrierSnapshots options.mode options.metered executor
  shutdown.stopExecutorOnce
  pure outcome


/-- The h2c `serveH2CarrierGroupPinnedStreaming` route on `p` carriers with the given dispatch
selection. The inline dispatch opts into the bounded inline response prefetch fast path, while
the mailbox dispatch leaves it off and stays on the unchanged streaming response machine. -/
def runH2Serve (p : Nat) (dispatch : H2Dispatch) (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ←
    if options.metered then
      LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 p
    else
      LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let (carriers, outcome) ←
    HttpServerLeanin.serveH2CarrierGroupPinnedStreaming executor context p
      (LeanIn.Runtime.loopback 0) h2Handler
      h2FailureLine
      (options := { dispatch := dispatch, inlineResponsePrefetch := dispatch == .inline })
      (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
  if options.metered then
    let metrics ← LeanIn.Runtime.Carriers.metrics carriers
    let carrierCount := match metrics.carriers with
      | some counters => toString counters.length
      | none => "none"
    IO.println s!"serve-metrics mode={options.mode.name} ready={metrics.ready} parked={metrics.parked} carrier_count={carrierCount} metered=true cadence=after-route-return-before-executor-stop"
    match metrics.carriers with
    | some counters =>
        let mut index := 0
        for counter in counters do
          IO.println s!"serve-metrics mode={options.mode.name} carrier={index} tid={counter.tid} fired={counter.fired} busy_nanos={counter.busyNanos}"
          index := index + 1
    | none => pure ()
    let observations ← LeanIn.Runtime.Carriers.loopObservations carriers
    for observation in observations do
      let ownerTid := match observation.ownerTid with
        | some tid => toString tid
        | none => "none"
      IO.println s!"serve-metrics mode={options.mode.name} loop_worker_index={observation.workerIndex} owner_tid={ownerTid} native_handle={observation.nativeHandle} poll_count={observation.pollCount} signal_waiter={reprStr observation.signalWaiter}"
  printCarrierSnapshots options.mode options.metered executor
  shutdown.stopExecutorOnce
  pure outcome

/-- The h2c `serveH2CarrierGroupPinnedStreamingInline` route on `p` carriers: the carrier-group
pinned inline streaming H2 route with fixed inline dispatch on every accepted connection,
opting into the bounded inline response prefetch fast path. -/
def runH2Shared (p : Nat) (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) (watchStdin : Bool) : IO (Except IO.Error Unit) := do
  let executor ←
    if options.metered then
      LeanIn.Sched.Executor.newMetered LeanIn.Task.Item 256 p
    else
      LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  shutdown.registerExecutor executor.stop true
  let counts ← ConnectionCounts.new
  let (carriers, outcome) ←
    HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline executor context p
      (LeanIn.Runtime.loopback 0) h2Handler
      h2FailureLine (options := { inlineResponsePrefetch := true }) (count? := options.count?)
      (announce := announcePort options p shutdown watchStdin)
      (onAccepted? := some counts.observe)
  if options.metered then
    let metrics ← LeanIn.Runtime.Carriers.metrics carriers
    let carrierCount := match metrics.carriers with
      | some counters => toString counters.length
      | none => "none"
    IO.println s!"serve-metrics mode={options.mode.name} ready={metrics.ready} parked={metrics.parked} carrier_count={carrierCount} metered=true cadence=after-route-return-before-executor-stop"
    match metrics.carriers with
    | some counters =>
        let mut index := 0
        for counter in counters do
          IO.println s!"serve-metrics mode={options.mode.name} carrier={index} tid={counter.tid} fired={counter.fired} busy_nanos={counter.busyNanos}"
          index := index + 1
    | none => pure ()
    let observations ← LeanIn.Runtime.Carriers.loopObservations carriers
    for observation in observations do
      let ownerTid := match observation.ownerTid with
        | some tid => toString tid
        | none => "none"
      IO.println s!"serve-metrics mode={options.mode.name} loop_worker_index={observation.workerIndex} owner_tid={ownerTid} native_handle={observation.nativeHandle} poll_count={observation.pollCount} signal_waiter={reprStr observation.signalWaiter}"
  printCarrierSnapshots options.mode options.metered executor
  printConnectionCounts options.mode counts
  shutdown.stopExecutorOnce
  pure outcome

/-! ## Entry point -/

def runMode (options : Options) : IO UInt32 := do
  let response ← makeResponse
  let context : HandlerContext := { response := response }
  let shutdown ← Shutdown.new
  -- `--count` bounds the route's accepts directly, so stdin EOF must not abort it early.
  let watchStdin := options.count?.isNone
  let outcome ←
    match options.mode with
    | .h1Serve => runH1Serve options context shutdown watchStdin
    | .h1Shared => runH1Shared options response shutdown watchStdin
    | .h1SharedGroup =>
        runH1SharedGroup (options.workersOrDefault 1) options context shutdown watchStdin
    | .h1PinnedBuffered =>
        runH1PinnedBuffered (options.workersOrDefault 1) options context shutdown watchStdin
    | .h1SinglePinned => runH1SinglePinned options context shutdown watchStdin
    | .h1SingleQueued =>
        runH1SingleQueued (options.workersOrDefault 1) options context shutdown watchStdin
    | .h1Dispatched1 => runH1Dispatched 1 options context shutdown watchStdin
    | .h1DispatchedN =>
        runH1Dispatched (options.workersOrDefault defaultDispatchedWorkers) options context
          shutdown watchStdin
    | .h1DispatchedMailbox => runH1DispatchedMailbox options context shutdown watchStdin
    | .h2Serve =>
        runH2Serve (options.workersOrDefault defaultH2Workers) .mailbox options context shutdown
          watchStdin
    | .h2Inline =>
        runH2Serve (options.workersOrDefault defaultH2Workers) .inline options context shutdown
          watchStdin
    | .h2Shared =>
        runH2Shared (options.workersOrDefault defaultH2Workers) options context shutdown
          watchStdin
    | .wsServe => runWsServe options context shutdown watchStdin
  shutdown.stopExecutorOnce
  shutdown.awaitMonitor
  shutdown.stopRuntimeOnce
  match ← shutdown.cause.get with
  | .stdinEof => pure 0
  | .monitorFailed error => do
      IO.eprintln s!"bench-serving: {options.mode.name}: {error}"
      pure 1
  | .none =>
      match outcome with
      | .ok () => pure 0
      | .error error => do
          IO.eprintln s!"bench-serving: {options.mode.name}: {error}"
          pure 1

end ServeBench

open ServeBench

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    let code ← runMode options
    (← IO.getStdout).flush
    (← IO.getStderr).flush
    IO.Process.exit code.toUInt8
  catch error =>
    IO.eprintln s!"bench-serving: {error}"
    (← IO.getStderr).flush
    IO.Process.exit (1 : UInt8)
