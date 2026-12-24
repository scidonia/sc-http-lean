/-
  The server-side TLS serving-route server executable: one process per serving arm.

  Actor: a benchmark driver that starts this executable, reads the announced port, drives requests
  with an HTTP client, and closes the process's standard input to end the run.

  Boundary: the executable's stdout (`PORT <n>` and its `serve-tls-server ...` metadata row), its
  stderr, its exit status, and the loopback listener it binds through one public
  `http-server-leanin` route.

  Modes: `h1-cleartext` drives `serveH1CarrierGroupPinnedStreaming` on one pinned carrier;
  `h2-cleartext` drives `serveH2CarrierGroupPinnedStreamingInline`; `h1-tls` drives
  `serveTlsH1CarrierGroupPinnedStreaming` with ALPN `http/1.1`; `h2-tls` drives
  `serveTlsH2CarrierGroupPinnedStreaming` with ALPN `h2`. Every mode binds `127.0.0.1` on an
  ephemeral port, announces `PORT <n>` and its metadata row on stdout before serving, and answers
  every request with status 200 and a fixed 200-byte body with an explicit `Content-Length` naming
  that body. TLS modes construct one validated `ServerTlsContext` before serving, free it after
  the route returns, and report every per-connection `ServerTlsFailure` on stderr while the route
  keeps serving. No certificate or key is embedded.

  Termination: the process serves until its standard input reaches EOF. A monitor thread reading
  stdin calls `LeanIn.Runtime.Io.stop` on EOF, which aborts the route's parked accept; the route
  then returns through its normal result path and the process exits 0. SIGTERM and SIGINT keep
  their default dispositions as the backstop.
-/
import Http.H1
import Http.Server
import HttpServerLeanin
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic

open Http
open HttpServerLeanin

namespace ServeTlsBench

/-! ## The fixed response -/

def fixedBodySize : Nat := 200

def fixedBody : ByteArray :=
  let baseText := "sc-http-lean bench-serving fixed 200-byte response body "
  (baseText ++ String.ofList (List.replicate (fixedBodySize - baseText.length) 'x')).toUTF8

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
      body := some (Http.BodySource.ofBytes fixedBody) }

structure HandlerContext where
  response : Http.Server.Response

def pinnedHandler : PinnedStreamingHandler HandlerContext :=
  fun context _request => pure context.response

def h2Handler : H2StreamingHandler HandlerContext :=
  fun context _request => pure context.response

def h2FailureLine : H2Failure → IO Unit
  | .stream streamId detail =>
      IO.eprintln s!"bench-serve-tls: h2 stream {streamId} failure: {detail}"
  | .connection detail =>
      IO.eprintln s!"bench-serve-tls: h2 connection failure: {detail}"

/-! ## Modes -/

inductive Mode where
  | h1Cleartext
  | h2Cleartext
  | h1Tls
  | h2Tls
deriving BEq, Repr

def Mode.name : Mode → String
  | .h1Cleartext => "h1-cleartext"
  | .h2Cleartext => "h2-cleartext"
  | .h1Tls => "h1-tls"
  | .h2Tls => "h2-tls"

def Mode.route : Mode → String
  | .h1Cleartext => "serveH1CarrierGroupPinnedStreaming"
  | .h2Cleartext => "serveH2CarrierGroupPinnedStreamingInline"
  | .h1Tls => "serveTlsH1CarrierGroupPinnedStreaming"
  | .h2Tls => "serveTlsH2CarrierGroupPinnedStreaming"

def Mode.protocol : Mode → String
  | .h1Cleartext => "h1"
  | .h2Cleartext => "h2"
  | .h1Tls => "h1"
  | .h2Tls => "h2"

def Mode.tls : Mode → Bool
  | .h1Tls | .h2Tls => true
  | _ => false

def Mode.alpn : Mode → String
  | .h1Tls => "http/1.1"
  | .h2Tls => "h2"
  | _ => "none"

def parseMode? : String → Option Mode
  | "h1-cleartext" => some .h1Cleartext
  | "h2-cleartext" => some .h2Cleartext
  | "h1-tls" => some .h1Tls
  | "h2-tls" => some .h2Tls
  | _ => none

/-! ## Command line -/

structure Options where
  mode : Mode
  cert : String := ""
  key : String := ""

def usage : String :=
  "usage: bench-serve-tls --mode <h1-cleartext|h2-cleartext|h1-tls|h2-tls> [--cert <path> --key <path>] [--help]"

private def parseArgsAux : List String → Option Mode → String → String → IO Options
  | [], mode?, cert, key =>
      match mode? with
      | some mode => pure { mode := mode, cert := cert, key := key }
      | none => throw (IO.userError s!"--mode is required\n{usage}")
  | "--help" :: _, _, _, _ => pure { mode := .h1Cleartext, cert := "__help__" }
  | "--mode" :: value :: rest, _, cert, key =>
      match parseMode? value with
      | some mode => parseArgsAux rest (some mode) cert key
      | none => throw (IO.userError s!"unknown mode {reprStr value}\n{usage}")
  | "--cert" :: value :: rest, mode?, _, key => parseArgsAux rest mode? value key
  | "--key" :: value :: rest, mode?, cert, _ => parseArgsAux rest mode? cert value
  | arg :: _ :: _, _, _, _ =>
      throw (IO.userError s!"unexpected argument {reprStr arg}\n{usage}")
  | arg :: [], _, _, _ =>
      throw (IO.userError s!"option requires a value: {reprStr arg}\n{usage}")

def parseArgs (args : List String) : IO Options :=
  parseArgsAux args none "" ""

/-! ## Shutdown on stdin EOF -/

inductive StopCause where
  | none
  | stdinEof
  | monitorFailed (error : IO.Error)

structure Shutdown where
  cause : IO.Ref StopCause
  executorStop : IO.Ref (Option (IO Unit))
  executorStopped : IO.Ref Bool
  ioStopped : IO.Ref Bool
  monitor : IO.Ref (Option (_root_.Task (Except IO.Error Unit)))

def Shutdown.new : IO Shutdown := do
  pure
    { cause := ← IO.mkRef .none
      executorStop := ← IO.mkRef none
      executorStopped := ← IO.mkRef false
      ioStopped := ← IO.mkRef false
      monitor := ← IO.mkRef none }

def Shutdown.registerExecutor (shutdown : Shutdown) (stop : IO Unit) : IO Unit := do
  shutdown.executorStop.set (some stop)

def Shutdown.stopExecutorOnce (shutdown : Shutdown) : IO Unit := do
  let already ← shutdown.executorStopped.modifyGet fun stopped => (stopped, true)
  unless already do
    match ← shutdown.executorStop.get with
    | some stop => stop
    | none => pure ()

def Shutdown.stopRuntimeOnce (shutdown : Shutdown) : IO Unit := do
  let already ← shutdown.ioStopped.modifyGet fun stopped => (stopped, true)
  unless already do
    LeanIn.Runtime.Io.stop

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
    IO.eprintln s!"bench-serve-tls: stdin monitor failed: {error}"
  shutdown.stopExecutorOnce
  shutdown.stopRuntimeOnce

def announcePort (options : Options) (shutdown : Shutdown)
    (address : Std.Net.SocketAddress) (_route : LeanIn.Runtime.ListenerRoute) : IO Unit := do
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  IO.println s!"PORT {port}"
  IO.println s!"serve-tls-server mode={options.mode.name} runtime=leanin workers=1 route={options.mode.route} protocol={options.mode.protocol} tls={if options.mode.tls then "tls" else "none"} alpn={options.mode.alpn}"
  (← IO.getStdout).flush
  let task ← IO.asTask (stdinEofMonitor shutdown) _root_.Task.Priority.dedicated
  shutdown.monitor.set (some task)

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
              IO.eprintln s!"bench-serve-tls: stdin monitor task failed: {error}"

/-! ## Route runners -/

def reportTlsFailure (failure : ServerTlsFailure) : IO Unit :=
  IO.eprintln s!"bench-serve-tls: tls failure: {reprStr failure}"

def runH1Cleartext (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  shutdown.registerExecutor executor.stop
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH1CarrierGroupPinnedStreaming executor context 1
      (LeanIn.Runtime.loopback 0) pinnedHandler
      (count? := none)
      (announce := announcePort options shutdown)
  shutdown.stopExecutorOnce
  pure outcome

def runH2Cleartext (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  shutdown.registerExecutor executor.stop
  let (_carriers, outcome) ←
    HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline executor context 1
      (LeanIn.Runtime.loopback 0) h2Handler h2FailureLine
      (options := { inlineResponsePrefetch := true })
      (count? := none)
      (announce := announcePort options shutdown)
  shutdown.stopExecutorOnce
  pure outcome

def runH1Tls (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) : IO (Except String Unit) := do
  match ← ServerTlsContext.new
      { serverCertFile := options.cert, serverKeyFile := options.key,
        alpn := #["http/1.1"], alpnPolicy := .require } with
  | .error error => pure (.error s!"tls setup refused: {reprStr error}")
  | .ok tlsContext => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shutdown.registerExecutor executor.stop
      let outcome ←
        HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreaming executor context 1
          (LeanIn.Runtime.loopback 0) tlsContext reportTlsFailure pinnedHandler
          (count? := none)
          (announce := announcePort options shutdown)
      shutdown.stopExecutorOnce
      ServerTlsContext.free tlsContext
      match outcome with
      | .error error => pure (.error s!"tls route refused: {reprStr error}")
      | .ok (_, result) =>
          match result with
          | .ok () => pure (.ok ())
          | .error error => pure (.error s!"route error: {error}")

def runH2Tls (options : Options) (context : HandlerContext)
    (shutdown : Shutdown) : IO (Except String Unit) := do
  match ← ServerTlsContext.new
      { serverCertFile := options.cert, serverKeyFile := options.key,
        alpn := #["h2"], alpnPolicy := .require } with
  | .error error => pure (.error s!"tls setup refused: {reprStr error}")
  | .ok tlsContext => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shutdown.registerExecutor executor.stop
      let outcome ←
        HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming executor context 1
          (LeanIn.Runtime.loopback 0) tlsContext reportTlsFailure h2Handler h2FailureLine
          (options := { inlineResponsePrefetch := true })
          (count? := none)
          (announce := announcePort options shutdown)
      shutdown.stopExecutorOnce
      ServerTlsContext.free tlsContext
      match outcome with
      | .error error => pure (.error s!"tls route refused: {reprStr error}")
      | .ok (_, result) =>
          match result with
          | .ok () => pure (.ok ())
          | .error error => pure (.error s!"route error: {error}")

def runMode (options : Options) : IO (Except String Unit) := do
  if options.mode.tls && (options.cert.isEmpty || options.key.isEmpty) then
    throw (IO.userError "--cert and --key are required for TLS modes")
  let response ← makeResponse
  let context : HandlerContext := { response := response }
  let shutdown ← Shutdown.new
  let outcome ←
    match options.mode with
    | .h1Cleartext =>
        match ← runH1Cleartext options context shutdown with
        | .ok () => pure (.ok ())
        | .error error => pure (.error s!"route error: {error}")
    | .h2Cleartext =>
        match ← runH2Cleartext options context shutdown with
        | .ok () => pure (.ok ())
        | .error error => pure (.error s!"route error: {error}")
    | .h1Tls => runH1Tls options context shutdown
    | .h2Tls => runH2Tls options context shutdown
  shutdown.stopExecutorOnce
  shutdown.awaitMonitor
  shutdown.stopRuntimeOnce
  match ← shutdown.cause.get with
  | .stdinEof => pure (.ok ())
  | .monitorFailed error =>
      IO.eprintln s!"bench-serve-tls: {options.mode.name}: {error}"
      pure (.error "stdin monitor failed")
  | .none => pure outcome

end ServeTlsBench

open ServeTlsBench

def main (args : List String) : IO UInt32 := do
  try
    let options ← parseArgs args
    if options.cert == "__help__" then
      IO.println usage
      (← IO.getStdout).flush
      IO.Process.exit 0
    match ← runMode options with
    | .ok () => do
        (← IO.getStdout).flush
        (← IO.getStderr).flush
        IO.Process.exit 0
    | .error message => do
        IO.eprintln s!"bench-serve-tls: {message}"
        (← IO.getStdout).flush
        (← IO.getStderr).flush
        IO.Process.exit 1
  catch error =>
    IO.eprintln s!"bench-serve-tls: {error}"
    (← IO.getStderr).flush
    IO.Process.exit 1
