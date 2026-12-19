/-
  The H1-compatibility serving executable: one loopback process per run.

  Actor: the old-shape and callgrind fixture drivers start this executable, read the announced
  port from stdout, drive requests over loopback with their own clients, and close the process's
  standard input to end the run.

  Boundary: the executable's stdout (`PORT <n>`), its standard error diagnostics, its exit status,
  and the loopback listener it binds through the public `HttpServerLeanin.H1.serveConn` route.

  Behavior: every accepted connection is driven by `HttpServerLeanin.H1.serveConn` with a direct
  `HttpServerLeanin.H1.StreamHandler` that calls `H1.respond` for the fixed 200-byte body with
  status 200, reason `OK`, and the driver-added `Content-Length: 200`, and no connection-specific
  header so ordinary HTTP/1.1 connections stay reusable. The route raises `Limits.maxMessages`
  far above a workload point so one keep-alive connection serves the whole point instead of
  closing at the default cap of 100; the other limits keep their defaults. The listener binds
  `127.0.0.1` on an ephemeral port and announces `PORT <n>` before serving.

  Termination: standard input EOF stops the route's executor; the accept-until-stop route drains
  its accepted connections and returns, and the runtime is then stopped before the process exits
  0. An argument, route, or startup error prints a diagnostic to standard error and exits nonzero.
-/
import HttpServerLeanin.H1
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic

open HttpServerLeanin

namespace H1CompatBench

/-! ## The fixed response -/

/-- The exact byte count of the fixed response body: 200 bytes. -/
def fixedBodySize : Nat := 200

/-- The fixed 200-byte body: the same bytes `bench-serving` and the Node anchor serve. -/
def fixedBody : ByteArray :=
  let baseText := "sc-http-lean bench-serving fixed 200-byte response body "
  (baseText ++ String.ofList (List.replicate (fixedBodySize - baseText.length) 'x')).toUTF8

/-- Drain the request body to its end, which also hands the reader back any bytes buffered after
the request head so the connection's next pipelined request is parsed. -/
def drainRequestBody (reader : H1.BodyReader) : LeanIn.Runtime.VM Unit := do
  let mut reading := true
  while reading do
    match ← reader.recv 65536 with
    | some _ => pure ()
    | none => reading := false

/-- The streaming handler: drain the request body and answer every request with the fixed body
through `H1.respond`. -/
def benchHandler : H1.StreamHandler :=
  fun _head reader writer => do
    drainRequestBody reader
    H1.respond writer { status := 200, reason := "OK" } fixedBody

/-- The route configuration: the compatibility policy defaults, except for a message limit high
enough that a long keep-alive workload point keeps one connection open. -/
def benchConfig : H1.Config :=
  { stallTimeout := Std.Time.Millisecond.Offset.ofNat 12000
    limits :=
      { maxHeaders := 100
        maxMessages := 1000000000
        maxBody := 1048576
        autoContinue := true } }

/-! ## Shutdown on stdin EOF -/

/-- Why the process is shutting down. -/
inductive StopCause where
  | none
  | stdinEof
  | monitorFailed (error : IO.Error)

/-- The process-wide shutdown state: the recorded cause, the executor teardown action registered
by the route, whether that teardown already ran, whether the runtime stop already ran, and the
stdin-monitor task handle. -/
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

/-- Register the active route's executor teardown action. -/
def Shutdown.registerExecutor (shutdown : Shutdown) (stop : IO Unit) : IO Unit := do
  shutdown.executorStop.set (some stop)

/-- Stop the registered executor once, whichever thread asks first. -/
def Shutdown.stopExecutorOnce (shutdown : Shutdown) : IO Unit := do
  let already ← shutdown.executorStopped.modifyGet fun stopped => (stopped, true)
  unless already do
    match ← shutdown.executorStop.get with
    | some stop => stop
    | none => pure ()

/-- Stop the runtime once, whichever thread asks first. -/
def Shutdown.stopRuntimeOnce (shutdown : Shutdown) : IO Unit := do
  let already ← shutdown.ioStopped.modifyGet fun stopped => (stopped, true)
  unless already do
    LeanIn.Runtime.Io.stop

/-- Read standard input to EOF, record the cause, and stop the executor so the accept-until-stop
route drains its accepted connections and returns; the runtime stop runs after the route returns. -/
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
    IO.eprintln s!"bench-h1-compat: stdin monitor failed: {error}"
  shutdown.stopExecutorOnce

/-- Wait for the stdin monitor to finish after shutdown before the runtime stop runs. -/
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
              IO.eprintln s!"bench-h1-compat: stdin monitor task failed: {error}"

/-! ## The route runner -/

/-- Serve the H1-compatibility route on the caller-owned carrier loop and executor. The route
accepts connections until the executor is stopping and drains the accepted connections before
returning. -/
def runH1Compat (shutdown : Shutdown) : IO (Except IO.Error Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  shutdown.registerExecutor executor.stop
  let outcome ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let clock := LeanIn.Runtime.Clock.live hooks
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    IO.println s!"PORT {port}"
    (← IO.getStdout).flush
    let task ← IO.asTask (stdinEofMonitor shutdown) _root_.Task.Priority.dedicated
    shutdown.monitor.set (some task)
    LeanIn.Runtime.runOn loop executor
      (LeanIn.Runtime.serveUntilStopped hooks executor listener
        (Std.Time.Millisecond.Offset.ofNat 10)
        (fun conn => H1.serveConn benchConfig clock conn benchHandler)
        [])
  shutdown.stopExecutorOnce
  pure outcome

/-! ## Entry point -/

def usage : String :=
  "usage: bench-h1-compat"

def run (args : List String) : IO UInt32 := do
  match args with
  | ["--help"] | ["-h"] =>
      IO.println usage
      pure (0 : UInt32)
  | [] => do
      if fixedBody.size != fixedBodySize then
        throw (IO.userError
          s!"the fixed body is {fixedBody.size} bytes, expected {fixedBodySize}")
      let shutdown ← Shutdown.new
      let outcome ← runH1Compat shutdown
      shutdown.stopExecutorOnce
      shutdown.awaitMonitor
      shutdown.stopRuntimeOnce
      match ← shutdown.cause.get with
      | .stdinEof => pure (0 : UInt32)
      | .monitorFailed error => do
          IO.eprintln s!"bench-h1-compat: {error}"
          pure (1 : UInt32)
      | .none =>
          match outcome with
          | .ok () => pure (0 : UInt32)
          | .error error => do
              IO.eprintln s!"bench-h1-compat: {error}"
              pure (1 : UInt32)
  | _ => throw (IO.userError usage)

end H1CompatBench

open H1CompatBench

def main (args : List String) : IO UInt32 := do
  let code ←
    try
      run args
    catch error => do
      IO.eprintln s!"bench-h1-compat: {error}"
      pure (1 : UInt32)
  (← IO.getStdout).flush
  (← IO.getStderr).flush
  IO.Process.exit code.toUInt8
