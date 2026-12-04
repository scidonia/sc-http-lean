/-
  Runtime evidence for the `WebSocketStd.connect` setup-phase failure.

  Actor: an application caller holding the package's `WebSocketStd.Config`. Boundary: the public
  `WebSocketStd.connect` entry point over a real loopback listener on `127.0.0.1`; no public
  network and no fixture write.

  Case `RT01`: a loopback listener is bound with backlog 1, and public `TransportStd.connect` calls
  with a 400 ms `connectTimeout` fill its accept queue until one call reports the typed setup
  deadline, each successful carrier being retained unaccepted. With the queue full, one
  `WebSocketStd.connect` call — the caller's own route, with the same 400 ms setup budget and a
  2 s exchange deadline — must report exactly
  `"setup: " ++ WebSocketStd.Error.toString (.transport .deadlineExpired)`: the setup phase over
  the unchanged transport deadline cause. The assertion reads only `ToString`, so it names no
  connect-failure type of its own.

  The 400 ms budget is the behaviour deadline under test; the 2 s watchdogs and 3 s accept drains
  are fail-fast bounds around real operations. The retained fillers and every queued or late
  native connection are closed or drained before the case ends; the earlier native connects are
  not cancellable, so the cleanup accepts each of them before shutting its carrier down. This case
  is real-clock and package-only: it is not a Lake target and never enters
  `WebSocketStdCases.names` or the shared suite.

  Build the library, then run from this package's directory:
    lake build WebSocketStd
    timeout --kill-after=1s 10s lake env lean --run check/Runtime.lean
-/
import WebSocketStd
import Std.Async

open Http
open Std.Async
open Std.Net

namespace RuntimeCheck

/-! ## Reporting -/

/-- Run one case body, print exactly one PASS/FAIL line, and report whether it passed. A body
raises an `IO.Error` carrying the first mismatch, so a case stops at its own failing assertion. -/
def runCase (label : String) (body : IO Unit) : IO Bool := do
  try
    body
    IO.println s!"PASS {label}"
    pure true
  catch e => do
    IO.println s!"FAIL {label}: {e}"
    pure false

def expect (condition : Bool) (detail : String) : IO Unit :=
  if condition then pure () else throw (IO.userError detail)

def expectEq {α : Type} [BEq α] [Repr α] (expected actual : α) (detail : String) : IO Unit :=
  if expected == actual then
    pure ()
  else
    throw (IO.userError s!"{detail}: expected {repr expected}, got {repr actual}")

/-- Await a task only up to a real-clock bound. On timeout the task is left running and the miss
is reported; the caller never treats an unfinished operation as a pass. -/
def awaitTask {α : Type} (millis : Nat) (label : String)
    (task : Task (Except IO.Error α)) : IO α := do
  let deadline := (← IO.monoMsNow) + millis
  let mut finished := false
  let mut expired := false
  while !finished && !expired do
    match ← IO.getTaskState task with
    | .finished => finished := true
    | _ =>
        if (← IO.monoMsNow) ≥ deadline then
          expired := true
        else do
          IO.sleep 10
          pure ()
  if !(← IO.hasFinished task) then
    throw (IO.userError s!"{label}: did not finish within {millis} ms")
  match ← IO.wait task with
  | .ok value => pure value
  | .error error => throw error

/-- Run one operation under a fail-fast real-clock watchdog. The watchdog bounds the caller's
wait only; it does not cancel the operation. -/
def withWatchdog {α : Type} (millis : Nat) (label : String) (action : IO α) : IO α := do
  awaitTask millis label (← IO.asTask action)

/-! ## Loopback listener -/

def loopbackAddress (port : UInt16) : SocketAddress :=
  .v4 { addr := IPv4Addr.ofParts 127 0 0 1, port }

def addressPort (address : SocketAddress) : Nat :=
  match address with
  | .v4 value => value.port.toNat
  | .v6 value => value.port.toNat

def fillUrl (port : Nat) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path := "/fill" }

/-- Wait for one connection at most `millis`, using the public accept selector so a timeout
unregisters the pending accept instead of leaving the operation running. The pinned API exposes
no listener close, so the listener itself is left to the runtime finalizer; only the pending
accept is cancelled here. -/
def acceptWithin (server : TCP.Socket.Server) (millis : Nat) :
    IO (Option TCP.Socket.Client) := do
  let timer ← Async.block (Selector.sleep (Std.Time.Millisecond.Offset.ofNat millis))
  Async.block (Selectable.one #[
    { β := TCP.Socket.Client
      selector := TCP.Socket.Server.acceptSelector server
      cont := fun client => pure (some client) },
    { β := Unit
      selector := timer
      cont := fun () => pure none }])

/-! ## RT01: the setup phase on a full accept queue -/

def caseSetupDeadline : IO Bool :=
  runCase "RT01 a full loopback accept queue reports the setup phase over the typed deadline" do
    let server ← TCP.Socket.Server.mk
    TCP.Socket.Server.bind server (loopbackAddress 0)
    TCP.Socket.Server.listen server 1
    let port := addressPort (← TCP.Socket.Server.getSockName server)
    let fillers ← IO.mkRef (#[] : Array TransportStd.Connection)
    let timedOut ← IO.mkRef (0 : Nat)
    let websocketAttempted ← IO.mkRef false
    let accepted ← IO.mkRef (#[] : Array TCP.Socket.Client)
    let bodyError ←
      try
        let fillConfig : TransportStd.Config :=
          { connectTimeout := some (Std.Time.Millisecond.Offset.ofNat 400) }
        let mut deadlineSeen := false
        let mut calls := 0
        while calls < 8 && !deadlineSeen do
          calls := calls + 1
          match ← withWatchdog 2000 s!"connect call {calls}"
              (TransportStd.connect fillConfig
                { method := .get, url := fillUrl port }) with
          | .ok connection => fillers.modify (·.push connection)
          | .error error =>
              if error == TransportStd.Error.deadlineExpired then do
                timedOut.modify (· + 1)
                deadlineSeen := true
              else
                throw (IO.userError
                  s!"connect call {calls} reported {toString error} instead of the setup deadline")
        expect deadlineSeen
          s!"all {calls} connect calls returned before the typed setup deadline"
        websocketAttempted.set true
        let config : WebSocketStd.Config :=
          { transport :=
              { connectTimeout := some (Std.Time.Millisecond.Offset.ofNat 400)
                deadline := some (Std.Time.Millisecond.Offset.ofNat 2000) } }
        match ← withWatchdog 5000 "the websocket connect"
            (WebSocketStd.connect config (s!"ws://127.0.0.1:{port}/setup")) with
        | .ok _ =>
            throw (IO.userError
              "the websocket connect completed against a full accept queue instead of reporting the setup deadline")
        | .error error =>
            let expected :=
              "setup: " ++ WebSocketStd.Error.toString (.transport .deadlineExpired)
            expectEq expected (toString error)
              "the setup deadline renders the setup phase over the unchanged transport deadline cause"
        pure none
      catch e => pure (some e)
    let cleanupError ←
      try
        withWatchdog 2500 "the RT01 cleanup" do
          let failures ← IO.mkRef (#[] : Array String)
          let record (detail : String) : IO Unit := failures.modify (·.push detail)
          for connection in (← fillers.get) do
            try
              match ← TransportStd.Connection.close connection with
              | .error error => record s!"a filler close was refused: {error}"
              | .ok (some error) => record s!"a filler close reported {error}"
              | .ok none => pure ()
            catch e => record s!"a filler close failed: {e}"
          let attempted ← websocketAttempted.get
          let total :=
            (← fillers.get).size + (← timedOut.get) + (if attempted then 1 else 0)
          for _ in [0:total] do
            let accepted? ←
              match ← withWatchdog 2000 "a queued accept"
                  (TCP.Socket.Server.tryAccept server) with
              | some client => pure (some client)
              | none => withWatchdog 3000 "a late accept" (acceptWithin server 3000)
            match accepted? with
            | some client => accepted.modify (·.push client)
            | none => record "a native connection was not accepted within 3000 ms"
          for client in (← accepted.get) do
            try
              Async.block (TCP.Socket.Client.shutdown client)
            catch e => record s!"an accepted-client shutdown failed: {e}"
          let collected ← failures.get
          if collected.isEmpty then pure ()
          else throw (IO.userError (String.intercalate "; " collected.toList))
        pure none
      catch e => pure (some e)
    match bodyError, cleanupError with
    | some error, none => throw error
    | none, some error =>
        throw (IO.userError s!"the RT01 cleanup failed: {error}")
    | some error, some cleanupError =>
        throw (IO.userError
          s!"{error}; the RT01 cleanup also failed: {cleanupError}")
    | none, none => pure ()

end RuntimeCheck

def main (_args : List String) : IO UInt32 := do
  let ok ← RuntimeCheck.caseSetupDeadline
  pure (if ok then 0 else 1)
