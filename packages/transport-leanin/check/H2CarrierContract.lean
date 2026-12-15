/-
  Behavior contract for the pinned HTTP/2 carrier route.

  Actor: a Lean caller of `TransportLeanin.H2` holding a `Config` with `clientKind := .pinned`,
  an executor, and the carrier loop it owns from `Runtime.withCarrierLoop`; every operation is
  issued on that owner thread.

  Boundary: the module's public connect-and-drive surface — `TransportLeanin.H2.connectHost`
  returning a `Connection`, then `Connection.submit` and `Connection.await` on that connection —
  against an external loopback HTTP/2 peer process over `127.0.0.1`.

  Scenario `h2-carrier-pinned-single`: one bodyless request through the pinned route reaches its
  own response on stream 1 — status 200, body byte-equal to `ok` (two octets) — and the connection
  tears down with `Connection.close` reporting `none`. The route carries no replay or `unprocessed?`
  promise: `Http.H2.Result` has no such field, so the scenario asserts only the response this
  handle receives.

  The check executable receives the compiled loopback peer as its first argument or through
  `TRANSPORT_LEANIN_PEER`, and refuses with a named setup failure when neither is set. From the
  repository root (the artifact directory and compiled peer live outside the repository and are
  removed on exit):

    nix develop "path:$PWD" -c bash -c '
      cd packages/transport-leanin &&
      lake build transport-leanin-h2-carrier-contract &&
      artifacts=$(mktemp -d /tmp/transport-leanin-h2-carrier.XXXXXX) &&
      trap "rm -rf \"$artifacts\"" EXIT &&
      cc -O2 -std=c11 -Wall -Wextra -pthread -o "$artifacts/h2-peer" ../../fixtures/h2/h2-peer.c -lssl -lcrypto &&
      TRANSPORT_LEANIN_PEER="$artifacts/h2-peer" lake exe transport-leanin-h2-carrier-contract'
-/
import TransportLeanin.H2.Carrier
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace TransportLeaninH2CarrierContract

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- Report one boolean assertion with a caller-supplied failure detail. -/
def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance, so
byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-- Compare the bytes by content, so a body assertion binds the exact octets rather than a
rendering or a length. -/
def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## The loopback peer -/

structure Peer where
  port : Nat
  /-- Release the peer: kill it and reap the process; idempotent. -/
  stop : IO Unit

/-- Read one line from a pipe one byte at a time. The runtime's `read` may fill its requested count
before returning, so a one-byte request is what makes an unflushed-looking pipe safe. -/
def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

/-- Start the tracked peer in mode `mux-single` and read the `PORT <n>` line it prints after
binding an ephemeral port on `127.0.0.1`. Any other readiness line, or port zero, is a named setup
failure. The peer is reaped on failure. -/
def startPeer (executable : String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := #["mux-single"]
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let reap : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let line ← readLineFrom child.stdout 128
    let text := line.trimAscii.toString
    let port? : Option Nat :=
      if text.startsWith "PORT " then
        (text.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          reap
          throw (IO.userError
            s!"the loopback h2 peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let stopped ← Std.Mutex.new false
          let stop : IO Unit := do
            let first ← stopped.atomically do
              let already ← get
              if already then
                return false
              else do
                set true
                return true
            if first then reap
          pure { port := port, stop := stop }
    | none =>
        reap
        throw (IO.userError
          s!"the loopback h2 peer printed {reprStr text} instead of a `PORT <n>` readiness line")
  catch error =>
    reap
    throw error

/-- Run the scenario against a peer the check starts and stops, so a failed scenario still reaps
it. -/
def withPeer (executable : String) (body : Peer → IO Bool) : IO Bool := do
  let peer? ←
    try pure (some (← startPeer executable))
    catch error => do
      IO.println s!"FAIL setup: starting the loopback h2 peer failed: {error}"
      pure none
  match peer? with
  | none => pure false
  | some peer => do
    let result ←
      try body peer
      catch error => do
        reportFailure "h2-carrier-pinned-single" s!"the scenario threw: {error}"
        pure false
    peer.stop
    pure result

/-! ## The scenario -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def pinnedRequest (port : Nat) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" } }

/-- A pinned h2c route drives one bodyless request to its own response over the owner-lane
relays: `connectHost` returns a connection, `submit` returns a handle whose `streamId` is 1,
`await` on that handle returns the peer's response with status 200 and body `ok` (exactly two
octets), and `close` reports `none`. -/
def checkPinnedSingle (lp : LeanIn.Runtime.Io.CarrierLoop)
    (executor : CheckExecutor) (executable : String) : IO Bool :=
  withPeer executable fun peer => do
    let label := "h2-carrier-pinned-single"
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock :=
      LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush executor)
    let controls ← Controls.withoutStop hooks clock
    let config : Config := { clientKind := .pinned }
    match ← TransportLeanin.H2.connectHost config executor lp (pure controls)
        "127.0.0.1" (UInt16.ofNat peer.port) with
    | .error error => do
        reportFailure label s!"connectHost refused the loopback peer: {reprStr error}"
        pure false
    | .ok connection => do
        match ← connection.submit (pinnedRequest peer.port) with
        | .error error => do
            let _ ← connection.close
            reportFailure label s!"Connection.submit refused the request: {reprStr error}"
            pure false
        | .ok handle => do
            let streamOk ← checkEq s!"{label}: the handle reports stream 1"
              (1 : UInt32) handle.streamId
            if !streamOk then do
              let _ ← connection.close
              pure false
            else do
              match ← connection.await handle with
              | .error error => do
                  let _ ← connection.close
                  reportFailure label
                    s!"Connection.await returned a typed error: {reprStr error}"
                  pure false
              | .ok result => do
                  let statusOk ← checkEq s!"{label}: the response status is 200"
                    200 result.status.code
                  let bodyOk ← checkEqBytes
                    s!"{label}: the response body is exactly the two-octet `ok`"
                    "ok".toUTF8 result.body
                  let note ← connection.close
                  let closeOk ← checkThat
                    s!"{label}: Connection.close reports none"
                    (match note with
                     | none => "the condition was false"
                     | some error => s!"expected none, got some {reprStr error}")
                    note.isNone
                  pure (statusOk && bodyOk && closeOk)

def run (args : List String) : IO UInt32 := do
  let executable? ←
    match args with
    | executable :: _ => pure (some executable)
    | [] => IO.getEnv "TRANSPORT_LEANIN_PEER"
  match executable? with
  | none => do
      IO.println
        "FAIL setup: pass the compiled loopback h2-peer executable as the argument or set TRANSPORT_LEANIN_PEER"
      pure 1
  | some executable => do
      if !(← System.FilePath.pathExists executable) then do
        IO.println
          s!"FAIL setup: the loopback h2-peer executable is missing at {executable}"
        pure 1
      else do
        let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
        let ok ← LeanIn.Runtime.withCarrierLoop fun lp =>
          checkPinnedSingle lp e executable
        LeanIn.Runtime.Io.stop
        IO.println (if ok then
          "PASS transport-leanin-h2-carrier-contract: all cases passed"
        else
          "FAIL transport-leanin-h2-carrier-contract: one or more cases failed")
        pure (if ok then 0 else 1)

end TransportLeaninH2CarrierContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninH2CarrierContract.run args
