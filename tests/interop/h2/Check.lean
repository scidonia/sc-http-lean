/-
  Check: two gated upload streams on one real nghttpd connection complete independently with
  their own echoed bodies, over h2c and over TLS h2.

  Actor: a client application using the public `Http.H2.Multiplexer.new` and
  `Multiplexer.submit` handles, over a loopback `Std.Async.TCP.Socket.Client` carrier for h2c and
  over the public `TransportStd.H2Carrier.connect`, `.carrier` and `.close` for TLS.

  Boundary: one real HTTP/2 connection to a loopback nghttpd instance the runner starts, with the
  server's own verbose log checked by `run.sh`.

  Given: a 70,000-octet upload whose octet `i` is `i % 251` and a distinct 4,096-octet upload
  whose octet `i` is `(i + 128) % 251`, each behind one shared one-shot gate that its first
  `next` waits on.

  When: submit both POST requests and release the gate only after both public `submit` calls have
  returned their handles, then await both handles.

  Then: the two handles carry distinct and ordered stream identifiers, both complete with status
  200, and each returns exactly its own uploaded octets, which nghttpd echoes with
  `--echo-upload`. The 74,096 uploaded octets exceed nghttpd's 65,535-octet default connection
  window, and the large upload also exceeds the 255-octet stream window `--window-bits=8`
  advertises, so successful completion spends and refills both connection and stream credit. The
  server sends those `WINDOW_UPDATE` frames and receives the request DATA; `run.sh` asserts both
  from nghttpd's verbose log. This check promises no DATA segmentation or response completion
  order, uses no clock or sleep, and makes no timing assertion.

  The check is built as a native executable from its own Lake package and invoked per server from
  that package directory:
    (cd tests/interop/h2 && lake build h2-interop-check)
    (cd tests/interop/h2 && lake exe h2-interop-check h2c <PORT>)
    (cd tests/interop/h2 && lake exe h2-interop-check tls <PORT> <CA>)

  The TLS case trusts only the CA certificate file the runner generated for the run below its
  per-run temporary root and passed as the third argument; no tracked fixture certificate is read.

  The executable is required: the TLS route links the pinned `sc_tls` OpenSSL bridge as a native
  external library, and `lake env lean --run` does not link that archive, so the TLS case cannot
  start under the interpreter.
-/
import TransportStd
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Async.Basic
import Std.Async.TCP

open Http
open Http.H2
open TransportStd

namespace H2InteropCheck

/-! ## A one-shot gate shared by both body sources -/

/-- One decision shared by both upload sources: released or still waiting. -/
structure Gate where
  decided : Std.Mutex Bool
  cv : Std.Condvar

def Gate.new : IO Gate := do
  pure { decided := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

/-- Open the gate and wake every source waiting on it. The decision is one-shot, so a later first
`next` observes it without waiting again. -/
def Gate.release (gate : Gate) : IO Unit :=
  gate.decided.atomically do
    set true
    gate.cv.notifyAll

/-- Block until the gate is released. No clock decides the wait. -/
def Gate.wait (gate : Gate) : IO Unit :=
  gate.decided.atomicallyOnce gate.cv
    (pred := do pure (← get))
    (k := do pure ())

/-- A body source that yields `body` as one piece from its first `next`, after that `next` has
waited on `gate`; the following `next` reports the end. The source declares its exact length. -/
def gatedBodySource (gate : Gate) (body : ByteArray) : Http.BodySource :=
  { length := some body.size
    openReader := do
      let finished ← IO.mkRef false
      pure {
        next := do
          if ← finished.get then
            pure .end
          else do
            finished.set true
            gate.wait
            pure (.piece body) } }

/-- The deterministic indexed body: octet `i` is `(i + shift) % 251`. -/
def indexedBody (size shift : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun index => UInt8.ofNat ((index + shift) % 251))

/-! ## The two carriers -/

/-- The verified TLS configuration: the CA certificate file generated for this run, added to the
platform trust store. The H2 carrier offers `h2` itself. -/
def tlsConfig (caFile : String) : Config :=
  { tlsCaFile := some caFile }

/-- Connect one loopback socket for the h2c carrier. -/
def connectH2c (port : Nat) : IO Std.Async.TCP.Socket.Client := do
  let client ← Std.Async.TCP.Socket.Client.mk
  let address : Std.Net.SocketAddress :=
    .v4 { addr := .ofParts 127 0 0 1, port := UInt16.ofNat port }
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client address)
  pure client

/-- The caller's `Carrier` over the loopback socket. -/
def socketCarrier (client : Std.Async.TCP.Socket.Client) : Carrier :=
  { write := fun bytes => do
      try
        Std.Async.Async.block (Std.Async.TCP.Socket.Client.send client bytes)
        pure (.ok ())
      catch error =>
        pure (.error (.writeFailed (toString error)))
    read := fun count => do
      try
        match ← Std.Async.Async.block
            (Std.Async.TCP.Socket.Client.recv? client count.toUInt64) with
        | none => pure (.ok ByteArray.empty)
        | some chunk => pure (.ok chunk)
      catch error =>
        pure (.error (.readFailed (toString error))) }

/-- Shut down the h2c socket's write side after both responses have been read. -/
def closeSocket (client : Std.Async.TCP.Socket.Client) : IO Unit := do
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)

/-- Close the TLS carrier explicitly, reporting a typed refusal instead of continuing. -/
def closeCarrier (carrier : H2Carrier) : IO Unit := do
  match ← H2Carrier.close carrier with
  | .error error => throw (IO.userError s!"the TLS carrier close was refused: {error}")
  | .ok () => pure ()

/-! ## Public handle assertions -/

/-- A POST request carrying one body source. -/
def uploadRequest (scheme host : String) (port : Nat) (path : String)
    (bodySource : Http.BodySource) : Http.Request :=
  { method := .post
    url := { scheme, host, port := some port, path }
    bodySource := some bodySource }

/-- Require the submission to return a public handle. -/
def submitOrFail (mux : Multiplexer) (request : Http.Request)
    (label : String) : IO StreamHandle := do
  match ← Multiplexer.submit mux request with
  | .error error => throw (IO.userError s!"{label}: submit was refused: {repr error}")
  | .ok handle => pure handle

/-- Require one public handle to succeed with status 200 and exactly the octets it uploaded. -/
def expectEcho (mode label : String) (body : ByteArray)
    (outcome : Except StreamError Result) : IO Unit :=
  match outcome with
  | .error error =>
    throw (IO.userError s!"{mode} {label}: the stream handle failed with {repr error}")
  | .ok result => do
    if result.status.code != 200 then
      throw (IO.userError
        s!"{mode} {label}: the status is {result.status.code}, not 200")
    if result.body != body then
      throw (IO.userError
        s!"{mode} {label}: the echoed body has {result.body.size} octets, not the {body.size} uploaded")
    IO.println
      s!"PASS {mode} {label}: status 200, {body.size} uploaded octets echoed exactly"

/-! ## The check over one connection -/

/-- Submit the two gated uploads, assert the public outcomes, then release the gate and close the
carrier. The gate is released on every path, so a failed submission cannot leave a body task
waiting. A close failure is reported after the primary outcome instead of replacing it. -/
def runStreams (mode scheme host : String) (port : Nat) (carrier : Carrier)
    (close : IO Unit) : IO Unit := do
  let gate ← Gate.new
  let largeBody := indexedBody 70000 0
  let smallBody := indexedBody 4096 128
  let outcome : Except IO.Error Unit ←
    try
      let mux ←
        match ← Multiplexer.new carrier with
        | .error error =>
          throw (IO.userError s!"{mode}: the multiplexer handshake failed: {repr error}")
        | .ok mux => pure mux
      let largeHandle ←
        submitOrFail mux (uploadRequest scheme host port "/upload-large"
          (gatedBodySource gate largeBody)) "large upload"
      let smallHandle ←
        submitOrFail mux (uploadRequest scheme host port "/upload-small"
          (gatedBodySource gate smallBody)) "small upload"
      -- Both public submissions have returned; neither source has yielded a body octet yet.
      gate.release
      if !(largeHandle.streamId.toNat < smallHandle.streamId.toNat) then
        throw (IO.userError
          (s!"{mode}: the stream identifiers are {largeHandle.streamId.toNat} and "
            ++ s!"{smallHandle.streamId.toNat}, not distinct and ordered"))
      expectEcho mode "large upload" largeBody (← largeHandle.await)
      expectEcho mode "small upload" smallBody (← smallHandle.await)
      IO.println
        (s!"PASS {mode} streams: distinct ordered identifiers {largeHandle.streamId.toNat} and "
          ++ s!"{smallHandle.streamId.toNat}; both requests were submitted before any body octet was released")
      pure (.ok ())
    catch error => pure (.error error)
  gate.release
  let closeOutcome : Except IO.Error Unit ←
    try
      close
      pure (.ok ())
    catch error => pure (.error error)
  match outcome with
  | .error error => do
      match closeOutcome with
      | .error closeError =>
        IO.eprintln s!"{mode}: the carrier close also failed: {closeError}"
      | .ok () => pure ()
      throw error
  | .ok () => do
      match closeOutcome with
      | .error error => throw error
      | .ok () => pure ()

/-! ## Entry point -/

/-- Run the h2c or TLS case against the loopback port the runner started. The TLS case requires the
CA certificate file generated for this run; the h2c case takes none. -/
def runCase (mode portText : String) (caText? : Option String) : IO Unit := do
  let some port := portText.toNat?
    | throw (IO.userError s!"the port {reprStr portText} is not a decimal number")
  if port == 0 || port > 65535 then
    throw (IO.userError s!"the port {port} is outside 1..65535")
  match mode with
  | "h2c" => do
      if caText?.isSome then
        throw (IO.userError "h2c: a CA certificate file is not used by the h2c carrier")
      let client ← connectH2c port
      runStreams "h2c" "http" "127.0.0.1" port (socketCarrier client) (closeSocket client)
  | "tls" => do
      let caFile ←
        match caText? with
        | some caText => pure caText
        | none =>
          throw (IO.userError "tls: the CA certificate file was not given as the third argument")
      let request : Http.Request :=
        { method := .get
          url := { scheme := "https", host := "localhost", port := some port,
                   path := "/upload-large" } }
      match ← H2Carrier.connect (tlsConfig caFile) request with
      | .error error =>
        throw (IO.userError s!"tls: the h2 carrier setup was refused: {error}")
      | .ok connection =>
        runStreams "tls" "https" "localhost" port (H2Carrier.carrier connection)
          (closeCarrier connection)
  | other =>
    throw (IO.userError s!"unknown mode {reprStr other}; expected h2c or tls")

end H2InteropCheck

open H2InteropCheck

/-- Run one check mode, reporting a failure as a single FAIL row and a nonzero exit. -/
def runReported (mode portText : String) (caText? : Option String) : IO UInt32 := do
  let status : UInt32 ←
    try
      runCase mode portText caText?
      pure 0
    catch error => do
      IO.println s!"FAIL {mode} nghttpd interop check: {error}"
      pure 1
  pure status

def main (args : List String) : IO UInt32 := do
  match args with
  | [mode, portText] => runReported mode portText none
  | [mode, portText, caText] => runReported mode portText (some caText)
  | _ => do
      IO.println "FAIL usage: Check.lean <h2c|tls> <PORT> [CA-FILE]"
      pure 2
