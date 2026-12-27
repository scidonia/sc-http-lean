/-
  Contract: the public HTTP/2 multiplexer driver accepts an opt-in receive-window configuration
  at connection setup, refuses invalid settings before any carrier read or write, writes the
  connection preface, client SETTINGS and stream-0 WINDOW_UPDATE in order before reading the
  server SETTINGS, acknowledges the server SETTINGS, enforces the configured receive window on
  received DATA, and keeps the default `Multiplexer.new` preface unchanged.

  Actor: an HTTP/2 client caller using the public `Http.H2.Multiplexer.newWithConfig` and
  `Multiplexer.new` over a scripted in-memory `Http.H2.Carrier`, then submitting requests and
  awaiting `Http.H2.StreamHandle` outcomes.

  Boundary: public `Http.H2.Multiplexer.newWithConfig`, `Multiplexer.new`,
  `Multiplexer.submit`, `StreamHandle.await`, `Http.H2.ReceiveWindowSettings`,
  `connectionPreface`, `clientSettingsFor`, `initialConnectionWindowUpdate?`, and the caller's
  `Carrier` read/write calls. No internal state transition or private field is named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `mux-rw-invalid-refused`: invalid receive settings return `.error (.unsupportedRequest ...)`
    with the validation detail and the carrier observes zero reads and zero writes.
  * `mux-rw-preface-and-order`: tuned settings write preface, SETTINGS with
    INITIAL_WINDOW_SIZE and the exact stream-0 WINDOW_UPDATE before the server SETTINGS is read,
    the server SETTINGS is acknowledged, a configured request completes, and a DATA frame above
    the configured stream receive window fails the handle with a typed flow-control error.
  * `mux-rw-default-new`: default `Multiplexer.new` writes the base preface and SETTINGS with no
    stream-0 WINDOW_UPDATE and completes a normal exchange.

  Why: the driver is the wire boundary for receive-window configuration; order, validation and
  default preservation are observable there and must not depend on internal state.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/h2/MultiplexerReceiveWindowContract.lean
-/
import Http.H2.Multiplexer
import Http.H2Driver
import Std.Sync.Mutex

open Http.H2

namespace H2MultiplexerReceiveWindowContract

/-! ## Scripted in-memory carrier -/

inductive GateOp where
  | read
  | write (bytes : ByteArray)

structure GateState where
  pending : ByteArray := ByteArray.empty
  eof : Bool := false
  writes : Array ByteArray := #[]
  reads : Nat := 0
  ops : Array GateOp := #[]

structure Gate where
  state : Std.Mutex GateState
  cv : Std.Condvar

def Gate.new (initial : ByteArray) : IO Gate := do
  let state ← Std.Mutex.new ({ pending := initial } : GateState)
  let cv ← Std.Condvar.new
  pure { state, cv }

def Gate.release (gate : Gate) (more : ByteArray) : IO Unit := do
  let _ ← gate.state.atomically do
    let state ← get
    set { state with pending := state.pending ++ more }
    gate.cv.notifyAll
  pure ()

def Gate.endOfStream (gate : Gate) : IO Unit := do
  let _ ← gate.state.atomically do
    let state ← get
    set { state with eof := true }
    gate.cv.notifyAll
  pure ()

def Gate.read (gate : Gate) (count : Nat) : IO (Except TransportError ByteArray) := do
  let _ ← gate.state.atomically do
    let state ← get
    set { state with
      reads := state.reads + 1
      ops := state.ops.push .read }
  gate.state.atomicallyOnce gate.cv
    (pred := do
      let state ← get
      pure (state.pending.size > 0 || state.eof))
    (k := do
      let state ← get
      if state.pending.size > 0 then
        let take := min count state.pending.size
        let chunk := state.pending.extract 0 take
        set { state with pending := state.pending.extract take state.pending.size }
        pure (.ok chunk)
      else
        pure (.ok ByteArray.empty))

def Gate.write (gate : Gate) (bytes : ByteArray) : IO (Except TransportError Unit) := do
  let _ ← gate.state.atomically do
    let state ← get
    set { state with
      writes := state.writes.push bytes
      ops := state.ops.push (.write bytes) }
  pure (.ok ())

def Gate.carrier (gate : Gate) : Carrier :=
  { write := gate.write, read := gate.read }

def Gate.writesSnapshot (gate : Gate) : IO (Array ByteArray) :=
  gate.state.atomically do pure (← get).writes

def Gate.readCount (gate : Gate) : IO Nat :=
  gate.state.atomically do pure (← get).reads

def Gate.opsSnapshot (gate : Gate) : IO (Array GateOp) :=
  gate.state.atomically do pure (← get).ops

def concatBytes (chunks : Array ByteArray) : ByteArray :=
  chunks.foldl (fun acc chunk => acc ++ chunk) ByteArray.empty

def writeBytesIn (ops : List GateOp) : ByteArray :=
  ops.foldl (fun acc op =>
    match op with
    | .write bytes => acc ++ bytes
    | .read => acc) ByteArray.empty

def firstReadIndex (ops : List GateOp) : Option Nat :=
  let rec go : Nat → List GateOp → Option Nat
    | _, [] => none
    | index, .read :: _ => some index
    | index, _ :: rest => go (index + 1) rest
  go 0 ops

/-! ## Frame fixtures -/

def encodeFrame (what : String) (frame : Codec.Frame) : IO ByteArray := do
  match Codec.encode frame with
  | .ok bytes => pure bytes
  | .error error =>
    throw (IO.userError s!"{what}: fixture frame did not encode: {reprStr error}")

def settingsBytes (what : String) (settings : Array Codec.Settings.Setting) : IO ByteArray := do
  match Codec.Settings.frame settings with
  | .error error =>
    throw (IO.userError s!"{what}: fixture SETTINGS did not frame: {reprStr error}")
  | .ok frame => encodeFrame what frame

def headerField (name value : String) : Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def encodeBlock (fields : Array Codec.Hpack.HeaderField) : ByteArray :=
  (Codec.Hpack.encodeHeaderList fields Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

def headersFrame (streamId : UInt32) (block : ByteArray) (endStream endHeaders : Bool) :
    Codec.Frame :=
  let flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
  let flags := if endHeaders then Codec.Flags.union flags Codec.Flags.endHeaders else flags
  { frameType := .headers, flags, streamId, payload := block }

def dataFrame (streamId : UInt32) (bytes : ByteArray) (endStream : Bool) : Codec.Frame :=
  { frameType := .data
    flags := if endStream then Codec.Flags.endStream else Codec.Flags.none
    streamId
    payload := bytes }

def responseBytes (streamId : UInt32) (body : ByteArray) : IO ByteArray := do
  let headBlock := encodeBlock
    #[headerField ":status" "200",
      headerField "content-type" "application/octet-stream"]
  let head ← encodeFrame "response head" (headersFrame streamId headBlock false true)
  let data ← encodeFrame "response data" (dataFrame streamId body true)
  pure (head ++ data)

def requestFor (path : String) : Http.Request :=
  { url := { scheme := "http", host := "h2.test", path } }

def serverSettings : IO ByteArray :=
  settingsBytes "server settings" #[{ id := .maxFrameSize, value := 16384 }]

def tunedSettings : ReceiveWindowSettings :=
  { initialStreamWindowSize := 262144
    connectionReceiveWindow := 1048576
    windowUpdateThreshold := 65536 }

/-! ## Reporting -/

def pass (label : String) : IO Bool := do
  IO.println s!"PASS {label}"
  (← IO.getStdout).flush
  pure true

def fail (label detail : String) : IO Bool := do
  IO.println s!"FAIL {label}: {detail}"
  (← IO.getStdout).flush
  pure false

def bytesEq (a b : ByteArray) : Bool := a.toList == b.toList

def bytesPrefix (head whole : ByteArray) : Bool :=
  whole.size >= head.size && bytesEq head (whole.extract 0 head.size)

def containsSubstring (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat ('0'.toNat + n) else Char.ofNat ('a'.toNat + n - 10)

def bytesHex (bytes : ByteArray) : String :=
  String.ofList (bytes.toList.flatMap fun byte =>
    [hexDigit (byte.toNat / 16), hexDigit (byte.toNat % 16)])

def handshakeOrderFailures (ops : Array GateOp) (expectedPrefix ack : ByteArray) :
    List String :=
  match firstReadIndex ops.toList with
  | none => ["no carrier read was observed"]
  | some index =>
      let before := writeBytesIn (ops.toList.take index)
      let after := writeBytesIn (ops.toList.drop (index + 1))
      (if bytesEq before expectedPrefix then []
       else
         [s!"writes before the first carrier read: expected {bytesHex expectedPrefix}, got {bytesHex before}"])
      ++ (if bytesEq after ack then []
          else
            [s!"writes after the first carrier read: expected server SETTINGS ack "
              ++ s!"{bytesHex ack}, got {bytesHex after}"])

def flowControlOutcome (outcome : Except StreamError Result) : Bool :=
  match outcome with
  | .error (.protocol (.flowControl _)) => true
  | _ => false

def okBodyOutcome (expectedBody : ByteArray) (outcome : Except StreamError Result) : Bool :=
  match outcome with
  | .ok result => result.status.code == 200 && bytesEq expectedBody result.body
  | .error _ => false

def outcomeTag : Except StreamError Result → String
  | .ok result => s!"ok(status={result.status.code},body={bytesHex result.body})"
  | .error error => s!"error({reprStr error})"

/-! ## Row 1 — mux-rw-invalid-refused -/

def invalidRefusedCase : IO Bool := do
  let label := "mux-rw-invalid-refused"
  let gate ← Gate.new (← serverSettings)
  let invalid : ReceiveWindowSettings := { initialStreamWindowSize := 0 }
  match ← Multiplexer.newWithConfig invalid (Gate.carrier gate) with
  | .error (.unsupportedRequest detail) => do
    let reads ← Gate.readCount gate
    let writes ← Gate.writesSnapshot gate
    let detailsOk :=
      containsSubstring detail "initialStreamWindowSize"
        && containsSubstring detail "0"
    if writes.isEmpty && reads == 0 && detailsOk then pass label
    else
      fail label
        (s!"expected zero writes and reads and detail naming initialStreamWindowSize 0, "
          ++ s!"got writes={writes.size} reads={reads} detail={reprStr detail}")
  | .error error =>
    fail label s!"expected .error (.unsupportedRequest detail), got .error {reprStr error}"
  | .ok _ =>
    fail label "expected .error (.unsupportedRequest detail), got .ok"

/-! ## Row 2 — mux-rw-preface-and-order -/

def tunedPrefaceBytes : IO ByteArray := do
  let settingsPart ← match Codec.Settings.frame (clientSettingsFor tunedSettings) with
    | .error error =>
      throw (IO.userError s!"tuned client SETTINGS fixture failed: {reprStr error}")
    | .ok frame =>
      match Codec.encode frame with
      | .error error =>
        throw (IO.userError s!"tuned client SETTINGS encode failed: {reprStr error}")
      | .ok bytes => pure bytes
  let updatePart ← match initialConnectionWindowUpdate? tunedSettings with
    | none => throw (IO.userError "tuned settings produced no initial connection WINDOW_UPDATE")
    | some frame => encodeFrame "tuned stream-0 WINDOW_UPDATE" frame
  pure (connectionPreface ++ settingsPart ++ updatePart)

def prefaceAndOrderCase : IO Bool := do
  let label := "mux-rw-preface-and-order"
  -- Setup: handshake writes preface, SETTINGS and stream-0 WINDOW_UPDATE before reading the
  -- server SETTINGS, then acknowledge the server SETTINGS.
  let gate ← Gate.new (← serverSettings)
  match ← Multiplexer.newWithConfig tunedSettings (Gate.carrier gate) with
  | .error error => fail label s!"newWithConfig refused valid settings: {reprStr error}"
  | .ok mux => do
      let writes ← Gate.writesSnapshot gate
      let ops ← Gate.opsSnapshot gate
      let handshakeBytes := concatBytes writes
      let expectedPrefix ← tunedPrefaceBytes
      let ackBytes ← encodeFrame "server SETTINGS ack" Codec.Settings.ackFrame
      let expectedHandshake := expectedPrefix ++ ackBytes
      let orderFailures := handshakeOrderFailures ops expectedPrefix ackBytes
      if !bytesEq handshakeBytes expectedHandshake then
        fail label
          (s!"handshake wire bytes mismatch: expected {expectedHandshake.size} bytes "
            ++ s!"{bytesHex expectedHandshake}, got {handshakeBytes.size} bytes "
            ++ s!"{bytesHex handshakeBytes}")
      else if !orderFailures.isEmpty then
        fail label
          (s!"carrier read/write order mismatch: {String.intercalate "; " orderFailures}")
      else do
        -- A configured request completes over the scripted carrier.
        match ← Multiplexer.submit mux (requestFor "/configured") with
        | .error error => fail label s!"submit refused: {reprStr error}"
        | .ok handle => do
            let body := "configured-response".toUTF8
            Gate.release gate (← responseBytes 1 body)
            let outcome ← handle.await
            Gate.endOfStream gate
            if !okBodyOutcome body outcome then
              fail label s!"configured request did not complete with exact body: {outcomeTag outcome}"
            else do
              -- A DATA frame above the configured stream receive window fails the handle typed.
              let smallGate ← Gate.new (← serverSettings)
              let smallSettings : ReceiveWindowSettings :=
                { initialStreamWindowSize := 1000
                  connectionReceiveWindow := 65535
                  windowUpdateThreshold := 0 }
              match ← Multiplexer.newWithConfig smallSettings (Gate.carrier smallGate) with
              | .error error =>
                  Gate.endOfStream smallGate
                  fail label s!"small-window setup refused: {reprStr error}"
              | .ok smallMux => do
                  match ← Multiplexer.submit smallMux (requestFor "/over-window") with
                  | .error error =>
                      fail label s!"small-window submit refused: {reprStr error}"
                  | .ok smallHandle => do
                      let headBlock := encodeBlock
                        #[headerField ":status" "200",
                          headerField "content-type" "application/octet-stream"]
                      let head ← encodeFrame "small head" (headersFrame 1 headBlock false true)
                      let payload := ByteArray.mk (Array.replicate 1200 (65 : UInt8))
                      let data ← encodeFrame "small over-window data"
                        (dataFrame 1 payload true)
                      Gate.release smallGate (head ++ data)
                      let overOutcome ← smallHandle.await
                      Gate.endOfStream smallGate
                      if flowControlOutcome overOutcome then pass label
                      else
                        fail label
                          s!"over-window DATA expected typed flow-control error, got {outcomeTag overOutcome}"

/-! ## Row 3 — mux-rw-default-new -/

def defaultNewCase : IO Bool := do
  let label := "mux-rw-default-new"
  let gate ← Gate.new (← serverSettings)
  match ← Multiplexer.new (Gate.carrier gate) with
  | .error error => fail label s!"Multiplexer.new refused: {reprStr error}"
  | .ok mux => do
      let writes ← Gate.writesSnapshot gate
      let handshakeBytes := concatBytes writes
      let settingsPart ← settingsBytes "default client settings" clientSettings
      let ackBytes ← encodeFrame "default server SETTINGS ack" Codec.Settings.ackFrame
      let expectedHandshake := connectionPreface ++ settingsPart ++ ackBytes
      if !bytesEq handshakeBytes expectedHandshake then
        fail label
          (s!"default handshake bytes mismatch: expected {expectedHandshake.size} bytes "
            ++ s!"{bytesHex expectedHandshake}, got {handshakeBytes.size} bytes "
            ++ s!"{bytesHex handshakeBytes}")
      else do
        -- There is no stream-0 WINDOW_UPDATE after the client SETTINGS: the exact byte
        -- equality above already proves no extra frame, and the base client SETTINGS has no
        -- INITIAL_WINDOW_SIZE.
        let settingsOk := !(clientSettings.any fun setting => setting.id == .initialWindowSize)
        match ← Multiplexer.submit mux (requestFor "/default") with
        | .error error => do
            let _ ← fail label s!"submit refused: {reprStr error}"
            pure false
        | .ok handle => do
            let body := "default-ok".toUTF8
            Gate.release gate (← responseBytes 1 body)
            let outcome ← handle.await
            Gate.endOfStream gate
            let okBody := okBodyOutcome body outcome
            if settingsOk && okBody then pass label
            else
              fail label
                (s!"default exchange: settingsOk={settingsOk} outcome={outcomeTag outcome}")

end H2MultiplexerReceiveWindowContract

open H2MultiplexerReceiveWindowContract

def main : IO Unit := do
  let ok1 ← invalidRefusedCase
  let ok2 ← prefaceAndOrderCase
  let ok3 ← defaultNewCase
  if ok1 && ok2 && ok3 then
    IO.println "MultiplexerReceiveWindowContract: all assertions passed"
  else
    throw (IO.userError "MultiplexerReceiveWindowContract: at least one assertion failed")
