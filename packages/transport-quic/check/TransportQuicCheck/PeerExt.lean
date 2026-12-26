import TransportQuicCheck
import TransportQuicCheck.Support
import TransportQuic
import QuicDriver
import QuicCrypto
import Http.H3
import LeanIn

/-!
# Check-owned scripted HTTP/3 peer for slice-5 adapter contracts

Test-only HTTP/3 server over `QuicDriver.Server`, never exported from `TransportQuic`. It mirrors
`Peer.lean` (minimal server, three server unidirectional streams, request decoding) and adds the
modes the slice-5 contracts need:

* per-path (or default) response scripts, with named response-start gates and global "start after
  N observed requests" gating (`startAfterRequests`) plus an explicit release;
* dynamic QPACK response encoding: the peer opens the server QPACK encoder stream, sends
  `Set Dynamic Table Capacity` and insert instructions with the pure `Http.H3.Qpack.Encoder`
  helpers, and builds a response field section whose prefix names the required insert count and
  whose body mixes static/literal lines with indexed dynamic lines. With `sendHeadBeforeInserts`
  the blocked HEADERS field section is sent before the insert instructions, so the client's
  decoder must hold it blocked and resolve it from the encoder stream when the inserts arrive;
* per-chunk gating and signals for deterministic interleaving / pause points;
* control actions callable from the scenario: `sendGoAway`, `resetRequestStream`,
  `stopSendingRequestStream`, `closeConnectionApplication`, `closeConnectionTransport`;
* observations of decoded requests (including partial requests before FIN), client control
  SETTINGS, client decoder-stream instructions, wire resets/STOP_SENDING seen on request streams
  and stream send attempts, per-stream response head/chunk/uncompleted/bytes observations,
  dynamic inserts sent, GOAWAY sent, and the connection close record.

Wire ids follow QUIC: server-initiated unidirectional streams are 3/7/11 (control, QPACK encoder,
QPACK decoder), client-initiated unidirectional streams 2/6/10, client-initiated bidirectional
request streams 0/4/8/…
-/

namespace TransportQuicCheck
namespace PeerExt

/-! ## Scripts, configuration, and observation -/

/-- One decoded or partially decoded client request observed by the peer. `complete` becomes
true when the request stream reaches FIN. -/
structure PeerExtRequest where
  streamId : Nat
  fields : Array Http.H3.Field := #[]
  body : ByteArray := ByteArray.empty
  trailers : Array Http.H3.Field := #[]
  complete : Bool := false
  deriving BEq

/-- The scripted response for one request path. Gates are named one-shot gates on the peer:
`responseGate` holds the response before its head, `insertGate` holds dynamic inserts (after the
blocked head when `sendHeadBeforeInserts`), `bodyChunkGates[i]` holds chunk `i`, and
`afterHeadSignal` / `chunkSignals[i]` signal a gate when that point is reached. -/
structure PeerExtScript where
  status : Nat := 200
  headers : Array Http.H3.Field := #[]
  /-- Dynamic-table capacity to set on the server QPACK encoder stream (default 220, as in
  RFC 9204 Appendix B.2). -/
  dynamicCapacity : Nat := 220
  /-- Dynamic entries inserted, in order, with `Insert Without Name Reference`. Absolute index 0
  is the first insert of the connection. -/
  dynamicInserts : Array (ByteArray × ByteArray) := #[]
  /-- Absolute dynamic-table indices appended to the response head as indexed dynamic field
  lines (T=0, relative to the section base). -/
  dynamicHeaders : Array Nat := #[]
  /-- Send the response HEADERS before the dynamic inserts (a blocked response field section). -/
  sendHeadBeforeInserts : Bool := false
  /-- Hold the response before starting it until this named gate is released. -/
  responseGate : Option String := none
  /-- Hold the dynamic inserts until this named gate is released. -/
  insertGate : Option String := none
  /-- Signal this named gate once the response head has been written and flushed. -/
  afterHeadSignal : Option String := none
  bodyChunks : Array ByteArray := #[]
  bodyChunkGates : Array (Option String) := #[]
  chunkSignals : Array (Option String) := #[]
  trailers : Array Http.H3.Field := #[]
  deriving BEq

/-- Configuration of one scripted check peer. Transport parameters bound the peer's receive
windows for client request bodies; `serverSendBufferBytes` bounds the server's per-stream send
buffer used for response backpressure. -/
structure PeerExtConfig where
  alpn : List Quic.Bytes := ["h3".toUTF8.toList]
  idleTimeoutMs : Nat := 30000
  maxData : Nat := 1048576
  maxStreamDataBidiLocal : Nat := 65536
  maxStreamDataBidiRemote : Nat := 65536
  maxStreamDataUni : Nat := 65536
  maxStreamsBidi : Nat := 16
  maxStreamsUni : Nat := 8
  serverSendBufferBytes : Nat := 16384
  /-- The client's advertised `SETTINGS_QPACK_MAX_TABLE_CAPACITY`, used to encode the field
  section's Required Insert Count residue exactly as the client decoder expects. -/
  clientQpackMaxTableCapacity : Nat := 4096
  settings : Array Http.H3.Settings.Setting := #[
    { id := .qpackMaxTableCapacity, value := 4096 },
    { id := .qpackBlockedStreams, value := 16 }]
  /-- Start responses only after this many complete requests have been observed, or after
  `releaseResponses`; 0 starts immediately. -/
  startAfterRequests : Nat := 0
  defaultResponse : PeerExtScript := {}
  responses : Array (String × PeerExtScript) := #[]

/-- Everything the scripted peer observed. -/
structure PeerExtObservation where
  clientControlStreamId : Option Nat := none
  clientControlSeen : Bool := false
  clientSettings : Array Http.H3.Settings.Setting := #[]
  clientEncoderStreamId : Option Nat := none
  clientDecoderStreamId : Option Nat := none
  requestStreams : Array PeerExtRequest := #[]
  /-- RESET_STREAM codes observed on request streams (from reads or stream send attempts). -/
  resets : Array (Nat × Nat) := #[]
  /-- STOP_SENDING codes observed through stream send attempts. -/
  stops : Array (Nat × Nat) := #[]
  /-- RESET_STREAM/STOP_SENDING the peer itself sent on request streams. -/
  serverResets : Array (Nat × Nat) := #[]
  serverStops : Array (Nat × Nat) := #[]
  clientDecoderInstructions : Array Http.H3.Qpack.Decoder.DecoderInstruction := #[]
  requestCount : Nat := 0
  responseHeadSent : Array Nat := #[]
  responseChunksStarted : Array (Nat × Nat) := #[]
  responseChunksSent : Array (Nat × Nat) := #[]
  responseBytesSent : Array (Nat × Nat) := #[]
  responseCompleted : Array Nat := #[]
  dynamicInsertsSent : Array String := #[]
  goAwaySent : Option Nat := none
  /-- Ordered wire-mode log entries: `head-sent:<sid>`, `insert-sent:<sid>:<name>`,
  `chunk-start:<sid>:<i>`, `chunk-sent:<sid>:<i>`, `trailers-sent:<sid>`,
  `response-complete:<sid>`, `reset:<sid>:<code>`, `stop:<sid>:<code>`,
  `goaway-sent:<id>`, `server-reset:<sid>:<code>`, `server-stop:<sid>:<code>`. -/
  wireLog : Array String := #[]
  connectionClosed : Bool := false
  closeCode : Option Nat := none
  closeSource : Option String := none
  closeDetail : Option String := none
  error : Option String := none
  deriving BEq

/-! ## Gates and shared state -/

private def capturePush : IOAsync (LeanIn.Task.Item → BaseIO Unit) :=
  ⟨fun k ctx =>
    match ctx.ownerWake? with
    | some push =>
        k (.ok (fun item => do
          let _ ← push item
          pure ())) ctx
    | none =>
        k (.ok (fun item => do
          ctx.resume item)) ctx⟩

private def awaitJoinUnit (cell : LeanIn.Task.Join Unit) : IOAsync Unit :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx (fun _ ctx' => k (.ok ()) ctx')⟩

private structure Waiter where
  cell : LeanIn.Task.Join Unit
  push : LeanIn.Task.Item → BaseIO Unit

private def resolveWaiters (waiters : List Waiter) : IO Unit := do
  for waiter in waiters do
    LeanIn.Task.Join.resolve waiter.cell waiter.push ()

private structure GateState where
  signalled : Bool := false
  waiters : List Waiter := []

private structure Gate where
  state : Std.Mutex GateState

private def Gate.new : IO Gate := do
  pure { state := ← Std.Mutex.new {} }

private def Gate.signal (gate : Gate) : IO Unit := do
  let waiters ← gate.state.atomically do
    let st ← get
    set { st with signalled := true, waiters := [] }
    pure st.waiters
  resolveWaiters waiters

private def Gate.await (gate : Gate) : IOAsync Unit := do
  let push ← capturePush
  let cell ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let ready ← liftIO (gate.state.atomically do
    let st ← get
    if st.signalled then pure true
    else
      set { st with waiters := st.waiters ++
        [({ cell := cell, push := push } : Waiter)] }
      pure false)
  if ready then pure () else awaitJoinUnit cell

/-- A counting gate with a release flag: resolves waiters when the count reaches their target
or the gate is explicitly released. -/
private structure CountState where
  count : Nat := 0
  released : Bool := false
  waiters : List (Nat × Waiter) := []

private structure CountGate where
  state : Std.Mutex CountState

private def CountGate.new : IO CountGate := do
  pure { state := ← Std.Mutex.new {} }

private def CountGate.increment (gate : CountGate) (amount : Nat := 1) : IO Unit := do
  let waiters ← gate.state.atomically do
    let st ← get
    let next := st.count + amount
    let (wake, keep) :=
      st.waiters.partition (fun entry => entry.1 <= next || st.released)
    set { st with count := next, waiters := keep }
    pure (wake.map (fun entry => entry.2))
  resolveWaiters waiters

private def CountGate.release (gate : CountGate) : IO Unit := do
  let waiters ← gate.state.atomically do
    let st ← get
    set { st with released := true, waiters := [] }
    pure (st.waiters.map (fun entry => entry.2))
  resolveWaiters waiters

private def CountGate.await (gate : CountGate) (target : Nat) : IOAsync Unit := do
  let push ← capturePush
  let cell ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let ready ← liftIO (gate.state.atomically do
    let st ← get
    if st.count >= target || st.released then pure true
    else
      set { st with waiters := st.waiters ++
        [(target, ({ cell := cell, push := push } : Waiter))] }
      pure false)
  if ready then pure () else awaitJoinUnit cell

private structure LockState where
  held : Bool := false
  waiters : List Waiter := []

/-- Cooperative lock held across an `IOAsync` action (dynamic QPACK encoder-stream updates);
waiters park on joins instead of blocking the carrier lane. -/
private structure AsyncLock where
  state : Std.Mutex LockState

private def AsyncLock.new : IO AsyncLock := do
  pure { state := ← Std.Mutex.new {} }

private partial def AsyncLock.acquire (lock : AsyncLock) : IOAsync Unit := do
  let push ← capturePush
  let cell ← liftIO (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let acquired ← liftIO (lock.state.atomically do
    let st ← get
    if st.held then
      set { st with waiters := st.waiters ++
        [({ cell := cell, push := push } : Waiter)] }
      pure false
    else
      set { st with held := true }
      pure true)
  if acquired then pure ()
  else
    awaitJoinUnit cell
    AsyncLock.acquire lock

private def AsyncLock.release (lock : AsyncLock) : IOAsync Unit := do
  let waiters ← liftIO (lock.state.atomically do
    let st ← get
    set { st with held := false, waiters := [] }
    pure st.waiters)
  liftIO (resolveWaiters waiters)

private def AsyncLock.withLock (lock : AsyncLock) {α : Type} (action : IOAsync α) :
    IOAsync α := do
  AsyncLock.acquire lock
  try
    let result ← action
    lock.release
    pure result
  catch error =>
    lock.release
    throw error

private structure ExtSession where
  conn : QuicDriver.ConnectionHandle
  control : QuicDriver.StreamHandle
  encoder : QuicDriver.StreamHandle
  decoder : QuicDriver.StreamHandle

private structure DynamicState where
  capacitySet : Bool := false
  capacity : Nat := 0
  insertCount : Nat := 0

private structure ExtShared where
  config : PeerExtConfig
  report : Std.Mutex PeerExtObservation
  sessions : IO.Ref (List ExtSession)
  requestStreams : IO.Ref (List (Nat × QuicDriver.StreamHandle))
  gates : Std.Mutex (List (String × Gate))
  requestGate : CountGate
  requestProgressGate : CountGate
  connectionClosedGate : CountGate
  dynamicLock : AsyncLock
  dynamicState : IO.Ref DynamicState

/-- A running extended check peer. -/
structure PeerExtHandle where
  server : QuicDriver.ServerHandle
  addr : Std.Net.SocketAddress
  shared : ExtShared
  connections : IO.Ref (List QuicDriver.ConnectionHandle)

/-! ## Shared helpers -/

private def varintOf (value : Nat) : Quic.Varint :=
  match Quic.Varint.ofNat? value with
  | .ok encoded => encoded
  | .error _ => ⟨0, by decide⟩

private def fieldOfText (name value : String) : Http.H3.Field :=
  { name := name.toUTF8, value := value.toUTF8 }

private def setPeerError (shared : ExtShared) (message : String) : IOAsync Unit :=
  liftIO (shared.report.atomically do
    modify fun observation =>
      { observation with
        error := match observation.error with
          | some existing => some (existing ++ "; " ++ message)
          | none => some message })

private def getGate (shared : ExtShared) (name : String) : IO Gate := do
  let found? ← shared.gates.atomically do
    pure ((← get).find? (fun entry => entry.1 == name))
  match found? with
  | some (_, gate) => pure gate
  | none =>
      let gate ← Gate.new
      shared.gates.atomically do
        let gates ← get
        match gates.find? (fun entry => entry.1 == name) with
        | some (_, existing) => pure existing
        | none =>
            set ((name, gate) :: gates)
            pure gate

private def awaitGateShared (shared : ExtShared) (name : String) : IOAsync Unit := do
  let gate ← liftIO (getGate shared name)
  gate.await

private def signalGateShared (shared : ExtShared) (name : String) : IOAsync Unit := do
  let gate ← liftIO (getGate shared name)
  liftIO (gate.signal)

private def encodeFrameBytes (frame : Http.H3.Frame.Frame) : IOAsync ByteArray := do
  match Http.H3.Frame.encode frame 1048576 with
  | .ok bytes => pure bytes
  | .error error => throw (.userError s!"peerExt encode frame: {error.describe}")

private def encodeStaticSection (fields : Array Http.H3.Field) : IOAsync ByteArray := do
  match Http.H3.Qpack.Encoder.encodeFieldSection fields with
  | .ok bytes => pure bytes
  | .error error => throw (.userError s!"peerExt encode field section: {error.describe}")

/-- Encode a field section with a dynamic prefix and optional indexed dynamic lines appended
after the pure static/literal encoding of `fields`. `required` is the Required Insert Count and
`base` is the section Base; dynamic reference `abs` is encoded relative to `base`. -/
private def encodeDynamicSection (fields : Array Http.H3.Field) (dynamicRefs : Array Nat)
    (required base maxCapacity : Nat) : IOAsync ByteArray := do
  let staticBytes ← encodeStaticSection fields
  if staticBytes.size < 2 then
    throw (.userError "peerExt: static field-section encoding lost its two-octet prefix")
  let body := staticBytes.extract 2 staticBytes.size
  let encodedRequired ←
    match Http.H3.Qpack.Table.encodeRequiredInsertCount maxCapacity required with
    | .ok value => pure value
    | .error error =>
        throw (.userError s!"peerExt required insert count: {Http.H3.Qpack.Table.Error.describe error}")
  let prefixBytes ←
    match Http.H3.Qpack.Prefix.encode 0x00 8 encodedRequired with
    | .ok bytes => pure bytes
    | .error error =>
        throw (.userError s!"peerExt field-section prefix: {Http.H3.Qpack.Prefix.Error.describe error}")
  let prefixBytes ←
    match Http.H3.Qpack.Prefix.encodeAppend prefixBytes 0x00 7 0 with
    | .ok bytes => pure bytes
    | .error error =>
        throw (.userError s!"peerExt delta-base prefix: {Http.H3.Qpack.Prefix.Error.describe error}")
  let mut out := prefixBytes ++ body
  for absIndex in dynamicRefs do
    if absIndex >= required then
      throw (.userError
        s!"peerExt: dynamic index {absIndex} is not below required insert count {required}")
    let relative := base - absIndex - 1
    let line ←
      match Http.H3.Qpack.Prefix.encode 0x80 6 relative with
      | .ok bytes => pure bytes
      | .error error =>
          throw (.userError s!"peerExt dynamic field line: {Http.H3.Qpack.Prefix.Error.describe error}")
    out := out ++ line
  pure out

private def bumpBytes (entries : Array (Nat × Nat)) (sid bytes : Nat) : Array (Nat × Nat) :=
  match entries.findIdx? (fun entry => entry.1 == sid) with
  | some index =>
      let current := entries[index]!.2
      entries.set! index (sid, current + bytes)
  | none => entries.push (sid, bytes)

private def scriptFor (config : PeerExtConfig) (fields : Array Http.H3.Field) : PeerExtScript :=
  let path? := fields.findSome? fun field =>
    if String.fromUTF8! field.name == ":path" then
      some (String.fromUTF8! field.value)
    else
      none
  match path? with
  | some path =>
      match config.responses.find? (fun entry => entry.1 == path) with
      | some (_, script) => script
      | none => config.defaultResponse
  | none => config.defaultResponse

/-! ## Stream writes with typed terminal recording -/

private def noteStreamSendError (shared : ExtShared) (sid : Nat)
    (error : QuicDriver.DriverError) : IOAsync Unit := do
  match error with
  | .streamReset code =>
      liftIO (shared.report.atomically do
        modify fun observation =>
          { observation with
            resets := observation.resets.push (sid, code)
            wireLog := observation.wireLog.push s!"send-reset:{sid}:{code}" })
  | .streamStopped code =>
      liftIO (shared.report.atomically do
        modify fun observation =>
          { observation with
            stops := observation.stops.push (sid, code)
            wireLog := observation.wireLog.push s!"send-stop:{sid}:{code}" })
  | .engine (.stream .flowControlExceeded) =>
      liftIO (shared.report.atomically do
        modify fun observation =>
          { observation with
            wireLog := observation.wireLog.push s!"send-flow-control:{sid}" })
  | .engine .connectionClosed | .handleClosed | .idleTimeout | .streamClosed =>
      liftIO (shared.report.atomically do
        modify fun observation =>
          { observation with wireLog := observation.wireLog.push s!"stream-closed:{sid}" })
  | other =>
      setPeerError shared s!"send on stream {sid}: {reprStr other}"

/-- Buffer and flush `bytes` on `stream`; returns false after recording the typed refusal. -/
private def sendRaw (shared : ExtShared) (stream : QuicDriver.StreamHandle) (sid : Nat)
    (bytes : ByteArray) : IOAsync Bool := do
  match ← captureDriver (QuicDriver.StreamHandle.writeBytes stream bytes) with
  | .error error => noteStreamSendError shared sid error; pure false
  | .ok () =>
      match ← captureDriver (QuicDriver.StreamHandle.flush stream) with
      | .error error => noteStreamSendError shared sid error; pure false
      | .ok () => pure true

private def finishPeerStream (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (sid : Nat) : IOAsync Bool := do
  match ← captureDriver (QuicDriver.StreamHandle.finish stream) with
  | .ok () => pure true
  | .error error => noteStreamSendError shared sid error; pure false

private def sendResponseHead (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (sid : Nat) (fieldSection : ByteArray) : IOAsync Bool := do
  let frame ← encodeFrameBytes (Http.H3.Frame.headers fieldSection)
  let ok ← sendRaw shared stream sid frame
  if ok then
    liftIO (shared.report.atomically do
      modify fun observation =>
        { observation with
          responseHeadSent := observation.responseHeadSent.push sid
          wireLog := observation.wireLog.push s!"head-sent:{sid}" })
  pure ok

private partial def sendResponseChunksGo (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (sid : Nat) (gates : Array (Option String)) (signals : Array (Option String))
    (chunks : Array ByteArray) (index : Nat) : IOAsync Bool := do
  if index >= chunks.size then pure true
  else
    let chunk := chunks[index]!
    if chunk.size == 0 then
      sendResponseChunksGo shared stream sid gates signals chunks (index + 1)
    else
      match gates[index]? with
      | some (some gateName) => awaitGateShared shared gateName
      | _ => pure ()
      liftIO (shared.report.atomically do
        modify fun observation =>
          { observation with
            responseChunksStarted := observation.responseChunksStarted.push (sid, index)
            wireLog := observation.wireLog.push s!"chunk-start:{sid}:{index}" })
      let frame ← encodeFrameBytes (Http.H3.Frame.data chunk)
      let ok ← sendRaw shared stream sid frame
      if ok then
        liftIO (shared.report.atomically do
          modify fun observation =>
            { observation with
              responseChunksSent := observation.responseChunksSent.push (sid, index)
              responseBytesSent := bumpBytes observation.responseBytesSent sid chunk.size
              wireLog := observation.wireLog.push s!"chunk-sent:{sid}:{index}" })
        match signals[index]? with
        | some (some signalName) => signalGateShared shared signalName
        | _ => pure ()
        sendResponseChunksGo shared stream sid gates signals chunks (index + 1)
      else pure false

private def finishScriptedResponse (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (sid : Nat) (script : PeerExtScript) : IOAsync Unit := do
  let trailersOk ←
    if script.trailers.size > 0 then
      let fieldSection ← encodeStaticSection script.trailers
      let frame ← encodeFrameBytes (Http.H3.Frame.headers fieldSection)
      let ok ← sendRaw shared stream sid frame
      if ok then
        liftIO (shared.report.atomically do
          modify fun observation =>
            { observation with wireLog := observation.wireLog.push s!"trailers-sent:{sid}" })
      pure ok
    else pure true
  if trailersOk then
    let finished ← finishPeerStream shared stream sid
    if finished then
      liftIO (shared.report.atomically do
        modify fun observation =>
          { observation with
            responseCompleted := observation.responseCompleted.push sid
            wireLog := observation.wireLog.push s!"response-complete:{sid}" })

/-- Send capacity and dynamic insert instructions on the server QPACK encoder stream while the
caller holds `dynamicLock`. Returns the next dynamic state, or the unchanged state on failure. -/
private def sendDynamicInsertsLocked (shared : ExtShared) (encoder : QuicDriver.StreamHandle)
    (sid : Nat) (script : PeerExtScript) (state : DynamicState) :
    IOAsync (Bool × DynamicState) := do
  let mut payload := ByteArray.empty
  let mut next := state
  if !state.capacitySet || state.capacity != script.dynamicCapacity then
    match Http.H3.Qpack.Encoder.encodeSetCapacity script.dynamicCapacity with
    | .error error =>
        throw (.userError s!"peerExt encode set capacity: {Http.H3.Qpack.Encoder.Error.describe error}")
    | .ok bytes =>
        payload := payload ++ bytes
        next := { next with capacitySet := true, capacity := script.dynamicCapacity }
  for entry in script.dynamicInserts do
    match Http.H3.Qpack.Encoder.encodeInsertWithoutNameReference entry.1 entry.2 with
    | .error error =>
        throw (.userError s!"peerExt encode insert: {Http.H3.Qpack.Encoder.Error.describe error}")
    | .ok bytes =>
        payload := payload ++ bytes
        next := { next with insertCount := next.insertCount + 1 }
  if payload.size > 0 then
    let ok ← sendRaw shared encoder sid payload
    if ok then pure (true, next) else pure (false, state)
  else pure (true, next)

/-- Send a dynamic-QPACK scripted response under the encoder lock. -/
private def sendDynamicScriptResponse (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (encoder : QuicDriver.StreamHandle) (sid : Nat) (script : PeerExtScript) : IOAsync Bool := do
  shared.dynamicLock.withLock do
    let state ← liftIO (shared.dynamicState.get)
    let base := state.insertCount
    let required := base + script.dynamicInserts.size
    let headFields := #[fieldOfText ":status" (toString script.status)] ++ script.headers
    let headSection ← encodeDynamicSection headFields script.dynamicHeaders required required
      shared.config.clientQpackMaxTableCapacity
    let doInserts : IOAsync Bool := do
      match script.insertGate with
      | some gateName => awaitGateShared shared gateName
      | none => pure ()
      let (ok, nextState) ← sendDynamicInsertsLocked shared encoder sid script state
      if ok then
        liftIO (shared.dynamicState.set nextState)
        liftIO (shared.report.atomically do
          modify fun observation =>
            { observation with
              dynamicInsertsSent := observation.dynamicInsertsSent
                ++ script.dynamicInserts.map (fun entry => String.fromUTF8! entry.1)
              wireLog := observation.wireLog
                ++ script.dynamicInserts.map (fun entry =>
                    s!"insert-sent:{sid}:{String.fromUTF8! entry.1}") })
      pure ok
    if script.sendHeadBeforeInserts then
      let headOk ← sendResponseHead shared stream sid headSection
      if !headOk then pure false
      else
        match script.afterHeadSignal with
        | some signalName => signalGateShared shared signalName
        | none => pure ()
        doInserts
    else
      let insertsOk ← doInserts
      if !insertsOk then pure false
      else
        let headOk ← sendResponseHead shared stream sid headSection
        if headOk then
          match script.afterHeadSignal with
          | some signalName => signalGateShared shared signalName
          | none => pure ()
        pure headOk

private def sendScriptedResponse (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (encoder : QuicDriver.StreamHandle) (sid : Nat) (script : PeerExtScript) : IOAsync Unit := do
  let hasDynamic := script.dynamicInserts.size > 0 || script.dynamicHeaders.size > 0
  let headOk ←
    if hasDynamic then
      sendDynamicScriptResponse shared stream encoder sid script
    else
      let fields := #[fieldOfText ":status" (toString script.status)] ++ script.headers
      let fieldSection ← encodeStaticSection fields
      let ok ← sendResponseHead shared stream sid fieldSection
      if ok then
        match script.afterHeadSignal with
        | some signalName => signalGateShared shared signalName
        | none => pure ()
      pure ok
  if headOk then
    let chunksOk ← sendResponseChunksGo shared stream sid script.bodyChunkGates
      script.chunkSignals script.bodyChunks 0
    if chunksOk then finishScriptedResponse shared stream sid script

/-! ## Request observation and parsing -/

private def publishRequest (shared : ExtShared) (request : PeerExtRequest) : IOAsync Unit := do
  let becameComplete ← liftIO do
    shared.report.atomically do
      let observation ← get
      let existing := observation.requestStreams.find?
        (fun entry => entry.streamId == request.streamId)
      let wasComplete := match existing with
        | some entry => entry.complete
        | none => false
      let updated :=
        if existing.isSome then
          observation.requestStreams.map (fun entry =>
            if entry.streamId == request.streamId then request else entry)
        else
          observation.requestStreams.push request
      let count :=
        if request.complete && !wasComplete then observation.requestCount + 1
        else observation.requestCount
      set { observation with requestStreams := updated, requestCount := count }
      pure (request.complete && !wasComplete)
  if becameComplete then liftIO (shared.requestGate.increment 1) else pure ()

private partial def parseFramesGo (buffer : ByteArray) (offset : Nat)
    (frames : Array Http.H3.Frame.Frame) :
    Array Http.H3.Frame.Frame × ByteArray :=
  if offset >= buffer.size then (frames, ByteArray.empty)
  else
    match Http.H3.Frame.decode buffer offset 1048576 with
    | .ok (frame, next) =>
        if next <= offset then (frames, buffer.extract offset buffer.size)
        else parseFramesGo buffer next (frames.push frame)
    | .error _ => (frames, buffer.extract offset buffer.size)

private partial def parseDecoderInstructions (buffer : ByteArray) (offset : Nat)
    (acc : Array Http.H3.Qpack.Decoder.DecoderInstruction) :
    Array Http.H3.Qpack.Decoder.DecoderInstruction × ByteArray :=
  if offset >= buffer.size then (acc, ByteArray.empty)
  else
    let first := buffer.get! offset
    let prefixBits := if (first &&& 0x80) != 0 then 7 else 6
    match Http.H3.Qpack.Prefix.decode buffer offset prefixBits with
    | .ok (value, next) =>
        if next <= offset then (acc, buffer.extract offset buffer.size)
        else
          let instruction : Http.H3.Qpack.Decoder.DecoderInstruction :=
            if (first &&& 0x80) != 0 then .sectionAcknowledgment value
            else if (first &&& 0xC0) == 0x40 then .streamCancellation value
            else .insertCountIncrement value
          parseDecoderInstructions buffer next (acc.push instruction)
    | .error _ => (acc, buffer.extract offset buffer.size)

private def decodeRequestSectionAt (streamId : Nat) (fieldBytes : ByteArray) :
    Except String (Array Http.H3.Field) :=
  match Http.H3.Qpack.Decoder.decodeFieldSection
      (Http.H3.Qpack.Decoder.new 0 0 none) streamId fieldBytes with
  | .ok result =>
      if result.blocked then .error "unexpected blocked request field section"
      else .ok result.fields
  | .error error => .error error.describe

private def applyRequestFrames (streamId : Nat) (frames : Array Http.H3.Frame.Frame)
    (head? : Option (Array Http.H3.Field)) (body : ByteArray)
    (trailers : Array Http.H3.Field) :
    Except String (Option (Array Http.H3.Field) × ByteArray × Array Http.H3.Field) := do
  let mut head? := head?
  let mut body := body
  let mut trailers := trailers
  for frame in frames do
    match Http.H3.Frame.resolvedType frame.frameType with
    | .headers =>
        let fieldBytes ← match Http.H3.Frame.decodeHeaders frame with
          | .ok bytes => pure bytes
          | .error error => throw error.describe
        let fields ← decodeRequestSectionAt streamId fieldBytes
        if head?.isNone then
          head? := some fields
        else
          trailers := trailers ++ fields
    | .data =>
        let payload ← match Http.H3.Frame.decodeData frame with
          | .ok payload => pure payload
          | .error error => throw error.describe
        body := body ++ payload
    | _ => pure ()
  pure (head?, body, trailers)

private inductive StreamEnd where
  | fin
  | reset (code : Nat)
  | stopped (code : Nat)
  | closed

/-! ## Request and client unidirectional stream handlers -/

private def recordReset (shared : ExtShared) (sid code : Nat) : IOAsync Unit :=
  liftIO (shared.report.atomically do
    modify fun observation =>
      { observation with
        resets := observation.resets.push (sid, code)
        wireLog := observation.wireLog.push s!"reset:{sid}:{code}" })

private def recordStop (shared : ExtShared) (sid code : Nat) : IOAsync Unit :=
  liftIO (shared.report.atomically do
    modify fun observation =>
      { observation with
        stops := observation.stops.push (sid, code)
        wireLog := observation.wireLog.push s!"stop:{sid}:{code}" })

private partial def readRequestLoop (shared : ExtShared)
    (stream : QuicDriver.StreamHandle) (sid : Nat)
    (buffer : ByteArray) (head? : Option (Array Http.H3.Field)) (body : ByteArray)
    (trailers : Array Http.H3.Field) :
    IOAsync (Option (Array Http.H3.Field) × ByteArray × Array Http.H3.Field × StreamEnd) := do
  let (frames, rest) := parseFramesGo buffer 0 #[]
  let (head?, body, trailers) ←
    match applyRequestFrames sid frames head? body trailers with
    | .ok result => pure result
    | .error message => throw (.userError s!"peerExt request stream {sid}: {message}")
  match head? with
  | some fields =>
      publishRequest shared
        { streamId := sid, fields := fields, body := body, trailers := trailers, complete := false }
  | none => pure ()
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      liftIO (shared.requestProgressGate.increment 1)
      let buffer := rest ++ bytes
      if fin then
        let (frames, leftover) := parseFramesGo buffer 0 #[]
        if leftover.size > 0 then
          throw (.userError s!"peerExt request stream {sid}: trailing incomplete frame octets")
        let (head?, body, trailers) ←
          match applyRequestFrames sid frames head? body trailers with
          | .ok result => pure result
          | .error message => throw (.userError s!"peerExt request stream {sid}: {message}")
        pure (head?, body, trailers, .fin)
      else if bytes.isEmpty then
        pure (head?, body, trailers, .closed)
      else
        readRequestLoop shared stream sid buffer head? body trailers
  | .ok (.reset code) =>
      recordReset shared sid code
      pure (head?, body, trailers, .reset code)
  | .ok (.stopped code) =>
      recordStop shared sid code
      pure (head?, body, trailers, .stopped code)
  | .error _ => pure (head?, body, trailers, .closed)

private def handleRequestStream (shared : ExtShared) (stream : QuicDriver.StreamHandle) :
    IOAsync Unit := do
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  let (head?, body, trailers, ending) ←
    readRequestLoop shared stream sid ByteArray.empty none ByteArray.empty #[]
  match ending with
  | .reset _ => pure ()
  | .stopped _ => pure ()
  | .closed => pure ()
  | .fin =>
      match head? with
      | none =>
          setPeerError shared s!"request stream {sid} ended without HEADERS"
      | some fields =>
          publishRequest shared
            { streamId := sid, fields := fields, body := body, trailers := trailers,
              complete := true }
          let script := scriptFor shared.config fields
          if shared.config.startAfterRequests > 0 then
            CountGate.await shared.requestGate shared.config.startAfterRequests
          match script.responseGate with
          | some gateName => awaitGateShared shared gateName
          | none => pure ()
          let sessions ← liftIO shared.sessions.get
          match sessions.find? (fun _ => true) with
          | some session =>
              sendScriptedResponse shared stream session.encoder sid script
          | none =>
              setPeerError shared s!"request stream {sid}: no server session to encode a response"

private partial def loopIgnore (stream : QuicDriver.StreamHandle) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      if fin || bytes.isEmpty then pure ()
      else loopIgnore stream
  | _ => pure ()

private def applyControlFrames (shared : ExtShared)
    (frames : Array Http.H3.Frame.Frame) : IOAsync Unit := do
  for frame in frames do
    match Http.H3.Frame.resolvedType frame.frameType with
    | .settings =>
        match Http.H3.Frame.decodeSettings frame with
        | .ok settings =>
            liftIO (shared.report.atomically do
              modify fun observation =>
                { observation with clientControlSeen := true, clientSettings := settings })
        | .error error =>
            setPeerError shared s!"client SETTINGS: {error.describe}"
    | _ => pure ()

private partial def loopControl (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (buffer : ByteArray) : IOAsync Unit := do
  let (frames, rest) := parseFramesGo buffer 0 #[]
  applyControlFrames shared frames
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      if fin then
        let (finalFrames, _) := parseFramesGo (rest ++ bytes) 0 #[]
        applyControlFrames shared finalFrames
      else if bytes.isEmpty then pure ()
      else loopControl shared stream (rest ++ bytes)
  | .ok (.reset code) => recordReset shared sid code
  | .ok (.stopped code) => recordStop shared sid code
  | .error _ => pure ()

private def applyDecoderInstructions (shared : ExtShared)
    (instructions : Array Http.H3.Qpack.Decoder.DecoderInstruction) : IOAsync Unit := do
  if instructions.size > 0 then
    liftIO (shared.report.atomically do
      modify fun observation =>
        { observation with
          clientDecoderInstructions := observation.clientDecoderInstructions ++ instructions })
    for instruction in instructions do
      match instruction with
      | .sectionAcknowledgment streamId =>
          signalGateShared shared s!"section-ack:{streamId}"
      | .streamCancellation streamId =>
          signalGateShared shared s!"stream-cancel:{streamId}"
      | .insertCountIncrement increment =>
          signalGateShared shared s!"insert-count:{increment}"

private partial def loopDecoder (shared : ExtShared) (stream : QuicDriver.StreamHandle)
    (buffer : ByteArray) : IOAsync Unit := do
  let (instructions, rest) := parseDecoderInstructions buffer 0 #[]
  applyDecoderInstructions shared instructions
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 65536) with
  | .ok (.data bytes fin) =>
      if fin then
        let (finalInstructions, _) := parseDecoderInstructions (rest ++ bytes) 0 #[]
        applyDecoderInstructions shared finalInstructions
      else if bytes.isEmpty then pure ()
      else loopDecoder shared stream (rest ++ bytes)
  | .ok (.reset code) => recordReset shared sid code
  | .ok (.stopped code) => recordStop shared sid code
  | .error _ => pure ()

private partial def readUniType (stream : QuicDriver.StreamHandle) (buffer : ByteArray) :
    IOAsync (Option Nat × ByteArray) := do
  match Http.H3.VarInt.decode buffer 0 with
  | .ok (value, offset) => pure (some value, buffer.extract offset buffer.size)
  | .error _ =>
      match ← captureDriver (QuicDriver.StreamHandle.readBytes stream 4096) with
      | .ok (.data bytes _fin) =>
          let buffer := buffer ++ bytes
          match Http.H3.VarInt.decode buffer 0 with
          | .ok (value, offset) => pure (some value, buffer.extract offset buffer.size)
          | .error _ =>
              if bytes.isEmpty then pure (none, buffer)
              else readUniType stream buffer
      | _ => pure (none, buffer)

private def handleClientUni (shared : ExtShared) (stream : QuicDriver.StreamHandle) :
    IOAsync Unit := do
  let sid := (QuicDriver.StreamHandle.streamId stream).value
  let (streamType?, rest) ← readUniType stream ByteArray.empty
  match streamType? with
  | some 0 =>
      liftIO (shared.report.atomically do
        modify fun observation => { observation with clientControlStreamId := some sid })
      loopControl shared stream rest
  | some 2 =>
      liftIO (shared.report.atomically do
        modify fun observation => { observation with clientEncoderStreamId := some sid })
      loopIgnore stream
  | some 3 =>
      liftIO (shared.report.atomically do
        modify fun observation => { observation with clientDecoderStreamId := some sid })
      loopDecoder shared stream rest
  | _ => loopIgnore stream

private def handleStreamSafe (shared : ExtShared) (stream : QuicDriver.StreamHandle) :
    IOAsync Unit := do
  try
    let sid := (QuicDriver.StreamHandle.streamId stream).value
    if sid % 4 == 2 then
      handleClientUni shared stream
    else if sid % 4 == 0 then
      liftIO (shared.requestStreams.modify fun list => (sid, stream) :: list)
      signalGateShared shared s!"stream-accepted:{sid}"
      handleRequestStream shared stream
    else
      pure ()
  catch error =>
    setPeerError shared (toString error)

private partial def acceptStreamLoop (shared : ExtShared) (conn : QuicDriver.ConnectionHandle) :
    IOAsync Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.acceptStream conn) with
  | .ok stream =>
      let _ ← spawnAsync (handleStreamSafe shared stream)
      acceptStreamLoop shared conn
  | .error _ => pure ()

private def closeSourceName : Quic.Connection.Engine.CloseSource → String
  | .local => "local"
  | .peer => "peer"
  | .idleTimeout => "idle timeout"
  | .transportError => "transport error"

private def monitorConnection (shared : ExtShared) (conn : QuicDriver.ConnectionHandle) :
    IOAsync Unit := do
  match ← captureDriver (QuicDriver.ConnectionHandle.waitClosed conn) with
  | .ok () =>
      let observation ← liftIO (QuicDriver.ConnectionHandle.observation conn)
      match observation.closeInfo with
      | some info =>
          let source := closeSourceName info.source
          let detail := TransportQuic.Error.closeDetail info
          liftIO (shared.report.atomically do
            modify fun observed =>
              { observed with
                connectionClosed := true
                closeCode := some info.errorCode
                closeSource := some source
                closeDetail := some detail })
          liftIO (shared.connectionClosedGate.increment 1)
      | none =>
          liftIO (shared.report.atomically do
            modify fun observed => { observed with connectionClosed := true })
          liftIO (shared.connectionClosedGate.increment 1)
  | .error _ => pure ()

private def peerServerConfig (clock : LeanIn.Runtime.Clock) (files : CredentialFiles)
    (config : PeerExtConfig) : QuicDriver.ServerConfig :=
  let serverScid : Quic.Bytes := [0x55, 0x66, 0x77, 0x88]
  let initialDcid : Quic.Bytes := [0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08]
  let transportParameters : Quic.TransportParameters :=
    { initialSourceConnectionId := some serverScid
      maxIdleTimeout := some (varintOf config.idleTimeoutMs)
      initialMaxData := some (varintOf config.maxData)
      initialMaxStreamDataBidiLocal := some (varintOf config.maxStreamDataBidiLocal)
      initialMaxStreamDataBidiRemote := some (varintOf config.maxStreamDataBidiRemote)
      initialMaxStreamDataUni := some (varintOf config.maxStreamDataUni)
      initialMaxStreamsBidi := some (varintOf config.maxStreamsBidi)
      initialMaxStreamsUni := some (varintOf config.maxStreamsUni) }
  { engineConfig :=
      { role := .server
        localTransportParameters := transportParameters
        initialDcid := initialDcid
        localInitialScid := serverScid
        originalDcid := initialDcid
        alpnProtocols := config.alpn }
    crypto := QuicCrypto.primitives
    credentials :=
      { host := ""
        caFile := some files.ca
        serverCertFile := some files.serverCert
        serverKeyFile := some files.serverKey }
    clock := clock
    bindAddr := LeanIn.Runtime.loopback 0
    maxSendBufferBytes := config.serverSendBufferBytes }

private def handleConnectionSafe (shared : ExtShared)
    (conn : QuicDriver.ConnectionHandle) : IOAsync Unit := do
  try
    let _ ← mustDriver "peerExt waitEstablished"
      (QuicDriver.ConnectionHandle.waitEstablished conn)
    let control ← mustDriver "peerExt open control stream"
      (QuicDriver.ConnectionHandle.openStream conn .uni)
    let encoder ← mustDriver "peerExt open QPACK encoder stream"
      (QuicDriver.ConnectionHandle.openStream conn .uni)
    let decoder ← mustDriver "peerExt open QPACK decoder stream"
      (QuicDriver.ConnectionHandle.openStream conn .uni)
    let settingsFrame ← match Http.H3.Frame.settingsFrame shared.config.settings with
      | .ok frame => pure frame
      | .error error => throw (.userError s!"peerExt SETTINGS: {error.describe}")
    let settingsBytes ← encodeFrameBytes settingsFrame
    let typeControl := ByteArray.mk #[0x00]
    let typeEncoder := ByteArray.mk #[0x02]
    let typeDecoder := ByteArray.mk #[0x03]
    let _ ← mustDriver "peerExt write control"
      (QuicDriver.StreamHandle.writeBytes control (typeControl ++ settingsBytes))
    let _ ← mustDriver "peerExt flush control" (QuicDriver.StreamHandle.flush control)
    let _ ← mustDriver "peerExt write encoder"
      (QuicDriver.StreamHandle.writeBytes encoder typeEncoder)
    let _ ← mustDriver "peerExt flush encoder" (QuicDriver.StreamHandle.flush encoder)
    let _ ← mustDriver "peerExt write decoder"
      (QuicDriver.StreamHandle.writeBytes decoder typeDecoder)
    let _ ← mustDriver "peerExt flush decoder" (QuicDriver.StreamHandle.flush decoder)
    let session : ExtSession :=
      { conn := conn, control := control, encoder := encoder, decoder := decoder }
    signalGateShared shared "server-ready"
    liftIO (shared.sessions.modify fun list => session :: list)
    let _ ← spawnAsync (monitorConnection shared conn)
    acceptStreamLoop shared conn
  catch error =>
    setPeerError shared (toString error)

private partial def acceptConnectionLoop (shared : ExtShared)
    (server : QuicDriver.ServerHandle)
    (connections : IO.Ref (List QuicDriver.ConnectionHandle)) : IOAsync Unit := do
  match ← captureDriver (QuicDriver.ServerHandle.acceptConnection server) with
  | .ok conn =>
      liftIO (connections.modify fun list => conn :: list)
      let _ ← spawnAsync (handleConnectionSafe shared conn)
      acceptConnectionLoop shared server connections
  | .error _ => pure ()

/-- Start one scripted check peer bound to an ephemeral loopback port. -/
def peerStartExt (clock : LeanIn.Runtime.Clock) (files : CredentialFiles)
    (config : PeerExtConfig := {}) : IOAsync PeerExtHandle := do
  let server ← mustDriver "peerExt Server.start"
    (QuicDriver.Server.start (peerServerConfig clock files config))
  let addr ← liftIO (QuicDriver.ServerHandle.localAddr server)
  let report ← liftIO (Std.Mutex.new ({} : PeerExtObservation))
  let sessions ← liftIO (IO.mkRef ([] : List ExtSession))
  let requestStreams ← liftIO (IO.mkRef ([] : List (Nat × QuicDriver.StreamHandle)))
  let gates ← liftIO (Std.Mutex.new ([] : List (String × Gate)))
  let requestGate ← liftIO CountGate.new
  let requestProgressGate ← liftIO CountGate.new
  let connectionClosedGate ← liftIO CountGate.new
  let dynamicLock ← liftIO AsyncLock.new
  let dynamicState ← liftIO (IO.mkRef ({} : DynamicState))
  let shared : ExtShared :=
    { config := config
      report := report
      sessions := sessions
      requestStreams := requestStreams
      gates := gates
      requestGate := requestGate
      requestProgressGate := requestProgressGate
      connectionClosedGate := connectionClosedGate
      dynamicLock := dynamicLock
      dynamicState := dynamicState }
  let connections ← liftIO (IO.mkRef ([] : List QuicDriver.ConnectionHandle))
  let _ ← spawnAsync (acceptConnectionLoop shared server connections)
  pure { server := server, addr := addr, shared := shared, connections := connections }

/-! ## Handle operations -/

/-- Read the peer's current observation snapshot. -/
def observation (peer : PeerExtHandle) : IO PeerExtObservation :=
  peer.shared.report.atomically do pure (← get)

/-- Release a named response/insert/chunk gate. -/
def releaseGate (peer : PeerExtHandle) (name : String) : IOAsync Unit :=
  signalGateShared peer.shared name

/-- Wait until a named gate has been signalled/released. -/
def awaitGate (peer : PeerExtHandle) (name : String) : IOAsync Unit :=
  awaitGateShared peer.shared name

/-- Wait until the peer has observed at least `count` complete requests. -/
def awaitRequests (peer : PeerExtHandle) (count : Nat) : IOAsync Unit :=
  CountGate.await peer.shared.requestGate count

/-- Current count of peer request-stream read turns (body progress events). -/
def requestProgress (peer : PeerExtHandle) : IO Nat :=
  peer.shared.requestProgressGate.state.atomically do
    let st ← get
    pure st.count

/-- Wait until the peer has completed at least `target` request-stream read turns. -/
def awaitRequestProgress (peer : PeerExtHandle) (target : Nat) : IOAsync Unit :=
  CountGate.await peer.shared.requestProgressGate target

/-- Release every response waiting on the global `startAfterRequests` gate. -/
def releaseResponses (peer : PeerExtHandle) : IOAsync Unit := do
  liftIO (peer.shared.requestGate.release)

/-- Wait until at least one accepted connection has recorded its close state. -/
def awaitConnectionClosed (peer : PeerExtHandle) : IOAsync Unit :=
  CountGate.await peer.shared.connectionClosedGate 1

/-- Send a GOAWAY frame on every accepted connection's server control stream. -/
def sendGoAway (peer : PeerExtHandle) (lastStreamId : Nat) : IOAsync Unit := do
  let frame ← match Http.H3.Frame.goAwayFrame lastStreamId with
    | .ok frame => pure frame
    | .error error => throw (.userError s!"peerExt GOAWAY: {error.describe}")
  let bytes ← encodeFrameBytes frame
  let sessions ← liftIO peer.shared.sessions.get
  for session in sessions do
    let sid := (QuicDriver.StreamHandle.streamId session.control).value
    match ← captureDriver (QuicDriver.StreamHandle.writeBytes session.control bytes) with
    | .error error => noteStreamSendError peer.shared sid error
    | .ok () =>
        match ← captureDriver (QuicDriver.StreamHandle.flush session.control) with
        | .error error => noteStreamSendError peer.shared sid error
        | .ok () => pure ()
  liftIO (peer.shared.report.atomically do
    modify fun observation =>
      { observation with
        goAwaySent := some lastStreamId
        wireLog := observation.wireLog.push s!"goaway-sent:{lastStreamId}" })

private def requestHandles (peer : PeerExtHandle) (streamId : Nat) :
    IO (List QuicDriver.StreamHandle) := do
  let handles ← peer.shared.requestStreams.get
  pure (handles.filterMap fun entry =>
    if entry.1 == streamId then some entry.2 else none)

/-- Send RESET_STREAM with `code` on the named request stream. -/
def resetRequestStream (peer : PeerExtHandle) (streamId : Nat) (code : Nat) : IOAsync Unit := do
  let handles ← liftIO (requestHandles peer streamId)
  if handles.isEmpty then
    throw (.userError s!"peerExt: no observed request stream {streamId} to reset")
  for handle in handles do
    match ← captureDriver (QuicDriver.StreamHandle.reset handle code) with
    | .error error => noteStreamSendError peer.shared streamId error
    | .ok () => pure ()
  liftIO (peer.shared.report.atomically do
    modify fun observation =>
      { observation with
        serverResets := observation.serverResets.push (streamId, code)
        wireLog := observation.wireLog.push s!"server-reset:{streamId}:{code}" })

/-- Send STOP_SENDING with `code` on the named request stream. -/
def stopSendingRequestStream (peer : PeerExtHandle) (streamId : Nat) (code : Nat) :
    IOAsync Unit := do
  let handles ← liftIO (requestHandles peer streamId)
  if handles.isEmpty then
    throw (.userError s!"peerExt: no observed request stream {streamId} to STOP_SENDING")
  for handle in handles do
    match ← captureDriver (QuicDriver.StreamHandle.stopSending handle code) with
    | .error error => noteStreamSendError peer.shared streamId error
    | .ok () => pure ()
  liftIO (peer.shared.report.atomically do
    modify fun observation =>
      { observation with
        serverStops := observation.serverStops.push (streamId, code)
        wireLog := observation.wireLog.push s!"server-stop:{streamId}:{code}" })

/-- Close every accepted connection with an application close (`CONNECTION_CLOSE` application
frame) carrying `code` and `reason`. -/
def closeConnectionApplication (peer : PeerExtHandle) (code : Nat) (reason : String := "") :
    IOAsync Unit := do
  let connections ← liftIO peer.connections.get
  for conn in connections do
    match ← captureDriver
        (QuicDriver.ConnectionHandle.closeApplication conn code reason.toUTF8.toList) with
    | .ok () => pure ()
    | .error .handleClosed => pure ()
    | .error (.engine .connectionClosed) => pure ()
    | .error error => setPeerError peer.shared (reprStr error)

/-- Close every accepted connection with a transport close frame carrying `code` and `reason`. -/
def closeConnectionTransport (peer : PeerExtHandle) (code : Nat) (reason : String := "") :
    IOAsync Unit := do
  let connections ← liftIO peer.connections.get
  for conn in connections do
    match ← captureDriver (QuicDriver.ConnectionHandle.close conn code reason.toUTF8.toList) with
    | .ok () => pure ()
    | .error .handleClosed => pure ()
    | .error (.engine .connectionClosed) => pure ()
    | .error error => setPeerError peer.shared (reprStr error)

/-- Shut down accepted connections and the server endpoint; idempotent. -/
def peerShutdownExt (peer : PeerExtHandle) : IOAsync Unit := do
  let connections ← liftIO peer.connections.get
  for conn in connections do
    let _ ← captureDriver (QuicDriver.ConnectionHandle.shutdown conn)
    pure ()
  let _ ← captureDriver (QuicDriver.ServerHandle.close peer.server)
  -- Release any still-held response gates so peer handler tasks finish cleanly.
  let gates ← liftIO (peer.shared.gates.atomically do pure (← get))
  for entry in gates do
    liftIO (entry.2.signal)
  liftIO (peer.shared.requestGate.release)
  pure ()

end PeerExt
end TransportQuicCheck
