/-
  Check-owned loopback peers for the proxy streaming fixture.

  This module supplies three deterministic test instruments, all on loopback `127.0.0.1` and
  all driven by explicit in-process latches and peer readiness rather than wall time:

  * `H1Client` / `H2Client` — raw downstream clients that send HTTP/1.1 wire requests or h2c
    frames to a served route and expose the response head, body pieces, trailers and end in
    arrival order. The HTTP/1.1 client parses with the public `Http.Wire` decoder; the HTTP/2
    client speaks the public `Http.H2.Codec` frames and can advertise a chosen initial stream
    window (including zero), send `WINDOW_UPDATE`, `RST_STREAM` and a `PING` barrier.
  * `H1OriginPeer` — a scripted HTTP/1.1 SSE origin that sends a configured response head
    immediately after reading each request, waits on per-token latches, writes one chunk per
    token, then the terminal chunk and configured trailers. A route table selects a script by
    request path so concurrent streams can be gated independently.
  * `H2OriginPeer` — a scripted h2c SSE origin with the same scripted response headers,
    per-token latches, DATA pieces and trailing HEADERS, recording received and sent frames.

  `TokenWorkload` loads the shared deterministic token workload in
  `fixtures/proxy/sse-tokens.json`; `OriginScript.forWorkload` builds a script from it. The
  peers use no wall clock and no `IO.sleep`, and every gate is an explicit latch released by the
  check.
-/
import Http
import Http.Value
import Http.Wire
import Http.H1
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Client.Config
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Net.Tcp
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex
import Lean.Data.Json

open Http

namespace ProxyPeers

def trimText (text : String) : String :=
  let isSpace (c : Char) : Bool :=
    c == ' ' || c == '\t' || c == '\r' || c == '\n'
  let rec dropLeft : List Char → List Char
    | c :: rest => if isSpace c then dropLeft rest else c :: rest
    | [] => []
  String.ofList ((dropLeft (dropLeft text.toList).reverse).reverse)

/-! ## EAsync / Async bridging -/

def ioAsync {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-! ## Deterministic readiness and latches -/

structure Ready where
  state : Std.Mutex (Option (Except String Nat))
  cv : Std.Condvar

def Ready.new : IO Ready := do
  pure { state := ← Std.Mutex.new (none : Option (Except String Nat)),
         cv := ← Std.Condvar.new }

def Ready.publish (ready : Ready) (value : Except String Nat) : IO Unit := do
  ready.state.atomically do
    if (← get).isNone then set (some value)
    ready.cv.notifyAll

def Ready.wait (ready : Ready) : IO (Except String Nat) :=
  ready.state.atomicallyOnce ready.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => return value
      | none => return .error "the readiness wait woke without a state")

/-- One-shot latch. A waiter parks on its `Task.Join` cell; `release` resolves it once through
the peer executor's push route. A release before the push route is attached is remembered and
resolved when the peer attaches its route. -/
structure LatchState where
  released : Bool := false
  resolved : Bool := false
  push? : Option (LeanIn.Task.Item → BaseIO Unit) := none

structure Latch where
  cell : LeanIn.Task.Join Unit
  state : Std.Mutex LatchState

def Latch.new : IO Latch := do
  pure { cell := ← LeanIn.Task.Join.new (α := Unit), state := ← Std.Mutex.new {} }

def Latch.tryResolve (latch : Latch) : IO Unit := do
  let push? ← latch.state.atomically do
    let st ← get
    if st.released && !st.resolved then
      match st.push? with
      | some push =>
          set { st with resolved := true }
          pure (some push)
      | none => pure none
    else pure none
  match push? with
  | some push => LeanIn.Task.Join.resolveFirst latch.cell push ()
  | none => pure ()

def Latch.attachPush (latch : Latch) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  latch.state.atomically do
    set { (← get) with push? := some push }
  latch.tryResolve

def Latch.release (latch : Latch) : IO Unit := do
  latch.state.atomically do
    set { (← get) with released := true }
  latch.tryResolve

def Latch.isReleased (latch : Latch) : IO Bool :=
  latch.state.atomically do pure (← get).released

def Latch.await (latch : Latch) : LeanIn.Task.EAsync IO.Error Unit := do
  if ← ioAsync latch.isReleased then
    pure ()
  else
    LeanIn.Task.EAsync.ofAsync (awaitJoinCell latch.cell)

/-! ## Shared token workload -/

structure TokenSpec where
  index : Nat
  event : String
  data : String
  sse : String
deriving Repr, BEq

structure TokenWorkload where
  contentType : String
  status : Nat
  headers : Array (String × String)
  trailers : Array (String × String)
  tokens : Array TokenSpec
deriving Repr, BEq

private def parsePairJson (json : Lean.Json) : Except String (String × String) := do
  let arr ← json.getArr?
  match arr[0]?, arr[1]? with
  | some name, some value => pure (← name.getStr?, ← value.getStr?)
  | _, _ => throw "a workload header/trailer pair must be two strings"

def TokenWorkload.ofJsonText (text : String) : Except String TokenWorkload := do
  let json ← Lean.Json.parse text
  let _obj ← json.getObj?
  let status ← json.getObjValAs? Nat "status"
  let contentType ← json.getObjValAs? String "contentType"
  let headersJson ← json.getObjValAs? (Array Lean.Json) "headers"
  let headers ← headersJson.mapM parsePairJson
  let trailersJson ← json.getObjValAs? (Array Lean.Json) "trailers"
  let trailers ← trailersJson.mapM parsePairJson
  let tokensJson ← json.getObjValAs? (Array Lean.Json) "tokens"
  let tokens ← tokensJson.mapM fun tokenJson => do
    let _ ← tokenJson.getObj?
    let index ← tokenJson.getObjValAs? Nat "index"
    let event ← tokenJson.getObjValAs? String "event"
    let data ← tokenJson.getObjValAs? String "data"
    let sse ← tokenJson.getObjValAs? String "sse"
    pure { index := index, event := event, data := data, sse := sse }
  pure { contentType := contentType, status := status, headers := headers,
         trailers := trailers, tokens := tokens }

def TokenWorkload.default : TokenWorkload :=
  { contentType := "text/event-stream"
    status := 200
    headers := #[("content-type", "text/event-stream"), ("cache-control", "no-store"),
      ("x-proxy-fixture", "sse-tokens")]
    trailers := #[("x-token-count", "4"), ("x-stream-end", "complete")]
    tokens := #[
      { index := 0, event := "token", data := "alpha",
        sse := "event: token\ndata: alpha\n\n" },
      { index := 1, event := "token", data := "bravo",
        sse := "event: token\ndata: bravo\n\n" },
      { index := 2, event := "token", data := "charlie",
        sse := "event: token\ndata: charlie\n\n" },
      { index := 3, event := "token", data := "delta",
        sse := "event: token\ndata: delta\n\n" }] }

def TokenWorkload.load (path : String) : IO TokenWorkload := do
  let text ← IO.FS.readFile path
  match TokenWorkload.ofJsonText text with
  | .ok workload => pure workload
  | .error detail => throw (IO.userError s!"the token workload {path} is invalid: {detail}")

def TokenWorkload.loadDefault : IO TokenWorkload := do
  let candidates : Array String := #[
    "fixtures/proxy/sse-tokens.json",
    "../../fixtures/proxy/sse-tokens.json",
    "../../../fixtures/proxy/sse-tokens.json"]
  for candidate in candidates do
    if ← System.FilePath.pathExists (System.FilePath.mk candidate) then
      return ← TokenWorkload.load candidate
  throw (IO.userError
    "could not locate fixtures/proxy/sse-tokens.json from the current directory")

/-! ## Origin scripts and observations -/

/-- One deterministic scripted upstream terminal action. `reset` maps to an HTTP/2
`RST_STREAM` and an HTTP/1.1 connection close; `closeConnection` closes the peer socket;
`goAway` sends an HTTP/2 `GOAWAY` and closes the connection (HTTP/1.1 closes); `withhold`
keeps the connection open with no further response bytes so an injected deadline decides. -/
inductive OriginFailure where
  | reset (errorCode : UInt32)
  | closeConnection
  | goAway (errorCode : UInt32) (lastStreamId? : Option UInt32)
  | withhold
deriving Repr, BEq, Inhabited

structure OriginToken where
  bytes : ByteArray
  gate : Option Latch := none
deriving Inhabited

structure OriginScript where
  status : Nat := 200
  reason : String := "OK"
  headers : Array (String × String) := #[]
  trailers : Array (String × String) := #[]
  tokens : Array OriginToken := #[]
  /-- Terminal action taken before any response head is written; `withhold` writes nothing. -/
  failBeforeHead : Option OriginFailure := none
  /-- Terminal action taken after the response head and exactly this many tokens; a count
  beyond the script's tokens sends every token first. -/
  failAfterTokens : Option (Nat × OriginFailure) := none
  /-- Record HTTP/1.1 request-body pieces as each chunk is read instead of once after the whole
  body arrives; the default path records one complete piece. -/
  incrementalRequestBody : Bool := false
  /-- Hold the HTTP/2 response end until the request's END_STREAM has arrived. -/
  endAfterRequestBody : Bool := false
deriving Inhabited

def OriginScript.forWorkload (workload : TokenWorkload)
    (gates : Array (Option Latch) := #[]) : OriginScript :=
  { status := workload.status
    reason := "OK"
    headers := workload.headers
    trailers := workload.trailers
    tokens := workload.tokens.mapIdx fun index token =>
      { bytes := token.sse.toUTF8,
        gate := match gates[index]? with
          | some gate => gate
          | none => none } }

structure OriginRoute where
  path : String
  script : OriginScript
deriving Inhabited

structure OriginRequest where
  connection : Nat
  method : String
  target : String
  path : String
  headers : Array (String × String)
  body : ByteArray := ByteArray.empty

/-- One observed request-body piece: HTTP/1.1 body bytes or one HTTP/2 DATA frame payload,
with its connection, stream (0 for HTTP/1.1) and path. -/
structure OriginBodyPiece where
  connection : Nat
  streamId : UInt32
  path : String
  bytes : ByteArray
  endStream : Bool
deriving Inhabited

structure OriginTokenSent where
  connection : Nat
  path : String
  index : Nat
  bytes : ByteArray

structure OriginFrame where
  connection : Nat
  direction : String
  kind : String
  streamId : UInt32
  endStream : Bool := false
  ack : Bool := false
  path? : Option String := none
  payload : ByteArray := ByteArray.empty

structure OriginShared where
  accepts : Std.Mutex Nat
  requests : Std.Mutex (List OriginRequest)
  sent : Std.Mutex (List OriginTokenSent)
  bodies : Std.Mutex (List OriginBodyPiece)
  closes : Std.Mutex Nat
  failures : Std.Mutex (List String)
  frames : Std.Mutex (List OriginFrame)
  cancelledStreams : Std.Mutex (List (Nat × UInt32))
  /-- Released when the origin records its first request-body piece. -/
  bodyObserved : Latch
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

def OriginShared.new : IO OriginShared := do
  pure {
    accepts := ← Std.Mutex.new (0 : Nat)
    requests := ← Std.Mutex.new ([] : List OriginRequest)
    sent := ← Std.Mutex.new ([] : List OriginTokenSent)
    bodies := ← Std.Mutex.new ([] : List OriginBodyPiece)
    closes := ← Std.Mutex.new (0 : Nat)
    failures := ← Std.Mutex.new ([] : List String)
    frames := ← Std.Mutex.new ([] : List OriginFrame)
    cancelledStreams := ← Std.Mutex.new ([] : List (Nat × UInt32))
    bodyObserved := ← Latch.new
    ready := ← Ready.new
    pushRef := ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit)) }

def OriginShared.recordFailure (shared : OriginShared) (detail : String) : IO Unit := do
  shared.failures.atomically do set ((← get) ++ [detail])

def OriginShared.recordRequest (shared : OriginShared) (request : OriginRequest) : IO Unit := do
  shared.requests.atomically do set (request :: (← get))

def OriginShared.recordSent (shared : OriginShared) (sent : OriginTokenSent) : IO Unit := do
  shared.sent.atomically do set (sent :: (← get))

def OriginShared.recordBody (shared : OriginShared) (piece : OriginBodyPiece) : IO Unit := do
  shared.bodies.atomically do set (piece :: (← get))
  shared.bodyObserved.release

def OriginShared.recordCancelledStream (shared : OriginShared) (connection : Nat)
    (streamId : UInt32) : IO Unit := do
  shared.cancelledStreams.atomically do
    set ((connection, streamId) :: (← get))

def OriginShared.isStreamCancelled (shared : OriginShared) (connection : Nat)
    (streamId : UInt32) : IO Bool := do
  shared.cancelledStreams.atomically do
    pure ((← get).any fun (id, stream) => id == connection && stream == streamId)

def OriginShared.recordClose (shared : OriginShared) : IO Unit := do
  shared.closes.atomically do set ((← get) + 1)

def OriginShared.recordFrame (shared : OriginShared) (frame : OriginFrame) : IO Unit := do
  shared.frames.atomically do set (frame :: (← get))

def OriginShared.nextConnection (shared : OriginShared) : IO Nat := do
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def OriginShared.push (shared : OriginShared) : IO (LeanIn.Task.Item → BaseIO Unit) := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

def OriginShared.failuresSnapshot (shared : OriginShared) : IO (Array String) := do
  shared.failures.atomically do pure (← get).reverse.toArray

def OriginShared.requestsSnapshot (shared : OriginShared) : IO (Array OriginRequest) := do
  shared.requests.atomically do pure (← get).reverse.toArray

def OriginShared.sentSnapshot (shared : OriginShared) : IO (Array OriginTokenSent) := do
  shared.sent.atomically do pure (← get).reverse.toArray

def OriginShared.bodiesSnapshot (shared : OriginShared) : IO (Array OriginBodyPiece) := do
  shared.bodies.atomically do pure (← get).reverse.toArray

def OriginShared.framesSnapshot (shared : OriginShared) : IO (Array OriginFrame) := do
  shared.frames.atomically do pure (← get).reverse.toArray

def OriginShared.acceptsCount (shared : OriginShared) : IO Nat :=
  shared.accepts.atomically do pure (← get)

def OriginShared.closesCount (shared : OriginShared) : IO Nat :=
  shared.closes.atomically do pure (← get)

/-! ## Shared peer utilities -/

def scriptLatches (script : OriginScript) : Array Latch :=
  script.tokens.filterMap fun token => token.gate

def routesLatches (defaultScript : OriginScript) (routes : Array OriginRoute) : Array Latch :=
  routes.foldl (fun acc route => acc ++ scriptLatches route.script)
    (scriptLatches defaultScript)

def chooseScript (defaultScript : OriginScript) (routes : Array OriginRoute)
    (path : String) : OriginScript :=
  match routes.find? (fun route => route.path == path) with
  | some route => route.script
  | none => defaultScript

partial def findHeaderEndFrom (bytes : ByteArray) (start : Nat) : Option Nat :=
  if start + 4 > bytes.size then none
  else if bytes.get! start == 13 && bytes.get! (start + 1) == 10
      && bytes.get! (start + 2) == 13 && bytes.get! (start + 3) == 10 then
    some start
  else
    findHeaderEndFrom bytes (start + 1)

def findHeaderEnd (bytes : ByteArray) : Option Nat := findHeaderEndFrom bytes 0

def splitPath (target : String) : String :=
  match target.splitOn "?" with
  | path :: _ => if path.isEmpty then "/" else path
  | [] => "/"

def trimCR (line : String) : String :=
  if line.endsWith "\r" then (line.dropEnd 1).toString else line

def stripLeadingSpace (text : String) : String :=
  if text.startsWith " " then (text.drop 1).toString else text

def parseH1RequestLines (headBytes : ByteArray) :
    Except String (String × String × Array (String × String)) := do
  let text ← match String.fromUTF8? headBytes with
    | some text => pure text
    | none => throw "the HTTP/1.1 request head is not UTF-8"
  let lines := (text.splitOn "\r\n").map trimCR
  let requestLine := lines.headD ""
  match (requestLine.splitOn " ") with
  | method :: target :: _ => do
      let headerLines := lines.drop 1 |>.filter fun line => !line.isEmpty
      let headers := headerLines.filterMap fun line =>
        match line.splitOn ":" with
        | name :: rest =>
            let value := stripLeadingSpace (String.intercalate ":" rest)
            some (name, value)
        | [] => none
      pure (method, target, headers.toArray)
  | _ => throw s!"the HTTP/1.1 request line is malformed: {reprStr requestLine}"

def h2FrameKind (frame : Http.H2.Codec.Frame) : String :=
  match frame.frameType with
  | .data => "DATA"
  | .headers => "HEADERS"
  | .priority => "PRIORITY"
  | .rstStream => "RST_STREAM"
  | .settings =>
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        "SETTINGS_ACK"
      else "SETTINGS"
  | .pushPromise => "PUSH_PROMISE"
  | .ping =>
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        "PING_ACK"
      else "PING"
  | .goAway => "GOAWAY"
  | .windowUpdate => "WINDOW_UPDATE"
  | .continuation => "CONTINUATION"
  | .unknown code => s!"UNKNOWN {code.toNat}"

def bytesToText (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => text
  | none => s!"<{bytes.size} octets>"

def hpackField (name value : String) : Http.H2.Codec.Hpack.HeaderField :=
  ⟨name.toUTF8, value.toUTF8⟩

def encodeHpackFields (fields : Array Http.H2.Codec.Hpack.HeaderField) : ByteArray :=
  (Http.H2.Codec.Hpack.encodeHeaderList fields Http.H2.Codec.Hpack.DynamicTable.empty
    .withoutIndexing false).1

def decodeHpackFields (block : ByteArray) :
    Except String (Array (String × String)) :=
  match Http.H2.Codec.Hpack.decodeHeaders
      (Http.H2.Codec.Bytes.Slice.ofByteArray block) (1 <<< 20) with
  | .error error => .error s!"the header block was unreadable HPACK: {reprStr error}"
  | .ok (fields, _) =>
      .ok (fields.map fun field => (bytesToText field.name, bytesToText field.value))

def h2HeadersFrame (streamId : UInt32) (fields : Array Http.H2.Codec.Hpack.HeaderField)
    (endStream : Bool := false) : Http.H2.Codec.Frame :=
  let flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
    (if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none)
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := encodeHpackFields fields }

def h2ResponseFields (status : Nat) (headers : Array (String × String)) :
    Array Http.H2.Codec.Hpack.HeaderField :=
  #[hpackField ":status" (toString status)]
    ++ headers.map fun (name, value) => hpackField name value

def h2DataFrame (streamId : UInt32) (bytes : ByteArray) (endStream : Bool := false) :
    Http.H2.Codec.Frame :=
  { frameType := .data,
    flags := if endStream then Http.H2.Codec.Flags.endStream else Http.H2.Codec.Flags.none,
    streamId := streamId, payload := bytes }

def u32Bytes (n : UInt32) : ByteArray :=
  ByteArray.mk #[(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8]

def h2WindowUpdateFrame (streamId : UInt32) (increment : Nat) : Http.H2.Codec.Frame :=
  { frameType := .windowUpdate, flags := Http.H2.Codec.Flags.none, streamId := streamId,
    payload := u32Bytes (UInt32.ofNat increment) }

def h2RstFrame (streamId : UInt32) (errorCode : UInt32 := 8) : Http.H2.Codec.Frame :=
  { frameType := .rstStream, flags := Http.H2.Codec.Flags.none, streamId := streamId,
    payload := u32Bytes errorCode }

/-! ## Scripted HTTP/1.1 SSE origin peer -/

structure H1OriginPeer where
  port : Nat
  shared : OriginShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

/-- A buffered HTTP/1.1 origin connection input: one reader task appends received bytes and
marks closure, while the request loop and a response script wait on latches without blocking
the carrier. -/
structure H1InputState where
  buffer : ByteArray := ByteArray.empty
  closed : Bool := false
  waiters : List Latch := []

structure H1ConnInput where
  state : Std.Mutex H1InputState
  closedLatch : Latch
  push : LeanIn.Task.Item → BaseIO Unit

def H1ConnInput.new (push : LeanIn.Task.Item → BaseIO Unit) : IO H1ConnInput := do
  let closedLatch ← Latch.new
  Latch.attachPush closedLatch push
  pure { state := ← Std.Mutex.new ({} : H1InputState),
         closedLatch := closedLatch, push := push }

def H1ConnInput.notify (input : H1ConnInput) : IO Unit := do
  let waiters ← input.state.atomically do
    let s ← get
    set { s with waiters := [] }
    pure s.waiters
  for waiter in waiters do
    Latch.release waiter

def H1ConnInput.append (input : H1ConnInput) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  ioAsync do
    input.state.atomically do
      let s ← get
      set { s with buffer := s.buffer ++ bytes }
    input.notify

def H1ConnInput.markClosed (input : H1ConnInput) : LeanIn.Task.EAsync IO.Error Unit := do
  ioAsync do
    input.state.atomically do
      let s ← get
      set { s with closed := true }
    Latch.release input.closedLatch
    input.notify

partial def h1InputReader (input : H1ConnInput) (conn : LeanIn.Runtime.Conn)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let outcome : Option (Option ByteArray) ←
    try
      let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
      pure (some got?)
    catch _ => pure none
  match outcome with
  | none => input.markClosed
  | some none => input.markClosed
  | some (some bytes) =>
      if bytes.isEmpty then h1InputReader input conn hooks
      else do
        input.append bytes
        h1InputReader input conn hooks

partial def h1Await {α : Type} (input : H1ConnInput) (attempt : IO (Option α))
    (onClosed : IO (Option α)) : LeanIn.Task.EAsync IO.Error (Option α) := do
  match ← ioAsync attempt with
  | some value => pure (some value)
  | none =>
      let closed ← ioAsync (input.state.atomically do pure (← get).closed)
      if closed then ioAsync onClosed
      else do
        let latch ← ioAsync Latch.new
        ioAsync (Latch.attachPush latch input.push)
        ioAsync (input.state.atomically do
          let s ← get
          set { s with waiters := s.waiters ++ [latch] })
        match ← ioAsync attempt with
        | some value => pure (some value)
        | none =>
            let closedNow ← ioAsync (input.state.atomically do pure (← get).closed)
            if closedNow then ioAsync onClosed
            else do
              let _ ← Latch.await latch
              h1Await input attempt onClosed

partial def findCRLFFrom (bytes : ByteArray) (start : Nat) : Option Nat :=
  if start + 2 > bytes.size then none
  else if bytes.get! start == 13 && bytes.get! (start + 1) == 10 then some start
  else findCRLFFrom bytes (start + 1)

def tryTakeH1Head (input : H1ConnInput) : IO (Option ByteArray) := do
  input.state.atomically do
    let s ← get
    match findHeaderEnd s.buffer with
    | some index =>
        let head := s.buffer.extract 0 (index + 4)
        set { s with buffer := s.buffer.extract (index + 4) s.buffer.size }
        pure (some head)
    | none => pure none

def h1ReadHead (input : H1ConnInput) : LeanIn.Task.EAsync IO.Error (Option ByteArray) :=
  h1Await input (tryTakeH1Head input) (pure none)

def tryTakeH1Exact (input : H1ConnInput) (count : Nat) : IO (Option ByteArray) := do
  if count == 0 then pure (some ByteArray.empty)
  else
    input.state.atomically do
      let s ← get
      if s.buffer.size >= count then do
        let bytes := s.buffer.extract 0 count
        set { s with buffer := s.buffer.extract count s.buffer.size }
        pure (some bytes)
      else pure none

def h1ReadExact (input : H1ConnInput) (count : Nat) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) :=
  h1Await input (tryTakeH1Exact input count) (pure none)

def tryTakeH1Line (input : H1ConnInput) : IO (Option String) := do
  input.state.atomically do
    let s ← get
    match findCRLFFrom s.buffer 0 with
    | some index =>
        let line := s.buffer.extract 0 index
        set { s with buffer := s.buffer.extract (index + 2) s.buffer.size }
        pure (some (bytesToText line))
    | none => pure none

def h1ReadLine (input : H1ConnInput) : LeanIn.Task.EAsync IO.Error (Option String) :=
  h1Await input (tryTakeH1Line input) (pure none)

def parseHexNat (text : String) : Option Nat :=
  let digit? (c : Char) : Option Nat :=
    if '0' ≤ c && c ≤ '9' then some (c.toNat - '0'.toNat)
    else if 'a' ≤ c && c ≤ 'f' then some (c.toNat - 'a'.toNat + 10)
    else if 'A' ≤ c && c ≤ 'F' then some (c.toNat - 'A'.toNat + 10)
    else none
  let rec go (chars : List Char) (acc : Nat) : Option Nat :=
    match chars with
    | [] => some acc
    | c :: rest =>
        match digit? c with
        | some digit => go rest (acc * 16 + digit)
        | none => none
  if text.isEmpty then none else go text.toList 0

def h1HeaderValue? (headers : Array (String × String)) (name : String) : Option String :=
  headers.findSome? fun (key, value) =>
    if key.toLower == name.toLower then some value else none

def hasChunkedCoding (value : String) : Bool :=
  (value.toLower.splitOn ",").any fun part => trimText part == "chunked"

partial def h1ReadChunkedBody (input : H1ConnInput) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match ← h1ReadLine input with
  | none => pure none
  | some line =>
      let sizeText := trimText ((line.splitOn ";").headD line)
      match parseHexNat sizeText with
      | none => pure none
      | some 0 => do
          let rec skipTrailers : LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
            match ← h1ReadLine input with
            | none => pure none
            | some "" => pure (some acc)
            | some _ => skipTrailers
          skipTrailers
      | some count => do
          match ← h1ReadExact input count with
          | none => pure none
          | some bytes => do
              match ← h1ReadLine input with
              | none => pure none
              | some _ => h1ReadChunkedBody input (acc ++ bytes)

partial def h1ReadChunkedBodyIncremental (shared : OriginShared) (connId : Nat)
    (path : String) (input : H1ConnInput) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match ← h1ReadLine input with
  | none => pure none
  | some line =>
      let sizeText := trimText ((line.splitOn ";").headD line)
      match parseHexNat sizeText with
      | none => pure none
      | some 0 => do
          let rec skipTrailers : LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
            match ← h1ReadLine input with
            | none => pure none
            | some "" => do
                ioAsync (shared.recordBody {
                  connection := connId, streamId := 0, path := path,
                  bytes := ByteArray.empty, endStream := true })
                pure (some acc)
            | some _ => skipTrailers
          skipTrailers
      | some count => do
          match ← h1ReadExact input count with
          | none => pure none
          | some bytes => do
              match ← h1ReadLine input with
              | none => pure none
              | some _ => do
                  ioAsync (shared.recordBody {
                    connection := connId, streamId := 0, path := path,
                    bytes := bytes, endStream := false })
                  h1ReadChunkedBodyIncremental shared connId path input (acc ++ bytes)

def h1ReadFixedBodyIncremental (shared : OriginShared) (connId : Nat)
    (path : String) (input : H1ConnInput)
    (headers : Array (String × String)) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match h1HeaderValue? headers "content-length" with
  | some value =>
      match (trimText value).toNat? with
      | some count => do
          match ← h1ReadExact input count with
          | none => pure none
          | some bytes => do
              if !bytes.isEmpty then
                ioAsync (shared.recordBody {
                  connection := connId, streamId := 0, path := path,
                  bytes := bytes, endStream := true })
              pure (some bytes)
      | none => pure (some ByteArray.empty)
  | none => pure (some ByteArray.empty)

def h1ReadRequestBodyIncremental (shared : OriginShared) (connId : Nat)
    (path : String) (input : H1ConnInput)
    (headers : Array (String × String)) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match h1HeaderValue? headers "transfer-encoding" with
  | some value =>
      if hasChunkedCoding value then
        h1ReadChunkedBodyIncremental shared connId path input ByteArray.empty
      else h1ReadFixedBodyIncremental shared connId path input headers
  | none => h1ReadFixedBodyIncremental shared connId path input headers

def h1ReadRequestBody (input : H1ConnInput)
    (headers : Array (String × String)) :
    LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  match h1HeaderValue? headers "transfer-encoding" with
  | some value =>
      if hasChunkedCoding value then h1ReadChunkedBody input ByteArray.empty
      else h1ReadContentLengthBody input headers
  | none => h1ReadContentLengthBody input headers
where
  h1ReadContentLengthBody (input : H1ConnInput)
      (headers : Array (String × String)) :
      LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
    match h1HeaderValue? headers "content-length" with
    | some value =>
        match (trimText value).toNat? with
        | some count => h1ReadExact input count
        | none => pure (some ByteArray.empty)
    | none => pure (some ByteArray.empty)

def chunkFrameBytes (bytes : ByteArray) : ByteArray :=
  let hexDigit (n : Nat) : Char :=
    if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)
  let rec hexDigits (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigit n :: acc
    else hexDigits (n / 16) (hexDigit (n % 16) :: acc)
  let digits := String.ofList (hexDigits bytes.size [])
  (digits ++ "\r\n").toUTF8 ++ bytes ++ "\r\n".toUTF8

def h1HeadBytes (script : OriginScript) : ByteArray :=
  let statusLine := s!"HTTP/1.1 {script.status} {script.reason}\r\n"
  let headerLines := script.headers.foldl
    (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let trailerLine :=
    if script.trailers.isEmpty then ""
    else
      let names := String.intercalate ", " ((script.trailers.map fun (name, _) => name).toList)
      s!"Trailer: {names}\r\n"
  (statusLine ++ headerLines ++ "Transfer-Encoding: chunked\r\n" ++ trailerLine
    ++ "\r\n").toUTF8

def h1TerminalBytes (trailers : Array (String × String)) : ByteArray :=
  let trailerLines := trailers.foldl
    (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  ("0\r\n" ++ trailerLines ++ "\r\n").toUTF8

def h1AwaitGateOrClosed (input : H1ConnInput) (gate : Latch) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let gateTask ← LeanIn.Task.MonadAsync.spawn (Latch.await gate)
  let closeTask ← LeanIn.Task.MonadAsync.spawn (Latch.await input.closedLatch)
  let winner : Nat × Except IO.Error Unit ←
    LeanIn.Task.EAsync.ofAsync (LeanIn.Task.select gateTask [closeTask])
  match winner.1 with
  | 0 => pure true
  | _ => pure false

def h1FailScript (conn : LeanIn.Runtime.Conn) (failure : OriginFailure) :
    LeanIn.Task.EAsync IO.Error Bool := do
  match failure with
  | .withhold => pure true
  | _ => do
      ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
      pure false

partial def h1SendScript (shared : OriginShared) (connId : Nat) (conn : LeanIn.Runtime.Conn)
    (hooks : LeanIn.Runtime.Hooks) (input : H1ConnInput) (path : String)
    (script : OriginScript) : LeanIn.Task.EAsync IO.Error Bool := do
  let sendBytes (bytes : ByteArray) : LeanIn.Task.EAsync IO.Error Bool := do
    try
      let _ ← LeanIn.Runtime.Conn.send conn hooks bytes
      pure true
    catch _ => pure false
  match script.failBeforeHead with
  | some failure => h1FailScript conn failure
  | none => do
      let headBytes := h1HeadBytes script
      if !(← sendBytes headBytes) then pure false
      else do
        ioAsync (shared.recordFrame {
          connection := connId, direction := "server", kind := "HEAD", streamId := 0,
          payload := headBytes })
        let tokenCount :=
          match script.failAfterTokens with
          | some (count, _) => min count script.tokens.size
          | none => script.tokens.size
        let rec sendTokens (index : Nat) : LeanIn.Task.EAsync IO.Error (Option Bool) := do
          if index >= tokenCount then pure none
          else do
            let token := script.tokens[index]!
            let alive ←
              match token.gate with
              | some gate => h1AwaitGateOrClosed input gate
              | none => ioAsync (input.state.atomically do pure !(← get).closed)
            if !alive then pure (some false)
            else do
              let chunk := chunkFrameBytes token.bytes
              if !(← sendBytes chunk) then pure (some false)
              else do
                ioAsync (shared.recordSent {
                  connection := connId, path := path, index := index, bytes := token.bytes })
                ioAsync (shared.recordFrame {
                  connection := connId, direction := "server", kind := "CHUNK", streamId := 0,
                  payload := token.bytes })
                sendTokens (index + 1)
        match ← sendTokens 0 with
        | some keepGoing => pure keepGoing
        | none =>
            match script.failAfterTokens with
            | some (_, failure) => h1FailScript conn failure
            | none => do
                let terminal := h1TerminalBytes script.trailers
                if !(← sendBytes terminal) then pure false
                else do
                  ioAsync (shared.recordFrame {
                    connection := connId, direction := "server", kind := "TERMINAL", streamId := 0,
                    payload := terminal })
                  pure true

partial def h1ConnectionMain (shared : OriginShared) (defaultScript : OriginScript)
    (routes : Array OriginRoute) (connId : Nat) (conn : LeanIn.Runtime.Conn)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  try
    let push ← ioAsync shared.push
    let input ← ioAsync (H1ConnInput.new push)
    let _ ← LeanIn.Task.MonadAsync.spawn (h1InputReader input conn hooks)
    let rec loop : LeanIn.Task.EAsync IO.Error Unit := do
      match ← h1ReadHead input with
      | none => pure ()
      | some headBytes => do
          match parseH1RequestLines headBytes with
          | .error detail => do
              ioAsync (shared.recordFailure
                s!"h1 origin connection {connId}: {detail}")
          | .ok (method, target, headers) => do
              let path := splitPath target
              ioAsync (shared.recordFrame {
                connection := connId, direction := "client", kind := "REQUEST", streamId := 0,
                path? := some path, payload := headBytes })
              let script := chooseScript defaultScript routes path
              match ← (if script.incrementalRequestBody then
                  h1ReadRequestBodyIncremental shared connId path input headers
                else h1ReadRequestBody input headers) with
              | none => pure ()
              | some body => do
                  ioAsync (shared.recordRequest {
                    connection := connId, method := method, target := target, path := path,
                    headers := headers, body := body })
                  if !script.incrementalRequestBody && !body.isEmpty then do
                    ioAsync (shared.recordBody {
                      connection := connId, streamId := 0, path := path, bytes := body,
                      endStream := true })
                    ioAsync (shared.recordFrame {
                      connection := connId, direction := "client", kind := "BODY", streamId := 0,
                      path? := some path, payload := body })
                  let keepGoing ← h1SendScript shared connId conn hooks input path script
                  if keepGoing then loop
                  else do
                    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    loop
    ioAsync (shared.recordClose)
  catch error => do
    ioAsync (shared.recordFailure
      s!"h1 origin connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose)

partial def h1AcceptLoop (shared : OriginShared) (defaultScript : OriginScript)
    (routes : Array OriginRoute) (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnection)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h1ConnectionMain shared defaultScript routes connId conn hooks)
      h1AcceptLoop shared defaultScript routes listener hooks

def h1OriginProgram (shared : OriginShared) (defaultScript : OriginScript)
    (routes : Array OriginRoute) (stopCell : LeanIn.Task.Join Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let _ ← LeanIn.Task.MonadAsync.spawn
    (h1AcceptLoop shared defaultScript routes listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())

def originThreadMain (latches : Array Latch) (ready : Ready) (shared : OriginShared)
    (program : LeanIn.Task.Join Unit → LeanIn.Task.EAsync IO.Error Unit)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let push := LeanIn.Runtime.sharedPush peerExecutor
      shared.pushRef.atomically do set (some push)
      Latch.attachPush shared.bodyObserved push
      for latch in latches do
        Latch.attachPush latch push
      let outcome ← LeanIn.Runtime.runOn loop peerExecutor (program stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error => shared.recordFailure s!"origin peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"origin peer thread failed: {error}"

def startH1OriginRoutes (defaultScript : OriginScript)
    (routes : Array OriginRoute := #[]) : IO H1OriginPeer := do
  let shared ← OriginShared.new
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let latches := routesLatches defaultScript routes
  let thread ← IO.asTask
    (originThreadMain latches shared.ready shared
      (h1OriginProgram shared defaultScript routes) stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait shared.ready with
  | .ok port =>
      pure { port := port, shared := shared, stopCell := stopCell, thread := thread,
             stopped := ← Std.Mutex.new (false : Bool) }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the h1 origin peer failed to start: {detail}")

def startH1Origin (script : OriginScript) : IO H1OriginPeer :=
  startH1OriginRoutes script #[]

def stopOriginPeer (shared : OriginShared) (stopCell : LeanIn.Task.Join Unit)
    (thread : _root_.Task (Except IO.Error Unit)) (stopped : Std.Mutex Bool) :
    IO (Except IO.Error Unit) := do
  let first ← stopped.atomically do
    let already ← get
    if already then pure false else do
      set true
      pure true
  if first then do
    let push ← shared.push
    LeanIn.Task.Join.resolveFirst stopCell push ()
  IO.wait thread

def H1OriginPeer.stop (peer : H1OriginPeer) : IO Unit := do
  match ← stopOriginPeer peer.shared peer.stopCell peer.thread peer.stopped with
  | .ok () => pure ()
  | .error error => throw error

def H1OriginPeer.acceptsCount (peer : H1OriginPeer) : IO Nat :=
  peer.shared.acceptsCount

def H1OriginPeer.requestsSnapshot (peer : H1OriginPeer) : IO (Array OriginRequest) :=
  peer.shared.requestsSnapshot

def H1OriginPeer.tokensSentSnapshot (peer : H1OriginPeer) : IO (Array OriginTokenSent) :=
  peer.shared.sentSnapshot

def H1OriginPeer.bodiesSnapshot (peer : H1OriginPeer) : IO (Array OriginBodyPiece) :=
  peer.shared.bodiesSnapshot

def H1OriginPeer.framesSnapshot (peer : H1OriginPeer) : IO (Array OriginFrame) :=
  peer.shared.framesSnapshot

def H1OriginPeer.closesCount (peer : H1OriginPeer) : IO Nat :=
  peer.shared.closesCount

def H1OriginPeer.failuresSnapshot (peer : H1OriginPeer) : IO (Array String) :=
  peer.shared.failuresSnapshot

/-! ## Scripted h2c SSE origin peer -/

structure H2OriginConfig where
  defaultScript : OriginScript
  routes : Array OriginRoute := #[]
  serverSettings : Http.H2.ServerSettings := {}

structure H2OriginPeer where
  port : Nat
  shared : OriginShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

structure H2OriginConnCtx where
  shared : OriginShared
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  buf : IO.Ref ByteArray
  sendLock : LeanIn.Task.Sync.Mutex

def H2OriginConnCtx.recordFrame (ctx : H2OriginConnCtx) (direction : String)
    (frame : Http.H2.Codec.Frame) (path? : Option String := none) : IO Unit := do
  let payload :=
    match Http.H2.Codec.applicationPayload? frame with
    | .ok bytes => bytes
    | .error _ => frame.payload
  ctx.shared.recordFrame {
    connection := ctx.connId, direction := direction, kind := h2FrameKind frame,
    streamId := frame.streamId,
    endStream := (frame.frameType == .data || frame.frameType == .headers)
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream,
    ack := (frame.frameType == .settings || frame.frameType == .ping)
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack,
    path? := path?, payload := payload }

partial def h2OriginRecvMore (ctx : H2OriginConnCtx) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let outcome : Option (Option ByteArray) ←
    try
      let got? ← LeanIn.Runtime.Conn.recv ctx.conn ctx.hooks 65536
      pure (some got?)
    catch _ => pure none
  match outcome with
  | none => pure false
  | some none => pure false
  | some (some bytes) =>
      if bytes.isEmpty then h2OriginRecvMore ctx
      else do
        let current ← ioAsync ctx.buf.get
        ioAsync (ctx.buf.set (current ++ bytes))
        pure true

partial def h2OriginReadFrame? (ctx : H2OriginConnCtx) :
    LeanIn.Task.EAsync IO.Error (Option Http.H2.Codec.Frame) := do
  let buffer ← ioAsync ctx.buf.get
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) => do
      ioAsync (ctx.buf.set (buffer.extract consumed buffer.size))
      pure (some frame)
  | .error .incompleteHeader =>
      let more ← h2OriginRecvMore ctx
      if more then h2OriginReadFrame? ctx else pure none
  | .error (.incompletePayload _ _) =>
      let more ← h2OriginRecvMore ctx
      if more then h2OriginReadFrame? ctx else pure none
  | .error error => do
      ioAsync (ctx.shared.recordFailure
        s!"h2 origin connection {ctx.connId}: frame decode failed: {reprStr error}")
      pure none

partial def h2OriginReadAtLeast (ctx : H2OriginConnCtx) (count : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let buffer ← ioAsync ctx.buf.get
  if buffer.size >= count then pure true
  else
    let more ← h2OriginRecvMore ctx
    if more then h2OriginReadAtLeast ctx count else pure false

partial def h2OriginReadPreface (ctx : H2OriginConnCtx) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let enough ← h2OriginReadAtLeast ctx 24
  if !enough then pure false
  else do
    let buffer ← ioAsync ctx.buf.get
    if buffer.extract 0 24 == Http.H2.connectionPreface then do
      ioAsync (ctx.buf.set (buffer.extract 24 buffer.size))
      pure true
    else do
      ioAsync (ctx.shared.recordFailure
        s!"h2 origin connection {ctx.connId}: client preface did not match")
      pure false

def H2OriginConnCtx.sendFrame (ctx : H2OriginConnCtx) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let _ ← LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Sync.Mutex.lock ctx.sendLock)
  let outcome : Except IO.Error Unit ←
    try
      match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
      | .error error => pure (.error (.userError s!"h2 origin encode failed: {reprStr error}"))
      | .ok bytes => do
          let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
          ioAsync (ctx.recordFrame "server" frame)
          pure (.ok ())
    catch error => pure (.error error)
  let push ← ioAsync ctx.shared.push
  ioAsync (LeanIn.Task.Sync.Mutex.unlock ctx.sendLock push)
  match outcome with
  | .ok () => pure ()
  | .error error => throw error

def H2OriginConnCtx.sendHeaders (ctx : H2OriginConnCtx) (streamId : UInt32)
    (status : Nat) (headers : Array (String × String)) (endStream : Bool := false) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let frame := h2HeadersFrame streamId (h2ResponseFields status headers) endStream
  ctx.sendFrame frame

def H2OriginConnCtx.sendTrailers (ctx : H2OriginConnCtx) (streamId : UInt32)
    (fields : Array (String × String)) : LeanIn.Task.EAsync IO.Error Unit := do
  let hpackFields := fields.map fun (name, value) => hpackField name value
  let block := encodeHpackFields hpackFields
  ctx.sendFrame {
    frameType := .headers,
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
      Http.H2.Codec.Flags.endStream,
    streamId := streamId, payload := block }

def H2OriginConnCtx.performFailure (ctx : H2OriginConnCtx) (streamId : UInt32)
    (failure : OriginFailure) : LeanIn.Task.EAsync IO.Error Unit := do
  match failure with
  | .withhold => pure ()
  | .reset errorCode =>
      try ctx.sendFrame (h2RstFrame streamId errorCode) catch _ => pure ()
  | .closeConnection =>
      ioAsync (do try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())
  | .goAway errorCode lastStreamId? =>
      let lastStreamId := lastStreamId?.getD streamId
      let payload := u32Bytes (lastStreamId &&& 0x7fffffff) ++ u32Bytes errorCode
      let frame : Http.H2.Codec.Frame := {
        frameType := .goAway, flags := Http.H2.Codec.Flags.none,
        streamId := 0, payload := payload }
      (try ctx.sendFrame frame catch _ => pure ())
      ioAsync (do try LeanIn.Runtime.Io.close ctx.conn catch _ => pure ())

partial def h2OriginSendScript (ctx : H2OriginConnCtx) (streamId : UInt32)
    (path : String) (script : OriginScript) (endLatch : Latch) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match script.failBeforeHead with
  | some failure => ctx.performFailure streamId failure
  | none => do
      (try ctx.sendHeaders streamId script.status script.headers false catch _ => pure ())
      let tokenCount :=
        match script.failAfterTokens with
        | some (count, _) => min count script.tokens.size
        | none => script.tokens.size
      let rec sendTokens (index : Nat) :
          LeanIn.Task.EAsync IO.Error (Option Unit) := do
        if index >= tokenCount then pure none
        else do
          if ← ioAsync (ctx.shared.isStreamCancelled ctx.connId streamId) then
            pure (some ())
          else do
            let token := script.tokens[index]!
            match token.gate with
            | some gate => Latch.await gate
            | none => pure ()
            if ← ioAsync (ctx.shared.isStreamCancelled ctx.connId streamId) then
              pure (some ())
            else do
              let sent ← try
                  ctx.sendFrame (h2DataFrame streamId token.bytes false)
                  pure true
                catch _ => pure false
              if !sent then pure (some ())
              else do
                ioAsync (ctx.shared.recordSent {
                  connection := ctx.connId, path := path, index := index, bytes := token.bytes })
                sendTokens (index + 1)
      match ← sendTokens 0 with
      | some () => pure ()
      | none =>
          match script.failAfterTokens with
          | some (_, failure) => ctx.performFailure streamId failure
          | none => do
              if script.endAfterRequestBody then Latch.await endLatch
              try
                if script.trailers.isEmpty then
                  ctx.sendFrame (h2DataFrame streamId ByteArray.empty true)
                else
                  ctx.sendTrailers streamId script.trailers
              catch _ => pure ()

partial def h2OriginConnectionMain (shared : OriginShared) (config : H2OriginConfig)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let sendLock ← ioAsync LeanIn.Task.Sync.Mutex.new
    let ctx : H2OriginConnCtx := {
      shared := shared, connId := connId, conn := conn, hooks := hooks, buf := buf,
      sendLock := sendLock }
    let prefaceOk ← h2OriginReadPreface ctx
    if !prefaceOk then do
      ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
      ioAsync (shared.recordClose)
    else do
      match ← h2OriginReadFrame? ctx with
      | none => do
          ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
          ioAsync (shared.recordClose)
      | some settingsFrame => do
          ioAsync (ctx.recordFrame "client" settingsFrame)
          if settingsFrame.frameType != .settings
              || Http.H2.Codec.Flags.has settingsFrame.flags Http.H2.Codec.Flags.ack then
            ioAsync (shared.recordFailure
              s!"h2 origin connection {connId}: first client frame was not SETTINGS")
            ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
            ioAsync (shared.recordClose)
          else do
            match Http.H2.Codec.Settings.frame
                (Http.H2.Server.advertisedSettings config.serverSettings) with
            | .error error =>
                ioAsync (shared.recordFailure
                  s!"h2 origin connection {connId}: invalid server settings: {reprStr error}")
                ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                ioAsync (shared.recordClose)
            | .ok serverSettingsFrame => do
                ctx.sendFrame serverSettingsFrame
                ctx.sendFrame Http.H2.Codec.Settings.ackFrame
                let rec loop (paths : List (UInt32 × String × Latch)) :
                    LeanIn.Task.EAsync IO.Error Unit := do
                  match ← h2OriginReadFrame? ctx with
                  | none => do
                      ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                      ioAsync (shared.recordClose)
                  | some frame => do
                      let fields? : Option (Array (String × String)) :=
                        if frame.frameType == .headers then
                          match Http.H2.Codec.applicationPayload? frame with
                          | .error _ => none
                          | .ok block =>
                              match decodeHpackFields block with
                              | .error _ => none
                              | .ok fields => some fields
                        else none
                      let path? := fields?.bind fun fields =>
                        (fields.find? (fun field => field.1 == ":path")).map Prod.snd
                      ioAsync (ctx.recordFrame "client" frame path?)
                      if frame.frameType == .data then do
                        let payload :=
                          match Http.H2.Codec.applicationPayload? frame with
                          | .ok bytes => bytes
                          | .error _ => frame.payload
                        let endStream := Http.H2.Codec.Flags.has frame.flags
                          Http.H2.Codec.Flags.endStream
                        let path :=
                          match paths.find? (fun entry => entry.1 == frame.streamId) with
                          | some entry => entry.2.1
                          | none => ""
                        ioAsync (shared.recordBody {
                          connection := connId, streamId := frame.streamId, path := path,
                          bytes := payload, endStream := endStream })
                        if endStream then
                          match paths.find? (fun entry => entry.1 == frame.streamId) with
                          | some entry => ioAsync (Latch.release entry.2.2)
                          | none => pure ()
                      if frame.frameType == .rstStream then
                        ioAsync (shared.recordCancelledStream connId frame.streamId)
                      if frame.frameType == .settings
                          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
                        ctx.sendFrame Http.H2.Codec.Settings.ackFrame
                      else if frame.frameType == .ping
                          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
                        ctx.sendFrame {
                          frameType := .ping, flags := Http.H2.Codec.Flags.ack,
                          streamId := 0, payload := frame.payload }
                      else if frame.frameType == .headers then
                        match path? with
                        | some path =>
                            let script := chooseScript config.defaultScript config.routes path
                            let method :=
                              match fields? with
                              | some fields =>
                                  match fields.find? (fun field => field.1 == ":method") with
                                  | some (_, method) => method
                                  | none => "GET"
                              | none => "GET"
                            let regular : Array (String × String) :=
                              match fields? with
                              | some fields => fields.filter fun (name, _) => !name.startsWith ":"
                              | none => #[]
                            ioAsync (shared.recordRequest {
                              connection := connId, method := method, target := path,
                              path := path, headers := regular })
                            let endLatch ← ioAsync Latch.new
                            let push ← ioAsync shared.push
                            ioAsync (Latch.attachPush endLatch push)
                            if Http.H2.Codec.Flags.has frame.flags
                                Http.H2.Codec.Flags.endStream then
                              ioAsync (Latch.release endLatch)
                            let paths := (frame.streamId, path, endLatch) ::
                              paths.filter (fun entry => entry.1 != frame.streamId)
                            let _ ← LeanIn.Task.MonadAsync.spawn
                              (try h2OriginSendScript ctx frame.streamId path script endLatch
                               catch _ => pure ())
                            loop paths
                        | none => loop paths
                      else if frame.frameType == .rstStream then
                        loop paths
                      else
                        loop paths
                loop []
  catch error => do
    ioAsync (shared.recordFailure
      s!"h2 origin connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose)

partial def h2OriginAcceptLoop (shared : OriginShared) (config : H2OriginConfig)
    (listener : LeanIn.Runtime.Listener) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnection)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (h2OriginConnectionMain shared config connId conn hooks)
      h2OriginAcceptLoop shared config listener hooks

def h2OriginProgram (shared : OriginShared) (config : H2OriginConfig)
    (stopCell : LeanIn.Task.Join Unit) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let _ ← LeanIn.Task.MonadAsync.spawn
    (h2OriginAcceptLoop shared config listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())

def startH2OriginConfig (config : H2OriginConfig) : IO H2OriginPeer := do
  let shared ← OriginShared.new
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let latches := routesLatches config.defaultScript config.routes
  let thread ← IO.asTask
    (originThreadMain latches shared.ready shared
      (h2OriginProgram shared config) stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait shared.ready with
  | .ok port =>
      pure { port := port, shared := shared, stopCell := stopCell, thread := thread,
             stopped := ← Std.Mutex.new (false : Bool) }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the h2 origin peer failed to start: {detail}")

def startH2OriginRoutes (defaultScript : OriginScript)
    (routes : Array OriginRoute := #[]) : IO H2OriginPeer :=
  startH2OriginConfig { defaultScript := defaultScript, routes := routes }

def startH2Origin (script : OriginScript) : IO H2OriginPeer :=
  startH2OriginConfig { defaultScript := script }

def H2OriginPeer.stop (peer : H2OriginPeer) : IO Unit := do
  match ← stopOriginPeer peer.shared peer.stopCell peer.thread peer.stopped with
  | .ok () => pure ()
  | .error error => throw error

def H2OriginPeer.acceptsCount (peer : H2OriginPeer) : IO Nat :=
  peer.shared.acceptsCount

def H2OriginPeer.requestsSnapshot (peer : H2OriginPeer) : IO (Array OriginRequest) :=
  peer.shared.requestsSnapshot

def H2OriginPeer.tokensSentSnapshot (peer : H2OriginPeer) : IO (Array OriginTokenSent) :=
  peer.shared.sentSnapshot

def H2OriginPeer.bodiesSnapshot (peer : H2OriginPeer) : IO (Array OriginBodyPiece) :=
  peer.shared.bodiesSnapshot

def H2OriginPeer.framesSnapshot (peer : H2OriginPeer) : IO (Array OriginFrame) :=
  peer.shared.framesSnapshot

def H2OriginPeer.closesCount (peer : H2OriginPeer) : IO Nat :=
  peer.shared.closesCount

def H2OriginPeer.failuresSnapshot (peer : H2OriginPeer) : IO (Array String) :=
  peer.shared.failuresSnapshot

/-! ## Downstream observation values -/

structure DownstreamHead where
  version : Version
  statusCode : Nat
  headers : Array Header
deriving Repr, BEq

inductive DownstreamEvent where
  | head (head : DownstreamHead)
  | data (bytes : ByteArray)
  | trailers (fields : Array Header)
  | end

/-! ## Raw HTTP/1.1 downstream client -/

structure H1ClientState where
  wire : ByteArray := ByteArray.empty
  decoder : Http.Wire.DecoderState
  fed : Nat := 0
  head? : Option Http.Wire.ResponseHead := none
  trailersPending : Option (Array Header) := none
  trailersEmitted : Bool := false
  endPending : Bool := false
  ended : Bool := false

structure H1Client where
  sock : LeanIn.Net.Tcp.Client
  state : IO.Ref H1ClientState

def H1Client.connect (port : Nat) (method : Http.Method := .get) :
    LeanIn.Task.EAsync IO.Error H1Client := do
  let sock ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let state ← ioAsync (IO.mkRef {
    wire := ByteArray.empty
    decoder := Http.Wire.DecoderState.initialFor method })
  pure { sock := sock, state := state }

def H1Client.sendRaw (client : H1Client) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit :=
  LeanIn.Net.Tcp.send client.sock bytes

/-- Prepare the client for the next request on the same connection: a fresh state after a
completed response reuses the socket, while an incomplete response refuses with a clear error. -/
def H1Client.prepareRequest (client : H1Client) (method : Http.Method) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let st ← ioAsync client.state.get
  if st.ended then
    ioAsync (client.state.set {
      wire := ByteArray.empty,
      decoder := Http.Wire.DecoderState.initialFor method,
      fed := 0, head? := none, trailersPending := none,
      trailersEmitted := false, endPending := false, ended := false })
  else if st.head?.isSome || st.fed > 0 then
    throw (.userError "the HTTP/1.1 client sent a new request before the previous response ended")
  else
    ioAsync (client.state.set { st with
      decoder := Http.Wire.DecoderState.initialFor method })

def H1Client.sendRequest (client : H1Client) (method : Http.Method) (path : String)
    (headers : Array (String × String) := #[]) (body : ByteArray := ByteArray.empty) :
    LeanIn.Task.EAsync IO.Error Unit := do
  H1Client.prepareRequest client method
  let headers :=
    if body.isEmpty then headers
    else if headers.any (fun (name, _) => name.toLower == "content-length") then headers
    else headers.push ("Content-Length", toString body.size)
  let headerLines := headers.foldl (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let request :=
    s!"{method.toString} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{headerLines}\r\n"
  H1Client.sendRaw client (request.toUTF8 ++ body)

def H1Client.sendGet (client : H1Client) (path : String)
    (headers : Array (String × String) := #[]) : LeanIn.Task.EAsync IO.Error Unit :=
  H1Client.sendRequest client .get path headers

def H1Client.sendPost (client : H1Client) (path : String) (body : ByteArray)
    (headers : Array (String × String) := #[]) : LeanIn.Task.EAsync IO.Error Unit :=
  H1Client.sendRequest client .post path headers body

/-- Send the head of a chunked request body; the caller follows with `sendChunk` pieces and
`sendChunkedEnd`. -/
def H1Client.sendChunkedHead (client : H1Client) (method : Http.Method) (path : String)
    (headers : Array (String × String) := #[]) : LeanIn.Task.EAsync IO.Error Unit := do
  H1Client.prepareRequest client method
  let headers :=
    if headers.any (fun (name, _) => name.toLower == "transfer-encoding") then headers
    else headers.push ("Transfer-Encoding", "chunked")
  let headerLines := headers.foldl (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let request :=
    s!"{method.toString} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{headerLines}\r\n"
  H1Client.sendRaw client request.toUTF8

def H1Client.sendChunk (client : H1Client) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit :=
  H1Client.sendRaw client (chunkFrameBytes bytes)

def H1Client.sendChunkedEnd (client : H1Client) :
    LeanIn.Task.EAsync IO.Error Unit :=
  H1Client.sendRaw client "0\r\n\r\n".toUTF8

def H1Client.close (client : H1Client) : LeanIn.Task.EAsync IO.Error Unit :=
  LeanIn.Net.Tcp.close client.sock

partial def H1Client.recvMore (client : H1Client) : LeanIn.Task.EAsync IO.Error Bool := do
  match ← LeanIn.Net.Tcp.recv client.sock 65536 with
  | none => pure false
  | some chunk => do
      let st ← ioAsync client.state.get
      ioAsync (client.state.set { st with wire := st.wire ++ chunk })
      pure true

partial def H1Client.nextEvent? (client : H1Client) :
    LeanIn.Task.EAsync IO.Error (Option DownstreamEvent) := do
  let st ← ioAsync client.state.get
  if st.ended then pure none
  else if st.endPending then
    match st.trailersPending with
    | some fields =>
        if !st.trailersEmitted then do
          ioAsync (client.state.set { st with trailersEmitted := true })
          pure (some (.trailers fields))
        else do
          ioAsync (client.state.set { st with ended := true })
          pure (some .end)
    | none => do
        ioAsync (client.state.set { st with ended := true })
        pure (some .end)
  else if st.head?.isNone then
    match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) st.wire with
    | .ok (head, _) => do
        ioAsync (client.state.set { st with head? := some head })
        pure (some (.head {
          version := head.version
          statusCode := head.status.code
          headers := head.headers }))
    | .error .headIncomplete => do
        let more ← H1Client.recvMore client
        if more then H1Client.nextEvent? client
        else throw (.userError "the HTTP/1.1 peer closed before a complete response head arrived")
    | .error error =>
        throw (.userError s!"the served HTTP/1.1 response head does not parse: {reprStr error}")
  else do
    let newBytes := st.wire.extract st.fed st.wire.size
    match Http.Wire.Decoder.step ({} : Http.Wire.Limits) st.decoder newBytes with
    | .data bytes next => do
        ioAsync (client.state.set {
          st with decoder := next, fed := st.wire.size })
        if bytes.size > 0 then
          pure (some (.data bytes))
        else
          H1Client.nextEvent? client
    | .needMore next => do
        ioAsync (client.state.set { st with decoder := next, fed := st.wire.size })
        if newBytes.size > 0 then
          H1Client.nextEvent? client
        else do
          let more ← H1Client.recvMore client
          if more then H1Client.nextEvent? client
          else
            match Http.Wire.Decoder.endOfInput next with
            | .terminal trailers => do
                ioAsync (client.state.set {
                  st with decoder := next, fed := st.wire.size,
                          trailersPending := if trailers.isEmpty then none else some trailers,
                          endPending := true })
                H1Client.nextEvent? client
            | .error error =>
                throw (.userError
                  s!"the served HTTP/1.1 response body ended incomplete: {reprStr error}")
            | _ =>
                throw (.userError
                  "the served HTTP/1.1 response body reached an unexpected end-of-input state")
    | .terminal trailers => do
        ioAsync (client.state.set {
          st with decoder := Http.Wire.DecoderState.terminal, fed := st.wire.size,
                  trailersPending := if trailers.isEmpty then none else some trailers,
                  endPending := true })
        H1Client.nextEvent? client
    | .error error =>
        throw (.userError s!"the served HTTP/1.1 response body does not parse: {reprStr error}")

def H1Client.receivedBytes (client : H1Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let st ← ioAsync client.state.get
  pure st.wire

partial def H1Client.readAllAcc (client : H1Client) (head? : Option DownstreamHead)
    (body : ByteArray) (trailers : Array Header) :
    LeanIn.Task.EAsync IO.Error (DownstreamHead × ByteArray × Array Header) := do
  match ← H1Client.nextEvent? client with
  | none =>
      match head? with
      | some head => pure (head, body, trailers)
      | none => throw (.userError "the HTTP/1.1 response completed before a head arrived")
  | some (.head head) => H1Client.readAllAcc client (some head) body trailers
  | some (.data bytes) => H1Client.readAllAcc client head? (body ++ bytes) trailers
  | some (.trailers fields) => H1Client.readAllAcc client head? body fields
  | some .end =>
      match head? with
      | some head => pure (head, body, trailers)
      | none => throw (.userError "the HTTP/1.1 response ended before a head arrived")

def H1Client.readAll (client : H1Client) :
    LeanIn.Task.EAsync IO.Error (DownstreamHead × ByteArray × Array Header) :=
  H1Client.readAllAcc client none ByteArray.empty #[]

/-! ## Raw HTTP/2 downstream client -/

structure H2StreamState where
  events : Array DownstreamEvent := #[]
  headSeen : Bool := false
  complete : Bool := false
  resetDetail : Option String := none
  pendingHeaders : Option (Bool × Array ByteArray) := none
deriving Inhabited

structure H2ClientState where
  streams : Array (UInt32 × H2StreamState) := #[]
deriving Inhabited

structure H2Client where
  sock : LeanIn.Net.Tcp.Client
  buf : IO.Ref ByteArray
  frames : IO.Ref (Array Http.H2.Codec.Frame)
  state : IO.Ref H2ClientState

def decodeOneFrame (buffer : ByteArray) :
    Except String (Option (Http.H2.Codec.Frame × ByteArray)) :=
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) =>
      .ok (some (frame, buffer.extract consumed buffer.size))
  | .error .incompleteHeader => .ok none
  | .error (.incompletePayload _ _) => .ok none
  | .error error => .error s!"the HTTP/2 peer frame is invalid: {reprStr error}"

partial def H2Client.nextFrame? (client : H2Client) :
    LeanIn.Task.EAsync IO.Error (Option Http.H2.Codec.Frame) := do
  let buffer ← ioAsync client.buf.get
  match decodeOneFrame buffer with
  | .error message => throw (.userError message)
  | .ok (some (frame, rest)) => do
      ioAsync (client.buf.set rest)
      ioAsync (client.frames.modify fun frames => frames.push frame)
      pure (some frame)
  | .ok none =>
      match ← LeanIn.Net.Tcp.recv client.sock 65536 with
      | none => pure none
      | some chunk => do
          ioAsync (client.buf.set (buffer ++ chunk))
          H2Client.nextFrame? client

def H2Client.sendFrame (client : H2Client) (frame : Http.H2.Codec.Frame) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match Http.H2.Codec.encode frame with
  | .error error => throw (.userError s!"the HTTP/2 client frame cannot encode: {reprStr error}")
  | .ok bytes => LeanIn.Net.Tcp.send client.sock bytes

def h2ClientSettings (initialWindowSize : Option Nat) :
    Array Http.H2.Codec.Settings.Setting :=
  match initialWindowSize with
  | none => Http.H2.clientSettings
  | some size =>
      Http.H2.clientSettings.filter (fun setting => setting.id != .initialWindowSize)
        ++ #[{ id := .initialWindowSize, value := UInt32.ofNat size }]

partial def H2Client.awaitServerSettings (client : H2Client) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← H2Client.nextFrame? client with
  | none => throw (.userError "the HTTP/2 server closed before its SETTINGS frame")
  | some frame =>
      if frame.frameType == .settings
          && !Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        pure ()
      else if frame.frameType == .settings
          && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
        H2Client.awaitServerSettings client
      else
        H2Client.awaitServerSettings client

def H2Client.connect (port : Nat) (initialWindowSize : Option Nat := none) :
    LeanIn.Task.EAsync IO.Error H2Client := do
  let sock ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let settings := h2ClientSettings initialWindowSize
  let settingsFrame ← match Http.H2.Codec.Settings.frame settings with
    | .ok frame => pure frame
    | .error error => throw (.userError s!"the HTTP/2 client SETTINGS is invalid: {reprStr error}")
  let settingsBytes ← match Http.H2.Codec.encode settingsFrame with
    | .ok bytes => pure bytes
    | .error error => throw (.userError s!"the HTTP/2 client SETTINGS cannot encode: {reprStr error}")
  let _ ← LeanIn.Net.Tcp.send sock (Http.H2.connectionPreface ++ settingsBytes)
  let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
  let frames ← ioAsync (IO.mkRef (#[] : Array Http.H2.Codec.Frame))
  let state ← ioAsync (IO.mkRef ({} : H2ClientState))
  let client : H2Client := { sock := sock, buf := buf, frames := frames, state := state }
  H2Client.awaitServerSettings client
  H2Client.sendFrame client Http.H2.Codec.Settings.ackFrame
  pure client

def H2Client.ensureStream (client : H2Client) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let state ← ioAsync client.state.get
  if state.streams.any (fun entry => entry.1 == streamId) then
    pure ()
  else
    ioAsync (client.state.set { state with streams := state.streams.push (streamId, {}) })

def H2Client.sendRequestWith (client : H2Client) (streamId : UInt32)
    (method : String) (path : String) (regular : Array (String × String) := #[])
    (endStream : Bool := true) : LeanIn.Task.EAsync IO.Error Unit := do
  H2Client.ensureStream client streamId
  let fields :=
    #[hpackField ":method" method, hpackField ":scheme" "http",
      hpackField ":authority" "127.0.0.1", hpackField ":path" path]
      ++ regular.map fun (name, value) => hpackField name value
  H2Client.sendFrame client (h2HeadersFrame streamId fields endStream)

def H2Client.sendRequest (client : H2Client) (streamId : UInt32) (path : String)
    (regular : Array (String × String) := #[]) : LeanIn.Task.EAsync IO.Error Unit :=
  H2Client.sendRequestWith client streamId "GET" path regular true

def H2Client.sendData (client : H2Client) (streamId : UInt32) (bytes : ByteArray)
    (endStream : Bool := false) : LeanIn.Task.EAsync IO.Error Unit :=
  H2Client.sendFrame client (h2DataFrame streamId bytes endStream)

def H2Client.sendTrailers (client : H2Client) (streamId : UInt32)
    (fields : Array (String × String)) : LeanIn.Task.EAsync IO.Error Unit := do
  let block := encodeHpackFields (fields.map fun (name, value) => hpackField name value)
  H2Client.sendFrame client {
    frameType := .headers,
    flags := Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders
      Http.H2.Codec.Flags.endStream,
    streamId := streamId, payload := block }

def H2Client.sendRequestWithBody (client : H2Client) (streamId : UInt32)
    (method : String) (path : String) (body : ByteArray)
    (regular : Array (String × String) := #[])
    (endStream : Bool := true) : LeanIn.Task.EAsync IO.Error Unit := do
  H2Client.sendRequestWith client streamId method path regular (endStream := body.isEmpty && endStream)
  if !body.isEmpty then
    H2Client.sendData client streamId body endStream

def H2Client.sendWindowUpdate (client : H2Client) (streamId : UInt32)
    (increment : Nat) : LeanIn.Task.EAsync IO.Error Unit :=
  H2Client.sendFrame client (h2WindowUpdateFrame streamId increment)

def H2Client.rstStream (client : H2Client) (streamId : UInt32)
    (errorCode : UInt32 := 8) : LeanIn.Task.EAsync IO.Error Unit :=
  H2Client.sendFrame client (h2RstFrame streamId errorCode)

def H2StreamState.withEvents (stream : H2StreamState)
    (events : Array DownstreamEvent) : H2StreamState :=
  { stream with events := stream.events ++ events }

def applyH2HeaderBlock (stream : H2StreamState) (block : ByteArray)
    (endStream : Bool) : Except String H2StreamState := do
  let fields ← decodeHpackFields block
  if !stream.headSeen then do
    let status ← match fields.findSome? (fun field =>
        if field.1 == ":status" then field.2.toNat? else none) with
      | some status => pure status
      | none => throw "the HTTP/2 response HEADERS carried no :status field"
    let regular := fields.filterMap fun (name, value) =>
      if name.startsWith ":" then none
      else
        match Header.of? name value with
        | .ok header => some header
        | .error _ => none
    let head : DownstreamHead := {
      version := { major := 2, minor := none }
      statusCode := status
      headers := regular }
    let events : Array DownstreamEvent :=
      if endStream then #[.head head, .end] else #[.head head]
    pure { stream with headSeen := true, complete := endStream,
                       events := stream.events ++ events, pendingHeaders := none }
  else do
    if !endStream then
      throw "an HTTP/2 response trailers HEADERS frame did not carry END_STREAM"
    let regular := fields.filterMap fun (name, value) =>
      if name.startsWith ":" then none
      else
        match Header.of? name value with
        | .ok header => some header
        | .error _ => none
    let events : Array DownstreamEvent :=
      (if regular.isEmpty then #[] else #[.trailers regular]) ++ #[.end]
    pure { stream with complete := true, events := stream.events ++ events,
                       pendingHeaders := none }

def applyH2Frame (stream : H2StreamState) (frame : Http.H2.Codec.Frame) :
    Except String H2StreamState := do
  if stream.complete then
    pure stream
  else
    match frame.frameType with
    | .headers => do
        let block ← match Http.H2.Codec.applicationPayload? frame with
          | .ok block => pure block
          | .error error => throw s!"malformed HEADERS frame: {reprStr error}"
        let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
        if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders then
          applyH2HeaderBlock stream block endStream
        else
          pure { stream with pendingHeaders := some (endStream, #[block]) }
    | .continuation => do
        match stream.pendingHeaders with
        | none => throw "a CONTINUATION arrived with no open header block"
        | some (endStream, fragments) =>
            let fragments := fragments.push frame.payload
            if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders then
              let block := fragments.foldl (fun acc fragment => acc ++ fragment) ByteArray.empty
              applyH2HeaderBlock { stream with pendingHeaders := none } block endStream
            else
              pure { stream with pendingHeaders := some (endStream, fragments) }
    | .data => do
        let payload ← match Http.H2.Codec.applicationPayload? frame with
          | .ok payload => pure payload
          | .error error => throw s!"malformed DATA frame: {reprStr error}"
        let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
        let withData :=
          if payload.isEmpty then stream
          else { stream with events := stream.events.push (.data payload) }
        if endStream then
          pure { withData with complete := true, events := withData.events.push .end }
        else
          pure withData
    | .rstStream => do
        let code? : Option UInt32 :=
          if frame.payload.size >= 4 then
            some (UInt32.ofNat
              ((frame.payload.get! 0).toNat <<< 24
               + (frame.payload.get! 1).toNat <<< 16
               + (frame.payload.get! 2).toNat <<< 8
               + (frame.payload.get! 3).toNat))
          else none
        let detail :=
          match code? with
          | some code => s!"the HTTP/2 stream was reset with code {code}"
          | none => "the HTTP/2 stream was reset"
        pure { stream with complete := true, resetDetail := some detail }
    | .goAway => pure stream
    | _ => pure stream

def updateH2StateWithFrame (state : H2ClientState) (frame : Http.H2.Codec.Frame) :
    Except String H2ClientState := do
  let mut streams := state.streams
  for index in [:streams.size] do
    let entry := streams[index]!
    if entry.1 == frame.streamId then
      let next ← applyH2Frame entry.2 frame
      streams := streams.set! index (entry.1, next)
    else if frame.frameType == .goAway && !entry.2.complete then
      let lastStreamId :=
        if frame.payload.size >= 4 then
          ((frame.payload.get! 0).toNat <<< 24
           + (frame.payload.get! 1).toNat <<< 16
           + (frame.payload.get! 2).toNat <<< 8
           + (frame.payload.get! 3).toNat) &&& 0x7fffffff
        else 0
      if entry.1.toNat > lastStreamId then
        let updated : H2StreamState := { entry.2 with complete := true, resetDetail := some "the HTTP/2 connection received GOAWAY above the stream" }
        streams := streams.set! index (entry.1, updated)
  pure { state with streams := streams }

def H2Client.popEvent (client : H2Client) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error (Option DownstreamEvent) := do
  let state ← ioAsync client.state.get
  let mut found : Option (Option DownstreamEvent) := none
  let mut streams := state.streams
  for index in [:streams.size] do
    let entry := streams[index]!
    if entry.1 == streamId then
      let stream := entry.2
      match stream.events[0]? with
      | some event =>
          let rest := stream.events.extract 1 stream.events.size
          streams := streams.set! index (streamId, { stream with events := rest })
          found := some (some event)
      | none =>
          found := some none
  ioAsync (client.state.set { state with streams := streams })
  match found with
  | some event? => pure event?
  | none => throw (.userError s!"the HTTP/2 stream {streamId} was not opened")

def H2Client.findState (client : H2Client) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error (Option H2StreamState) := do
  let state ← ioAsync client.state.get
  pure (state.streams.find? (fun entry => entry.1 == streamId) |>.map fun entry => entry.2)

partial def H2Client.nextEventFor (client : H2Client) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error (Option DownstreamEvent) := do
  match ← H2Client.popEvent client streamId with
  | some event => pure (some event)
  | none =>
      match ← H2Client.findState client streamId with
      | none => throw (.userError s!"the HTTP/2 stream {streamId} was not opened")
      | some stream =>
          if stream.complete then
            match stream.resetDetail with
            | some detail => throw (.userError detail)
            | none => pure none
          else
            match ← H2Client.nextFrame? client with
            | none =>
                if stream.complete then
                  match stream.resetDetail with
                  | some detail => throw (.userError detail)
                  | none => pure none
                else throw (.userError
                  s!"the HTTP/2 peer closed before stream {streamId} completed")
            | some frame => do
                let state ← ioAsync client.state.get
                match updateH2StateWithFrame state frame with
                | .error detail => throw (.userError detail)
                | .ok next => do
                    ioAsync (client.state.set next)
                    H2Client.nextEventFor client streamId

partial def H2Client.pingBarrier (client : H2Client) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let payload := ByteArray.mk #[0, 1, 2, 3, 4, 5, 6, 7]
  let _ ← H2Client.sendFrame client {
    frameType := .ping, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := payload }
  let rec awaitAck : LeanIn.Task.EAsync IO.Error Unit := do
    match ← H2Client.nextFrame? client with
    | none => throw (.userError "the HTTP/2 peer closed before the PING ACK")
    | some frame =>
        if frame.frameType == .ping
            && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
          pure ()
        else do
          let state ← ioAsync client.state.get
          match updateH2StateWithFrame state frame with
          | .error detail => throw (.userError detail)
          | .ok next => ioAsync (client.state.set next)
          awaitAck
  awaitAck

def H2Client.framesSnapshot (client : H2Client) :
    LeanIn.Task.EAsync IO.Error (Array Http.H2.Codec.Frame) :=
  ioAsync client.frames.get

def H2Client.close (client : H2Client) : LeanIn.Task.EAsync IO.Error Unit :=
  LeanIn.Net.Tcp.close client.sock

partial def H2Client.readAllAcc (client : H2Client) (streamId : UInt32)
    (head? : Option DownstreamHead) (body : ByteArray) (trailers : Array Header) :
    LeanIn.Task.EAsync IO.Error (DownstreamHead × ByteArray × Array Header) := do
  match ← H2Client.nextEventFor client streamId with
  | none =>
      match head? with
      | some head => pure (head, body, trailers)
      | none => throw (.userError "the HTTP/2 response completed before a head arrived")
  | some (.head head) => H2Client.readAllAcc client streamId (some head) body trailers
  | some (.data bytes) => H2Client.readAllAcc client streamId head? (body ++ bytes) trailers
  | some (.trailers fields) => H2Client.readAllAcc client streamId head? body fields
  | some .end =>
      match head? with
      | some head => pure (head, body, trailers)
      | none => throw (.userError "the HTTP/2 response ended before a head arrived")

def H2Client.readAll (client : H2Client) (streamId : UInt32) :
    LeanIn.Task.EAsync IO.Error (DownstreamHead × ByteArray × Array Header) :=
  H2Client.readAllAcc client streamId none ByteArray.empty #[]

end ProxyPeers
