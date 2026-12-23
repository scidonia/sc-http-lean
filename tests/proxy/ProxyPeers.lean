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
deriving Repr, BEq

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
  closes : Std.Mutex Nat
  failures : Std.Mutex (List String)
  frames : Std.Mutex (List OriginFrame)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

def OriginShared.new : IO OriginShared := do
  pure {
    accepts := ← Std.Mutex.new (0 : Nat)
    requests := ← Std.Mutex.new ([] : List OriginRequest)
    sent := ← Std.Mutex.new ([] : List OriginTokenSent)
    closes := ← Std.Mutex.new (0 : Nat)
    failures := ← Std.Mutex.new ([] : List String)
    frames := ← Std.Mutex.new ([] : List OriginFrame)
    ready := ← Ready.new
    pushRef := ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit)) }

def OriginShared.recordFailure (shared : OriginShared) (detail : String) : IO Unit := do
  shared.failures.atomically do set ((← get) ++ [detail])

def OriginShared.recordRequest (shared : OriginShared) (request : OriginRequest) : IO Unit := do
  shared.requests.atomically do set (request :: (← get))

def OriginShared.recordSent (shared : OriginShared) (sent : OriginTokenSent) : IO Unit := do
  shared.sent.atomically do set (sent :: (← get))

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

partial def h1RecvMore (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : IO.Ref ByteArray) : LeanIn.Task.EAsync IO.Error Bool := do
  let outcome : Option (Option ByteArray) ←
    try
      let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
      pure (some got?)
    catch _ => pure none
  match outcome with
  | none => pure false
  | some none => pure false
  | some (some bytes) =>
      if bytes.isEmpty then h1RecvMore conn hooks buf
      else do
        let current ← ioAsync buf.get
        ioAsync (buf.set (current ++ bytes))
        pure true

partial def h1ReadHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : IO.Ref ByteArray) : LeanIn.Task.EAsync IO.Error (Option ByteArray) := do
  let current ← ioAsync buf.get
  match findHeaderEnd current with
  | some index => do
      let head := current.extract 0 (index + 4)
      ioAsync (buf.set (current.extract (index + 4) current.size))
      pure (some head)
  | none =>
      let more ← h1RecvMore conn hooks buf
      if more then h1ReadHead conn hooks buf else pure none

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

partial def h1SendScript (shared : OriginShared) (connId : Nat) (conn : LeanIn.Runtime.Conn)
    (hooks : LeanIn.Runtime.Hooks) (path : String) (script : OriginScript) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let headBytes := h1HeadBytes script
  let _ ← LeanIn.Runtime.Conn.send conn hooks headBytes
  ioAsync (shared.recordFrame {
    connection := connId, direction := "server", kind := "HEAD", streamId := 0,
    payload := headBytes })
  for index in [:script.tokens.size] do
    let token := script.tokens[index]!
    match token.gate with
    | some gate => Latch.await gate
    | none => pure ()
    let chunk := chunkFrameBytes token.bytes
    let _ ← LeanIn.Runtime.Conn.send conn hooks chunk
    ioAsync (shared.recordSent {
      connection := connId, path := path, index := index, bytes := token.bytes })
    ioAsync (shared.recordFrame {
      connection := connId, direction := "server", kind := "CHUNK", streamId := 0,
      payload := token.bytes })
  let terminal := h1TerminalBytes script.trailers
  let _ ← LeanIn.Runtime.Conn.send conn hooks terminal
  ioAsync (shared.recordFrame {
    connection := connId, direction := "server", kind := "TERMINAL", streamId := 0,
    payload := terminal })

partial def h1ConnectionMain (shared : OriginShared) (defaultScript : OriginScript)
    (routes : Array OriginRoute) (connId : Nat) (conn : LeanIn.Runtime.Conn)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
  let rec loop : LeanIn.Task.EAsync IO.Error Unit := do
    match ← h1ReadHead conn hooks buf with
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
            ioAsync (shared.recordRequest {
              connection := connId, method := method, target := target, path := path,
              headers := headers })
            let script := chooseScript defaultScript routes path
            h1SendScript shared connId conn hooks path script
        loop
  try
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
  match Http.H2.Codec.encode frame Http.H2.Codec.defaultMaxFrameSize with
  | .error error => throw (.userError s!"h2 origin encode failed: {reprStr error}")
  | .ok bytes => do
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
      ioAsync (ctx.recordFrame "server" frame)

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

partial def h2OriginSendScript (ctx : H2OriginConnCtx) (streamId : UInt32)
    (path : String) (script : OriginScript) : LeanIn.Task.EAsync IO.Error Unit := do
  ctx.sendHeaders streamId script.status script.headers false
  for index in [:script.tokens.size] do
    let token := script.tokens[index]!
    match token.gate with
    | some gate => Latch.await gate
    | none => pure ()
    ctx.sendFrame (h2DataFrame streamId token.bytes false)
    ioAsync (ctx.shared.recordSent {
      connection := ctx.connId, path := path, index := index, bytes := token.bytes })
  if script.trailers.isEmpty then
    ctx.sendFrame (h2DataFrame streamId ByteArray.empty true)
  else
    ctx.sendTrailers streamId script.trailers

partial def h2OriginConnectionMain (shared : OriginShared) (config : H2OriginConfig)
    (connId : Nat) (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    let buf ← ioAsync (IO.mkRef (ByteArray.empty : ByteArray))
    let ctx : H2OriginConnCtx := {
      shared := shared, connId := connId, conn := conn, hooks := hooks, buf := buf }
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
                let rec loop : LeanIn.Task.EAsync IO.Error Unit := do
                  match ← h2OriginReadFrame? ctx with
                  | none => do
                      ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
                      ioAsync (shared.recordClose)
                  | some frame => do
                      let path? :=
                        if frame.frameType == .headers then
                          match Http.H2.Codec.applicationPayload? frame with
                          | .error _ => none
                          | .ok block =>
                              match decodeHpackFields block with
                              | .error _ => none
                              | .ok fields =>
                                  match fields.find? (fun field => field.1 == ":path") with
                                  | some (_, path) => some path
                                  | none => none
                        else none
                      ioAsync (ctx.recordFrame "client" frame path?)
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
                              match Http.H2.Codec.applicationPayload? frame with
                              | .error _ => "GET"
                              | .ok block =>
                                  match decodeHpackFields block with
                                  | .error _ => "GET"
                                  | .ok fields =>
                                      match fields.find? (fun field => field.1 == ":method") with
                                      | some (_, method) => method
                                      | none => "GET"
                            ioAsync (shared.recordRequest {
                              connection := connId, method := method, target := path,
                              path := path, headers := #[] })
                            h2OriginSendScript ctx frame.streamId path script
                        | none => pure ()
                      else
                        pure ()
                      loop
                loop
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

def H1Client.sendGet (client : H1Client) (path : String)
    (headers : Array (String × String) := #[]) : LeanIn.Task.EAsync IO.Error Unit := do
  let headerLines := headers.foldl (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  let request := s!"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{headerLines}\r\n"
  H1Client.sendRaw client request.toUTF8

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

def H2Client.sendRequest (client : H2Client) (streamId : UInt32) (path : String)
    (regular : Array (String × String) := #[]) : LeanIn.Task.EAsync IO.Error Unit := do
  H2Client.ensureStream client streamId
  let fields :=
    #[hpackField ":method" "GET", hpackField ":scheme" "http",
      hpackField ":authority" "127.0.0.1", hpackField ":path" path]
      ++ regular.map fun (name, value) => hpackField name value
  H2Client.sendFrame client (h2HeadersFrame streamId fields true)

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
    | _ => pure stream

def updateH2StateWithFrame (state : H2ClientState) (frame : Http.H2.Codec.Frame) :
    Except String H2ClientState := do
  let mut streams := state.streams
  for index in [:streams.size] do
    let entry := streams[index]!
    if entry.1 == frame.streamId then
      let next ← applyH2Frame entry.2 frame
      streams := streams.set! index (entry.1, next)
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
          if stream.complete then pure none
          else
            match ← H2Client.nextFrame? client with
            | none =>
                if stream.complete then pure none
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
