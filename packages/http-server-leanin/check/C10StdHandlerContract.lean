/-
  C10: the package's `Std.Http`-shaped `StdHandler` route converts requests and responses.

  Actor: a consumer of `http-server-leanin` that owns an executor, a `ServerContext`, a
  `LeanIn.Runtime.Listener` bound on `127.0.0.1`, and the caller thread's runtime loop
  continuation.

  Boundary: the public `HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming` route, started with
  `LeanIn.Runtime.runOn` on the caller-owned loop and executor and serving the caller's
  already-bound listener. Every exchange is a real loopback TCP exchange between the
  check-owned client and that listener; no internal adapter call is asserted, and no external
  network, model, file, or host wall clock supplies a value the assertions read.

  Given: every scenario builds its own executor, loop, listener, and context. Handlers,
  callbacks, request bodies, response producers, and the route's `Config.date?` provider are
  in-memory values. A scenario that pins a generated `Date`'s value passes
  `Config.date? := some (pure 784111777)` and requires `Sun, 06 Nov 1994 08:49:37 GMT`; a
  scenario that requires only the field's presence, never its value, omits the provider. The
  accepted `Expect: 100-continue` request sends its
  body only after the client has read the route's interim 100; a refused request withholds
  its body unless the route wrongly accepts it, in which case the client sends the declared
  body so the run reaches the refusal assertions instead of waiting.

  When: the check-owned client opens loopback connections to the bound listener and sends
  HTTP/1.1 bytes; it reads response heads and bodies from the connection and, where the
  request asks for it, to end of file.

  Then:
    C10a — each of two simultaneously open clients yields the parsed method, target, named
          request header, and body bytes of its own sent request, the parsed response status,
          raw status-line reason phrase, named field, declared length, framed body, and
          generated Date bound to the exact `Std.Http.Response` the handler returned for that
          target, and a present loopback `Std.Http.Server.RemoteAddr`, distinct and paired
          between the two targets.
    C10b — the accepted request receives an interim 100 `Continue` before the handler is
          recorded, the handler's `onContinue` head is the request head and precedes
          `onRequest`, the body arrives only after 100, and the final response binds to the
          returned one and its head carries a generated `Date` field whose value is not
          pinned; each refused request receives no 100 and a 417 `Expectation Failed`
          with an empty body, at least one `Connection: close` field, and end of file, and
          neither refused target is dispatched.
    C10c — a returned 205 keeps the body its known-length producer emits, and a 200 carrying
          the same marker in the same run is the affirmative control for the same detector.
    C10d — a handler-returned 103 is the sole final head on a close-requested connection:
          its status, raw reason phrase, and named field bind to the returned response, the
          remainder is empty, and the same-run 200 control finds its marker first while the
          103 wire carries none.
    C10e — a valid known-length response emits exactly its declared bytes in two pieces and
          the parsed declaration and body agree with the producer's recorded pieces; an
          overlong attempt on a close-requested response puts none of its marker on the wire,
          while the same-run 200 control carries that marker.
    C10f — an underlength known-length response is notified to `onFailure` at least once even
          though the callback itself raises, and a distinct request on a new connection is
          then served with status and body bound to its handler result.
    C10g — a `.bytes` response whose explicitly supplied `Content-Length` is exactly its body's
          byte count is served with its parsed declaration and body bound to the returned
          response; a supplied decimal length unequal to a `.bytes` body's size, and one unequal
          to a `.stream (some n)` declared length, each notify `onFailure`, and the driver
          answers with a parsed 500 `Internal Server Error` whose body is empty.
    C10h — a `.stream none` producer whose explicitly supplied `Content-Length` equals its two
          recorded pieces is served with its parsed declaration and body bound to that producer
          and the returned response; an overrun whose first piece exceeds the declared value
          puts the head and the declared value on the wire with no bytes after the head, notifies
          `onFailure`, and leaves the fixed-length response incomplete; an
          underrun whose producer returns below the declared value puts exactly its short emitted
          prefix after the head, notifies `onFailure`, and leaves the declared body incomplete.

  Why: the package route is the supported way to serve a `Std.Http`-shaped handler over
  LeanIn, and these assertions pin what a consumer observes about its request conversion,
  peer metadata, response conversion, `Expect` handling, status/body policy, known-length
  enforcement, and failure notification.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-c10-check && lake exe http-server-leanin-c10-check'
-/
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.H1
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Http.Server
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open LeanIn.Runtime
open HttpServerLeanin.StdHandler

namespace C10StdHandlerContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq (label : String) (expected actual : Nat) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {expected}, got {actual}"
    pure false

def checkEqString (label : String) (expected actual : String) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {reprStr expected}, got {reprStr actual}"
    pure false

def checkTrue (label : String) (proposition : Bool) (detail : String) : IO Bool :=
  if proposition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-- Whether `haystack` contains `needle` as a contiguous byte run. -/
def bytesContain (needle haystack : ByteArray) : Bool :=
  let expected := needle.toList
  let actual := haystack.toList
  if expected.isEmpty then true
  else
    (List.range (actual.length - expected.length + 1)).any fun start =>
      (actual.drop start).take expected.length == expected

def checkBytesPresent (label : String) (needle haystack : ByteArray) : IO Bool :=
  if bytesContain needle haystack then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"the wire does not carry {describeBytes needle}"
    pure false

def checkBytesAbsent (label : String) (needle haystack : ByteArray) : IO Bool :=
  if bytesContain needle haystack then do
    reportFailure label s!"the wire carries {describeBytes needle}"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- Whether a response carried any wire byte at all. One detector judges both the affirmative
control and the exchanges that must be refused before commitment. -/
def checkWirePresent (label : String) (wire : ByteArray) : IO Bool :=
  if wire.isEmpty then do
    reportFailure label "no response bytes arrived"
    pure false
  else do
    IO.println s!"PASS {label}"
    pure true

/-- The values a parsed response head carries for `name`, matched case-insensitively. -/
def headerValuesOf (headers : Array Http.Header) (name : String) : Array String :=
  headers.filterMap fun header =>
    if header.nameEq name then some header.value else none

/-! ## The wire response head

  The contract reads the first status line and head of a raw wire reply itself, because the
  incremental response decoder treats 100–199 as interim heads and skips them; a returned
  1xx is the answered head here and must be observed as it was written. -/

/-- The offset of the CRLFCRLF that ends a response head, or `none` before a complete one. -/
partial def findHeadEnd (bytes : ByteArray) : Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i + 3 < bytes.size then
      if bytes.get! i == 0x0D && bytes.get! (i + 1) == 0x0A
          && bytes.get! (i + 2) == 0x0D && bytes.get! (i + 3) == 0x0A then
        some i
      else go (i + 1)
    else none
  go 0

/-- A response head as the wire spells it. -/
structure RawHead where
  version : String
  code : Nat
  reason : String
  fields : Array (String × String)
deriving Repr

def parseStatusLine (line : String) : Except String (String × Nat × String) := do
  match line.splitOn " " with
  | version :: code :: rest =>
      match code.toNat? with
      | some n => pure (version, n, String.intercalate " " rest)
      | none => throw s!"the status line code {reprStr code} is not decimal"
  | _ => throw s!"the status line {reprStr line} is missing a field"

def parseFieldLine (line : String) : Except String (String × String) := do
  match line.splitOn ":" with
  | name :: rest =>
      pure (name.trimAscii.toString.toLower, (String.intercalate ":" rest).trimAscii.toString)
  | _ => throw s!"the field line {reprStr line} has no colon"

def parseHeadBlock (block : ByteArray) : Except String RawHead := do
  let text ← match String.fromUTF8? block with
    | some text => pure text
    | none => throw "the response head is not UTF-8"
  match text.splitOn "\r\n" with
  | [] => throw "the response head has no status line"
  | line :: fieldLines =>
      let (version, code, reason) ← parseStatusLine line
      let parsed ← fieldLines.mapM parseFieldLine
      pure { version, code, reason, fields := parsed.toArray }

/-- Split the first head from its bytes and return the bytes after it. -/
def takeHead (bytes : ByteArray) : Except String (RawHead × ByteArray) := do
  let stop ← match findHeadEnd bytes with
    | some stop => pure stop
    | none => throw s!"no complete response head in {bytes.size} bytes: {describeBytes (bytes.extract 0 (min bytes.size 160))}"
  let head ← parseHeadBlock (bytes.extract 0 stop)
  pure (head, bytes.extract (stop + 4) bytes.size)

def fieldValues (head : RawHead) (name : String) : Array String :=
  head.fields.filterMap fun (field, value) => if field == name.toLower then some value else none

def fieldValue? (head : RawHead) (name : String) : Option String :=
  (fieldValues head name)[0]?

/-! ## The incremental response decoder

  Complete responses are parsed by the shared decoder so the body is read through its own
  framing rather than by slicing the raw bytes. -/

structure ParsedResponse where
  statusCode : Nat
  headers : Array Http.Header
  body : ByteArray
  next : Http.Wire.DecoderState

def decodeResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ =>
    throw s!"the served response did not deliver a complete response ({wire.size} bytes arrived)"
  | .terminal _ =>
    throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      pure { statusCode := head.status.code, headers := head.headers, body, next }

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let decoded ← decodeResponse wire
  match Http.Wire.Decoder.endOfInput decoded.next with
  | .terminal _ => pure decoded
  | .error error => throw s!"the served response body does not complete: {repr error}"
  | _ => throw "the served response body did not reach its terminal state"

/-- Whether the shared response decoder refuses to complete the declared body. A complete
response, or any decoder outcome other than an error, fails this check. -/
def checkDecoderIncomplete (label : String) (wire : ByteArray) : IO Bool :=
  match parseWireResponse wire with
  | .error _ => do
      IO.println s!"PASS {label}"
      pure true
  | .ok _ => do
      reportFailure label
        "the declared fixed-length body completed although it was not fully emitted"
      pure false

/-! ## The loopback client -/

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

def connect (port : Nat) : LeanIn.Task.EAsync IO.Error (LeanIn.Net.Tcp.Client) :=
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Read until a complete response head has arrived, returning the head's bytes and the
bytes that followed it in the same reads. -/
partial def readHead (client : LeanIn.Net.Tcp.Client) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  match findHeadEnd buf with
  | some stop => pure (buf.extract 0 (stop + 4), buf.extract (stop + 4) buf.size)
  | none =>
      match ← LeanIn.Net.Tcp.recv client 65536 with
      | none => throw (IO.userError "the connection ended before a complete response head")
      | some bytes => readHead client (buf ++ bytes)

/-- One connection and one request that ends the connection: connect, send, read to EOF. -/
def exchange (port : Nat) (request : ByteArray) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← connect port
  LeanIn.Net.Tcp.send client request
  readToEnd client

/-! ## One served route on a caller-owned loop -/

/-- Bind a listener on `127.0.0.1` and serve `handler` through the public
`HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming` route on the caller-owned loop and executor, run the
client program against that listener, then stop the executor and drain the serve task. -/
def withServedStdRoute {α : Type} (handler : Handler) (config : Config)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let listener ← LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0)
    let address ← LeanIn.Runtime.Listener.sockName listener
    let port :=
      match address with
      | .v4 bound => bound.port.toNat
      | .v6 bound => bound.port.toNat
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let program : LeanIn.Task.EAsync IO.Error α := do
      let serveHandle ← LeanIn.Task.MonadAsync.spawn
        (HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming context listener handler config)
      let outcome : Except IO.Error α ← try
          let value ← client port
          pure (.ok value)
        catch error =>
          pure (.error error)
      monadLift executor.stop
      let _ ← (LeanIn.Task.MonadAwait.await serveHandle : LeanIn.Task.EAsync IO.Error Unit)
      match outcome with
      | .ok value => pure value
      | .error error => throw error
    LeanIn.Runtime.runOn loop executor program

/-! ## Building handlers -/

def stdHeader (name value : String) : IO (Std.Http.Header.Name × Std.Http.Header.Value) := do
  let name ← match Std.Http.Header.Name.ofString? name with
    | some name => pure name
    | none => throw (IO.userError s!"the check's header name {reprStr name} is invalid")
  let value ← match Std.Http.Header.Value.ofString? value with
    | some value => pure value
    | none => throw (IO.userError s!"the check's header value {reprStr value} is invalid")
  pure (name, value)

/-- The value a returned `Std`-shaped response carries for `name`, or `none` when it carries
no such field. -/
def returnedField? (response : Std.Http.Response ResponseBody) (name : String) : Option String :=
  (response.line.headers.toArray.find? fun (field, _) => field.value.toLower == name.toLower)
    |>.map (fun (_, value) => value.value)

def responseBytes (status : Std.Http.Status) (headers : Std.Http.Headers)
    (body : ByteArray) : Std.Http.Response ResponseBody :=
  { line := { status := status, headers := headers }, body := .bytes body }

def responseStream (status : Std.Http.Status) (headers : Std.Http.Headers)
    (length? : Option Nat) (producer : (ByteArray → VM Unit) → VM Unit) :
    Std.Http.Response ResponseBody :=
  { line := { status := status, headers := headers }, body := .stream length? producer }

/-- Read a request body to its end, returning every byte the connection supplied. -/
def drainRequest (body : HttpServerLeanin.H1.BodyReader) : VM ByteArray := do
  let mut received := ByteArray.empty
  let mut reading := true
  while reading do
    match ← body.recv 65536 with
    | some piece => received := received ++ piece
    | none => reading := false
  pure received

def vmRefNew {σ : Type} (value : σ) : VM (IO.Ref σ) := monadLift (IO.mkRef value)

/-! ## C10a — request conversion, body, peer metadata, and response conversion -/

structure AlphaSpec where
  target : String
  requestHeader : String
  requestBody : ByteArray
  pieces : Array ByteArray
  responseHeader : String

structure AlphaRecord where
  method : Std.Http.Method
  uri : String
  headerValue : Option String
  body : ByteArray
  peer : Option Std.Net.SocketAddress

structure AlphaCase where
  spec : AlphaSpec
  declared : Nat
  response : Std.Http.Response ResponseBody
  emitted : IO.Ref (Array ByteArray)

def alphaRequest (spec : AlphaSpec) : ByteArray :=
  ("POST " ++ spec.target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nX-C10-Request: "
    ++ spec.requestHeader ++ "\r\nContent-Length: " ++ toString spec.requestBody.size
    ++ "\r\nConnection: close\r\n\r\n").toUTF8 ++ spec.requestBody

def alphaDate : String := "Sun, 06 Nov 1994 08:49:37 GMT"
def alphaDateInstant : Int := 784111777

def alphaHandler (cases : Array AlphaCase) (requestHeaderName : Std.Http.Header.Name)
    (records : IO.Ref (Array (String × AlphaRecord))) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      let body ← drainRequest request.body
      let headerValue := (request.line.headers.get? requestHeaderName).map (·.value)
      let peer := (request.extensions.get Std.Http.Server.RemoteAddr).map (·.addr)
      let record : AlphaRecord :=
        { method := request.line.method, uri := target, headerValue, body, peer }
      (monadLift (records.modify (fun seen => seen.push (target, record)) : IO Unit) : VM Unit)
      match cases.find? (fun c => c.spec.target == target) with
      | some c => pure c.response
      | none => pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty) }

def alphaClient (port : Nat) (first second : AlphaSpec) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let clientA ← connect port
  let clientB ← connect port
  LeanIn.Net.Tcp.send clientA (alphaRequest first)
  LeanIn.Net.Tcp.send clientB (alphaRequest second)
  let wireA ← readToEnd clientA
  let wireB ← readToEnd clientB
  pure (wireA, wireB)

def loopbackPeer (peer : Option Std.Net.SocketAddress) : Bool :=
  match peer with
  | some (.v4 v4) => toString v4.addr == "127.0.0.1" && v4.port != 0
  | _ => false

def describePeer (peer : Option Std.Net.SocketAddress) : String :=
  match peer with
  | some addr => toString addr
  | none => "no peer address"

def checkAlphaRecord (c : AlphaCase) (records : Array (String × AlphaRecord)) : IO Bool := do
  match records.find? (fun (target, _) => target == c.spec.target) with
  | none =>
    reportFailure s!"C10a [{c.spec.target}]: the handler records the request for its target"
      "no request was recorded for this target"
    pure false
  | some (_, record) => do
    let methodOk ← checkTrue
      s!"C10a [{c.spec.target}]: the parsed method is the sent POST"
      (record.method == Std.Http.Method.post) (toString record.method)
    let uriOk ← checkEqString
      s!"C10a [{c.spec.target}]: the parsed target is the sent target"
      c.spec.target record.uri
    let headerOk ← checkEqString
      s!"C10a [{c.spec.target}]: the parsed named request header is the sent header"
      c.spec.requestHeader (record.headerValue.getD "")
    let bodyOk ← checkEqBytes
      s!"C10a [{c.spec.target}]: the handler reads exactly the sent request body"
      c.spec.requestBody record.body
    let peerOk ← checkTrue
      s!"C10a [{c.spec.target}]: the request carries a present loopback peer address"
      (loopbackPeer record.peer) (describePeer record.peer)
    pure (methodOk && uriOk && headerOk && bodyOk && peerOk)

def checkAlphaResponse (c : AlphaCase) (wire : ByteArray) : IO Bool := do
  let emitted ← c.emitted.get
  let expectedBody := emitted.foldl (fun acc piece => acc ++ piece) ByteArray.empty
  let responseStatus := c.response.line.status
  let responseFieldName? :=
    (c.response.line.headers.toArray.find? fun (_, value) => value.value == c.spec.responseHeader)
      |>.map (fun (name, _) => name.value)
  let head ← match takeHead wire with
    | .ok (head, _) => pure (some head)
    | .error detail => do
      reportFailure s!"C10a [{c.spec.target}]: the served response parses" detail
      pure none
  match head with
  | none => pure false
  | some head => do
    let decoded ← match parseWireResponse wire with
      | .ok decoded => pure (some decoded)
      | .error detail => do
        reportFailure s!"C10a [{c.spec.target}]: the served response body completes" detail
        pure none
    match decoded with
    | none => pure false
    | some decoded => do
      let codeOk ← checkEq
        s!"C10a [{c.spec.target}]: the parsed status code is the returned response's status"
        responseStatus.toCode.toNat head.code
      let reasonOk ← checkEqString
        s!"C10a [{c.spec.target}]: the raw status-line reason is the returned response's reason"
        responseStatus.reasonPhrase head.reason
      let fieldOk ←
        match responseFieldName? with
        | some fieldName =>
          checkEqString
            s!"C10a [{c.spec.target}]: the parsed response field is the returned response's field"
            c.spec.responseHeader (fieldValue? head fieldName |>.getD "")
        | none => do
          reportFailure
            s!"C10a [{c.spec.target}]: the parsed response field is the returned response's field"
            s!"the returned response carries no field with value {reprStr c.spec.responseHeader}"
          pure false
      let lengthOk ← checkEqString
        s!"C10a [{c.spec.target}]: the parsed declaration is the producer's declared length"
        (toString c.declared) (fieldValue? head "content-length" |>.getD "")
      let bodyOk ← checkEqBytes
        s!"C10a [{c.spec.target}]: the parsed body is the pieces the producer emitted"
        expectedBody decoded.body
      let dateOk ← checkEqString
        s!"C10a [{c.spec.target}]: the generated Date is the fixed instant's IMF-fixdate"
        alphaDate (fieldValue? head "date" |>.getD "")
      pure (codeOk && reasonOk && fieldOk && lengthOk && bodyOk && dateOk)

def runC10a : IO Bool := do
  let specA : AlphaSpec :=
    { target := "/c10a/alpha", requestHeader := "alpha-request", requestBody := "alpha-body".toUTF8
      pieces := #[ "alpha-piece-1".toUTF8, "alpha-piece-2".toUTF8 ]
      responseHeader := "alpha-response" }
  let specB : AlphaSpec :=
    { target := "/c10a/beta", requestHeader := "beta-request", requestBody := "beta-body".toUTF8
      pieces := #[ "beta-piece-1".toUTF8, "beta-piece-2".toUTF8 ]
      responseHeader := "beta-response" }
  let records ← IO.mkRef (#[] : Array (String × AlphaRecord))
  let requestHeaderName ← match Std.Http.Header.Name.ofString? "X-C10-Request" with
    | some name => pure name
    | none => throw (IO.userError "the check's request header name is invalid")
  let build (spec : AlphaSpec) : IO AlphaCase := do
    let emitted ← IO.mkRef (#[] : Array ByteArray)
    let declared := spec.pieces.foldl (fun acc piece => acc + piece.size) 0
    let producer : (ByteArray → VM Unit) → VM Unit := fun write => do
      for piece in spec.pieces do
        write piece
        (monadLift (emitted.modify (fun pieces => pieces.push piece) : IO Unit) : VM Unit)
    let header ← stdHeader "X-C10-Response" spec.responseHeader
    let response := responseStream .accepted (Std.Http.Headers.empty.insert header.1 header.2)
      (some declared) producer
    pure { spec, declared, response, emitted }
  let caseA ← build specA
  let caseB ← build specB
  let handler := alphaHandler #[caseA, caseB] requestHeaderName records
  let config : Config := { date? := some (pure alphaDateInstant) }
  match ← withServedStdRoute handler config (fun port => alphaClient port specA specB) with
  | .error error => do
    reportFailure "C10a: the two concurrent exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok (wireA, wireB) => do
    let seen ← records.get
    let recordA ← checkAlphaRecord caseA seen
    let recordB ← checkAlphaRecord caseB seen
    let responseA ← checkAlphaResponse caseA wireA
    let responseB ← checkAlphaResponse caseB wireB
    let peerA := seen.find? (fun (target, _) => target == specA.target) |>.bind (fun (_, r) => r.peer)
    let peerB := seen.find? (fun (target, _) => target == specB.target) |>.bind (fun (_, r) => r.peer)
    let distinctOk := peerA.isSome && peerB.isSome && peerA != peerB
    let distinct ← checkTrue
      "C10a: the two live clients yield distinct peer addresses" distinctOk
      s!"peer addresses: {describePeer peerA} and {describePeer peerB}"
    pure (recordA && recordB && responseA && responseB && distinct)

/-! ## C10b — `Expect: 100-continue` accepted and refused before dispatch -/

inductive BetaMode where
  | accept
  | refuseFalse
  | refuseRaise

structure BetaCase where
  target : String
  mode : BetaMode
  body : ByteArray
  response : Std.Http.Response ResponseBody

structure BetaCaseBuilt where
  case : BetaCase
  responseMarker : ByteArray

def betaMode (cases : Array BetaCase) (target : String) : Option BetaMode :=
  (cases.find? (fun c => c.target == target)).map (·.mode)

def betaHandler (cases : Array BetaCase) (events : IO.Ref (Array String))
    (bodies : IO.Ref (Array (String × ByteArray))) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      (monadLift (events.modify (fun seen => seen.push s!"request {toString request.line}") : IO Unit) :
        VM Unit)
      let body ← drainRequest request.body
      (monadLift (bodies.modify (fun seen => seen.push (target, body)) : IO Unit) : VM Unit)
      match cases.find? (fun c => c.target == target) with
      | some c => pure c.response
      | none => pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty)
    onContinue := fun head => do
      let target := toString head.uri
      (monadLift (events.modify (fun seen => seen.push s!"continue {toString head}") : IO Unit) :
        VM Unit)
      match betaMode cases target with
      | some .accept => pure true
      | some .refuseFalse => pure false
      | some .refuseRaise => throw (IO.userError "C10b: the continue callback refuses")
      | none => pure true }

structure ExpectOutcome where
  sawContinue : Bool
  firstHead : RawHead
  finalWire : ByteArray

def expectExchange (port : Nat) (requestHead body : ByteArray) :
    LeanIn.Task.EAsync IO.Error ExpectOutcome := do
  let client ← connect port
  LeanIn.Net.Tcp.send client requestHead
  let (headBytes, rest) ← readHead client ByteArray.empty
  let first ← match takeHead headBytes with
    | .ok (head, _) => pure head
    | .error detail => throw (IO.userError detail)
  if first.code == 100 then
    LeanIn.Net.Tcp.send client body
    let eof ← readToEnd client
    pure { sawContinue := true, firstHead := first, finalWire := rest ++ eof }
  else
    let eof ← readToEnd client
    pure { sawContinue := false, firstHead := first, finalWire := headBytes ++ rest ++ eof }

def expectRequestHead (target : String) (body : ByteArray) : ByteArray :=
  ("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nExpect: 100-continue\r\n"
    ++ "X-C10-Request: " ++ target ++ "\r\nContent-Length: " ++ toString body.size
    ++ "\r\nConnection: close\r\n\r\n").toUTF8

def findEvent (events : Array String) (prefixText : String) : Option (Nat × String) := do
  let index ← events.findIdx? (fun event => event.startsWith prefixText)
  let event ← events[index]?
  pure (index, event)

def checkBetaAccepted (built : BetaCaseBuilt) (outcome : ExpectOutcome)
    (events : Array String) (bodies : Array (String × ByteArray)) : IO Bool := do
  let target := built.case.target
  let interimCodeOk ← checkEq
    "C10b [accepted]: the interim response is status 100" 100 outcome.firstHead.code
  let interimReasonOk ← checkEqString
    "C10b [accepted]: the interim reason is Continue" "Continue" outcome.firstHead.reason
  let continueEvent := findEvent events s!"continue POST {target} "
  let requestEvent := findEvent events s!"request POST {target} "
  let headExactOk ←
    match continueEvent, requestEvent with
    | some (_, continueEntry), some (_, requestEntry) => do
      let continueHead := (continueEntry.drop "continue ".length).toString
      let requestHead := (requestEntry.drop "request ".length).toString
      checkEqString
        "C10b [accepted]: onContinue receives the exact request head"
        requestHead continueHead
    | _, _ => do
      reportFailure "C10b [accepted]: onContinue receives the exact request head"
        "the accepted target has no continue or dispatch record"
      pure false
  let orderOk ←
    match continueEvent, requestEvent with
    | some (continueIndex, _), some (requestIndex, _) =>
      checkTrue "C10b [accepted]: onContinue is recorded before onRequest"
        (continueIndex < requestIndex)
        s!"continue index {continueIndex}, request index {requestIndex}"
    | _, _ => do
      reportFailure "C10b [accepted]: onContinue is recorded before onRequest"
        "one of the two records is absent"
      pure false
  let bodyOk ←
    match bodies.find? (fun (recorded, _) => recorded == target) with
    | some (_, body) => do
        checkEqBytes
          "C10b [accepted]: the handler reads exactly the sent body" built.case.body body
    | none => do
      reportFailure "C10b [accepted]: the handler reads exactly the sent body" "no body was recorded"
      pure false
  let finalOk ←
    match takeHead outcome.finalWire with
    | .error detail => do
      reportFailure "C10b [accepted]: the final response parses" detail
      pure false
    | .ok (head, _) => do
      let status := built.case.response.line.status
      let codeOk ← checkEq
        "C10b [accepted]: the final status is the returned response's status"
        status.toCode.toNat head.code
      let reasonOk ← checkEqString
        "C10b [accepted]: the final reason is the returned response's reason"
        status.reasonPhrase head.reason
      let fieldOk ← checkEqString
        "C10b [accepted]: the parsed response field is the returned response's field"
        (returnedField? built.case.response "x-c10-response" |>.getD "")
        (fieldValue? head "x-c10-response" |>.getD "")
      let bodyOk ← match parseWireResponse outcome.finalWire with
        | .ok decoded => do
          let expected := match built.case.response.body with
            | .bytes bytes => bytes
            | .stream _ _ => built.responseMarker
          checkEqBytes
            "C10b [accepted]: the final body is the exact returned body" expected decoded.body
        | .error detail => do
          reportFailure "C10b [accepted]: the final body is the exact returned body" detail
          pure false
      pure (codeOk && reasonOk && fieldOk && bodyOk)
  pure (interimCodeOk && interimReasonOk && headExactOk && orderOk && bodyOk && finalOk)

def checkBetaRefused (built : BetaCaseBuilt) (outcome : ExpectOutcome)
    (events : Array String) : IO Bool := do
  let target := built.case.target
  let label := s!"C10b [{target}]"
  let noContinue ← checkTrue s!"{label}: the refused request receives no 100 Continue"
    (!outcome.sawContinue) "the route sent 100 Continue"
  let finalOk ←
    match takeHead outcome.finalWire with
    | .error detail => do
      reportFailure s!"{label}: the refusal response parses" detail
      pure false
    | .ok (head, afterHead) => do
      let codeOk ← checkEq s!"{label}: the refusal status is 417" 417 head.code
      let reasonOk ← checkEqString s!"{label}: the refusal reason is Expectation Failed"
        "Expectation Failed" head.reason
      let bodyOk ← checkTrue s!"{label}: the refusal body is empty"
        afterHead.isEmpty (s!"{afterHead.size} body bytes arrived: {describeBytes afterHead}")
      let connections := fieldValues head "connection"
      let closeOk ← checkTrue s!"{label}: the refusal carries at least one Connection: close field"
        (connections.any fun value => value.toLower == "close")
        s!"Connection fields: {reprStr connections.toList}"
      let dispatchAbsent ← checkTrue s!"{label}: the refused target is not dispatched"
        (!(events.any fun event => event.startsWith s!"request POST {target} "))
        "the handler was dispatched for a refused target"
      pure (codeOk && reasonOk && bodyOk && closeOk && dispatchAbsent)
  pure (noContinue && finalOk)

def runC10b : IO Bool := do
  let acceptedBody := "C10b-accepted-body".toUTF8
  let acceptedMarker := "C10b-accepted-marker".toUTF8
  let acceptedHeader ← stdHeader "X-C10-Response" "accepted"
  let acceptedResponse := responseBytes .accepted
    (Std.Http.Headers.empty.insert acceptedHeader.1 acceptedHeader.2) acceptedMarker
  let acceptedCase : BetaCase :=
    { target := "/c10b/accepted", mode := .accept, body := acceptedBody, response := acceptedResponse }
  let falseBody := "C10b-refused-false-body".toUTF8
  let falseResponse := responseBytes .ok Std.Http.Headers.empty "C10b-refused-false-dispatched".toUTF8
  let falseCase : BetaCase :=
    { target := "/c10b/refused-false", mode := .refuseFalse, body := falseBody, response := falseResponse }
  let raiseBody := "C10b-refused-raise-body".toUTF8
  let raiseResponse := responseBytes .ok Std.Http.Headers.empty "C10b-refused-raise-dispatched".toUTF8
  let raiseCase : BetaCase :=
    { target := "/c10b/refused-raise", mode := .refuseRaise, body := raiseBody, response := raiseResponse }
  let cases := #[acceptedCase, falseCase, raiseCase]
  let events ← IO.mkRef (#[] : Array String)
  let bodies ← IO.mkRef (#[] : Array (String × ByteArray))
  let handler := betaHandler cases events bodies
  let client (port : Nat) : LeanIn.Task.EAsync IO.Error
      (ExpectOutcome × ExpectOutcome × ExpectOutcome) := do
    let accepted ← expectExchange port (expectRequestHead acceptedCase.target acceptedBody) acceptedBody
    let refusedFalse ← expectExchange port (expectRequestHead falseCase.target falseBody) falseBody
    let refusedRaise ← expectExchange port (expectRequestHead raiseCase.target raiseBody) raiseBody
    pure (accepted, refusedFalse, refusedRaise)
  match ← withServedStdRoute handler {} client with
  | .error error => do
    reportFailure "C10b: the three Expect exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok (acceptedOutcome, falseOutcome, raiseOutcome) => do
    let seenEvents ← events.get
    let seenBodies ← bodies.get
    let acceptedOk ← checkBetaAccepted
      { case := acceptedCase, responseMarker := acceptedMarker } acceptedOutcome seenEvents seenBodies
    -- The same dispatch and body-presence detectors first find the accepted exchange.
    let dispatchControl ← checkTrue
      "C10b [control]: the accepted target appears in the dispatch record"
      (seenEvents.any fun event => event.startsWith s!"request POST {acceptedCase.target} ")
      "the accepted target was not dispatched"
    let bodyControl ← checkBytesPresent
      "C10b [control]: the accepted response carries its nonempty body marker"
      acceptedMarker acceptedOutcome.finalWire
    let parsedBodyControl ← match parseWireResponse acceptedOutcome.finalWire with
      | .ok decoded =>
        checkTrue
          "C10b [control]: the accepted parsed final body is nonempty"
          (!decoded.body.isEmpty)
          "the accepted final response parsed an empty body"
      | .error detail => do
        reportFailure "C10b [control]: the accepted parsed final body parses" detail
        pure false
    let dateControl ← match takeHead acceptedOutcome.finalWire with
      | .error detail => do
        reportFailure
          "C10b [control]: the accepted final response carries a generated Date field" detail
        pure false
      | .ok (head, _) =>
        checkTrue
          "C10b [control]: the accepted final response carries a generated Date field"
          ((fieldValue? head "date").map (fun value => !value.isEmpty) |>.getD false)
          "the accepted final response carries no Date field"
    let falseOk ← checkBetaRefused
      { case := falseCase, responseMarker := ByteArray.empty } falseOutcome seenEvents
    let raiseOk ← checkBetaRefused
      { case := raiseCase, responseMarker := ByteArray.empty } raiseOutcome seenEvents
    pure (acceptedOk && dispatchControl && bodyControl && parsedBodyControl && dateControl
      && falseOk && raiseOk)

/-! ## C10c — a returned 205 keeps its known-length body -/

def c10cMarker : ByteArray := "C10c-status-body-marker".toUTF8

def c10cRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def c10cHandler (control reset : Std.Http.Response ResponseBody) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      if target == "/c10c/control-200" then pure control
      else if target == "/c10c/205" then pure reset
      else pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty) }

def c10cClient (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let control ← exchange port (c10cRequest "/c10c/control-200")
  let reset ← exchange port (c10cRequest "/c10c/205")
  pure (control, reset)

def runC10c : IO Bool := do
  let marker := c10cMarker
  let producer : (ByteArray → VM Unit) → VM Unit := fun write => write marker
  let controlResponse := responseStream .ok Std.Http.Headers.empty (some marker.size) producer
  let resetResponse := responseStream .resetContent Std.Http.Headers.empty (some marker.size) producer
  let handler := c10cHandler controlResponse resetResponse
  match ← withServedStdRoute handler {} (c10cClient) with
  | .error error => do
    reportFailure "C10c: the control and 205 exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok (controlWire, resetWire) => do
    let controlMarker ← checkBytesPresent
      "C10c [control]: the 200 wire carries the marker its source supplies" marker controlWire
    let controlOk ← match parseWireResponse controlWire with
      | .ok decoded => do
        let statusOk ← checkEq
          "C10c [control]: the 200 status is the status the handler returned"
          controlResponse.line.status.toCode.toNat decoded.statusCode
        let bodyOk ← checkEqBytes
          "C10c [control]: the 200 body is the marker its source supplies" marker decoded.body
        pure (statusOk && bodyOk)
      | .error detail => do
        reportFailure "C10c [control]: the 200 response parses" detail
        pure false
    let resetMarker ← checkBytesPresent
      "C10c [205]: the 205 wire carries the marker its producer supplies" marker resetWire
    let resetOk ← match parseWireResponse resetWire with
      | .ok decoded => do
        let statusOk ← checkEq
          "C10c [205]: the 205 status is the status the handler returned"
          resetResponse.line.status.toCode.toNat decoded.statusCode
        let bodyOk ← checkEqBytes
          "C10c [205]: the 205 body is exactly the bytes its producer emits" marker decoded.body
        pure (statusOk && bodyOk)
      | .error detail => do
        reportFailure "C10c [205]: the 205 response parses with its framed body" detail
        pure false
    pure (controlMarker && controlOk && resetMarker && resetOk)

/-! ## C10d — a handler-returned 1xx is the answered final head -/

def c10dMarker : ByteArray := "C10d-early-hints-body-marker".toUTF8

def c10dRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def c10dHandler (early control : Std.Http.Response ResponseBody) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      if target == "/c10d/103" then pure early
      else if target == "/c10d/control-200" then pure control
      else pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty) }

def c10dClient (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let early ← exchange port (c10dRequest "/c10d/103")
  let control ← exchange port (c10dRequest "/c10d/control-200")
  pure (early, control)

def runC10d : IO Bool := do
  let marker := c10dMarker
  let header ← stdHeader "X-C10-Early" "hints"
  let earlyResponse := responseBytes .earlyHints
    (Std.Http.Headers.empty.insert header.1 header.2) marker
  let controlResponse := responseBytes .ok Std.Http.Headers.empty marker
  let handler := c10dHandler earlyResponse controlResponse
  match ← withServedStdRoute handler {} (c10dClient) with
  | .error error => do
    reportFailure "C10d: the 103 and 200 control exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok (earlyWire, controlWire) => do
    let controlMarker ← checkBytesPresent
      "C10d [control]: the 200 wire carries the body marker" marker controlWire
    let controlOk ← match parseWireResponse controlWire with
      | .ok decoded => do
        let statusOk ← checkEq
          "C10d [control]: the 200 status is the status the handler returned" 200 decoded.statusCode
        let bodyOk ← checkEqBytes
          "C10d [control]: the 200 body is the marker its source supplies" marker decoded.body
        pure (statusOk && bodyOk)
      | .error detail => do
        reportFailure "C10d [control]: the 200 response parses" detail
        pure false
    let earlyOk ← match takeHead earlyWire with
      | .error detail => do
        reportFailure
          "C10d [103]: the returned 103 status line is the answered head" detail
        pure false
      | .ok (head, remainder) => do
        let status := earlyResponse.line.status
        let codeOk ← checkEq
          "C10d [103]: the returned 103 status line is the answered head"
          status.toCode.toNat head.code
        let reasonOk ← checkEqString
          "C10d [103]: the raw reason phrase is the returned response's reason"
          status.reasonPhrase head.reason
        let fieldOk ← checkEqString
          "C10d [103]: the named field is the returned response's field"
          (returnedField? earlyResponse "x-c10-early" |>.getD "")
          (fieldValue? head "x-c10-early" |>.getD "")
        let soleHeadOk ← checkTrue
          "C10d [103]: the remainder after the one head is empty"
          remainder.isEmpty (s!"{remainder.size} bytes follow the head")
        let markerOk ← checkBytesAbsent
          "C10d [103]: the 103 wire carries none of the body marker" marker earlyWire
        pure (codeOk && reasonOk && fieldOk && soleHeadOk && markerOk)
    pure (controlMarker && controlOk && earlyOk)

/-! ## C10e — known-length push-stream enforcement -/

def c10eValidPieces : Array ByteArray :=
  #[ "C10e-valid-first-".toUTF8, "C10e-valid-second".toUTF8 ]

def c10eOverlongMarker : ByteArray := "C10e-overlong-marker".toUTF8

def c10eRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def c10eHandler (valid overlong control : Std.Http.Response ResponseBody) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      if target == "/c10e/valid" then pure valid
      else if target == "/c10e/overlong" then pure overlong
      else if target == "/c10e/control-200" then pure control
      else pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty) }

def c10eClient (port : Nat) : LeanIn.Task.EAsync IO.Error
    (ByteArray × ByteArray × ByteArray) := do
  let valid ← exchange port (c10eRequest "/c10e/valid")
  let overlong ← exchange port (c10eRequest "/c10e/overlong")
  let control ← exchange port (c10eRequest "/c10e/control-200")
  pure (valid, overlong, control)

def runC10e : IO Bool := do
  let pieces := c10eValidPieces
  let declared := pieces.foldl (fun acc piece => acc + piece.size) 0
  let emitted ← IO.mkRef (#[] : Array ByteArray)
  let validProducer : (ByteArray → VM Unit) → VM Unit := fun write => do
    for piece in pieces do
      write piece
      (monadLift (emitted.modify (fun seen => seen.push piece) : IO Unit) : VM Unit)
  let validResponse := responseStream .ok Std.Http.Headers.empty (some declared) validProducer
  let overlongDeclared := c10eOverlongMarker.size - 1
  let overlongProducer : (ByteArray → VM Unit) → VM Unit := fun write => write c10eOverlongMarker
  let overlongResponse := responseStream .ok Std.Http.Headers.empty
    (some overlongDeclared) overlongProducer
  let controlResponse := responseBytes .ok Std.Http.Headers.empty c10eOverlongMarker
  let handler := c10eHandler validResponse overlongResponse controlResponse
  match ← withServedStdRoute handler {} (c10eClient) with
  | .error error => do
    reportFailure "C10e: the valid, overlong, and control exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok (validWire, overlongWire, controlWire) => do
    let seen ← emitted.get
    let expectedBody := seen.foldl (fun acc piece => acc ++ piece) ByteArray.empty
    let controlOk ← checkBytesPresent
      "C10e [control]: the 200 control wire carries the marker" c10eOverlongMarker controlWire
    let validOk ← match takeHead validWire with
      | .error detail => do
        reportFailure "C10e [valid]: the known-length response parses" detail
        pure false
      | .ok (head, _) => do
        let decoded ← match parseWireResponse validWire with
          | .ok decoded => pure (some decoded)
          | .error detail => do
            reportFailure "C10e [valid]: the known-length body completes" detail
            pure none
        match decoded with
        | none => pure false
        | some decoded => do
          let statusOk ← checkEq
            "C10e [valid]: the status is the status the handler returned" 200 head.code
          let declarationOk ← checkEqString
            "C10e [valid]: the parsed Content-Length is the producer's declaration"
            (toString declared) (fieldValue? head "content-length" |>.getD "")
          let bodyOk ← checkEqBytes
            "C10e [valid]: the parsed body is the pieces the producer recorded" expectedBody decoded.body
          let sizeOk ← checkEq
            "C10e [valid]: the parsed body is exactly the declared byte count" declared decoded.body.size
          pure (statusOk && declarationOk && bodyOk && sizeOk)
    let overlongOk ← match takeHead overlongWire with
      | .error detail => do
        reportFailure "C10e [overlong]: the response head parses" detail
        pure false
      | .ok (head, _) => do
        let statusOk ← checkEq
          "C10e [overlong]: the status is the status the handler returned" 200 head.code
        let declarationOk ← checkEqString
          "C10e [overlong]: the parsed Content-Length is the producer's declaration"
          (toString overlongDeclared) (fieldValue? head "content-length" |>.getD "")
        let markerOk ← checkBytesAbsent
          "C10e [overlong]: the overlong piece's marker never reaches the wire"
          c10eOverlongMarker overlongWire
        pure (statusOk && declarationOk && markerOk)
    pure (controlOk && validOk && overlongOk)

/-! ## C10f — observable onFailure and an ignored callback error -/

def c10fShortBody : ByteArray := "C10f-short".toUTF8
def c10fDeclared : Nat := c10fShortBody.size + 3
def c10fFollowBody : ByteArray := "C10f-follow-up-body".toUTF8

def c10fRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def c10fHandler (follow : Std.Http.Response ResponseBody) (failures : IO.Ref Nat) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      if target == "/c10f/incomplete" then
        pure (responseStream .ok Std.Http.Headers.empty (some c10fDeclared)
          (fun write => write c10fShortBody))
      else if target == "/c10f/follow-up" then pure follow
      else pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty)
    onFailure := fun _ => do
      (monadLift (failures.modify (fun count => count + 1) : IO Unit) : VM Unit)
      throw (IO.userError "C10f: the failure callback raises its own error") }

def c10fClient (port : Nat) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let incomplete ← exchange port (c10fRequest "/c10f/incomplete")
  let follow ← exchange port (c10fRequest "/c10f/follow-up")
  pure (incomplete, follow)

def runC10f : IO Bool := do
  let header ← stdHeader "X-C10-Response" "follow-up"
  let followResponse := responseBytes .ok
    (Std.Http.Headers.empty.insert header.1 header.2) c10fFollowBody
  let failures ← IO.mkRef (0 : Nat)
  let handler := c10fHandler followResponse failures
  match ← withServedStdRoute handler {} (c10fClient) with
  | .error error => do
    reportFailure "C10f: the incomplete and follow-up exchanges complete on the served route"
      s!"the route or client failed: {error}"
    pure false
  | .ok (incompleteWire, followWire) => do
    let count ← failures.get
    let notified ← checkTrue
      "C10f: the incomplete response notifies onFailure at least once"
      (count >= 1) s!"the callback was invoked {count} times"
    let incompleteOk ← match takeHead incompleteWire with
      | .error detail => do
        reportFailure "C10f: the incomplete response head parses" detail
        pure false
      | .ok (head, afterHead) => do
        let statusOk ← checkEq
          "C10f: the incomplete response status is the status the handler returned" 200 head.code
        let shortOk ← checkEqBytes
          "C10f: the incomplete response carries only the short body it emitted"
          c10fShortBody afterHead
        pure (statusOk && shortOk)
    let followOk ← match takeHead followWire with
      | .error detail => do
        reportFailure "C10f: the follow-up response parses" detail
        pure false
      | .ok (head, _) => do
        let responseStatus := followResponse.line.status
        let codeOk ← checkEq
          "C10f: the follow-up status is its handler's status"
          responseStatus.toCode.toNat head.code
        let bodyOk ←
          match parseWireResponse followWire with
          | .ok decoded => do
              checkEqBytes
                "C10f: the follow-up body is its handler's body" c10fFollowBody decoded.body
          | .error detail => do
            reportFailure "C10f: the follow-up body is its handler's body" detail
            pure false
        let fieldOk ← checkEqString
          "C10f: the follow-up field is its handler's field"
          (returnedField? followResponse "x-c10-response" |>.getD "")
          (fieldValue? head "x-c10-response" |>.getD "")
        pure (codeOk && bodyOk && fieldOk)
    pure (notified && incompleteOk && followOk)

/-! ## C10g — a supplied Content-Length is validated against the known body

  The write of a body-bearing response validates a handler-supplied `Content-Length` as one
  decimal field before the head is started: it must equal the `.bytes` body's size or the
  `.stream (some n)` declared length. The exact-length `.bytes` control is served in the same run
  as the two mismatches and binds its parsed declaration and body to the returned response; each
  mismatch must notify `onFailure`, and the driver's established error path then sends a parsed
  500 whose raw reason is `Internal Server Error` and whose body is empty before the connection
  ends. -/

def c10gExactTarget : String := "/c10g/exact-bytes"
def c10gBytesMismatchTarget : String := "/c10g/bytes-mismatch"
def c10gStreamMismatchTarget : String := "/c10g/stream-mismatch"

def c10gExactBody : ByteArray := "C10g-exact-bytes".toUTF8
def c10gBytesMismatchBody : ByteArray := "C10g-bytes-mismatch".toUTF8

def c10gStreamPieces : Array ByteArray :=
  #[ "C10g-stream-first-".toUTF8, "C10g-stream-second".toUTF8 ]

def c10gStreamDeclared : Nat :=
  c10gStreamPieces.foldl (fun acc piece => acc + piece.size) 0

def c10gRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

structure C10gResponses where
  exact : Std.Http.Response ResponseBody
  bytesMismatch : Std.Http.Response ResponseBody
  streamMismatch : Std.Http.Response ResponseBody

/-- The exact-length `.bytes` control, a supplied length one greater than the `.bytes` body's
size, and a supplied length one greater than the stream's declared length. -/
def buildC10gResponses : IO C10gResponses := do
  let exactHeader ← stdHeader "Content-Length" (toString c10gExactBody.size)
  let bytesHeader ← stdHeader "Content-Length" (toString (c10gBytesMismatchBody.size + 1))
  let streamHeader ← stdHeader "Content-Length" (toString (c10gStreamDeclared + 1))
  let streamProducer : (ByteArray → VM Unit) → VM Unit := fun write => do
    for piece in c10gStreamPieces do
      write piece
  pure
    { exact := responseBytes .ok
        (Std.Http.Headers.empty.insert exactHeader.1 exactHeader.2) c10gExactBody
      bytesMismatch := responseBytes .accepted
        (Std.Http.Headers.empty.insert bytesHeader.1 bytesHeader.2) c10gBytesMismatchBody
      streamMismatch := responseStream .accepted
        (Std.Http.Headers.empty.insert streamHeader.1 streamHeader.2)
        (some c10gStreamDeclared) streamProducer }

def c10gHandler (responses : C10gResponses) (failures : IO.Ref Nat) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      if target == c10gExactTarget then pure responses.exact
      else if target == c10gBytesMismatchTarget then pure responses.bytesMismatch
      else if target == c10gStreamMismatchTarget then pure responses.streamMismatch
      else pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty)
    onFailure := fun _ => do
      (monadLift (failures.modify (fun count => count + 1) : IO Unit) : VM Unit) }

structure C10gOutcomes where
  controlWire : ByteArray
  controlFailures : Nat
  bytesWire : ByteArray
  bytesFailures : Nat
  streamWire : ByteArray
  streamFailures : Nat

/-- The control and the two mismatches on separate close-requested connections, with the failure
count read between them so each refused response is tied to its own notification. -/
def c10gClient (failures : IO.Ref Nat) (port : Nat) :
    LeanIn.Task.EAsync IO.Error C10gOutcomes := do
  let controlWire ← exchange port (c10gRequest c10gExactTarget)
  let controlFailures ← (monadLift (failures.get : IO Nat) : LeanIn.Task.EAsync IO.Error Nat)
  let bytesWire ← exchange port (c10gRequest c10gBytesMismatchTarget)
  let bytesFailures ← (monadLift (failures.get : IO Nat) : LeanIn.Task.EAsync IO.Error Nat)
  let streamWire ← exchange port (c10gRequest c10gStreamMismatchTarget)
  let streamFailures ← (monadLift (failures.get : IO Nat) : LeanIn.Task.EAsync IO.Error Nat)
  pure { controlWire, controlFailures, bytesWire, bytesFailures, streamWire, streamFailures }

def checkC10gControl (responses : C10gResponses) (wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "C10g [control]: the exact supplied-length .bytes response carries wire bytes" wire
  let parsedLabel := "C10g [control]: the exact supplied-length response parses to its framed end"
  match parseWireResponse wire with
  | .error detail => do
      reportFailure parsedLabel detail
      pure false
  | .ok decoded => do
      IO.println s!"PASS {parsedLabel}"
      let statusOk ← checkEq
        "C10g [control]: the status is the status the handler returned"
        responses.exact.line.status.toCode.toNat decoded.statusCode
      let declarationOk ←
        match returnedField? responses.exact "content-length" with
        | some expected =>
            checkEqString
              "C10g [control]: the parsed declaration is the header on the returned response"
              expected ((headerValuesOf decoded.headers "content-length")[0]? |>.getD "")
        | none => do
            reportFailure
              "C10g [control]: the parsed declaration is the header on the returned response"
              "the returned response carries no Content-Length field"
            pure false
      let bodyOk ← checkEqBytes
        "C10g [control]: the parsed body is the bytes the returned .bytes body carries"
        c10gExactBody decoded.body
      pure (presentOk && statusOk && declarationOk && bodyOk)

/-- The driver's refusal response: the first head on the wire is parsed as 500 `Internal Server
Error` and no body bytes follow it, so the handler's own head and body never reached the public
wire. -/
def checkC10gRefusalResponse (label : String) (wire : ByteArray) : IO Bool := do
  match takeHead wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok (head, afterHead) =>
      if head.code == 500 && afterHead.isEmpty then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected 500 with an empty body, got status {head.code} with {afterHead.size} body byte(s): {describeBytes (afterHead.extract 0 (min afterHead.size 80))}"
        pure false

/-- The raw status-line reason the driver writes for its refusal response. -/
def checkC10gRefusalReason (label : String) (wire : ByteArray) : IO Bool := do
  match takeHead wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok (head, _) =>
      if head.reason == "Internal Server Error" then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          s!"expected the raw reason {reprStr "Internal Server Error"}, got {reprStr head.reason}"
        pure false

/-- A refused response: the driver answers with its parsed 500, the raw reason, and an empty body,
and the failure count rose across this exchange. -/
def checkC10gRefusal (label : String) (before after : Nat) (wire : ByteArray) : IO Bool := do
  let responseOk ← checkC10gRefusalResponse
    s!"{label}: the refusal response is a parsed 500 with an empty body" wire
  let reasonOk ← checkC10gRefusalReason
    s!"{label}: the raw status-line reason is Internal Server Error" wire
  let notifiedOk ← checkTrue
    s!"{label}: onFailure is notified for the refused response" (after > before)
    s!"the failure count stayed at {before}"
  pure (responseOk && reasonOk && notifiedOk)

def runC10g : IO Bool := do
  let responses ← buildC10gResponses
  let failures ← IO.mkRef (0 : Nat)
  let handler := c10gHandler responses failures
  match ← withServedStdRoute handler { date? := none } (c10gClient failures) with
  | .error error => do
      reportFailure "C10g: the control and mismatch exchanges complete on the served route"
        s!"the route or client failed: {error}"
      pure false
  | .ok outcomes => do
      let controlOk ← checkC10gControl responses outcomes.controlWire
      let bytesOk ← checkC10gRefusal "C10g [bytes mismatch]"
        outcomes.controlFailures outcomes.bytesFailures outcomes.bytesWire
      let streamOk ← checkC10gRefusal "C10g [stream mismatch]"
        outcomes.bytesFailures outcomes.streamFailures outcomes.streamWire
      pure (controlOk && bytesOk && streamOk)

/-! ## C10h — an explicit length is enforced against an unknown-length stream

  A `.stream none` producer supplies no declared length, so an explicitly supplied
  `Content-Length` is the only declaration and must be enforced while writing: an offered piece
  that would cross the declared value is refused before it is written, and the producer's total
  must end exactly at that value. The exact-length control binds its parsed declaration and body
  to the returned response and the producer's recorded pieces; it carries the overrun producer's
  exact bytes, so it is the same-run affirmative control for the body-presence detector. The
  overrun puts the head and declared value on the wire with no bytes after the head, so a partial
  write cannot pass; the underrun puts exactly its short emitted prefix after the head. Both
  notify `onFailure` and leave the fixed-length response incomplete. -/

def c10hControlTarget : String := "/c10h/explicit-length-control"
def c10hOverrunTarget : String := "/c10h/overrun"
def c10hUnderrunTarget : String := "/c10h/underrun"

/-- The single piece the overrun producer would emit. The exact-length control also carries these
exact bytes, so the same-run presence detector is affirmed on the bytes the overrun case must not
put on the wire. -/
def c10hOverrunPiece : ByteArray := "C10h-overrun-offending-piece".toUTF8

def c10hControlPieces : Array ByteArray :=
  #[ "C10h-control-first-".toUTF8, c10hOverrunPiece ]

def c10hControlDeclared : Nat :=
  c10hControlPieces.foldl (fun acc piece => acc + piece.size) 0

/-- A declared value smaller than the overrun producer's first piece. -/
def c10hOverrunDeclared : Nat := 8

def c10hUnderrunBody : ByteArray := "C10h-underrun-short".toUTF8

/-- A declared value three octets beyond the underrun producer's emitted prefix. -/
def c10hUnderrunDeclared : Nat := c10hUnderrunBody.size + 3

def c10hRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

structure C10hResponses where
  control : Std.Http.Response ResponseBody
  overrun : Std.Http.Response ResponseBody
  underrun : Std.Http.Response ResponseBody

/-- The two-piece exact-length control, the single-piece overrun, and the short underrun, each an
unknown-length stream carrying an explicit `Content-Length`. -/
def buildC10hResponses (recorded : IO.Ref (Array ByteArray)) :
    IO C10hResponses := do
  let controlHeader ← stdHeader "Content-Length" (toString c10hControlDeclared)
  let overrunHeader ← stdHeader "Content-Length" (toString c10hOverrunDeclared)
  let underrunHeader ← stdHeader "Content-Length" (toString c10hUnderrunDeclared)
  let controlProducer : (ByteArray → VM Unit) → VM Unit := fun write => do
    for piece in c10hControlPieces do
      write piece
      (monadLift (recorded.modify (fun seen => seen.push piece) : IO Unit) : VM Unit)
  let overrunProducer : (ByteArray → VM Unit) → VM Unit := fun write => write c10hOverrunPiece
  let underrunProducer : (ByteArray → VM Unit) → VM Unit := fun write => write c10hUnderrunBody
  pure
    { control := responseStream .ok
        (Std.Http.Headers.empty.insert controlHeader.1 controlHeader.2)
        none controlProducer
      overrun := responseStream .accepted
        (Std.Http.Headers.empty.insert overrunHeader.1 overrunHeader.2)
        none overrunProducer
      underrun := responseStream .accepted
        (Std.Http.Headers.empty.insert underrunHeader.1 underrunHeader.2)
        none underrunProducer }

def c10hHandler (responses : C10hResponses) (failures : IO.Ref Nat) : Handler :=
  { onRequest := fun request => do
      let target := toString request.line.uri
      if target == c10hControlTarget then pure responses.control
      else if target == c10hOverrunTarget then pure responses.overrun
      else if target == c10hUnderrunTarget then pure responses.underrun
      else pure (responseBytes .notFound Std.Http.Headers.empty ByteArray.empty)
    onFailure := fun _ => do
      (monadLift (failures.modify (fun count => count + 1) : IO Unit) : VM Unit) }

structure C10hOutcomes where
  controlWire : ByteArray
  controlFailures : Nat
  overrunWire : ByteArray
  overrunFailures : Nat
  underrunWire : ByteArray
  underrunFailures : Nat

def c10hClient (failures : IO.Ref Nat) (port : Nat) :
    LeanIn.Task.EAsync IO.Error C10hOutcomes := do
  let controlWire ← exchange port (c10hRequest c10hControlTarget)
  let controlFailures ← (monadLift (failures.get : IO Nat) : LeanIn.Task.EAsync IO.Error Nat)
  let overrunWire ← exchange port (c10hRequest c10hOverrunTarget)
  let overrunFailures ← (monadLift (failures.get : IO Nat) : LeanIn.Task.EAsync IO.Error Nat)
  let underrunWire ← exchange port (c10hRequest c10hUnderrunTarget)
  let underrunFailures ← (monadLift (failures.get : IO Nat) : LeanIn.Task.EAsync IO.Error Nat)
  pure { controlWire, controlFailures, overrunWire, overrunFailures, underrunWire,
         underrunFailures }

def checkC10hControl (responses : C10hResponses) (recorded : Array ByteArray)
    (wire : ByteArray) : IO Bool := do
  let presentOk ← checkWirePresent
    "C10h [control]: the explicit-length unknown-stream response carries wire bytes" wire
  let markerOk ← checkBytesPresent
    "C10h [control]: the response wire carries the overrun piece's bytes"
    c10hOverrunPiece wire
  let parsedLabel := "C10h [control]: the explicit-length response parses to its framed end"
  match parseWireResponse wire with
  | .error detail => do
      reportFailure parsedLabel detail
      pure false
  | .ok decoded => do
      IO.println s!"PASS {parsedLabel}"
      let statusOk ← checkEq
        "C10h [control]: the status is the status the handler returned"
        responses.control.line.status.toCode.toNat decoded.statusCode
      let declarationOk ←
        match returnedField? responses.control "content-length" with
        | some expected =>
            checkEqString
              "C10h [control]: the parsed declaration is the header on the returned response"
              expected ((headerValuesOf decoded.headers "content-length")[0]? |>.getD "")
        | none => do
            reportFailure
              "C10h [control]: the parsed declaration is the header on the returned response"
              "the returned response carries no Content-Length field"
            pure false
      let expectedBody := recorded.foldl (fun acc piece => acc ++ piece) ByteArray.empty
      let bodyOk ← checkEqBytes
        "C10h [control]: the parsed body is the pieces the producer recorded"
        expectedBody decoded.body
      pure (presentOk && markerOk && statusOk && declarationOk && bodyOk)

/-- The overrun response: its head and declared value are on the wire, none of the offending
piece's bytes are, `onFailure` rose across this exchange, and the declared fixed-length body does
not complete. -/
def checkC10hOverrun (response : Std.Http.Response ResponseBody) (before after : Nat)
    (wire : ByteArray) : IO Bool := do
  let headLabel := "C10h [overrun]: the response head parses"
  match takeHead wire with
  | .error detail => do
      reportFailure headLabel detail
      pure false
  | .ok (head, afterHead) => do
      IO.println s!"PASS {headLabel}"
      let declarationOk ←
        match returnedField? response "content-length" with
        | some expected =>
            checkEqString
              "C10h [overrun]: the parsed head carries the declared Content-Length"
              expected (fieldValue? head "content-length" |>.getD "")
        | none => do
            reportFailure
              "C10h [overrun]: the parsed head carries the declared Content-Length"
              "the returned response carries no Content-Length field"
            pure false
      let emptinessOk ← checkEqBytes
        "C10h [overrun]: the bytes after the parsed head are empty"
        ByteArray.empty afterHead
      let notifiedOk ← checkTrue
        "C10h [overrun]: onFailure is notified for the overrun" (after > before)
        s!"the failure count stayed at {before}"
      let incompleteOk ← checkDecoderIncomplete
        "C10h [overrun]: the declared fixed-length response does not complete" wire
      pure (declarationOk && emptinessOk && notifiedOk && incompleteOk)

/-- The underrun response: its head carries the declared value, exactly the short body the
producer emitted follows it, `onFailure` rose across this exchange, and the declared fixed-length
body does not complete. -/
def checkC10hUnderrun (response : Std.Http.Response ResponseBody) (before after : Nat)
    (wire : ByteArray) : IO Bool := do
  let headLabel := "C10h [underrun]: the response head parses"
  match takeHead wire with
  | .error detail => do
      reportFailure headLabel detail
      pure false
  | .ok (head, afterHead) => do
      IO.println s!"PASS {headLabel}"
      let declarationOk ←
        match returnedField? response "content-length" with
        | some expected =>
            checkEqString
              "C10h [underrun]: the parsed head carries the declared Content-Length"
              expected (fieldValue? head "content-length" |>.getD "")
        | none => do
            reportFailure
              "C10h [underrun]: the parsed head carries the declared Content-Length"
              "the returned response carries no Content-Length field"
            pure false
      let prefixOk ← checkEqBytes
        "C10h [underrun]: the bytes after the head are exactly the short body the producer emitted"
        c10hUnderrunBody afterHead
      let notifiedOk ← checkTrue
        "C10h [underrun]: onFailure is notified for the underrun" (after > before)
        s!"the failure count stayed at {before}"
      let incompleteOk ← checkDecoderIncomplete
        "C10h [underrun]: the declared fixed-length response does not complete" wire
      pure (declarationOk && prefixOk && notifiedOk && incompleteOk)

def runC10h : IO Bool := do
  let recorded ← IO.mkRef (#[] : Array ByteArray)
  let responses ← buildC10hResponses recorded
  let failures ← IO.mkRef (0 : Nat)
  let handler := c10hHandler responses failures
  match ← withServedStdRoute handler { date? := none } (c10hClient failures) with
  | .error error => do
      reportFailure "C10h: the control, overrun, and underrun exchanges complete on the served route"
        s!"the route or client failed: {error}"
      pure false
  | .ok outcomes => do
      let seen ← recorded.get
      let controlOk ← checkC10hControl responses seen outcomes.controlWire
      let overrunOk ← checkC10hOverrun responses.overrun
        outcomes.controlFailures outcomes.overrunFailures outcomes.overrunWire
      let underrunOk ← checkC10hUnderrun responses.underrun
        outcomes.overrunFailures outcomes.underrunFailures outcomes.underrunWire
      pure (controlOk && overrunOk && underrunOk)

end C10StdHandlerContract

open C10StdHandlerContract

def main : IO UInt32 := do
  let a ← runC10a
  let b ← runC10b
  let c ← runC10c
  let d ← runC10d
  let e ← runC10e
  let f ← runC10f
  let g ← runC10g
  let h ← runC10h
  if a && b && c && d && e && f && g && h then do
    IO.println "C10 StdHandler contract: all assertions passed"
    pure 0
  else do
    IO.println "C10 StdHandler contract: at least one assertion failed"
    pure 1
