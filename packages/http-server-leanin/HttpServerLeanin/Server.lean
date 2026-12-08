import HttpServerLeanin.Context
import Http.H1
import Http.Server
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Runtime.Time
import LeanIn.Task.Error
import LeanIn.Task.Registry

namespace HttpServerLeanin

open Http

abbrev SharedHandler (Context : Type) :=
  Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response

/-- The request and response bounds this route uses. -/
private def limits : Http.Wire.Limits := {}

/-- Lift one `IO` action into the route's failing task effect: an exception becomes the
computation's error value rather than escaping the carrier. -/
private def liftIO {α : Type} (action : IO α) : LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => do
    let result ← EIO.catchExceptions (Except.ok <$> action)
      (fun (error : IO.Error) =>
        (pure (Except.error error) : BaseIO (Except IO.Error α)))
    k result ctx⟩

/-- Whether a header with this name is already present, matched case-insensitively. -/
private def hasHeader (headers : Array Http.Header) (name : String) : Bool :=
  headers.any fun header => header.nameEq name

/-- Build one response header, or fail loudly on a name or value this wire cannot carry. -/
private def makeHeader (name value : String) :
    LeanIn.Task.EAsync IO.Error Http.Header :=
  match Http.Header.of? name value with
  | .ok header => pure header
  | .error error =>
      throw (.userError s!"invalid response header {name}: {reprStr error}")

/-- Read one request head from `input`, receiving more bytes while the head is incomplete.
Bytes after the head are returned for the body reader. -/
private partial def readHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (input : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Http.H1.RequestHead × ByteArray) := do
  match Http.H1.parseRequestHead limits input with
  | .ok (head, rest) => pure (head, rest)
  | .error error =>
      match error with
      | .headIncomplete =>
          match ← LeanIn.Runtime.Conn.recv conn hooks (65536 : UInt64) with
          | none =>
              throw (.userError "the peer closed before a complete request head arrived")
          | some bytes => readHead conn hooks (input ++ bytes)
      | _ => throw (.userError s!"malformed request head: {reprStr error}")

/-- Whether a body read stopped because the connection has not delivered the rest of the body
yet, rather than because the framing is malformed. -/
private def bodyIsIncomplete : Http.Wire.WireError → Bool
  | .bodyTooShort _ => true
  | .chunkIncomplete => true
  | _ => false

/-- Read one request body from `input`, receiving more bytes while the declared framing is
incomplete. The bytes beyond the body are returned; this one-request route closes the
connection after its response, so they are not read as another request. -/
private partial def readBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (head : Http.H1.RequestHead) (input : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  match Http.H1.readRequestBody limits head input with
  | .ok (body, _trailers, rest) => pure (body, rest)
  | .error error =>
      if bodyIsIncomplete error then
        match ← LeanIn.Runtime.Conn.recv conn hooks (65536 : UInt64) with
        | none =>
            throw (.userError "the peer closed before the request body completed")
        | some bytes => readBody conn hooks head (input ++ bytes)
      else
        throw (.userError s!"request body framing refused: {reprStr error}")

/-- A request body reader over already-received bytes: one piece, then the end. -/
private def readerOver (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Http.BodyReader := do
  let consumed : IO.Ref Bool ← liftIO (IO.mkRef false)
  return {
    next := do
      let already ← consumed.modifyGet fun done => (done, true)
      if already || bytes.isEmpty then pure .end
      else pure (.piece bytes)
  }

/-- Pull a response body reader to its end, concatenating its pieces in delivery order. A
reader that reports an error fails the route rather than yielding a partial body. -/
private partial def drainReader (reader : Http.BodyReader) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  match ← liftIO reader.next with
  | .piece piece => drainReader reader (acc ++ piece)
  | .end => pure acc
  | .error detail =>
      throw (.userError s!"the response body source failed: {detail}")

/-- Drain a response body source into one body array. -/
private def drainBodySource (source : Http.BodySource) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let reader ← liftIO source.openReader
  drainReader reader ByteArray.empty

/-- Write one response. The head is encoded by the shared H1 encoder, the body is drained from
the handler's source, and the route adds the fields that make the bytes unambiguous on a
connection it closes after the response. A handler's own `Transfer-Encoding` is refused rather
than written as bytes that do not match it. -/
private def writeResponse (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (method : Http.Method) (response : Http.Server.Response) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let body ← match response.body with
    | none => pure ByteArray.empty
    | some source => drainBodySource source
  if hasHeader response.headers "transfer-encoding" then
    throw (.userError
      "the response carries Transfer-Encoding, which this route does not write")
  let mut headers := response.headers
  if !hasHeader headers "content-length" then
    headers := headers.push (← makeHeader "Content-Length" (toString body.size))
  if !hasHeader headers "connection" then
    headers := headers.push (← makeHeader "Connection" "close")
  match Http.H1.encodeResponseHead response.status headers response.version "" with
  | .error error =>
      throw (.userError s!"cannot encode the response head: {reprStr error}")
  | .ok head =>
      LeanIn.Runtime.Conn.send conn hooks head
      if method != .head && !response.status.isNoBody && body.size > 0 then
        LeanIn.Runtime.Conn.send conn hooks body

/-- Serve one accepted connection: read its request, invoke the handler, and write its
response. `Conn.serveBody` owns the connection's close on both the return and failure paths. -/
private def handleConnection {cap : Nat} (context : ServerContext cap)
    (hooks : LeanIn.Runtime.Hooks)
    (handler : ServerContext cap → Http.Server.Request →
      LeanIn.Task.EAsync IO.Error Http.Server.Response)
    (conn : LeanIn.Runtime.Conn) : LeanIn.Task.EAsync IO.Error Unit := do
  let (head, afterHead) ← readHead conn hooks ByteArray.empty
  let (body, _rest) ← readBody conn hooks head afterHead
  let reader ← readerOver body
  let response ← handler context { head := head, body := reader }
  writeResponse conn hooks head.method response

/-- Accept until the executor is stopping, starting each accepted connection through
`launch` and draining the bodies already started before returning. The poll interval is the
cost of having no select over accept and stop; it does not delay an already accepted
connection beyond one tick. -/
private partial def acceptLoop {cap : Nat} (context : ServerContext cap)
    (hooks : LeanIn.Runtime.Hooks) (clock : LeanIn.Runtime.Clock)
    (listener : LeanIn.Runtime.Listener) (interval : Std.Time.Millisecond.Offset)
    (launch : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error
      (LeanIn.Task.Task (Except IO.Error Unit)))
    (registry : LeanIn.Task.Registry (Except IO.Error Unit)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  if ← liftIO context.executor.isStopping then
    (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Registry.drain registry) :
      LeanIn.Task.EAsync IO.Error Unit)
  else
    match ← liftIO (LeanIn.Runtime.Listener.tryAccept listener) with
    | some client =>
        let handle ← launch client
        liftIO (LeanIn.Task.Registry.add registry handle)
        acceptLoop context hooks clock listener interval launch registry
    | none =>
        (LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.sleep clock interval) :
          LeanIn.Task.EAsync IO.Error Unit)
        acceptLoop context hooks clock listener interval launch registry

def serve {cap : Nat} (context : ServerContext cap) (listener : LeanIn.Runtime.Listener)
    (handler : Http.Server.Handler (ServerContext cap)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks : LeanIn.Runtime.Hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let body := handleConnection context hooks
    (fun context request => liftIO (handler context request))
  let launch : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error
      (LeanIn.Task.Task (Except IO.Error Unit)) :=
    fun client => LeanIn.Task.EAsync.ofAsync
      (LeanIn.Task.Async.spawn (LeanIn.Runtime.Conn.serveBody body client))
  let registry : LeanIn.Task.Registry (Except IO.Error Unit) ←
    liftIO LeanIn.Task.Registry.new
  acceptLoop context hooks clock listener (Std.Time.Millisecond.Offset.ofNat 10)
    launch registry

def serveShared {cap : Nat} (context : ServerContext cap)
    (listener : LeanIn.Runtime.Listener) (handler : SharedHandler (ServerContext cap)) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let hooks : LeanIn.Runtime.Hooks ← liftIO LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.Clock.live hooks
  let body := handleConnection context hooks handler
  let launch : LeanIn.Runtime.Conn → LeanIn.Task.EAsync IO.Error
      (LeanIn.Task.Task (Except IO.Error Unit)) :=
    fun client => liftIO
      (LeanIn.Runtime.spawnShared context.executor
        (LeanIn.Runtime.Conn.serveBody body client))
  let registry : LeanIn.Task.Registry (Except IO.Error Unit) ←
    liftIO LeanIn.Task.Registry.new
  acceptLoop context hooks clock listener (Std.Time.Millisecond.Offset.ofNat 10)
    launch registry

end HttpServerLeanin
