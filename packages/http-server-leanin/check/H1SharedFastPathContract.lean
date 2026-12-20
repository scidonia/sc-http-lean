/-
  H1 shared-route fast-path check: the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route on a
  caller-owned loop serves bodyless and body-bearing requests on one keep-alive connection,
  delivers exact-length, multi-piece, unknown-length, bodyless, HEAD and mismatched-length
  responses with the route's documented framing, and keeps its connection-reuse policy.

  Actor: a consumer of `http-server-leanin` that owns a `ServerContext` and the caller thread's
  runtime loop.

  Boundary: the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route, called on the owning thread of the
  caller's `Runtime.withCarrierLoop` continuation over loopback `127.0.0.1`, observed by a
  check-owned raw TCP client through the parsed wire response and the handler's recorded reader
  observations.

  Given: one fresh executor, loop, context and route per check run; finite in-memory body sources
  with exact and unknown lengths; a bodyless `GET` handler that pulls its request reader once; a
  body-bearing `POST` control handler that reads its body to its end.

  When: sequential requests travel on one connection and on fresh connections through the route.

  Then: the parsed status, headers and body bind to the exact handler result and source bytes; the
  bodyless request reader's first pull is the end while the control delivers its exact body bytes;
  an exact-length multi-piece source stops after its pieces without a terminal end pull while the
  unknown-length control drains to its end; bodyless `body := none` and `HEAD` responses match
  their exact head bytes with no body bytes; a declared `Content-Length` unequal to the source is
  refused before any response byte, with the same-run 200 response as the wire-presence control;
  reusable responses carry no `Connection` field, a request `Connection: close` response carries
  exactly one `Connection: close`, and a follow-up on the reusable connection is answered while
  one on the closed connection is not.

  Run from the package directory:
    lake build http-server-leanin-h1-shared-fastpath-contract &&
    lake exe http-server-leanin-h1-shared-fastpath-contract
-/
import Http.H1
import Http.Server
import Http.Session.Pool
import Http.Wire
import HttpServerLeanin
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open Http.Server

namespace H1SharedFastPath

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

def checkThat (label detail : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label detail
    pure false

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

/-- A `userError` and its text. -/
def sameRefusalPayload (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def describeFailures (failures : Array IO.Error) : String :=
  if failures.isEmpty then "none"
  else String.intercalate "; " (failures.toList.map fun failure =>
    match failure with
    | .userError message => message
    | other => toString other)

def checkNoFailures (label : String) (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 0 failures.size
  if countOk then
    pure true
  else do
    reportFailure label (describeFailures failures)
    pure false

def checkOneFailure (label : String) (expected : IO.Error)
    (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 1 failures.size
  let payloadOk :=
    match failures[0]? with
    | some actual => sameRefusalPayload expected actual
    | none => false
  match payloadOk with
  | true => pure countOk
  | false => do
      reportFailure s!"{label}: exact payload {describeFailures #[expected]}"
        (describeFailures failures)
      pure (countOk && payloadOk)

/-! ## In-memory body sources -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source with a known exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- Drain a body source the way the adapter does, returning exactly the bytes its reader yields. -/
partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the handler's body source reported the error {detail}")
  go ByteArray.empty

/-- A multi-piece reader that records every open and every pull in `log`, so the check can tell
an exact-count read that stops without a terminal pull from a full drain. -/
def countingReader (pieces : List ByteArray) (log : IO.Ref (Array String)) :
    IO BodyReader := do
  log.modify fun entries => entries.push "open"
  let remaining ← IO.mkRef pieces
  pure { next := do
    let outcome : BodyRead ← remaining.modifyGet fun rem =>
      match rem with
      | [] => ((.end : BodyRead), [])
      | piece :: rest => ((.piece piece : BodyRead), rest)
    log.modify fun entries =>
      entries.push (match outcome with
        | .end => "end"
        | .piece piece => s!"piece:{piece.size}"
        | .error detail => s!"error:{detail}")
    pure outcome }

def piecesSize (pieces : List ByteArray) : Nat :=
  pieces.foldl (fun total piece => total + piece.size) 0

def joinPieces (pieces : List ByteArray) : ByteArray :=
  pieces.foldl (fun acc piece => acc ++ piece) ByteArray.empty

/-! ## Header detection -/

def contentLengthFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "content-length"

def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def describeConnectionFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", " (fields.toList.map fun field => reprStr field.value)

def checkNoConnectionField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"{fields.size} Connection field(s) were served: {describeConnectionFields fields}"
    pure false

def checkOneCloseField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.size != 1 then do
    reportFailure label
      s!"expected exactly one Connection field, got {fields.size}: {describeConnectionFields fields}"
    pure false
  else
    match fields[0]? with
    | none => do
      reportFailure label "no Connection field was served"
      pure false
    | some field =>
      if field.value == "close" then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label s!"expected the close directive \"close\", got {reprStr field.value}"
        pure false

def checkOneContentLengthValue (label : String) (expected : Nat)
    (headers : Array Header) : IO Bool := do
  let fields := contentLengthFields headers
  let countOk ← checkEq s!"{label}: carries exactly one Content-Length field" 1 fields.size
  let valueOk ←
    match fields[0]? with
    | some field =>
      checkEqString s!"{label}: declares Content-Length {expected}"
        (toString expected) field.value
    | none => do
      reportFailure s!"{label}: declares Content-Length {expected}"
        "no Content-Length field was served"
      pure false
  pure (countOk && valueOk)

/-! ## The wire response and client readers -/

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- Parse one complete response with the shared wire decoder for the request's method. -/
def parseWireResponse (method : Method := .get) (wire : ByteArray) :
    Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor method
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the served response does not parse: {repr error}"
  | .needMore _ => throw s!"the served response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ => throw s!"the served response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the served response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
          pure { version := head.version, statusCode := head.status.code,
                 headers := head.headers, body }
      | .error error => throw s!"the served response body does not complete: {repr error}"
      | _ => throw "the served response body did not reach its terminal state"

inductive ReadOutcome where
  | complete (response : ParsedResponse)
  | closed (detail : String)
  | failed (detail : String)

partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) (received : Nat)
    (pending : Option ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ←
    match pending with
    | some bytes => pure (.ok (some bytes))
    | none => try
        let bytes? ← LeanIn.Net.Tcp.recv client 65536
        pure (.ok bytes?)
      catch error =>
        pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.closed s!"the peer closed before a complete response ({received} bytes arrived)")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.failed s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.failed "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body (received + bytes.size) none
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.failed "the served response did not deliver a parsed head")
            | some head =>
                pure (.complete
                  { version := head.version
                    statusCode := head.status.code
                    headers := head.headers
                    body })
        | _ =>
            readResponseLoop client next body (received + bytes.size) none

def readOneResponse (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  readResponseLoop client (Http.Wire.DecoderState.initialFor .get) ByteArray.empty 0 none

def readClosedConfirmation (client : LeanIn.Net.Tcp.Client) (detail : String) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      let bytes? ← LeanIn.Net.Tcp.recv client 65536
      pure (.ok bytes?)
    catch error =>
      pure (.error error)
  match incoming with
  | .error error =>
      pure (.failed s!"{detail}; the confirming receive failed instead of ending: {error}")
  | .ok none => pure (.closed detail)
  | .ok (some bytes) =>
      pure (.failed
        s!"{detail}; the confirming receive returned {bytes.size} bytes instead of ending")

def sendThenRead (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ReadOutcome := do
  let sent : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.send client request
      pure (.ok ())
    catch error =>
      pure (.error error)
  match sent with
  | .error error =>
      readClosedConfirmation client s!"the connection refused the request: {error}"
  | .ok () => readOneResponse client

inductive FollowUpOutcome where
  | ended (detail : String)
  | answered (response : ParsedResponse)
  | malformed (detail : String)
  | failed (detail : String)

/-- Whether a transport error is an observed connection close or reset of the kind a peer's close draws,
rather than an unrelated transport failure. -/
def isRecognizedCloseError (error : IO.Error) : Bool :=
  match error with
  | .userError message =>
      message == "Tcp.Client: the connection is closed"
        || (message.startsWith "a socket read failed:" &&
            (message.contains "ECONNRESET" || message.contains "EPIPE"))
        || (message.startsWith "a socket write failed:" &&
            (message.contains "ECONNRESET" || message.contains "EPIPE"))
  | _ => false

def readCloseFollowUp (client : LeanIn.Net.Tcp.Client) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error FollowUpOutcome := do
  let sent : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.send client request
      pure (.ok ())
    catch error =>
      pure (.error error)
  match sent with
  | .error error =>
      if isRecognizedCloseError error then
        pure (.ended s!"the follow-up write observed the closed connection: {error}")
      else
        pure (.failed s!"the follow-up write failed with an unexpected transport error: {error}")
  | .ok () => do
      let incoming : Except IO.Error (Option ByteArray) ← try
          let bytes? ← LeanIn.Net.Tcp.recv client 65536
          pure (.ok bytes?)
        catch error =>
          pure (.error error)
      match incoming with
      | .error error =>
          if isRecognizedCloseError error then
            pure (.ended s!"the follow-up receive observed the closed connection: {error}")
          else
            pure (.failed
              s!"the follow-up receive failed with an unexpected transport error: {error}")
      | .ok none => pure (.ended "the receive reported end-of-stream")
      | .ok (some bytes) =>
          match ← readResponseLoop client (Http.Wire.DecoderState.initialFor .get)
              ByteArray.empty 0 (some bytes) with
          | .complete response => pure (.answered response)
          | .closed detail =>
              pure (.malformed s!"the follow-up response was incomplete before the connection ended: {detail}")
          | .failed detail => pure (.malformed detail)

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

def readToEnd (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

/-- Open one loopback client, run `action`, and close the client whatever the action returns. -/
def withClient {α : Type} (port : Nat)
    (action : LeanIn.Net.Tcp.Client → LeanIn.Task.EAsync IO.Error α) :
    LeanIn.Task.EAsync IO.Error α := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  let result : Except IO.Error α ← try
      let value ← action client
      pure (.ok value)
    catch error =>
      pure (.error error)
  let closed : Except IO.Error Unit ← try
      LeanIn.Net.Tcp.close client
      pure (.ok ())
    catch error =>
      pure (.error error)
  match result with
  | .error error => throw error
  | .ok value =>
      match closed with
      | .ok () => pure value
      | .error error => throw error

/-- One fresh connection and one request, read through the server's connection close. -/
def exchangeToEnd (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray :=
  withClient port fun client => do
    LeanIn.Net.Tcp.send client request
    readToEnd client

/-! ## The served route on a caller-owned loop -/

structure Announce where
  state : Std.Mutex (Option (Except IO.Error Std.Net.SocketAddress))
  cv : Std.Condvar

def Announce.new : IO Announce := do
  let state ← Std.Mutex.new none
  let cv ← Std.Condvar.new
  pure { state := state, cv := cv }

def Announce.publish (announce : Announce) (address : Std.Net.SocketAddress) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.ok address) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.fail (announce : Announce) (error : IO.Error) : IO Unit := do
  announce.state.atomically do
    if (← get).isNone then
      set (some (Except.error error) : Option (Except IO.Error Std.Net.SocketAddress))
    announce.cv.notifyAll

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

/-- Serve `handler` through the public `serveH1SinglePinnedBuffered` route on a fresh executor, loop and
`ServerContext`, with a dedicated client task on its own carrier loop. The route's contained
body failures are returned beside the client's value. -/
def withServedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error (α × Array IO.Error)) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let bodyFailures ← IO.mkRef (#[] : Array IO.Error)
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let clientTask ← IO.asTask (do
        match ← Announce.wait announce with
        | .error error => throw error
        | .ok address => do
            let port :=
              match address with
              | .v4 bound => bound.port.toNat
              | .v6 bound => bound.port.toNat
            LeanIn.Runtime.withCarrierLoop fun clientLoop => do
              let result : Except IO.Error α ← try
                  LeanIn.Runtime.runOn clientLoop clientExecutor (client port)
                catch error => pure (.error error)
              match result with
              | .ok value => do
                  clientExecutor.stop
                  pure value
              | .error error => do
                  let retire : LeanIn.Task.EAsync IO.Error Unit := do
                    for _ in List.range connections do
                      let attempt : LeanIn.Task.EAsync IO.Error Unit := do
                        let probe ← liftNet
                          (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
                        LeanIn.Net.Tcp.close probe
                      let _ : Except IO.Error Unit ← try
                          attempt
                          pure (.ok ())
                        catch error => pure (.error error)
                      pure ()
                  try
                    let _ ← LeanIn.Runtime.runOn clientLoop clientExecutor retire
                    pure ()
                  catch _ => pure ()
                  clientExecutor.stop
                  throw error)
      _root_.Task.Priority.dedicated
    let served : Except IO.Error Unit ← try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some connections)
          (fun address _ => Announce.publish announce address) handler {}
          (fun error => bodyFailures.modify fun failures => failures.push error)
      catch error => pure (.error error)
    match served with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let outcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    let failures ← bodyFailures.get
    match outcome, served with
    | .ok value, .ok () => pure (.ok (value, failures))
    | .error error, _ => pure (.error error)
    | .ok _, .error error => pure (.error error)

/-! ## Keep-alive bodyless GET, body-bearing POST control, and close policy -/

def getTarget : String := "/h1-fast/get"
def postTarget : String := "/h1-fast/post"
def followUpTarget : String := "/h1-fast/follow-up"
def requestCloseTarget : String := "/h1-fast/request-close"

def getResponseBody : ByteArray := "h1-fast-get-response-body".toUTF8
def postResponseBody : ByteArray := "h1-fast-post-response-body".toUTF8
def postRequestBody : ByteArray := "h1-fast-post-request-body".toUTF8
def closeResponseBody : ByteArray := "h1-fast-close-response-body".toUTF8

def getRequest : ByteArray :=
  ("GET " ++ getTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def postRequest : ByteArray :=
  ("POST " ++ postTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString postRequestBody.size ++ "\r\n\r\n").toUTF8 ++ postRequestBody

def followUpRequest : ByteArray :=
  ("GET " ++ followUpTarget ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def requestCloseRequest : ByteArray :=
  ("GET " ++ requestCloseTarget
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

structure KeepAliveOutcomes where
  getOutcome : ReadOutcome
  postOutcome : ReadOutcome
  reusableFollow : FollowUpOutcome
  closeOutcome : ReadOutcome
  closedFollow : FollowUpOutcome

def keepAliveClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error KeepAliveOutcomes := do
  let first ← withClient port fun client => do
    let getOutcome ← sendThenRead client getRequest
    let postOutcome ← sendThenRead client postRequest
    let reusableFollow ← readCloseFollowUp client followUpRequest
    pure (getOutcome, postOutcome, reusableFollow)
  let second ← withClient port fun client => do
    let closeOutcome ← sendThenRead client requestCloseRequest
    let closedFollow ← readCloseFollowUp client followUpRequest
    pure (closeOutcome, closedFollow)
  pure { getOutcome := first.1, postOutcome := first.2.1, reusableFollow := first.2.2,
         closeOutcome := second.1, closedFollow := second.2 }

def checkCompleteOutcome (label : String) (outcome : ReadOutcome)
    (check : ParsedResponse → IO Bool) : IO Bool := do
  match outcome with
  | .closed detail => do
      reportFailure label s!"no response arrived: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false
  | .complete parsed => do
      IO.println s!"PASS {label}: parsed to its framed end"
      check parsed

def checkResponseFields (label : String) (expectedStatus : Nat)
    (expectedBody : ByteArray) (expectedLength : Nat)
    (parsed : ParsedResponse) : IO Bool := do
  let statusOk ← checkEq
    s!"{label}: status is the status of the handler result" expectedStatus parsed.statusCode
  let bodyOk ← checkEqBytes
    s!"{label}: body is the bytes the source yields" expectedBody parsed.body
  let lengthOk ← checkOneContentLengthValue label expectedLength parsed.headers
  pure (statusOk && bodyOk && lengthOk)

def checkFollowUpAnswered (label : String) (expectedStatus : Nat)
    (outcome : FollowUpOutcome) : IO Bool :=
  match outcome with
  | .answered response =>
      checkEq label expectedStatus response.statusCode
  | .ended detail => do
      reportFailure label s!"the reusable connection had ended: {detail}"
      pure false
  | .malformed detail => do
      reportFailure label s!"the follow-up produced bytes that are not a complete response: {detail}"
      pure false
  | .failed detail => do
      reportFailure label s!"the follow-up failed with an unexpected transport error: {detail}"
      pure false

def checkFollowUpEnded (label : String) (outcome : FollowUpOutcome) : IO Bool :=
  match outcome with
  | .ended _ => do
      IO.println s!"PASS {label}"
      pure true
  | .answered response => do
      reportFailure label
        s!"the follow-up was served a response with status {response.statusCode}"
      pure false
  | .malformed detail => do
      reportFailure label
        s!"the follow-up produced bytes that are not a complete response: {detail}"
      pure false
  | .failed detail => do
      reportFailure label
        s!"the follow-up failed with an unexpected transport error: {detail}"
      pure false

/-- Run one request reader to its end, or report its first error detail. -/
def readRequestBodyAll (reader : Http.BodyReader) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let mut acc := ByteArray.empty
  let mut done := false
  let mut error? : Option String := none
  while !done do
    let read ← (monadLift reader.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
    match read with
    | .piece piece => acc := acc ++ piece
    | .end => done := true
    | .error detail =>
        error? := some detail
        done := true
  match error? with
  | some detail => pure (.error detail)
  | none => pure (.ok acc)

def runKeepAlive : IO Bool := do
  let getSource := finiteSource getResponseBody
  let postSource := finiteSource postResponseBody
  let closeSource := finiteSource closeResponseBody
  let expectedGet ← drainSource getSource
  let expectedPost ← drainSource postSource
  let expectedClose ← drainSource closeSource
  let bodylessRead ← IO.mkRef (none : Option String)
  let postObserved ← IO.mkRef (none : Option ByteArray)
  let postError ← IO.mkRef (none : Option String)
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      if request.head.target == getTarget then do
        let read ← (monadLift request.body.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
        let tag :=
          match read with
          | .end => "end"
          | .piece piece => s!"piece:{piece.size}"
          | .error detail => s!"error:{detail}"
        monadLift (bodylessRead.set (some tag) : IO Unit)
        pure { status := { code := 200 }, body := some getSource }
      else if request.head.target == postTarget then do
        let read ← readRequestBodyAll request.body
        match read with
        | .ok bytes => monadLift (postObserved.set (some bytes) : IO Unit)
        | .error detail => monadLift (postError.set (some detail) : IO Unit)
        pure { status := { code := 207 }, body := some postSource }
      else if request.head.target == followUpTarget then
        pure { status := { code := 404 } }
      else if request.head.target == requestCloseTarget then
        pure { status := { code := 208 }, body := some closeSource }
      else
        pure { status := { code := 404 } }
  match ← withServedRoute 2 handler keepAliveClient with
  | .error error => do
      reportFailure "keep-alive: the two connections complete on the served route"
        s!"the route or client failed: {error}"
      pure false
  | .ok (outcomes, failures) => do
      let failuresOk ← checkNoFailures
        "keep-alive: no connection body failed on the served route" failures
      let bodylessSeen ← bodylessRead.get
      let bodylessOk ←
        match bodylessSeen with
        | some "end" => do
            IO.println "PASS keep-alive: the bodyless GET handler's first reader pull is the end"
            pure true
        | some other => do
            reportFailure "keep-alive: the bodyless GET handler's first reader pull is the end"
              s!"the first pull observed {other}"
            pure false
        | none => do
            reportFailure "keep-alive: the bodyless GET handler's first reader pull is the end"
              "the handler never observed a pull"
            pure false
      let postSeen ← postObserved.get
      let postErrorSeen ← postError.get
      let postBodyOk ←
        match postSeen, postErrorSeen with
        | some bytes, none =>
            checkEqBytes
              "keep-alive: the POST control handler observes its exact request body bytes"
              postRequestBody bytes
        | _, some detail => do
            reportFailure
              "keep-alive: the POST control handler observes its exact request body bytes"
              s!"the request body reader reported {detail}"
            pure false
        | none, none => do
            reportFailure
              "keep-alive: the POST control handler observes its exact request body bytes"
              "the handler never recorded the POST body"
            pure false
      let getOk ← checkCompleteOutcome
        "keep-alive: the bodyless GET response" outcomes.getOutcome fun parsed => do
          let fieldsOk ← checkResponseFields "keep-alive GET" 200 expectedGet expectedGet.size parsed
          let noConnection ← checkNoConnectionField
            "keep-alive GET: the reusable response carries no Connection field" parsed.headers
          pure (fieldsOk && noConnection)
      let postOk ← checkCompleteOutcome
        "keep-alive: the body-bearing POST response on the reused connection"
        outcomes.postOutcome fun parsed => do
          let fieldsOk ← checkResponseFields "keep-alive POST" 207 expectedPost
            expectedPost.size parsed
          let noConnection ← checkNoConnectionField
            "keep-alive POST: the reusable response carries no Connection field" parsed.headers
          pure (fieldsOk && noConnection)
      let reusableFollowOk ← checkFollowUpAnswered
        "close policy: the follow-up detector answers on the still-reusable connection" 404
        outcomes.reusableFollow
      let closeOk ← checkCompleteOutcome
        "close policy: the request-close response" outcomes.closeOutcome fun parsed => do
          let fieldsOk ← checkResponseFields "close policy" 208 expectedClose expectedClose.size parsed
          let closeFieldOk ← checkOneCloseField
            "close policy: the request-close response carries exactly one Connection: close"
            parsed.headers
          pure (fieldsOk && closeFieldOk)
      let closedFollowOk ← checkFollowUpEnded
        "close policy: the request-close connection serves no follow-up request"
        outcomes.closedFollow
      pure (failuresOk && bodylessOk && postBodyOk && getOk && postOk && reusableFollowOk &&
        closeOk && closedFollowOk)

/-! ## Response shapes: exact multi-piece, unknown length, bodyless, HEAD, mismatch -/

def multiTarget : String := "/h1-fast/shape/multi"
def unknownTarget : String := "/h1-fast/shape/unknown"
def noneTarget : String := "/h1-fast/shape/bodyless-none"
def headTarget : String := "/h1-fast/shape/head"
def mismatchTarget : String := "/h1-fast/shape/mismatch"

def multiPieces : List ByteArray :=
  [ "h1-fast-multi-piece-one:".toUTF8,
    "h1-fast-multi-piece-two:".toUTF8,
    "h1-fast-multi-piece-three".toUTF8 ]

def unknownPieces : List ByteArray :=
  [ "h1-fast-unknown-piece-one:".toUTF8,
    "h1-fast-unknown-piece-two".toUTF8 ]

def headSourceBody : ByteArray := "h1-fast-head-source-body".toUTF8
def mismatchBody : ByteArray := "h1-fast-mismatch-body".toUTF8

def shapeRequest (method target : String) : ByteArray :=
  (method ++ " " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

structure ShapeOutcomes where
  multiWire : ByteArray
  unknownWire : ByteArray
  noneWire : ByteArray
  headWire : ByteArray
  mismatchWire : ByteArray

def shapeClient (port : Nat) : LeanIn.Task.EAsync IO.Error ShapeOutcomes := do
  let multiWire ← exchangeToEnd port (shapeRequest "GET" multiTarget)
  let unknownWire ← exchangeToEnd port (shapeRequest "GET" unknownTarget)
  let noneWire ← exchangeToEnd port (shapeRequest "GET" noneTarget)
  let headWire ← exchangeToEnd port (shapeRequest "HEAD" headTarget)
  let mismatchWire ← exchangeToEnd port (shapeRequest "GET" mismatchTarget)
  pure { multiWire, unknownWire, noneWire, headWire, mismatchWire }

def contentLengthHeader (value : String) : IO Header := do
  match Http.Header.of? "Content-Length" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Content-Length field is invalid: {reprStr error}")

def connectionHeader (value : String) : IO Header := do
  match Http.Header.of? "Connection" value with
  | .ok header => pure header
  | .error error =>
      throw (IO.userError s!"the check's Connection field is invalid: {reprStr error}")

def encodeExpectedHead (status : Http.Status) (headers : Array Header) : IO ByteArray := do
  match Http.H1.encodeResponseHead status headers Version.http11 "" with
  | .ok bytes => pure bytes
  | .error error =>
      throw (IO.userError s!"the check's expected head does not encode: {reprStr error}")

def mismatchRefusalError (declared actual : Nat) : IO.Error :=
  .userError s!"the response declares Content-Length {declared}, but its body supplies {actual} bytes"

/-- Check the parsed content of one raw response wire and report the parse result. -/
def checkWireResponse (label : String) (method : Method)
    (wire : ByteArray) (check : ParsedResponse → IO Bool) : IO Bool :=
  match parseWireResponse method wire with
  | .error detail => do
      reportFailure label detail
      pure false
  | .ok parsed => do
      IO.println s!"PASS {label}: parsed to its framed end"
      check parsed

def runShapes : IO Bool := do
  let multiLog ← IO.mkRef (#[] : Array String)
  let unknownLog ← IO.mkRef (#[] : Array String)
  let multiTotal := piecesSize multiPieces
  let unknownTotal := piecesSize unknownPieces
  let expectedMulti := joinPieces multiPieces
  let expectedUnknown := joinPieces unknownPieces
  let multiSource : BodySource :=
    { length := some multiTotal, openReader := countingReader multiPieces multiLog }
  let unknownSource : BodySource :=
    { length := none, openReader := countingReader unknownPieces unknownLog }
  let mismatchHeader ← contentLengthHeader (toString (mismatchBody.size + 1))
  let mismatchSource := finiteSource mismatchBody
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      if request.head.target == multiTarget then
        pure { status := { code := 200 }, body := some multiSource }
      else if request.head.target == unknownTarget then
        pure { status := { code := 201 }, body := some unknownSource }
      else if request.head.target == noneTarget then
        pure { status := { code := 202 } }
      else if request.head.target == headTarget then
        pure { status := { code := 200 }, body := some (finiteSource headSourceBody) }
      else if request.head.target == mismatchTarget then
        pure { status := { code := 200 }, headers := #[mismatchHeader],
               body := some mismatchSource }
      else
        pure { status := { code := 404 } }
  match ← withServedRoute 5 handler shapeClient with
  | .error error => do
      reportFailure "shapes: the five shape exchanges complete on the served route"
        s!"the route or client failed: {error}"
      pure false
  | .ok (outcomes, failures) => do
      let failuresOk ← checkOneFailure
        "shapes: the mismatched Content-Length is the one contained body failure"
        (mismatchRefusalError (mismatchBody.size + 1) mismatchBody.size) failures
      let multiPresent ← checkThat
        "shapes: the 200 multi-piece control carries response wire bytes"
        "no response bytes arrived"
        (outcomes.multiWire.size > 0)
      let multiOk ← checkWireResponse "shapes: the multi-piece exact-length response" .get
        outcomes.multiWire fun parsed =>
          checkResponseFields "multi-piece response" 200 expectedMulti multiTotal parsed
      let multiLogSeen ← multiLog.get
      let multiPullsOk ← checkThat
        "shapes: the exact-length multi-piece source stops without a terminal end pull"
        s!"pull log was {reprStr multiLogSeen}"
        (multiLogSeen.size == 1 + multiPieces.length && !multiLogSeen.contains "end")
      let unknownOk ← checkWireResponse "shapes: the unknown-length response" .get
        outcomes.unknownWire fun parsed =>
          checkResponseFields "unknown-length response" 201 expectedUnknown unknownTotal parsed
      let unknownLogSeen ← unknownLog.get
      let unknownPullsOk ← checkThat
        "shapes: the unknown-length control drains through its terminal end pull"
        s!"pull log was {reprStr unknownLogSeen}"
        (unknownLogSeen.size == 2 + unknownPieces.length && unknownLogSeen.contains "end")
      let closeHeader ← connectionHeader "close"
      let zeroLengthHeader ← contentLengthHeader "0"
      let expectedNoneHead ← encodeExpectedHead { code := 202 } #[zeroLengthHeader, closeHeader]
      let noneExactOk ← checkEqBytes
        "shapes: the bodyless body := none response emits exact head bytes and no body bytes"
        expectedNoneHead outcomes.noneWire
      let noneOk ← checkWireResponse "shapes: the bodyless body := none response" .get
        outcomes.noneWire fun parsed => do
          let fieldsOk ← checkResponseFields "bodyless response" 202 ByteArray.empty 0 parsed
          pure fieldsOk
      let headLengthHeader ← contentLengthHeader (toString headSourceBody.size)
      let expectedHeadBytes ← encodeExpectedHead { code := 200 }
        #[headLengthHeader, closeHeader]
      let headExactOk ← checkEqBytes
        "shapes: the HEAD response emits exact head bytes and no body bytes"
        expectedHeadBytes outcomes.headWire
      let headOk ← checkWireResponse "shapes: the HEAD response" .head
        outcomes.headWire fun parsed => do
          let statusOk ← checkEq
            "HEAD response: status is the status of the handler result" 200 parsed.statusCode
          let bodyOk ← checkEqBytes
            "HEAD response: body is empty despite the handler's body source" ByteArray.empty
            parsed.body
          let lengthOk ← checkOneContentLengthValue "HEAD response" headSourceBody.size
            parsed.headers
          pure (statusOk && bodyOk && lengthOk)
      let mismatchAbsent ← checkThat
        "shapes: a declared Content-Length unequal to the source is refused before any response byte"
        s!"{outcomes.mismatchWire.size} response bytes arrived"
        (outcomes.mismatchWire.isEmpty)
      pure (failuresOk && multiPresent && multiOk && multiPullsOk && unknownOk &&
        unknownPullsOk && noneExactOk && noneOk && headExactOk && headOk && mismatchAbsent)

end H1SharedFastPath

open H1SharedFastPath

def main : IO UInt32 := do
  let keepAlive ← runKeepAlive
  let shapes ← runShapes
  if keepAlive && shapes then do
    IO.println "H1 shared fast-path check: all assertions passed"
    pure 0
  else do
    IO.println "H1 shared fast-path check: at least one assertion failed"
    pure 1
