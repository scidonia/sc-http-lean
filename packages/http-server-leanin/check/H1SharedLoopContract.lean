/-
  H1 shared-loop contract: the public `HttpServerLeanin.serveH1SinglePinnedBuffered` route serves requests
  through its compiled per-connection loop and preserves its loop, refusal, containment,
  lane and one-final-response behavior.

  Actor: a consumer of `http-server-leanin` that owns a `ServerContext` and the caller
  thread's runtime loop, calling the public `serveH1SinglePinnedBuffered` route over loopback with a
  `BufferedHandler` and an `onBodyFailure` callback.

  Boundary: the public `serveH1SinglePinnedBuffered` route, its announced loopback listener, the parsed wire
  bytes, and the handler and `onBodyFailure` callbacks. The check uses a two-worker executor
  with one carrier active at executor index 1, so the caller owns worker 0 while the route's
  carrier runs at index 1.

  Given/When/Then, per scenario:
  1. Loop/reuse: one keep-alive connection sends a bodyless GET (the handler pulls its reader
     once and records `.end`), a fixed-length POST, a chunked POST, a second bodyless GET, and a
     `Connection: close` GET followed by a follow-up request. Parsed status, headers and body
     bind to each exact handler result and body-source bytes; reusable responses carry no
     `Connection` field; the close response carries exactly one `Connection: close` and its
     follow-up gets no response.
  2. Refusal paths: a head over the configured head cap (431), a duplicate `Content-Length`
     head (400), a fixed body over `maxBodyBytes` (413), and a chunked trailer over the field
     cap (431) all parse to their status, close, and never invoke the handler; a fresh valid
     request after them on the same route returns its scripted 200 and source bytes, and the
     handler register contains only that control request.
  3. Failure containment and callback error: a handler throwing a fixed `IO.userError` produces
     zero response bytes (while a later 200 control on the same route carries bytes), closes
     its connection, calls `onBodyFailure` once with that exact error, leaves the route result
     `.ok ()`, and leaves the route serving; a fresh route whose `onBodyFailure` throws a fixed
     `IO.Error` returns a route result matching that exact callback error.
  4. Worker-0 lane: the handler records its entry TID for each request on one keep-alive
     connection; every entry TID equals the caller's worker-0 TID recorded before the route
     starts.
  5. Exactly one final response: a handler returning informational status 101 is refused before
     any response byte and its connection closes with zero bytes (while a same-run 200 control
     carries response bytes); the normal response parses as exactly one complete framed
     response with no trailing bytes at close.

  No assertion reads elapsed time or waits on wall-clock time.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h1-shared-loop-contract && lake exe http-server-leanin-h1-shared-loop-contract'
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
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Pool

open Http
open Http.Server

namespace H1SharedLoopContract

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

def sameError (expected actual : IO.Error) : Bool :=
  match expected, actual with
  | .userError wanted, .userError got => wanted == got
  | _, _ => false

def errorTag : IO.Error → String
  | .userError message => "userError:" ++ message
  | error => "other:" ++ toString error

def describeErrors (errors : Array IO.Error) : String :=
  if errors.isEmpty then "none"
  else String.intercalate "; " (errors.toList.map errorTag)

def describeRouteOutcome : Except IO.Error Unit → String
  | .ok () => "ok"
  | .error error => "error:" ++ errorTag error

def checkNoFailures (label : String) (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 0 failures.size
  if countOk then
    pure true
  else do
    reportFailure label (describeErrors failures)
    pure false

def checkOneFailure (label : String) (expected : IO.Error)
    (failures : Array IO.Error) : IO Bool := do
  let countOk ← checkEq label 1 failures.size
  let payloadOk : Bool :=
    match failures[0]? with
    | some actual => sameError expected actual
    | none => false
  match payloadOk with
  | true => pure countOk
  | false => do
      reportFailure s!"{label}: exact payload {errorTag expected}"
        (describeErrors failures)
      pure false

def checkRouteOk (label : String) (route : Except IO.Error Unit) : IO Bool :=
  checkThat label (describeRouteOutcome route)
    (match route with | .ok () => true | .error _ => false)

def checkCarrierTeardown (label : String) (teardown : Except IO.Error Unit) : IO Bool :=
  checkThat label (describeRouteOutcome teardown)
    (match teardown with | .ok () => true | .error _ => false)

/-! ## In-memory body sources -/

def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

partial def drainSource (source : BodySource) : IO ByteArray := do
  let reader ← source.openReader
  let rec go (acc : ByteArray) : IO ByteArray := do
    match ← reader.next with
    | .piece piece => go (acc ++ piece)
    | .end => pure acc
    | .error detail =>
      throw (IO.userError s!"the handler's body source reported the error {detail}")
  go ByteArray.empty

/-! ## The wire response -/

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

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

/-! ## Reading one response from an open connection -/

inductive ReadOutcome where
  | complete (response : ParsedResponse)
  | closed (received : Nat) (detail : String)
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
      pure (.closed received s!"the peer closed before a complete response ({received} bytes arrived)")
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
  | .ok none => pure (.closed 0 detail)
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

/-- Whether a transport error is an observed connection close or reset of the kind a peer's close
draws, rather than an unrelated transport failure. -/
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
          | .closed _ detail =>
              pure (.malformed
                s!"the follow-up response was incomplete before the connection ended: {detail}")
          | .failed detail => pure (.malformed detail)

/-! ## Header assertions -/

def contentLengthFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "content-length"

def connectionFields (headers : Array Header) : Array Header :=
  headers.filter fun header => header.nameEq "connection"

def describeFields (fields : Array Header) : String :=
  if fields.isEmpty then "none"
  else String.intercalate ", " (fields.toList.map fun field => reprStr field.value)

def checkNoConnectionField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.isEmpty then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"{fields.size} Connection field(s) were served: {describeFields fields}"
    pure false

def checkOneCloseField (label : String) (headers : Array Header) : IO Bool :=
  let fields := connectionFields headers
  if fields.size != 1 then do
    reportFailure label
      s!"expected exactly one Connection field, got {fields.size}: {describeFields fields}"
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
        checkThat s!"{label}: declares Content-Length {expected}"
          s!"expected {reprStr (toString expected)}, got {reprStr field.value}"
          (field.value == toString expected)
    | none => do
        reportFailure s!"{label}: declares Content-Length {expected}"
          "no Content-Length field was served"
        pure false
  pure (countOk && valueOk)

/-! ## Loopback client helpers -/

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

def readToEnd (client : LeanIn.Net.Tcp.Client) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let mut wire := ByteArray.empty
  let mut reading := true
  while reading do
    match ← LeanIn.Net.Tcp.recv client 65536 with
    | none => reading := false
    | some bytes => wire := wire ++ bytes
  pure wire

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

structure ServedRun (α : Type) where
  callerTid : Nat
  route : Except IO.Error Unit
  client : Except IO.Error α
  failures : Array IO.Error
  carrierTeardown : Except IO.Error Unit

def withServedRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α)
    (requestLimits : HttpServerLeanin.RequestLimits := {})
    (onBodyFailure? : Option (IO.Error → IO Unit) := none) :
    IO (ServedRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresRef ← IO.mkRef (#[] : Array IO.Error)
  let onFailure : IO.Error → IO Unit :=
    match onBodyFailure? with
    | some handler => handler
    | none => fun error => failuresRef.modify fun failures => failures.push error
  LeanIn.Runtime.withCarrierLoop fun loop => do
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
      (LeanIn.Runtime.sharedPush executor)
    let controls ← TransportLeanin.Controls.withoutStop hooks clock
    let poolConfig : Http.Session.Pool.Config TransportLeanin.Error :=
      { maxIdlePerOrigin := 0, now := pure 0 }
    let context ← HttpServerLeanin.ServerContext.create loop executor poolConfig {} (pure controls)
    let callerTid := (← IO.getTID).toNat
    let carriers ← LeanIn.Runtime.startCarriersFrom executor 1 1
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
    let route : Except IO.Error Unit ← try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some connections)
          (fun address _ => Announce.publish announce address) handler requestLimits onFailure
      catch error => pure (.error error)
    match route with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let clientOutcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    LeanIn.Runtime.Carriers.stop carriers
    let carrierTeardown : Except IO.Error Unit ← try
        LeanIn.Runtime.Carriers.join carriers
        pure (.ok ())
      catch error => pure (.error error)
    let failures ← failuresRef.get
    pure { callerTid := callerTid, route := route, client := clientOutcome,
           failures := failures, carrierTeardown := carrierTeardown }

/-! ## Request bytes -/

def h1Request (target fields : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n" ++ fields ++ "\r\n").toUTF8

def h1CloseRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").toUTF8

def fixedRequest (target : String) (body : ByteArray) : ByteArray :=
  (("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString body.size ++ "\r\n\r\n").toUTF8 ++ body)

def chunkedRequest (target : String) (pieces : List ByteArray) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let encoded := pieces.foldl (fun acc piece =>
    acc ++ (toString piece.size ++ "\r\n").toUTF8 ++ piece ++ "\r\n".toUTF8) ByteArray.empty
  (head.toUTF8 ++ encoded) ++ "0\r\n\r\n".toUTF8

def trailerRequest (target : String) (trailers : List String) : ByteArray :=
  let head := "POST " ++ target
    ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\n\r\n"
  let trailerBlock := String.intercalate "\r\n" trailers ++ "\r\n"
  (head ++ "3\r\nabc\r\n0\r\n" ++ trailerBlock ++ "\r\n").toUTF8

def paddedRequest (target : String) (totalBytes : Nat) : ByteArray :=
  let padPrefix := "GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: "
  let padSuffix := "\r\n\r\n"
  let fixed := (padPrefix ++ padSuffix).toUTF8.size
  let pad := totalBytes - fixed
  (padPrefix ++ String.ofList (List.replicate pad 'a') ++ padSuffix).toUTF8

def readRequestBodyAll (reader : Http.BodyReader) :
    LeanIn.Task.EAsync IO.Error (Except String ByteArray) := do
  let mut acc := ByteArray.empty
  let mut done := false
  let mut error? : Option String := none
  while !done do
    let read : Http.BodyRead ← (monadLift reader.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
    match read with
    | .piece piece => acc := acc ++ piece
    | .end => done := true
    | .error detail =>
        error? := some detail
        done := true
  match error? with
  | some detail => pure (.error detail)
  | none => pure (.ok acc)

def checkCompleteResponse (label : String) (outcome : ReadOutcome)
    (expectedStatus : Nat) (expectedBody : ByteArray) (keepAlive : Bool) : IO Bool :=
  match outcome with
  | .complete parsed => do
      let statusOk ← checkEq
        s!"{label}: status is the status of the handler result" expectedStatus parsed.statusCode
      let bodyOk ← checkEqBytes
        s!"{label}: body is the bytes the source yields" expectedBody parsed.body
      let lengthOk ← checkOneContentLengthValue label expectedBody.size parsed.headers
      let connectionOk ←
        if keepAlive then
          checkNoConnectionField
            s!"{label}: the reusable response carries no Connection field" parsed.headers
        else
          checkOneCloseField
            s!"{label}: the response carries exactly one Connection: close" parsed.headers
      pure (statusOk && bodyOk && lengthOk && connectionOk)
  | .closed received detail => do
      reportFailure label s!"no complete response: closed after {received} bytes: {detail}"
      pure false
  | .failed detail => do
      reportFailure label detail
      pure false

/-! ## 1. Loop/reuse across the compiled loop -/

def loopGet1Target : String := "/h1-loop/get1"
def loopPostFixedTarget : String := "/h1-loop/post-fixed"
def loopPostChunkedTarget : String := "/h1-loop/post-chunked"
def loopGet2Target : String := "/h1-loop/get2"
def loopCloseTarget : String := "/h1-loop/close"

def loopGet1Body : ByteArray := "H1SharedLoop-get1-response".toUTF8
def loopPostFixedBody : ByteArray := "H1SharedLoop-post-fixed-response".toUTF8
def loopPostChunkedBody : ByteArray := "H1SharedLoop-post-chunked-response".toUTF8
def loopGet2Body : ByteArray := "H1SharedLoop-get2-response".toUTF8
def loopCloseBody : ByteArray := "H1SharedLoop-close-response".toUTF8

def loopFixedRequestBytes : ByteArray := "H1SharedLoop-fixed-request".toUTF8
def loopChunkedPieces : List ByteArray := ["abc".toUTF8, "defgh".toUTF8]

structure LoopReuseOutcomes where
  get1 : ReadOutcome
  postFixed : ReadOutcome
  postChunked : ReadOutcome
  get2 : ReadOutcome
  close : ReadOutcome
  closedFollow : FollowUpOutcome

def loopGet1Request : ByteArray := h1Request loopGet1Target ""
def loopPostFixedRequest : ByteArray := fixedRequest loopPostFixedTarget loopFixedRequestBytes
def loopPostChunkedRequest : ByteArray := chunkedRequest loopPostChunkedTarget loopChunkedPieces
def loopGet2Request : ByteArray := h1Request loopGet2Target ""
def loopCloseRequest : ByteArray := h1CloseRequest loopCloseTarget

def loopReuseClient (port : Nat) : LeanIn.Task.EAsync IO.Error LoopReuseOutcomes :=
  withClient port fun client => do
    let get1 ← sendThenRead client loopGet1Request
    let postFixed ← sendThenRead client loopPostFixedRequest
    let postChunked ← sendThenRead client loopPostChunkedRequest
    let get2 ← sendThenRead client loopGet2Request
    let close ← sendThenRead client loopCloseRequest
    let closedFollow ← readCloseFollowUp client loopGet1Request
    pure { get1, postFixed, postChunked, get2, close, closedFollow }

def checkFollowEnded (label : String) (outcome : FollowUpOutcome) : IO Bool :=
  match outcome with
  | .ended _ => do
      IO.println s!"PASS {label}"
      pure true
  | .answered response => do
      reportFailure label s!"the follow-up was served a response with status {response.statusCode}"
      pure false
  | .malformed detail => do
      reportFailure label s!"the follow-up produced bytes that are not a complete response: {detail}"
      pure false
  | .failed detail => do
      reportFailure label s!"the follow-up failed with an unexpected transport error: {detail}"
      pure false

def runLoopReuse : IO Bool := do
  let get1Source := finiteSource loopGet1Body
  let postFixedSource := finiteSource loopPostFixedBody
  let postChunkedSource := finiteSource loopPostChunkedBody
  let get2Source := finiteSource loopGet2Body
  let closeSource := finiteSource loopCloseBody
  let expectedGet1 ← drainSource get1Source
  let expectedPostFixed ← drainSource postFixedSource
  let expectedPostChunked ← drainSource postChunkedSource
  let expectedGet2 ← drainSource get2Source
  let expectedClose ← drainSource closeSource
  let expectedChunkedRequest := loopChunkedPieces.foldl (fun acc p => acc ++ p) ByteArray.empty
  let bodylessLog ← IO.mkRef (#[] : Array String)
  let postFixedSeen ← IO.mkRef (none : Option ByteArray)
  let postChunkedSeen ← IO.mkRef (none : Option ByteArray)
  let postError ← IO.mkRef (none : Option String)
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      let target := request.head.target
      if target == loopGet1Target || target == loopGet2Target then do
        let read ← (monadLift request.body.next : LeanIn.Task.EAsync IO.Error Http.BodyRead)
        let tag :=
          match read with
          | .end => "end"
          | .piece piece => s!"piece:{piece.size}"
          | .error detail => s!"error:{detail}"
        monadLift (bodylessLog.modify (fun entries => entries.push s!"{target}:{tag}") : IO Unit)
        if target == loopGet1Target then
          pure { status := { code := 200 }, body := some get1Source }
        else
          pure { status := { code := 203 }, body := some get2Source }
      else if target == loopPostFixedTarget then do
        let read ← readRequestBodyAll request.body
        match read with
        | .ok bytes => monadLift (postFixedSeen.set (some bytes) : IO Unit)
        | .error detail => monadLift (postError.set (some detail) : IO Unit)
        pure { status := { code := 201 }, body := some postFixedSource }
      else if target == loopPostChunkedTarget then do
        let read ← readRequestBodyAll request.body
        match read with
        | .ok bytes => monadLift (postChunkedSeen.set (some bytes) : IO Unit)
        | .error detail => monadLift (postError.set (some detail) : IO Unit)
        pure { status := { code := 202 }, body := some postChunkedSource }
      else if target == loopCloseTarget then
        pure { status := { code := 207 }, body := some closeSource }
      else
        pure { status := { code := 404 } }
  let run ← withServedRoute 1 handler loopReuseClient
  let routeOk ← checkRouteOk "loop/reuse: the route returns .ok ()" run.route
  let teardownOk ← checkCarrierTeardown
    "loop/reuse: the carrier at executor index 1 stops and joins after the route returns"
    run.carrierTeardown
  let failuresOk ← checkNoFailures
    "loop/reuse: no connection body failed on the served route" run.failures
  match run.client with
  | .error error => do
      reportFailure "loop/reuse: the five-request connection completes on the served route"
        s!"the client failed: {error}"
      pure false
  | .ok outcomes => do
      let get1Ok ← checkCompleteResponse "loop/reuse GET 1" outcomes.get1 200 expectedGet1 true
      let fixedOk ← checkCompleteResponse "loop/reuse fixed POST" outcomes.postFixed
        201 expectedPostFixed true
      let chunkedOk ← checkCompleteResponse "loop/reuse chunked POST" outcomes.postChunked
        202 expectedPostChunked true
      let get2Ok ← checkCompleteResponse "loop/reuse GET 2" outcomes.get2 203 expectedGet2 true
      let closeOk ← checkCompleteResponse "loop/reuse close GET" outcomes.close
        207 expectedClose false
      let followOk ← checkFollowEnded
        "loop/reuse: the Connection: close request closes instead of serving a follow-up"
        outcomes.closedFollow
      let bodylessSeen ← bodylessLog.get
      let expectedBodyless :=
        #[s!"{loopGet1Target}:end", s!"{loopGet2Target}:end"]
      let bodylessOk ← checkThat
        "loop/reuse: each bodyless GET handler's first reader pull is the end"
        s!"observed {reprStr bodylessSeen}"
        (bodylessSeen == expectedBodyless)
      let fixedSeen? ← postFixedSeen.get
      let fixedBodyOk ←
        match fixedSeen? with
        | some bytes => do
            checkEqBytes
              "loop/reuse: the fixed POST handler observes its exact request body bytes"
              loopFixedRequestBytes bytes
        | none => do
            reportFailure
              "loop/reuse: the fixed POST handler observes its exact request body bytes"
              "the handler never recorded the fixed POST body"
            pure false
      let chunkedSeen? ← postChunkedSeen.get
      let chunkedBodyOk ←
        match chunkedSeen? with
        | some bytes => do
            checkEqBytes
              "loop/reuse: the chunked POST handler observes its exact decoded request bytes"
              expectedChunkedRequest bytes
        | none => do
            reportFailure
              "loop/reuse: the chunked POST handler observes its exact decoded request bytes"
              "the handler never recorded the chunked POST body"
            pure false
      let postErrorSeen? ← postError.get
      let postErrorOk ←
        match postErrorSeen? with
        | none => do
            IO.println "PASS loop/reuse: no request body reader reported an error"
            pure true
        | some detail => do
            reportFailure "loop/reuse: no request body reader reported an error" detail
            pure false
      pure (routeOk && teardownOk && failuresOk && get1Ok && fixedOk && chunkedOk && get2Ok &&
        closeOk && followOk && bodylessOk && fixedBodyOk && chunkedBodyOk && postErrorOk)

/-! ## 2. Refusal paths and same-run valid control -/

def refusalHeadCap : Nat := 512
def refusalLimits : HttpServerLeanin.RequestLimits :=
  { maxHeadBytes := refusalHeadCap, maxHeaderFields := 4, maxBodyBytes := some 4 }

def refusalHeadOverTarget : String := "/h1-loop/refuse/head-over"
def refusalDuplicateTarget : String := "/h1-loop/refuse/duplicate-cl"
def refusalBodyOverTarget : String := "/h1-loop/refuse/body-over"
def refusalTrailerOverTarget : String := "/h1-loop/refuse/trailer-over"
def refusalControlTarget : String := "/h1-loop/refuse/control"

def refusalControlBody : ByteArray := "H1SharedLoop-refusal-control-body".toUTF8
def refusalControlSource : BodySource := finiteSource refusalControlBody

def refusalHeadOverRequest : ByteArray :=
  paddedRequest refusalHeadOverTarget (refusalHeadCap + 1)

def refusalDuplicateRequest : ByteArray :=
  h1Request refusalDuplicateTarget "Content-Length: 0\r\nContent-Length: 1\r\n"

def refusalBodyOverRequest : ByteArray :=
  fixedRequest refusalBodyOverTarget (String.ofList (List.replicate 5 'a')).toUTF8

def refusalTrailerRequest : ByteArray :=
  trailerRequest refusalTrailerOverTarget
    ["X-T1: a", "X-T2: b", "X-T3: c", "X-T4: d", "X-T5: e"]

def refusalControlRequest : ByteArray := h1CloseRequest refusalControlTarget
def refusalFollowRequest : ByteArray := h1Request "/h1-loop/refuse/follow-up" ""

structure RefusalPair where
  response : ReadOutcome
  follow : FollowUpOutcome

structure RefusalOutcomes where
  headOver : RefusalPair
  duplicate : RefusalPair
  bodyOver : RefusalPair
  trailerOver : RefusalPair
  controlWire : ByteArray

def refusalClient (port : Nat) : LeanIn.Task.EAsync IO.Error RefusalOutcomes := do
  let headOver ← withClient port fun client => do
    let response ← sendThenRead client refusalHeadOverRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let duplicate ← withClient port fun client => do
    let response ← sendThenRead client refusalDuplicateRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let bodyOver ← withClient port fun client => do
    let response ← sendThenRead client refusalBodyOverRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let trailerOver ← withClient port fun client => do
    let response ← sendThenRead client refusalTrailerRequest
    let follow ← readCloseFollowUp client refusalFollowRequest
    pure ({ response := response, follow := follow } : RefusalPair)
  let controlWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client refusalControlRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  pure { headOver, duplicate, bodyOver, trailerOver, controlWire }

def checkRefusalPair (label : String) (expectedStatus : Nat)
    (pair : RefusalPair) : IO Bool := do
  let responseOk ←
    match pair.response with
    | .complete parsed => do
        let statusOk ← checkEq
          s!"{label}: the refusal status is {expectedStatus}" expectedStatus parsed.statusCode
        let bodyOk ← checkEqBytes
          s!"{label}: the refusal carries no body" ByteArray.empty parsed.body
        let closeOk ← checkOneCloseField
          s!"{label}: the refusal carries exactly one Connection: close" parsed.headers
        pure (statusOk && bodyOk && closeOk)
    | .closed received detail => do
        reportFailure s!"{label}: the refusal status is {expectedStatus}"
          s!"no response arrived ({received} bytes): {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{label}: the refusal status is {expectedStatus}" detail
        pure false
  let followOk ←
    match pair.follow with
    | .ended _ => do
        IO.println s!"PASS {label}: the refusal ends instead of serving a follow-up"
        pure true
    | .answered response => do
        reportFailure s!"{label}: the refusal ends instead of serving a follow-up"
          s!"the follow-up was served a response with status {response.statusCode}"
        pure false
    | .malformed detail => do
        reportFailure s!"{label}: the refusal ends instead of serving a follow-up"
          s!"the follow-up produced bytes that are not a complete response: {detail}"
        pure false
    | .failed detail => do
        reportFailure s!"{label}: the refusal ends instead of serving a follow-up"
          s!"the follow-up failed with an unexpected transport error: {detail}"
        pure false
  pure (responseOk && followOk)

def runRefusals : IO Bool := do
  let expectedControlBody ← drainSource refusalControlSource
  let seen ← IO.mkRef (#[] : Array String)
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      monadLift (seen.modify (fun targets => targets.push request.head.target) : IO Unit)
      if request.head.target == refusalControlTarget then
        pure { status := { code := 200 }, body := some refusalControlSource }
      else
        pure { status := { code := 500 } }
  let run ← withServedRoute 5 handler refusalClient (requestLimits := refusalLimits)
  let routeOk ← checkRouteOk "refusals: the route returns .ok ()" run.route
  let teardownOk ← checkCarrierTeardown
    "refusals: the carrier at executor index 1 stops and joins after the route returns"
    run.carrierTeardown
  let failuresOk ← checkNoFailures
    "refusals: no refusal produced a contained connection failure" run.failures
  match run.client with
  | .error error => do
      reportFailure "refusals: the five refusal-path connections complete"
        s!"the client failed: {error}"
      pure false
  | .ok outcomes => do
      let headOk ← checkRefusalPair "refusals: over-cap head" 431 outcomes.headOver
      let duplicateOk ← checkRefusalPair
        "refusals: duplicate Content-Length head" 400 outcomes.duplicate
      let bodyOk ← checkRefusalPair
        "refusals: fixed body over maxBodyBytes" 413 outcomes.bodyOver
      let trailerOk ← checkRefusalPair
        "refusals: chunked trailer over the field cap" 431 outcomes.trailerOver
      let controlPresent ← checkThat
        "refusals: the same-run valid control carries response wire bytes"
        "no response bytes arrived"
        (outcomes.controlWire.size > 0)
      let controlOk ←
        match parseWireResponse .get outcomes.controlWire with
        | .error detail => do
            reportFailure "refusals: the same-run valid control parses to its exact 200" detail
            pure false
        | .ok parsed => do
            let statusOk ← checkEq
              "refusals: the same-run valid control status is the handler result's 200"
              200 parsed.statusCode
            let bodyOk ← checkEqBytes
              "refusals: the same-run valid control body is the source's bytes"
              expectedControlBody parsed.body
            let lengthOk ← checkOneContentLengthValue "refusals: the control response"
              expectedControlBody.size parsed.headers
            let closeOk ← checkOneCloseField
              "refusals: the control response carries exactly one Connection: close"
              parsed.headers
            pure (statusOk && bodyOk && lengthOk && closeOk)
      let seenTargets ← seen.get
      let registerOk ← checkThat
        "refusals: only the valid control reaches the handler"
        s!"handler invocations were {reprStr seenTargets}"
        (seenTargets == #[refusalControlTarget])
      pure (routeOk && teardownOk && failuresOk && headOk && duplicateOk && bodyOk &&
        trailerOk && controlPresent && controlOk && registerOk)

/-! ## 3. Failure containment and callback error -/

def containThrowTarget : String := "/h1-loop/contain/throw"
def containControlTarget : String := "/h1-loop/contain/control"
def containCallbackTarget : String := "/h1-loop/contain/callback"

def containControlBody : ByteArray := "H1SharedLoop-containment-control-body".toUTF8
def containControlSource : BodySource := finiteSource containControlBody

def containHandlerError : IO.Error := IO.userError "H1SharedLoop-handler-failure"
def containCallbackError : IO.Error := IO.userError "H1SharedLoop-onBodyFailure-failure"

def containThrowRequest : ByteArray := h1CloseRequest containThrowTarget
def containControlRequest : ByteArray := h1CloseRequest containControlTarget
def containCallbackRequest : ByteArray := h1CloseRequest containCallbackTarget

def containmentClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let throwWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client containThrowRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  let controlWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client containControlRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  pure (throwWire, controlWire)

def runContainment : IO Bool := do
  let expectedControlBody ← drainSource containControlSource
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      if request.head.target == containThrowTarget ||
          request.head.target == containCallbackTarget then
        throw containHandlerError
      else if request.head.target == containControlTarget then
        pure { status := { code := 200 }, body := some containControlSource }
      else
        pure { status := { code := 404 } }
  let runA ← withServedRoute 2 handler containmentClient
  let routeOk ← checkRouteOk
    "containment: the count-bounded route returns .ok () after a contained failure" runA.route
  let teardownOk ← checkCarrierTeardown
    "containment: the carrier at executor index 1 stops and joins after the route returns"
    runA.carrierTeardown
  let failuresOk ← checkOneFailure
    "containment: onBodyFailure receives the exact thrown handler error once"
    containHandlerError runA.failures
  let (clientOkA, throwAbsent, controlPresent, controlOk) ←
    match runA.client with
    | .error error => do
        reportFailure "containment: the throwing and control connections complete"
          s!"the client failed: {error}"
        pure (false, false, false, false)
    | .ok (throwWire, controlWire) => do
        let throwAbsent ← checkEqBytes
          "containment: the throwing connection closes with zero response bytes"
          ByteArray.empty throwWire
        let controlPresent ← checkThat
          "containment: the same-run 200 control carries response wire bytes"
          "no response bytes arrived"
          (controlWire.size > 0)
        let controlOk ←
          match parseWireResponse .get controlWire with
          | .error detail => do
              reportFailure "containment: the same-run 200 control parses to its exact response"
                detail
              pure false
          | .ok parsed => do
              let statusOk ← checkEq
                "containment: the control status is the handler result's 200"
                200 parsed.statusCode
              let bodyOk ← checkEqBytes
                "containment: the control body is the source's bytes"
                expectedControlBody parsed.body
              let lengthOk ← checkOneContentLengthValue "containment: the control response"
                expectedControlBody.size parsed.headers
              pure (statusOk && bodyOk && lengthOk)
        pure (true, throwAbsent, controlPresent, controlOk)
  let callbackHandler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      if request.head.target == containCallbackTarget then
        throw containHandlerError
      else
        pure { status := { code := 404 } }
  let onFailureB : IO.Error → IO Unit := fun _ => throw containCallbackError
  let runB ← withServedRoute 1 callbackHandler (fun port => withClient port fun client => do
      let _ ← (LeanIn.Net.Tcp.send client containCallbackRequest :
        LeanIn.Task.EAsync IO.Error Unit)
      readToEnd client) (onBodyFailure? := some onFailureB)
  let callbackRouteOk ←
    match runB.route with
    | .error error =>
        if sameError containCallbackError error = true then do
          IO.println "PASS containment: a throwing onBodyFailure becomes the route's exact error"
          pure true
        else do
          reportFailure "containment: a throwing onBodyFailure becomes the route's exact error"
            s!"expected {errorTag containCallbackError}, got {errorTag error}"
          pure false
    | .ok () => do
        reportFailure "containment: a throwing onBodyFailure becomes the route's exact error"
          "the route returned .ok () instead of the callback's error"
        pure false
  let callbackClientOk ←
    match runB.client with
    | .ok wire => do
        let wireOk ← checkEqBytes
          "containment: the callback-error connection closes with zero response bytes"
          ByteArray.empty wire
        pure wireOk
    | .error error => do
        reportFailure "containment: the callback-error connection closes with zero response bytes"
          s!"the client failed: {error}"
        pure false
  let callbackTeardownOk ← checkCarrierTeardown
    "containment: the carrier at executor index 1 stops and joins after the callback-error route"
    runB.carrierTeardown
  pure (routeOk && teardownOk && failuresOk && clientOkA && throwAbsent && controlPresent &&
    controlOk && callbackRouteOk && callbackClientOk && callbackTeardownOk)

/-! ## 4. Worker-0 handler entry lane -/

def laneOneTarget : String := "/h1-loop/lane/one"
def laneTwoTarget : String := "/h1-loop/lane/two"

def laneOneBody : ByteArray := "H1SharedLoop-lane-one-body".toUTF8
def laneTwoBody : ByteArray := "H1SharedLoop-lane-two-body".toUTF8

def laneOneRequest : ByteArray := h1Request laneOneTarget ""
def laneTwoRequest : ByteArray := h1CloseRequest laneTwoTarget

def laneClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ReadOutcome × ReadOutcome) :=
  withClient port fun client => do
    let first ← sendThenRead client laneOneRequest
    let second ← sendThenRead client laneTwoRequest
    pure (first, second)

def runLane : IO Bool := do
  let laneOneSource := finiteSource laneOneBody
  let laneTwoSource := finiteSource laneTwoBody
  let expectedOne ← drainSource laneOneSource
  let expectedTwo ← drainSource laneTwoSource
  let tidsRef ← IO.mkRef (#[] : Array (String × Nat))
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request => do
      let entryTid ← monadLift (show BaseIO UInt64 from IO.getTID)
      monadLift (tidsRef.modify
        (fun entries => entries.push (request.head.target, entryTid.toNat)) : IO Unit)
      if request.head.target == laneOneTarget then
        pure { status := { code := 200 }, body := some laneOneSource }
      else if request.head.target == laneTwoTarget then
        pure { status := { code := 201 }, body := some laneTwoSource }
      else
        pure { status := { code := 404 } }
  let run ← withServedRoute 1 handler laneClient
  let routeOk ← checkRouteOk "lane: the route returns .ok ()" run.route
  let teardownOk ← checkCarrierTeardown
    "lane: the carrier at executor index 1 stops and joins after the route returns"
    run.carrierTeardown
  let failuresOk ← checkNoFailures "lane: no connection body failed" run.failures
  match run.client with
  | .error error => do
      reportFailure "lane: the two keep-alive requests complete on the served route"
        s!"the client failed: {error}"
      pure false
  | .ok (first, second) => do
      let firstOk ← checkCompleteResponse "lane: first response" first 200 expectedOne true
      let secondOk ← checkCompleteResponse "lane: second response" second 201 expectedTwo false
      let entries ← tidsRef.get
      let countOk ← checkEq "lane: the handler entered twice" 2 entries.size
      let targets := entries.toList.map Prod.fst
      let targetsOk ← checkThat
        "lane: the handler entered for both requests in order"
        s!"observed targets {reprStr targets}"
        (targets == [laneOneTarget, laneTwoTarget])
      let tids := entries.toList.map Prod.snd
      let matchOk ← checkThat
        "lane: every handler entry TID is the caller's worker-0 TID"
        s!"caller TID {run.callerTid}, handler entry TIDs {reprStr tids}"
        (tids.all fun tid => tid == run.callerTid)
      pure (routeOk && teardownOk && failuresOk && firstOk && secondOk && countOk &&
        targetsOk && matchOk)

/-! ## 5. Exactly one final response -/

def finalInfoTarget : String := "/h1-loop/final/informational"
def finalNormalTarget : String := "/h1-loop/final/normal"

def finalNormalBody : ByteArray := "H1SharedLoop-final-normal-body".toUTF8
def finalNormalSource : BodySource := finiteSource finalNormalBody

def finalInfoRequest : ByteArray := h1CloseRequest finalInfoTarget
def finalNormalRequest : ByteArray := h1CloseRequest finalNormalTarget

def finalInformationalError : IO.Error :=
  .userError
    "the response status 101 is informational; this route writes one final response"

def finalClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let infoWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client finalInfoRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  let normalWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client finalNormalRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  pure (infoWire, normalWire)

def runFinalResponse : IO Bool := do
  let expectedNormalBody ← drainSource finalNormalSource
  let handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      if request.head.target == finalInfoTarget then
        pure { status := { code := 101 } }
      else if request.head.target == finalNormalTarget then
        pure { status := { code := 200 }, body := some finalNormalSource }
      else
        pure { status := { code := 404 } }
  let run ← withServedRoute 2 handler finalClient
  let routeOk ← checkRouteOk
    "final response: the route returns .ok () after the informational refusal" run.route
  let teardownOk ← checkCarrierTeardown
    "final response: the carrier at executor index 1 stops and joins after the route returns"
    run.carrierTeardown
  let failureOk ← checkOneFailure
    "final response: the informational refusal is the one contained failure"
    finalInformationalError run.failures
  match run.client with
  | .error error => do
      reportFailure "final response: both connections complete on the served route"
        s!"the client failed: {error}"
      pure false
  | .ok (infoWire, normalWire) => do
      let infoOk ← checkEqBytes
        "final response: the informational response commits no response head or bytes"
        ByteArray.empty infoWire
      let normalPresent ← checkThat
        "final response: the same-run normal response carries response wire bytes"
        "no response bytes arrived"
        (normalWire.size > 0)
      let normalOk ←
        match parseWireResponse .get normalWire with
        | .error detail => do
            reportFailure
              "final response: the normal response parses as exactly one complete framed response"
              detail
            pure false
        | .ok parsed => do
            let statusOk ← checkEq
              "final response: the normal status is the handler result's 200"
              200 parsed.statusCode
            let bodyOk ← checkEqBytes
              "final response: the normal body is the source's bytes"
              expectedNormalBody parsed.body
            let lengthOk ← checkOneContentLengthValue "final response: the normal response"
              expectedNormalBody.size parsed.headers
            let closeOk ← checkOneCloseField
              "final response: the normal response carries exactly one Connection: close"
              parsed.headers
            pure (statusOk && bodyOk && lengthOk && closeOk)
      pure (routeOk && teardownOk && failureOk && infoOk && normalPresent && normalOk)

/-! ## Late raw failure arbitration -/

structure LateRawRun (α : Type) where
  route : Except IO.Error Unit
  client : Except IO.Error α
  failures : Array IO.Error

/-- Serve through the public `serveH1SinglePinnedBuffered` route on a one-worker executor with no carrier threads
started, so the caller's `withCarrierLoop` thread drives worker 0 and queued route items fire on
that driver. The client runs on a separate executor and loop. -/
def withLateRawRoute {α : Type} (connections : Nat)
    (handler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256))
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (LateRawRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let failuresRef ← IO.mkRef (#[] : Array IO.Error)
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
    let route : Except IO.Error Unit ← try
        HttpServerLeanin.serveH1SinglePinnedBuffered context (LeanIn.Runtime.loopback 0) (some connections)
          (fun address _ => Announce.publish announce address) handler {}
          (fun error => failuresRef.modify fun failures => failures.push error)
      catch error => pure (.error error)
    match route with
    | .error error => Announce.fail announce error
    | .ok () => pure ()
    let clientOutcome : Except IO.Error α ← match ← IO.wait clientTask with
      | .ok value => pure (.ok value)
      | .error error => pure (.error error)
    executor.stop
    let failures ← failuresRef.get
    pure { route := route, client := clientOutcome, failures := failures }

def latePendingTarget : String := "/h1-loop/late/pending"
def lateControlTarget : String := "/h1-loop/late/control"
def lateDirectTarget : String := "/h1-loop/late/direct"
def lateScheduledTarget : String := "/h1-loop/late/scheduled"

def latePendingError : IO.Error :=
  IO.userError "H1SharedLoop-pending-raw-failure"

def lateDirectError : IO.Error :=
  IO.userError "H1SharedLoop-late-direct-raw-failure"

def lateScheduledError : IO.Error :=
  IO.userError "H1SharedLoop-late-scheduled-raw-failure"

def lateResponse : Http.Server.Response :=
  { status := { code := 200 }, body := none }

def lateControlBody : ByteArray := "H1SharedLoop-late-control-body".toUTF8
def lateControlSource : BodySource := finiteSource lateControlBody

def latePendingRequest : ByteArray := h1CloseRequest latePendingTarget
def lateControlRequest : ByteArray := h1CloseRequest lateControlTarget
def lateDirectRequest : ByteArray := h1CloseRequest lateDirectTarget
def lateScheduledRequest : ByteArray := h1CloseRequest lateScheduledTarget

def latePendingStep : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
  ⟨fun _ (ctx : LeanIn.Task.Ctx) => do
    ctx.resume (LeanIn.Task.Item.ofAction (throw latePendingError))⟩

def lateDirectStep : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
  ⟨fun k (ctx : LeanIn.Task.Ctx) => do
    k (.ok lateResponse) ctx
    throw lateDirectError⟩

def lateScheduledStep : LeanIn.Task.EAsync IO.Error Http.Server.Response :=
  ⟨fun k (ctx : LeanIn.Task.Ctx) => do
    k (.ok lateResponse) ctx
    ctx.resume (LeanIn.Task.Item.ofAction (throw lateScheduledError))⟩

def latePendingClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let failingWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client latePendingRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  let controlWire ← withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client lateControlRequest :
      LeanIn.Task.EAsync IO.Error Unit)
    readToEnd client
  pure (failingWire, controlWire)

def sendOnlyClient (request : ByteArray) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Unit :=
  withClient port fun client => do
    let _ ← (LeanIn.Net.Tcp.send client request : LeanIn.Task.EAsync IO.Error Unit)
    pure ()

def runLateRawFailure : IO Bool := do
  let expectedControlBody ← drainSource lateControlSource
  let pendingHandler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context request =>
      if request.head.target == latePendingTarget then
        latePendingStep
      else if request.head.target == lateControlTarget then
        pure { status := { code := 200 }, body := some lateControlSource }
      else
        pure { status := { code := 404 } }
  let runPending ← withLateRawRoute 2 pendingHandler latePendingClient
  let pendingRouteOk ← checkRouteOk
    "late raw failure: a pending raw item throw is contained and the route returns .ok ()"
    runPending.route
  let pendingFailuresOk ← checkOneFailure
    "late raw failure: onBodyFailure records the exact pending raw error once"
    latePendingError runPending.failures
  let (pendingClientOk, pendingFailingAbsent, pendingControlPresent, pendingControlOk) ←
    match runPending.client with
    | .error error => do
        reportFailure
          "late raw failure: the pending-failure connection and control request complete"
          s!"the client failed: {error}"
        pure (false, false, false, false)
    | .ok (failingWire, controlWire) => do
        let failingAbsent ← checkEqBytes
          "late raw failure: the pending-failure connection reads zero response bytes"
          ByteArray.empty failingWire
        let controlPresent ← checkThat
          "late raw failure: the same-run control carries response wire bytes"
          "no response bytes arrived"
          (controlWire.size > 0)
        let controlOk ←
          match parseWireResponse .get controlWire with
          | .error detail => do
              reportFailure "late raw failure: the same-run control parses to its 200" detail
              pure false
          | .ok parsed => do
              let statusOk ← checkEq
                "late raw failure: the control status is the handler result's 200"
                200 parsed.statusCode
              let bodyOk ← checkEqBytes
                "late raw failure: the control body is the source's bytes"
                expectedControlBody parsed.body
              let lengthOk ← checkOneContentLengthValue "late raw failure: the control response"
                expectedControlBody.size parsed.headers
              let closeOk ← checkOneCloseField
                "late raw failure: the control response carries exactly one Connection: close"
                parsed.headers
              pure (statusOk && bodyOk && lengthOk && closeOk)
        pure (true, failingAbsent, controlPresent, controlOk)
  let directHandler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context _request => lateDirectStep
  let runDirect ← withLateRawRoute 1 directHandler (fun port => sendOnlyClient lateDirectRequest port)
  let directRouteOk ← checkThat
    "late raw failure: a synchronous raw throw after settlement is the route's exact error"
    (match runDirect.route with
     | .ok () => "the route returned .ok ()"
     | .error error => s!"the route returned {errorTag error}")
    (match runDirect.route with
     | .error error => sameError lateDirectError error
     | .ok () => false)
  let directFailuresOk ← checkNoFailures
    "late raw failure: the synchronous late raw throw reaches no onBodyFailure" runDirect.failures
  let scheduledHandler : HttpServerLeanin.BufferedHandler (HttpServerLeanin.ServerContext 256) :=
    fun _context _request => lateScheduledStep
  let runScheduled ← withLateRawRoute 1 scheduledHandler
    (fun port => sendOnlyClient lateScheduledRequest port)
  let scheduledRouteOk ← checkThat
    "late raw failure: a scheduled wrapped-item raw throw after settlement is the route's exact error"
    (match runScheduled.route with
     | .ok () => "the route returned .ok ()"
     | .error error => s!"the route returned {errorTag error}")
    (match runScheduled.route with
     | .error error => sameError lateScheduledError error
     | .ok () => false)
  let scheduledFailuresOk ← checkNoFailures
    "late raw failure: the scheduled late raw throw reaches no onBodyFailure"
    runScheduled.failures
  pure (pendingRouteOk && pendingFailuresOk && pendingClientOk && pendingFailingAbsent &&
    pendingControlPresent && pendingControlOk && directRouteOk && directFailuresOk &&
    scheduledRouteOk && scheduledFailuresOk)

/-! ## Entry -/

def runSafe (label : String) (action : IO Bool) : IO Bool := do
  try
    action
  catch error =>
    reportFailure label s!"the scenario raised {errorTag (error : IO.Error)}"
    pure false

def main : IO UInt32 := do
  let mut ok := true
  ok := (← runSafe "loop/reuse" runLoopReuse) && ok
  ok := (← runSafe "refusals" runRefusals) && ok
  ok := (← runSafe "containment" runContainment) && ok
  ok := (← runSafe "lane" runLane) && ok
  ok := (← runSafe "final response" runFinalResponse) && ok
  ok := (← runSafe "late raw failure" runLateRawFailure) && ok
  LeanIn.Runtime.Io.stop
  if ok then do
    IO.println "H1 shared loop contract: all assertions passed"
    pure 0
  else do
    IO.println "H1 shared loop contract: at least one assertion failed"
    pure 1

end H1SharedLoopContract

def main : IO UInt32 := H1SharedLoopContract.main
