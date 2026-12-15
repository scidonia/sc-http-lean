/-
  C2: one handler interface serves a connection inline by default, with the serving lane's
  identity observable on every dispatched request across a keep-alive session.

  Actor: a package consumer that serves keep-alive requests over loopback connections through
  `HttpServerLeanin.serveDispatched` with `DispatchSelection.inline`, through a `DispatchHandler`
  that records `DispatchRequest.lane?` per request, and — in the same run — drives the identical
  scripted exchange through `HttpServerLeanin.serve` with a `PinnedHandler` answering the same
  responses.

  Boundary: the dispatched route's inline serving path and the serving-lane identity the route
  delivers on `DispatchRequest.lane?`, observed at the handler and through the client-parsed
  responses. LeanIn internals are not observed; the check asserts through the handler recording
  and the wire only. Every observation is of a real TCP exchange on `127.0.0.1`; no internal
  adapter call, external network, peer process, or fixture file is used. The handler recordings
  cross from `Pinned` to `IO` through `Pinned.awaitShared (Shared.ofEAsync (EAsync.ofAsync
  (Async.ofIO …)))` into check-owned `IO.Ref`s.

  Given: each scenario builds its own executor, carrier group, and handler recordings. The first
  scenario's handler records `lane?` per request target and answers a scripted status and
  finite in-memory body for that target; the second drives the identical scripted requests
  through `serve` with a `PinnedHandler` answering the same responses; the third pulls the live
  request body cursor through `.end` and answers from those bytes; the fourth runs on two
  carriers and drives four sequential keep-alive connections. The client sends each request only
  after the previous response has been parsed to its framed end, and closes every connection it
  opens before the route returns.

  When: one connection carries two sequential bodyless `GET` requests without `Connection:
  close`; the same two requests run through `serve` on its own executor and address; one
  connection carries a fixed-length `POST` whose handler pulls the live body cursor; and four
  sequential connections on two carriers each carry two bodyless `GET` requests.

  Then:
    1. The two recorded `lane?` values of the keep-alive connection are both `some` and equal,
       both client-parsed responses carry the scripted status and body bytes for their targets,
       and the second response arrives after the second request was written on that same socket.
    2. The client-observed response sequence of `serve` (status, body bytes, and whether the
       response carries `Connection: close`) equals the dispatched route's for the identical
       scripted requests, and neither route's reuse responses carry `Connection: close`.
    3. The posted payload's response status is the echo handler's status and its parsed body is
       exactly the request payload the client sent, so the handler pulled the live cursor to
       `.end` and answered from those bytes.
    4. On `p = 2`, each of the four connections records `some` and pairwise equal identities
       across its own two requests; the identities observed across distinct connections are
       printed and their distinctness is not asserted.

  Why: C2 pins that the dispatched route's inline default delivers the serving lane's identity
  on every request of one keep-alive session, reuses the live request-body pipeline, and serves
  the same visible response sequence as `serve`.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-c2-dispatch-inline-contract &&
      timeout --kill-after=1s 40s lake exe http-server-leanin-c2-dispatch-inline-contract
-/
import Http.H1
import Http.Server
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Dispatch
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import Std.Sync.Mutex

open Http
open Http.Server
open HttpServerLeanin
open HttpServerLeanin.Dispatch

namespace C2DispatchInlineContract

/-! ## Reporting -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def reportPass (label : String) : IO Unit :=
  IO.println s!"PASS {label}"

/-- A readable rendering of body bytes for failure messages. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

/-! ## In-memory bodies and the pinned crossing -/

/-- A finite, in-memory body source: its reader yields the one piece and then reports the end.
Each `openReader` starts a fresh cursor, so opening the source does not consume the response. -/
def onePieceReader (bytes : ByteArray) : IO BodyReader := do
  let consumed ← IO.mkRef false
  pure { next := do
    let already ← consumed.modifyGet fun done => (done, true)
    if already || bytes.isEmpty then pure .end
    else pure (.piece bytes) }

/-- A finite body source that knows its exact byte count. -/
def finiteSource (bytes : ByteArray) : BodySource :=
  { length := some bytes.size, openReader := onePieceReader bytes }

/-- Run one plain `IO` action from a pinned step and resume the pinned computation on the
connection's carrier with its result. -/
def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

/-- Pull the live dispatched request body cursor through its end, returning exactly the bytes
the cursor yielded. A cursor that reports an error fails the handler rather than yielding a
partial body. -/
partial def drainLive (next : LeanIn.Runtime.Pinned Http.BodyRead) (acc : ByteArray) :
    LeanIn.Runtime.Pinned ByteArray := do
  match ← next with
  | .piece piece => drainLive next (acc ++ piece)
  | .end => pure acc
  | .error detail =>
      throw (.userError s!"the live dispatched request body reported the error {detail}")

/-! ## Scripted targets and responses -/

def firstTarget : String := "/c2/inline/first"
def secondTarget : String := "/c2/inline/second"
def echoTarget : String := "/c2/inline/echo"
def echoPayload : ByteArray := "C2-live-body-payload-0123456789".toUTF8

def scriptedStatus (target : String) : Nat :=
  if target == firstTarget then 201
  else if target == secondTarget then 202
  else 200

def responseBody (target : String) : ByteArray :=
  ("C2-response-body:" ++ target).toUTF8

def scriptedResponse (target : String) : Http.Server.Response :=
  let body := responseBody target
  { status := { code := scriptedStatus target }, headers := #[], body := some (finiteSource body) }

def multiTarget (connection : Nat) (leg : String) : String :=
  s!"/c2/multi/{connection}/{leg}"

/-! ## Handler recordings and handlers -/

/-- One handler recording: the request target and the `lane?` the dispatched route delivered. -/
structure Recording where
  target : String
  lane? : Option Nat

def recordingLane? (recordings : List Recording) (target : String) : Option (Option Nat) :=
  recordings.findSome? fun record =>
    if record.target == target then some record.lane? else none

def describeLane? : Option Nat → String
  | none => "none"
  | some id => s!"some {id}"

def describeRecordings (recordings : List Recording) : String :=
  if recordings.isEmpty then "no handler recordings"
  else String.intercalate "; " (recordings.map fun record =>
    s!"{record.target} -> {describeLane? record.lane?}")

def describeRecordedLane (recordings : List Recording) (target : String) : String :=
  match recordingLane? recordings target with
  | none => "no recording"
  | some lane? => describeLane? lane?

/-- The dispatched inline handler: records the target and `lane?` of every delivered request and
answers the scripted response for the target. -/
def recordingHandler (recordings : IO.Ref (List Recording)) : DispatchHandler Unit :=
  fun _context request => do
    let record : Recording := { target := request.head.target, lane? := request.lane? }
    pinnedIO (recordings.modify fun entries => entries ++ [record])
    pure (scriptedResponse request.head.target)

/-- The same-run `serve` control handler: answers the same scripted response for each target. -/
def controlHandler : PinnedHandler Unit :=
  fun _context request => pure (scriptedResponse request.head.target)

/-- The live-body inline handler: pulls the `DispatchBody.live` cursor to `.end` and answers
from exactly those bytes. A buffered body would mean the inline path did not hand over the live
cursor, so the handler refuses it. -/
def echoHandler : DispatchHandler Unit :=
  fun _context request => do
    let body ← match request.body with
      | .live next => drainLive next ByteArray.empty
      | .buffered _ =>
          throw (.userError "the inline dispatch delivered a buffered body instead of the live cursor")
    pure { status := { code := 200 }, headers := #[], body := some (finiteSource body) }

/-! ## Wire responses and the loopback client -/

structure ParsedResponse where
  statusCode : Nat
  headers : Array Header
  body : ByteArray

/-- Send one request and read exactly one framed response from an open connection, stopping at
its decoder-reported end so the next request is never written over a half-parsed response. -/
partial def readResponseLoop (client : LeanIn.Net.Tcp.Client)
    (state : Http.Wire.DecoderState) (body : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  let incoming : Except IO.Error (Option ByteArray) ← try
      pure (.ok (← LeanIn.Net.Tcp.recv client 65536))
    catch error => pure (.error error)
  match incoming with
  | .error error =>
      pure (.error s!"the receive failed before a complete response: {error}")
  | .ok none =>
      pure (.error "the peer closed before a complete response arrived")
  | .ok (some bytes) =>
    match Http.Wire.Decoder.step {} state bytes with
    | .error error =>
        pure (.error s!"the served response does not parse: {repr error}")
    | .terminal _ =>
        pure (.error "the decoder reached a terminal state before a response completed")
    | .needMore next =>
        readResponseLoop client next body
    | .data chunk next =>
        let body := body ++ chunk
        match next.phase with
        | .complete =>
            match next.head? with
            | none => pure (.error "the served response did not deliver a parsed head")
            | some head =>
                pure (.ok
                  { statusCode := head.status.code
                    headers := head.headers
                    body := body })
        | _ =>
            readResponseLoop client next body

def sendThenRead (client : LeanIn.Net.Tcp.Client) (method : Http.Method)
    (requestBytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  LeanIn.Net.Tcp.send client requestBytes
  readResponseLoop client (Http.Wire.DecoderState.initialFor method) ByteArray.empty

def getRequest (target : String) : ByteArray :=
  ("GET " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").toUTF8

def postRequest (target : String) (payload : ByteArray) : ByteArray :=
  ("POST " ++ target ++ " HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: "
    ++ toString payload.size ++ "\r\n\r\n").toUTF8 ++ payload

def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect: {message}"
  | .dns message => s!"dns: {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io: {message}"

/-- Put a transport-channel client operation on this check's `IO.Error` channel. -/
def liftNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    LeanIn.Task.EAsync IO.Error α :=
  ⟨fun k ctx => action.step (fun result ctx' =>
    k (match result with
      | .ok value => .ok value
      | .error error => .error (.userError (netErrorText error))) ctx') ctx⟩

/-- Connect to the announced loopback port. -/
def connectPort (port : Nat) : LeanIn.Task.EAsync IO.Error LeanIn.Net.Tcp.Client := do
  liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))

/-- Close a client and turn a close failure into the check's error channel. -/
def closeClient (client : LeanIn.Net.Tcp.Client) : LeanIn.Task.EAsync IO.Error Unit := do
  LeanIn.Net.Tcp.close client

/-- One keep-alive exchange: two sequential requests on one client socket, each read to its
framed end before the next is written; the socket is owned and closed by the consumer. -/
def runKeepAliveClient (first second : String) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (List (Except String ParsedResponse)) := do
  let client ← connectPort port
  let result : Except IO.Error (List (Except String ParsedResponse)) ← try
      let firstResponse ← sendThenRead client .get (getRequest first)
      let secondResponse ← sendThenRead client .get (getRequest second)
      pure (.ok [firstResponse, secondResponse])
    catch error => pure (.error error)
  let closed : Except IO.Error Unit ← try
      closeClient client
      pure (.ok ())
    catch error => pure (.error error)
  match result with
  | .error error => throw error
  | .ok responses =>
      match closed with
      | .ok () => pure responses
      | .error error => throw error

/-- One POST exchange whose response is read to its framed end. -/
def runPostClient (target : String) (payload : ByteArray) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Except String ParsedResponse) := do
  let client ← connectPort port
  let result : Except IO.Error (Except String ParsedResponse) ← try
      let response ← sendThenRead client .post (postRequest target payload)
      pure (.ok response)
    catch error => pure (.error error)
  let closed : Except IO.Error Unit ← try
      closeClient client
      pure (.ok ())
    catch error => pure (.error error)
  match result with
  | .error error => throw error
  | .ok response =>
      match closed with
      | .error error => throw error
      | .ok () => pure response

/-- Four sequential keep-alive connections, two requests each, on one route. -/
def runMultiClient (port : Nat) :
    LeanIn.Task.EAsync IO.Error (List (List (Except String ParsedResponse))) := do
  let mut connections : List (List (Except String ParsedResponse)) := []
  for index in List.range 4 do
    let client ← connectPort port
    let result : Except IO.Error (List (Except String ParsedResponse)) ← try
        let first ← sendThenRead client .get (getRequest (multiTarget index "a"))
        let second ← sendThenRead client .get (getRequest (multiTarget index "b"))
        pure (.ok [first, second])
      catch error => pure (.error error)
    let closed : Except IO.Error Unit ← try
        closeClient client
        pure (.ok ())
      catch error => pure (.error error)
    match result with
    | .error error => throw error
    | .ok responses =>
        match closed with
        | .error error => throw error
        | .ok () => pure ()
        connections := connections ++ [responses]
  pure connections

/-! ## Observed response sequence -/

structure Observed where
  statusCode : Nat
  body : ByteArray
  carriesClose : Bool
  deriving BEq

def hasCloseField (headers : Array Header) : Bool :=
  headers.any fun header => header.nameEq "connection" && header.value == "close"

def sequenceObserved : List (Except String ParsedResponse) → Except String (List Observed)
  | [] => .ok []
  | .error detail :: _ => .error detail
  | .ok parsed :: rest =>
      match sequenceObserved rest with
      | .error detail => .error detail
      | .ok observed =>
          .ok ({ statusCode := parsed.statusCode
                 body := parsed.body
                 carriesClose := hasCloseField parsed.headers } :: observed)

def describeObserved (observed : Observed) : String :=
  s!"status {observed.statusCode}, body {describeBytes observed.body}, \
    carriesClose {observed.carriesClose}"

def describeSequence (observed : List Observed) : String :=
  String.intercalate "; " (observed.map describeObserved)

/-! ## Route startup and client driving -/

/-- The route's published address, or the outcome of the task that was starting it. -/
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

def Announce.earlyCompletionMessage : String :=
  "the route terminated before publishing its bound address"

def Announce.earlyCompletionError : IO.Error := .userError Announce.earlyCompletionMessage

def Announce.watch (announce : Announce)
    (server : _root_.Task (Except IO.Error Unit)) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait server with
      | .ok () =>
          Announce.fail announce
            Announce.earlyCompletionError
      | .error error => Announce.fail announce error)
    _root_.Task.Priority.dedicated
  pure ()

def Announce.wait (announce : Announce) : IO (Except IO.Error Std.Net.SocketAddress) :=
  announce.state.atomicallyOnce announce.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some outcome => return outcome
      | none =>
        return (Except.error (.userError "the route startup wait woke without a state")))

def portOfAddress (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

/-- Serve `handler` through `serveDispatched` with `.inline` on a fresh executor and drive
`client` on its own carrier loop and executor once the route announces its address. -/
def withDispatchedRoute {α : Type} (p connections : Nat)
    (handler : DispatchHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serveDispatched executor () p (LeanIn.Runtime.loopback 0)
          (DispatchSelection.inline handler) (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (.error error)
  | .ok address => do
    let port := portOfAddress address
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error => pure (.error error)
      clientExecutor.stop
      pure result
    match outcome with
    | .error error =>
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (.error error)
        else
          pure (.error
            (.userError "the dispatched route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (.ok value)
        | .error error => pure (.error error)

/-- Serve `handler` through `serve` on a fresh executor and drive `client` on its own carrier
loop and executor once the route announces its address. -/
def withServeRoute {α : Type} (p connections : Nat)
    (handler : PinnedHandler Unit)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        HttpServerLeanin.serve executor () p (LeanIn.Runtime.loopback 0) handler
          (count? := some connections)
          (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => pure (.error error)
  | .ok address => do
    let port := portOfAddress address
    let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error α ← try
          LeanIn.Runtime.runOn loop clientExecutor (client port)
        catch error => pure (.error error)
      clientExecutor.stop
      pure result
    match outcome with
    | .error error =>
        executor.stop
        let _ ← IO.wait server
        let finished ← IO.hasFinished server
        if finished then do
          LeanIn.Runtime.Io.stop
          pure (.error error)
        else
          pure (.error
            (.userError "the serve control route task had not finished after the client error"))
    | .ok value =>
        let served : Except IO.Error Unit ← match ← IO.wait server with
          | .ok () => pure (.ok ())
          | .error error => pure (.error error)
        LeanIn.Runtime.Io.stop
        match served with
        | .ok () => pure (.ok value)
        | .error error => pure (.error error)

/-! ## Assertion 1 — keep-alive identity through the inline interface -/

def label1 : String :=
  "C2.1 dispatched inline route keep-alive: two requests on one connection record some and equal lane? identities and answer the scripted status and body"

structure KeepAliveRun where
  observations : Except IO.Error (List (Except String ParsedResponse))
  recordings : List Recording

def runDispatchedKeepAlive : IO KeepAliveRun := do
  let recordings ← IO.mkRef ([] : List Recording)
  let result ← withDispatchedRoute 1 1 (recordingHandler recordings)
    (fun port => runKeepAliveClient firstTarget secondTarget port)
  let entries ← recordings.get
  pure { observations := result, recordings := entries }

def matchesScripted (target : String) (observed : Observed) : Bool :=
  observed.statusCode == scriptedStatus target
    && observed.body == responseBody target

/-- Check assertion 1 from a dispatched keep-alive run; returns the observed sequence for the
same-run `serve` comparison when the wire responses parsed. -/
def checkAssertion1 (run : KeepAliveRun) : IO (Bool × Option (List Observed)) := do
  match run.observations with
  | .error error => do
      reportFailure label1 s!"the dispatched route failed: {error}"
      pure (false, none)
  | .ok responses =>
      match sequenceObserved responses with
      | .error detail => do
          reportFailure label1 detail
          pure (false, none)
      | .ok observed =>
          match observed with
          | [first, second] =>
              let responsesOk := matchesScripted firstTarget first
                && matchesScripted secondTarget second
              let lane1? := recordingLane? run.recordings firstTarget
              let lane2? := recordingLane? run.recordings secondTarget
              let lanesOk :=
                match lane1?, lane2? with
                | some (some id1), some (some id2) => id1 == id2
                | _, _ => false
              let ok := responsesOk && lanesOk
              if ok then do
                reportPass label1
                pure (true, some observed)
              else do
                reportFailure label1
                  s!"recordings [{describeRecordings run.recordings}]; \
                    responses [{describeSequence observed}]"
                pure (false, some observed)
          | _ => do
              reportFailure label1
                s!"expected two parsed responses on the keep-alive connection, got {observed.length}"
              pure (false, some observed)

/-! ## Assertion 2 — same-run `serve` control -/

def label2 : String :=
  "C2.2 same-run serve control: the client-observed status, body bytes and connection persistence sequence equals the dispatched inline route's"

def checkAssertion2 (dispatched? : Option (List Observed)) : IO Bool := do
  let control ← withServeRoute 1 1 controlHandler
    (fun port => runKeepAliveClient firstTarget secondTarget port)
  match control with
  | .error error => do
      reportFailure label2 s!"the serve control route failed: {error}"
      pure false
  | .ok responses =>
      match sequenceObserved responses with
      | .error detail => do
          reportFailure label2 detail
          pure false
      | .ok controlObserved =>
          match dispatched? with
          | none => do
              reportFailure label2 "the dispatched route produced no parsed response sequence to compare"
              pure false
          | some dispatchedObserved =>
              let equal := dispatchedObserved == controlObserved
              let noClose := dispatchedObserved.all (fun observed => !observed.carriesClose)
                && controlObserved.all (fun observed => !observed.carriesClose)
              let ok := equal && noClose && controlObserved.length == 2
              if ok then do
                reportPass label2
                pure true
              else do
                reportFailure label2
                  s!"dispatched [{describeSequence dispatchedObserved}]; \
                    serve control [{describeSequence controlObserved}]"
                pure false

/-! ## Assertion 3 — live body through the inline interface -/

def label3 : String :=
  "C2.3 dispatched inline route live body: the handler pulls the DispatchBody.live cursor to .end and the client reads exactly the posted bytes back"

def checkAssertion3 : IO Bool := do
  let result ← withDispatchedRoute 1 1 echoHandler
    (fun port => runPostClient echoTarget echoPayload port)
  match result with
  | .error error => do
      reportFailure label3 s!"the dispatched route failed: {error}"
      pure false
  | .ok response =>
      match response with
      | .error detail => do
          reportFailure label3 detail
          pure false
      | .ok parsed =>
          let statusOk := parsed.statusCode == 200
          let bodyOk := parsed.body == echoPayload
          let ok := statusOk && bodyOk
          if ok then do
            reportPass label3
            pure true
          else do
            reportFailure label3
              s!"status {parsed.statusCode} (expected 200); \
                body {describeBytes parsed.body} (expected {describeBytes echoPayload})"
            pure false

/-! ## Assertion 4 — multi-connection stability on two carriers -/

def label4 : String :=
  "C2.4 dispatched inline route on two carriers: each of four sequential connections records some and pairwise equal lane? identities across its two requests"

def checkAssertion4 : IO Bool := do
  let recordings ← IO.mkRef ([] : List Recording)
  let result ← withDispatchedRoute 2 4 (recordingHandler recordings)
    (fun port => runMultiClient port)
  let entries ← recordings.get
  match result with
  | .error error => do
      reportFailure label4 s!"the dispatched route failed: {error}"
      pure false
  | .ok connections =>
      -- Bind each connection's responses and lane recordings to that connection's targets.
      let mut allResponsesOk := connections.length == 4
      let mut observedLines : List String := []
      let mut lanesOk := true
      let mut index := 0
      for responses in connections do
        let connection := index
        let responsesOkForConn : Bool :=
          match sequenceObserved responses with
          | .error _ => false
          | .ok observed =>
              match observed with
              | [first, second] =>
                  matchesScripted (multiTarget connection "a") first
                    && matchesScripted (multiTarget connection "b") second
              | _ => false
        allResponsesOk := allResponsesOk && responsesOkForConn
        let laneA? := recordingLane? entries (multiTarget connection "a")
        let laneB? := recordingLane? entries (multiTarget connection "b")
        let pairOk :=
          match laneA?, laneB? with
          | some (some idA), some (some idB) => idA == idB
          | _, _ => false
        lanesOk := lanesOk && pairOk
        observedLines := observedLines
          ++ [s!"connection {connection}: \
                {describeRecordedLane entries (multiTarget connection "a")} / \
                {describeRecordedLane entries (multiTarget connection "b")}"]
        index := index + 1
      IO.println s!"C2 multi-connection observed lane identities: \
        {String.intercalate "; " observedLines}"
      let ok := allResponsesOk && lanesOk
      if ok then do
        reportPass label4
        pure true
      else do
        reportFailure label4
          s!"recordings [{describeRecordings entries}]; observed [{String.intercalate "; " observedLines}]"
        pure false

end C2DispatchInlineContract

open C2DispatchInlineContract

def main : IO UInt32 := do
  let dispatched ← runDispatchedKeepAlive
  let (assertion1, dispatchedSequence?) ← checkAssertion1 dispatched
  let assertion2 ← checkAssertion2 dispatchedSequence?
  let assertion3 ← checkAssertion3
  let assertion4 ← checkAssertion4
  if assertion1 && assertion2 && assertion3 && assertion4 then do
    IO.println "C2 dispatch inline contract: all assertions passed"
    pure 0
  else do
    IO.println "C2 dispatch inline contract: at least one assertion failed"
    pure 1
