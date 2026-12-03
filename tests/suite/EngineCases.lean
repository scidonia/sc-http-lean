/-
  Engine and policy cases.

  The engine cases drive `Http.Engine.start` and `Http.Engine.step` with the tracked response
  bytes only; no socket, clock, or runtime is involved. They bind fixed, chunked-with-trailer,
  close-delimited, 204/304 and HEAD framing, a malformed response, a request-preflight refusal
  paired with a valid control, the abstract deadline and cancellation inputs, and a raw 302
  response. The policy cases call the pure retry, redirect, and reuse decisions directly.

  The Session cases exercise the in-memory public seam. Adapter-driven Session retry and
  redirect are not exercised here; pooled concrete-adapter integration is covered in `PoolCases`.
-/
import Http.Engine
import Http.Policy.Retry
import Http.Policy.Redirect
import Http.Policy.Reuse
import Http.Session
import TransportLeanin
import LeanIn.Sched.Executor
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import SuiteReport

open Http
open Http.Wire
open Http.Engine
open TransportLeanin
open SuiteReport

namespace SuiteEngine

/-- The tracked response bytes the engine and route cases share. -/
structure Fixtures where
  fixed : ByteArray
  chunked : ByteArray
  close : ByteArray
  nobody204 : ByteArray
  nobody304 : ByteArray
  head : ByteArray
  malformed : ByteArray
  redirect : ByteArray

def utf8 (text : String) : ByteArray := text.toUTF8

def defaultLimits : Limits := {}

def getRequest : Request :=
  { method := .get, url := { scheme := "http", host := "example.test", path := "/" } }

def headRequest : Request :=
  { method := .head, url := { scheme := "http", host := "example.test", path := "/" } }

def headersOf? (pairs : Array (String × String)) : Except HeaderError (Array Header) := do
  let headers ← pairs.toList.mapM fun (name, value) => Header.of? name value
  pure headers.toArray

def header? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

/-! ## Observing an action trace -/

def isBodyChunk : Action → Bool
  | .bodyChunk _ => true
  | _ => false

/-- The observable completion shape: one delivered head first, only body chunks in the middle,
then one trailer section and completion. A failure, a second head, a body chunk after
completion, or a missing completion has no shape. -/
structure Completion where
  head : ResponseHead
  body : ByteArray
  trailers : Array Header
deriving BEq

def completionOf? (actions : Array Action) : Option Completion :=
  match actions.toList with
  | .responseHead head :: rest =>
    match rest.reverse with
    | .complete :: .trailers fields :: reversedBody =>
      if reversedBody.all isBodyChunk then
        let pieces := reversedBody.map (fun action =>
          match action with
          | .bodyChunk bytes => bytes
          | _ => ByteArray.empty)
        some { head, body := concatBytes pieces.reverse.toArray, trailers := fields }
      else
        none
    | _ => none
  | _ => none

def describeAction : Action → String
  | .writeRequestHead bytes => s!"writeRequestHead {describeBytes bytes}"
  | .writeRequestBody bytes => s!"writeRequestBody {describeBytes bytes}"
  | .writeRequestBodySource declaredLength =>
      s!"writeRequestBodySource {reprStr declaredLength}"
  | .responseHead head => s!"responseHead {head.status.code} {describeHeaders head.headers}"
  | .bodyChunk bytes => s!"bodyChunk {describeBytes bytes}"
  | .trailers fields => s!"trailers {describeHeaders fields}"
  | .complete => "complete"
  | .switchProtocols prefetched => s!"switchProtocols {describeBytes prefetched}"
  | .fail failure => s!"fail {reprStr failure}"

def describeActions (actions : Array Action) : String :=
  "[" ++ String.intercalate "; " (actions.toList.map describeAction) ++ "]"

def driveFrom (state : State) (inputs : List Input) : Array Action × State :=
  let rec go (state : State) (acc : Array Action) : List Input → Array Action × State
    | [] => (acc, state)
    | input :: rest =>
      let next := step state input
      go next.state (acc ++ next.actions) rest
  go state #[] inputs

def expectCompletion (failures : Failures) (label : String) (actions : Array Action)
    (status : Nat) (body : ByteArray) (trailers : Array Header) : IO Bool :=
  match completionOf? actions with
  | none => do
    failures.add label
      s!"the trace is not head, body chunks, trailers, completion: {describeActions actions}"
    pure false
  | some completion => do
    let a ← failures.eq (label ++ ": status") status completion.head.status.code
    let b ← failures.eqBytes (label ++ ": body") body completion.body
    let c ← failures.eqHeaders (label ++ ": trailers") trailers completion.trailers
    pure (a && b && c)

/-! ## Framing paths -/

def fixedCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-fixed" fun failures => do
    let (actions, final) :=
      driveFrom (start defaultLimits getRequest).state [.received fixtures.fixed]
    let a ← expectCompletion failures "engine-fixed" actions 200 (utf8 "hello") #[]
    let b ← failures.eq "engine-fixed: final mode" Mode.complete final.mode
    pure (a && b)

def chunkedCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-chunked-trailer" fun failures => do
    match headersOf? #[("X-Trailer", "yes")] with
    | .error error => do
      failures.add "engine-chunked-trailer: fixture trailer" (reprStr error)
      pure false
    | .ok expected => do
      let (actions, final) :=
        driveFrom (start defaultLimits getRequest).state [.received fixtures.chunked]
      let a ← expectCompletion failures "engine-chunked-trailer" actions 200
        (utf8 "hello") expected
      let b ← failures.eq "engine-chunked-trailer: final mode" Mode.complete final.mode
      pure (a && b)

def closeCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-close" fun failures => do
    let initial := (start defaultLimits getRequest).state
    let (beforeEof, afterBytes) := driveFrom initial [.received fixtures.close]
    let (eofActions, final) := driveFrom afterBytes [.endOfInput]
    let a ← failures.eq "engine-close: still receiving before end of input"
      Mode.receiving afterBytes.mode
    let b ← expectCompletion failures "engine-close" (beforeEof ++ eofActions) 200
      (utf8 "close-delimited") #[]
    let c ← failures.eq "engine-close: final mode" Mode.complete final.mode
    pure (a && b && c)

def noBodyPath (failures : Failures) (label : String) (bytes : ByteArray)
    (code : Nat) : IO Bool := do
  let (actions, final) :=
    driveFrom (start defaultLimits getRequest).state [.received bytes]
  let a ← expectCompletion failures label actions code ByteArray.empty #[]
  let b ← failures.eq (label ++ ": final mode") Mode.complete final.mode
  pure (a && b)

def noBodyCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-no-body" fun failures => do
    let a ← noBodyPath failures "engine-no-body 204" fixtures.nobody204 204
    let b ← noBodyPath failures "engine-no-body 304" fixtures.nobody304 304
    pure (a && b)

def headCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-head" fun failures => do
    let (actions, final) :=
      driveFrom (start defaultLimits headRequest).state [.received fixtures.head]
    let a ← expectCompletion failures "engine-head" actions 200 ByteArray.empty #[]
    let b ← failures.eq "engine-head: final mode" Mode.complete final.mode
    pure (a && b)

/-! ## Refusals and the abstract signals -/

def malformedCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-malformed" fun failures => do
    let initial := (start defaultLimits getRequest).state
    let (actions, final) := driveFrom initial [.received fixtures.malformed]
    let expected : Array Action := #[.fail (.wire .duplicateContentLength)]
    let a ← failures.that "engine-malformed: typed wire refusal"
      (s!"got {describeActions actions}") (actions == expected)
    let b ← failures.eq "engine-malformed: failed mode"
      (.failed (.wire .duplicateContentLength)) final.mode
    let (controlActions, _) := driveFrom initial [.received fixtures.fixed]
    let c ← expectCompletion failures "engine-malformed: valid control" controlActions 200
      (utf8 "hello") #[]
    pure (a && b && c)

def preflightCase : IO Bool :=
  runCase "engine-preflight" fun failures => do
    match Header.of? "Transfer-Encoding" "chunked" with
    | .error error => do
      failures.add "engine-preflight: fixture header" (reprStr error)
      pure false
    | .ok header => do
      let request := { getRequest with headers := #[header] }
      let refused := start defaultLimits request
      let expected : Array Action := #[.fail (.wire .requestTransferEncoding)]
      let a ← failures.that "engine-preflight: typed render refusal"
        (s!"got {describeActions refused.actions}") (refused.actions == expected)
      let b ← failures.eq "engine-preflight: failed mode"
        (.failed (.wire .requestTransferEncoding)) refused.state.mode
      let control := start defaultLimits getRequest
      let c ←
        match renderRequestHead getRequest with
        | .error error => do
          failures.add "engine-preflight: valid control renders" (reprStr error)
          pure false
        | .ok head =>
          failures.that "engine-preflight: valid control writes the rendered head and body"
            s!"got {describeActions control.actions}"
            (control.actions == #[.writeRequestHead head, .writeRequestBody ByteArray.empty]
              && control.state.mode == .receiving)
      pure (a && b && c)

def deadlineCase : IO Bool :=
  runCase "engine-deadline" fun failures => do
    let initial := (start defaultLimits getRequest).state
    let partialHead := utf8 "HTTP/1.1 200 OK\r\n"
    let afterPartial := step initial (.received partialHead)
    let deadlineStep := step afterPartial.state .deadline
    let cancellationStep := step afterPartial.state .cancel
    let a ← failures.that "engine-deadline: the deadline input is a typed failure"
      (s!"got {describeActions deadlineStep.actions}")
      (deadlineStep.actions == #[.fail .deadlineExpired])
    let b ← failures.eq "engine-deadline: failed with deadlineExpired"
      (.failed .deadlineExpired) deadlineStep.state.mode
    let c ← failures.that "engine-deadline: cancellation is typed separately"
      (s!"got {describeActions cancellationStep.actions}")
      (cancellationStep.actions == #[.fail .cancelled])
    let d ← failures.eq "engine-deadline: failed with cancelled"
      (.failed .cancelled) cancellationStep.state.mode
    pure (a && b && c && d)

def redirectRawCase (fixtures : Fixtures) : IO Bool :=
  runCase "engine-redirect-raw" fun failures => do
    let (actions, final) :=
      driveFrom (start defaultLimits getRequest).state [.received fixtures.redirect]
    match completionOf? actions with
    | none => do
      failures.add "engine-redirect-raw"
        s!"the trace is not one completed response: {describeActions actions}"
      pure false
    | some completion => do
      let a ← failures.eq "engine-redirect-raw: status is returned raw"
        302 completion.head.status.code
      let b ← failures.eq "engine-redirect-raw: Location is preserved"
        (some "/fixed") (header? completion.head.headers "location")
      let c ← failures.eqBytes "engine-redirect-raw: no body is invented"
        ByteArray.empty completion.body
      let d ← failures.eq "engine-redirect-raw: final mode" Mode.complete final.mode
      pure (a && b && c && d)

/-! ## A clean 101 switches at the head -/

def switchHeadBytes : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"

/-- The bytes already read after the switch head. They are not valid UTF-8 and are not a response
body, so only the exact byte-for-byte handoff satisfies the comparison. -/
def switchPrefetched : ByteArray :=
  ByteArray.mk #[0x00, 0x81, 0xFE, 0xFF, 0x0D, 0x0A, 0x7F]

def switchResponse : ByteArray := switchHeadBytes ++ switchPrefetched

def switchWithContentLengthBad : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nContent-Length: bad\r\n\r\n"

def switchWithTransferEncoding : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nTransfer-Encoding: chunked\r\n\r\n"

def switchWithBothFramingFields : ByteArray :=
  utf8 "HTTP/1.1 101 Switching Protocols\r\nContent-Length: bad\r\nTransfer-Encoding: chunked\r\n\r\n"

def nonSwitchContentLengthBad : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: bad\r\n\r\n"

/-- A clean `101` at the engine boundary: the final head is delivered and then exactly one
terminal switch action carries the bytes already read after the head terminator. No body chunk,
trailer section, or normal completion follows, the exchange ends switched, and a `101` carrying
`Content-Length`, `Transfer-Encoding`, or both fails with the exact typed switch refusal and never
yields a head or switch. A non-101 response with the same malformed length keeps the body
decoder's own `invalidContentLength` refusal. -/
def w3EngineSwitchCase : IO Bool :=
  runCase "engine-101-clean-switch" fun failures => do
    match headersOf? #[("Upgrade", "websocket"), ("Connection", "Upgrade")] with
    | .error error => do
        failures.add "engine-101-clean-switch: fixture head" (reprStr error)
        pure false
    | .ok headers => do
      let expectedHead : ResponseHead :=
        { version := Version.http11, status := { code := 101 }, headers }
      let (actions, final) :=
        driveFrom (start defaultLimits getRequest).state [.received switchResponse]
      let a ← failures.that
        "engine-101-clean-switch: the 101 head then one switch carrying the exact already-read suffix"
        (s!"got {describeActions actions}")
        (actions == #[.responseHead expectedHead, .switchProtocols switchPrefetched])
      let b ← failures.eq "engine-101-clean-switch: final mode" Mode.switched final.mode
      let c ← failures.that "engine-101-clean-switch: no body chunk"
        (s!"got {describeActions actions}") (actions.all fun action => !isBodyChunk action)
      let d ← failures.that "engine-101-clean-switch: no trailer section or normal completion"
        (s!"got {describeActions actions}")
        (actions.all fun action =>
          match action with
          | .trailers _ => false
          | .complete => false
          | _ => true)
      let (laterActions, afterLater) := driveFrom final
        [.received (utf8 "later"), .endOfInput, .deadline, .cancel]
      let e ← failures.that "engine-101-clean-switch: a switched exchange emits nothing later"
        (s!"got {describeActions laterActions}") laterActions.isEmpty
      let f ← failures.eq "engine-101-clean-switch: later input stays switched"
        Mode.switched afterLater.mode
      let (emptyActions, emptyFinal) :=
        driveFrom (start defaultLimits getRequest).state [.received switchHeadBytes]
      let g ← failures.that
        "engine-101-clean-switch: an empty already-read suffix still switches"
        (s!"got {describeActions emptyActions}")
        (emptyActions == #[.responseHead expectedHead, .switchProtocols ByteArray.empty])
      let h ← failures.eq "engine-101-clean-switch: the empty-suffix exchange ends switched"
        Mode.switched emptyFinal.mode

      let refusals : Array (String × ByteArray) :=
        #[("Content-Length", switchWithContentLengthBad),
          ("Transfer-Encoding", switchWithTransferEncoding),
          ("Content-Length and Transfer-Encoding", switchWithBothFramingFields)]
      let expectedRefusal : Array Action := #[.fail (.wire .unsupportedProtocolSwitch)]
      let expectedRefusalMode := Mode.failed (.wire .unsupportedProtocolSwitch)
      let mut refused := true
      for entry in refusals do
        let (refusalActions, refusalFinal) :=
          driveFrom (start defaultLimits getRequest).state [.received entry.2]
        let refusedActions ← failures.that
          s!"engine-101-clean-switch: a 101 carrying {entry.1} fails with the exact typed refusal"
          (s!"got {describeActions refusalActions}")
          (refusalActions == expectedRefusal)
        let refusedMode ← failures.eq
          s!"engine-101-clean-switch: a 101 carrying {entry.1} leaves the exchange failed"
          expectedRefusalMode refusalFinal.mode
        refused := (refusedActions && refusedMode) && refused

      let (controlActions, controlFinal) :=
        driveFrom (start defaultLimits getRequest).state [.received nonSwitchContentLengthBad]
      let controlActionsOk ← failures.that
        "engine-101-clean-switch: a non-101 response with Content-Length bad keeps invalidContentLength"
        (s!"got {describeActions controlActions}")
        (controlActions == #[.fail (.wire (.invalidContentLength "bad"))])
      let controlModeOk ← failures.eq
        "engine-101-clean-switch: the non-101 invalid Content-Length control stays failed"
        (.failed (.wire (.invalidContentLength "bad"))) controlFinal.mode
      pure (a && b && c && d && e && f && g && h && refused && controlActionsOk && controlModeOk)

/-! ## A clean 101 hands the LeanIn carrier to the caller -/

abbrev SwitchExecutor := LeanIn.Runtime.Executor 256

def runSwitchEA (e : SwitchExecutor) {α : Type}
    (program : LeanIn.Task.EAsync Error α) : IO (Except Error α) :=
  LeanIn.Runtime.run e program

/-- Lift an `IO` action into the adapter's error channel, so the injected carrier's counters can
be read and advanced without an external system. -/
def switchIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Controls over a virtual harness clock and a stop token nobody sets. The injected carrier
ignores both; nothing in this case reads wall time or waits on a bound. -/
def switchControls (e : SwitchExecutor) : IO Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let harness ← LeanIn.Runtime.HarnessClock.new
  Controls.withoutStop hooks
    (LeanIn.Runtime.HarnessClock.clockWithWake harness (LeanIn.Runtime.sharedPush e))

/-- The scripted carrier's observations: how many reads it served, every write it received, and
how many releases it saw. -/
structure SwitchCarrier where
  reads : IO.Ref Nat
  writes : IO.Ref (Array ByteArray)
  closes : IO.Ref Nat

/-- The injected carrier for one upgrade. Its first read returns the final `101` head together
with the distinctive bytes already read after the terminator; its second returns a separate
payload read; later reads are end of input. Every write and close is recorded, so the case can
bind the raw takeover operations to this same still-open carrier. -/
def scriptedSwitchCarrier (head prefetched payload : ByteArray) :
    IO (SwitchCarrier × Link) := do
  let reads ← IO.mkRef (0 : Nat)
  let writes ← IO.mkRef (#[] : Array ByteArray)
  let closes ← IO.mkRef (0 : Nat)
  let link : Link :=
    { read := fun _ () => do
        let index ← switchIO (reads.modifyGet fun count => (count, count + 1))
        if index == 0 then
          pure (.data (head ++ prefetched) : RawRead)
        else if index == 1 then
          pure (.data payload : RawRead)
        else
          pure (.eof : RawRead)
      write := fun _ bytes => switchIO (writes.modify fun seen => seen.push bytes)
      close := fun () => do
        switchIO (closes.modify fun count => count + 1)
        pure (none : Option Error) }
  pure ({ reads, writes, closes }, link)

/-- The request head the public engine paints for this exchange, derived from `Engine.start` in
the same keep-alive mode `Connection.start` uses, so the observed first request write is compared
with the production rule rather than a retyped string. -/
def requestHeadWrite? (request : Request) : Option ByteArray :=
  (Http.Engine.start defaultLimits request .keepAlive).actions.toList.findSome? fun action =>
    match action with
    | .writeRequestHead bytes => some bytes
    | _ => none

/-- A clean `101` over the LeanIn carrier ends at the response head and one call to
`Stream.takeover?` transfers the still-live carrier with the exact already-read suffix. The
takeover's raw read and write reach that same injected carrier, closing it releases it exactly
once, the original stream no longer carries an HTTP exchange, and a later `Connection.start` on
the same connection is refused without writing any request bytes. -/
def switchTakeoverCase (e : SwitchExecutor) : IO Bool :=
  runCase "engine-101-leanin-handoff" fun failures => do
    let label := "engine-101-leanin-handoff"
    let head :=
      utf8 "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
    let prefetched := ByteArray.mk #[0x00, 0x81, 0xFE, 0xFF, 0x0D, 0x0A, 0x7F]
    let payload := ByteArray.mk #[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x7F]
    let rawWrite := ByteArray.mk #[0x81, 0x00, 0xFF, 0x42]
    let request : Request :=
      { method := .get
        url := { scheme := "http", host := "127.0.0.1", port := some 9, path := "/upgrade" } }
    let (carrier, link) ← scriptedSwitchCarrier head prefetched payload
    let controls ← switchControls e
    match ← runSwitchEA e
        (TransportLeanin.InternalTesting.connectionWithLink {} request link) with
    | .error error => do
        failures.add s!"{label}: the carrier is built over the injected link" (toString error)
        pure false
    | .ok connection => do
      match (← runSwitchEA e (Connection.start connection request controls) :
          Except Error (Except ConnectionError Stream)) with
      | .error error => do
          failures.add s!"{label}: Connection.start returns the 101 stream" (toString error)
          pure false
      | .ok (.error refusal) => do
          failures.add s!"{label}: Connection.start returns the 101 stream" (reprStr refusal)
          pure false
      | .ok (.ok stream) => do
        let headOk ← failures.eq
          s!"{label}: the clean 101 head reaches the caller through Connection.start"
          101 stream.response.status.code
        match ← runSwitchEA e (Stream.takeover? stream) with
        | .error error => do
            failures.add
              s!"{label}: a clean 101 hands the carrier to the caller through Stream.takeover?"
              (toString error)
            pure false
        | .ok none => do
            failures.add
              s!"{label}: a clean 101 hands the carrier to the caller through Stream.takeover?"
              "the one-shot takeover returned no handle"
            pure false
        | .ok (some takeover) => do
          let prefixOk ← failures.eqBytes
            s!"{label}: the takeover carries the exact bytes read after the response head"
            prefetched takeover.prefetched
          let derivedHead := requestHeadWrite? request
          let seenWrites ← carrier.writes.get
          let requestWriteOk ←
            match derivedHead with
            | none => do
                failures.add s!"{label}: Connection.start first writes the rendered request head"
                  "the engine's start transition emitted no request-head write"
                pure false
            | some expected =>
                failures.eqBytes
                  s!"{label}: Connection.start first writes the rendered request head"
                  expected (seenWrites[0]?.getD ByteArray.empty)
          let readOk ←
            match ← runSwitchEA e (Takeover.read? takeover) with
            | .ok (some bytes) =>
                failures.eqBytes
                  s!"{label}: the takeover's raw read reaches the same live carrier"
                  payload bytes
            | .ok none => do
                failures.add
                  s!"{label}: the takeover's raw read reaches the same live carrier"
                  "the raw read returned end of input instead of the scripted payload"
                pure false
            | .error error => do
                failures.add
                  s!"{label}: the takeover's raw read reaches the same live carrier"
                  (toString error)
                pure false
          let writeOk ←
            match ← runSwitchEA e (Takeover.write takeover rawWrite) with
            | .ok () => pure true
            | .error error => do
                failures.add
                  s!"{label}: the takeover's raw write reaches the same live carrier"
                  (toString error)
                pure false
          let afterWrite ← carrier.writes.get
          let writeRecorded ←
            if afterWrite.size == 2 && afterWrite[1]? == some rawWrite then
              pure true
            else do
              failures.add
                s!"{label}: the scripted carrier records the request head then the raw write"
                s!"recorded {afterWrite.size} writes: {String.intercalate "; " (afterWrite.toList.map describeBytes)}"
              pure false
          let openBeforeClose ← failures.eq
            s!"{label}: the carrier stays open until the takeover closes it"
            0 (← carrier.closes.get)
          let streamClosedOk ←
            match ← runSwitchEA e (Stream.close stream) with
            | .ok () => pure true
            | .error error => do
                failures.add
                  s!"{label}: closing the taken-over stream leaves the carrier to the handle"
                  (toString error)
                pure false
          let noSecondClose ← failures.eq
            s!"{label}: closing the taken-over stream does not release the carrier"
            0 (← carrier.closes.get)
          let bodyStopped ←
            match ← runSwitchEA e (Stream.read? stream) with
            | .ok none => pure true
            | .ok (some piece) => do
                let described :=
                  match piece with
                  | .data bytes => s!"data {describeBytes bytes}"
                  | .trailers fields => s!"trailers {describeHeaders fields}"
                failures.add
                  s!"{label}: the original stream carries no HTTP body after takeover"
                  s!"the stream returned a piece: {described}"
                pure false
            | .error error => do
                failures.add
                  s!"{label}: the original stream carries no HTTP body after takeover"
                  (toString error)
                pure false
          let oneShot ←
            match ← runSwitchEA e (Stream.takeover? stream) with
            | .ok none => pure true
            | .ok (some _) => do
                failures.add s!"{label}: a second Stream.takeover? returns no handle"
                  "the stream handed the carrier out twice"
                pure false
            | .error error => do
                failures.add s!"{label}: a second Stream.takeover? returns no handle"
                  (toString error)
                pure false
          let busyRefused ←
            match (← runSwitchEA e (Connection.start connection request controls) :
                Except Error (Except ConnectionError Stream)) with
            | .ok (.error .busy) => pure true
            | .ok (.error other) => do
                failures.add
                  s!"{label}: a second exchange on the connection is refused while the takeover holds it"
                  s!"got {reprStr other}"
                pure false
            | .ok (.ok _) => do
                failures.add
                  s!"{label}: a second exchange on the connection is refused while the takeover holds it"
                  "Connection.start returned a new stream"
                pure false
            | .error error => do
                failures.add
                  s!"{label}: a second exchange on the connection is refused while the takeover holds it"
                  (toString error)
                pure false
          let noReuseWhileHeld ←
            match ← runSwitchEA e (Connection.reusable? connection) with
            | .ok false => pure true
            | other => do
                failures.add s!"{label}: the connection is not reusable while the takeover holds it"
                  (reprStr other)
                pure false
          let closeOk ←
            match ← runSwitchEA e (Takeover.close takeover) with
            | .ok none => pure true
            | .ok (some note) => do
                failures.add s!"{label}: closing the takeover releases the carrier cleanly"
                  (toString note)
                pure false
            | .error error => do
                failures.add s!"{label}: closing the takeover releases the carrier cleanly"
                  (toString error)
                pure false
          let closedOnce ← failures.eq
            s!"{label}: closing the takeover releases the carrier exactly once"
            1 (← carrier.closes.get)
          let writesAfterClose ← carrier.writes.get
          let closedRefused ←
            match (← runSwitchEA e (Connection.start connection request controls) :
                Except Error (Except ConnectionError Stream)) with
            | .ok (.error (.notReusable detail)) =>
                failures.eq
                  s!"{label}: the closed connection refuses a later HTTP exchange"
                  "the connection is closed" detail
            | .ok (.error other) => do
                failures.add
                  s!"{label}: the closed connection refuses a later HTTP exchange"
                  s!"got {reprStr other}"
                pure false
            | .ok (.ok _) => do
                failures.add
                  s!"{label}: the closed connection refuses a later HTTP exchange"
                  "Connection.start returned a new stream"
                pure false
            | .error error => do
                failures.add
                  s!"{label}: the closed connection refuses a later HTTP exchange"
                  (toString error)
                pure false
          let noRequestWriteAfterClose ← failures.eq
            s!"{label}: the refused later exchange writes no request bytes"
            2 writesAfterClose.size
          let notReusable ←
            match ← runSwitchEA e (Connection.reusable? connection) with
            | .ok false => pure true
            | other => do
                failures.add s!"{label}: the released connection stays non-reusable"
                  (reprStr other)
                pure false
          pure (headOk && prefixOk && requestWriteOk && readOk && writeOk && writeRecorded
            && openBeforeClose && streamClosedOk && noSecondClose && bodyStopped && oneShot
            && busyRefused && noReuseWhileHeld && closeOk && closedOnce && closedRefused
            && noRequestWriteAfterClose && notReusable)

/-! ## Pure decisions -/

def retryCase : IO Bool :=
  runCase "policy-retry" fun failures => do
    let policy : Http.Policy.Retry.Policy Nat := { retryableCodes := [503] }
    let a ← failures.eq "policy-retry: a retryable code waits the initial delay"
      (Http.Policy.Retry.Decision.retry 200)
      (Http.Policy.Retry.Policy.decide policy true
        (Http.Policy.Retry.Attempt.first Nat (some 503)) 0)
    let b ← failures.eq "policy-retry: a non-idempotent call stops on the same code"
      Http.Policy.Retry.Decision.stop
      (Http.Policy.Retry.Policy.decide policy false
        (Http.Policy.Retry.Attempt.first Nat (some 503)) 0)
    let c ← failures.eq "policy-retry: the attempt cap stops before a fourth attempt"
      Http.Policy.Retry.Decision.stop
      (Http.Policy.Retry.Policy.decide policy true
        { attempt := 3, code := some 503 } 0)
    let d ← failures.eq "policy-retry: a transport failure with no code is retryable"
      (Http.Policy.Retry.Decision.retry 200)
      (Http.Policy.Retry.Policy.decide policy true
        (Http.Policy.Retry.Attempt.first Nat none true) 0)
    let e ← failures.eq "policy-retry: a decoded terminal code stops despite a transport flag"
      Http.Policy.Retry.Decision.stop
      (Http.Policy.Retry.Policy.decide policy true
        { attempt := 1, code := some 400, transportFailure := true } 0)
    let f ← failures.eq "policy-retry: a zero jitter cap ignores the caller's jitter"
      (Http.Policy.Retry.Policy.decide policy true
        (Http.Policy.Retry.Attempt.first Nat (some 503)) 0)
      (Http.Policy.Retry.Policy.decide policy true
        (Http.Policy.Retry.Attempt.first Nat (some 503)) 9999)
    pure (a && b && c && d && e && f)

def redirectCase : IO Bool :=
  runCase "policy-redirect" fun failures => do
    match headersOf? #[("Content-Length", "3"), ("Authorization", "Bearer secret")] with
    | .error error => do
      failures.add "policy-redirect: fixture headers" (reprStr error)
      pure false
    | .ok headers => do
      let origin : Url := { scheme := "https", host := "api.example", path := "/start" }
      let sameOrigin : Url := { scheme := "https", host := "api.example", path := "/next" }
      let otherOrigin : Url := { scheme := "https", host := "other.example", path := "/next" }
      let request : Request :=
        { method := .post, url := origin, headers, body := utf8 "abc" }
      let limits : Http.Policy.Redirect.Limits := { maxRedirects := 10 }
      let a ←
        match Http.Policy.Redirect.decide limits 0 request { code := 302 } sameOrigin with
        | .follow next => do
          let destination ← failures.eq "policy-redirect: the next request URL is the destination"
            sameOrigin next.request.url
          let method ← failures.eq "policy-redirect: 302 replays POST as GET"
            Method.get next.request.method
          let body ← failures.eqBytes "policy-redirect: 302 drops the body"
            ByteArray.empty next.request.body
          let stale ← failures.eq "policy-redirect: 302 removes Content-Length"
            (none : Option String) (header? next.request.headers "content-length")
          let cross ← failures.eq "policy-redirect: a same-origin hop is not marked cross-origin"
            false next.crossOrigin
          pure (destination && method && body && stale && cross)
        | .notFollowed reason => do
          failures.add "policy-redirect: 302 is followed"
            s!"got {repr reason}"
          pure false
      let b ←
        match Http.Policy.Redirect.decide limits 0 request { code := 307 } otherOrigin with
        | .follow next => do
          let destination ← failures.eq "policy-redirect: the 307 request URL is the destination"
            otherOrigin next.request.url
          let body ← failures.eqBytes "policy-redirect: 307 preserves the body"
            (utf8 "abc") next.request.body
          let credentials ← failures.eq "policy-redirect: a cross-origin hop strips Authorization"
            (none : Option String) (header? next.request.headers "authorization")
          pure (destination && body && credentials)
        | .notFollowed reason => do
          failures.add "policy-redirect: 307 is followed" s!"got {repr reason}"
          pure false
      let c ←
        match Http.Policy.Redirect.decide { maxRedirects := 1 } 1 request
            { code := 301 } sameOrigin with
        | .notFollowed (.hopLimit 1) => pure true
        | .notFollowed reason => do
          failures.add "policy-redirect: the hop cap is enforced" (reprStr reason)
          pure false
        | .follow _ => do
          failures.add "policy-redirect: the hop cap is enforced" "the redirect was followed"
          pure false
      let d ←
        match Http.Policy.Redirect.decide limits 0 request { code := 304 } sameOrigin with
        | .notFollowed (.unsupportedRedirectStatus 304) => pure true
        | .notFollowed reason => do
          failures.add "policy-redirect: 304 is not a followed redirect" (reprStr reason)
          pure false
        | .follow _ => do
          failures.add "policy-redirect: 304 is not a followed redirect"
            "the redirect was followed"
          pure false
      pure (a && b && c && d)

def reuseCase : IO Bool :=
  runCase "policy-reuse" fun failures => do
    let reusable := Http.Policy.Reuse.decide Version.http11 #[] (.fixed 0)
    let a ← failures.eq "policy-reuse: a complete HTTP/1.1 fixed body is reusable"
      Http.Policy.Reuse.Decision.reusable
      reusable
    let b ←
      match Header.of? "Connection" "close" with
      | .error error => do
        failures.add "policy-reuse: fixture header" (reprStr error)
        pure false
      | .ok close => do
        failures.eq "policy-reuse: Connection close refuses reuse"
          (.notReusable .connectionClose)
          (Http.Policy.Reuse.decide Version.http11 #[close] (.fixed 0))
    let c ← failures.eq "policy-reuse: a close-delimited body is never reusable"
      (.notReusable .closeDelimitedBody)
      (Http.Policy.Reuse.decide Version.http11 #[] .untilClose)
    let d ← failures.eq "policy-reuse: an unfinished fixed body is not reusable"
      (.notReusable .incompleteBody)
      (Http.Policy.Reuse.decide Version.http11 #[] (.fixed 2))
    pure (a && b && c && d)

/-! ## Session dispatch over an injected transport -/

/-- The transport failure type the session cases script. Structural equality lets a scenario
require the exact value its transport returned to reach the caller unchanged. -/
inductive SessionTestError where
  | unreachable
  | timedOut
deriving Repr, BEq, DecidableEq

/-- The test-only no-retry configuration: one attempt, permanent transport classification,
no-op sleep, and a zero jitter cap. -/
def noRetryConfig : Http.Session.Config SessionTestError :=
  { classify := fun _ => .permanent
    policy := { maxAttempts := 1 }
    sleep := fun _ => pure ()
    jitter := pure 0 }

/-- An in-memory transport that appends every request it receives and answers each with `reply`.
It opens no socket, reads no clock, and touches no file. -/
def scriptedTransport (received : IO.Ref (Array Request))
    (reply : Except SessionTestError Response) :
    Http.Session.Transport SessionTestError :=
  { send := fun request => do
      received.modify fun requests => requests.push request
      pure reply }

def sessionForwardsRequestCase : IO Bool :=
  runCase "session-forwards-request-to-transport" fun failures => do
    match headersOf? #[("X-Client", "dispatch"), ("Accept", "text/plain")] with
    | .error error => do
      failures.add "session-forwards-request-to-transport: fixture headers" (reprStr error)
      pure false
    | .ok headers => do
      let received ← IO.mkRef (#[] : Array Request)
      let scripted : Response := { status := { code := 200 }, body := utf8 "accepted" }
      let session : Http.Session.Session SessionTestError :=
        { config := noRetryConfig, transport := scriptedTransport received (.ok scripted) }
      let request : Request :=
        { method := .post
          url :=
            { scheme := "https"
              host := "dispatch.example"
              path := "/submit"
              query := .raw "attempt=1" }
          headers
          body := utf8 "dispatch-body" }
      let _ ← Http.Session.Session.run session request
      let seen ← received.get
      let a ← failures.eq "session-forwards-request-to-transport: exactly one transport call"
        1 seen.size
      match seen[0]? with
      | none => pure a
      | some actual => do
        let method ← failures.eq "session-forwards-request-to-transport: method"
          request.method actual.method
        let url ← failures.eq "session-forwards-request-to-transport: URL"
          request.url actual.url
        let requestHeaders ← failures.eq "session-forwards-request-to-transport: headers"
          request.headers actual.headers
        let body ← failures.eqBytes "session-forwards-request-to-transport: body"
          request.body actual.body
        pure (a && method && url && requestHeaders && body)

def sessionResolvesRootRelativeLocationCase : IO Bool :=
  runCase "session-resolves-root-relative-location" fun failures => do
    match headersOf? #[("Location", "/fixed")],
        headersOf? #[("X-Final", "root-relative")] with
    | .ok redirectHeaders, .ok finalHeaders => do
      let received ← IO.mkRef (#[] : Array Request)
      let intermediate : Response :=
        { status := { code := 302 }, headers := redirectHeaders }
      let final : Response :=
        { status := { code := 200 }, headers := finalHeaders }
      let queue ← IO.mkRef (#[intermediate, final])
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.unreachable)
            | response :: rest => do
              queue.set rest.toArray
              pure (.ok response) }
      let initial : Request :=
        { method := .get
          url :=
            { scheme := "https"
              host := "origin.example"
              path := "/start"
              query := .raw "old=1" } }
      let session : Http.Session.Session SessionTestError := { config := noRetryConfig, transport }
      let _ ← Http.Session.Session.run session initial
      let requests ← received.get
      let origin ← failures.eq
        "session-resolves-root-relative-location: the initial request reaches the transport"
        (some initial.url) ((requests[0]?).map fun request => request.url)
      let location ← failures.eq
        "session-resolves-root-relative-location: the redirect response carries Location /fixed"
        (some "/fixed") (intermediate.header? "location")
      match intermediate.header? "location" with
      | none => do
        failures.add
          "session-resolves-root-relative-location: the observed Location is resolved"
          "the scripted response has no Location"
        pure false
      | some reference => do
        match Url.parse? (initial.url.scheme ++ "://" ++ initial.url.host ++ reference) with
        | none => do
          failures.add
            "session-resolves-root-relative-location: the observed Location is resolved"
            s!"no destination was derived from {reprStr reference}"
          pure false
        | some expected => do
          let next ← failures.eq
            "session-resolves-root-relative-location: the next request targets the resolved destination"
            (some expected) ((requests[1]?).map fun request => request.url)
          pure (origin && location && next)
    | .error error, _ => do
      failures.add "session-resolves-root-relative-location: fixture headers" (reprStr error)
      pure false
    | _, .error error => do
      failures.add "session-resolves-root-relative-location: fixture headers" (reprStr error)
      pure false

/-- Whether `text` carries the fragment delimiter `#`. -/
def hasHash (text : String) : Bool :=
  text.toList.any fun c => c == '#'

/-- Run one scripted redirect exchange from `initial`: the transport returns a 302 carrying
`reference`, then a distinctive final response, and records the requests it received. -/
def sessionRedirectExchange (failures : Failures) (label : String) (initial : Request)
    (reference : String) (finalTag : String) : IO (Array Request × Option String) := do
  match headersOf? #[("Location", reference)], headersOf? #[("X-Final", finalTag)] with
  | .ok redirectHeaders, .ok finalHeaders => do
    let received ← IO.mkRef (#[] : Array Request)
    let intermediate : Response :=
      { status := { code := 302 }, headers := redirectHeaders }
    let final : Response :=
      { status := { code := 200 }, headers := finalHeaders }
    let queue ← IO.mkRef (#[intermediate, final])
    let transport : Http.Session.Transport SessionTestError :=
      { send := fun request => do
          received.modify fun requests => requests.push request
          let pending ← queue.get
          match pending.toList with
          | [] => pure (.error SessionTestError.unreachable)
          | response :: rest => do
            queue.set rest.toArray
            pure (.ok response) }
    let session : Http.Session.Session SessionTestError := { config := noRetryConfig, transport }
    let _ ← Http.Session.Session.run session initial
    pure (← received.get, intermediate.header? "location")
  | .error error, _ => do
    failures.add s!"{label}: fixture headers" (reprStr error)
    pure (#[], none)
  | _, .error error => do
    failures.add s!"{label}: fixture headers" (reprStr error)
    pure (#[], none)

/-- Run a redirect exchange and assert its positive controls: the captured initial request URL,
the response's actual Location field, and (when `requireHash`) a fragment in that Location. -/
def sessionRedirectObserved (failures : Failures) (label : String) (initial : Request)
    (reference : String) (requireHash : Bool) :
    IO (Array Request × Option Url × Option String × Bool) := do
  let (requests, location) ←
    sessionRedirectExchange failures label initial reference "scripted-final"
  let origin ← failures.eq s!"{label}: the initial request reaches the transport"
    (some initial.url) ((requests[0]?).map fun request => request.url)
  let locationControl ← failures.eq
    s!"{label}: the redirect response carries the expected Location"
    (some reference) location
  let fragment ←
    match location with
    | none => do
      failures.add s!"{label}: the observed Location is present"
        "the scripted response has no Location"
      pure false
    | some observed =>
      if requireHash then
        failures.true s!"{label}: the observed Location carries a fragment" (hasHash observed)
      else
        pure true
  pure (requests, (requests[0]?).map (fun request => request.url), location,
    origin && locationControl && fragment)

/-- Assert the next captured request URL is `expected`, and when a next request exists, that its
path and raw query carry no fragment delimiter. -/
def sessionExpectNext (failures : Failures) (label : String)
    (requests : Array Request) (expected : Url) : IO Bool := do
  let next ← failures.eq s!"{label}: the next request targets the resolved destination"
    (some expected) ((requests[1]?).map fun request => request.url)
  match requests[1]? with
  | none => pure next
  | some request => do
    let noFragment ← failures.that s!"{label}: the destination URL carries no fragment"
      s!"path {reprStr request.url.path} or query {reprStr request.url.query.render} contains #"
      (!(hasHash request.url.path) && !(hasHash request.url.query.render))
    pure (next && noFragment)

def sessionResolvesPathRelativeLocationCase : IO Bool :=
  runCase "session-resolves-path-relative-location" fun failures => do
    let label := "session-resolves-path-relative-location"
    let initial : Request :=
      { method := .get
        url :=
          { scheme := "https"
            host := "origin.example"
            path := "/dir/sub/start"
            query := .raw "old=1" } }
    let (requests, base, _, controls) ←
      sessionRedirectObserved failures label initial "../next#frag" true
    match base with
    | none => pure false
    | some base => do
      let directory := String.intercalate "/" (base.path.splitOn "/").dropLast
      let parent := String.intercalate "/" (directory.splitOn "/").dropLast
      let expected : Url :=
        { scheme := base.scheme
          host := base.host
          port := base.port
          path := parent ++ "/next"
          query := .empty }
      let next ← sessionExpectNext failures label requests expected
      pure (controls && next)

def sessionKeepsPathRelativeColonAsPathCase : IO Bool :=
  runCase "session-keeps-path-relative-colon-as-path" fun failures => do
    let label := "session-keeps-path-relative-colon-as-path"
    let initial : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/dir/start" } }
    let (requests, base, _, controls) ←
      sessionRedirectObserved failures label initial "./a://b#frag" true
    match base with
    | none => pure false
    | some base => do
      let directory := String.intercalate "/" (base.path.splitOn "/").dropLast
      let expected : Url :=
        { scheme := base.scheme
          host := base.host
          port := base.port
          path := directory ++ "/a://b"
          query := .empty }
      let next ← sessionExpectNext failures label requests expected
      pure (controls && next)

def sessionResolvesNetworkPathLocationCase : IO Bool :=
  runCase "session-resolves-network-path-location" fun failures => do
    let label := "session-resolves-network-path-location"
    let reference := "//origin.example/next#frag"
    match headersOf? #[("Authorization", "Bearer origin-secret")] with
    | .error error => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false
    | .ok authorizationHeaders => do
      let initial : Request :=
        { method := .get
          url :=
            { scheme := "https"
              host := "origin.example"
              port := some 8443
              path := "/start" }
          headers := authorizationHeaders }
      let (requests, base, _, controls) ←
        sessionRedirectObserved failures label initial reference true
      let authorization ←
        match requests[0]? with
        | none => do
          failures.add s!"{label}: the origin request carries Authorization"
            "the transport received no request"
          pure false
        | some origin =>
          failures.eq s!"{label}: the origin request carries Authorization"
            (some "Bearer origin-secret") (origin.header? "Authorization")
      match base with
      | none => pure false
      | some base => do
        let expected : Url :=
          { scheme := base.scheme
            host := "origin.example"
            port := none
            path := "/next"
            query := .empty }
        let next ← sessionExpectNext failures label requests expected
        let denied ←
          match requests[1]? with
          | none => pure true
          | some destination =>
            failures.eq
              s!"{label}: the cross-origin destination request has no Authorization"
              (none : Option String) (destination.header? "Authorization")
        pure (controls && authorization && next && denied)

def sessionResolvesQueryOnlyLocationCase : IO Bool :=
  runCase "session-resolves-query-only-location" fun failures => do
    let label := "session-resolves-query-only-location"
    let initial : Request :=
      { method := .get
        url :=
          { scheme := "https"
            host := "origin.example"
            path := "/dir/start"
            query := .raw "old=1" } }
    let (requests, base, _, controls) ←
      sessionRedirectObserved failures label initial "?q#frag" true
    match base with
    | none => pure false
    | some base => do
      let expected : Url := { base with query := .raw "q" }
      let next ← sessionExpectNext failures label requests expected
      pure (controls && next)

def sessionResolvesEmptyLocationCase : IO Bool :=
  runCase "session-resolves-empty-location" fun failures => do
    let label := "session-resolves-empty-location"
    let initial : Request :=
      { method := .get
        url :=
          { scheme := "https"
            host := "origin.example"
            path := "/dir/start"
            query := .raw "old=1" } }
    let (requests, base, _, controls) ←
      sessionRedirectObserved failures label initial "" false
    match base with
    | none => pure false
    | some base => do
      let next ← failures.eq s!"{label}: the next request targets the unchanged base URL"
        (some base) ((requests[1]?).map fun request => request.url)
      pure (controls && next)

def sessionResolvesFragmentOnlyLocationCase : IO Bool :=
  runCase "session-resolves-fragment-only-location" fun failures => do
    let label := "session-resolves-fragment-only-location"
    let initial : Request :=
      { method := .get
        url :=
          { scheme := "https"
            host := "origin.example"
            path := "/dir/start"
            query := .raw "old=1" } }
    let (requests, base, _, controls) ←
      sessionRedirectObserved failures label initial "#part" true
    match base with
    | none => pure false
    | some base => do
      let next ← sessionExpectNext failures label requests base
      pure (controls && next)

def sessionStripsCrossOriginCredentialsCase : IO Bool :=
  runCase "session-strips-cross-origin-credentials" fun failures => do
    match headersOf? #[("Authorization", "Bearer origin-secret"),
                        ("Cookie", "session=origin-cookie"),
                        ("Proxy-Authorization", "Basic b3JpZ2lu")],
        headersOf? #[("Location", "https://destination.example/next")],
        headersOf? #[("X-Final", "cross-origin")] with
    | .ok credentialHeaders, .ok redirectHeaders, .ok finalHeaders => do
      let received ← IO.mkRef (#[] : Array Request)
      let intermediate : Response :=
        { status := { code := 302 }, headers := redirectHeaders }
      let final : Response :=
        { status := { code := 200 }, headers := finalHeaders }
      let queue ← IO.mkRef (#[intermediate, final])
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.unreachable)
            | response :: rest => do
              queue.set rest.toArray
              pure (.ok response) }
      let initial : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" }
          headers := credentialHeaders }
      let destination : Url :=
        { scheme := "https", host := "destination.example", path := "/next" }
      let session : Http.Session.Session SessionTestError :=
        { config := noRetryConfig, transport, redirectLimits := { maxRedirects := 10 } }
      let _ ← Http.Session.Session.run session initial
      let requests ← received.get
      let origin ←
        match requests[0]? with
        | none => do
          failures.add
            "session-strips-cross-origin-credentials: the origin request is captured"
            "the transport received no request"
          pure false
        | some origin => do
          let auth ← failures.eq
            "session-strips-cross-origin-credentials: the origin request carries Authorization"
            (some "Bearer origin-secret") (origin.header? "Authorization")
          let cookie ← failures.eq
            "session-strips-cross-origin-credentials: the origin request carries Cookie"
            (some "session=origin-cookie") (origin.header? "Cookie")
          let proxy ← failures.eq
            "session-strips-cross-origin-credentials: the origin request carries Proxy-Authorization"
            (some "Basic b3JpZ2lu") (origin.header? "Proxy-Authorization")
          pure (auth && cookie && proxy)
      let followed ←
        match requests[1]? with
        | none => do
          failures.add
            "session-strips-cross-origin-credentials: the destination request is captured"
            "the transport received no cross-origin request"
          pure false
        | some request => do
          let target ← failures.eq
            "session-strips-cross-origin-credentials: the destination request targets the cross-origin destination"
            destination request.url
          let auth ← failures.eq
            "session-strips-cross-origin-credentials: the destination request has no Authorization"
            (none : Option String) (request.header? "Authorization")
          let cookie ← failures.eq
            "session-strips-cross-origin-credentials: the destination request has no Cookie"
            (none : Option String) (request.header? "Cookie")
          let proxy ← failures.eq
            "session-strips-cross-origin-credentials: the destination request has no Proxy-Authorization"
            (none : Option String) (request.header? "Proxy-Authorization")
          pure (target && auth && cookie && proxy)
      pure (origin && followed)
    | .error error, _, _ => do
      failures.add "session-strips-cross-origin-credentials: fixture headers" (reprStr error)
      pure false
    | _, .error error, _ => do
      failures.add "session-strips-cross-origin-credentials: fixture headers" (reprStr error)
      pure false
    | _, _, .error error => do
      failures.add "session-strips-cross-origin-credentials: fixture headers" (reprStr error)
      pure false

def sessionStopsAtRedirectHopLimitCase : IO Bool :=
  runCase "session-stops-at-redirect-hop-limit" fun failures => do
    let withinLocation := "/within"
    let beyondLocation := "/beyond"
    match headersOf? #[("Location", withinLocation)],
        headersOf? #[("Location", beyondLocation)],
        headersOf? #[("X-Final", "hop-limit")] with
    | .ok withinHeaders, .ok beyondHeaders, .ok finalHeaders => do
      let received ← IO.mkRef (#[] : Array Request)
      let withinResponse : Response :=
        { status := { code := 302 }, headers := withinHeaders }
      let beyondResponse : Response :=
        { status := { code := 302 }, headers := beyondHeaders }
      let final : Response :=
        { status := { code := 200 }, headers := finalHeaders }
      let queue ← IO.mkRef (#[withinResponse, beyondResponse, final])
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.unreachable)
            | response :: rest => do
              queue.set rest.toArray
              pure (.ok response) }
      let initial : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" } }
      let session : Http.Session.Session SessionTestError :=
        { config := noRetryConfig, transport, redirectLimits := { maxRedirects := 1 } }
      let _ ← Http.Session.Session.run session initial
      let requests ← received.get
      let targets (path : String) : Array Request → Bool :=
        fun seen =>
          seen.any fun request =>
            request.url == ({ scheme := "https", host := "origin.example", path } : Url)
      if targets withinLocation requests then do
        let beyond ← failures.that
          "session-stops-at-redirect-hop-limit: no request targets /beyond beyond the hop cap"
          "the transport received a request for /beyond"
          (!(targets beyondLocation requests))
        pure beyond
      else do
        failures.add
          "session-stops-at-redirect-hop-limit: the in-limit request to /within is sent"
          "the transport received no request for /within"
        pure false
    | .error error, _, _ => do
      failures.add "session-stops-at-redirect-hop-limit: fixture headers" (reprStr error)
      pure false
    | _, .error error, _ => do
      failures.add "session-stops-at-redirect-hop-limit: fixture headers" (reprStr error)
      pure false
    | _, _, .error error => do
      failures.add "session-stops-at-redirect-hop-limit: fixture headers" (reprStr error)
      pure false

def sessionReturnsFinalResponseCase : IO Bool :=
  runCase "session-returns-final-response-after-redirect-chain" fun failures => do
    let reference := "https://final.example/destination#part"
    match headersOf? #[("Location", reference)],
        headersOf? #[("X-Final", "yes"), ("Content-Type", "text/plain")] with
    | .ok redirectHeaders, .ok finalHeaders => do
      let received ← IO.mkRef (#[] : Array Request)
      let intermediate : Response :=
        { status := { code := 302 }, headers := redirectHeaders }
      let final : Response :=
        { version := { major := 1, minor := some 0 }
          status := { code := 418 }
          headers := finalHeaders
          body := utf8 "final-after-redirect" }
      let queue ← IO.mkRef (#[intermediate, final])
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.unreachable)
            | response :: rest => do
              queue.set rest.toArray
              pure (.ok response) }
      let session : Http.Session.Session SessionTestError := { config := noRetryConfig, transport }
      let request : Request :=
        { method := .get
          url := { scheme := "https", host := "redirect.example", path := "/start" } }
      let result ← Http.Session.Session.run session request
      let requests ← received.get
      let origin ← failures.eq
        "session-returns-final-response-after-redirect-chain: the initial request reaches the transport"
        (some request.url) ((requests[0]?).map fun captured => captured.url)
      let location ← failures.eq
        "session-returns-final-response-after-redirect-chain: the redirect response carries the absolute Location"
        (some reference) (intermediate.header? "location")
      let target ←
        match intermediate.header? "location" with
        | none => do
          failures.add
            "session-returns-final-response-after-redirect-chain: the observed Location is present"
            "the scripted response has no Location"
          pure false
        | some observed => do
          let fragment ← failures.true
            "session-returns-final-response-after-redirect-chain: the observed Location carries a fragment"
            (hasHash observed)
          let withoutFragment := (observed.splitOn "#").headD observed
          match Url.parse? withoutFragment with
          | none => do
            failures.add
              "session-returns-final-response-after-redirect-chain: the fragment-stripped absolute Location is parsed"
              s!"could not parse {reprStr withoutFragment}"
            pure false
          | some destination => do
            let url ← failures.eq
              "session-returns-final-response-after-redirect-chain: the second request targets the fragment-stripped absolute Location"
              (some destination) ((requests[1]?).map fun captured => captured.url)
            match requests[1]? with
            | none => pure (fragment && url)
            | some captured => do
              let noFragment ← failures.that
                "session-returns-final-response-after-redirect-chain: the destination URL carries no fragment"
                s!"path {reprStr captured.url.path} or query {reprStr captured.url.query.render} contains #"
                (!(hasHash captured.url.path) && !(hasHash captured.url.query.render))
              pure (fragment && url && noFragment)
      let response ←
        match result with
        | .error failure => do
          failures.add
            "session-returns-final-response-after-redirect-chain: the caller receives the final response"
            (reprStr failure)
          pure false
        | .ok actual => do
          let version ← failures.eq
            "session-returns-final-response-after-redirect-chain: version"
            final.version actual.version
          let status ← failures.eq
            "session-returns-final-response-after-redirect-chain: status"
            final.status actual.status
          let responseHeaders ← failures.eq
            "session-returns-final-response-after-redirect-chain: headers"
            final.headers actual.headers
          let body ← failures.eqBytes
            "session-returns-final-response-after-redirect-chain: body"
            final.body actual.body
          pure (version && status && responseHeaders && body)
      pure (origin && location && target && response)
    | .error error, _ => do
      failures.add "session-returns-final-response-after-redirect-chain: fixture headers"
        (reprStr error)
      pure false
    | _, .error error => do
      failures.add "session-returns-final-response-after-redirect-chain: fixture headers"
        (reprStr error)
      pure false

def sessionPreservesTypedFailureCase : IO Bool :=
  runCase "session-preserves-typed-transport-failure" fun failures => do
    let received ← IO.mkRef (#[] : Array Request)
    let injected : SessionTestError := .timedOut
    let session : Http.Session.Session SessionTestError :=
      { config := noRetryConfig, transport := scriptedTransport received (.error injected) }
    let request : Request :=
      { method := .get, url := { host := "failure.example", path := "/unreachable" } }
    match ← Http.Session.Session.run session request with
    | .ok response => do
      failures.add "session-preserves-typed-transport-failure: the transport failure is returned"
        s!"got a response with status {response.status.code}"
      pure false
    | .error (.transport actual) =>
      failures.eq
        "session-preserves-typed-transport-failure: the typed transport error is preserved"
        injected actual
    | .error (.unsupportedLocation value) => do
      failures.add "session-preserves-typed-transport-failure: the transport failure is returned"
        s!"got an unsupported-location failure for {reprStr value}"
      pure false
    | .error (.invalidRetryBudget) => do
      failures.add "session-preserves-typed-transport-failure: the transport failure is returned"
        "got an invalid-retry-budget failure"
      pure false

def sessionFailsOnUnrepresentableLocationCase : IO Bool :=
  runCase "session-fails-on-unrepresentable-location" fun failures => do
    let reference := "https:///next"
    match headersOf? #[("Location", reference)] with
    | .error error => do
      failures.add "session-fails-on-unrepresentable-location: fixture headers" (reprStr error)
      pure false
    | .ok locationHeaders => do
      let received ← IO.mkRef (#[] : Array Request)
      let redirect : Response :=
        { status := { code := 302 }, headers := locationHeaders }
      let transport : Http.Session.Transport SessionTestError :=
        scriptedTransport received (.ok redirect)
      let initial : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" } }
      let session : Http.Session.Session SessionTestError := { config := noRetryConfig, transport }
      let result ← Http.Session.Session.run session initial
      let requests ← received.get
      let origin ←
        match requests[0]? with
        | none => do
          failures.add
            "session-fails-on-unrepresentable-location: the initial request reaches the transport"
            "the transport received no request"
          pure false
        | some captured =>
          failures.eq
            "session-fails-on-unrepresentable-location: the initial request reaches the transport"
            initial.url captured.url
      let count ←
        if origin then
          failures.eq
            "session-fails-on-unrepresentable-location: the transport receives exactly one request"
            1 requests.size
        else
          pure true
      let location ← failures.eq
        "session-fails-on-unrepresentable-location: the redirect response carries the unrepresentable Location"
        (some reference) (redirect.header? "location")
      let outcome ←
        match redirect.header? "location" with
        | none => do
          failures.add
            "session-fails-on-unrepresentable-location: the caller receives the typed unsupported-location failure"
            "the scripted response has no Location"
          pure false
        | some observed =>
          match result with
          | .error (.unsupportedLocation value) =>
            failures.eq
              "session-fails-on-unrepresentable-location: the failure carries the exact observed Location"
              observed value
          | .error (.transport error) => do
            failures.add
              "session-fails-on-unrepresentable-location: the caller receives the typed unsupported-location failure"
              s!"got a transport failure {reprStr error}"
            pure false
          | .error (.invalidRetryBudget) => do
            failures.add
              "session-fails-on-unrepresentable-location: the caller receives the typed unsupported-location failure"
              "got an invalid-retry-budget failure"
            pure false
          | .ok response => do
            failures.add
              "session-fails-on-unrepresentable-location: the caller receives the typed unsupported-location failure"
              s!"got a response with status {response.status.code}"
            pure false
      pure (origin && count && location && outcome)

def sessionRetriesIdempotentRequestCase : IO Bool :=
  runCase "session-retries-idempotent-request" fun failures => do
    let label := "session-retries-idempotent-request"
    let received ← IO.mkRef (#[] : Array Request)
    let sleeps ← IO.mkRef (#[] : Array Nat)
    let jitterCalls ← IO.mkRef (0 : Nat)
    let first : Response := { status := { code := 503 } }
    let second : Response := { status := { code := 200 }, body := utf8 "retried-ok" }
    let queue ← IO.mkRef (#[first, second])
    let transport : Http.Session.Transport SessionTestError :=
      { send := fun request => do
          received.modify fun requests => requests.push request
          let pending ← queue.get
          match pending.toList with
          | [] => pure (.error SessionTestError.unreachable)
          | response :: rest => do
            queue.set rest.toArray
            pure (.ok response) }
    let config : Http.Session.Config SessionTestError :=
      { classify := fun _ => .permanent
        policy :=
          { maxAttempts := 2
            initialDelayMs := 7
            maxDelayMs := 7
            jitterCapMs := 0
            retryableCodes := [503] }
        sleep := fun delay => sleeps.modify fun seen => seen.push delay
        jitter := do
          jitterCalls.modify fun count => count + 1
          pure 0 }
    let session : Http.Session.Session SessionTestError := { config, transport }
    let request : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/retry" } }
    let _ ← config.jitter
    let jitterControl ← jitterCalls.get
    let positiveJitter ← failures.eq
      s!"{label}: the jitter control action increments the counter" 1 jitterControl
    jitterCalls.set 0
    let result ← Http.Session.Session.run session request
    let requests ← received.get
    let delays ← sleeps.get
    let jitterCount ← jitterCalls.get
    let initial ←
      match requests[0]? with
      | none => do
        failures.add s!"{label}: the initial request reaches the transport"
          "the transport received no request"
        pure false
      | some captured => do
        let method ← failures.eq s!"{label}: the initial method" request.method captured.method
        let url ← failures.eq s!"{label}: the initial URL" request.url captured.url
        pure (method && url)
    let attempts ← failures.eq s!"{label}: the request is attempted twice" 2 requests.size
    let replay ←
      match requests[1]? with
      | none => do
        failures.add s!"{label}: the second attempt repeats the request"
          "the transport received no second request"
        pure false
      | some captured => do
        let method ← failures.eq s!"{label}: the second method" request.method captured.method
        let url ← failures.eq s!"{label}: the second URL" request.url captured.url
        pure (method && url)
    let response ←
      match result with
      | .error failure => do
        failures.add s!"{label}: the caller receives the second response" (reprStr failure)
        pure false
      | .ok actual => do
        let status ← failures.eq s!"{label}: the caller receives the second status"
          second.status actual.status
        let body ← failures.eqBytes s!"{label}: the caller receives the second body"
          second.body actual.body
        pure (status && body)
    let waits ← failures.eq s!"{label}: the retry delay is awaited once" #[7] delays
    let jitter ← failures.eq s!"{label}: the zero jitter cap never samples" 0 jitterCount
    pure (initial && attempts && replay && response && waits && positiveJitter && jitter)

/-- An idempotent upload retried by the session opens a fresh cursor for each send and delivers
the complete payload both times. The transport is scripted in memory: it returns 503 and then 200,
and pulls the request's own source on each call. -/
def sessionReopensSourceOnRetryCase : IO Bool :=
  runCase "session-reopens-source-on-retry" fun failures => do
    let label := "session-reopens-source-on-retry"
    let payload : ByteArray := ByteArray.mk #[0x41, 0x00, 0xFF, 0x42]
    let pieces : Array ByteArray :=
      #[ByteArray.mk #[0x41, 0x00], ByteArray.mk #[0xFF, 0x42]]
    let opens ← IO.mkRef (0 : Nat)
    let payloads ← IO.mkRef (#[] : Array ByteArray)
    let source : Http.BodySource :=
      { length := some payload.size
        openReader := do
          opens.modify fun count => count + 1
          let cursor ← IO.mkRef (0 : Nat)
          pure { next := do
            let index ← cursor.get
            match pieces[index]? with
            | some piece =>
                cursor.set (index + 1)
                pure (.piece piece)
            | none => pure .end } }
    let first : Response := { status := { code := 503 } }
    let second : Response := { status := { code := 200 }, body := utf8 "retried-source" }
    let queue ← IO.mkRef (#[first, second])
    let transport : Http.Session.Transport SessionTestError :=
      { send := fun request => do
          let payload ←
            match request.bodySource with
            | none => pure ByteArray.empty
            | some source => do
                let reader ← source.openReader
                let mut accumulated := ByteArray.empty
                let mut finished := false
                while !finished do
                  match ← reader.next with
                  | .piece bytes => accumulated := accumulated ++ bytes
                  | .end => finished := true
                  | .error detail => throw (IO.userError detail)
                pure accumulated
          payloads.modify fun seen => seen.push payload
          let pending ← queue.get
          match pending.toList with
          | [] => pure (.error SessionTestError.unreachable)
          | response :: rest => do
              queue.set rest.toArray
              pure (.ok response) }
    let config : Http.Session.Config SessionTestError :=
      { classify := fun _ => .permanent
        policy :=
          { maxAttempts := 2
            jitterCapMs := 0
            retryableCodes := [503] }
        sleep := fun _ => pure ()
        jitter := pure 0 }
    let session : Http.Session.Session SessionTestError := { config, transport }
    let request : Request :=
      { method := .put
        url := { scheme := "https", host := "origin.example", path := "/upload" }
        bodySource := some source }
    let result ← Http.Session.Session.run session request
    let openCount ← opens.get
    let seen ← payloads.get
    let opened ← failures.eq
      s!"{label}: each send opens a fresh source cursor" 2 openCount
    let attempts ← failures.eq
      s!"{label}: the idempotent upload is sent twice" 2 seen.size
    let firstPayload ←
      match seen[0]? with
      | some actual => do
          failures.eqBytes
            s!"{label}: the first send carries the complete payload" payload actual
      | none => do
          failures.add s!"{label}: the first send carries the complete payload"
            "the transport received no first payload"
          pure false
    let secondPayload ←
      match seen[1]? with
      | some actual => do
          failures.eqBytes
            s!"{label}: the retry carries the complete payload" payload actual
      | none => do
          failures.add s!"{label}: the retry carries the complete payload"
            "the transport received no second payload"
          pure false
    let response ←
      match result with
      | .error failure => do
          failures.add s!"{label}: the caller receives the retried response" (reprStr failure)
          pure false
      | .ok actual => do
          failures.eq
            s!"{label}: the caller receives the retried status" 200 actual.status.code
    pure (opened && attempts && firstPayload && secondPayload && response)

def sessionDoesNotReplayNonIdempotentRequestCase : IO Bool :=
  runCase "session-does-not-replay-non-idempotent-request" fun failures => do
    let label := "session-does-not-replay-non-idempotent-request"
    let received ← IO.mkRef (#[] : Array Request)
    let first : Response := { status := { code := 503 } }
    let second : Response := { status := { code := 200 }, body := utf8 "replayed" }
    let queue ← IO.mkRef (#[first, second])
    let transport : Http.Session.Transport SessionTestError :=
      { send := fun request => do
          received.modify fun requests => requests.push request
          let pending ← queue.get
          match pending.toList with
          | [] => pure (.error SessionTestError.unreachable)
          | response :: rest => do
            queue.set rest.toArray
            pure (.ok response) }
    let config : Http.Session.Config SessionTestError :=
      { classify := fun _ => .permanent
        policy :=
          { maxAttempts := 2
            jitterCapMs := 0
            retryableCodes := [503] }
        sleep := fun _ => pure ()
        jitter := pure 0 }
    let session : Http.Session.Session SessionTestError := { config, transport }
    let request : Request :=
      { method := .post
        url := { scheme := "https", host := "origin.example", path := "/submit" } }
    let result ← Http.Session.Session.run session request
    let requests ← received.get
    let initial ←
      match requests[0]? with
      | none => do
        failures.add s!"{label}: the initial POST reaches the transport"
          "the transport received no request"
        pure false
      | some captured => do
        let method ← failures.eq s!"{label}: the initial method" request.method captured.method
        let url ← failures.eq s!"{label}: the initial URL" request.url captured.url
        pure (method && url)
    let attempts ← failures.eq s!"{label}: the non-idempotent request is not replayed"
      1 requests.size
    let response ←
      if attempts then
        match result with
        | .error failure => do
          failures.add s!"{label}: the caller receives the original status" (reprStr failure)
          pure false
        | .ok actual =>
          failures.eq s!"{label}: the caller receives the original status"
            first.status actual.status
      else
        pure true
    pure (initial && attempts && response)

/-- Compare two requests field by field; neither `Request` nor `Response` derives `BEq`. -/
def requestMatches (failures : Failures) (label : String) (expected actual : Request) : IO Bool := do
  let method ← failures.eq (label ++ ": method") expected.method actual.method
  let url ← failures.eq (label ++ ": URL") expected.url actual.url
  let headers ← failures.eq (label ++ ": headers") expected.headers actual.headers
  let body ← failures.eqBytes (label ++ ": body") expected.body actual.body
  pure (method && url && headers && body)

/-- Compare two responses field by field; neither `Request` nor `Response` derives `BEq`. -/
def responseMatches (failures : Failures) (label : String) (expected actual : Response) : IO Bool := do
  let version ← failures.eq (label ++ ": version") expected.version actual.version
  let status ← failures.eq (label ++ ": status") expected.status actual.status
  let headers ← failures.eq (label ++ ": headers") expected.headers actual.headers
  let body ← failures.eqBytes (label ++ ": body") expected.body actual.body
  pure (version && status && headers && body)

/-- One ordered observation of an exchange: an actual send, a typed trace event, a jitter
sample, or the retry sleep marker. -/
inductive SessionObservation where
  | send (request : Request) (outcome : Except SessionTestError Response)
  | trace (event : Http.Session.TraceEvent SessionTestError)
  | jitter (value : Nat)
  | sleep (delayMs : Nat)

def sessionTracesAttemptsBeforeRetryCase : IO Bool :=
  runCase "session-traces-attempts-before-retry" fun failures => do
    let label := "session-traces-attempts-before-retry"
    let received ← IO.mkRef (#[] : Array Request)
    let observed ← IO.mkRef (#[] : Array SessionObservation)
    let final : Response := { status := { code := 200 }, body := utf8 "trace-final" }
    let queue ←
      IO.mkRef (#[.error SessionTestError.unreachable, .ok final] :
        Array (Except SessionTestError Response))
    let transport : Http.Session.Transport SessionTestError :=
      { send := fun request => do
          received.modify fun requests => requests.push request
          let pending ← queue.get
          let outcome ←
            match pending.toList with
            | [] => pure (.error SessionTestError.timedOut)
            | outcome :: rest => do
              queue.set rest.toArray
              pure outcome
          observed.modify fun seen => seen.push (.send request outcome)
          pure outcome }
    let config : Http.Session.Config SessionTestError :=
      { classify := fun error =>
          match error with
          | .unreachable => .retryable
          | _ => .permanent
        policy :=
          { maxAttempts := 2
            initialDelayMs := 7
            maxDelayMs := 7
            jitterCapMs := 1 }
        sleep := fun delay => observed.modify fun seen => seen.push (.sleep delay)
        jitter := do
          observed.modify fun seen => seen.push (.jitter 1)
          pure 1
        trace := fun event => observed.modify fun seen => seen.push (.trace event) }
    let session : Http.Session.Session SessionTestError := { config, transport }
    let request : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/retry-trace" } }
    let result ← Http.Session.Session.run session request
    let requests ← received.get
    let seen ← observed.get
    let sends := seen.toList.filterMap fun obs =>
      match obs with
      | .send sent outcome => some (sent, outcome)
      | _ => none
    let jitters := seen.toList.filterMap fun obs =>
      match obs with
      | .jitter value => some value
      | _ => none
    let sleeps := seen.toList.filterMap fun obs =>
      match obs with
      | .sleep delay => some delay
      | _ => none
    let controls ←
      match sends with
      | [(firstSend, firstOutcome), (replaySend, replayOutcome)] => do
          let count ← failures.eq s!"{label}: the transport sends exactly twice"
            2 requests.size
          let firstRequest ← requestMatches failures s!"{label}: the first send request"
            request firstSend
          let replayRequest ← requestMatches failures s!"{label}: the replay send request"
            request replaySend
          let firstTyped ←
            match firstOutcome with
            | .error .unreachable => pure true
            | .error _ => do
              failures.add s!"{label}: the first send returns the scripted typed error"
                "got a different typed error"
              pure false
            | .ok response => do
              failures.add s!"{label}: the first send returns the scripted typed error"
                s!"got a response with status {response.status.code}"
              pure false
          let replayOk ←
            match replayOutcome with
            | .ok response =>
              responseMatches failures s!"{label}: the replay send response"
                final response
            | .error failure => do
              failures.add s!"{label}: the replay send returns the final response"
                s!"got a typed failure {reprStr failure}"
              pure false
          let jitterOk ← failures.eq s!"{label}: the jitter sampler is invoked once"
            [1] jitters
          let sleepOk ← failures.eq s!"{label}: the seven-millisecond delay is awaited once"
            [7] sleeps
          pure (count && firstRequest && replayRequest && firstTyped && replayOk
            && jitterOk && sleepOk)
      | _ => do
          failures.add s!"{label}: the transport sends exactly twice"
            s!"got {sends.length} send marker(s)"
          pure false
    let ordered ←
      match seen.toList with
      | [.send firstSend firstOutcome,
         .trace (.attempt eventFirst numberFirst traceFirst),
         .jitter jitterValue,
         .sleep delayMs,
         .send replaySend replayOutcome,
         .trace (.attempt eventReplay numberReplay traceReplay)] => do
          let firstSendRequest ← requestMatches failures
            s!"{label}: the first send carries the caller request" request firstSend
          let firstEventRequest ← requestMatches failures
            s!"{label}: the first attempt request binds to its send marker" firstSend eventFirst
          let firstEventNumber ← failures.eq s!"{label}: the first attempt number"
            1 numberFirst
          let firstError ←
            match firstOutcome, traceFirst with
            | .error .unreachable, .error .unreachable => pure true
            | _, _ => do
              failures.add s!"{label}: the first attempt carries the typed send outcome"
                "the send marker and trace event do not both carry .error .unreachable"
              pure false
          let jitterOk ← failures.eq s!"{label}: the jitter sample follows the first attempt"
            1 jitterValue
          let sleepOk ← failures.eq s!"{label}: the delay follows the jitter" 7 delayMs
          let replaySendRequest ← requestMatches failures
            s!"{label}: the replay send carries the caller request" request replaySend
          let replayEventRequest ← requestMatches failures
            s!"{label}: the second attempt request binds to its send marker"
            replaySend eventReplay
          let replayNumber ← failures.eq s!"{label}: the second attempt number" 2 numberReplay
          let replaySendResponse ←
            match replayOutcome with
            | .ok response =>
              responseMatches failures
                s!"{label}: the replay send carries the final response" final response
            | .error failure => do
              failures.add s!"{label}: the replay send carries the final response"
                s!"got a typed failure {reprStr failure}"
              pure false
          let replayEventResponse ←
            match traceReplay with
            | .ok response =>
              responseMatches failures
                s!"{label}: the second attempt carries the final response" final response
            | .error failure => do
              failures.add s!"{label}: the second attempt carries the final response"
                s!"got a typed failure {reprStr failure}"
              pure false
          pure (firstSendRequest && firstEventRequest && firstEventNumber && firstError
            && jitterOk && sleepOk && replaySendRequest && replayEventRequest
            && replayNumber && replaySendResponse && replayEventResponse)
      | _ => do
          failures.add s!"{label}: the send and attempt events are ordered with the retry effects"
            s!"got {seen.size} observation(s)"
          pure false
    let caller ←
      match result with
      | .error failure => do
        failures.add s!"{label}: the caller receives the final response" (reprStr failure)
        pure false
      | .ok actual => responseMatches failures s!"{label}: the caller response" final actual
    pure (controls && ordered && caller)

def sessionTracesFollowedRedirectCase : IO Bool :=
  runCase "session-traces-followed-redirect" fun failures => do
    let label := "session-traces-followed-redirect"
    let received ← IO.mkRef (#[] : Array Request)
    let events ← IO.mkRef (#[] : Array (Http.Session.TraceEvent SessionTestError))
    match headersOf? #[("Location", "/next")],
        headersOf? #[("X-Final", "followed")] with
    | .ok redirectHeaders, .ok finalHeaders => do
      let first : Response := { status := { code := 302 }, headers := redirectHeaders }
      let final : Response :=
        { status := { code := 200 }, headers := finalHeaders, body := utf8 "followed-final" }
      let queue ←
        IO.mkRef (#[.ok first, .ok final] : Array (Except SessionTestError Response))
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.timedOut)
            | outcome :: rest => do
              queue.set rest.toArray
              pure outcome }
      let config : Http.Session.Config SessionTestError :=
        { classify := fun _ => .permanent
          policy := { maxAttempts := 1 }
          trace := fun event => events.modify fun seen => seen.push event }
      let session : Http.Session.Session SessionTestError :=
        { config, transport, redirectLimits := { maxRedirects := 1 } }
      let request : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" } }
      let destination : Url :=
        { scheme := "https", host := "origin.example", path := "/next" }
      let result ← Http.Session.Session.run session request
      let requests ← received.get
      let seen ← events.get
      let controls ←
        match requests[0]?, requests[1]? with
        | some capturedFirst, some capturedReplay => do
          let a ← requestMatches failures s!"{label}: the initial request" request capturedFirst
          let b ← failures.eq s!"{label}: the followed request URL" destination capturedReplay.url
          pure (a && b)
        | _, _ => do
          failures.add s!"{label}: the transport receives the followed request"
            s!"got {requests.size} request(s)"
          pure false
      let ordered ←
        match requests[0]?, requests[1]?, seen.toList with
        | some capturedFirst, some capturedReplay,
          [.attempt eventFirst numberFirst (.ok responseFirst),
           .redirect redirectRequest redirectResponse rawLocation
             (.resolved resolved (.follow next)),
           .attempt eventReplay numberReplay (.ok responseReplay)] => do
            let attemptRequest ← requestMatches failures
              s!"{label}: the first attempt request" capturedFirst eventFirst
            let attemptNumber ← failures.eq s!"{label}: the first attempt number" 1 numberFirst
            let attemptResponse ← responseMatches failures
              s!"{label}: the first attempt response" first responseFirst
            let redirectRequestOk ← requestMatches failures
              s!"{label}: the redirect event request" capturedFirst redirectRequest
            let redirectResponseOk ← responseMatches failures
              s!"{label}: the redirect event response" first redirectResponse
            let raw ← failures.eq s!"{label}: the raw Location" "/next" rawLocation
            let resolvedOk ← failures.eq s!"{label}: the resolved destination"
              destination resolved
            let nextRequest ← requestMatches failures
              s!"{label}: the followed next request" capturedReplay next.request
            let followed ← failures.eq s!"{label}: the followed hop count" 1 next.followed
            let replayRequest ← requestMatches failures
              s!"{label}: the second attempt request" capturedReplay eventReplay
            let replayNumber ← failures.eq s!"{label}: the second attempt number resets to one"
              1 numberReplay
            let replayResponse ← responseMatches failures
              s!"{label}: the second attempt response" final responseReplay
            let caller ←
              match result with
              | .error failure => do
                failures.add s!"{label}: the caller receives the final response" (reprStr failure)
                pure false
              | .ok actual => responseMatches failures s!"{label}: the caller response" final actual
            pure (attemptRequest && attemptNumber && attemptResponse && redirectRequestOk
              && redirectResponseOk && raw && resolvedOk && nextRequest && followed
              && replayRequest && replayNumber && replayResponse && caller)
        | _, _, _ => do
          failures.add s!"{label}: the followed redirect is traced in order"
            s!"got {seen.size} event(s)"
          pure false
      pure (controls && ordered)
    | .error error, _ => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false
    | _, .error error => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false

def sessionReturnsNonFollowableResponseWithoutRedirectTraceCase : IO Bool :=
  runCase "session-returns-non-followable-response-without-redirect-trace" fun failures => do
    let label := "session-returns-non-followable-response-without-redirect-trace"
    let reference := "https:///next"
    let received ← IO.mkRef (#[] : Array Request)
    let events ← IO.mkRef (#[] : Array (Http.Session.TraceEvent SessionTestError))
    match headersOf? #[("Location", "/within")],
        headersOf? #[("Location", reference)] with
    | .ok withinHeaders, .ok terminalHeaders => do
      let first : Response := { status := { code := 302 }, headers := withinHeaders }
      let terminal : Response :=
        { status := { code := 300 }, headers := terminalHeaders, body := utf8 "not-followed" }
      let queue ←
        IO.mkRef (#[.ok first, .ok terminal] : Array (Except SessionTestError Response))
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.timedOut)
            | outcome :: rest => do
              queue.set rest.toArray
              pure outcome }
      let config : Http.Session.Config SessionTestError :=
        { classify := fun _ => .permanent
          policy := { maxAttempts := 1 }
          trace := fun event => events.modify fun seen => seen.push event }
      let session : Http.Session.Session SessionTestError :=
        { config, transport, redirectLimits := { maxRedirects := 1 } }
      let request : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" } }
      let within : Url :=
        { scheme := "https", host := "origin.example", path := "/within" }
      let result ← Http.Session.Session.run session request
      let requests ← received.get
      let seen ← events.get
      let responseEq (expected actual : Response) : Bool :=
        actual.version == expected.version && actual.status == expected.status
          && actual.headers == expected.headers && actual.body == expected.body
      let redirectEventFor? (response : Response) (raw : String) :
          Option (Request × Response × Http.Session.RedirectTraceResult) :=
        seen.toList.findSome? fun event =>
          match event with
          | .redirect eventRequest eventResponse location eventResult =>
            if location == raw && responseEq response eventResponse then
              some (eventRequest, eventResponse, eventResult)
            else none
          | .attempt _ _ _ => none
      let controls ←
        match requests[0]?, requests[1]? with
        | some firstRequest, some secondRequest => do
          let count ← failures.eq s!"{label}: exactly two requests are sent"
            2 requests.size
          let firstUrl ← failures.eq s!"{label}: the initial request URL"
            request.url firstRequest.url
          let secondUrl ← failures.eq s!"{label}: the followed request URL"
            within secondRequest.url
          let firstStatus ← failures.eq s!"{label}: the first response status"
            302 first.status.code
          let firstLocation ← failures.eq s!"{label}: the first raw Location"
            (some "/within") (first.header? "location")
          let secondStatus ← failures.eq s!"{label}: the terminal response status"
            300 terminal.status.code
          let secondLocation ← failures.eq s!"{label}: the terminal raw Location"
            (some reference) (terminal.header? "location")
          pure (count && firstUrl && secondUrl && firstStatus && firstLocation
            && secondStatus && secondLocation)
        | _, _ => do
          failures.add s!"{label}: the initial and followed requests are captured"
            s!"got {requests.size} request(s)"
          pure false
      let firstEvent ←
        match redirectEventFor? first "/within", requests[0]?, requests[1]? with
        | some (eventRequest, eventResponse, eventResult), some firstRequest, some secondRequest => do
          let eventRequestOk ← requestMatches failures
            s!"{label}: the first redirect event request" firstRequest eventRequest
          let eventResponseOk ← responseMatches failures
            s!"{label}: the first redirect event response" first eventResponse
          match eventResult with
          | .resolved destination (.follow next) => do
            let destinationOk ← failures.eq s!"{label}: the first resolved destination"
              within destination
            let nextRequest ← requestMatches failures
              s!"{label}: the followed next request" secondRequest next.request
            pure (eventRequestOk && eventResponseOk && destinationOk && nextRequest)
          | _ => do
            failures.add s!"{label}: the first 302 redirect event is followed"
              "got a different redirect decision"
            pure false
        | _, _, _ => do
          failures.add s!"{label}: the first 302 redirect event is traced"
            s!"got {seen.size} event(s)"
          pure false
      let terminalResponse ←
        match result with
        | .error failure => do
          failures.add s!"{label}: the caller receives the unchanged 300 response"
            s!"got a typed failure {reprStr failure}"
          pure false
        | .ok actual => do
          let unchanged ← responseMatches failures
            s!"{label}: the caller receives the unchanged 300 response" terminal actual
          let raw ← failures.eq
            s!"{label}: the returned response carries the unrepresentable Location"
            (some reference) (actual.header? "location")
          pure (unchanged && raw)
      let noSecondEvent ←
        match result with
        | .error _ => pure true
        | .ok actual =>
          match redirectEventFor? actual reference with
          | none => pure true
          | some _ => do
            failures.add
              s!"{label}: no redirect event is emitted for the returned terminal response"
              "the detector found a redirect event for the returned 300 and its Location"
            pure false
      pure (controls && firstEvent && terminalResponse && noSecondEvent)
    | .error error, _ => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false
    | _, .error error => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false

def sessionTracesUnsupportedLocationCase : IO Bool :=
  runCase "session-traces-unsupported-location" fun failures => do
    let label := "session-traces-unsupported-location"
    let reference := "https:///next"
    let received ← IO.mkRef (#[] : Array Request)
    let events ← IO.mkRef (#[] : Array (Http.Session.TraceEvent SessionTestError))
    match headersOf? #[("Location", reference)] with
    | .error error => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false
    | .ok locationHeaders => do
      let response : Response := { status := { code := 302 }, headers := locationHeaders }
      let queue ← IO.mkRef (#[.ok response] : Array (Except SessionTestError Response))
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.timedOut)
            | outcome :: rest => do
              queue.set rest.toArray
              pure outcome }
      let config : Http.Session.Config SessionTestError :=
        { classify := fun _ => .permanent
          policy := { maxAttempts := 1 }
          trace := fun event => events.modify fun seen => seen.push event }
      let session : Http.Session.Session SessionTestError :=
        { config, transport, redirectLimits := { maxRedirects := 10 } }
      let request : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" } }
      let result ← Http.Session.Session.run session request
      let requests ← received.get
      let seen ← events.get
      let ordered ←
        match requests[0]?, seen.toList with
        | some first,
          [.attempt eventRequest number (.ok attemptResponse),
           .redirect redirectRequest redirectResponse rawLocation .unsupported] => do
            let attemptRequest ← requestMatches failures
              s!"{label}: the attempt event request" first eventRequest
            let attemptNumber ← failures.eq s!"{label}: the attempt number" 1 number
            let attemptResponseOk ← responseMatches failures
              s!"{label}: the attempt event response" response attemptResponse
            let redirectRequestOk ← requestMatches failures
              s!"{label}: the redirect event request" first redirectRequest
            let redirectResponseOk ← responseMatches failures
              s!"{label}: the redirect event response" response redirectResponse
            let raw ← failures.eq s!"{label}: the raw Location" reference rawLocation
            pure (attemptRequest && attemptNumber && attemptResponseOk && redirectRequestOk
              && redirectResponseOk && raw)
        | _, _ => do
          failures.add s!"{label}: the unsupported Location is traced after the attempt"
            s!"got {seen.size} event(s)"
          pure false
      let caller ←
        match result with
        | .error (.unsupportedLocation value) =>
          failures.eq s!"{label}: the typed failure carries the observed Location" reference value
        | .error (.transport error) => do
          failures.add s!"{label}: the caller receives the unsupported-location failure"
            s!"got a transport failure {reprStr error}"
          pure false
        | .error (.invalidRetryBudget) => do
          failures.add s!"{label}: the caller receives the unsupported-location failure"
            "got an invalid-retry-budget failure"
          pure false
        | .ok actual => do
          failures.add s!"{label}: the caller receives the unsupported-location failure"
            s!"got a response with status {actual.status.code}"
          pure false
      pure (ordered && caller)

def sessionTracesHopLimitLocationCase : IO Bool :=
  runCase "session-traces-hop-limit-location" fun failures => do
    let label := "session-traces-hop-limit-location"
    let received ← IO.mkRef (#[] : Array Request)
    let events ← IO.mkRef (#[] : Array (Http.Session.TraceEvent SessionTestError))
    match headersOf? #[("Location", "/within")],
        headersOf? #[("Location", "/beyond")] with
    | .ok withinHeaders, .ok beyondHeaders => do
      let first : Response := { status := { code := 302 }, headers := withinHeaders }
      let second : Response := { status := { code := 302 }, headers := beyondHeaders }
      let queue ←
        IO.mkRef (#[.ok first, .ok second] : Array (Except SessionTestError Response))
      let transport : Http.Session.Transport SessionTestError :=
        { send := fun request => do
            received.modify fun requests => requests.push request
            let pending ← queue.get
            match pending.toList with
            | [] => pure (.error SessionTestError.timedOut)
            | outcome :: rest => do
              queue.set rest.toArray
              pure outcome }
      let config : Http.Session.Config SessionTestError :=
        { classify := fun _ => .permanent
          policy := { maxAttempts := 1 }
          trace := fun event => events.modify fun seen => seen.push event }
      let session : Http.Session.Session SessionTestError :=
        { config, transport, redirectLimits := { maxRedirects := 1 } }
      let request : Request :=
        { method := .get
          url := { scheme := "https", host := "origin.example", path := "/start" } }
      let within : Url :=
        { scheme := "https", host := "origin.example", path := "/within" }
      let beyond : Url :=
        { scheme := "https", host := "origin.example", path := "/beyond" }
      let result ← Http.Session.Session.run session request
      let requests ← received.get
      let seen ← events.get
      let controls ←
        match requests[0]?, requests[1]? with
        | some firstRequest, some secondRequest => do
          let count ← failures.eq s!"{label}: exactly two requests are sent"
            2 requests.size
          let firstUrl ← failures.eq s!"{label}: the first request URL"
            request.url firstRequest.url
          let secondUrl ← failures.eq s!"{label}: the second request URL"
            within secondRequest.url
          let firstLocation ← failures.eq s!"{label}: the first response Location"
            (some "/within") (first.header? "location")
          let secondLocation ← failures.eq s!"{label}: the second response Location"
            (some "/beyond") (second.header? "location")
          pure (count && firstUrl && secondUrl && firstLocation && secondLocation)
        | _, _ => do
          failures.add s!"{label}: both in-limit requests are captured"
            s!"got {requests.size} request(s)"
          pure false
      let ordered ←
        match requests[0]?, requests[1]?, seen.toList with
        | some firstRequest, some secondRequest,
          [.attempt firstAttempt firstNumber (.ok firstAttemptResponse),
           .redirect firstRedirectRequest firstRedirectResponse withinLocation
             (.resolved withinResolved (.follow next)),
           .attempt secondAttempt secondNumber (.ok secondAttemptResponse),
           .redirect secondRedirectRequest secondRedirectResponse beyondLocation
             (.resolved beyondResolved (.notFollowed (.hopLimit limit)))] => do
            let firstAttemptRequest ← requestMatches failures
              s!"{label}: the first attempt request" firstRequest firstAttempt
            let firstAttemptNumber ← failures.eq s!"{label}: the first attempt number"
              1 firstNumber
            let firstAttemptResponseOk ← responseMatches failures
              s!"{label}: the first attempt response" first firstAttemptResponse
            let firstRedirectRequestOk ← requestMatches failures
              s!"{label}: the first redirect request" firstRequest firstRedirectRequest
            let firstRedirectResponseOk ← responseMatches failures
              s!"{label}: the first redirect response" first firstRedirectResponse
            let withinRaw ← failures.eq s!"{label}: the first raw Location"
              "/within" withinLocation
            let withinResolvedOk ← failures.eq s!"{label}: the first resolved destination"
              within withinResolved
            let nextRequest ← requestMatches failures
              s!"{label}: the followed next request" secondRequest next.request
            let followed ← failures.eq s!"{label}: the followed hop count" 1 next.followed
            let secondAttemptRequest ← requestMatches failures
              s!"{label}: the second attempt request" secondRequest secondAttempt
            let secondAttemptNumber ← failures.eq s!"{label}: the second attempt number"
              1 secondNumber
            let secondAttemptResponseOk ← responseMatches failures
              s!"{label}: the second attempt response" second secondAttemptResponse
            let secondRedirectRequestOk ← requestMatches failures
              s!"{label}: the second redirect request" secondRequest secondRedirectRequest
            let secondRedirectResponseOk ← responseMatches failures
              s!"{label}: the second redirect response" second secondRedirectResponse
            let beyondRaw ← failures.eq s!"{label}: the second raw Location"
              "/beyond" beyondLocation
            let beyondResolvedOk ← failures.eq s!"{label}: the second resolved destination"
              beyond beyondResolved
            let hopLimit ← failures.eq s!"{label}: the hop-limit decision limit" 1 limit
            pure (firstAttemptRequest && firstAttemptNumber && firstAttemptResponseOk
              && firstRedirectRequestOk && firstRedirectResponseOk && withinRaw
              && withinResolvedOk && nextRequest && followed && secondAttemptRequest
              && secondAttemptNumber && secondAttemptResponseOk && secondRedirectRequestOk
              && secondRedirectResponseOk && beyondRaw && beyondResolvedOk && hopLimit)
        | _, _, _ => do
          failures.add s!"{label}: the hop-limit redirect is traced after the second attempt"
            s!"got {seen.size} event(s)"
          pure false
      let caller ←
        match result with
        | .error failure => do
          failures.add s!"{label}: the caller receives the second 302 response" (reprStr failure)
          pure false
        | .ok actual => responseMatches failures s!"{label}: the caller response" second actual
      pure (controls && ordered && caller)
    | .error error, _ => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false
    | _, .error error => do
      failures.add s!"{label}: fixture headers" (reprStr error)
      pure false

def sessionRejectsZeroRetryBudgetBeforeTransportCase : IO Bool :=
  runCase "session-rejects-zero-retry-budget-before-transport" fun failures => do
    let label := "session-rejects-zero-retry-budget-before-transport"
    let received ← IO.mkRef (#[] : Array Request)
    let response : Response := { status := { code := 200 }, body := utf8 "zero-budget" }
    let transport : Http.Session.Transport SessionTestError :=
      { send := fun request => do
          received.modify fun requests => requests.push request
          pure (.ok response) }
    let config : Http.Session.Config SessionTestError :=
      { classify := fun _ => .permanent
        policy := { maxAttempts := 0 }
        sleep := fun _ => pure ()
        jitter := pure 0 }
    let session : Http.Session.Session SessionTestError := { config, transport }
    let request : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/zero-budget" } }
    let _ ← transport.send request
    let captured ← received.get
    let control ←
      match captured[0]? with
      | none => do
        failures.add s!"{label}: the affirmative control captures one request"
          "the transport received no request"
        pure false
      | some capturedRequest => do
        let count ← failures.eq s!"{label}: the affirmative control captures one request"
          1 captured.size
        let method ← failures.eq s!"{label}: the affirmative control method"
          request.method capturedRequest.method
        let url ← failures.eq s!"{label}: the affirmative control URL"
          request.url capturedRequest.url
        pure (count && method && url)
    received.set #[]
    let result ← Http.Session.Session.run session request
    let after ← received.get
    let sends ← failures.eq s!"{label}: the zero retry budget performs no transport send"
      0 after.size
    let typed ←
      match result with
      | .error (.invalidRetryBudget) => pure true
      | .error (.transport error) => do
        failures.add s!"{label}: the caller receives the invalid-retry-budget failure"
          s!"got a transport failure {reprStr error}"
        pure false
      | .error (.unsupportedLocation value) => do
        failures.add s!"{label}: the caller receives the invalid-retry-budget failure"
          s!"got an unsupported-location failure for {reprStr value}"
        pure false
      | .ok actual => do
        failures.add s!"{label}: the caller receives the invalid-retry-budget failure"
          s!"got a response with status {actual.status.code}"
        pure false
    pure (control && sends && typed)

def sessionNormalizesAbsoluteLocationDotSegmentsCase : IO Bool :=
  runCase "session-normalizes-absolute-location-dot-segments" fun failures => do
    let label := "session-normalizes-absolute-location-dot-segments"
    let initial : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/start" } }
    let (requests, _, _, controls) ←
      sessionRedirectObserved failures label initial
        "https://destination.example/a/../target" false
    let expected : Url :=
      { scheme := "https", host := "destination.example", port := none
        path := "/target", query := .empty }
    let next ← sessionExpectNext failures label requests expected
    pure (controls && next)

def sessionNormalizesNetworkPathLocationDotSegmentsCase : IO Bool :=
  runCase "session-normalizes-network-path-location-dot-segments" fun failures => do
    let label := "session-normalizes-network-path-location-dot-segments"
    let initial : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/start" } }
    let (requests, _, _, controls) ←
      sessionRedirectObserved failures label initial
        "//destination.example/a/../target" false
    let expected : Url :=
      { scheme := "https", host := "destination.example", port := none
        path := "/target", query := .empty }
    let next ← sessionExpectNext failures label requests expected
    pure (controls && next)

/-- Every session case. `SessionCheck.lean` runs this group alone, and `run` includes it. -/
def sessionCases : IO Bool := do
  let mut ok := true
  ok := (← sessionForwardsRequestCase) && ok
  ok := (← sessionResolvesRootRelativeLocationCase) && ok
  ok := (← sessionResolvesPathRelativeLocationCase) && ok
  ok := (← sessionKeepsPathRelativeColonAsPathCase) && ok
  ok := (← sessionResolvesNetworkPathLocationCase) && ok
  ok := (← sessionResolvesQueryOnlyLocationCase) && ok
  ok := (← sessionResolvesEmptyLocationCase) && ok
  ok := (← sessionResolvesFragmentOnlyLocationCase) && ok
  ok := (← sessionStripsCrossOriginCredentialsCase) && ok
  ok := (← sessionStopsAtRedirectHopLimitCase) && ok
  ok := (← sessionReturnsFinalResponseCase) && ok
  ok := (← sessionPreservesTypedFailureCase) && ok
  ok := (← sessionFailsOnUnrepresentableLocationCase) && ok
  ok := (← sessionRetriesIdempotentRequestCase) && ok
  ok := (← sessionReopensSourceOnRetryCase) && ok
  ok := (← sessionDoesNotReplayNonIdempotentRequestCase) && ok
  ok := (← sessionTracesAttemptsBeforeRetryCase) && ok
  ok := (← sessionTracesFollowedRedirectCase) && ok
  ok := (← sessionReturnsNonFollowableResponseWithoutRedirectTraceCase) && ok
  ok := (← sessionTracesUnsupportedLocationCase) && ok
  ok := (← sessionTracesHopLimitLocationCase) && ok
  ok := (← sessionRejectsZeroRetryBudgetBeforeTransportCase) && ok
  ok := (← sessionNormalizesAbsoluteLocationDotSegmentsCase) && ok
  ok := (← sessionNormalizesNetworkPathLocationDotSegmentsCase) && ok
  let switchExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  ok := (← switchTakeoverCase switchExecutor) && ok
  pure ok

/-- Every engine and policy case. -/
def run (fixtures : Fixtures) : IO Bool := do
  let mut ok := true
  ok := (← fixedCase fixtures) && ok
  ok := (← chunkedCase fixtures) && ok
  ok := (← closeCase fixtures) && ok
  ok := (← noBodyCase fixtures) && ok
  ok := (← headCase fixtures) && ok
  ok := (← malformedCase fixtures) && ok
  ok := (← preflightCase) && ok
  ok := (← deadlineCase) && ok
  ok := (← redirectRawCase fixtures) && ok
  ok := (← retryCase) && ok
  ok := (← redirectCase) && ok
  ok := (← reuseCase) && ok
  ok := (← w3EngineSwitchCase) && ok
  ok := (← sessionCases) && ok
  pure ok

end SuiteEngine
