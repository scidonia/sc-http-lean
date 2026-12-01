/-
  Engine and policy cases.

  The engine cases drive `Http.Engine.start` and `Http.Engine.step` with the tracked response
  bytes only; no socket, clock, or runtime is involved. They bind fixed, chunked-with-trailer,
  close-delimited, 204/304 and HEAD framing, a malformed response, a request-preflight refusal
  paired with a valid control, the abstract deadline and cancellation inputs, and a raw 302
  response. The policy cases call the pure retry, redirect, and reuse decisions directly.

  The suite does not claim that an adapter drives a retry, redirect, or pooling decision through a
  session. That integration is a named `GAP` case, separate from these raw-response and
  decision-table checks.
-/
import Http.Engine
import Http.Policy.Retry
import Http.Policy.Redirect
import Http.Policy.Reuse
import SuiteReport

open Http
open Http.Wire
open Http.Engine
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
  | .responseHead head => s!"responseHead {head.status.code} {describeHeaders head.headers}"
  | .bodyChunk bytes => s!"bodyChunk {describeBytes bytes}"
  | .trailers fields => s!"trailers {describeHeaders fields}"
  | .complete => "complete"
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
  ok := (← runGapCase "gap-session-decisions"
    "retry, redirect, and pooling are pure decisions or raw responses only; no adapter drives them through a session"
    fun _ => pure true) && ok
  pure ok

end SuiteEngine
