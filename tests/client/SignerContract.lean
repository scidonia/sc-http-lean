/-
  Behavior contract for `Http.Client.Signer` and the `Http.Session` request signer.

  Actor: a client caller holding `Http.Session.Session` values over an injected in-memory
  `Http.Session.Transport` (and scripted `RawStream`/`BodySource` fixtures) and a pure consumer
  holding `Http.Client.Signer` values. No check opens a socket, reaches a peer, reads a real
  clock, or touches the filesystem; `Config.now`, `Config.sleep`, `Config.jitter`, `Config.trace`,
  and `Config.streamTrace` are scripted, and every signer hook and digest callback is pure data.

  Scenario headings:
  - ### SIGN1: per-attempt/per-hop invocation order, context, fresh headers, and trace alignment.
  - ### SIGN2: destination binding, explicit allow, unresolved destination, and cross-origin redirect.
  - ### SIGN3: redirect cross-origin credential stripping before signing over merged profile defaults.
  - ### SIGN4: body views, streaming-fold and precomputed digests, unbufferable refusal, source errors.
  - ### SIGN5: typed signer failures before any request byte, route mapping, and refusal precedence.
  - ### SIGN6: retry/replay gating after transport loss, retryable status, and GOAWAY; re-signing.
  - ### SIGN7: pure `Http.Client.Signer` surface, header merge, and prepared-hop composition.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/client/SignerContract.lean
-/
import Http.Client
import Http.Client.Signer
import Http.Session
import Http.Value
import Http.Policy.Redirect

set_option maxRecDepth 2000

open Http Http.Client Http.Session

namespace SignerContract

/-! ## Reporting and comparison helpers -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkTrue (label : String) (condition : Bool) : IO Bool :=
  if condition then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label "the condition was false"
    pure false

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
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

def utf8 (text : String) : ByteArray := text.toUTF8

def bytesText (bytes : ByteArray) : String :=
  (String.fromUTF8? bytes).getD "<non-utf8>"

def headerFallback : Header := Header.ofValid "X-Fixture-Fallback" "invalid" (by decide)

def hdr (name value : String) : Header :=
  match Header.of? name value with
  | .ok header => header
  | .error _ => headerFallback

def mkHeaders : List (String × String) → Except String (Array Header)
  | [] => .ok #[]
  | (name, value) :: rest =>
      match Header.of? name value with
      | .error error => .error s!"fixture header invalid: {name}={value}: {repr error}"
      | .ok header =>
          match mkHeaders rest with
          | .error error => .error error
          | .ok headers => .ok (#[header] ++ headers)

def headerValue? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def hasHeader (headers : Array Header) (name : String) : Bool :=
  headers.any fun header => header.nameEq name

def renderSeen (headers : Array Header) : String :=
  String.intercalate ";" (headers.toList.map fun header => header.name ++ "=" ++ header.value)

structure ResponseSnap where
  version : Version
  status : Nat
  headers : Array Header
  body : ByteArray
deriving BEq

instance : Repr ResponseSnap :=
  { reprPrec := fun snap _ =>
      repr (snap.version, snap.status, snap.headers, describeBytes snap.body) }

def snapResponse (response : Response) : ResponseSnap :=
  { version := response.version
    status := response.status.code
    headers := response.headers
    body := response.body }

def okResponse (code : Nat := 200) : Response :=
  { status := { code := code } }

def responseWithLocation (code : Nat) (location : String) : Response :=
  { status := { code := code }, headers := #[hdr "Location" location] }

def failureOf? {E α : Type} (result : Except E α) : Option E :=
  match result with
  | .error error => some error
  | .ok _ => none

def responseOf? {E : Type} (result : Except E Response) : Option ResponseSnap :=
  match result with
  | .error _ => none
  | .ok response => some (snapResponse response)

def sourceFailureOf? (result : Except (SourceSendFailure TestError) Response) :
    Option (SourceSendFailure TestError) :=
  failureOf? result

def boundedFailureOf? (result : Except (BoundedFailure (Failure TestError)) Response) :
    Option (BoundedFailure (Failure TestError)) :=
  failureOf? result

def policyFailureOf? {Error : Type}
    (result : Except (StreamPolicyFailure Error) (PolicyStream Error)) :
    Option (StreamPolicyFailure Error) :=
  match result with
  | .error error => some error
  | .ok _ => none

def streamAwaitFailureOf? {Error : Type}
    (result : Except (StreamPolicyFailure Error) Response) :
    Option (StreamPolicyFailure Error) :=
  failureOf? result

/-! ## Fixtures, test error, and scripted transport seams -/

inductive TestError where
  | retryable
  | permanent
  | goAway
deriving Repr, BEq, DecidableEq

def classifyTest : TestError → RetryClass
  | .retryable => .retryable
  | .goAway => .permanent
  | .permanent => .permanent

structure RequestSnap where
  method : Method
  url : Url
  headers : Array Header
  body : ByteArray
  hasSource : Bool
deriving BEq

instance : Repr RequestSnap :=
  { reprPrec := fun snap _ =>
      repr (snap.method, snap.url, snap.headers, describeBytes snap.body,
        snap.hasSource) }

def snap (request : Request) : RequestSnap :=
  { method := request.method
    url := request.url
    headers := request.headers
    body := request.body
    hasSource := request.bodySource.isSome }

def urlA : Url := { scheme := "https", host := "a.example", path := "/a" }
def urlB : Url := { scheme := "https", host := "b.example", path := "/b" }
def urlFtp : Url := { scheme := "ftp", host := "files.example", path := "/" }
def urlNext : Url := { scheme := "https", host := "a.example", path := "/next" }

structure Harness where
  nowRef : IO.Ref Nat
  nowCalls : IO.Ref Nat
  sleeps : IO.Ref (Array Nat)
  jitterCalls : IO.Ref Nat
  traces : IO.Ref (Array (TraceEvent TestError))
  streamTraces : IO.Ref (Array (StreamTraceEvent TestError))

def newHarness (nowStart : Nat := 100) : IO Harness := do
  let nowRef ← IO.mkRef nowStart
  let nowCalls ← IO.mkRef 0
  let sleeps ← IO.mkRef (#[] : Array Nat)
  let jitterCalls ← IO.mkRef 0
  let traces ← IO.mkRef (#[] : Array (TraceEvent TestError))
  let streamTraces ← IO.mkRef (#[] : Array (StreamTraceEvent TestError))
  pure { nowRef, nowCalls, sleeps, jitterCalls, traces, streamTraces }

def Harness.now (h : Harness) : IO Nat := do
  h.nowCalls.modify fun count => count + 1
  let value ← h.nowRef.get
  h.nowRef.set (value + 1)
  pure value

def Harness.sleep (h : Harness) (delayMs : Nat) : IO Unit :=
  h.sleeps.modify fun prior => prior.push delayMs

def Harness.jitter (h : Harness) : IO Nat := do
  h.jitterCalls.modify fun count => count + 1
  pure 0

def Harness.trace (h : Harness) (event : TraceEvent TestError) : IO Unit :=
  h.traces.modify fun prior => prior.push event

def Harness.streamTrace (h : Harness) (event : StreamTraceEvent TestError) : IO Unit :=
  h.streamTraces.modify fun prior => prior.push event

def Harness.config (h : Harness) : Config TestError :=
  { classify := classifyTest
    sleep := h.sleep
    jitter := h.jitter
    trace := h.trace
    streamTrace := h.streamTrace
    now := h.now }

structure Logs where
  sends : IO.Ref (Array RequestSnap)
  boundedSends : IO.Ref (Array RequestSnap)
  sourceSends : IO.Ref (Array RequestSnap)
  rawOpens : IO.Ref (Array RequestSnap)
  rawKinds : IO.Ref (Array StreamKind)
  rawCancels : IO.Ref Nat

def newLogs : IO Logs := do
  let sends ← IO.mkRef (#[] : Array RequestSnap)
  let boundedSends ← IO.mkRef (#[] : Array RequestSnap)
  let sourceSends ← IO.mkRef (#[] : Array RequestSnap)
  let rawOpens ← IO.mkRef (#[] : Array RequestSnap)
  let rawKinds ← IO.mkRef (#[] : Array StreamKind)
  let rawCancels ← IO.mkRef 0
  pure { sends, boundedSends, sourceSends, rawOpens, rawKinds, rawCancels }

structure RawSpec where
  streamId : Option UInt32 := some 1
  awaitOutcome : Except (StreamPolicyFailure TestError) Response := .ok (okResponse 200)
  unprocessed : TestError → Bool := fun _ => false
  messages : List ByteArray := []

def defaultRawSpec : RawSpec := {}

def mkRaw (logs : Logs) (spec : RawSpec) : IO (RawStream TestError) := do
  let pending ← IO.mkRef spec.messages
  pure {
    streamId? := pure (.ok spec.streamId)
    await := pure spec.awaitOutcome
    next? := some do
      let queue ← pending.get
      match queue with
      | [] => pure (.ok none)
      | payload :: rest =>
          pending.set rest
          pure (.ok (some (.message payload)))
    cancel := do
      logs.rawCancels.modify fun count => count + 1
      pure (.ok ())
    deadline := pure (.ok ())
    unprocessed? := spec.unprocessed }

structure ScriptedTransport where
  logs : Logs
  sends : IO.Ref (List (Except TestError Response))
  bounds : IO.Ref (List (Except (BoundedFailure TestError) Response))
  sources : IO.Ref (List (SourceSendResult TestError))
  raws : IO.Ref (List RawSpec)
  hasBounded : Bool := true
  hasSource : Bool := true
  hasStream : Bool := true
  openSourceOnSend : Bool := false

def newQueue {α : Type} (items : List α) : IO (IO.Ref (List α)) :=
  IO.mkRef items

def popList {α : Type} (queue : IO.Ref (List α)) (fallback : α) : IO α := do
  let items ← queue.get
  match items with
  | item :: rest =>
      queue.set rest
      pure item
  | [] => pure fallback

partial def drainReader (reader : BodyReader) : IO Unit := do
  match ← reader.next with
  | .piece _ => drainReader reader
  | .end => pure ()
  | .error _ => pure ()

def drainSource? : Option BodySource → IO Unit
  | none => pure ()
  | some source =>
      try
        let reader ← source.openReader
        drainReader reader
      catch _ => pure ()

def newScripted (hasBounded : Bool := true) (hasSource : Bool := true)
    (hasStream : Bool := true) (openSourceOnSend : Bool := false) :
    IO ScriptedTransport := do
  let logs ← newLogs
  let sends ← newQueue ([] : List (Except TestError Response))
  let bounds ← newQueue ([] : List (Except (BoundedFailure TestError) Response))
  let sources ← newQueue ([] : List (SourceSendResult TestError))
  let raws ← newQueue ([] : List RawSpec)
  pure { logs := logs, sends := sends, bounds := bounds, sources := sources, raws := raws, hasBounded := hasBounded, hasSource := hasSource, hasStream := hasStream, openSourceOnSend := openSourceOnSend }

def buildTransport (scripted : ScriptedTransport) : Transport TestError :=
  { send := fun request => do
      scripted.logs.sends.modify fun prior => prior.push (snap request)
      popList scripted.sends (.error .permanent)
    sendBounded? :=
      if scripted.hasBounded then
        some fun _limit request => do
          scripted.logs.boundedSends.modify fun prior => prior.push (snap request)
          popList scripted.bounds (.error (.error .permanent))
      else none
    sendSource? :=
      if scripted.hasSource then
        some fun request => do
          scripted.logs.sourceSends.modify fun prior => prior.push (snap request)
          if scripted.openSourceOnSend then
            drainSource? request.bodySource
          popList scripted.sources
            { progress := .notStarted, outcome := .error .permanent }
      else none
    openStreamPolicy? :=
      if scripted.hasStream then
        some fun request kind => do
          scripted.logs.rawOpens.modify fun prior => prior.push (snap request)
          scripted.logs.rawKinds.modify fun prior => prior.push kind
          let spec ← popList scripted.raws defaultRawSpec
          let raw ← mkRaw scripted.logs spec
          pure (.ok raw)
      else none
    openStream? := none }

structure RunKit where
  scripted : ScriptedTransport
  h : Harness

def newRunKit (nowStart : Nat := 0) (hasBounded : Bool := true)
    (hasSource : Bool := true) (hasStream : Bool := true)
    (openSourceOnSend : Bool := false) : IO RunKit := do
  let scripted ← newScripted hasBounded hasSource hasStream openSourceOnSend
  let h ← newHarness nowStart
  pure { scripted, h }

def mkSession (transport : Transport TestError) (config : Config TestError) :
    Session TestError :=
  { config := config, transport := transport }

def RunKit.config (kit : RunKit) : Config TestError := kit.h.config

def RunKit.session (kit : RunKit) (config : Config TestError) : Session TestError :=
  mkSession (buildTransport kit.scripted) config

def runWith (kit : RunKit) (config : Config TestError) (request : Request)
    (responses : List (Except TestError Response)) :
    IO (Except (Failure TestError) Response) := do
  kit.scripted.sends.set responses
  Session.run (kit.session config) request

def runBoundedWith (kit : RunKit) (config : Config TestError) (request : Request)
    (responses : List (Except (BoundedFailure TestError) Response)) :
    IO (Except (BoundedFailure (Failure TestError)) Response) := do
  kit.scripted.bounds.set responses
  Session.runWithBodyLimit (kit.session config) request 1024

def runSourceWith (kit : RunKit) (config : Config TestError) (request : Request)
    (results : List (SourceSendResult TestError)) :
    IO (Except (SourceSendFailure TestError) Response) := do
  kit.scripted.sources.set results
  Session.runWithBodySource (kit.session config) request

def openStreamWithKit (kit : RunKit) (config : Config TestError) (request : Request)
    (kind : StreamKind := .awaitOnly) (options : StreamOptions := {})
    (raws : List RawSpec) :
    IO (Except (StreamPolicyFailure TestError) (PolicyStream TestError)) := do
  kit.scripted.raws.set raws
  Session.openStreamWith (kit.session config) request kind options

def streamLegacyFailureOf? {Error : Type}
    (result : Except (StreamFailure Error) (StreamHandle Error)) :
    Option (StreamFailure Error) :=
  failureOf? result

def subscriptionFailureOf? {Error : Type}
    (result : Except (StreamPolicyFailure Error) (SubscriptionHandle Error)) :
    Option (StreamPolicyFailure Error) :=
  failureOf? result

def openLegacyStreamKit (kit : RunKit) (config : Config TestError) (request : Request)
    (raws : List RawSpec) :
    IO (Except (StreamFailure TestError) (StreamHandle TestError)) := do
  kit.scripted.raws.set raws
  Session.openStream (kit.session config) request

def openDuplexKit (kit : RunKit) (config : Config TestError) (request : Request)
    (options : StreamOptions := {}) (raws : List RawSpec) :
    IO (Except (StreamPolicyFailure TestError) (PolicyStream TestError)) := do
  kit.scripted.raws.set raws
  Session.openDuplex (kit.session config) request options

def openSubscriptionKit (kit : RunKit) (config : Config TestError) (request : Request)
    (onMessage : ByteArray → IO Unit) (options : StreamOptions := {})
    (raws : List RawSpec) :
    IO (Except (StreamPolicyFailure TestError) (SubscriptionHandle TestError)) := do
  kit.scripted.raws.set raws
  Session.openSubscription (kit.session config) request onMessage options

def traceAttempts (events : Array (TraceEvent TestError)) : Array (RequestSnap × Nat) :=
  events.filterMap fun event =>
    match event with
    | .attempt request number _ => some (snap request, number)
    | .redirect _ _ _ _ => none

def traceRedirectRequests (events : Array (TraceEvent TestError)) : Array RequestSnap :=
  events.filterMap fun event =>
    match event with
    | .attempt _ _ _ => none
    | .redirect request _ _ _ => some (snap request)

def streamTraceAttempts (events : Array (StreamTraceEvent TestError)) :
    Array (RequestSnap × UInt32) :=
  events.filterMap fun event =>
    match event with
    | .attempt request streamId _ => some (snap request, streamId)

def checkNoAttemptEffects (label : String) (logs : Logs) (h : Harness) : IO Bool := do
  let sends ← logs.sends.get
  let bounded ← logs.boundedSends.get
  let sourceSends ← logs.sourceSends.get
  let rawOpens ← logs.rawOpens.get
  let traces ← h.traces.get
  let streamTraces ← h.streamTraces.get
  let sleeps ← h.sleeps.get
  let a ← checkEq s!"{label}: zero transport sends" 0 sends.size
  let b ← checkEq s!"{label}: zero bounded sends" 0 bounded.size
  let c ← checkEq s!"{label}: zero source sends" 0 sourceSends.size
  let d ← checkEq s!"{label}: zero raw opens" 0 rawOpens.size
  let e ← checkEq s!"{label}: zero trace events" 0 traces.size
  let f ← checkEq s!"{label}: zero streamTrace events" 0 streamTraces.size
  let g ← checkEq s!"{label}: zero sleeps" (#[] : Array Nat) sleeps
  pure (a && b && c && d && e && f && g)

structure SourceFixture where
  source : BodySource
  opens : IO.Ref Nat
  pulls : IO.Ref (Array String)

def makeSource (pieces : List (Except String ByteArray))
    (openThrows : Option String := none) (nextThrows : Option String := none) :
    IO SourceFixture := do
  let opens ← IO.mkRef 0
  let pulls ← IO.mkRef (#[] : Array String)
  let source : BodySource := {
    openReader := do
      opens.modify fun count => count + 1
      match openThrows with
      | some message => throw (IO.userError message)
      | none =>
          let remaining ← IO.mkRef pieces
          pure {
            next := do
              match nextThrows with
              | some message =>
                  pulls.modify fun prior => prior.push s!"throw:{message}"
                  throw (IO.userError message)
              | none =>
                  let pending ← remaining.get
                  match pending with
                  | [] =>
                      pulls.modify fun prior => prior.push "end"
                      pure (.end : BodyRead)
                  | observation :: rest =>
                      remaining.set rest
                      match observation with
                      | .ok bytes =>
                          pulls.modify fun prior => prior.push s!"piece:{bytesText bytes}"
                          pure (.piece bytes : BodyRead)
                      | .error detail =>
                          pulls.modify fun prior => prior.push s!"error:{detail}"
                          pure (.error detail : BodyRead)
          } }
  pure { source, opens, pulls }

def requestWithSource (url : Url) (fixture : SourceFixture)
    (headers : Array Header := #[]) (method : Method := .get) : Request :=
  { method := method, url := url, headers := headers, body := ByteArray.empty,
    bodySource := some fixture.source }

def bodyKindText : SignerBody → String
  | .empty => "empty"
  | .whole _ => "whole"
  | .streaming none => "streaming-none"
  | .streaming (some _) => "streaming-digest"

def digestOriginText : DigestOrigin → String
  | .precomputed => "precomputed"
  | .streaming => "streaming"

def bodySummary : SignerBody → String
  | .empty => "empty"
  | .whole bytes => s!"whole:{bytesText bytes}"
  | .streaming none => "streaming:none"
  | .streaming (some digest) =>
      s!"streaming:{digestOriginText digest.origin}:{digest.algorithm}:{bytesText digest.value}"

def bodyHook (_context : SignerContext) (request : SignerRequest) :
    Except String (Array Header) :=
  match request.body with
  | .empty =>
      mkHeaders [
        ("X-Body-Kind", "empty"),
        ("X-Digest-Origin", "none"),
        ("X-Digest-Algorithm", ""),
        ("X-Digest-Value", "")
      ]
  | .whole bytes =>
      mkHeaders [
        ("X-Body-Kind", "whole"),
        ("X-Digest-Origin", "none"),
        ("X-Digest-Algorithm", ""),
        ("X-Digest-Value", bytesText bytes)
      ]
  | .streaming none =>
      mkHeaders [
        ("X-Body-Kind", "streaming"),
        ("X-Digest-Origin", "none"),
        ("X-Digest-Algorithm", ""),
        ("X-Digest-Value", "")
      ]
  | .streaming (some digest) =>
      mkHeaders [
        ("X-Body-Kind", "streaming"),
        ("X-Digest-Origin", digestOriginText digest.origin),
        ("X-Digest-Algorithm", digest.algorithm),
        ("X-Digest-Value", bytesText digest.value)
      ]

def concatFold : StreamingDigest :=
  { algorithm := "fold"
    initial := utf8 "S"
    update := fun accumulator piece => accumulator ++ piece
    finish := fun accumulator => utf8 "F:" ++ accumulator }

def defaultBodyHookSigner (destination : SignerDestination) : RequestSigner :=
  { destination := destination, sign := bodyHook }

/-! ### SIGN1 — Per-attempt/per-hop invocation order, context, and fresh headers -/

def sign1Hook (context : SignerContext) (request : SignerRequest) :
    Except String (Array Header) := do
  let sawAttempt := if hasHeader request.headers "X-Sign-Attempt" then "yes" else "no"
  let sawHop := if hasHeader request.headers "X-Sign-Hop" then "yes" else "no"
  let nonce := s!"a{context.attempt}-h{context.hop}-t{context.timestampMs}"
  mkHeaders [
    ("X-Sign-Attempt", toString context.attempt),
    ("X-Sign-Hop", toString context.hop),
    ("X-Sign-Ts", toString context.timestampMs),
    ("X-Sign-Nonce", nonce),
    ("X-Sign-Saw-Sign-Attempt", sawAttempt),
    ("X-Sign-Saw-Sign-Hop", sawHop),
    ("X-Sign-Seen", renderSeen request.headers)
  ]

def checkSign1 : IO Bool := do
  match Origin.ofUrl? urlA with
  | none => do
      reportFailure "SIGN1: fixture origin" "urlA has no canonical origin"
      pure false
  | some originA => do
      let mut ok := true
      let kit ← newRunKit 100
      let signer : RequestSigner :=
        { destination := .bound originA, allowRetry := true, sign := sign1Hook }
      let policy : Http.Policy.Retry.Policy Nat :=
        { maxAttempts := 2, initialDelayMs := 5, maxDelayMs := 50, multiplier := 2,
          jitterCapMs := 0, retryableCodes := [] }
      let config : Config TestError :=
        { kit.config with policy := policy, signer := some signer }
      let request : Request :=
        { method := .get, url := urlA, headers := #[hdr "X-Base" "base"] }
      let result ← runWith kit config request
        [.error .retryable, .ok (responseWithLocation 302 "/next"), .ok (okResponse 200)]
      ok := (← checkEq "SIGN1: retry then same-origin redirect returns the final 200"
        (some (snapResponse (okResponse 200))) (responseOf? result)) && ok
      let sends ← kit.scripted.logs.sends.get
      ok := (← checkEq "SIGN1: transport sees three sends (retry, redirect, final)" 3 sends.size)
        && ok
      ok := (← checkEq "SIGN1: now is sampled once per signing call" 3
        (← kit.h.nowCalls.get)) && ok
      ok := (← checkEq "SIGN1: one retry delay is recorded" #[5] (← kit.h.sleeps.get)) && ok
      match sends.toList with
      | [req0, req1, req2] => do
          ok := (← checkEq "SIGN1: attempt 1 hop 0 signer header"
            (some "1") (headerValue? req0.headers "X-Sign-Attempt")) && ok
          ok := (← checkEq "SIGN1: attempt 1 hop 0 hop header"
            (some "0") (headerValue? req0.headers "X-Sign-Hop")) && ok
          ok := (← checkEq "SIGN1: attempt 1 hop 0 timestamp header"
            (some "100") (headerValue? req0.headers "X-Sign-Ts")) && ok
          ok := (← checkEq "SIGN1: attempt 1 hop 0 nonce header"
            (some "a1-h0-t100") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN1: hook sees no prior signer attempt header on attempt 1"
            (some "no") (headerValue? req0.headers "X-Sign-Saw-Sign-Attempt")) && ok
          ok := (← checkEq "SIGN1: hook sees no prior signer hop header on attempt 1"
            (some "no") (headerValue? req0.headers "X-Sign-Saw-Sign-Hop")) && ok
          ok := (← checkEq "SIGN1: hook sees the base request headers"
            (some "X-Base=base") (headerValue? req0.headers "X-Sign-Seen")) && ok
          ok := (← checkEq "SIGN1: retry attempt 2 keeps hop 0"
            (some "0") (headerValue? req1.headers "X-Sign-Hop")) && ok
          ok := (← checkEq "SIGN1: retry attempt 2 has attempt number 2"
            (some "2") (headerValue? req1.headers "X-Sign-Attempt")) && ok
          ok := (← checkEq "SIGN1: retry attempt 2 samples the next timestamp"
            (some "101") (headerValue? req1.headers "X-Sign-Ts")) && ok
          ok := (← checkEq "SIGN1: retry attempt 2 hook sees no attempt 1 header"
            (some "no") (headerValue? req1.headers "X-Sign-Saw-Sign-Attempt")) && ok
          ok := (← checkEq "SIGN1: retry attempt 2 hook sees the base headers"
            (some "X-Base=base") (headerValue? req1.headers "X-Sign-Seen")) && ok
          ok := (← checkEq "SIGN1: redirect hop 1 resets attempt to 1"
            (some "1") (headerValue? req2.headers "X-Sign-Attempt")) && ok
          ok := (← checkEq "SIGN1: redirect hop 1 carries hop number 1"
            (some "1") (headerValue? req2.headers "X-Sign-Hop")) && ok
          ok := (← checkEq "SIGN1: redirect hop 1 samples the third timestamp"
            (some "102") (headerValue? req2.headers "X-Sign-Ts")) && ok
          ok := (← checkEq "SIGN1: hop 1 hook sees no signer attempt header from hop 0"
            (some "no") (headerValue? req2.headers "X-Sign-Saw-Sign-Attempt")) && ok
          ok := (← checkEq "SIGN1: hop 1 hook sees no signer hop header from hop 0"
            (some "no") (headerValue? req2.headers "X-Sign-Saw-Sign-Hop")) && ok
          ok := (← checkEq "SIGN1: hop 1 hook sees only the base request headers"
            (some "X-Base=base") (headerValue? req2.headers "X-Sign-Seen")) && ok
          ok := (← checkEq "SIGN1: hop 1 request carries the resolved next URL"
            urlNext req2.url) && ok
          ok := (← checkTrue "SIGN1: hop 1 request contains no attempt 1 signature value"
            (!(req2.headers.any fun header =>
              header.value == "a1-h0-t100" || header.value == "a2-h0-t101"))) && ok
          let traces ← kit.h.traces.get
          ok := (← checkEq "SIGN1: trace attempt requests and numbers align with sends"
            (#[(req0, 1), (req1, 2), (req2, 1)] : Array (RequestSnap × Nat))
            (traceAttempts traces)) && ok
          ok := (← checkEq "SIGN1: trace redirect carries the signed request that produced it"
            #[req1] (traceRedirectRequests traces)) && ok
      | _ => do
          reportFailure "SIGN1: transport request capture" "expected exactly three sends"
          ok := false

      -- No-signer control: Config.now is never sampled and the exact headers survive.
      let kitNo ← newRunKit 0
      let noConfig : Config TestError := kitNo.config
      let resultNo ← runWith kitNo noConfig request [.ok (okResponse 200)]
      ok := (← checkEq "SIGN1: no-signer control returns the response"
        (some (snapResponse (okResponse 200))) (responseOf? resultNo)) && ok
      ok := (← checkEq "SIGN1: no-signer control samples now zero times" 0
        (← kitNo.h.nowCalls.get)) && ok
      let noSends ← kitNo.scripted.logs.sends.get
      ok := (← checkEq "SIGN1: no-signer control sends exactly once" 1 noSends.size) && ok
      let noTraces ← kitNo.h.traces.get
      match noSends.toList with
      | [noReq] => do
          ok := (← checkTrue "SIGN1: no-signer control sends the exact legacy headers"
            (noReq.headers == #[hdr "X-Base" "base"])) && ok
          ok := (← checkEq "SIGN1: no-signer control records one trace attempt"
            (#[(noReq, 1)] : Array (RequestSnap × Nat)) (traceAttempts noTraces)) && ok
      | _ => do
          reportFailure "SIGN1: no-signer control capture" "expected exactly one send"
          ok := false

      -- Stream trace carries the signed request.
      let kitStream ← newRunKit 200
      let streamConfig : Config TestError :=
        { kitStream.config with signer := some signer }
      let rawSpec : RawSpec :=
        { streamId := some 7, awaitOutcome := .ok (okResponse 200) }
      let openResult ← openStreamWithKit kitStream streamConfig request .awaitOnly {} [rawSpec]
      match openResult with
      | .error failure => do
          reportFailure "SIGN1: stream open with a valid signer"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN1: stream await returns the response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          ok := (← checkEq "SIGN1: stream signing samples now once" 1
            (← kitStream.h.nowCalls.get)) && ok
          let rawOpens ← kitStream.scripted.logs.rawOpens.get
          let streamTraces ← kitStream.h.streamTraces.get
          match rawOpens.toList with
          | [streamReq] => do
              ok := (← checkEq "SIGN1: stream request attempt header"
                (some "1") (headerValue? streamReq.headers "X-Sign-Attempt")) && ok
              ok := (← checkEq "SIGN1: stream request hop header"
                (some "0") (headerValue? streamReq.headers "X-Sign-Hop")) && ok
              ok := (← checkEq "SIGN1: stream request timestamp header"
                (some "200") (headerValue? streamReq.headers "X-Sign-Ts")) && ok
              ok := (← checkEq "SIGN1: stream trace carries the signed request and stream id"
                (#[(streamReq, 7)] : Array (RequestSnap × UInt32))
                (streamTraceAttempts streamTraces)) && ok
              ok := (← checkEq "SIGN1: stream trace request equals the raw-open signed request"
                (#[streamReq] : Array RequestSnap)
                ((streamTraceAttempts streamTraces).map Prod.fst)) && ok
              ok := (← checkEq "SIGN1: stream route does not emit whole-route trace attempts" 0
                (traceAttempts (← kitStream.h.traces.get)).size) && ok
          | _ => do
              reportFailure "SIGN1: stream raw open capture" "expected exactly one raw open"
              ok := false
      pure ok

/-! ### SIGN2 — Destination binding, explicit allow, unresolved destination, and cross-origin redirect -/

def destOK : Except SignerFailure Unit → Bool
  | .ok () => true
  | .error _ => false

def destError? : Except SignerFailure Unit → Option SignerFailure
  | .error error => some error
  | .ok () => none

def checkSign2 : IO Bool := do
  match Origin.ofUrl? urlA, Origin.ofUrl? urlB with
  | some originA, some originB => do
      let mut ok := true
      let calledHook : SignerContext → SignerRequest → Except String (Array Header) :=
        fun _ _ => .error "called"
      let boundSigner : RequestSigner :=
        { destination := .bound originA, sign := calledHook }
      let anySignerPure : RequestSigner :=
        { destination := .any, sign := fun _ _ => mkHeaders [("X-Signed", "yes")] }
      let requestA : Request := { url := urlA }
      let requestB : Request := { url := urlB }
      let requestFtp : Request := { url := urlFtp }

      ok := (← checkTrue "SIGN2: checkDestination accepts a matching bound origin"
        (destOK (RequestSigner.checkDestination boundSigner requestA))) && ok
      ok := (← checkEq "SIGN2: checkDestination refuses a foreign bound origin"
        (some (.wrongDestination originA originB))
        (destError? (RequestSigner.checkDestination boundSigner requestB))) && ok
      ok := (← checkEq "SIGN2: checkDestination refuses an unresolved URL under bound"
        (some (.unresolvedDestination urlFtp))
        (destError? (RequestSigner.checkDestination boundSigner requestFtp))) && ok
      ok := (← checkTrue "SIGN2: checkDestination allows a foreign origin under .any"
        (destOK (RequestSigner.checkDestination anySignerPure requestB))) && ok
      ok := (← checkEq "SIGN2: checkDestination still refuses an unresolved URL under .any"
        (some (.unresolvedDestination urlFtp))
        (destError? (RequestSigner.checkDestination anySignerPure requestFtp))) && ok

      -- Foreign destination over Session.run: typed refusal, zero sends, hook not called.
      let kitWrong ← newRunKit 0
      let resultWrong ← runWith kitWrong
        { kitWrong.config with signer := some boundSigner } requestB [.ok (okResponse 200)]
      ok := (← checkEq "SIGN2: foreign destination returns typed wrongDestination"
        (some (.signer (.wrongDestination originA originB)))
        (failureOf? resultWrong)) && ok
      ok := (← checkEq "SIGN2: foreign destination performs zero transport sends" 0
        (← (kitWrong.scripted.logs.sends.get)).size) && ok
      ok := (← checkEq "SIGN2: foreign destination records zero trace events" 0
        (← kitWrong.h.traces.get).size) && ok

      -- Unresolved destination over Session.run.
      let kitFtp ← newRunKit 0
      let resultFtp ← runWith kitFtp
        { kitFtp.config with signer := some boundSigner } requestFtp [.ok (okResponse 200)]
      ok := (← checkEq "SIGN2: unresolved URL returns typed unresolvedDestination"
        (some (.signer (.unresolvedDestination urlFtp)))
        (failureOf? resultFtp)) && ok
      ok := (← checkEq "SIGN2: unresolved destination performs zero transport sends" 0
        (← (kitFtp.scripted.logs.sends.get)).size) && ok

      -- Cross-origin redirect under .bound fails on the next hop before sending it.
      let redirectHook : SignerContext → SignerRequest → Except String (Array Header) :=
        fun context request =>
          if request.url.host.toLower == "b.example" then .error "called"
          else mkHeaders [("X-Sign-Call", s!"a{context.attempt}-h{context.hop}")]
      let redirectSigner : RequestSigner :=
        { destination := .bound originA, sign := redirectHook }
      let kitRedirect ← newRunKit 0
      let resultRedirect ← runWith kitRedirect
        { kitRedirect.config with signer := some redirectSigner } requestA
        [.ok (responseWithLocation 302 "https://b.example/next"), .ok (okResponse 200)]
      ok := (← checkEq "SIGN2: cross-origin redirect under .bound fails with wrongDestination"
        (some (.signer (.wrongDestination originA originB)))
        (failureOf? resultRedirect)) && ok
      let redirectSends ← kitRedirect.scripted.logs.sends.get
      ok := (← checkEq "SIGN2: cross-origin redirect sends hop 0 exactly once" 1
        redirectSends.size) && ok
      match redirectSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN2: hop 0 was signed before the refused next hop"
            (some "a1-h0") (headerValue? req0.headers "X-Sign-Call")) && ok
          ok := (← checkEq "SIGN2: trace records only hop 0 attempt"
            (#[(req0, 1)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitRedirect.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN2: cross-origin redirect capture" "expected exactly one send"
          ok := false

      -- Explicit .any allows a foreign origin and runs the hook.
      let anySigner : RequestSigner :=
        { destination := .any,
          sign := fun _ request =>
            mkHeaders [("X-Signed", "yes"), ("X-Sign-Saw-Host", request.url.host)] }
      let kitAny ← newRunKit 0
      let resultAny ← runWith kitAny
        { kitAny.config with signer := some anySigner } requestB [.ok (okResponse 200)]
      ok := (← checkEq "SIGN2: .any signs a foreign destination and returns the response"
        (some (snapResponse (okResponse 200))) (responseOf? resultAny)) && ok
      let anySends ← kitAny.scripted.logs.sends.get
      ok := (← checkEq "SIGN2: .any positive control performs one send" 1 anySends.size) && ok
      match anySends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN2: .any hook ran on the foreign request"
            (some "yes") (headerValue? req0.headers "X-Signed")) && ok
          ok := (← checkEq "SIGN2: .any hook saw the foreign destination host"
            (some "b.example") (headerValue? req0.headers "X-Sign-Saw-Host")) && ok
      | _ => do
          reportFailure "SIGN2: .any capture" "expected exactly one send"
          ok := false
      pure ok
  | _, _ => do
      reportFailure "SIGN2: fixture origins" "urlA or urlB has no canonical origin"
      pure false

/-! ### SIGN3 — Redirect cross-origin credential stripping before signing over profile defaults -/

def credentialHook (_context : SignerContext) (request : SignerRequest) :
    Except String (Array Header) :=
  let sawAuth := if hasHeader request.headers "Authorization" then "present" else "absent"
  let sawCookie := if hasHeader request.headers "Cookie" then "present" else "absent"
  let sawProxy := if hasHeader request.headers "Proxy-Authorization" then "present" else "absent"
  mkHeaders [
    ("Authorization", "signed-for-destination"),
    ("X-Saw-Authorization", sawAuth),
    ("X-Saw-Cookie", sawCookie),
    ("X-Saw-Proxy-Authorization", sawProxy),
    ("X-Seen-Headers", renderSeen request.headers)
  ]

def checkSign3 : IO Bool := do
  let mut ok := true
  let profile : Profile :=
    { defaultHeaders :=
        #[hdr "Authorization" "Bearer dflt", hdr "Cookie" "sid=alpha",
          hdr "X-Trace" "keep-default"]
      auth := some (.bearer "profile-token")
      overrides :=
        #[hdr "proxy-authorization" "Basic proxy-override", hdr "X-Override" "keep-override"] }
  let requestHeaders : Array Header :=
    #[hdr "cOoKiE" "req=1", hdr "X-Request" "keep-req"]
  let sameSeen :=
    "Authorization=Bearer profile-token;cOoKiE=req=1;proxy-authorization=Basic proxy-override;X-Override=keep-override;X-Request=keep-req;X-Trace=keep-default"
  let crossSeen := "X-Override=keep-override;X-Request=keep-req;X-Trace=keep-default"
  let pairs : List (String × Url × Url × String) := [
    ("host-case-same", urlA,
      { scheme := "https", host := "A.EXAMPLE", path := "/same-host" },
      "https://A.EXAMPLE/same-host"),
    ("default-port-same", urlA,
      { scheme := "https", host := "a.example", port := some 443, path := "/same-port" },
      "https://a.example:443/same-port"),
    ("host-cross", urlA, urlB, "https://b.example/next"),
    ("scheme-cross", urlA,
      { scheme := "http", host := "a.example", path := "/next" },
      "http://a.example/next"),
    ("port-cross", urlA,
      { scheme := "https", host := "a.example", port := some 8443, path := "/next" },
      "https://a.example:8443/next")
  ]
  for (pairName, sourceUrl, destUrl, location) in pairs do
    let kit ← newRunKit 10
    let signer : RequestSigner := { destination := .any, sign := credentialHook }
    let config : Config TestError :=
      { kit.config with profile := some profile, signer := some signer }
    let request : Request := { url := sourceUrl, headers := requestHeaders }
    let result ← runWith kit config request
      [.ok (responseWithLocation 302 location), .ok (okResponse 200)]
    ok := (← checkEq s!"SIGN3 {pairName}: final response is 200"
      (some (snapResponse (okResponse 200))) (responseOf? result)) && ok
    let sameOrigin := Http.Policy.Redirect.sameOrigin sourceUrl destUrl
    let expectedSaw := if sameOrigin then "present" else "absent"
    let sends ← kit.scripted.logs.sends.get
    ok := (← checkEq s!"SIGN3 {pairName}: redirect hop sends twice" 2 sends.size) && ok
    match sends.toList with
    | [req0, req1] => do
        -- Hop 0 outgoing request carries the credential positive control and signed auth.
        ok := (← checkEq s!"SIGN3 {pairName}: hop 0 outgoing Authorization is the signer value"
          (some "signed-for-destination")
          (headerValue? req0.headers "Authorization")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 0 outgoing Cookie positive control"
          (some "req=1") (headerValue? req0.headers "Cookie")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 0 outgoing Proxy-Authorization positive control"
          (some "Basic proxy-override")
          (headerValue? req0.headers "Proxy-Authorization")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 0 hook saw Authorization"
          (some "present") (headerValue? req0.headers "X-Saw-Authorization")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 0 hook saw Cookie"
          (some "present") (headerValue? req0.headers "X-Saw-Cookie")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 0 hook saw Proxy-Authorization"
          (some "present") (headerValue? req0.headers "X-Saw-Proxy-Authorization")) && ok

        -- Hop 1 hook credential presence equals Redirect.sameOrigin(source, destination).
        let sawAuth := headerValue? req1.headers "X-Saw-Authorization" == some "present"
        let sawCookie := headerValue? req1.headers "X-Saw-Cookie" == some "present"
        let sawProxy := headerValue? req1.headers "X-Saw-Proxy-Authorization" == some "present"
        let hookSawCredential := sawAuth && sawCookie && sawProxy
        ok := (← checkEq s!"SIGN3 {pairName}: hookSawCredential equals Redirect.sameOrigin"
          sameOrigin hookSawCredential) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 hook sees Authorization iff same-origin"
          (some expectedSaw) (headerValue? req1.headers "X-Saw-Authorization")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 hook sees Cookie iff same-origin"
          (some expectedSaw) (headerValue? req1.headers "X-Saw-Cookie")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 hook sees Proxy-Authorization iff same-origin"
          (some expectedSaw) (headerValue? req1.headers "X-Saw-Proxy-Authorization")) && ok
        let seenExpected := if sameOrigin then sameSeen else crossSeen
        ok := (← checkEq s!"SIGN3 {pairName}: exact hook-seen header array"
          (some seenExpected) (headerValue? req1.headers "X-Seen-Headers")) && ok
        if pairName == "host-case-same" then do
          ok := (← checkEq "SIGN3: exact same-origin hook-seen header array captured"
            (some sameSeen) (headerValue? req1.headers "X-Seen-Headers")) && ok
        if pairName == "host-cross" then do
          ok := (← checkEq "SIGN3: exact cross-origin hook-seen header array captured"
            (some crossSeen) (headerValue? req1.headers "X-Seen-Headers")) && ok
        -- Signer's new Authorization appears on every hop, and non-credential defaults remain.
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 signer Authorization appears outgoing"
          (some "signed-for-destination")
          (headerValue? req1.headers "Authorization")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 non-credential X-Trace remains"
          (some "keep-default") (headerValue? req1.headers "X-Trace")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 non-credential X-Override remains"
          (some "keep-override") (headerValue? req1.headers "X-Override")) && ok
        ok := (← checkEq s!"SIGN3 {pairName}: hop 1 non-credential X-Request remains"
          (some "keep-req") (headerValue? req1.headers "X-Request")) && ok
        if sameOrigin then do
          ok := (← checkEq s!"SIGN3 {pairName}: same-origin outgoing retains Cookie"
            (some "req=1") (headerValue? req1.headers "Cookie")) && ok
          ok := (← checkEq s!"SIGN3 {pairName}: same-origin outgoing retains Proxy-Authorization"
            (some "Basic proxy-override")
            (headerValue? req1.headers "Proxy-Authorization")) && ok
        else do
          ok := (← checkTrue s!"SIGN3 {pairName}: cross-origin outgoing strips Cookie"
            (!hasHeader req1.headers "Cookie")) && ok
          ok := (← checkTrue
            s!"SIGN3 {pairName}: cross-origin outgoing strips Proxy-Authorization"
            (!hasHeader req1.headers "Proxy-Authorization")) && ok
    | _ => do
        reportFailure s!"SIGN3 {pairName}: redirect capture" "expected exactly two sends"
        ok := false
  pure ok

/-! ### SIGN4 — Body views, streaming-fold and precomputed digests, unbufferable refusal, source errors -/

def checkSign4 : IO Bool := do
  match Origin.ofUrl? urlA with
  | none => do
      reportFailure "SIGN4: fixture origin" "urlA has no canonical origin"
      pure false
  | some originA => do
      let mut ok := true
      let wholeSigner : RequestSigner := defaultBodyHookSigner (.bound originA)

      -- No body -> SignerBody.empty.
      let kitEmpty ← newRunKit 0
      let resultEmpty ← runWith kitEmpty
        { kitEmpty.config with signer := some wholeSigner } { url := urlA }
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: request without a body returns a response"
        (some (snapResponse (okResponse 200))) (responseOf? resultEmpty)) && ok
      let emptySends ← kitEmpty.scripted.logs.sends.get
      match emptySends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: no body exposes SignerBody.empty"
            (some "empty") (headerValue? req0.headers "X-Body-Kind")) && ok
          ok := (← checkEq "SIGN4: empty body has no digest origin"
            (some "none") (headerValue? req0.headers "X-Digest-Origin")) && ok
      | _ => do
          reportFailure "SIGN4: empty body capture" "expected exactly one send"
          ok := false

      -- Whole body -> SignerBody.whole.
      let kitWhole ← newRunKit 0
      let wholeRequest : Request :=
        { method := .get, url := urlA, body := utf8 "WHOLE" }
      let resultWhole ← runWith kitWhole
        { kitWhole.config with signer := some wholeSigner } wholeRequest
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: whole body returns a response"
        (some (snapResponse (okResponse 200))) (responseOf? resultWhole)) && ok
      let wholeSends ← kitWhole.scripted.logs.sends.get
      match wholeSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: whole body exposes SignerBody.whole"
            (some "whole") (headerValue? req0.headers "X-Body-Kind")) && ok
          ok := (← checkEq "SIGN4: whole body carries the exact bytes"
            (some "WHOLE") (headerValue? req0.headers "X-Digest-Value")) && ok
          ok := (← checkEq "SIGN4: whole body has no digest origin"
            (some "none") (headerValue? req0.headers "X-Digest-Origin")) && ok
      | _ => do
          reportFailure "SIGN4: whole body capture" "expected exactly one send"
          ok := false

      -- .wholeBytes accepts a whole body as a positive control.
      let wholeBytesWholeSigner : RequestSigner :=
        { destination := .bound originA, bodyRequirement := .wholeBytes, sign := bodyHook }
      let kitWholeBytesWhole ← newRunKit 0
      let resultWholeBytesWhole ← runWith kitWholeBytesWhole
        { kitWholeBytesWhole.config with signer := some wholeBytesWholeSigner } wholeRequest
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: .wholeBytes accepts a whole body"
        (some (snapResponse (okResponse 200))) (responseOf? resultWholeBytesWhole)) && ok

      -- Precomputed digest wins, normalizes origin to .precomputed, and opens no source.
      let sourcePre ← makeSource [.ok (utf8 "ab"), .ok (utf8 "cd")]
      let preSigner : RequestSigner :=
        { destination := .bound originA
          bodyRequirement := .wholeOrDigest
          precomputedDigest? := fun _ =>
            some { algorithm := "pre", value := utf8 "pre:xyz", origin := .streaming }
          streamingDigest? := some concatFold
          sign := bodyHook }
      let kitPre ← newRunKit 0
      let resultPre ← runWith kitPre
        { kitPre.config with signer := some preSigner } (requestWithSource urlA sourcePre)
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: precomputed digest returns a response"
        (some (snapResponse (okResponse 200))) (responseOf? resultPre)) && ok
      let preSends ← kitPre.scripted.logs.sends.get
      match preSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: precomputed digest exposes streaming view"
            (some "streaming") (headerValue? req0.headers "X-Body-Kind")) && ok
          ok := (← checkEq "SIGN4: precomputed digest normalizes origin to precomputed"
            (some "precomputed") (headerValue? req0.headers "X-Digest-Origin")) && ok
          ok := (← checkEq "SIGN4: precomputed digest carries the algorithm"
            (some "pre") (headerValue? req0.headers "X-Digest-Algorithm")) && ok
          ok := (← checkEq "SIGN4: precomputed digest carries the exact value"
            (some "pre:xyz") (headerValue? req0.headers "X-Digest-Value")) && ok
      | _ => do
          reportFailure "SIGN4: precomputed digest capture" "expected exactly one send"
          ok := false
      ok := (← checkEq "SIGN4: precomputed digest opens zero source cursors" 0
        (← sourcePre.opens.get)) && ok
      ok := (← checkEq "SIGN4: precomputed digest runs no fold pulls"
        (#[] : Array String) (← sourcePre.pulls.get)) && ok

      -- Streaming fold over two pieces yields F:Sabcd with one ordered cursor.
      let sourceFold ← makeSource [.ok (utf8 "ab"), .ok (utf8 "cd")]
      let foldSigner : RequestSigner :=
        { destination := .bound originA, streamingDigest? := some concatFold, sign := bodyHook }
      let kitFold ← newRunKit 0
      let resultFold ← runWith kitFold
        { kitFold.config with signer := some foldSigner } (requestWithSource urlA sourceFold)
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: streaming-fold digest returns a response"
        (some (snapResponse (okResponse 200))) (responseOf? resultFold)) && ok
      let foldSends ← kitFold.scripted.logs.sends.get
      match foldSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: streaming fold exposes streaming view"
            (some "streaming") (headerValue? req0.headers "X-Body-Kind")) && ok
          ok := (← checkEq "SIGN4: streaming fold marks origin streaming"
            (some "streaming") (headerValue? req0.headers "X-Digest-Origin")) && ok
          ok := (← checkEq "SIGN4: streaming fold copies the algorithm"
            (some "fold") (headerValue? req0.headers "X-Digest-Algorithm")) && ok
          ok := (← checkEq "SIGN4: streaming fold exact digest for two pieces"
            (some "F:Sabcd") (headerValue? req0.headers "X-Digest-Value")) && ok
      | _ => do
          reportFailure "SIGN4: streaming fold capture" "expected exactly one send"
          ok := false
      ok := (← checkEq "SIGN4: streaming fold opens exactly one source cursor" 1
        (← sourceFold.opens.get)) && ok
      ok := (← checkEq "SIGN4: streaming fold pulls pieces in order"
        (#["piece:ab", "piece:cd", "end"] : Array String) (← sourceFold.pulls.get)) && ok

      -- Empty source yields finish initial and one ordered cursor.
      let sourceEmpty ← makeSource []
      let kitFoldEmpty ← newRunKit 0
      let resultFoldEmpty ← runWith kitFoldEmpty
        { kitFoldEmpty.config with signer := some foldSigner }
        (requestWithSource urlA sourceEmpty) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: empty source fold returns a response"
        (some (snapResponse (okResponse 200))) (responseOf? resultFoldEmpty)) && ok
      let foldEmptySends ← kitFoldEmpty.scripted.logs.sends.get
      match foldEmptySends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: empty source fold exact digest"
            (some "F:S") (headerValue? req0.headers "X-Digest-Value")) && ok
          ok := (← checkEq "SIGN4: empty source fold marks origin streaming"
            (some "streaming") (headerValue? req0.headers "X-Digest-Origin")) && ok
      | _ => do
          reportFailure "SIGN4: empty source fold capture" "expected exactly one send"
          ok := false
      ok := (← checkEq "SIGN4: empty source fold opens one cursor" 1
        (← sourceEmpty.opens.get)) && ok
      ok := (← checkEq "SIGN4: empty source fold pulls end once"
        (#["end"] : Array String) (← sourceEmpty.pulls.get)) && ok

      -- Streaming body with no digest: .wholeOrDigest refuses before hook and source open.
      let sourceNoDigest ← makeSource [.ok (utf8 "ab")]
      let refuseSigner : RequestSigner :=
        { destination := .bound originA, sign := fun _ _ => .error "called" }
      let kitNoDigest ← newRunKit 0
      let resultNoDigest ← runWith kitNoDigest
        { kitNoDigest.config with signer := some refuseSigner }
        (requestWithSource urlA sourceNoDigest) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: .wholeOrDigest refuses streaming none with unbufferableBody"
        (some (.signer .unbufferableBody)) (failureOf? resultNoDigest)) && ok
      ok := (← checkEq "SIGN4: streaming-none refusal performs zero sends" 0
        (← kitNoDigest.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN4: streaming-none refusal opens zero sources" 0
        (← sourceNoDigest.opens.get)) && ok

      -- .any accepts a streaming view with no digest and runs the hook.
      let anyStreamSigner : RequestSigner :=
        { destination := .bound originA, bodyRequirement := .any, sign := bodyHook }
      let sourceAny ← makeSource [.ok (utf8 "ab")]
      let kitAnyStream ← newRunKit 0
      let resultAnyStream ← runWith kitAnyStream
        { kitAnyStream.config with signer := some anyStreamSigner }
        (requestWithSource urlA sourceAny) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: .any accepts streaming none and returns the response"
        (some (snapResponse (okResponse 200))) (responseOf? resultAnyStream)) && ok
      let anyStreamSends ← kitAnyStream.scripted.logs.sends.get
      match anyStreamSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: .any hook observes streaming view"
            (some "streaming") (headerValue? req0.headers "X-Body-Kind")) && ok
          ok := (← checkEq "SIGN4: .any hook observes no digest origin"
            (some "none") (headerValue? req0.headers "X-Digest-Origin")) && ok
      | _ => do
          reportFailure "SIGN4: .any streaming capture" "expected exactly one send"
          ok := false
      ok := (← checkEq "SIGN4: .any streaming-none opens zero sources without a fold" 0
        (← sourceAny.opens.get)) && ok

      -- .wholeBytes with source and both digest hooks refuses before hook/callbacks/open/send.
      let sourceWholeBytes ← makeSource [.ok (utf8 "ab"), .ok (utf8 "cd")]
      let wholeBytesRefuseSigner : RequestSigner :=
        { destination := .bound originA
          bodyRequirement := .wholeBytes
          precomputedDigest? := fun _ =>
            some { algorithm := "pre", value := utf8 "pre:xyz", origin := .precomputed }
          streamingDigest? := some concatFold
          sign := fun _ _ => .error "called" }
      let kitWholeBytes ← newRunKit 0
      let resultWholeBytes ← runWith kitWholeBytes
        { kitWholeBytes.config with signer := some wholeBytesRefuseSigner }
        (requestWithSource urlA sourceWholeBytes) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: .wholeBytes refuses a streaming body with unbufferableBody"
        (some (.signer .unbufferableBody)) (failureOf? resultWholeBytes)) && ok
      ok := (← checkEq "SIGN4: .wholeBytes refusal performs zero sends" 0
        (← kitWholeBytes.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN4: .wholeBytes refusal opens zero sources" 0
        (← sourceWholeBytes.opens.get)) && ok
      ok := (← checkEq "SIGN4: .wholeBytes refusal performs zero fold pulls"
        (#[] : Array String) (← sourceWholeBytes.pulls.get)) && ok

      -- Failing source returning .error detail -> .sourceReadFailed after one fold cursor.
      let sourceError ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let failSigner : RequestSigner :=
        { destination := .bound originA
          bodyRequirement := .any
          streamingDigest? := some concatFold
          sign := fun _ _ => .error "called" }
      let kitSourceError ← newRunKit 0
      let resultSourceError ← runWith kitSourceError
        { kitSourceError.config with signer := some failSigner }
        (requestWithSource urlA sourceError) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: source .error detail maps to sourceReadFailed"
        (some (.signer (.sourceReadFailed "disk"))) (failureOf? resultSourceError)) && ok
      ok := (← checkEq "SIGN4: source error refusal performs zero sends" 0
        (← kitSourceError.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN4: source error refusal opens one fold cursor" 1
        (← sourceError.opens.get)) && ok
      ok := (← checkEq "SIGN4: source error refusal pulls the failing cursor in order"
        (#["piece:ab", "error:disk"] : Array String) (← sourceError.pulls.get)) && ok

      -- Thrown openReader -> sourceReadFailed with its text.
      let sourceOpenThrow ← makeSource [] (openThrows := some "boom-open")
      let kitOpenThrow ← newRunKit 0
      let resultOpenThrow ← runWith kitOpenThrow
        { kitOpenThrow.config with signer := some failSigner }
        (requestWithSource urlA sourceOpenThrow) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: thrown openReader maps to sourceReadFailed detail"
        (some (.signer (.sourceReadFailed (toString (IO.userError "boom-open")))))
        (failureOf? resultOpenThrow)) && ok
      ok := (← checkEq "SIGN4: thrown openReader performs zero sends" 0
        (← kitOpenThrow.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN4: thrown openReader records one open attempt" 1
        (← sourceOpenThrow.opens.get)) && ok

      -- Thrown next -> sourceReadFailed with its text.
      let sourceNextThrow ← makeSource [] (nextThrows := some "boom-next")
      let kitNextThrow ← newRunKit 0
      let resultNextThrow ← runWith kitNextThrow
        { kitNextThrow.config with signer := some failSigner }
        (requestWithSource urlA sourceNextThrow) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN4: thrown next maps to sourceReadFailed detail"
        (some (.signer (.sourceReadFailed (toString (IO.userError "boom-next")))))
        (failureOf? resultNextThrow)) && ok
      ok := (← checkEq "SIGN4: thrown next performs zero sends" 0
        (← kitNextThrow.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN4: thrown next records one open and one pull attempt" 1
        (← sourceNextThrow.opens.get)) && ok
      ok := (← checkEq "SIGN4: thrown next records the pull attempt"
        (#["throw:boom-next"] : Array String) (← sourceNextThrow.pulls.get)) && ok

      -- runWithBodySource parity: .wholeBytes refusal before callback/open/send.
      let sourceSourceWhole ← makeSource [.ok (utf8 "ab")]
      let kitSourceWhole ← newRunKit 0
      let resultSourceWhole ← runSourceWith kitSourceWhole
        { kitSourceWhole.config with signer := some wholeBytesRefuseSigner }
        (requestWithSource urlA sourceSourceWhole) []
      ok := (← checkEq "SIGN4: runWithBodySource .wholeBytes refusal is SourceSendFailure.signer"
        (some (.signer .unbufferableBody)) (sourceFailureOf? resultSourceWhole)) && ok
      ok := (← checkEq "SIGN4: runWithBodySource .wholeBytes performs zero source sends" 0
        (← kitSourceWhole.scripted.logs.sourceSends.get).size) && ok
      ok := (← checkEq "SIGN4: runWithBodySource .wholeBytes opens zero sources" 0
        (← sourceSourceWhole.opens.get)) && ok

      -- runWithBodySource parity: sourceReadFailed from the fold.
      let sourceSourceError ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let kitSourceErrorRoute ← newRunKit 0
      let resultSourceErrorRoute ← runSourceWith kitSourceErrorRoute
        { kitSourceErrorRoute.config with signer := some failSigner }
        (requestWithSource urlA sourceSourceError) []
      ok := (← checkEq "SIGN4: runWithBodySource sourceReadFailed is SourceSendFailure.signer"
        (some (.signer (.sourceReadFailed "disk")))
        (sourceFailureOf? resultSourceErrorRoute)) && ok
      ok := (← checkEq "SIGN4: runWithBodySource sourceReadFailed sends zero source attempts" 0
        (← kitSourceErrorRoute.scripted.logs.sourceSends.get).size) && ok
      ok := (← checkEq "SIGN4: runWithBodySource sourceReadFailed opens one fold cursor" 1
        (← sourceSourceError.opens.get)) && ok

      -- runWithBodySource parity: fold then the transport's own fresh cursor on success.
      let sourceSourceFold ← makeSource [.ok (utf8 "ab"), .ok (utf8 "cd")]
      let kitSourceFold ← newRunKit 0 (openSourceOnSend := true)
      let sourceResults : List (SourceSendResult TestError) :=
        [{ progress := .started, outcome := .ok (okResponse 200) }]
      let resultSourceFold ← runSourceWith kitSourceFold
        { kitSourceFold.config with signer := some foldSigner }
        (requestWithSource urlA sourceSourceFold) sourceResults
      ok := (← checkEq "SIGN4: runWithBodySource folding success returns the response"
        (some (snapResponse (okResponse 200))) (responseOf? resultSourceFold)) && ok
      let sourceFoldSends ← kitSourceFold.scripted.logs.sourceSends.get
      ok := (← checkEq "SIGN4: runWithBodySource folding success sends once" 1
        sourceFoldSends.size) && ok
      match sourceFoldSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN4: runWithBodySource signed request carries fold digest"
            (some "F:Sabcd") (headerValue? req0.headers "X-Digest-Value")) && ok
          ok := (← checkEq "SIGN4: runWithBodySource signed request marks streaming origin"
            (some "streaming") (headerValue? req0.headers "X-Digest-Origin")) && ok
          ok := (← checkEq "SIGN4: runWithBodySource trace attempt carries signed request"
            (#[(req0, 1)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitSourceFold.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN4: runWithBodySource folding capture" "expected exactly one send"
          ok := false
      ok := (← checkEq "SIGN4: runWithBodySource opens one fold cursor plus one send cursor" 2
        (← sourceSourceFold.opens.get)) && ok
      ok := (← checkEq "SIGN4: runWithBodySource pulls fold then send cursor in order"
        (#["piece:ab", "piece:cd", "end", "piece:ab", "piece:cd", "end"] : Array String)
        (← sourceSourceFold.pulls.get)) && ok
      pure ok

/-! ### SIGN5 — Typed signer failures before any request byte, route mapping, and refusal precedence -/

def checkSign5 : IO Bool := do
  match Origin.ofUrl? urlA, Origin.ofUrl? urlB with
  | some originA, some originB => do
      let mut ok := true
      let calledHook : SignerContext → SignerRequest → Except String (Array Header) :=
        fun _ _ => .error "called"
      let badProfile : Profile := { auth := some (.bearer "bad\nvalue") }
      let boundCalled : RequestSigner :=
        { destination := .bound originA, sign := calledHook }
      let noKeySigner : RequestSigner :=
        { destination := .bound originA, sign := fun _ _ => .error "no-key" }
      let streamValidSigner : RequestSigner :=
        { destination := .bound originA,
          sign := fun context _ =>
            mkHeaders [
              ("X-Sign-Attempt", toString context.attempt),
              ("X-Sign-Hop", toString context.hop),
              ("X-Sign-Ts", toString context.timestampMs)
            ] }
      let requestA : Request := { url := urlA }
      let requestB : Request := { url := urlB }
      let requestFtp : Request := { url := urlFtp }

      -- Hook refusal over Session.run.
      let kitNoKey ← newRunKit 0
      let resultNoKey ← runWith kitNoKey
        { kitNoKey.config with signer := some noKeySigner } requestA
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: hook refusal maps to Failure.signer (.refused no-key)"
        (some (.signer (.refused "no-key"))) (failureOf? resultNoKey)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 hook refusal" kitNoKey.scripted.logs
        kitNoKey.h) && ok

      -- Profile auth header error precedes Config.now and hook.
      let kitProfile ← newRunKit 0
      let resultProfile ← runWith kitProfile
        { kitProfile.config with profile := some badProfile, signer := some boundCalled }
        requestA [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: profile auth header error is a typed header failure"
        (some (.signer (.header (.controlInValue "Authorization"))))
        (failureOf? resultProfile)) && ok
      ok := (← checkEq "SIGN5: profile header error samples Config.now zero times" 0
        (← kitProfile.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 profile header error" kitProfile.scripted.logs
        kitProfile.h) && ok

      -- Unresolved and wrong destinations, with a hook that would report "called" if reached.
      let kitUnresolved ← newRunKit 0
      let resultUnresolved ← runWith kitUnresolved
        { kitUnresolved.config with signer := some boundCalled } requestFtp
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: unresolved URL is a typed unresolvedDestination failure"
        (some (.signer (.unresolvedDestination urlFtp)))
        (failureOf? resultUnresolved)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 unresolved destination"
        kitUnresolved.scripted.logs kitUnresolved.h) && ok

      let kitWrong ← newRunKit 0
      let resultWrong ← runWith kitWrong
        { kitWrong.config with signer := some boundCalled } requestB
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: wrong destination is a typed wrongDestination failure"
        (some (.signer (.wrongDestination originA originB)))
        (failureOf? resultWrong)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 wrong destination" kitWrong.scripted.logs
        kitWrong.h) && ok
      ok := (← checkTrue "SIGN5: wrong destination did not call the hook"
        (failureOf? resultWrong != some (.signer (.refused "called")))) && ok

      -- .wholeBytes with a source refuses before callbacks and source open.
      let sourceWhole ← makeSource [.ok (utf8 "ab"), .ok (utf8 "cd")]
      let wholeBytesSigner : RequestSigner :=
        { destination := .bound originA
          bodyRequirement := .wholeBytes
          precomputedDigest? := fun _ =>
            some { algorithm := "pre", value := utf8 "pre:xyz", origin := .precomputed }
          streamingDigest? := some concatFold
          sign := calledHook }
      let kitWhole ← newRunKit 0
      let resultWhole ← runWith kitWhole
        { kitWhole.config with signer := some wholeBytesSigner }
        (requestWithSource urlA sourceWhole) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: .wholeBytes source refusal is Failure.signer unbufferableBody"
        (some (.signer .unbufferableBody)) (failureOf? resultWhole)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 .wholeBytes refusal" kitWhole.scripted.logs
        kitWhole.h) && ok
      ok := (← checkEq "SIGN5: .wholeBytes refusal opens zero sources" 0
        (← sourceWhole.opens.get)) && ok

      -- Source read failure is a typed failure after one fold cursor open and zero sends.
      let sourceFail ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let failSigner : RequestSigner :=
        { destination := .bound originA
          bodyRequirement := .any
          streamingDigest? := some concatFold
          sign := calledHook }
      let kitSourceFail ← newRunKit 0
      let resultSourceFail ← runWith kitSourceFail
        { kitSourceFail.config with signer := some failSigner }
        (requestWithSource urlA sourceFail) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: source read error is Failure.signer sourceReadFailed"
        (some (.signer (.sourceReadFailed "disk"))) (failureOf? resultSourceFail)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 sourceReadFailed" kitSourceFail.scripted.logs
        kitSourceFail.h) && ok
      ok := (← checkEq "SIGN5: sourceReadFailed records one fold cursor open" 1
        (← sourceFail.opens.get)) && ok
      ok := (← checkEq "SIGN5: sourceReadFailed leaves zero request bytes"
        (#[] : Array RequestSnap) (← kitSourceFail.scripted.logs.sends.get)) && ok

      -- Bounded route maps the same typed refusal through BoundedFailure.error.
      let kitBounded ← newRunKit 0
      let resultBounded ← runBoundedWith kitBounded
        { kitBounded.config with signer := some noKeySigner } requestA
        [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: runWithBodyLimit maps refusal to BoundedFailure.error(.signer)"
        (some (.error (.signer (.refused "no-key"))))
        (boundedFailureOf? resultBounded)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 bounded hook refusal" kitBounded.scripted.logs
        kitBounded.h) && ok

      let sourceBoundedFail ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let kitBoundedFail ← newRunKit 0
      let resultBoundedFail ← runBoundedWith kitBoundedFail
        { kitBoundedFail.config with signer := some failSigner }
        (requestWithSource urlA sourceBoundedFail) [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: bounded sourceReadFailed carries the typed signer failure"
        (some (.error (.signer (.sourceReadFailed "disk"))))
        (boundedFailureOf? resultBoundedFail)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 bounded sourceReadFailed"
        kitBoundedFail.scripted.logs kitBoundedFail.h) && ok
      ok := (← checkEq "SIGN5: bounded sourceReadFailed opens one fold cursor" 1
        (← sourceBoundedFail.opens.get)) && ok

      -- Source route maps typed refusals through SourceSendFailure.signer.
      let sourceHookRefusal ← makeSource []
      let anyNoKeySigner : RequestSigner :=
        { destination := .bound originA, bodyRequirement := .any,
          sign := fun _ _ => .error "no-key" }
      let kitSourceHook ← newRunKit 0
      let resultSourceHook ← runSourceWith kitSourceHook
        { kitSourceHook.config with signer := some anyNoKeySigner }
        (requestWithSource urlA sourceHookRefusal) []
      ok := (← checkEq "SIGN5: runWithBodySource maps refusal to SourceSendFailure.signer"
        (some (.signer (.refused "no-key")))
        (sourceFailureOf? resultSourceHook)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 source route hook refusal"
        kitSourceHook.scripted.logs kitSourceHook.h) && ok
      ok := (← checkEq "SIGN5: source route hook refusal opens zero sources" 0
        (← sourceHookRefusal.opens.get)) && ok

      let sourceRouteFail ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let kitSourceRouteFail ← newRunKit 0
      let resultSourceRouteFail ← runSourceWith kitSourceRouteFail
        { kitSourceRouteFail.config with signer := some failSigner }
        (requestWithSource urlA sourceRouteFail) []
      ok := (← checkEq "SIGN5: runWithBodySource sourceReadFailed is typed"
        (some (.signer (.sourceReadFailed "disk")))
        (sourceFailureOf? resultSourceRouteFail)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 source route sourceReadFailed"
        kitSourceRouteFail.scripted.logs kitSourceRouteFail.h) && ok
      ok := (← checkEq "SIGN5: source route sourceReadFailed opens one fold cursor" 1
        (← sourceRouteFail.opens.get)) && ok

      -- Stream open maps signer refusals through StreamPolicyFailure.stream adapterFailure.
      let kitStreamHook ← newRunKit 0
      let resultStreamHook ← openStreamWithKit kitStreamHook
        { kitStreamHook.config with signer := some noKeySigner } requestA .awaitOnly {} []
      ok := (← checkEq "SIGN5: stream open refusal carries describe through adapterFailure"
        (some (.stream (.adapterFailure "signer: refused no-key")))
        (policyFailureOf? resultStreamHook)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream hook refusal" kitStreamHook.scripted.logs
        kitStreamHook.h) && ok

      let kitStreamWrong ← newRunKit 0
      let resultStreamWrong ← openStreamWithKit kitStreamWrong
        { kitStreamWrong.config with signer := some boundCalled } requestB .awaitOnly {} []
      ok := (← checkEq "SIGN5: stream open wrongDestination carries describe exactly"
        (some (.stream (.adapterFailure
          "signer: wrongDestination expected https://a.example:443 actual https://b.example:443")))
        (policyFailureOf? resultStreamWrong)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream wrong destination"
        kitStreamWrong.scripted.logs kitStreamWrong.h) && ok

      let sourceStreamWhole ← makeSource [.ok (utf8 "ab")]
      let kitStreamWhole ← newRunKit 0
      let resultStreamWhole ← openStreamWithKit kitStreamWhole
        { kitStreamWhole.config with signer := some wholeBytesSigner }
        (requestWithSource urlA sourceStreamWhole) .awaitOnly {} []
      ok := (← checkEq "SIGN5: stream open .wholeBytes carries unbufferableBody describe"
        (some (.stream (.adapterFailure "signer: unbufferableBody")))
        (policyFailureOf? resultStreamWhole)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream wholeBytes" kitStreamWhole.scripted.logs
        kitStreamWhole.h) && ok
      ok := (← checkEq "SIGN5: stream open .wholeBytes opens zero sources" 0
        (← sourceStreamWhole.opens.get)) && ok

      let kitStreamProfile ← newRunKit 0
      let resultStreamProfile ← openStreamWithKit kitStreamProfile
        { kitStreamProfile.config with
          profile := some badProfile
          signer := some boundCalled } requestA .awaitOnly {} []
      ok := (← checkEq "SIGN5: stream open profile header error carries describe exactly"
        (some (.stream (.adapterFailure "signer: header controlInValue Authorization")))
        (policyFailureOf? resultStreamProfile)) && ok
      ok := (← checkEq "SIGN5: stream profile header error samples now zero times" 0
        (← kitStreamProfile.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream profile error"
        kitStreamProfile.scripted.logs kitStreamProfile.h) && ok

      let sourceStreamFail ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let kitStreamFail ← newRunKit 0
      let resultStreamFail ← openStreamWithKit kitStreamFail
        { kitStreamFail.config with signer := some failSigner }
        (requestWithSource urlA sourceStreamFail) .awaitOnly {} []
      ok := (← checkEq "SIGN5: stream open sourceReadFailed carries describe exactly"
        (some (.stream (.adapterFailure "signer: sourceReadFailed disk")))
        (policyFailureOf? resultStreamFail)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream sourceReadFailed"
        kitStreamFail.scripted.logs kitStreamFail.h) && ok
      ok := (← checkEq "SIGN5: stream sourceReadFailed opens zero raw handles and one fold cursor"
        1 (← sourceStreamFail.opens.get)) && ok

      -- Legacy Session.openStream wrapper maps signer failures through StreamFailure.
      let kitLegacyHook ← newRunKit 300
      let resultLegacyHook ← openLegacyStreamKit kitLegacyHook
        { kitLegacyHook.config with signer := some noKeySigner } requestA []
      ok := (← checkEq "SIGN5: legacy openStream hook refusal maps to StreamFailure.adapterFailure"
        (some (.adapterFailure "signer: refused no-key"))
        (streamLegacyFailureOf? resultLegacyHook)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 legacy openStream hook refusal"
        kitLegacyHook.scripted.logs kitLegacyHook.h) && ok
      ok := (← checkEq "SIGN5: legacy openStream hook refusal records zero raw kinds"
        (#[] : Array StreamKind) (← kitLegacyHook.scripted.logs.rawKinds.get)) && ok

      let kitLegacyWrong ← newRunKit 300
      let resultLegacyWrong ← openLegacyStreamKit kitLegacyWrong
        { kitLegacyWrong.config with signer := some boundCalled } requestB []
      ok := (← checkEq "SIGN5: legacy openStream wrongDestination carries describe exactly"
        (some (.adapterFailure
          "signer: wrongDestination expected https://a.example:443 actual https://b.example:443"))
        (streamLegacyFailureOf? resultLegacyWrong)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 legacy openStream wrong destination"
        kitLegacyWrong.scripted.logs kitLegacyWrong.h) && ok
      ok := (← checkEq "SIGN5: legacy openStream wrong destination records zero raw kinds"
        (#[] : Array StreamKind) (← kitLegacyWrong.scripted.logs.rawKinds.get)) && ok

      let sourceLegacyWhole ← makeSource [.ok (utf8 "ab")]
      let kitLegacyWhole ← newRunKit 300
      let resultLegacyWhole ← openLegacyStreamKit kitLegacyWhole
        { kitLegacyWhole.config with signer := some wholeBytesSigner }
        (requestWithSource urlA sourceLegacyWhole) []
      ok := (← checkEq "SIGN5: legacy openStream .wholeBytes carries unbufferableBody describe"
        (some (.adapterFailure "signer: unbufferableBody"))
        (streamLegacyFailureOf? resultLegacyWhole)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 legacy openStream .wholeBytes"
        kitLegacyWhole.scripted.logs kitLegacyWhole.h) && ok
      ok := (← checkEq "SIGN5: legacy openStream .wholeBytes opens zero sources" 0
        (← sourceLegacyWhole.opens.get)) && ok

      let sourceLegacyFail ← makeSource [.ok (utf8 "ab"), .error "disk"]
      let kitLegacyFail ← newRunKit 300
      let resultLegacyFail ← openLegacyStreamKit kitLegacyFail
        { kitLegacyFail.config with signer := some failSigner }
        (requestWithSource urlA sourceLegacyFail) []
      ok := (← checkEq "SIGN5: legacy openStream sourceReadFailed carries describe exactly"
        (some (.adapterFailure "signer: sourceReadFailed disk"))
        (streamLegacyFailureOf? resultLegacyFail)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 legacy openStream sourceReadFailed"
        kitLegacyFail.scripted.logs kitLegacyFail.h) && ok
      ok := (← checkEq "SIGN5: legacy openStream sourceReadFailed opens one fold cursor" 1
        (← sourceLegacyFail.opens.get)) && ok

      let kitLegacyOk ← newRunKit 300
      let legacyRaw : RawSpec :=
        { streamId := some 11, awaitOutcome := .ok (okResponse 200) }
      let resultLegacyOk ← openLegacyStreamKit kitLegacyOk
        { kitLegacyOk.config with signer := some streamValidSigner } requestA [legacyRaw]
      match resultLegacyOk with
      | .error failure => do
          reportFailure "SIGN5: legacy openStream valid signer opens"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok handle => do
          let awaitResult ← handle.await
          ok := (← checkEq "SIGN5: legacy openStream valid signer await returns the response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          let rawOpens ← kitLegacyOk.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN5: legacy openStream valid signer opens one raw handle" 1
            rawOpens.size) && ok
          ok := (← checkEq "SIGN5: legacy openStream valid signer records awaitOnly kind"
            #[StreamKind.awaitOnly] (← kitLegacyOk.scripted.logs.rawKinds.get)) && ok
          match rawOpens.toList with
          | [req0] => do
              ok := (← checkEq "SIGN5: legacy openStream signed request attempt header"
                (some "1") (headerValue? req0.headers "X-Sign-Attempt")) && ok
              ok := (← checkEq "SIGN5: legacy openStream signed request hop header"
                (some "0") (headerValue? req0.headers "X-Sign-Hop")) && ok
              ok := (← checkEq "SIGN5: legacy openStream signed request timestamp header"
                (some "300") (headerValue? req0.headers "X-Sign-Ts")) && ok
              ok := (← checkEq "SIGN5: legacy openStream streamTrace carries the signed request"
                (#[(req0, 11)] : Array (RequestSnap × UInt32))
                (streamTraceAttempts (← kitLegacyOk.h.streamTraces.get))) && ok
              ok := (← checkEq "SIGN5: legacy openStream signed success keeps whole trace empty"
                0 (traceAttempts (← kitLegacyOk.h.traces.get)).size) && ok
          | _ => do
              reportFailure "SIGN5: legacy openStream valid capture" "expected one raw open"
              ok := false

      -- Session.openDuplex maps signer failures and signs the single raw attempt.
      let kitDuplexHook ← newRunKit 300
      let resultDuplexHook ← openDuplexKit kitDuplexHook
        { kitDuplexHook.config with signer := some noKeySigner } requestA {} []
      ok := (← checkEq "SIGN5: openDuplex hook refusal maps to StreamPolicyFailure.stream"
        (some (.stream (.adapterFailure "signer: refused no-key")))
        (policyFailureOf? resultDuplexHook)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 openDuplex hook refusal"
        kitDuplexHook.scripted.logs kitDuplexHook.h) && ok
      ok := (← checkEq "SIGN5: openDuplex hook refusal records zero raw kinds"
        (#[] : Array StreamKind) (← kitDuplexHook.scripted.logs.rawKinds.get)) && ok

      let kitDuplexWrong ← newRunKit 300
      let resultDuplexWrong ← openDuplexKit kitDuplexWrong
        { kitDuplexWrong.config with signer := some boundCalled } requestB {} []
      ok := (← checkEq "SIGN5: openDuplex wrongDestination carries describe exactly"
        (some (.stream (.adapterFailure
          "signer: wrongDestination expected https://a.example:443 actual https://b.example:443")))
        (policyFailureOf? resultDuplexWrong)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 openDuplex wrong destination"
        kitDuplexWrong.scripted.logs kitDuplexWrong.h) && ok
      ok := (← checkEq "SIGN5: openDuplex wrong destination records zero raw kinds"
        (#[] : Array StreamKind) (← kitDuplexWrong.scripted.logs.rawKinds.get)) && ok

      let kitDuplexOk ← newRunKit 300
      let duplexRaw : RawSpec :=
        { streamId := some 21, awaitOutcome := .ok (okResponse 200) }
      let resultDuplexOk ← openDuplexKit kitDuplexOk
        { kitDuplexOk.config with signer := some streamValidSigner } requestA {} [duplexRaw]
      match resultDuplexOk with
      | .error failure => do
          reportFailure "SIGN5: openDuplex valid signer opens"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN5: openDuplex valid signer await returns the response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          let rawOpens ← kitDuplexOk.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN5: openDuplex valid signer opens one raw handle" 1
            rawOpens.size) && ok
          ok := (← checkEq "SIGN5: openDuplex valid signer records duplex kind"
            #[StreamKind.duplex] (← kitDuplexOk.scripted.logs.rawKinds.get)) && ok
          match rawOpens.toList with
          | [req0] => do
              ok := (← checkEq "SIGN5: openDuplex signed request attempt header"
                (some "1") (headerValue? req0.headers "X-Sign-Attempt")) && ok
              ok := (← checkEq "SIGN5: openDuplex signed request hop header"
                (some "0") (headerValue? req0.headers "X-Sign-Hop")) && ok
              ok := (← checkEq "SIGN5: openDuplex signed request timestamp header"
                (some "300") (headerValue? req0.headers "X-Sign-Ts")) && ok
          | _ => do
              reportFailure "SIGN5: openDuplex valid capture" "expected one raw open"
              ok := false

      -- Session.openSubscription refuses before raw open and worker startup, and delivers via next?.
      let subHookCount ← IO.mkRef 0
      let subHookCallback : ByteArray → IO Unit := fun _ =>
        subHookCount.modify fun count => count + 1
      let kitSubHook ← newRunKit 300
      let resultSubHook ← openSubscriptionKit kitSubHook
        { kitSubHook.config with signer := some noKeySigner } requestA subHookCallback {} []
      ok := (← checkEq "SIGN5: openSubscription hook refusal maps to StreamPolicyFailure.stream"
        (some (.stream (.adapterFailure "signer: refused no-key")))
        (subscriptionFailureOf? resultSubHook)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 openSubscription hook refusal"
        kitSubHook.scripted.logs kitSubHook.h) && ok
      ok := (← checkEq "SIGN5: openSubscription hook refusal does not invoke callback" 0
        (← subHookCount.get)) && ok
      ok := (← checkEq "SIGN5: openSubscription hook refusal records zero raw kinds"
        (#[] : Array StreamKind) (← kitSubHook.scripted.logs.rawKinds.get)) && ok

      let subWrongCount ← IO.mkRef 0
      let subWrongCallback : ByteArray → IO Unit := fun _ =>
        subWrongCount.modify fun count => count + 1
      let kitSubWrong ← newRunKit 300
      let resultSubWrong ← openSubscriptionKit kitSubWrong
        { kitSubWrong.config with signer := some boundCalled } requestB subWrongCallback {} []
      ok := (← checkEq "SIGN5: openSubscription wrongDestination carries describe exactly"
        (some (.stream (.adapterFailure
          "signer: wrongDestination expected https://a.example:443 actual https://b.example:443")))
        (subscriptionFailureOf? resultSubWrong)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 openSubscription wrong destination"
        kitSubWrong.scripted.logs kitSubWrong.h) && ok
      ok := (← checkEq "SIGN5: openSubscription wrong destination does not invoke callback" 0
        (← subWrongCount.get)) && ok
      ok := (← checkEq "SIGN5: openSubscription wrong destination records zero raw kinds"
        (#[] : Array StreamKind) (← kitSubWrong.scripted.logs.rawKinds.get)) && ok

      let subReceived ← IO.mkRef (#[] : Array String)
      let subCallback : ByteArray → IO Unit := fun payload =>
        subReceived.modify fun prior => prior.push (bytesText payload)
      let kitSubOk ← newRunKit 300
      let subRaw : RawSpec :=
        { streamId := some 31
          awaitOutcome := .ok (okResponse 200)
          messages := [utf8 "payload-one"] }
      let resultSubOk ← openSubscriptionKit kitSubOk
        { kitSubOk.config with signer := some streamValidSigner } requestA subCallback {}
        [subRaw]
      match resultSubOk with
      | .error failure => do
          reportFailure "SIGN5: openSubscription valid signer opens"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok handle => do
          let awaitResult ← handle.await
          ok := (← checkEq "SIGN5: openSubscription valid signer await returns the response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          ok := (← checkEq "SIGN5: openSubscription callback receives the scripted payload once"
            (#["payload-one"] : Array String) (← subReceived.get)) && ok
          let rawOpens ← kitSubOk.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN5: openSubscription valid signer opens one raw handle" 1
            rawOpens.size) && ok
          ok := (← checkEq "SIGN5: openSubscription valid signer records subscription kind"
            #[StreamKind.subscription] (← kitSubOk.scripted.logs.rawKinds.get)) && ok
          match rawOpens.toList with
          | [req0] => do
              ok := (← checkEq "SIGN5: openSubscription signed request attempt header"
                (some "1") (headerValue? req0.headers "X-Sign-Attempt")) && ok
              ok := (← checkEq "SIGN5: openSubscription signed request hop header"
                (some "0") (headerValue? req0.headers "X-Sign-Hop")) && ok
              ok := (← checkEq "SIGN5: openSubscription signed request timestamp header"
                (some "300") (headerValue? req0.headers "X-Sign-Ts")) && ok
              ok := (← checkEq "SIGN5: openSubscription streamTrace carries the signed request"
                (#[(req0, 31)] : Array (RequestSnap × UInt32))
                (streamTraceAttempts (← kitSubOk.h.streamTraces.get))) && ok
          | _ => do
              reportFailure "SIGN5: openSubscription valid capture" "expected one raw open"
              ok := false

      let subEmptyCount ← IO.mkRef 0
      let subEmptyCallback : ByteArray → IO Unit := fun _ =>
        subEmptyCount.modify fun count => count + 1
      let kitSubEmpty ← newRunKit 300
      let subEmptyRaw : RawSpec :=
        { streamId := some 32, awaitOutcome := .ok (okResponse 200) }
      let resultSubEmpty ← openSubscriptionKit kitSubEmpty
        { kitSubEmpty.config with signer := some streamValidSigner } requestA subEmptyCallback {}
        [subEmptyRaw]
      match resultSubEmpty with
      | .error failure => do
          reportFailure "SIGN5: openSubscription no-message control opens"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok handle => do
          let awaitResult ← handle.await
          ok := (← checkEq "SIGN5: openSubscription no-message control await returns the response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          ok := (← checkEq "SIGN5: openSubscription no-message control invokes callback zero times"
            0 (← subEmptyCount.get)) && ok
          let rawOpens ← kitSubEmpty.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN5: openSubscription no-message control opens one raw handle" 1
            rawOpens.size) && ok
          ok := (← checkEq "SIGN5: openSubscription no-message control records subscription kind"
            #[StreamKind.subscription] (← kitSubEmpty.scripted.logs.rawKinds.get)) && ok
          match rawOpens.toList with
          | [req0] => do
              ok := (← checkEq "SIGN5: openSubscription no-message signed request attempt header"
                (some "1") (headerValue? req0.headers "X-Sign-Attempt")) && ok
              ok := (← checkEq "SIGN5: openSubscription no-message signed request hop header"
                (some "0") (headerValue? req0.headers "X-Sign-Hop")) && ok
              ok := (← checkEq "SIGN5: openSubscription no-message signed request timestamp header"
                (some "300") (headerValue? req0.headers "X-Sign-Ts")) && ok
          | _ => do
              reportFailure "SIGN5: openSubscription no-message capture" "expected one raw open"
              ok := false

      -- Precedence: zero retry budget wins for every route before signing or sampling now.
      let zeroPolicy : Http.Policy.Retry.Policy Nat := { maxAttempts := 0 }
      let kitZeroWhole ← newRunKit 0
      let resultZeroWhole ← runWith kitZeroWhole
        { kitZeroWhole.config with
          policy := zeroPolicy
          profile := some badProfile
          signer := some boundCalled } requestA [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: zero budget wins on run before profile/signer"
        (some .invalidRetryBudget) (failureOf? resultZeroWhole)) && ok
      ok := (← checkEq "SIGN5: zero budget on run samples now zero times" 0
        (← kitZeroWhole.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 zero budget run" kitZeroWhole.scripted.logs
        kitZeroWhole.h) && ok

      let kitZeroBounded ← newRunKit 0
      let resultZeroBounded ← runBoundedWith kitZeroBounded
        { kitZeroBounded.config with
          policy := zeroPolicy
          profile := some badProfile
          signer := some boundCalled } requestA [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: zero budget wins on runWithBodyLimit before profile/signer"
        (some (.error .invalidRetryBudget)) (boundedFailureOf? resultZeroBounded)) && ok
      ok := (← checkEq "SIGN5: zero budget on bounded samples now zero times" 0
        (← kitZeroBounded.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 zero budget bounded"
        kitZeroBounded.scripted.logs kitZeroBounded.h) && ok

      let sourceZero ← makeSource [.ok (utf8 "ab")]
      let kitZeroSource ← newRunKit 0
      let resultZeroSource ← runSourceWith kitZeroSource
        { kitZeroSource.config with
          policy := zeroPolicy
          profile := some badProfile
          signer := some wholeBytesSigner } (requestWithSource urlA sourceZero) []
      ok := (← checkEq "SIGN5: zero budget wins on runWithBodySource before profile/signer"
        (some .invalidRetryBudget) (sourceFailureOf? resultZeroSource)) && ok
      ok := (← checkEq "SIGN5: zero budget on source samples now zero times" 0
        (← kitZeroSource.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 zero budget source"
        kitZeroSource.scripted.logs kitZeroSource.h) && ok
      ok := (← checkEq "SIGN5: zero budget on source opens zero sources" 0
        (← sourceZero.opens.get)) && ok

      let kitZeroStream ← newRunKit 0
      let resultZeroStream ← openStreamWithKit kitZeroStream
        { kitZeroStream.config with
          policy := zeroPolicy
          profile := some badProfile
          signer := some boundCalled } requestA .awaitOnly {} []
      ok := (← checkEq "SIGN5: zero budget wins on stream open before profile/signer"
        (some (.stream .invalidRetryBudget)) (policyFailureOf? resultZeroStream)) && ok
      ok := (← checkEq "SIGN5: zero budget on stream samples now zero times" 0
        (← kitZeroStream.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 zero budget stream"
        kitZeroStream.scripted.logs kitZeroStream.h) && ok

      -- Precedence: missing capabilities and body forms refuse before signing.
      let kitNoBounded ← newRunKit 0 (hasBounded := false)
      let resultNoBounded ← runBoundedWith kitNoBounded
        { kitNoBounded.config with profile := some badProfile, signer := some boundCalled }
        requestA []
      ok := (← checkEq "SIGN5: missing sendBounded? refuses cannotEnforceBodyBound"
        (some .cannotEnforceBodyBound) (boundedFailureOf? resultNoBounded)) && ok
      ok := (← checkEq "SIGN5: cannotEnforceBodyBound samples now zero times" 0
        (← kitNoBounded.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 missing bounded capability"
        kitNoBounded.scripted.logs kitNoBounded.h) && ok

      let sourceNoCap ← makeSource [.ok (utf8 "ab")]
      let kitNoSource ← newRunKit 0 (hasSource := false)
      let resultNoSource ← runSourceWith kitNoSource
        { kitNoSource.config with profile := some badProfile, signer := some boundCalled }
        (requestWithSource urlA sourceNoCap) []
      ok := (← checkEq "SIGN5: missing sendSource? refuses cannotSendSource"
        (some .cannotSendSource) (sourceFailureOf? resultNoSource)) && ok
      ok := (← checkEq "SIGN5: cannotSendSource samples now zero times" 0
        (← kitNoSource.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 missing source capability"
        kitNoSource.scripted.logs kitNoSource.h) && ok
      ok := (← checkEq "SIGN5: cannotSendSource opens zero sources" 0
        (← sourceNoCap.opens.get)) && ok

      let kitBuffered ← newRunKit 0
      let resultBuffered ← runSourceWith kitBuffered
        { kitBuffered.config with signer := some boundCalled }
        { url := urlA, body := utf8 "whole" } []
      ok := (← checkEq "SIGN5: bufferedBody keeps precedence over signing"
        (some .bufferedBody) (sourceFailureOf? resultBuffered)) && ok
      ok := (← checkEq "SIGN5: bufferedBody samples now zero times" 0
        (← kitBuffered.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 bufferedBody" kitBuffered.scripted.logs
        kitBuffered.h) && ok

      let sourceConflict ← makeSource [.ok (utf8 "ab")]
      let kitConflict ← newRunKit 0
      let resultConflict ← runSourceWith kitConflict
        { kitConflict.config with signer := some boundCalled }
        { url := urlA, body := utf8 "whole", bodySource := some sourceConflict.source } []
      ok := (← checkEq "SIGN5: bodyConflict keeps precedence over signing"
        (some .bodyConflict) (sourceFailureOf? resultConflict)) && ok
      ok := (← checkEq "SIGN5: bodyConflict samples now zero times" 0
        (← kitConflict.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 bodyConflict" kitConflict.scripted.logs
        kitConflict.h) && ok
      ok := (← checkEq "SIGN5: bodyConflict opens zero sources" 0
        (← sourceConflict.opens.get)) && ok

      let kitNoStream ← newRunKit 0 (hasStream := false)
      let resultNoStream ← openStreamWithKit kitNoStream
        { kitNoStream.config with profile := some badProfile, signer := some boundCalled }
        requestA .duplex {} []
      ok := (← checkEq "SIGN5: stream capability refusal precedes signing"
        (some (.refusal (.unsupportedKind .duplex)))
        (policyFailureOf? resultNoStream)) && ok
      ok := (← checkEq "SIGN5: stream capability refusal samples now zero times" 0
        (← kitNoStream.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream capability refusal"
        kitNoStream.scripted.logs kitNoStream.h) && ok

      let kitOwner ← newRunKit 0
      let ownerOptions : StreamOptions :=
        { ownerGuard := .bound (OwnerToken.ofWorker 1 2) }
      let resultOwner ← openStreamWithKit kitOwner
        { kitOwner.config with profile := some badProfile, signer := some boundCalled }
        requestA .awaitOnly ownerOptions []
      ok := (← checkEq "SIGN5: stream owner refusal precedes signing"
        (some (.refusal .unboundContext)) (policyFailureOf? resultOwner)) && ok
      ok := (← checkEq "SIGN5: stream owner refusal samples now zero times" 0
        (← kitOwner.h.nowCalls.get)) && ok
      ok := (← checkNoAttemptEffects "SIGN5 stream owner refusal" kitOwner.scripted.logs
        kitOwner.h) && ok

      -- Detector-validity positive controls: the same counters observe a real send and raw open.
      let validSigner : RequestSigner :=
        { destination := .bound originA,
          sign := fun _ _ => mkHeaders [("X-Valid-Signer", "yes")] }
      let kitValid ← newRunKit 0
      let resultValid ← runWith kitValid
        { kitValid.config with signer := some validSigner } requestA [.ok (okResponse 200)]
      ok := (← checkEq "SIGN5: valid signer positive control returns the response"
        (some (snapResponse (okResponse 200))) (responseOf? resultValid)) && ok
      ok := (← checkEq "SIGN5: positive control records one transport send" 1
        (← kitValid.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN5: positive control records one trace attempt" 1
        (traceAttempts (← kitValid.h.traces.get)).size) && ok

      let kitValidStream ← newRunKit 0
      let validStreamConfig : Config TestError :=
        { kitValidStream.config with signer := some validSigner }
      let resultValidStream ← openStreamWithKit kitValidStream validStreamConfig
        requestA .awaitOnly {} [defaultRawSpec]
      match resultValidStream with
      | .error failure => do
          reportFailure "SIGN5: stream positive control opens with a valid signer"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN5: stream positive control returns the response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          ok := (← checkEq "SIGN5: stream positive control opens one raw handle" 1
            (← kitValidStream.scripted.logs.rawOpens.get).size) && ok
          ok := (← checkEq "SIGN5: stream positive control records one streamTrace attempt" 1
            (← kitValidStream.h.streamTraces.get).size) && ok
      pure ok
  | _, _ => do
      reportFailure "SIGN5: fixture origins" "urlA or urlB has no canonical origin"
      pure false

/-! ### SIGN6 — Retry/replay gating after transport loss, retryable status, and GOAWAY; re-signing -/

def retryHook (context : SignerContext) (request : SignerRequest) :
    Except String (Array Header) := do
  let sawAttempt := if hasHeader request.headers "X-Sign-Attempt" then "yes" else "no"
  let nonce := s!"a{context.attempt}-h{context.hop}-t{context.timestampMs}"
  mkHeaders [
    ("X-Sign-Attempt", toString context.attempt),
    ("X-Sign-Hop", toString context.hop),
    ("X-Sign-Ts", toString context.timestampMs),
    ("X-Sign-Nonce", nonce),
    ("X-Sign-Saw-Sign-Attempt", sawAttempt)
  ]

def checkSign6 : IO Bool := do
  match Origin.ofUrl? urlA with
  | none => do
      reportFailure "SIGN6: fixture origin" "urlA has no canonical origin"
      pure false
  | some originA => do
      let mut ok := true
      let retryPolicy : Http.Policy.Retry.Policy Nat :=
        { maxAttempts := 2, initialDelayMs := 5, maxDelayMs := 50, multiplier := 2,
          jitterCapMs := 0, retryableCodes := [503] }
      let requestGet : Request := { method := .get, url := urlA }
      let requestPost : Request := { method := .post, url := urlA }
      let mkRetrySigner (allowRetry : Bool) : RequestSigner :=
        { destination := .bound originA, allowRetry := allowRetry, sign := retryHook }
      let goAwaySpec : RawSpec :=
        { streamId := some 101
          awaitOutcome := .error (.stream (.transport TestError.goAway))
          unprocessed := fun error => error == TestError.goAway }
      let okRawSpec : RawSpec :=
        { streamId := some 102, awaitOutcome := .ok (okResponse 200) }

      -- Transport loss with allowRetry := false stops after one send with no sleep.
      let kitNoReplayLoss ← newRunKit 10
      let resultNoReplayLoss ← runWith kitNoReplayLoss
        { kitNoReplayLoss.config with
          policy := retryPolicy
          signer := some (mkRetrySigner false) } requestGet
        [.error .retryable, .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: allowRetry false returns the terminal transport failure"
        (some (.transport .retryable)) (failureOf? resultNoReplayLoss)) && ok
      let noReplayLossSends ← kitNoReplayLoss.scripted.logs.sends.get
      ok := (← checkEq "SIGN6: allowRetry false performs one send" 1
        noReplayLossSends.size) && ok
      ok := (← checkEq "SIGN6: allowRetry false records zero sleeps"
        (#[] : Array Nat) (← kitNoReplayLoss.h.sleeps.get)) && ok
      match noReplayLossSends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN6: allowRetry false request carries attempt 1 signature"
            (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: allowRetry false records one trace attempt"
            (#[(req0, 1)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitNoReplayLoss.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: allowRetry false capture" "expected exactly one send"
          ok := false

      -- Transport loss with allowRetry := true replays with attempt 2 and a fresh timestamp.
      let kitReplayLoss ← newRunKit 10
      let resultReplayLoss ← runWith kitReplayLoss
        { kitReplayLoss.config with
          policy := retryPolicy
          signer := some (mkRetrySigner true) } requestGet
        [.error .retryable, .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: allowRetry true transport loss returns the final response"
        (some (snapResponse (okResponse 200))) (responseOf? resultReplayLoss)) && ok
      let replayLossSends ← kitReplayLoss.scripted.logs.sends.get
      ok := (← checkEq "SIGN6: allowRetry true transport loss performs two sends" 2
        replayLossSends.size) && ok
      ok := (← checkEq "SIGN6: allowRetry true transport loss records the retry delay"
        #[5] (← kitReplayLoss.h.sleeps.get)) && ok
      ok := (← checkEq "SIGN6: transport loss samples now twice" 2
        (← kitReplayLoss.h.nowCalls.get)) && ok
      match replayLossSends.toList with
      | [req0, req1] => do
          ok := (← checkEq "SIGN6: retry attempt 1 headers encode attempt 1 hop 0"
            (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: retry attempt 2 headers encode attempt 2 hop 0"
            (some "a2-h0-t11") (headerValue? req1.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: retry attempt 2 has a distinct timestamp"
            (some "11") (headerValue? req1.headers "X-Sign-Ts")) && ok
          ok := (← checkEq "SIGN6: retry attempt 2 hook sees no attempt 1 signature header"
            (some "no") (headerValue? req1.headers "X-Sign-Saw-Sign-Attempt")) && ok
          ok := (← checkTrue "SIGN6: retry attempt 2 carries no attempt 1 signature value"
            (!(req1.headers.any fun header => header.value == "a1-h0-t10"))) && ok
          ok := (← checkEq "SIGN6: trace attempts carry the signed request of each send"
            (#[(req0, 1), (req1, 2)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitReplayLoss.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: transport-loss replay capture" "expected exactly two sends"
          ok := false

      -- Profile-only signer has no replay permission field and forbids replay.
      let profileOnly : Profile :=
        { signer := some
            { origin := originA,
              sign := fun request =>
                mkHeaders [("X-Profile-Sign", "p"), ("X-Profile-Path", request.url.path)] } }
      let kitProfileOnly ← newRunKit 10
      let resultProfileOnly ← runWith kitProfileOnly
        { kitProfileOnly.config with policy := retryPolicy, profile := some profileOnly }
        requestGet [.error .retryable, .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: profile-only signer forbids replay and returns the failure"
        (some (.transport .retryable)) (failureOf? resultProfileOnly)) && ok
      let profileOnlySends ← kitProfileOnly.scripted.logs.sends.get
      ok := (← checkEq "SIGN6: profile-only signer performs one send" 1
        profileOnlySends.size) && ok
      ok := (← checkEq "SIGN6: profile-only signer records zero sleeps"
        (#[] : Array Nat) (← kitProfileOnly.h.sleeps.get)) && ok
      match profileOnlySends.toList with
      | [req0] => do
          ok := (← checkEq "SIGN6: profile-only signer signed the single attempt"
            (some "p") (headerValue? req0.headers "X-Profile-Sign")) && ok
          ok := (← checkEq "SIGN6: profile-only signer trace records one attempt"
            (#[(req0, 1)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitProfileOnly.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: profile-only capture" "expected exactly one send"
          ok := false

      -- Non-idempotent POST is not replayed even with allowRetry := true.
      let kitPost ← newRunKit 10
      let resultPost ← runWith kitPost
        { kitPost.config with
          policy := retryPolicy
          signer := some (mkRetrySigner true) } requestPost
        [.error .retryable, .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: non-idempotent POST returns the terminal transport failure"
        (some (.transport .retryable)) (failureOf? resultPost)) && ok
      ok := (← checkEq "SIGN6: non-idempotent POST performs one send" 1
        (← kitPost.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN6: non-idempotent POST records zero sleeps"
        (#[] : Array Nat) (← kitPost.h.sleeps.get)) && ok

      -- Bounded route replay gating.
      let kitBoundedNoReplay ← newRunKit 10
      let resultBoundedNoReplay ← runBoundedWith kitBoundedNoReplay
        { kitBoundedNoReplay.config with
          policy := retryPolicy
          signer := some (mkRetrySigner false) } requestGet
        [.error (.error .retryable), .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: bounded allowRetry false returns terminal transport failure"
        (some (.error (.transport .retryable)))
        (boundedFailureOf? resultBoundedNoReplay)) && ok
      ok := (← checkEq "SIGN6: bounded allowRetry false performs one bounded send" 1
        (← kitBoundedNoReplay.scripted.logs.boundedSends.get).size) && ok
      ok := (← checkEq "SIGN6: bounded allowRetry false records zero sleeps"
        (#[] : Array Nat) (← kitBoundedNoReplay.h.sleeps.get)) && ok

      let kitBoundedReplay ← newRunKit 10
      let resultBoundedReplay ← runBoundedWith kitBoundedReplay
        { kitBoundedReplay.config with
          policy := retryPolicy
          signer := some (mkRetrySigner true) } requestGet
        [.error (.error .retryable), .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: bounded allowRetry true returns the final response"
        (some (snapResponse (okResponse 200))) (responseOf? resultBoundedReplay)) && ok
      let boundedReplaySends ← kitBoundedReplay.scripted.logs.boundedSends.get
      ok := (← checkEq "SIGN6: bounded allowRetry true performs two bounded sends" 2
        boundedReplaySends.size) && ok
      ok := (← checkEq "SIGN6: bounded allowRetry true records the retry delay"
        #[5] (← kitBoundedReplay.h.sleeps.get)) && ok
      match boundedReplaySends.toList with
      | [req0, req1] => do
          ok := (← checkEq "SIGN6: bounded attempt 1 encodes attempt 1 hop 0"
            (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: bounded attempt 2 encodes attempt 2 hop 0"
            (some "a2-h0-t11") (headerValue? req1.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: bounded trace carries both signed requests and numbers"
            (#[(req0, 1), (req1, 2)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitBoundedReplay.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: bounded replay capture" "expected exactly two bounded sends"
          ok := false

      -- Retryable 503 response gating.
      let kitStatusNoReplay ← newRunKit 10
      let resultStatusNoReplay ← runWith kitStatusNoReplay
        { kitStatusNoReplay.config with
          policy := retryPolicy
          signer := some (mkRetrySigner false) } requestGet
        [.ok (okResponse 503), .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: allowRetry false returns the 503 response"
        (some (snapResponse (okResponse 503))) (responseOf? resultStatusNoReplay)) && ok
      ok := (← checkEq "SIGN6: 503 with allowRetry false performs one send" 1
        (← kitStatusNoReplay.scripted.logs.sends.get).size) && ok
      ok := (← checkEq "SIGN6: 503 with allowRetry false records zero sleeps"
        (#[] : Array Nat) (← kitStatusNoReplay.h.sleeps.get)) && ok

      let kitStatusReplay ← newRunKit 10
      let resultStatusReplay ← runWith kitStatusReplay
        { kitStatusReplay.config with
          policy := retryPolicy
          signer := some (mkRetrySigner true) } requestGet
        [.ok (okResponse 503), .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: 503 with allowRetry true returns the final 200"
        (some (snapResponse (okResponse 200))) (responseOf? resultStatusReplay)) && ok
      let statusReplaySends ← kitStatusReplay.scripted.logs.sends.get
      ok := (← checkEq "SIGN6: 503 with allowRetry true performs two sends" 2
        statusReplaySends.size) && ok
      ok := (← checkEq "SIGN6: 503 replay records the retry delay"
        #[5] (← kitStatusReplay.h.sleeps.get)) && ok
      match statusReplaySends.toList with
      | [req0, req1] => do
          ok := (← checkEq "SIGN6: 503 retry attempt 1 signature"
            (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: 503 retry attempt 2 signature"
            (some "a2-h0-t11") (headerValue? req1.headers "X-Sign-Nonce")) && ok
          ok := (← checkTrue "SIGN6: 503 retry attempt 2 has no attempt 1 signature value"
            (!(req1.headers.any fun header => header.value == "a1-h0-t10"))) && ok
          ok := (← checkEq "SIGN6: 503 trace attempts carry signed requests and numbers"
            (#[(req0, 1), (req1, 2)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitStatusReplay.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: 503 replay capture" "expected exactly two sends"
          ok := false

      -- Stream GOAWAY/unprocessed gating and re-signing.
      let kitStreamNoReplay ← newRunKit 10
      let resultStreamNoReplay ← openStreamWithKit kitStreamNoReplay
        { kitStreamNoReplay.config with
          policy := retryPolicy
          signer := some (mkRetrySigner false) } requestGet .awaitOnly {} [goAwaySpec, okRawSpec]
      match resultStreamNoReplay with
      | .error failure => do
          reportFailure "SIGN6: stream open with allowRetry false"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN6: stream allowRetry false returns the terminal GOAWAY failure"
            (some (.stream (.transport TestError.goAway)) :
              Option (StreamPolicyFailure TestError))
            (streamAwaitFailureOf? awaitResult)) && ok
          let rawOpens ← kitStreamNoReplay.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN6: stream allowRetry false opens one raw handle" 1
            rawOpens.size) && ok
          ok := (← checkEq "SIGN6: stream allowRetry false records zero sleeps"
            (#[] : Array Nat) (← kitStreamNoReplay.h.sleeps.get)) && ok
          match rawOpens.toList with
          | [req0] => do
              ok := (← checkEq "SIGN6: stream allowRetry false streamTrace signed request"
                (#[(req0, 101)] : Array (RequestSnap × UInt32))
                (streamTraceAttempts (← kitStreamNoReplay.h.streamTraces.get))) && ok
              ok := (← checkEq "SIGN6: stream allowRetry false request attempt header"
                (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          | _ => do
              reportFailure "SIGN6: stream no-replay capture" "expected one raw open"
              ok := false

      let kitStreamReplay ← newRunKit 10
      let resultStreamReplay ← openStreamWithKit kitStreamReplay
        { kitStreamReplay.config with
          policy := retryPolicy
          signer := some (mkRetrySigner true) } requestGet .awaitOnly {} [goAwaySpec, okRawSpec]
      match resultStreamReplay with
      | .error failure => do
          reportFailure "SIGN6: stream open with allowRetry true"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN6: stream allowRetry true returns the final response"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          let rawOpens ← kitStreamReplay.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN6: stream allowRetry true opens two raw handles" 2
            rawOpens.size) && ok
          ok := (← checkEq "SIGN6: stream allowRetry true records the retry delay"
            #[5] (← kitStreamReplay.h.sleeps.get)) && ok
          ok := (← checkEq "SIGN6: stream replay samples now twice" 2
            (← kitStreamReplay.h.nowCalls.get)) && ok
          match rawOpens.toList with
          | [req0, req1] => do
              ok := (← checkEq "SIGN6: stream attempt 1 signed header attempt 1 hop 0"
                (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
              ok := (← checkEq "SIGN6: stream attempt 2 signed request carries attempt 2 hop 0"
                (some "a2-h0-t11") (headerValue? req1.headers "X-Sign-Nonce")) && ok
              ok := (← checkEq "SIGN6: stream attempt 2 hook sees no attempt 1 header"
                (some "no") (headerValue? req1.headers "X-Sign-Saw-Sign-Attempt")) && ok
              ok := (← checkTrue "SIGN6: stream attempt 2 has no attempt 1 signature value"
                (!(req1.headers.any fun header => header.value == "a1-h0-t10"))) && ok
              ok := (← checkEq "SIGN6: streamTrace carries both signed requests and ids"
                (#[(req0, 101), (req1, 102)] : Array (RequestSnap × UInt32))
                (streamTraceAttempts (← kitStreamReplay.h.streamTraces.get))) && ok
          | _ => do
              reportFailure "SIGN6: stream replay capture" "expected two raw opens"
              ok := false

      let kitStreamPost ← newRunKit 10
      let resultStreamPost ← openStreamWithKit kitStreamPost
        { kitStreamPost.config with
          policy := retryPolicy
          signer := some (mkRetrySigner false) } requestPost .awaitOnly {}
        [goAwaySpec, okRawSpec]
      match resultStreamPost with
      | .error failure => do
          reportFailure "SIGN6: non-idempotent GOAWAY stream open"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN6: non-idempotent GOAWAY with allowRetry false returns failure"
            (some (.stream (.transport TestError.goAway)) :
              Option (StreamPolicyFailure TestError))
            (streamAwaitFailureOf? awaitResult)) && ok
          ok := (← checkEq "SIGN6: non-idempotent GOAWAY with allowRetry false opens one raw"
            1 (← kitStreamPost.scripted.logs.rawOpens.get).size) && ok

      -- Redirect hop resets attempt to 1 and advances hop, re-signing each hop.
      let kitRedirect ← newRunKit 10
      let resultRedirect ← runWith kitRedirect
        { kitRedirect.config with
          policy := retryPolicy
          signer := some (mkRetrySigner true) } requestGet
        [.ok (responseWithLocation 302 "/next"), .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: redirect returns the final response"
        (some (snapResponse (okResponse 200))) (responseOf? resultRedirect)) && ok
      let redirectSends ← kitRedirect.scripted.logs.sends.get
      ok := (← checkEq "SIGN6: redirect performs one send per hop" 2 redirectSends.size) && ok
      ok := (← checkEq "SIGN6: redirect records zero retry sleeps"
        (#[] : Array Nat) (← kitRedirect.h.sleeps.get)) && ok
      match redirectSends.toList with
      | [req0, req1] => do
          ok := (← checkEq "SIGN6: hop 0 attempt 1 signed header"
            (some "a1-h0-t10") (headerValue? req0.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: hop 1 resets attempt to 1 and advances hop to 1"
            (some "a1-h1-t11") (headerValue? req1.headers "X-Sign-Nonce")) && ok
          ok := (← checkEq "SIGN6: hop 1 request carries the resolved next URL"
            urlNext req1.url) && ok
          ok := (← checkTrue "SIGN6: hop 1 request has no hop 0 signature value"
            (!(req1.headers.any fun header => header.value == "a1-h0-t10"))) && ok
          ok := (← checkEq "SIGN6: redirect trace attempts restart at 1 per hop"
            (#[(req0, 1), (req1, 1)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitRedirect.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: redirect capture" "expected two sends"
          ok := false

      -- No-signer control preserves existing transport and stream retry behavior.
      let kitControlGet ← newRunKit 10
      let resultControlGet ← runWith kitControlGet
        { kitControlGet.config with policy := retryPolicy } requestGet
        [.error .retryable, .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: no-signer GET retryable error replays to 200"
        (some (snapResponse (okResponse 200))) (responseOf? resultControlGet)) && ok
      let controlGetSends ← kitControlGet.scripted.logs.sends.get
      ok := (← checkEq "SIGN6: no-signer GET performs two sends" 2 controlGetSends.size) && ok
      ok := (← checkEq "SIGN6: no-signer GET records the retry delay"
        #[5] (← kitControlGet.h.sleeps.get)) && ok
      ok := (← checkEq "SIGN6: no-signer GET samples now zero times" 0
        (← kitControlGet.h.nowCalls.get)) && ok
      match controlGetSends.toList with
      | [req0, req1] => do
          ok := (← checkTrue "SIGN6: no-signer control requests keep empty headers"
            (req0.headers == #[] && req1.headers == #[])) && ok
          ok := (← checkEq "SIGN6: no-signer GET trace attempts align with sends"
            (#[(req0, 1), (req1, 2)] : Array (RequestSnap × Nat))
            (traceAttempts (← kitControlGet.h.traces.get))) && ok
      | _ => do
          reportFailure "SIGN6: no-signer GET capture" "expected two sends"
          ok := false

      let kitControlPost ← newRunKit 10
      let resultControlPost ← runWith kitControlPost
        { kitControlPost.config with policy := retryPolicy } requestPost
        [.error .retryable, .ok (okResponse 200)]
      ok := (← checkEq "SIGN6: no-signer POST stays unreplayed"
        (some (.transport .retryable)) (failureOf? resultControlPost)) && ok
      ok := (← checkEq "SIGN6: no-signer POST performs one send" 1
        (← kitControlPost.scripted.logs.sends.get).size) && ok

      let kitControlStream ← newRunKit 10
      let resultControlStream ← openStreamWithKit kitControlStream
        { kitControlStream.config with policy := retryPolicy } requestGet .awaitOnly {}
        [goAwaySpec, okRawSpec]
      match resultControlStream with
      | .error failure => do
          reportFailure "SIGN6: no-signer stream GOAWAY open"
            s!"unexpected failure {repr failure}"
          ok := false
      | .ok stream => do
          let awaitResult ← stream.await
          ok := (← checkEq "SIGN6: no-signer stream GOAWAY replays to 200"
            (some (snapResponse (okResponse 200))) (responseOf? awaitResult)) && ok
          let rawOpens ← kitControlStream.scripted.logs.rawOpens.get
          ok := (← checkEq "SIGN6: no-signer stream GOAWAY opens two raw handles" 2
            rawOpens.size) && ok
          ok := (← checkEq "SIGN6: no-signer stream GOAWAY records the retry delay"
            #[5] (← kitControlStream.h.sleeps.get)) && ok
          ok := (← checkEq "SIGN6: no-signer stream samples now zero times" 0
            (← kitControlStream.h.nowCalls.get)) && ok
          match rawOpens.toList with
          | [req0, req1] => do
              ok := (← checkTrue "SIGN6: no-signer stream requests keep empty headers"
                (req0.headers == #[] && req1.headers == #[])) && ok
              ok := (← checkEq "SIGN6: no-signer stream trace aligns with raw opens"
                (#[(req0, 101), (req1, 102)] : Array (RequestSnap × UInt32))
                (streamTraceAttempts (← kitControlStream.h.streamTraces.get))) && ok
          | _ => do
              reportFailure "SIGN6: no-signer stream capture" "expected two raw opens"
              ok := false
      pure ok

/-! ### SIGN7 — Pure `Http.Client.Signer` surface, header merge, and prepared-hop composition -/

def requestResultSnap? (result : Except SignerFailure Request) : Option RequestSnap :=
  match result with
  | .ok request => some (snap request)
  | .error _ => none

def requestResultHeaders? (result : Except SignerFailure Request) :
    Option (Array Header) :=
  match result with
  | .ok request => some request.headers
  | .error _ => none

def requestResultError? (result : Except SignerFailure Request) : Option SignerFailure :=
  match result with
  | .ok _ => none
  | .error error => some error

def checkSign7 : IO Bool := do
  match Origin.ofUrl? urlA, Origin.ofUrl? urlB with
  | some originA, some originB => do
      let mut ok := true
      let context : SignerContext := { attempt := 3, hop := 2, timestampMs := 999 }
      let sourceStub : BodySource :=
        { openReader := throw (IO.userError "pure signer path must not open a source") }
      let requestA : Request := { url := urlA }
      let requestB : Request := { url := urlB }
      let requestFtp : Request := { url := urlFtp }
      let requestWhole : Request := { url := urlA, body := utf8 "WHOLE" }
      let requestSource : Request := { url := urlA, bodySource := some sourceStub }
      let digestPre : BodyDigest :=
        { algorithm := "pre", value := utf8 "pre:xyz", origin := .streaming }

      -- Destination refusals and explicit allow.
      let boundSigner : RequestSigner :=
        { destination := .bound originA, sign := fun _ _ => .error "called" }
      ok := (← checkTrue "SIGN7: checkDestination accepts matching origin"
        (destOK (RequestSigner.checkDestination boundSigner requestA))) && ok
      ok := (← checkEq "SIGN7: checkDestination refuses wrong origin"
        (some (.wrongDestination originA originB))
        (destError? (RequestSigner.checkDestination boundSigner requestB))) && ok
      ok := (← checkEq "SIGN7: checkDestination refuses unresolved origin"
        (some (.unresolvedDestination urlFtp))
        (destError? (RequestSigner.checkDestination boundSigner requestFtp))) && ok
      let anySigner : RequestSigner :=
        { destination := .any, sign := fun _ _ => mkHeaders [("X-Any", "yes")] }
      ok := (← checkTrue "SIGN7: checkDestination .any accepts a foreign origin"
        (destOK (RequestSigner.checkDestination anySigner requestB))) && ok

      -- bodyView pure views.
      ok := (← checkEq "SIGN7: bodyView no body is empty"
        "empty" (bodySummary (RequestSigner.bodyView requestA))) && ok
      ok := (← checkEq "SIGN7: bodyView whole body is whole"
        "whole:WHOLE" (bodySummary (RequestSigner.bodyView requestWhole))) && ok
      ok := (← checkEq "SIGN7: bodyView source without digest is streaming none"
        "streaming:none" (bodySummary (RequestSigner.bodyView requestSource))) && ok
      ok := (← checkEq "SIGN7: bodyView source with digest passes the given digest"
        "streaming:streaming:pre:pre:xyz"
        (bodySummary (RequestSigner.bodyView requestSource (some digestPre)))) && ok

      -- apply: .wholeBytes refuses before hook and precomputed use.
      let wholeBytesApplySigner : RequestSigner :=
        { destination := .bound originA, bodyRequirement := .wholeBytes,
          precomputedDigest? := fun _ => some digestPre,
          sign := fun _ _ => .error "called" }
      let resultApplyWhole := RequestSigner.apply wholeBytesApplySigner context requestSource
      ok := (← checkEq "SIGN7: apply refuses .wholeBytes with unbufferableBody"
        (some .unbufferableBody) (requestResultError? resultApplyWhole)) && ok
      ok := (← checkEq "SIGN7: apply .wholeBytes does not call the hook"
        false (requestResultError? resultApplyWhole == some (.refused "called"))) && ok

      -- apply: precomputed digest is normalized to origin .precomputed.
      let preApplySigner : RequestSigner :=
        { destination := .bound originA, bodyRequirement := .wholeOrDigest,
          precomputedDigest? := fun _ => some digestPre,
          streamingDigest? := some concatFold,
          sign := fun _ request => mkHeaders [("X-Sign-Body", bodySummary request.body)] }
      let resultApplyPre := RequestSigner.apply preApplySigner context requestSource
      match resultApplyPre with
      | .error failure => do
          reportFailure "SIGN7: apply with precomputed digest succeeds"
            s!"unexpected error {repr failure}"
          ok := false
      | .ok request => do
          ok := (← checkEq "SIGN7: apply normalizes precomputed digest origin"
            (some "streaming:precomputed:pre:pre:xyz")
            (headerValue? request.headers "X-Sign-Body")) && ok
          ok := (← checkTrue "SIGN7: apply preserves the body source"
            request.bodySource.isSome) && ok

      -- apply: .wholeOrDigest refuses .streaming none before hook.
      let noDigestApplySigner : RequestSigner :=
        { destination := .bound originA, sign := fun _ _ => .error "called" }
      let resultApplyNone := RequestSigner.apply noDigestApplySigner context requestSource
      ok := (← checkEq "SIGN7: apply .wholeOrDigest refuses streaming none"
        (some .unbufferableBody) (requestResultError? resultApplyNone)) && ok
      ok := (← checkEq "SIGN7: apply .wholeOrDigest does not call the hook"
        false (requestResultError? resultApplyNone == some (.refused "called"))) && ok

      -- apply: .any accepts .streaming none; whole and empty views also apply.
      let anyApplySigner : RequestSigner :=
        { destination := .bound originA, bodyRequirement := .any,
          sign := fun _ request => mkHeaders [("X-Sign-Body", bodySummary request.body)] }
      let resultApplyAny := RequestSigner.apply anyApplySigner context requestSource
      ok := (← checkEq "SIGN7: apply .any accepts streaming none"
        (some "streaming:none")
        (requestResultHeaders? resultApplyAny >>= fun headers =>
          headerValue? headers "X-Sign-Body")) && ok
      let resultApplyWhole := RequestSigner.apply anyApplySigner context requestWhole
      ok := (← checkEq "SIGN7: apply whole body exposes whole view"
        (some "whole:WHOLE")
        (requestResultHeaders? resultApplyWhole >>= fun headers =>
          headerValue? headers "X-Sign-Body")) && ok
      let resultApplyEmpty := RequestSigner.apply anyApplySigner context requestA
      ok := (← checkEq "SIGN7: apply empty body exposes empty view"
        (some "empty")
        (requestResultHeaders? resultApplyEmpty >>= fun headers =>
          headerValue? headers "X-Sign-Body")) && ok

      -- applyBody enforces requirement and rechecks destination.
      let resultApplyBodyRequirement :=
        RequestSigner.applyBody noDigestApplySigner context requestA (.streaming none)
      ok := (← checkEq "SIGN7: applyBody enforces bodyRequirement before hook"
        (some .unbufferableBody) (requestResultError? resultApplyBodyRequirement)) && ok
      let resultApplyBodyWrong :=
        RequestSigner.applyBody boundSigner context requestB
          (.whole (utf8 "x"))
      ok := (← checkEq "SIGN7: applyBody rechecks destination before body and hook"
        (some (.wrongDestination originA originB))
        (requestResultError? resultApplyBodyWrong)) && ok

      -- applyBody merges headers deterministically over case-insensitive request headers.
      let mergeSigner : RequestSigner :=
        { destination := .any,
          sign := fun _ request =>
            mkHeaders [
              ("x-a", "new"),
              ("X-C", "added"),
              ("X-Body", bodySummary request.body)
            ] }
      let mergeRequest : Request :=
        { method := .post, url := urlA, headers := #[hdr "X-A" "old", hdr "X-B" "keep"] }
      let resultMerge :=
        RequestSigner.applyBody mergeSigner context mergeRequest (.whole (utf8 "BODY"))
      let expectedMergeHeaders : Array Header :=
        #[hdr "x-a" "new", hdr "X-B" "keep", hdr "X-Body" "whole:BODY",
          hdr "X-C" "added"]
      let expectedMergeSnap : RequestSnap :=
        { method := .post, url := urlA, headers := expectedMergeHeaders,
          body := ByteArray.empty, hasSource := false }
      ok := (← checkEq "SIGN7: applyBody merges signer headers deterministically over request"
        (some expectedMergeSnap) (requestResultSnap? resultMerge)) && ok

      -- prepareBaseRequest none leaves request untouched; some profile resolves layers.
      let baseRequest : Request :=
        { method := .post, url := urlA, headers := #[hdr "X-Request" "r", hdr "X-Override" "request-override"],
          body := utf8 "B" }
      let resultPrepareNone := prepareBaseRequest none baseRequest
      ok := (← checkEq "SIGN7: prepareBaseRequest none leaves request untouched"
        (some (snap baseRequest)) (requestResultSnap? resultPrepareNone)) && ok

      let profile : Profile :=
        { defaultHeaders := #[hdr "X-Default" "d", hdr "x-dup" "default-dup"]
          auth := some (.bearer "tok")
          overrides :=
            #[hdr "X-Override" "o", hdr "X-Default" "override-default"] }
      let resultPrepareProfile := prepareBaseRequest (some profile) baseRequest
      let expectedProfileHeaders : Array Header :=
        #[hdr "Authorization" "Bearer tok", hdr "X-Default" "override-default",
          hdr "x-dup" "default-dup", hdr "X-Override" "request-override",
          hdr "X-Request" "r"]
      let expectedProfileSnap : RequestSnap :=
        { method := .post, url := urlA, headers := expectedProfileHeaders,
          body := utf8 "B", hasSource := false }
      ok := (← checkEq "SIGN7: prepareBaseRequest resolves defaults/auth/overrides deterministically"
        (some expectedProfileSnap) (requestResultSnap? resultPrepareProfile)) && ok

      let badProfile : Profile := { auth := some (.bearer "bad\nvalue") }
      let resultPrepareBad := prepareBaseRequest (some badProfile) baseRequest
      ok := (← checkEq "SIGN7: prepareBaseRequest maps invalid auth to header failure"
        (some (.header (.controlInValue "Authorization")))
        (requestResultError? resultPrepareBad)) && ok

      -- signHop applies profile signer first, then RequestSigner sees its header.
      let profileWithSigner : Profile :=
        { signer := some
            { origin := originA,
              sign := fun _ => mkHeaders [("X-Profile-Signer", "p1")] } }
      let secondSigner : RequestSigner :=
        { destination := .bound originA,
          sign := fun _ request =>
            let saw := (headerValue? request.headers "X-Profile-Signer").getD "absent"
            mkHeaders [("X-Second-Saw-Profile", saw)] }
      let hopRequest : Request :=
        { url := urlA, headers := #[hdr "X-Base" "b"] }
      let resultHop := signHop (some profileWithSigner) (some secondSigner) context hopRequest
      match resultHop with
      | .error failure => do
          reportFailure "SIGN7: signHop profile then request signer succeeds"
            s!"unexpected error {repr failure}"
          ok := false
      | .ok request => do
          ok := (← checkEq "SIGN7: signHop keeps the profile signer header"
            (some "p1") (headerValue? request.headers "X-Profile-Signer")) && ok
          ok := (← checkEq "SIGN7: signHop second signer sees the profile signer header"
            (some "p1") (headerValue? request.headers "X-Second-Saw-Profile")) && ok
          ok := (← checkEq "SIGN7: signHop keeps the base request header"
            (some "b") (headerValue? request.headers "X-Base")) && ok

      -- signHop maps profile SignerError to the corresponding SignerFailure.
      let secondAnyError : RequestSigner :=
        { destination := .any, sign := fun _ _ => .error "second-called" }
      let profileUnresolved : Profile :=
        { signer := some { origin := originA, sign := fun _ => mkHeaders [("X-P", "p")] } }
      ok := (← checkEq "SIGN7: signHop maps profile unresolved destination"
        (some (.unresolvedDestination urlFtp))
        (requestResultError?
          (signHop (some profileUnresolved) (some secondAnyError) context requestFtp))) && ok
      let resultHopWrong :=
        signHop (some profileUnresolved) (some secondAnyError) context requestB
      ok := (← checkEq "SIGN7: signHop maps profile wrong origin to wrongDestination"
        (some (.wrongDestination originA originB))
        (requestResultError? resultHopWrong)) && ok
      ok := (← checkTrue "SIGN7: signHop stops after a profile wrong-origin refusal"
        (requestResultError? resultHopWrong != some (.refused "second-called"))) && ok
      let profileRefused : Profile :=
        { signer := some { origin := originA, sign := fun _ => .error "deny" } }
      let resultHopRefused :=
        signHop (some profileRefused) (some secondAnyError) context requestA
      ok := (← checkEq "SIGN7: signHop maps profile refusal to refused"
        (some (.refused "deny")) (requestResultError? resultHopRefused)) && ok
      ok := (← checkTrue "SIGN7: signHop stops after a profile refusal"
        (requestResultError? resultHopRefused != some (.refused "second-called"))) && ok

      let resultHopUnchanged := signHop none none context hopRequest
      ok := (← checkEq "SIGN7: signHop with no profile or signer leaves request unchanged"
        (some (snap hopRequest)) (requestResultSnap? resultHopUnchanged)) && ok

      -- SignerFailure.describe stable strings for every constructor.
      ok := (← checkEq "SIGN7: describe header emptyName"
        "signer: header emptyName"
        (SignerFailure.describe (.header .emptyName))) && ok
      ok := (← checkEq "SIGN7: describe header nonTokenName"
        "signer: header nonTokenName Bad Name"
        (SignerFailure.describe (.header (.nonTokenName "Bad Name")))) && ok
      ok := (← checkEq "SIGN7: describe header controlInValue"
        "signer: header controlInValue Authorization"
        (SignerFailure.describe (.header (.controlInValue "Authorization")))) && ok
      ok := (← checkEq "SIGN7: describe unresolvedDestination"
        "signer: unresolvedDestination ftp://files.example/"
        (SignerFailure.describe (.unresolvedDestination urlFtp))) && ok
      ok := (← checkEq "SIGN7: describe wrongDestination"
        "signer: wrongDestination expected https://a.example:443 actual https://b.example:443"
        (SignerFailure.describe (.wrongDestination originA originB))) && ok
      ok := (← checkEq "SIGN7: describe unbufferableBody"
        "signer: unbufferableBody"
        (SignerFailure.describe .unbufferableBody)) && ok
      ok := (← checkEq "SIGN7: describe sourceReadFailed"
        "signer: sourceReadFailed disk"
        (SignerFailure.describe (.sourceReadFailed "disk"))) && ok
      ok := (← checkEq "SIGN7: describe refused"
        "signer: refused no-key"
        (SignerFailure.describe (.refused "no-key"))) && ok

      -- BodyDigest.origin default and explicit value.
      let digestDefault : BodyDigest := { algorithm := "a", value := utf8 "v" }
      ok := (← checkEq "SIGN7: BodyDigest.origin defaults to precomputed"
        DigestOrigin.precomputed digestDefault.origin) && ok
      let digestStreaming : BodyDigest :=
        { algorithm := "a", value := utf8 "v", origin := .streaming }
      ok := (← checkEq "SIGN7: BodyDigest.origin preserves streaming"
        DigestOrigin.streaming digestStreaming.origin) && ok
      pure ok
  | _, _ => do
      reportFailure "SIGN7: fixture origins" "urlA or urlB has no canonical origin"
      pure false

end SignerContract

open SignerContract

def main : IO UInt32 := do
  let mut allOk := true
  allOk := (← checkSign1) && allOk
  allOk := (← checkSign2) && allOk
  allOk := (← checkSign3) && allOk
  allOk := (← checkSign4) && allOk
  allOk := (← checkSign5) && allOk
  allOk := (← checkSign6) && allOk
  allOk := (← checkSign7) && allOk
  if allOk then
    IO.println "signer contract: all assertions passed"
    pure 0
  else
    IO.println "FAIL signer contract: at least one assertion failed"
    pure 1
