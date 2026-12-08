/-
  Policy decision-table checks for the retry, redirect and reuse decisions, through the public
  `Http.Policy` entry points only.

  Actor: an HTTP package consumer that holds a request and a response as `Http.Value` data and
  asks a policy what to do next. Boundary: the returned decision value. No check opens a socket,
  reads a clock, or supplies randomness; jitter is a literal and a redirect destination arrives
  already resolved.

  Retry cases bind the default policy's attempt and delay schedule, the idempotence refusal, the
  maximum-attempt boundary, the exponential cap, zero and caller-supplied jitter, and the rule
  that a decoded failure code decides even when the attempt also flags a transport failure.
  Redirect cases bind 301 and 302 POST-to-GET, GET and HEAD preservation, 303 including HEAD,
  307 and 308 preservation, the unsupported 3xx reasons, the hop boundary, body and stale
  framing-field changes, credential stripping for same- and cross-origin destinations including
  case and default-port spellings, and removal of a caller-supplied Host after every followed
  redirect, with the returned URL bound to the destination. Redirect cases also bind a preserved
  body source to the caller's own factory and ordered pieces, and a dropped body to a source that
  is positively cleared. Reuse cases bind the HTTP/1.1 and
  HTTP/1.0
  defaults, `close` winning over `keep-alive`, comma-separated and mixed-case tokens, no-body
  completion, and incomplete or close-delimited bodies.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/policy/Check.lean
-/
import Http.Policy.Retry
import Http.Policy.Redirect
import Http.Policy.Reuse

open Http

namespace PolicyCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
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

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance
in this toolchain, so byte comparisons report their content through this function. -/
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

/-- The first position at which two piece arrays differ, counting a length difference as a
difference at the shorter array's size. `none` means the arrays hold the same pieces in the same
order. -/
partial def firstPieceMismatch (expected actual : Array ByteArray) (index : Nat := 0)
    : Option Nat :=
  if index < expected.size && index < actual.size then
    if expected[index]! == actual[index]! then
      firstPieceMismatch expected actual (index + 1)
    else
      some index
  else if expected.size == actual.size then
    none
  else
    some index

/-- Compare two piece arrays structurally, without flattening: the same number of pieces, each
byte-identical and in the same order. A mismatch names the first differing position, so a
lookalike that yields the same total bytes with different boundaries fails. -/
def checkEqPieces (label : String) (expected actual : Array ByteArray) : IO Bool :=
  match firstPieceMismatch expected actual with
  | none => do
    IO.println s!"PASS {label}"
    pure true
  | some index => do
    let expectedPiece := expected[index]?.getD ByteArray.empty
    let actualPiece := actual[index]?.getD ByteArray.empty
    reportFailure label
      (s!"piece {index}: expected {describeBytes expectedPiece}, "
        ++ s!"got {describeBytes actualPiece} "
        ++ s!"(expected {expected.size} pieces, got {actual.size})")
    pure false

/-! ## Fixtures -/

def utf8 (text : String) : ByteArray := text.toUTF8

/-- Build fixture headers through the public smart constructor. A refused fixture header is
reported by the caller as a failed check rather than silently dropped. -/
def headersOf? (pairs : Array (String × String)) : Except HeaderError (Array Header) := do
  let headers ← pairs.toList.mapM fun (name, value) => Header.of? name value
  pure headers.toArray

def requestOf? (method : Method) (url : Url) (pairs : Array (String × String))
    (body : ByteArray) : Except HeaderError Request := do
  let headers ← headersOf? pairs
  pure { method := method, url := url, headers := headers, body := body }

def headerValue? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def checkHeaderPresent (label : String) (headers : Array Header)
    (name expectedValue : String) : IO Bool :=
  match headerValue? headers name with
  | some actual => checkEq label expectedValue actual
  | none => do
    reportFailure label s!"expected a {name} field, but it was absent"
    pure false

def checkHeaderAbsent (label : String) (headers : Array Header) (name : String) : IO Bool :=
  match headerValue? headers name with
  | none => do
    IO.println s!"PASS {label}"
    pure true
  | some actual => do
    reportFailure label s!"expected no {name} field, got {repr actual}"
    pure false

def statusOf (code : Nat) : Status := { code := code }

def attemptAt (count : Nat) (code : Option Nat) (transportFailure : Bool)
    : Http.Policy.Retry.Attempt Nat :=
  { attempt := count, code := code, transportFailure := transportFailure }

/-! ## Retry -/

def checkRetryDefaults : IO Bool := do
  let defaults : Http.Policy.Retry.Policy Nat := {}
  let a ← checkEq "R0: the default max attempts counts the first call as one of three"
    3 defaults.maxAttempts
  let b ← checkEq "R0: the default initial delay is 200 ms" 200 defaults.initialDelayMs
  let c ← checkEq "R0: the default multiplier is 2" 2 defaults.multiplier
  let d ← checkEq "R0: the default delay cap is 20000 ms" 20000 defaults.maxDelayMs
  let e ← checkEq "R0: the default jitter cap is zero" 0 defaults.jitterCapMs
  pure (a && b && c && d && e)

def retryPolicy : Http.Policy.Retry.Policy Nat :=
  { retryableCodes := [408, 429, 500, 502, 503, 504] }

def checkRetryDecisions : IO Bool := do
  let a ← checkEq "R1: an idempotent call retries a retryable decoded code"
    (Http.Policy.Retry.Decision.retry 200)
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 (some 503) false) 0)
  let b ← checkTrue "R2: GET is idempotent" (Http.Policy.Retry.isIdempotent .get)
  let c ← checkTrue "R2: HEAD is idempotent" (Http.Policy.Retry.isIdempotent .head)
  let d ← checkTrue "R2: PUT is idempotent" (Http.Policy.Retry.isIdempotent .put)
  let e ← checkTrue "R2: DELETE is idempotent" (Http.Policy.Retry.isIdempotent .delete)
  let f ← checkTrue "R2: POST is not idempotent"
    (!(Http.Policy.Retry.isIdempotent .post))
  let g ← checkTrue "R2: PATCH is not idempotent"
    (!(Http.Policy.Retry.isIdempotent .patch))
  let h ← checkEq "R2: a non-idempotent call stops even on a retryable code"
    Http.Policy.Retry.Decision.stop
    (Http.Policy.Retry.Policy.decide retryPolicy
      (Http.Policy.Retry.isIdempotent .post) (attemptAt 1 (some 503) false) 0)
  let i ← checkEq "R3: an idempotent call stops on a terminal code"
    Http.Policy.Retry.Decision.stop
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 (some 400) false) 0)
  let j ← checkEq "R5: a transport failure with no decoded code is retryable"
    (Http.Policy.Retry.Decision.retry 200)
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 none true) 0)
  let k ← checkEq
    "R5: a transport failure and a nonretryable decoded code stops, because the code decides"
    Http.Policy.Retry.Decision.stop
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 (some 400) true) 0)
  let l ← checkEq
    "R5: a retryable decoded code is retried even when the transport flag is also set"
    (Http.Policy.Retry.Decision.retry 200)
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 (some 503) true) 0)
  let m ← checkEq "R5: no decoded code and no transport failure stops"
    Http.Policy.Retry.Decision.stop
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 none false) 0)
  pure (a && b && c && d && e && f && g && h && i && j && k && l && m)

def checkRetryAttempts : IO Bool := do
  let a ← checkEq "R4: attempt 1 of the default three retries"
    (Http.Policy.Retry.Decision.retry 200)
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 (some 503) false) 0)
  let b ← checkEq "R4: attempt 2 of the default three retries"
    (Http.Policy.Retry.Decision.retry 400)
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 2 (some 503) false) 0)
  let c ← checkEq "R4: attempt 3 of the default three stops at the cap"
    Http.Policy.Retry.Decision.stop
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 3 (some 503) false) 0)
  let one : Http.Policy.Retry.Policy Nat :=
    { maxAttempts := 1, retryableCodes := [503] }
  let d ← checkEq "R4: a one-attempt policy stops after the first call"
    Http.Policy.Retry.Decision.stop
    (Http.Policy.Retry.Policy.decide one true (attemptAt 1 (some 503) false) 0)
  let firstAttempt := Http.Policy.Retry.Attempt.first Nat (some 503)
  let e ← checkEq "R4: the first attempt carries count 1" 1 firstAttempt.attempt
  let nextAttempt := Http.Policy.Retry.Attempt.next Nat firstAttempt (some 502) false
  let f ← checkEq "R4: the next attempt after the first carries count 2" 2 nextAttempt.attempt
  pure (a && b && c && d && e && f)

def slowRetryPolicy : Http.Policy.Retry.Policy Nat :=
  { maxAttempts := 100, initialDelayMs := 200, maxDelayMs := 20000, multiplier := 2
    retryableCodes := [503] }

def checkRetryDelay : IO Bool := do
  let a ← checkEq "R6: the delay after the first failed attempt is the initial delay" 200
    (Http.Policy.Retry.Policy.delayFor slowRetryPolicy 1)
  let b ← checkEq "R6: the delay after the second failed attempt doubles" 400
    (Http.Policy.Retry.Policy.delayFor slowRetryPolicy 2)
  let c ← checkEq "R6: the delay after the third failed attempt doubles again" 800
    (Http.Policy.Retry.Policy.delayFor slowRetryPolicy 3)
  let d ← checkEq "R6: the exponential schedule caps at maxDelayMs" 20000
    (Http.Policy.Retry.Policy.delayFor slowRetryPolicy 8)
  let e ← checkEq "R6: a later attempt stays at the cap" 20000
    (Http.Policy.Retry.Policy.delayFor slowRetryPolicy 30)
  let f ← checkEq "R6: the decision delay follows the same exponential schedule"
    (Http.Policy.Retry.Decision.retry 800)
    (Http.Policy.Retry.Policy.decide slowRetryPolicy true (attemptAt 3 (some 503) false) 0)
  pure (a && b && c && d && e && f)

def checkRetryJitter : IO Bool := do
  let a ← checkEq "R7: a zero jitter cap leaves the delay unchanged"
    (Http.Policy.Retry.Decision.retry 200)
    (Http.Policy.Retry.Policy.decide retryPolicy true (attemptAt 1 (some 503) false) 9999)
  let cappedJitter : Http.Policy.Retry.Policy Nat :=
    { retryPolicy with jitterCapMs := 100 }
  let b ← checkEq "R7: caller jitter is reduced modulo cap+1 and added"
    (Http.Policy.Retry.Decision.retry 248)
    (Http.Policy.Retry.Policy.decide cappedJitter true (attemptAt 1 (some 503) false) 250)
  let totalCap : Http.Policy.Retry.Policy Nat :=
    { maxAttempts := 10, initialDelayMs := 200, maxDelayMs := 200, multiplier := 2
      jitterCapMs := 100, retryableCodes := [503] }
  let c ← checkEq "R7: jitter is included in the maxDelayMs cap"
    (Http.Policy.Retry.Decision.retry 200)
    (Http.Policy.Retry.Policy.decide totalCap true (attemptAt 1 (some 503) false) 50)
  let first : Http.Policy.Retry.Decision :=
    Http.Policy.Retry.Policy.decide cappedJitter true (attemptAt 1 (some 503) false) 250
  let second : Http.Policy.Retry.Decision :=
    Http.Policy.Retry.Policy.decide cappedJitter true (attemptAt 1 (some 503) false) 250
  let d ← checkEq "R7: identical inputs give an identical decision with no randomness"
    first second
  pure (a && b && c && d)

/-! ## Redirect -/

def policyOrigin : Url :=
  { scheme := "https", host := "api.example", path := "/things" }

def sameOriginDestination : Url :=
  { scheme := "https", host := "api.example", path := "/moved" }

def defaultPortDestination : Url :=
  { scheme := "https", host := "API.Example", port := some 443, path := "/moved" }

def otherOriginDestination : Url :=
  { scheme := "https", host := "other.example", path := "/moved" }

def httpSameHostDestination : Url :=
  { scheme := "http", host := "api.example", path := "/moved" }

def explicitPortDestination : Url :=
  { scheme := "https", host := "api.example", port := some 8443, path := "/moved" }

def staleHeaders : Array (String × String) :=
  #[("Authorization", "Bearer secret"), ("Cookie", "session=abc"),
    ("Proxy-Authorization", "Basic cHJveHk="), ("X-Trace", "keep"),
    ("Content-Type", "text/plain"), ("Content-Length", "3"),
    ("Transfer-Encoding", "chunked")]

def redirectBody : ByteArray := utf8 "abc"

/-- The caller's pieces, distinctive so that a body of the same declared length cannot pass for
them. -/
def redirectSourcePieces : Array ByteArray :=
  #[utf8 "first-piece-of-input-source", utf8 "second-piece-of-input-source"]

def redirectSourceLength : Nat :=
  redirectSourcePieces.foldl (fun total piece => total + piece.size) 0

/-- The caller's body source factory, together with the input-owned probe its factory sets when it
runs. Retaining this source means the followed request opens this factory; a lookalike source of
the same declared length neither touches the probe nor yields these pieces. -/
def redirectSourceWithProbe (pieces : Array ByteArray) : IO (BodySource × IO.Ref Bool) := do
  let probe ← IO.mkRef false
  let length := pieces.foldl (fun total piece => total + piece.size) 0
  let source : BodySource :=
    { length := some length
      openReader := do
        probe.set true
        let cursor ← IO.mkRef (0 : Nat)
        pure { next := do
          let index ← cursor.get
          match pieces[index]? with
          | some piece =>
              cursor.set (index + 1)
              pure (.piece piece)
          | none => pure .end } }
  pure (source, probe)

/-- The caller's framing field agrees with the source's declared length, and no chunked field
contradicts it. -/
def sourceHeaders : Array (String × String) :=
  #[("Content-Type", "text/plain"), ("Content-Length", toString redirectSourceLength)]

def sourceRequestOf? (method : Method) (url : Url)
    (pairs : Array (String × String)) (source : BodySource)
    : Except HeaderError Request := do
  let headers ← headersOf? pairs
  pure { method := method, url := url, headers := headers
         bodySource := some source }

def checkFollowWith (label : String) (limits : Http.Policy.Redirect.Limits) (hops : Nat)
    (fixture : Except HeaderError Request) (status : Status) (destination : Url)
    (asserted : Http.Policy.Redirect.Next → IO Bool) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match Http.Policy.Redirect.decide limits hops request status destination with
    | .follow next => asserted next
    | .notFollowed reason => do
      reportFailure label s!"expected a followed redirect, got {repr reason}"
      pure false

def checkRefusedWith (label : String) (limits : Http.Policy.Redirect.Limits) (hops : Nat)
    (fixture : Except HeaderError Request) (status : Status) (destination : Url)
    (expected : Http.Policy.Redirect.Reason) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match Http.Policy.Redirect.decide limits hops request status destination with
    | .notFollowed actual => checkEq label expected actual
    | .follow _ => do
      reportFailure label "expected the redirect not to be followed, but it was"
      pure false

def checkNextRequest (label : String) (next : Http.Policy.Redirect.Next)
    (expectedMethod : Method) (expectedUrl : Url) (expectedBody : ByteArray) : IO Bool := do
  let a ← checkEq s!"{label}: the next request method" expectedMethod next.request.method
  let b ← checkEq s!"{label}: the next request URL is the resolved destination"
    expectedUrl next.request.url
  let c ← checkEqBytes s!"{label}: the next request body" expectedBody next.request.body
  pure (a && b && c)

def checkRedirectPost : IO Bool := do
  let post := requestOf? .post policyOrigin staleHeaders redirectBody
  let a ← checkFollowWith "D1: 301 replays a POST as a bodiless GET"
    { maxRedirects := 10 } 0 post (statusOf 301) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D1" next .get sameOriginDestination ByteArray.empty
      let len ← checkHeaderAbsent "D1: the stale Content-Length field is removed"
        next.request.headers "Content-Length"
      let te ← checkHeaderAbsent "D1: the stale Transfer-Encoding field is removed"
        next.request.headers "Transfer-Encoding"
      let auth ← checkHeaderPresent "D1: a same-origin hop keeps Authorization"
        next.request.headers "Authorization" "Bearer secret"
      let crossed ← checkEq "D1: a same-origin hop is not marked cross-origin"
        false next.crossOrigin
      pure (body && len && te && auth && crossed))
  let b ← checkFollowWith "D1: 302 replays a POST as a bodiless GET"
    { maxRedirects := 10 } 0 post (statusOf 302) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D1" next .get sameOriginDestination ByteArray.empty
      let crossed ← checkEq "D1: a 302 same-origin hop is not marked cross-origin"
        false next.crossOrigin
      pure (body && crossed))
  pure (a && b)

def checkRedirectOtherMethods : IO Bool := do
  let getWithBody := requestOf? .get policyOrigin
    #[("Content-Length", "3"), ("X-Trace", "keep")] redirectBody
  let a ← checkFollowWith "D1: 301 keeps a GET and its body"
    { maxRedirects := 10 } 0 getWithBody (statusOf 301) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D1" next .get sameOriginDestination redirectBody
      let len ← checkHeaderPresent "D1: a preserved GET body keeps Content-Length"
        next.request.headers "Content-Length" "3"
      pure (body && len))
  let head := requestOf? .head policyOrigin #[("Content-Length", "3")] redirectBody
  let b ← checkFollowWith "D1: 301 keeps HEAD as HEAD and preserves its body"
    { maxRedirects := 10 } 0 head (statusOf 301) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D1" next .head sameOriginDestination redirectBody
      let len ← checkHeaderPresent "D1: a preserved HEAD body keeps Content-Length"
        next.request.headers "Content-Length" "3"
      pure (body && len))
  let patch := requestOf? .patch policyOrigin #[("Content-Length", "3")] redirectBody
  let c ← checkFollowWith "D1: 302 keeps a non-POST method and its body"
    { maxRedirects := 10 } 0 patch (statusOf 302) sameOriginDestination (fun next =>
      checkNextRequest "D1" next .patch sameOriginDestination redirectBody)
  pure (a && b && c)

def checkRedirect303 : IO Bool := do
  let post := requestOf? .post policyOrigin staleHeaders redirectBody
  let a ← checkFollowWith "D2: 303 turns POST into GET and drops the body"
    { maxRedirects := 10 } 0 post (statusOf 303) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D2" next .get sameOriginDestination ByteArray.empty
      let len ← checkHeaderAbsent "D2: 303 removes Content-Length"
        next.request.headers "Content-Length"
      let te ← checkHeaderAbsent "D2: 303 removes Transfer-Encoding"
        next.request.headers "Transfer-Encoding"
      let contentType ← checkHeaderPresent "D2: 303 keeps a non-framing field"
        next.request.headers "Content-Type" "text/plain"
      pure (body && len && te && contentType))
  let head := requestOf? .head policyOrigin #[("Content-Length", "3")] redirectBody
  let b ← checkFollowWith "D2: 303 keeps HEAD as HEAD and drops the body"
    { maxRedirects := 10 } 0 head (statusOf 303) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D2" next .head sameOriginDestination ByteArray.empty
      let len ← checkHeaderAbsent "D2: 303 removes Content-Length from the HEAD request"
        next.request.headers "Content-Length"
      pure (body && len))
  pure (a && b)

def checkRedirect307308 : IO Bool := do
  let post := requestOf? .post policyOrigin staleHeaders redirectBody
  let a ← checkFollowWith "D3: 307 preserves method and body"
    { maxRedirects := 10 } 0 post (statusOf 307) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D3" next .post sameOriginDestination redirectBody
      let len ← checkHeaderPresent "D3: 307 preserves the Content-Length field"
        next.request.headers "Content-Length" "3"
      let te ← checkHeaderPresent "D3: 307 preserves the Transfer-Encoding field"
        next.request.headers "Transfer-Encoding" "chunked"
      let auth ← checkHeaderPresent "D3: a same-origin 307 keeps Authorization"
        next.request.headers "Authorization" "Bearer secret"
      let cookie ← checkHeaderPresent "D3: a same-origin 307 keeps Cookie"
        next.request.headers "Cookie" "session=abc"
      let proxy ← checkHeaderPresent "D3: a same-origin 307 keeps Proxy-Authorization"
        next.request.headers "Proxy-Authorization" "Basic cHJveHk="
      pure (body && len && te && auth && cookie && proxy))
  let b ← checkFollowWith "D3: 308 preserves method and body"
    { maxRedirects := 10 } 0 post (statusOf 308) sameOriginDestination (fun next => do
      let body ← checkNextRequest "D3" next .post sameOriginDestination redirectBody
      let len ← checkHeaderPresent "D3: 308 preserves the framing field"
        next.request.headers "Content-Length" "3"
      pure (body && len))
  pure (a && b)

def checkRedirectCrossOrigin : IO Bool := do
  let post := requestOf? .post policyOrigin staleHeaders redirectBody
  let a ← checkFollowWith "D4: a cross-origin 307 keeps the method and body"
    { maxRedirects := 10 } 0 post (statusOf 307) otherOriginDestination (fun next => do
      let body ← checkNextRequest "D4" next .post otherOriginDestination redirectBody
      let auth ← checkHeaderAbsent "D4: a cross-origin hop strips Authorization"
        next.request.headers "Authorization"
      let cookie ← checkHeaderAbsent "D4: a cross-origin hop strips Cookie"
        next.request.headers "Cookie"
      let proxy ← checkHeaderAbsent "D4: a cross-origin hop strips Proxy-Authorization"
        next.request.headers "Proxy-Authorization"
      let trace ← checkHeaderPresent "D4: a cross-origin hop keeps other fields"
        next.request.headers "X-Trace" "keep"
      let crossed ← checkEq "D4: the crossing is reported so credentials can be re-supplied"
        true next.crossOrigin
      pure (body && auth && cookie && proxy && trace && crossed))
  let b ← checkFollowWith "D5: an implicit HTTPS 443 equals an explicit :443"
    { maxRedirects := 10 } 0 post (statusOf 307) defaultPortDestination (fun next => do
      let auth ← checkHeaderPresent "D5: a default-port hop keeps Authorization"
        next.request.headers "Authorization" "Bearer secret"
      let crossed ← checkEq "D5: a default-port hop is not marked cross-origin"
        false next.crossOrigin
      pure (auth && crossed))
  let c ← checkFollowWith "D5: a scheme change is cross-origin"
    { maxRedirects := 10 } 0 post (statusOf 307) httpSameHostDestination (fun next => do
      let auth ← checkHeaderAbsent "D5: a scheme change strips Authorization"
        next.request.headers "Authorization"
      let crossed ← checkEq "D5: a scheme change reports a crossing" true next.crossOrigin
      pure (auth && crossed))
  let d ← checkFollowWith "D5: a different explicit port is cross-origin"
    { maxRedirects := 10 } 0 post (statusOf 307) explicitPortDestination (fun next => do
      let auth ← checkHeaderAbsent "D5: a port change strips Authorization"
        next.request.headers "Authorization"
      let crossed ← checkEq "D5: a port change reports a crossing" true next.crossOrigin
      pure (auth && crossed))
  pure (a && b && c && d)

def checkRedirectHostAuthority : IO Bool := do
  let fixture := requestOf? .post policyOrigin #[("Host", "api.example")] redirectBody
  let inputControl ← match fixture with
    | .error error => do
      reportFailure "D8: the Host fixture header"
        s!"a fixture header was refused: {repr error}"
      pure false
    | .ok request =>
      checkEq "D8: the input request carries the caller Host before the redirect"
        (some "api.example") (headerValue? request.headers "Host")
  let a ← checkFollowWith "D8: an unchanged-authority hop removes the caller Host"
    { maxRedirects := 10 } 0 fixture (statusOf 307) sameOriginDestination (fun next => do
      let url ← checkEq "D8: the unchanged-authority target is the resolved destination"
        sameOriginDestination next.request.url
      let host ← checkHeaderAbsent "D8: an unchanged-authority hop leaves no caller Host"
        next.request.headers "Host"
      pure (url && host))
  let b ← checkFollowWith "D8: an implicit-to-explicit default-port hop removes the caller Host"
    { maxRedirects := 10 } 0 fixture (statusOf 307) defaultPortDestination (fun next => do
      let url ← checkEq "D8: the default-port target is the resolved destination"
        defaultPortDestination next.request.url
      let host ← checkHeaderAbsent "D8: a default-port hop leaves no caller Host"
        next.request.headers "Host"
      pure (url && host))
  let c ← checkFollowWith "D8: a cross-origin hop removes the caller Host"
    { maxRedirects := 10 } 0 fixture (statusOf 307) otherOriginDestination (fun next => do
      let url ← checkEq "D8: the cross-origin target is the resolved destination"
        otherOriginDestination next.request.url
      let host ← checkHeaderAbsent "D8: a cross-origin hop leaves no caller Host"
        next.request.headers "Host"
      pure (url && host))
  pure (inputControl && a && b && c)

def checkOriginComparison : IO Bool := do
  let a ← checkTrue
    "D5: host comparison ignores case and an implicit HTTPS 443 equals an explicit :443"
    (Http.Policy.Redirect.sameOrigin policyOrigin defaultPortDestination)
  let b ← checkTrue "D5: an implicit HTTP 80 equals an explicit :80"
    (Http.Policy.Redirect.sameOrigin
      { scheme := "http", host := "api.example" }
      { scheme := "http", host := "API.EXAMPLE", port := some 80 })
  let c ← checkTrue "D5: a scheme change with matching hosts is a different origin"
    (!(Http.Policy.Redirect.sameOrigin policyOrigin
      { scheme := "http", host := "api.example", port := some 80 }))
  let d ← checkTrue "D5: a non-default explicit port is a different origin"
    (!(Http.Policy.Redirect.sameOrigin policyOrigin explicitPortDestination))
  pure (a && b && c && d)

/-- Pull every piece from a fresh cursor, reporting the first source error. -/
partial def drainBody (reader : BodyReader) (pieces : Array ByteArray := #[])
    : IO (Array ByteArray × Option String) := do
  let observation ← reader.next
  match observation with
  | .piece piece => drainBody reader (pieces.push piece)
  | .end => pure (pieces, none)
  | .error detail => pure (pieces, some detail)

/-- Assert that the source a followed request carries is the caller's own factory. Opening it runs
the caller's input-owned probe, and draining it yields the caller's original pieces in their
original order and boundaries, so a lookalike source of the same declared length fails even when it
yields the same total byte count. -/
def checkFollowedSource (label : String) (probe : IO.Ref Bool)
    (pieces : Array ByteArray) (carried : Option BodySource) : IO Bool := do
  let (drained, failure) ← match carried with
    | some source => do
      let reader ← source.openReader
      drainBody reader
    | none => pure ((#[] : Array ByteArray), none)
  let touched ← probe.get
  let factoryRan ← checkTrue
    s!"{label}: the followed request runs the caller's own source factory" touched
  let yielded ←
    match failure with
    | some detail => do
      reportFailure
        s!"{label}: the followed request yields the caller's original ordered pieces" detail
      pure false
    | none =>
      checkEqPieces
        s!"{label}: the followed request yields exactly the caller's original pieces in order"
        pieces drained
  pure (factoryRan && yielded)

/-- Positively observe that the input request's body source is live: opening it runs its own
input-owned probe and drains exactly its original pieces in order. This makes a body-dropping
redirect's cleared source a real observation rather than an absence that was vacuous from the
start. -/
def checkInputSource (label : String) (probe : IO.Ref Bool)
    (pieces : Array ByteArray) (fixture : Except HeaderError Request) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match request.bodySource with
    | none => do
      reportFailure label "expected the input request to carry a body source, but it carried none"
      pure false
    | some source => do
      let reader ← source.openReader
      let (drained, failure) ← drainBody reader
      let touched ← probe.get
      let present ← checkTrue s!"{label}: the input request's own source factory runs" touched
      let yielded ←
        match failure with
        | some detail => do
          reportFailure s!"{label}: the input request yields its original ordered pieces" detail
          pure false
        | none =>
          checkEqPieces
            s!"{label}: the input request yields exactly its original pieces in order"
            pieces drained
      pure (present && yielded)

/-- A redirect that preserves the body preserves its source with its piece boundaries, and a
redirect that drops the body clears the source and the whole-body bytes. The preserving hop opens
the caller's own source factory and compares pieces one by one. The dropping hop uses a separate
input source, opened through its own probe before the decision, so its cleared source is a
positive absence rather than an unobserved field. -/
def checkRedirectSourceFate : IO Bool := do
  let (preservedSource, preservedProbe) ← redirectSourceWithProbe redirectSourcePieces
  let preservedPost := sourceRequestOf? .post policyOrigin sourceHeaders preservedSource
  let preserved ← checkFollowWith "D9: a body-preserving 307 retains the body source"
    { maxRedirects := 10 } 0 preservedPost (statusOf 307) sameOriginDestination (fun next => do
      let identity ← checkFollowedSource
        "D9: the followed 307 request retains the caller's body source"
        preservedProbe redirectSourcePieces next.request.bodySource
      let body ← checkEqBytes "D9: the followed 307 request invents no whole-body duplicate"
        ByteArray.empty next.request.body
      pure (identity && body))
  let (droppedSource, droppedProbe) ← redirectSourceWithProbe redirectSourcePieces
  let droppedPost := sourceRequestOf? .post policyOrigin sourceHeaders droppedSource
  let inputControl ← checkInputSource
    "D9: the body-dropping 303 input carries a live source of its own"
    droppedProbe redirectSourcePieces droppedPost
  let dropped ← checkFollowWith "D9: a body-dropping 303 clears the body source"
    { maxRedirects := 10 } 0 droppedPost (statusOf 303) sameOriginDestination (fun next => do
      let cleared ← checkTrue "D9: the followed 303 request carries no body source"
        next.request.bodySource.isNone
      let body ← checkEqBytes "D9: the followed 303 request carries no whole-body body"
        ByteArray.empty next.request.body
      pure (cleared && body))
  pure (preserved && inputControl && dropped)

def checkRedirectRefusals : IO Bool := do
  let get := requestOf? .get policyOrigin #[] ByteArray.empty
  let a ← checkRefusedWith "D6: 300 is not followed"
    { maxRedirects := 10 } 0 get (statusOf 300) sameOriginDestination
    (.unsupportedRedirectStatus 300)
  let b ← checkRefusedWith "D6: 304 is not followed"
    { maxRedirects := 10 } 0 get (statusOf 304) sameOriginDestination
    (.unsupportedRedirectStatus 304)
  let c ← checkRefusedWith "D6: 305 is not followed"
    { maxRedirects := 10 } 0 get (statusOf 305) sameOriginDestination
    (.unsupportedRedirectStatus 305)
  let d ← checkRefusedWith "D6: 306 is not followed"
    { maxRedirects := 10 } 0 get (statusOf 306) sameOriginDestination
    (.unsupportedRedirectStatus 306)
  let e ← checkRefusedWith "D6: an unknown 3xx is not followed"
    { maxRedirects := 10 } 0 get (statusOf 399) sameOriginDestination
    (.unsupportedRedirectStatus 399)
  let f ← checkRefusedWith "D6: a non-3xx status is not a redirect"
    { maxRedirects := 10 } 0 get (statusOf 200) sameOriginDestination
    (.notRedirect 200)
  pure (a && b && c && d && e && f)

def checkRedirectHops : IO Bool := do
  let get := requestOf? .get policyOrigin #[] ByteArray.empty
  let limits : Http.Policy.Redirect.Limits := { maxRedirects := 2 }
  let a ← checkFollowWith "D7: hop 0 of a cap of 2 follows and counts one"
    limits 0 get (statusOf 307) sameOriginDestination (fun next =>
      checkEq "D7: the followed count is one" 1 next.followed)
  let b ← checkFollowWith "D7: hop 1 of a cap of 2 follows and counts two"
    limits 1 get (statusOf 307) sameOriginDestination (fun next =>
      checkEq "D7: the followed count is two" 2 next.followed)
  let c ← checkRefusedWith "D7: hop 2 of a cap of 2 is refused at the cap"
    limits 2 get (statusOf 307) sameOriginDestination (.hopLimit 2)
  let d ← checkRefusedWith "D7: a cap of zero refuses the first hop"
    { maxRedirects := 0 } 0 get (statusOf 301) sameOriginDestination (.hopLimit 0)
  pure (a && b && c && d)

/-! ## Reuse -/

def http11 : Version := Version.http11

def http10 : Version := { major := 1, minor := some 0 }

def connectionHeaders? (values : Array String) : Except HeaderError (Array Header) :=
  headersOf? (values.map fun value => ("Connection", value))

def checkReuse (label : String) (expected : Http.Policy.Reuse.Decision)
    (version : Version) (headers : Except HeaderError (Array Header))
    (body : Http.Policy.Reuse.BodyState) : IO Bool :=
  match headers with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok headers => checkEq label expected (Http.Policy.Reuse.decide version headers body)

def checkReuseVersions : IO Bool := do
  let noneH := headersOf? #[]
  let a ← checkReuse "U1: HTTP/1.1 with no Connection field is reusable"
    Http.Policy.Reuse.Decision.reusable http11 noneH .noBody
  let b ← checkReuse "U2: HTTP/1.1 with Connection: close is not reusable"
    (Http.Policy.Reuse.Decision.notReusable .connectionClose) http11
    (connectionHeaders? #["close"]) .noBody
  let c ← checkReuse "U2: Connection: Close is matched without case"
    (Http.Policy.Reuse.Decision.notReusable .connectionClose) http11
    (connectionHeaders? #["Close"]) .noBody
  let d ← checkReuse "U2: close wins in a comma-separated list with keep-alive"
    (Http.Policy.Reuse.Decision.notReusable .connectionClose) http11
    (connectionHeaders? #["keep-alive, CLOSE"]) .noBody
  let e ← checkReuse "U1: a keep-alive token on HTTP/1.1 is still reusable"
    Http.Policy.Reuse.Decision.reusable http11
    (connectionHeaders? #["keep-alive"]) .noBody
  let f ← checkReuse "U3: HTTP/1.0 with no Connection field closes by default"
    (Http.Policy.Reuse.Decision.notReusable .http10Default) http10 noneH .noBody
  let g ← checkReuse "U4: HTTP/1.0 with Connection: keep-alive is reusable"
    Http.Policy.Reuse.Decision.reusable http10
    (connectionHeaders? #["keep-alive"]) .noBody
  let h ← checkReuse "U4: close wins over keep-alive on HTTP/1.0"
    (Http.Policy.Reuse.Decision.notReusable .connectionClose) http10
    (connectionHeaders? #["keep-alive, close"]) .noBody
  pure (a && b && c && d && e && f && g && h)

def checkReuseBodies : IO Bool := do
  let noneH := headersOf? #[]
  let a ← checkReuse "U5: a no-body response is complete"
    Http.Policy.Reuse.Decision.reusable http11 noneH .noBody
  let b ← checkReuse "U5: a fixed body with zero bytes remaining is complete"
    Http.Policy.Reuse.Decision.reusable http11 noneH (.fixed 0)
  let c ← checkReuse "U5: a fixed body with bytes remaining is not reusable"
    (Http.Policy.Reuse.Decision.notReusable .incompleteBody) http11 noneH (.fixed 3)
  let d ← checkReuse "U5: a chunked body that received its terminal chunk is complete"
    Http.Policy.Reuse.Decision.reusable http11 noneH (.chunked true)
  let e ← checkReuse "U5: a chunked body still in progress is not reusable"
    (Http.Policy.Reuse.Decision.notReusable .incompleteBody) http11 noneH (.chunked false)
  let f ← checkReuse "U5: a close-delimited body is never reusable"
    (Http.Policy.Reuse.Decision.notReusable .closeDelimitedBody) http11 noneH .untilClose
  let g ← checkReuse "U5: HTTP/1.0 keep-alive still refuses a close-delimited body"
    (Http.Policy.Reuse.Decision.notReusable .closeDelimitedBody) http10
    (connectionHeaders? #["keep-alive"]) .untilClose
  pure (a && b && c && d && e && f && g)

def checkReuseTokens : IO Bool := do
  let a ← checkReuse "U7: repeated Connection fields are combined"
    (Http.Policy.Reuse.Decision.notReusable .connectionClose) http11
    (connectionHeaders? #["keep-alive", "close"]) .noBody
  let b ← checkReuse "U7: whitespace around a token is ignored"
    Http.Policy.Reuse.Decision.reusable http10
    (connectionHeaders? #[" keep-alive "]) .noBody
  pure (a && b)

def checkReuseUnsupportedVersions : IO Bool := do
  let noneH := headersOf? #[]
  let http2 : Version := { major := 2, minor := none }
  let http1NoMinor : Version := { major := 1, minor := none }
  let http09 : Version := { major := 0, minor := some 9 }
  let a ← checkReuse "U6: HTTP/2 fails closed"
    (Http.Policy.Reuse.Decision.notReusable
      (Http.Policy.Reuse.Reason.unsupportedVersion http2)) http2 noneH .noBody
  let b ← checkReuse "U6: HTTP/1 without a minor version fails closed"
    (Http.Policy.Reuse.Decision.notReusable
      (Http.Policy.Reuse.Reason.unsupportedVersion http1NoMinor)) http1NoMinor noneH .noBody
  let c ← checkReuse "U6: HTTP/0.9 fails closed"
    (Http.Policy.Reuse.Decision.notReusable
      (Http.Policy.Reuse.Reason.unsupportedVersion http09)) http09 noneH .noBody
  pure (a && b && c)

/-! ## C4: extension methods in the retry policy -/

/-- An extension method's semantics are unknown to this policy, so a method not explicitly known
to be safe to replay is treated as non-idempotent: the policy stops even for a retryable code.
The six built-in methods keep their established idempotence, which this run also asserts. -/
def checkExtensionMethodPolicy : IO Bool := do
  match Method.ofString? "PURGE" with
  | none => do
    reportFailure "R2: PURGE parses as an extension method" "the method parser returned none"
    pure false
  | some purge => do
    let a ← checkTrue "R2: an extension method is not idempotent"
      (!(Http.Policy.Retry.isIdempotent purge))
    let b ← checkEq "R2: retry policy stops for an extension method on a retryable code"
      Http.Policy.Retry.Decision.stop
      (Http.Policy.Retry.Policy.decide retryPolicy
        (Http.Policy.Retry.isIdempotent purge) (attemptAt 1 (some 503) false) 0)
    let c ←
      match Method.ofString? "OPTIONS" with
      | some options =>
        checkTrue "R2: an extension method is non-idempotent even where a named method has known semantics"
          (!(Http.Policy.Retry.isIdempotent options))
      | none => do
        reportFailure "R2: OPTIONS parses as an extension method" "the method parser returned none"
        pure false
    pure (a && b && c)

end PolicyCheck

open PolicyCheck

/-! ## Public signatures the checks rest on -/

#check @Http.Policy.Retry.Policy.decide
#check @Http.Policy.Retry.isIdempotent
#check @Http.Policy.Redirect.decide
#check @Http.Policy.Redirect.sameOrigin
#check @Http.Policy.Reuse.decide

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkRetryDefaults) && allOk
  allOk := (← checkRetryDecisions) && allOk
  allOk := (← checkRetryAttempts) && allOk
  allOk := (← checkRetryDelay) && allOk
  allOk := (← checkRetryJitter) && allOk
  allOk := (← checkExtensionMethodPolicy) && allOk
  allOk := (← checkRedirectPost) && allOk
  allOk := (← checkRedirectOtherMethods) && allOk
  allOk := (← checkRedirect303) && allOk
  allOk := (← checkRedirect307308) && allOk
  allOk := (← checkRedirectCrossOrigin) && allOk
  allOk := (← checkRedirectHostAuthority) && allOk
  allOk := (← checkRedirectSourceFate) && allOk
  allOk := (← checkOriginComparison) && allOk
  allOk := (← checkRedirectRefusals) && allOk
  allOk := (← checkRedirectHops) && allOk
  allOk := (← checkReuseVersions) && allOk
  allOk := (← checkReuseBodies) && allOk
  allOk := (← checkReuseTokens) && allOk
  allOk := (← checkReuseUnsupportedVersions) && allOk
  if allOk then
    IO.println "policy check: all assertions passed"
  else
    throw (IO.userError "policy check: at least one assertion failed")
