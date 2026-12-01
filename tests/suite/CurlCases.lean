/-
  The `TransportCurl` public-route cases.

  `TransportCurl.exchange` returns one whole `Http.Response`; there is no stream, event, or
  trailer surface, and the response is complete only after curl exits. The cases therefore bind
  fixed, close-delimited, 204/304, HEAD, a malformed response paired with a valid control, a
  preflight refusal paired with a valid control, a raw 302 response, and one authorised
  real-clock deadline against `/stall`.

  The chunked response's decoded body and status are checked, but the trailer field cannot be
  observed through the public response. That case is a `GAP`, not a pass, and a second `GAP`
  names the missing incremental surface. No assertion claims a trailer, a stream, or elapsed time
  beyond the deadline's ten-second ceiling.
-/
import TransportCurl
import SuiteReport

open Http
open TransportCurl
open SuiteReport

namespace SuiteCurl

def utf8 (text : String) : ByteArray := text.toUTF8

def urlFor (port : Nat) (path : String) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path }

def requestFor (port : Nat) (path : String) (method : Method := .get) : Request :=
  { method, url := urlFor port path }

def fixedControl (failures : Failures) (label : String) (port : Nat) : IO Bool := do
  match ← exchange {} (requestFor port "/fixed") with
  | .error error => do
    failures.add (label ++ ": valid control") (toString error)
    pure false
  | .ok response =>
    failures.eqBytes (label ++ ": valid control body") (utf8 "hello") response.body

def fixedCase (port : Nat) : IO Bool :=
  runCase "curl-fixed" fun failures => do
    match ← exchange {} (requestFor port "/fixed") with
    | .error error => do
      failures.add "curl-fixed" (toString error)
      pure false
    | .ok response => do
      let a ← failures.eq "curl-fixed: status" 200 response.status.code
      let b ← failures.eqBytes "curl-fixed: body" (utf8 "hello") response.body
      let c ← failures.eq "curl-fixed: version" Version.http11 response.version
      pure (a && b && c)

def chunkedGap (port : Nat) : IO Bool :=
  runGapCase "curl-chunked-trailer"
    "curl's whole-response API exposes no trailer or stream surface; the decoded chunked body and status were checked, but the X-Trailer field is not observable"
    fun failures => do
      match ← exchange {} (requestFor port "/chunked") with
      | .error error => do
        failures.add "curl-chunked-trailer" (toString error)
        pure false
      | .ok response => do
        let a ← failures.eq "curl-chunked-trailer: status" 200 response.status.code
        let b ← failures.eqBytes "curl-chunked-trailer: decoded body" (utf8 "hello")
          response.body
        pure (a && b)

def streamingGap : IO Bool :=
  runGapCase "gap-curl-streaming"
    "TransportCurl returns one whole response; body pieces, trailer events, and cancellation are not observable through its public surface"
    fun _ => pure true

def closeCase (port : Nat) : IO Bool :=
  runCase "curl-close" fun failures => do
    match ← exchange {} (requestFor port "/close") with
    | .error error => do
      failures.add "curl-close" (toString error)
      pure false
    | .ok response => do
      let a ← failures.eq "curl-close: status" 200 response.status.code
      let b ← failures.eqBytes "curl-close: body" (utf8 "close-delimited") response.body
      pure (a && b)

def noBodyPath (failures : Failures) (label : String) (port : Nat) (path : String)
    (code : Nat) : IO Bool := do
  match ← exchange {} (requestFor port path) with
  | .error error => do
    failures.add label (toString error)
    pure false
  | .ok response => do
    let a ← failures.eq (label ++ ": status") code response.status.code
    let b ← failures.eqBytes (label ++ ": no body") ByteArray.empty response.body
    pure (a && b)

def noBodyCase (port : Nat) : IO Bool :=
  runCase "curl-no-body" fun failures => do
    let a ← noBodyPath failures "curl-no-body 204" port "/nobody204" 204
    let b ← noBodyPath failures "curl-no-body 304" port "/nobody304" 304
    pure (a && b)

def headCase (port : Nat) : IO Bool :=
  runCase "curl-head" fun failures => do
    match ← exchange {} (requestFor port "/head" .head) with
    | .error error => do
      failures.add "curl-head" (toString error)
      pure false
    | .ok response => do
      let a ← failures.eq "curl-head: status" 200 response.status.code
      let b ← failures.eqBytes "curl-head: no body" ByteArray.empty response.body
      pure (a && b)

def malformedCase (port : Nat) : IO Bool :=
  runCase "curl-malformed" fun failures => do
    match ← exchange {} (requestFor port "/malformed") with
    | .error (.protocolError _) => do
      let b ← fixedControl failures "curl-malformed" port
      pure b
    | .error error => do
      failures.add "curl-malformed: typed protocol refusal" (toString error)
      pure false
    | .ok _ => do
      failures.add "curl-malformed: typed protocol refusal" "a malformed response completed"
      pure false

def preflightCase (port : Nat) : IO Bool :=
  runCase "curl-preflight" fun failures => do
    let refused ← exchange {} { method := .head, url := urlFor port "/fixed", body := utf8 "x" }
    let a ←
      match refused with
      | .error (.invalidRequest _) => pure true
      | .error error => do
        failures.add "curl-preflight: typed invalid request" (toString error)
        pure false
      | .ok _ => do
        failures.add "curl-preflight: typed invalid request" "the exchange started"
        pure false
    let b ← fixedControl failures "curl-preflight" port
    pure (a && b)

def deadlineCase (port : Nat) : IO Bool :=
  runCase "curl-deadline" fun failures => do
    let started ← IO.monoMsNow
    match ← exchange { deadlineMs := some 1000 } (requestFor port "/stall") with
    | .error .deadlineExceeded => do
      let elapsed := (← IO.monoMsNow) - started
      failures.true "curl-deadline: under the ten-second ceiling" (elapsed < 10000)
    | .error error => do
      failures.add "curl-deadline: exact typed deadline error" (toString error)
      pure false
    | .ok _ => do
      failures.add "curl-deadline: exact typed deadline error" "a response arrived"
      pure false

def redirectCase (port : Nat) : IO Bool :=
  runCase "curl-redirect-raw" fun failures => do
    match ← exchange {} (requestFor port "/redirect") with
    | .error error => do
      failures.add "curl-redirect-raw" (toString error)
      pure false
    | .ok response => do
      let a ← failures.eq "curl-redirect-raw: status is returned raw" 302 response.status.code
      let b ← failures.eq "curl-redirect-raw: Location is preserved"
        (some "/fixed") (response.header? "location")
      let c ← failures.eqBytes "curl-redirect-raw: no body is invented"
        ByteArray.empty response.body
      pure (a && b && c)

def run (port : Nat) : IO Bool := do
  let mut ok := true
  ok := (← fixedCase port) && ok
  ok := (← chunkedGap port) && ok
  ok := (← closeCase port) && ok
  ok := (← noBodyCase port) && ok
  ok := (← headCase port) && ok
  ok := (← malformedCase port) && ok
  ok := (← preflightCase port) && ok
  ok := (← redirectCase port) && ok
  ok := (← streamingGap) && ok
  pure ok

end SuiteCurl
