/-
  The `TransportStd` public-route cases.

  Each case starts a real exchange against the tracked loopback fixture peer and observes the
  public `Event` stream: fixed, chunked-with-trailer, close-delimited, 204/304, HEAD, a malformed
  response paired with a valid control, a preflight request refusal paired with a valid control,
  a raw 302 response, and one authorised real-clock deadline against `/stall`. No case asserts
  elapsed time except the deadline's hard ten-second ceiling.

  The response trailers are visible on this route as `Event.trailers`, so the chunked case binds
  the trailer field rather than reporting a gap.
  No retry or redirect decision is driven through these exchanges. `EngineCases` covers
  the in-memory Session seam, and `PoolCases` covers pooled transport through the concrete
  adapters; adapter-driven Session retry and redirect remain untested.
-/
import TransportStd
import SuiteReport

open Http
open Http.Wire
open TransportStd
open SuiteReport

namespace SuiteStd

def utf8 (text : String) : ByteArray := text.toUTF8

def urlFor (port : Nat) (path : String) : Url :=
  { scheme := "http", host := "127.0.0.1", port := some port, path }

def requestFor (port : Nat) (path : String) (method : Method := .get) : Request :=
  { method, url := urlFor port path }

def header? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header => if header.nameEq name then some header.value else none

def headOf? (events : Array Event) : Option ResponseHead :=
  events.findSome? fun event =>
    match event with
    | .head head => some head
    | _ => none

def trailersOf? (events : Array Event) : Option (Array Header) :=
  events.findSome? fun event =>
    match event with
    | .trailers fields => some fields
    | _ => none

def bodyBytes (events : Array Event) : ByteArray :=
  events.foldl (fun accumulated event =>
    match event with
    | .body bytes => accumulated ++ bytes
    | _ => accumulated) .empty

def hasBody (events : Array Event) : Bool :=
  events.any fun event =>
    match event with
    | .body _ => true
    | _ => false

def lastIsComplete (events : Array Event) : Bool :=
  if events.isEmpty then
    false
  else
    match events[events.size - 1]? with
    | some .complete => true
    | _ => false

/-- Pull every event until the exchange reports no more, or a typed failure ends it. -/
partial def collect (stream : Exchange) (events : Array Event) (fuel : Nat) :
    IO (Except Error (Array Event)) := do
  if fuel == 0 then
    pure (.ok events)
  else
    match ← nextEvent stream with
    | .error error => pure (.error error)
    | .ok none => pure (.ok events)
    | .ok (some event) => collect stream (events.push event) (fuel - 1)

def expectFixed (failures : Failures) (label : String) (port : Nat) : IO Bool := do
  match ← exchange {} (requestFor port "/fixed") with
  | .error error => do
    failures.add label (toString error)
    pure false
  | .ok stream => do
    match ← collect stream #[] 10000 with
    | .error error => do
      failures.add label (toString error)
      pure false
    | .ok events => do
      let a ←
        match headOf? events with
        | none => do
          failures.add (label ++ ": head") "no head event arrived"
          pure false
        | some head => failures.eq (label ++ ": status") 200 head.status.code
      let b ← failures.eqBytes (label ++ ": body") (utf8 "hello")
        (bodyBytes events)
      let c ← failures.true (label ++ ": completion") (lastIsComplete events)
      let d ←
        match trailersOf? events with
        | some fields => failures.eqHeaders (label ++ ": empty trailers") #[] fields
        | none => do
          failures.add (label ++ ": trailers") "no trailer event arrived"
          pure false
      pure (a && b && c && d)

def fixedCase (port : Nat) : IO Bool :=
  runCase "std-fixed" fun failures => expectFixed failures "std-fixed" port

def chunkedCase (port : Nat) : IO Bool :=
  runCase "std-chunked-trailer" fun failures => do
    match ← exchange {} (requestFor port "/chunked") with
    | .error error => do
      failures.add "std-chunked-trailer" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-chunked-trailer" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-chunked-trailer: head" "no head event arrived"
            pure false
          | some head => failures.eq "std-chunked-trailer: status" 200 head.status.code
        let b ← failures.eqBytes "std-chunked-trailer: body" (utf8 "hello")
          (bodyBytes events)
        let c ← failures.true "std-chunked-trailer: completion" (lastIsComplete events)
        let d ←
          match Header.of? "X-Trailer" "yes" with
          | .error error => do
            failures.add "std-chunked-trailer: expected trailer" (reprStr error)
            pure false
          | .ok expected => do
            let found ←
              match trailersOf? events with
              | some fields => failures.eqHeaders "std-chunked-trailer: trailer fields" #[expected] fields
              | none => do
                failures.add "std-chunked-trailer: trailer fields" "no trailer event arrived"
                pure false
            pure found
        pure (a && b && c && d)

def closeCase (port : Nat) : IO Bool :=
  runCase "std-close" fun failures => do
    match ← exchange {} (requestFor port "/close") with
    | .error error => do
      failures.add "std-close" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-close" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-close: head" "no head event arrived"
            pure false
          | some head => failures.eq "std-close: status" 200 head.status.code
        let b ← failures.eqBytes "std-close: body"
          (utf8 "close-delimited") (bodyBytes events)
        let c ← failures.true "std-close: completion" (lastIsComplete events)
        pure (a && b && c)

def noBodyRoute (failures : Failures) (label : String) (port : Nat) (path : String)
    (code : Nat) : IO Bool := do
  match ← exchange {} (requestFor port path) with
  | .error error => do
    failures.add label (toString error)
    pure false
  | .ok stream => do
    match ← collect stream #[] 10000 with
    | .error error => do
      failures.add label (toString error)
      pure false
    | .ok events => do
      let a ←
        match headOf? events with
        | none => do
          failures.add (label ++ ": head") "no head event arrived"
          pure false
        | some head => failures.eq (label ++ ": status") code head.status.code
      let b ← failures.true (label ++ ": no body event") (!hasBody events)
      let c ← failures.true (label ++ ": completion") (lastIsComplete events)
      pure (a && b && c)

def noBodyCase (port : Nat) : IO Bool :=
  runCase "std-no-body" fun failures => do
    let a ← noBodyRoute failures "std-no-body 204" port "/nobody204" 204
    let b ← noBodyRoute failures "std-no-body 304" port "/nobody304" 304
    pure (a && b)

def headCase (port : Nat) : IO Bool :=
  runCase "std-head" fun failures => do
    match ← exchange {} (requestFor port "/head" .head) with
    | .error error => do
      failures.add "std-head" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-head" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-head: head" "no head event arrived"
            pure false
          | some head => failures.eq "std-head: status" 200 head.status.code
        let b ← failures.true "std-head: no body event" (!hasBody events)
        let c ← failures.true "std-head: completion" (lastIsComplete events)
        pure (a && b && c)

def fixedControl (failures : Failures) (label : String) (port : Nat) : IO Bool := do
  match ← exchange {} (requestFor port "/fixed") with
  | .error error => do
    failures.add (label ++ ": valid control") (toString error)
    pure false
  | .ok stream => do
    match ← collect stream #[] 10000 with
    | .error error => do
      failures.add (label ++ ": valid control") (toString error)
      pure false
    | .ok events =>
      failures.eqBytes (label ++ ": valid control body")
        (utf8 "hello") (bodyBytes events)

def malformedCase (port : Nat) : IO Bool :=
  runCase "std-malformed" fun failures => do
    match ← exchange {} (requestFor port "/malformed") with
    | .error error => do
      failures.add "std-malformed" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        let a ← failures.eq "std-malformed: typed wire refusal"
          (.protocolFailed (.wire .duplicateContentLength)) error
        let b ← fixedControl failures "std-malformed" port
        pure (a && b)
      | .ok _ => do
        failures.add "std-malformed" "a malformed response completed"
        pure false

def preflightCase (port : Nat) : IO Bool :=
  runCase "std-preflight" fun failures => do
    let refused ← exchange {} { method := .get, url := { scheme := "ftp", host := "127.0.0.1", path := "/" } }
    let a ←
      match refused with
      | .error (.unsupportedScheme "ftp") => pure true
      | .error error => do
        failures.add "std-preflight: typed unsupported scheme" (toString error)
        pure false
      | .ok _ => do
        failures.add "std-preflight: typed unsupported scheme" "the exchange started"
        pure false
    let b ← fixedControl failures "std-preflight" port
    pure (a && b)

def deadlineCase (port : Nat) : IO Bool :=
  runCase "std-deadline" fun failures => do
    let started ← IO.monoMsNow
    match ← exchange { deadline := some (Std.Time.Millisecond.Offset.ofNat 1000) }
        (requestFor port "/stall") with
    | .error error => do
      failures.add "std-deadline" (toString error)
      pure false
    | .ok stream => do
      match ← nextEvent stream with
      | .error .deadlineExpired => do
        let elapsed := (← IO.monoMsNow) - started
        let a ← failures.true "std-deadline: under the ten-second ceiling" (elapsed < 10000)
        let b ←
          match ← nextEvent stream with
          | .ok none => pure true
          | .error error => do
            failures.add "std-deadline: the terminal exchange reports no more"
              (toString error)
            pure false
          | .ok _ => do
            failures.add "std-deadline: the terminal exchange reports no more"
              "an event arrived after the deadline"
            pure false
        pure (a && b)
      | .error error => do
        failures.add "std-deadline: exact typed deadline error" (toString error)
        pure false
      | .ok _ => do
        failures.add "std-deadline: exact typed deadline error" "an event arrived"
        pure false

def redirectCase (port : Nat) : IO Bool :=
  runCase "std-redirect-raw" fun failures => do
    match ← exchange {} (requestFor port "/redirect") with
    | .error error => do
      failures.add "std-redirect-raw" (toString error)
      pure false
    | .ok stream => do
      match ← collect stream #[] 10000 with
      | .error error => do
        failures.add "std-redirect-raw" (toString error)
        pure false
      | .ok events => do
        let a ←
          match headOf? events with
          | none => do
            failures.add "std-redirect-raw: head" "no head event arrived"
            pure false
          | some head => do
            let status ← failures.eq "std-redirect-raw: status is returned raw" 302 head.status.code
            let location ← failures.eq "std-redirect-raw: Location is preserved"
              (some "/fixed") (header? head.headers "location")
            pure (status && location)
        let b ← failures.eqBytes "std-redirect-raw: no body is invented"
          ByteArray.empty (bodyBytes events)
        let c ← failures.true "std-redirect-raw: completion" (lastIsComplete events)
        pure (a && b && c)

def run (port : Nat) : IO Bool := do
  let mut ok := true
  ok := (← fixedCase port) && ok
  ok := (← chunkedCase port) && ok
  ok := (← closeCase port) && ok
  ok := (← noBodyCase port) && ok
  ok := (← headCase port) && ok
  ok := (← malformedCase port) && ok
  ok := (← preflightCase port) && ok
  ok := (← redirectCase port) && ok
  pure ok

end SuiteStd
