/-
  Server behavior checks for the runtime-neutral HTTP/1.1 server core, through the public
  `Http.H1` and `Http.Server` entry points only.

  Actor: an HTTP package consumer that runs a server core in process, with no socket, no runtime
  adapter, and no clock. Boundary: bytes handed to `Http.H1.parseRequestHead`, bytes returned by
  `Http.H1.encodeResponseHead`, the `Http.Server.BufferedHandler` value invoked with a
  test-defined adapter context, and the `Http.Server.Request.buffer` entry point that accumulates
  a streamed request's live reader for that handler.

  A valid request vector binds the parsed method, the origin-form target exactly as it arrived,
  the version, the received field lines in order, and the body bytes after the head. A malformed
  or over-limit vector is a specific typed refusal — an unfinished head, a bare LF, a head with no
  terminator inside the octet bound, too many field lines, a malformed request line, a method
  token outside the alphabet, an authority-form, asterisk-form, or fragment-bearing target, a
  target carrying an octet outside RFC 3986's `pchar` set or a `%` that is not followed by two
  hexadecimal digits, a version token that is not `HTTP/`, one ASCII digit, `.`, one ASCII digit,
  an obsolete folded line, and a field line with no colon, a non-token name, or a control octet —
  and every refusal is paired, in this same run, with a valid input that exercises the same
  detector. A head whose terminating empty line ends exactly at the octet bound parses, and the
  same head one octet past it is refused. A raw obs-text field octet stays that one octet rather
  than becoming its UTF-8 spelling.

  An encoded response head is exactly its status line, field lines, and terminating line, and the
  client response parser accepts those bytes and selects the framing the caller's fields announce;
  a supplied version that does not serialize to `HTTP/`, one ASCII digit, `.`, one ASCII digit, a
  status code outside 100 through 999, and a reason phrase carrying a line feed are typed refusals
  with valid controls.

  A parsed request head's framing fields are checked through the public
  `Http.H1.requestBodyFraming` before any body byte is read: a request accepts exactly the single
  `chunked` coding, while `identity, chunked`, a `chunked` that is not the final coding,
  `Content-Length` together with `Transfer-Encoding`, a duplicate or non-decimal
  `Content-Length`, and an unsupported coding are typed refusals. Public
  `Http.H1.readRequestBody` then binds the exact declared or decoded body bytes, the trailer
  fields, and the bytes beyond the body that belong to the next request; a truncated body and a
  malformed chunk-size line are refused rather than returned short or completed. Every refusal is
  paired, in this same run, with a valid input that exercises the same detector.

  The adapter composes scheme and authority separately from the raw origin-form target: the
  composed `Url`'s path and query reconstruct the head's target exactly, and the shared absolute
  `Url` still models that composition. A test-only adapter supplies a context value and a handler
  observes it together with the parsed request, returning the response the check reads back.

  The streaming handler interface is checked as a typed consumer value: a handler pulls the
  request's live reader and returns a response whose optional body source is live. A streamed
  request also reaches the explicit buffered compatibility path, where `Request.buffer`
  accumulates a deterministic in-memory reader's pieces and the buffered handler's response binds
  the adapter context, the raw target, and both pieces.

  An arbitrary method token round-trips through the server parser and the client request renderer
  with its exact spelling preserved.

  Run from the repository root, building the library first so its oleans are present:
    nix develop "path:$PWD" -c bash -c 'lake build && lake env lean --run tests/server/Check.lean'
-/
import Http.Value
import Http.H1
import Http.Server
import Http.Wire

open Http
open Http.H1

namespace ServerCheck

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

/-- A readable rendering of wire bytes for failure messages. `ByteArray` carries no `Repr`
instance in this toolchain, so byte comparisons report their content through this function. -/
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

/-! ## Fixtures -/

def utf8 (text : String) : ByteArray := text.toUTF8

/-- One request head: the request line, the given field lines, and the terminating empty line.
`fields` carries the CRLF between field lines but no trailing CRLF; an empty `fields` yields a
head with no fields. -/
def headOf (requestLine fields : String) : ByteArray :=
  utf8 s!"{requestLine}\r\n{fields}\r\n\r\n"

def defaultLimits : Http.Wire.Limits := {}

/-- Build fixture headers through the public smart constructor. A refused fixture header is
reported by the caller as a failed check rather than silently dropped. -/
def headersOf? (pairs : Array (String × String)) : Except HeaderError (Array Header) := do
  let headers ← pairs.toList.mapM fun (name, value) => Header.of? name value
  pure headers.toArray

/-- The name and value of every field, in received order, so an assertion compares the parsed
field lines rather than only their count. -/
def headerPairs (headers : Array Header) : Array (String × String) :=
  headers.map fun header => (header.name, header.value)

/-! ## Refusal helpers -/

/-- The refusal constructor and payload that carries the contract. -/
def checkRequestRefusalEq (label : String) (expected : H1.Error)
    (actual : Except H1.Error (RequestHead × ByteArray)) : IO Bool :=
  match actual with
  | .error error => checkEq label expected error
  | .ok (head, rest) => do
    reportFailure label
      (s!"expected the refusal {repr expected}, but the head {repr head} was accepted with "
        ++ s!"{rest.size} octets after it")
    pure false

/-- The refusal constructor alone, for diagnostics whose detail text is not the contract. -/
def checkRequestRefusalWhere (label expected : String) (isExpected : H1.Error → Bool)
    (actual : Except H1.Error (RequestHead × ByteArray)) : IO Bool :=
  match actual with
  | .error error =>
    if isExpected error then do
      IO.println s!"PASS {label}"
      pure true
    else do
      reportFailure label s!"expected {expected}, got {repr error}"
      pure false
  | .ok (head, rest) => do
    reportFailure label
      (s!"expected {expected}, but the head {repr head} was accepted with "
        ++ s!"{rest.size} octets after it")
    pure false

/-- An input the same detector must accept: the positive control beside a refusal. -/
def checkRequestAccepted (label : String)
    (actual : Except H1.Error (RequestHead × ByteArray)) : IO Bool :=
  match actual with
  | .ok _ => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"expected a parsed head, got the refusal {repr error}"
    pure false

def isMalformedRequestLine : H1.Error → Bool
  | .malformedRequestLine _ => true
  | _ => false

def isMalformedFieldLine : H1.Error → Bool
  | .malformedFieldLine _ => true
  | _ => false

/-- An encoded response head, reported as bytes rather than as an opaque result. -/
def checkEncoded (label : String) (expected : ByteArray)
    (actual : Except H1.Error ByteArray) : IO Bool :=
  match actual with
  | .error error => do
    reportFailure label s!"expected bytes, got the refusal {repr error}"
    pure false
  | .ok bytes => checkEqBytes label expected bytes

def checkEncodeRefusal (label : String) (expected : H1.Error)
    (actual : Except H1.Error ByteArray) : IO Bool :=
  match actual with
  | .error error => checkEq label expected error
  | .ok bytes => do
    reportFailure label
      s!"expected the refusal {repr expected}, but {describeBytes bytes} was written"
    pure false

/-- One parsed extension-method token with its exact spelling. -/
def checkExtensionMethod (label expected : String) (method? : Option Method) : IO Bool :=
  match method? with
  | some (.extension token) => checkEq label expected token.text
  | some method => do
    reportFailure label s!"expected the extension token {repr expected}, got {repr method}"
    pure false
  | none => do
    reportFailure label s!"expected the extension token {repr expected}, got no method"
    pure false

/-! ## C1: a valid server request vector -/

def requestVector : ByteArray :=
  headOf "POST /v1/things?page=2&sort=asc HTTP/1.1"
    "Host: api.example\r\nContent-Length: 3" ++ utf8 "abc"

def checkRequestVector : IO Bool := do
  match parseRequestHead defaultLimits requestVector with
  | .error error => do
    reportFailure "C1: a valid server request vector parses" s!"got the refusal {repr error}"
    pure false
  | .ok (head, rest) => do
    let a ← checkEq "C1: the request's method is the built-in POST" Method.post head.method
    let b ← checkEq "C1: the request's target is the exact origin-form target"
      "/v1/things?page=2&sort=asc" head.target
    let c ← checkEq "C1: the request's version is HTTP/1.1" Version.http11 head.version
    let d ← checkEq "C1: the request's fields are exactly the received lines in order"
      (#[("Host", "api.example"), ("Content-Length", "3")] : Array (String × String))
      (headerPairs head.headers)
    let e ← checkEq "C1: a field is readable by name, ignoring case"
      (some "3") (head.header? "CONTENT-LENGTH")
    let f ← checkEqBytes "C1: the bytes after the head are the body bytes" (utf8 "abc") rest
    pure (a && b && c && d && e && f)

/-- A raw obs-text field octet is one octet, not its UTF-8 spelling, and it reaches the parsed
`Header.value` carrier as the character of the same code point. -/
def checkRawFieldOctet : IO Bool := do
  let bytes : ByteArray :=
    utf8 "GET /raw HTTP/1.1\r\nX-Raw: " ++ ByteArray.mk #[0x80] ++ utf8 "\r\n\r\n"
  match parseRequestHead defaultLimits bytes with
  | .error error => do
    reportFailure "C1: a raw obs-text field octet parses" s!"got the refusal {repr error}"
    pure false
  | .ok (head, rest) => do
    let a ← checkEq "C1: a raw 0x80 field octet reaches the value carrier as that one octet"
      (some (String.singleton (Char.ofNat 0x80))) (head.header? "x-raw")
    let b ← checkEqBytes "C1: a head that ends the input leaves no remainder"
      ByteArray.empty rest
    pure (a && b)

/-! ## C1: malformed and over-limit request heads -/

def validHead : ByteArray :=
  utf8 "GET / HTTP/1.1\r\nHost: api.example\r\n\r\n"

def twoFieldHead : ByteArray :=
  utf8 "GET / HTTP/1.1\r\nHost: api.example\r\nX-Trace: kept\r\n\r\n"

def checkRequestRefusals : IO Bool := do
  let incomplete ← checkRequestRefusalEq
    "C1: an input that ends inside the head is headIncomplete" .headIncomplete
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nHost: api.example"))
  let incompleteControl ← checkRequestAccepted
    "C1: the same request with its terminating empty line parses"
    (parseRequestHead defaultLimits validHead)
  let bareLf ← checkRequestRefusalEq
    "C1: a head with a line feed that is not a CRLF is bareLf" .bareLf
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\nHost: api.example\n\n"))
  let bareLfControl ← checkRequestAccepted
    "C1: the same head with CRLF line endings parses"
    (parseRequestHead defaultLimits validHead)
  let tooLarge ← checkRequestRefusalEq
    "C1: a head past the octet bound is headTooLarge for that bound" (.headTooLarge 16)
    (parseRequestHead { maxHeadBytes := 16 } validHead)
  let tooLargeControl ← checkRequestAccepted
    "C1: the same head parses under the default octet bound"
    (parseRequestHead defaultLimits validHead)
  let tooMany ← checkRequestRefusalEq
    "C1: more field lines than the bound is tooManyHeaderFields for that bound"
    (.tooManyHeaderFields 1)
    (parseRequestHead { maxHeaderFields := 1 } twoFieldHead)
  let tooManyControl ← checkRequestAccepted
    "C1: the same two field lines parse under a bound of two"
    (parseRequestHead { maxHeaderFields := 2 } twoFieldHead)
  let malformedLine ← checkRequestRefusalWhere
    "C1: a request line without all three pieces is malformedRequestLine"
    "a malformedRequestLine refusal" isMalformedRequestLine
    (parseRequestHead defaultLimits (utf8 "GET /\r\n\r\n"))
  let malformedLineControl ← checkRequestAccepted
    "C1: the same request line with its version token parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\n\r\n"))
  let badMethod ← checkRequestRefusalEq
    "C1: a method token outside the alphabet is invalidMethod for that token"
    (.invalidMethod "G@T")
    (parseRequestHead defaultLimits (utf8 "G@T / HTTP/1.1\r\n\r\n"))
  let doubledSeparator ← checkRequestRefusalWhere
    "C1: a doubled request-line separator is malformedRequestLine"
    "a malformedRequestLine refusal" isMalformedRequestLine
    (parseRequestHead defaultLimits (utf8 "GET  / HTTP/1.1\r\n\r\n"))
  let methodControl ← checkRequestAccepted
    "C1: a token method in the same position parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\n\r\n"))
  let authorityForm ← checkRequestRefusalEq
    "C1: an authority-form target is invalidTarget for that target"
    (.invalidTarget "api.example:8080")
    (parseRequestHead defaultLimits (utf8 "CONNECT api.example:8080 HTTP/1.1\r\n\r\n"))
  let asteriskForm ← checkRequestRefusalEq
    "C1: an asterisk-form target is invalidTarget for that target" (.invalidTarget "*")
    (parseRequestHead defaultLimits (utf8 "OPTIONS * HTTP/1.1\r\n\r\n"))
  let fragment ← checkRequestRefusalEq
    "C1: a target carrying a literal # is invalidTarget for the complete target"
    (.invalidTarget "/a#frag")
    (parseRequestHead defaultLimits (utf8 "GET /a#frag HTTP/1.1\r\n\r\n"))
  let targetControl ← checkRequestAccepted
    "C1: an absolute-path target with a raw query parses"
    (parseRequestHead defaultLimits (utf8 "GET /a?b=c HTTP/1.1\r\n\r\n"))
  let invalidVisibleTarget ← checkRequestRefusalEq
    "C1: a visible octet outside the origin-form grammar is invalidTarget for the target"
    (.invalidTarget "/a|b")
    (parseRequestHead defaultLimits (utf8 "GET /a|b HTTP/1.1\r\n\r\n"))
  let invalidEscapeTarget ← checkRequestRefusalEq
    "C1: a percent escape naming a non-hexadecimal digit is invalidTarget for the target"
    (.invalidTarget "/a%zz")
    (parseRequestHead defaultLimits (utf8 "GET /a%zz HTTP/1.1\r\n\r\n"))
  let truncatedEscapeTarget ← checkRequestRefusalEq
    "C1: a truncated percent escape is invalidTarget for the target"
    (.invalidTarget "/a%2")
    (parseRequestHead defaultLimits (utf8 "GET /a%2 HTTP/1.1\r\n\r\n"))
  let backslashTarget ← checkRequestRefusalEq
    "C1: a target carrying a backslash is invalidTarget for the target"
    (.invalidTarget "/a\\b")
    (parseRequestHead defaultLimits (utf8 "GET /a\\b HTTP/1.1\r\n\r\n"))
  let nonAsciiTarget ← checkRequestRefusalEq
    "C1: a target carrying a non-ASCII character is invalidTarget for the target"
    (.invalidTarget "/café")
    (parseRequestHead defaultLimits (utf8 "GET /café HTTP/1.1\r\n\r\n"))
  let escapeControl ←
    match parseRequestHead defaultLimits
        (utf8 "GET /a%2Fb?x=1&flag= HTTP/1.1\r\n\r\n") with
    | .ok (head, _) => do
      checkEq
        "C1: a valid percent escape and raw query parse with the target spelling intact"
        "/a%2Fb?x=1&flag=" head.target
    | .error error => do
      reportFailure
        "C1: a valid percent escape and raw query parse with the target spelling intact"
        s!"got the refusal {repr error}"
      pure false
  let badVersion ← checkRequestRefusalEq
    "C1: a version token outside the grammar is invalidVersion for that token"
    (.invalidVersion "HTTP/x1")
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/x1\r\n\r\n"))
  let versionWithoutMinor ← checkRequestRefusalEq
    "C1: a version token with no minor component is invalidVersion for that token"
    (.invalidVersion "HTTP/2")
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/2\r\n\r\n"))
  let multiDigitMajor ← checkRequestRefusalEq
    "C1: a version token with a multi-digit major component is invalidVersion for that token"
    (.invalidVersion "HTTP/11.1")
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/11.1\r\n\r\n"))
  let multiDigitMinor ← checkRequestRefusalEq
    "C1: a version token with a multi-digit minor component is invalidVersion for that token"
    (.invalidVersion "HTTP/1.11")
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.11\r\n\r\n"))
  let versionControl ← checkRequestAccepted
    "C1: the HTTP/1.1 version token parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\n\r\n"))
  let h2VersionControl ←
    match parseRequestHead defaultLimits (utf8 "GET / HTTP/2.0\r\n\r\n") with
    | .ok (head, _) => do
      checkEq "C1: the syntactically valid HTTP/2.0 token parses to its version value"
        ({ major := 2, minor := some 0 } : Version) head.version
    | .error error => do
      reportFailure "C1: the syntactically valid HTTP/2.0 token parses to its version value"
        s!"got the refusal {repr error}"
      pure false
  let obsFold ← checkRequestRefusalEq
    "C1: an obsolete folded field line is obsFold" .obsFold
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\n Host: api.example\r\n\r\n"))
  let obsFoldControl ← checkRequestAccepted
    "C1: the same field line without leading whitespace parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nHost: api.example\r\n\r\n"))
  let noColon ← checkRequestRefusalWhere
    "C1: a field line without a colon is malformedFieldLine"
    "a malformedFieldLine refusal" isMalformedFieldLine
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nNoColonHere\r\n\r\n"))
  let noColonControl ← checkRequestAccepted
    "C1: the same field line with a colon parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nHost: api.example\r\n\r\n"))
  let badName ← checkRequestRefusalWhere
    "C1: a field name outside the token alphabet is malformedFieldLine"
    "a malformedFieldLine refusal" isMalformedFieldLine
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nBad Name: a\r\n\r\n"))
  let badNameControl ← checkRequestAccepted
    "C1: a token field name in the same position parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nBad-Name: a\r\n\r\n"))
  let controlOctet : ByteArray :=
    utf8 "GET / HTTP/1.1\r\nX-Test: a" ++ ByteArray.mk #[0x00] ++ utf8 "\r\n\r\n"
  let badValue ← checkRequestRefusalWhere
    "C1: a field value carrying NUL is malformedFieldLine"
    "a malformedFieldLine refusal" isMalformedFieldLine
    (parseRequestHead defaultLimits controlOctet)
  let badValueControl ← checkRequestAccepted
    "C1: the same field value without the control octet parses"
    (parseRequestHead defaultLimits (utf8 "GET / HTTP/1.1\r\nX-Test: a\r\n\r\n"))
  pure (incomplete && incompleteControl && bareLf && bareLfControl && tooLarge
    && tooLargeControl && tooMany && tooManyControl && malformedLine && malformedLineControl
    && badMethod && doubledSeparator && methodControl && authorityForm && asteriskForm && fragment
    && targetControl && invalidVisibleTarget && invalidEscapeTarget && truncatedEscapeTarget
    && backslashTarget && nonAsciiTarget && escapeControl && badVersion && versionControl
    && versionWithoutMinor && multiDigitMajor && multiDigitMinor && h2VersionControl && obsFold
    && obsFoldControl && noColon && noColonControl && badName && badNameControl && badValue
    && badValueControl)

/-! ## C1: the head-end scan bound -/

/-- The head-scan bound: a terminating empty line whose four octets end exactly at
`maxHeadBytes` is a complete head, and the same head one octet past the bound is refused. The
remainder is larger than the bound, so it also binds the bound to the head alone. -/
def checkHeadEndBound : IO Bool := do
  let head := utf8 "GET /bound HTTP/1.1\r\nHost: a\r\n\r\n"
  let body := utf8 "body-bytes-longer-than-the-head-bound"
  let accepted ←
    match parseRequestHead { maxHeadBytes := head.size } (head ++ body) with
    | .error error => do
      reportFailure
        "C1: a terminating empty line ending exactly at the octet bound still parses"
        s!"got the refusal {repr error}"
      pure false
    | .ok (parsed, rest) => do
      let a ← checkEq "C1: the head ending exactly at the bound parses its target"
        "/bound" parsed.target
      let b ← checkEqBytes
        "C1: the same head returns its remainder whole although it exceeds the bound" body rest
      pure (a && b)
  let refused ← checkRequestRefusalEq
    "C1: the same head one octet past the bound is headTooLarge for that bound"
    (.headTooLarge (head.size - 1))
    (parseRequestHead { maxHeadBytes := head.size - 1 } (head ++ body))
  pure (accepted && refused)

/-! ## C1: response-head encoding -/

def responseFieldPairs : Array (String × String) :=
  #[("Content-Type", "text/plain"), ("Content-Length", "3")]

def checkResponseEncoding : IO Bool := do
  match headersOf? responseFieldPairs with
  | .error error => do
    reportFailure "C1: the response field fixture is constructible"
      s!"a fixture header was refused: {repr error}"
    pure false
  | .ok headers => do
    match encodeResponseHead { code := 200 } headers Version.http11 "OK" with
    | .error error => do
      reportFailure "C1: a response head encodes its status line, fields, and terminating line"
        s!"expected bytes, got the refusal {repr error}"
      pure false
    | .ok encoded => do
      let a ← checkEqBytes
        "C1: the encoded response head is exactly its status line, field lines, and terminating line"
        (utf8 "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 3\r\n\r\n")
        encoded
      let parsed ←
        match Http.Wire.parseResponseHead defaultLimits (encoded ++ utf8 "abc") with
        | .error error => do
          reportFailure "C1: the client response parser accepts the encoded head"
            s!"the parser refused: {repr error}"
          pure false
        | .ok (head, rest) => do
          let b ← checkEq "C1: the client parser reads the encoded status code"
            200 head.status.code
          let c ← checkEq "C1: the client parser reads the encoded version"
            Version.http11 head.version
          let d ← checkEq "C1: the client parser reads the encoded fields in order"
            responseFieldPairs (headerPairs head.headers)
          let e ← checkEqBytes
            "C1: the encoded head is followed by exactly the body bytes" (utf8 "abc") rest
          let f ←
            match Http.Wire.framingFor Method.get head.status head.headers with
            | .ok (.fixed 3) => do
              IO.println
                "PASS C1: the encoded framing field selects a fixed three-octet body"
              pure true
            | .ok framing => do
              reportFailure
                "C1: the encoded framing field selects a fixed three-octet body"
                s!"got {repr framing}"
              pure false
            | .error error => do
              reportFailure
                "C1: the encoded framing field selects a fixed three-octet body"
                s!"got the refusal {repr error}"
              pure false
          pure (b && c && d && e && f)
      let emptyReason ← checkEncoded
        "C1: a response head with no reason phrase writes the mandatory separator"
        (utf8 "HTTP/1.1 204 \r\n\r\n") (encodeResponseHead { code := 204 })
      let refusedStatus ← checkEncodeRefusal
        "C1: a status code below 100 is statusOutOfRange for that code"
        (.statusOutOfRange 99) (encodeResponseHead { code := 99 })
      let refusedReason ← checkEncodeRefusal
        "C1: a reason phrase carrying a line feed is invalidReasonPhrase"
        (.invalidReasonPhrase "OK\n")
        (encodeResponseHead { code := 200 } (#[] : Array Header) Version.http11 "OK\n")
      let reasonControl ← checkEncoded
        "C1: the same status code with a legal reason phrase encodes"
        (utf8 "HTTP/1.1 200 OK\r\n\r\n")
        (encodeResponseHead { code := 200 } (#[] : Array Header) Version.http11 "OK")
      let legalStatus ← checkEncoded
        "C1: the lowest accepted status code encodes"
        (utf8 "HTTP/1.1 100 \r\n\r\n") (encodeResponseHead { code := 100 })
      let refusedMinorlessVersion ← checkEncodeRefusal
        "C1: a supplied version with no minor component is invalidVersion for its token"
        (.invalidVersion "HTTP/1")
        (encodeResponseHead { code := 200 } (#[] : Array Header)
          ({ major := 1, minor := none } : Version) "")
      let refusedMultiDigitMajor ← checkEncodeRefusal
        "C1: a supplied version with a multi-digit major component is invalidVersion"
        (.invalidVersion "HTTP/11.1")
        (encodeResponseHead { code := 200 } (#[] : Array Header)
          ({ major := 11, minor := some 1 } : Version) "")
      let refusedMultiDigitMinor ← checkEncodeRefusal
        "C1: a supplied version with a multi-digit minor component is invalidVersion"
        (.invalidVersion "HTTP/1.11")
        (encodeResponseHead { code := 200 } (#[] : Array Header)
          ({ major := 1, minor := some 11 } : Version) "")
      let h2VersionControl ← checkEncoded
        "C1: a supplied HTTP/2.0 version writes the same one-digit dotted syntax"
        (utf8 "HTTP/2.0 200 \r\n\r\n")
        (encodeResponseHead { code := 200 } (#[] : Array Header)
          ({ major := 2, minor := some 0 } : Version) "")
      pure (a && parsed && emptyReason && refusedStatus && refusedReason && reasonControl
        && legalStatus && refusedMinorlessVersion && refusedMultiDigitMajor && refusedMultiDigitMinor
        && h2VersionControl)

/-! ## C5: the raw origin-form target and adapter composition -/

def checkRawTargetComposition : IO Bool := do
  match parseRequestHead defaultLimits
      (utf8 "PATCH /a%2Fb?x=1&flag= HTTP/1.1\r\nHost: api.example\r\n\r\n") with
  | .error error => do
    reportFailure "C5: a request carrying a signed-style raw target parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, _) => do
    let a ← checkEq
      "C5: the parsed target is exactly the origin-form target the request carried"
      "/a%2Fb?x=1&flag=" head.target
    let origin : Server.Origin := { scheme := "https", host := "api.example", port := some 8443 }
    let url := Server.urlOf origin head
    let b ← checkEq
      "C5: adapter composition renders the scheme and authority separately from the target"
      "https://api.example:8443/a%2Fb?x=1&flag=" (Url.render url)
    let c ← checkEq "C5: the composed path keeps the received percent-escape spelling"
      "/a%2Fb" url.path
    let d ← checkEq "C5: the composed query keeps the received query text"
      (Query.raw "x=1&flag=") url.query
    let e ← checkEq
      "C5: the composed path and query reconstruct the head's raw target exactly"
      head.target (url.path ++ url.query.render)
    let f ← checkEq "C5: the shared absolute Url parse accepts the composed URL unchanged"
      (some url) (Url.parse? (Url.render url))
    pure (a && b && c && d && e && f)

def checkTargetWithoutQuery : IO Bool := do
  match parseRequestHead defaultLimits (utf8 "GET //double//slash HTTP/1.1\r\n\r\n") with
  | .error error => do
    reportFailure "C5: a target with no query and doubled slashes parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, _) => do
    let composed := Server.urlOf { host := "api.example" } head
    let a ← checkEq "C5: a target with no query composes with no query delimiter"
      "http://api.example//double//slash" (Url.render composed)
    let b ← checkEq "C5: the composed URL's path is the raw target itself"
      head.target composed.path
    pure (a && b)

/-! ## C2: request framing and body consumption through the public H1 core -/

/-- One framing decision, compared by constructor and payload. A fixture head that does not parse
is reported as a failed check rather than silently skipped, and the failure names whether the
framing or the refusal was expected. -/
def checkFraming (label : String) (vector : ByteArray)
    (expected : Except Http.Wire.WireError Http.Wire.RequestFraming) : IO Bool :=
  match parseRequestHead defaultLimits vector with
  | .error error => do
    reportFailure s!"{label}: the fixture request head parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, _) =>
    match expected, requestBodyFraming head with
    | .ok expectedFraming, .ok actualFraming => checkEq label expectedFraming actualFraming
    | .error expectedError, .error actualError => checkEq label expectedError actualError
    | .ok expectedFraming, .error actualError => do
      reportFailure label
        s!"expected the framing {repr expectedFraming}, got the refusal {repr actualError}"
      pure false
    | .error expectedError, .ok actualFraming => do
      reportFailure label
        s!"expected the refusal {repr expectedError}, got the framing {repr actualFraming}"
      pure false

/-- The framing decision one already-parsed head selected, or a failed check naming the refusal
the head produced instead. -/
def checkParsedFraming (label : String) (head : RequestHead)
    (expected : Http.Wire.RequestFraming) : IO Bool :=
  match requestBodyFraming head with
  | .ok actual => checkEq label expected actual
  | .error error => do
    reportFailure label s!"expected the framing {repr expected}, got the refusal {repr error}"
    pure false

/-- One body read that must be refused with the constructor and payload that carry the contract. -/
def checkBodyRefusal (label : String) (expected : Http.Wire.WireError)
    (vector : ByteArray) : IO Bool :=
  match parseRequestHead defaultLimits vector with
  | .error error => do
    reportFailure label s!"the fixture request head did not parse: {repr error}"
    pure false
  | .ok (head, rest) =>
    match readRequestBody defaultLimits head rest with
    | .error error => checkEq label expected error
    | .ok (body, trailers, remaining) => do
      reportFailure label
        (s!"expected the refusal {repr expected}, but the read completed with the body "
          ++ s!"{describeBytes body}, {trailers.size} trailer fields, and "
          ++ s!"{describeBytes remaining} beyond it")
      pure false

/-- A valid control's completed body read, compared as one outcome: exact body bytes, exact
trailer fields, and exact bytes beyond the body. -/
def checkBodyControl (label : String) (expectedBody : ByteArray)
    (expectedTrailers : Array (String × String)) (expectedRest : ByteArray)
    (vector : ByteArray) : IO Bool :=
  match parseRequestHead defaultLimits vector with
  | .error error => do
    reportFailure label s!"the fixture request head did not parse: {repr error}"
    pure false
  | .ok (head, rest) =>
    match readRequestBody defaultLimits head rest with
    | .error error => do
      reportFailure label s!"expected a completed body, got the refusal {repr error}"
      pure false
    | .ok (body, trailers, remaining) =>
      if expectedBody == body && expectedTrailers == headerPairs trailers
          && expectedRest == remaining then do
        IO.println s!"PASS {label}"
        pure true
      else do
        reportFailure label
          (s!"expected the body {describeBytes expectedBody}, the trailers "
            ++ s!"{repr expectedTrailers}, and {describeBytes expectedRest} beyond it, "
            ++ s!"but the read returned the body {describeBytes body}, the trailers "
            ++ s!"{repr (headerPairs trailers)}, and {describeBytes remaining} beyond it")
        pure false

/-- C2a: a fixed-length body whose declared bytes are followed by the next request's first
bytes. The head is parsed, the framing is validated, and the public read must return exactly the
declared body, no trailers, and the remainder. -/
def c2FixedRequest : ByteArray :=
  headOf "POST /alpha HTTP/1.1" "Host: api.example\r\nContent-Length: 5" ++ utf8 "alphaNEXT"

def checkFixedLengthBody : IO Bool := do
  match parseRequestHead defaultLimits c2FixedRequest with
  | .error error => do
    reportFailure "C2a: a request with a fixed five-octet body and a following request parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, rest) => do
    let a ← checkParsedFraming
      "C2a: the lone Content-Length selects its exact fixed framing" head (.fixed 5)
    match readRequestBody defaultLimits head rest with
    | .error error => do
      reportFailure "C2a: the declared five body bytes are read"
        s!"got the refusal {repr error}"
      pure false
    | .ok (body, trailers, remaining) => do
      let b ← checkEqBytes
        "C2a: the fixed-length body is exactly its five declared bytes" (utf8 "alpha") body
      let c ← checkEq "C2a: a fixed-length body carries no trailer fields"
        (#[] : Array (String × String)) (headerPairs trailers)
      let d ← checkEqBytes
        "C2a: the bytes after the fixed-length body are the next request's" (utf8 "NEXT")
        remaining
      pure (a && b && c && d)

/-- C2b: a chunked body with two data chunks, a terminal chunk, and a trailer field, followed by
the next request's first bytes. -/
def c2ChunkedRequest : ByteArray :=
  headOf "POST /chunked HTTP/1.1" "Host: api.example\r\nTransfer-Encoding: chunked"
    ++ utf8 "3\r\nalp\r\n2\r\nha\r\n0\r\nX-Checksum: yes\r\n\r\nNEXT"

def checkChunkedBody : IO Bool := do
  match parseRequestHead defaultLimits c2ChunkedRequest with
  | .error error => do
    reportFailure "C2b: a request with a chunked body, trailers, and a following request parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, rest) => do
    let a ← checkParsedFraming
      "C2b: the lone chunked coding selects chunked framing" head .chunked
    match readRequestBody defaultLimits head rest with
    | .error error => do
      reportFailure "C2b: the chunked body is decoded whole"
        s!"got the refusal {repr error}"
      pure false
    | .ok (body, trailers, remaining) => do
      let b ← checkEqBytes
        "C2b: the decoded chunked body is exactly the concatenated chunk data"
        (utf8 "alpha") body
      let c ← checkEq "C2b: the decoded trailer section is exactly the declared trailer"
        (#[("X-Checksum", "yes")] : Array (String × String)) (headerPairs trailers)
      let d ← checkEqBytes
        "C2b: the bytes after the terminal chunk are the next request's" (utf8 "NEXT")
        remaining
      pure (a && b && c && d)

/-- C2c: the valid framing controls and the contradictory or invalid framing fields, each
asserted by its parsed framing decision rather than by the header tokens it carries. -/
def checkFramingRefusals : IO Bool := do
  let fixedControl ← checkFraming
    "C2c: a lone Content-Length selects its fixed framing"
    (headOf "POST /cl HTTP/1.1" "Host: api.example\r\nContent-Length: 5")
    (.ok (.fixed 5))
  let chunkedControl ← checkFraming
    "C2c: a lone chunked coding selects chunked framing"
    (headOf "POST /te HTTP/1.1" "Host: api.example\r\nTransfer-Encoding: chunked")
    (.ok .chunked)
  let conflicting ← checkFraming
    "C2c: Content-Length together with Transfer-Encoding is refused as conflicting framing"
    (headOf "POST /both HTTP/1.1"
      "Host: api.example\r\nContent-Length: 5\r\nTransfer-Encoding: chunked")
    (.error .conflictingFraming)
  let duplicate ← checkFraming
    "C2c: two Content-Length fields are refused as a duplicate count"
    (headOf "POST /dup HTTP/1.1"
      "Host: api.example\r\nContent-Length: 5\r\nContent-Length: 6")
    (.error .duplicateContentLength)
  let invalid ← checkFraming
    "C2c: a non-decimal Content-Length is refused naming its text"
    (headOf "POST /bad-cl HTTP/1.1" "Host: api.example\r\nContent-Length: 5x")
    (.error (.invalidContentLength "5x"))
  let unsupported ← checkFraming
    "C2c: an unsupported gzip coding is refused naming its codings"
    (headOf "POST /gzip HTTP/1.1" "Host: api.example\r\nTransfer-Encoding: gzip")
    (.error (.unsupportedTransferCoding #["gzip"]))
  pure (fixedControl && chunkedControl && conflicting && duplicate && invalid && unsupported)

/-- C2d: the obsolete `identity, chunked` chain some peers emit is accepted for responses but
must be refused for a request, where only the exact single `chunked` coding is decodable. -/
def checkIdentityChunkedRefusal : IO Bool := do
  let refused ← checkFraming
    "C2d: a request coding chain `identity, chunked` is refused as unsupported"
    (headOf "POST /legacy HTTP/1.1"
      "Host: api.example\r\nTransfer-Encoding: identity, chunked")
    (.error (.unsupportedTransferCoding #["identity", "chunked"]))
  let control ← checkFraming
    "C2d: the exact single `chunked` request selects chunked framing"
    (headOf "POST /legacy HTTP/1.1" "Host: api.example\r\nTransfer-Encoding: chunked")
    (.ok .chunked)
  pure (refused && control)

/-- C2e: `chunked` must be the final transfer coding; a chain with a coding after it is refused
even though the same single `chunked` control selects chunked framing. -/
def checkNonFinalChunkedRefusal : IO Bool := do
  let refused ← checkFraming
    "C2e: a request coding chain `chunked, identity` is refused as unsupported"
    (headOf "POST /nonfinal HTTP/1.1"
      "Host: api.example\r\nTransfer-Encoding: chunked, identity")
    (.error (.unsupportedTransferCoding #["chunked", "identity"]))
  let control ← checkFraming
    "C2e: the exact single `chunked` request selects chunked framing"
    (headOf "POST /nonfinal HTTP/1.1" "Host: api.example\r\nTransfer-Encoding: chunked")
    (.ok .chunked)
  pure (refused && control)

/-- C2f: a non-hexadecimal chunk-size line is refused as malformed chunk syntax, while a
complete chunked control in the same run decodes its declared data chunk. -/
def checkMalformedChunkSize : IO Bool := do
  let refused ← checkBodyRefusal
    "C2f: a non-hexadecimal chunk-size line is refused naming that line"
    (.invalidChunkSize "Z")
    (headOf "POST /bad-size HTTP/1.1"
      "Host: api.example\r\nTransfer-Encoding: chunked"
      ++ utf8 "Z\r\n\r\n")
  let control ← checkBodyControl
    "C2f: the complete chunked control decodes its declared data chunk"
    (utf8 "alp") #[] ByteArray.empty
    (headOf "POST /ok-size HTTP/1.1"
      "Host: api.example\r\nTransfer-Encoding: chunked"
      ++ utf8 "3\r\nalp\r\n0\r\n\r\n")
  pure (refused && control)

/-- C2g: a fixed-length body shorter than its declared count is refused by the remaining count,
while a complete five-octet control returns exactly its body. -/
def checkTruncatedFixedBody : IO Bool := do
  let refused ← checkBodyRefusal
    "C2g: a fixed-length body shorter than its declared count is refused by that count"
    (.bodyTooShort 1)
    (headOf "POST /short-cl HTTP/1.1" "Host: api.example\r\nContent-Length: 5"
      ++ utf8 "alph")
  let control ← checkBodyControl
    "C2g: the complete five-octet fixed-length control returns exactly its body"
    (utf8 "alpha") #[] ByteArray.empty
    (headOf "POST /full-cl HTTP/1.1" "Host: api.example\r\nContent-Length: 5"
      ++ utf8 "alpha")
  pure (refused && control)

/-- C2h: a chunked body that ends before its terminal chunk is refused as incomplete, while a
complete chunked control returns its exact data, trailers, and remainder. -/
def checkTruncatedChunkedBody : IO Bool := do
  let refused ← checkBodyRefusal
    "C2h: a chunked body that ends before its terminal chunk is refused as incomplete"
    .chunkIncomplete
    (headOf "POST /short-te HTTP/1.1"
      "Host: api.example\r\nTransfer-Encoding: chunked"
      ++ utf8 "3\r\nalp\r\n")
  let control ← checkBodyControl
    "C2h: the complete chunked control returns its exact data, trailers, and remainder"
    (utf8 "alp") #[] (utf8 "NEXT")
    (headOf "POST /full-te HTTP/1.1"
      "Host: api.example\r\nTransfer-Encoding: chunked"
      ++ utf8 "3\r\nalp\r\n0\r\n\r\nNEXT")
  pure (refused && control)

/-! ## C2: the handler interface with adapter-supplied context -/

/-- The test-only adapter context: the scheme and authority this adapter terminated. -/
structure AdapterContext where
  scheme : String := "https"
  authority : String := "api.example"

/-- The test adapter's buffered compatibility handler. It answers with a status and a body that
joins the adapter-supplied context, the request's raw target, and the request's body text, so the
response the check reads back binds all three. -/
def adapterHandler : Server.BufferedHandler AdapterContext := fun context request => do
  let bodyText := (String.fromUTF8? request.body).getD "<binary>"
  pure { status := { code := 201 }
         body := utf8 s!"{context.scheme}://{context.authority}{request.head.target} {bodyText}" }

def checkHandlerInvocation : IO Bool := do
  match parseRequestHead defaultLimits
      (utf8 "PUT /items/7?dry=1 HTTP/1.1\r\nHost: api.example\r\n\r\nbody-bytes") with
  | .error error => do
    reportFailure "C2: a request to hand to a handler parses" s!"got the refusal {repr error}"
    pure false
  | .ok (head, rest) => do
    let request : Server.BufferedRequest := { head := head, body := rest }
    let context : AdapterContext := {}
    let response ← adapterHandler context request
    let expected := "https://api.example/items/7?dry=1 body-bytes"
    let a ← checkEq
      "C2: the handler observes the adapter-supplied context and the parsed request"
      (some expected) response.text?
    let b ← checkEq "C2: the handler's response carries the status it returned"
      201 response.status.code
    let c ← checkEqBytes
      "C2: the handler's response body binds the context, the raw target, and the request body"
      (utf8 expected) response.body
    let otherResponse ←
      adapterHandler { scheme := "http", authority := "origin.example:8080" } request
    let d ← checkEq
      "C2: a different adapter context produces a different composed answer"
      (some "http://origin.example:8080/items/7?dry=1 body-bytes") otherResponse.text?
    pure (a && b && c && d)

/-! ## Buffered compatibility from a streamed request -/

/-- A deterministic in-memory request-body cursor: `next` yields the given pieces in arrival order
and then reports `end`. No socket, clock, or shared state is involved. -/
def readerOfPieces (pieces : Array ByteArray) : IO BodyReader := do
  let cursor ← IO.mkRef (0 : Nat)
  pure { next := do
    let index ← cursor.get
    match pieces[index]? with
    | some piece =>
      cursor.set (index + 1)
      pure (.piece piece)
    | none => pure .end }

/-- A streamed request reaches the explicit buffered compatibility handler: `Request.buffer`
accumulates a deterministic two-piece reader, and the returned `Http.Response` binds the
adapter-supplied context, the raw target, and both pieces. -/
def checkBufferedCompatibility : IO Bool := do
  match parseRequestHead defaultLimits
      (utf8 "PATCH /resume/9?take=2 HTTP/1.1\r\nHost: api.example\r\n\r\n") with
  | .error error => do
    reportFailure "buffered compatibility: a request with a streamed body parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, _) => do
    let reader ← readerOfPieces #[utf8 "alpha-", utf8 "omega"]
    let streamed : Server.Request := { head := head, body := reader }
    match ← Server.Request.buffer streamed with
    | .error detail => do
      reportFailure "buffered compatibility: the streamed request body accumulates in full"
        s!"Request.buffer returned the refusal {detail}"
      pure false
    | .ok buffered => do
      let response ← adapterHandler {} buffered
      let expected := "https://api.example/resume/9?take=2 alpha-omega"
      let a ← checkEq
        "buffered compatibility: the handler returns the status it selected"
        201 response.status.code
      let b ← checkEqBytes
        "buffered compatibility: the response body binds the context, the raw target, and both streamed pieces"
        (utf8 expected) response.body
      pure (a && b)

/-! ## The streaming handler interface -/

/-- A consumer's streaming handler, typed through the public `Server.Handler` alias: it pulls one
piece from the request's live reader and returns a response whose body is a live source. The
source declares the pulled piece's exact length and its reader yields that one piece and then
`end`, so the source is finite. This is the interface shape an adapter drives, expressed as a
consumer value. -/
def streamingConsumerHandler : Server.Handler AdapterContext := fun _context request => do
  let pulled ← request.body.next
  let piece :=
    match pulled with
    | .piece bytes => bytes
    | .end => ByteArray.empty
    | .error _ => ByteArray.empty
  pure { status := { code := 200 }
         body := some { length := some piece.size
                        openReader := readerOfPieces #[piece] } }

/-- The typed consumer value accepts the adapter context and a request with a live reader, and the
response it returns exposes a live body source whose cursor yields the piece it pulled. -/
def checkStreamingHandlerInterface : IO Bool := do
  match parseRequestHead defaultLimits
      (utf8 "POST /upload HTTP/1.1\r\nHost: api.example\r\n\r\n") with
  | .error error => do
    reportFailure "streaming handler: a request carrying a live body parses"
      s!"got the refusal {repr error}"
    pure false
  | .ok (head, _) => do
    let reader ← readerOfPieces #[utf8 "streamed-piece"]
    let request : Server.Request := { head := head, body := reader }
    let response ← streamingConsumerHandler {} request
    let a ← checkEq "streaming handler: the response carries the status the handler returned"
      200 response.status.code
    match response.body with
    | none => do
      reportFailure "streaming handler: the response exposes a live body source"
        "the response body was none"
      pure false
    | some source => do
      let b ← checkEq "streaming handler: the live source declares its exact length"
        (some 14) source.length
      let cursor ← source.openReader
      match ← cursor.next with
      | .piece bytes => do
        let c ← checkEqBytes
          "streaming handler: the live source yields the piece the handler pulled from the request reader"
          (utf8 "streamed-piece") bytes
        let d ←
          match ← cursor.next with
          | .end => do
            IO.println
              "PASS streaming handler: the source reports end after the piece its declared length covers"
            pure true
          | .piece further => do
            reportFailure
              "streaming handler: the source reports end after the piece its declared length covers"
              s!"the source yielded a further piece {describeBytes further}"
            pure false
          | .error detail => do
            reportFailure
              "streaming handler: the source reports end after the piece its declared length covers"
              s!"the source reported the error {detail}"
            pure false
        pure (a && b && c && d)
      | .end => do
        reportFailure
          "streaming handler: the live source yields the piece the handler pulled from the request reader"
          "the source reported end"
        pure false
      | .error detail => do
        reportFailure
          "streaming handler: the live source yields the piece the handler pulled from the request reader"
          s!"the source reported the error {detail}"
        pure false

/-! ## C3: arbitrary method tokens through the shared value and the wire -/

def checkMethodTokens : IO Bool := do
  let builtinGet ← checkEq "C3: GET maps to the built-in method"
    (some Method.get) (Method.ofString? "GET")
  let builtinPost ← checkEq "C3: POST maps to the built-in method"
    (some Method.post) (Method.ofString? "POST")
  let purge ← checkExtensionMethod
    "C3: PURGE parses as an extension token carrying its exact spelling" "PURGE"
    (Method.ofString? "PURGE")
  let lower ← checkExtensionMethod
    "C3: GET spelled in lowercase is a distinct extension token" "get" (Method.ofString? "get")
  let refusedChar ← checkEq "C3: a method token with a non-token character is refused"
    (none : Option Method) (Method.ofString? "G@T")
  let refusedEmpty ← checkEq "C3: an empty method token is refused"
    (none : Option Method) (Method.ofString? "")
  let refusedSpace ← checkEq "C3: a method token containing a space is refused"
    (none : Option Method) (Method.ofString? "GE T")
  let canonical ← checkEq
    "C3: the extension token type refuses a built-in spelling, keeping one representation"
    (none : Option MethodToken) (MethodToken.of? "GET")
  let texts ← checkEq "C4: every built-in method writes its canonical text"
    #["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"]
    #[Method.toString .get, Method.toString .post, Method.toString .put,
      Method.toString .patch, Method.toString .delete, Method.toString .head]
  let extensionText ←
    match Method.ofString? "PURGE" with
    | some method => do
      checkEq "C4: an extension method's text is its token" "PURGE" (Method.toString method)
    | none => do
      reportFailure "C4: an extension method's text is its token"
        "the method parser returned none"
      pure false
  pure (builtinGet && builtinPost && purge && lower && refusedChar && refusedEmpty
    && refusedSpace && canonical && texts && extensionText)

def checkMethodRoundTrip : IO Bool := do
  match parseRequestHead defaultLimits
      (utf8 "PURGE /cache/x HTTP/1.1\r\nHost: api.example\r\n\r\n") with
  | .error error => do
    reportFailure "C3: a PURGE request parses" s!"got the refusal {repr error}"
    pure false
  | .ok (head, _) => do
    let a ← checkExtensionMethod "C3: the parsed method is the extension token PURGE"
      "PURGE" (some head.method)
    let b ← checkEq "C3: the parsed target is preserved for re-rendering" "/cache/x" head.target
    let origin : Server.Origin := { scheme := "http", host := "api.example" }
    match Http.Wire.renderRequestHead
        { method := head.method, url := Server.urlOf origin head } with
    | .error error => do
      reportFailure "C3: the client renderer writes an extension-method request head"
        s!"the renderer refused: {repr error}"
      pure false
    | .ok rendered => do
      let c ← checkEqBytes
        "C3: the rendered request line carries the exact extension token and target"
        (utf8 "PURGE /cache/x HTTP/1.1\r\nHost: api.example\r\nConnection: close\r\n\r\n")
        rendered
      match parseRequestHead defaultLimits rendered with
      | .error error => do
        reportFailure "C3: the rendered head parses back through the server parser"
          s!"got the refusal {repr error}"
        pure false
      | .ok (roundTrip, _) => do
        let d ← checkEq "C3: the round trip preserves the extension method"
          (some head.method) (some roundTrip.method)
        let e ← checkEq "C3: the round trip preserves the raw target"
          head.target roundTrip.target
        pure (a && b && c && d && e)

end ServerCheck

open ServerCheck

/-! ## Public signatures the checks rest on -/

#check Http.H1.parseRequestHead
#check Http.H1.encodeResponseHead
#check Http.H1.RequestHead
#check Http.H1.Error
#check Http.Server.urlOf
#check Http.Server.Handler
#check Http.Server.Request
#check Http.Server.BufferedHandler
#check @Http.Server.Request.buffer
#check @Http.Method.ofString?
#check @Http.MethodToken.of?
#check Http.H1.requestBodyFraming
#check Http.H1.readRequestBody
#check Http.Wire.RequestFraming

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkRequestVector) && allOk
  allOk := (← checkRawFieldOctet) && allOk
  allOk := (← checkRequestRefusals) && allOk
  allOk := (← checkHeadEndBound) && allOk
  allOk := (← checkResponseEncoding) && allOk
  allOk := (← checkRawTargetComposition) && allOk
  allOk := (← checkTargetWithoutQuery) && allOk
  allOk := (← checkFixedLengthBody) && allOk
  allOk := (← checkChunkedBody) && allOk
  allOk := (← checkFramingRefusals) && allOk
  allOk := (← checkIdentityChunkedRefusal) && allOk
  allOk := (← checkNonFinalChunkedRefusal) && allOk
  allOk := (← checkMalformedChunkSize) && allOk
  allOk := (← checkTruncatedFixedBody) && allOk
  allOk := (← checkTruncatedChunkedBody) && allOk
  allOk := (← checkHandlerInvocation) && allOk
  allOk := (← checkBufferedCompatibility) && allOk
  allOk := (← checkStreamingHandlerInterface) && allOk
  allOk := (← checkMethodTokens) && allOk
  allOk := (← checkMethodRoundTrip) && allOk
  if allOk then
    IO.println "server check: all assertions passed"
  else
    throw (IO.userError "server check: at least one assertion failed")
