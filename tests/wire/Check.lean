/-
  Wire behavior checks for the H1 values and codecs, through the public `Http.Value`,
  `Http.Wire` and `Http.Session` entry points only.

  Actor: an HTTP package consumer that renders one request head and consumes one response
  incrementally. These checks bind the rendered request line to the request's method, origin-form
  target and HTTP/1.1 version, bind the single `Host` line to the URL authority, bind the single
  `Content-Length` line to the request body's byte count, and require exactly one
  `Connection: close`. A repeated field's values are read in received order, matched
  case-insensitively, and kept distinct rather than trimmed, decoded, or joined, so a caller
  combines only the fields whose definitions allow it and `Set-Cookie` stays two values. The
  authority and origin-form target a signer reads with `requestAuthority` and `requestTarget`
  are exactly the values the rendered request line and sole `Host` field carry, for an IPv6
  literal, an explicit default port, an empty path, an absent query, a present-but-empty query,
  and a raw query containing `?`. A query's encoded pairs are exactly the pairs it renders: a
  constructed query encodes each name and value and always reports a value, a received query
  keeps its spelling and distinguishes an item with no `=` (no value) from an explicit `flag=`
  (an empty value), and a present-but-empty received query has no pairs while still rendering
  its `?`. Response bytes are fed at every split position and must
  yield the same newly delivered head, its selected body framing, concatenated body bytes,
  trailers and terminal result as the unsplit input. A status line carries exactly three status
  digits, the mandatory separator after the code, and a reason phrase of HTAB, SP, VCHAR or raw
  obs-text bytes. A field
  value is a one-character-per-octet carrier: a raw `0x80` parse, request-head rendering, and
  chunk trailer each carry that single octet rather than its UTF-8 spelling. An informational
  `1xx` head is not a final response: 103 never selects close-delimited framing, and a 103 head
  followed by a 200 head delivers only the 200 and its body. Every
  refusal is paired, in this same run, with a valid input that exercises the same
  detector, and a refusal assertion checks its specific typed error. A parsed URL keeps the
  received path and query spelling, so a signed link re-renders byte-for-byte; a literal `#` is
  such data, kept in the received path or raw query and re-rendered unchanged, while an
  origin-form request head refuses it as `invalidRequestTarget` for the complete target and
  emits no bytes, and a percent-encoded `%23` renders as the ordinary data octet it is. A
  relative reference or an empty host or scheme parses to `none` rather than to an error, and a
  bracketed IPv6 authority parses with its address stored unbracketed and re-renders bracketed.
  A port is accepted whenever its text parses as a `Nat`, and it re-renders in canonical decimal
  spelling: a canonical `:80` round-trips, a leading-zero `:080` parses to 80 and renders `:80`,
  while a signed `:+80` and an empty `:` are refused. The scheme delimiter is read only at the
  start, so a literal `://` in the path or query is data that round-trips. A consumer's session
  follows a 302 whose `Location` carries such an authority and target and sends exactly the
  resolved request: the observed destination's `Url` re-renders canonically, and its rendered
  head names the bracketed `Host` and the origin-form target. A response's `Content-Encoding` is
  reduced by one opt-in call over a complete body: a single `gzip` body decodes to exactly its
  plain bytes, and consecutive members under one coding decode as a sequence. A coding other than
  `gzip` is `unsupportedCoding`, truncated or inconsistent gzip framing is `malformedGzip`, and
  an expansion past `CodingLimits.maxDecodedBodyBytes` is `decodedBodyTooLarge`; each refusal is
  paired with a valid decode in the same run. The opt-in `Accept-Encoding` policy names `gzip`,
  and applying it to a request replaces the caller's existing `Accept-Encoding` field while
  leaving an unrelated field in place.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/wire/Check.lean
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Body
import Http.Wire.Head
import Http.Wire
import Http.Wire.BodyAccumulator
import Http.Session

open Http
open Http.Wire

namespace WireCheck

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

/-- Count the octets equal to `value`, so a check can state how many raw bytes a rendering
carries rather than only whether it differs. -/
def countByte (bytes : ByteArray) (value : UInt8) : Nat :=
  (bytes.toList.filter fun b => b == value).length

/-- Whether `haystack` contains `needle` as a byte subsequence. The same detector is used for a
positive body control and for the assertion that a marker is absent. -/
def containsBytes (haystack needle : ByteArray) : Bool :=
  if needle.size == 0 then
    true
  else if haystack.size < needle.size then
    false
  else
    (List.range (haystack.size - needle.size + 1)).any fun start =>
      (List.range needle.size).all fun i =>
        haystack.get! (start + i) == needle.get! i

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

/-- One response head block: a status line, the given (non-empty) field lines, and the terminating
empty line. `fields` carries the CRLF between field lines but no trailing CRLF. -/
def headWith (fields : String) : ByteArray :=
  utf8 s!"HTTP/1.1 200 OK\r\n{fields}\r\n\r\n"

def defaultLimits : Limits := {}

def headStatus? (state : DecoderState) : Option Nat :=
  match state.head? with
  | some head => some head.status.code
  | none => none

/-! ## C1: the runtime-free value types -/

def checkValueTypes : IO Bool := do
  let url : Url :=
    { scheme := "http", host := "api.example", port := some 8080
      path := "/v1/things", query := Query.raw "page=2" }
  let request : Request := { method := .post, url := url, body := utf8 "abc" }
  let response : Response := { status := { code := 200 }, body := utf8 "ok" }
  let stream : StreamResponse := { status := { code := 200 } }
  let piece : StreamPiece := .data (utf8 "ok")
  let a ← checkEq "C1: a request value carries its method" Method.post request.method
  let b ← checkEqBytes "C1: a request value carries its body bytes" (utf8 "abc") request.body
  let c ← checkEq "C1: a response value carries its status code" 200 response.status.code
  let d ← checkEq "C1: a response value exposes its body text" (some "ok") response.text?
  let e ← checkEq "C1: a stream response exposes its status before its body" 200 stream.status.code
  let f ← (match piece with
    | .data bytes => checkEqBytes "C1: a stream piece carries body bytes" (utf8 "ok") bytes
    | .trailers trailers => checkTrue "C1: a stream data piece was expected" trailers.isEmpty)
  pure (a && b && c && d && e && f)

/-! ## C1: repeated field values and encoded query pairs -/

/-- A URL used by the repeated-field checks; its origin and target are incidental to the
accessors, which read only the header array. -/
def repeatedFieldUrl : Url :=
  { scheme := "http", host := "api.example", path := "/v1" }

/-- A request's repeated `Accept` field yields every value in received order, matched
case-insensitively, while the single-field accessor keeps returning only the first. The `X-Trace`
field between the two `Accept` lines is unrelated; it must not appear among the values. -/
def checkRequestHeaderValues : IO Bool := do
  match requestOf? .get repeatedFieldUrl
      #[("Accept", "text/plain"), ("X-Trace", "keep"), ("accept", "application/json")]
      ByteArray.empty with
  | .error error => do
    reportFailure "C1: a request's repeated Accept field yields both values"
      s!"fixture header refused: {repr error}"
    pure false
  | .ok request => do
    let values := Request.headerValues request "ACCEPT"
    let a ← checkEq
      "C1: Request.headerValues yields both Accept values in received order, skipping X-Trace"
      #["text/plain", "application/json"] values
    let b ← checkEq "C1: Request.headerValues yields no values for an absent field"
      (#[] : Array String) (Request.headerValues request "X-Missing")
    let c ← checkEq "C1: Request.header? still returns only the first Accept value"
      (some "text/plain") (Request.header? request "ACCEPT")
    let d ← checkEq
      "C1: a consumer combines the two Accept values with the canonical comma-space separator"
      "text/plain, application/json" (String.intercalate ", " values.toList)
    pure (a && b && c && d)

/-- A response's repeated `Set-Cookie` field yields both values as distinct field lines, matched
case-insensitively, and the single-field accessor returns only the first. `Set-Cookie` is not a
list field, so the two values must not be joined into one. -/
def checkResponseHeaderValues : IO Bool := do
  match headersOf? #[("Set-Cookie", "a=1"), ("X-Unrelated", "kept"), ("set-cookie", "b=2")] with
  | .error error => do
    reportFailure "C1: a response's repeated Set-Cookie field yields both values"
      s!"fixture header refused: {repr error}"
    pure false
  | .ok headers => do
    let response : Response := { status := { code := 200 }, headers := headers }
    let values := Response.headerValues response "SET-cookie"
    let a ← checkEq
      "C1: Response.headerValues keeps both Set-Cookie values distinct and in received order"
      #["a=1", "b=2"] values
    let b ← checkEq "C1: Response.headerValues yields no values for an absent field"
      (#[] : Array String) (Response.headerValues response "X-Missing")
    let c ← checkEq "C1: Response.header? returns only the first Set-Cookie value"
      (some "a=1") (Response.header? response "SET-COOKIE")
    pure (a && b && c)

/-- The query's encoded pairs are the pairs `render` writes: constructing forms encode each name
and value and always report a value because `render` writes the `=`, while a received form keeps
its escape spelling, its `+`, its first `=` separator, and its additional `=`. The option records
whether the item carried an `=`, so a bare `flag` is reported with no value and `flag=` with an
explicit empty one. `Query.raw ""` is present-but-empty: no pairs, but its delimiter remains. -/
def checkQueryEncodedPairs : IO Bool := do
  let a ← checkEq "C1: an empty query has no encoded pairs"
    (#[] : Array (String × Option String)) (Query.encodedPairs .empty)
  let constructed := Query.params #[("a b", "c/d"), ("x", "")]
  let b ← checkEq "C1: constructed pairs are percent-encoded exactly as render writes them"
    (#[("a%20b", some "c%2Fd"), ("x", some "")] : Array (String × Option String))
    (Query.encodedPairs constructed)
  let c ← checkEq "C1: the constructed pairs render the exact query"
    "?a%20b=c%2Fd&x=" (Query.render constructed)
  let received := Query.raw "sig=a%2fb&plus=a+b&extra=x=y&flag"
  let d ← checkEq
    "C1: a received query keeps its escape case, plus signs, later =, and absent = in order"
    (#[("sig", some "a%2fb"), ("plus", some "a+b"), ("extra", some "x=y"),
       ("flag", none)] : Array (String × Option String))
    (Query.encodedPairs received)
  let absentValue ← checkEq "C1: a received item with no = reports no value"
    (#[("flag", (none : Option String))] : Array (String × Option String))
    (Query.encodedPairs (Query.raw "flag"))
  let explicitEmpty ← checkEq "C1: a received item with an explicit = reports an empty value"
    (#[("flag", (some "" : Option String))] : Array (String × Option String))
    (Query.encodedPairs (Query.raw "flag="))
  let distinct ← checkTrue
    "C1: a bare flag and an explicit flag= are distinct encoded pairs"
    (Query.encodedPairs (Query.raw "flag") != Query.encodedPairs (Query.raw "flag="))
  let e ← checkEq "C1: an empty received query has no encoded pairs"
    (#[] : Array (String × Option String)) (Query.encodedPairs (Query.raw ""))
  let f ← checkEq "C1: an empty received query still renders its bare delimiter"
    "?" (Query.render (Query.raw ""))
  pure (a && b && c && d && absentValue && explicitEmpty && distinct && e && f)

/-- A signed link's raw query reaches an origin-form request head unchanged, after the accessors
have read the request's repeated `Accept` field. The exact head binds the target to the request
line, `Host` to the URL authority, both caller field lines in received order, and exactly one
`Connection: close`. -/
def signedHeadUrl : Url :=
  { scheme := "http", host := "api.example", path := "/v1"
    query := Query.raw "sig=a%2fb&plus=a+b" }

def expectedSignedHead : ByteArray :=
  utf8 "GET /v1?sig=a%2fb&plus=a+b HTTP/1.1\r\nHost: api.example\r\nAccept: text/plain\r\naccept: application/json\r\nConnection: close\r\n\r\n"

def checkSignedHeadThroughAccessors : IO Bool := do
  match requestOf? .get signedHeadUrl
      #[("Accept", "text/plain"), ("accept", "application/json")] ByteArray.empty with
  | .error error => do
    reportFailure "C1: a signed request renders its exact request head"
      s!"fixture header refused: {repr error}"
    pure false
  | .ok request => do
    let values ← checkEq
      "C1: the signed request's repeated Accept field yields both values before rendering"
      #["text/plain", "application/json"] (Request.headerValues request "ACCEPT")
    let first ← checkEq "C1: the signed request's first Accept value is text/plain"
      (some "text/plain") (Request.header? request "Accept")
    let rendered ←
      match renderRequestHead request with
      | .ok actual =>
        checkEqBytes "C1: the signed request renders the exact origin-form head" expectedSignedHead actual
      | .error error => do
        reportFailure "C1: the signed request renders the exact origin-form head"
          s!"expected a rendered head, got {repr error}"
        pure false
    pure (values && first && rendered)

/-! ## C2: unsafe headers cannot be constructed -/

def checkHeaderAccepted (label name value : String) : IO Bool :=
  match Header.of? name value with
  | .ok header =>
    checkTrue label (header.name == name && header.value == value)
  | .error error => do
    reportFailure label s!"expected {repr name} / {repr value} to be accepted, got {repr error}"
    pure false

def checkHeaderRefused (label name value : String) (expected : HeaderError) : IO Bool :=
  match Header.of? name value with
  | .error actual => checkEq label expected actual
  | .ok _ => do
    reportFailure label s!"expected refusal {repr expected} for {repr name} / {repr value}, but it was accepted"
    pure false

def checkHeaderConstruction : IO Bool := do
  let a ← checkHeaderAccepted "C2: a valid token name and field value pass construction" "X-Test" "safe value"
  let b ← checkHeaderAccepted "C2: HTAB is accepted in a field value" "X-Tab" "a\tb"
  let c ← checkHeaderAccepted "C2: obs-text is accepted in a field value" "X-Raw" "café"
  let d ← checkHeaderRefused "C2: CRLF in a value is refused" "X-Test" "a\r\nInjected: 1" (.controlInValue "X-Test")
  let e ← checkHeaderRefused "C2: a bare LF in a value is refused" "X-Test" "a\nb" (.controlInValue "X-Test")
  let f ← checkHeaderRefused "C2: NUL in a value is refused" "X-Test"
    ("a" ++ String.singleton (Char.ofNat 0) ++ "b") (.controlInValue "X-Test")
  let g ← checkHeaderRefused "C2: DEL in a value is refused" "X-Test"
    ("a" ++ String.singleton (Char.ofNat 127) ++ "b") (.controlInValue "X-Test")
  let h ← checkHeaderRefused "C2: another control character in a value is refused" "X-Test"
    ("a" ++ String.singleton (Char.ofNat 1) ++ "b") (.controlInValue "X-Test")
  let i ← checkHeaderRefused "C2: a non-token field name is refused" "X Test" "v" (.nonTokenName "X Test")
  let j ← checkHeaderRefused "C2: a colon in the field name is refused" "X:Y" "v" (.nonTokenName "X:Y")
  let k ← checkHeaderRefused "C2: an empty field name is refused" "" "v" .emptyName
  pure (a && b && c && d && e && f && g && h && i && j && k)

/-! ## C3: URL path/query encoding -/

def checkUrlEncoding : IO Bool := do
  let a ← checkEq "C3: percent-encoding uses UTF-8 bytes and encodes every reserved byte"
    "a%20b%2F%C3%BC" (percentEncode "a b/ü")
  let b ← checkEq "C3: path encoding preserves `/` as a separator" "a/b%20c" (encodePath "a/b c")
  let c ← checkEq "C3: a path segment encodes `/` so a value cannot escape its segment"
    "a%2Fb%20c" (encodePathSegment "a/b c")
  let d ← checkEq "C3: a raw query renders byte-for-byte, escape spelling included"
    "?sig=a%2Fb&x=%20" (Query.render (Query.raw "sig=a%2Fb&x=%20"))
  let e ← checkEq "C3: constructed query pairs are encoded" "?a%20b=c%2Fd"
    (Query.render (Query.params #[("a b", "c/d")]))
  let f ← checkEq "C3: the URL renders the exact raw query spelling"
    "https://example.com/a/b?sig=a%2Fb&x=%20"
    (Url.render { scheme := "https", host := "example.com", path := "/a/b"
                  query := Query.raw "sig=a%2Fb&x=%20" })
  let g ← checkEq "C3: Query.params with no pairs stays no-query" ""
    (Query.render (Query.params #[]))
  let h ← checkEq "C3: an empty raw query renders the bare ?" "?"
    (Query.render (Query.raw ""))
  pure (a && b && c && d && e && f && g && h)

/-! ## C3: URL parsing -/

/-- Parse a URL fixture and report the refused-parse branch as a failed check, so a scenario that
expects a value does not pass on `none` by accident. -/
def checkUrlParsed (label input : String) (asserted : Url → IO Bool) : IO Bool :=
  match Url.parse? input with
  | some parsed => asserted parsed
  | none => do
    reportFailure label s!"expected a parsed URL, got none for {repr input}"
    pure false

def checkUrlParsing : IO Bool := do
  -- A signed link carries its signature over the exact received spelling: `%2F`, `~`, a later
  -- `?` and `#` all survive in the stored fields and in the round trip.
  let signed := "https://api.example.com:8443/signed%2Fpath~x?token=a%2Fb~v?c=d#frag"
  let a ← checkUrlParsed "C3: a signed absolute URL parses" signed fun parsed => do
    let scheme ← checkEq "C3: a signed URL carries its scheme" "https" parsed.scheme
    let host ← checkEq "C3: a signed URL carries its host" "api.example.com" parsed.host
    let port ← checkEq "C3: a signed URL carries its explicit decimal port" (some 8443) parsed.port
    let path ← checkEq "C3: a signed URL preserves the received path spelling"
      "/signed%2Fpath~x" parsed.path
    let query ← checkEq "C3: a signed URL keeps every byte after the first ? as the raw query"
      (Query.raw "token=a%2Fb~v?c=d#frag") parsed.query
    let rendered ← checkEq "C3: a parsed signed URL re-renders byte-for-byte"
      signed (Url.render parsed)
    pure (scheme && host && port && path && query && rendered)
  -- An authority that meets `?` directly carries no path; the parsed value supplies `/`, so the
  -- rendered slash is the reference's normalization rather than the input's missing one.
  let authorityOnly := "https://api.example:8443?token=a%2Fb"
  let b ← checkUrlParsed "C3: an authority ending at ? parses" authorityOnly fun parsed => do
    let path ← checkEq "C3: an authority ending at ? yields the root path" "/" parsed.path
    let query ← checkEq "C3: an authority ending at ? keeps the query bytes"
      (Query.raw "token=a%2Fb") parsed.query
    let rendered ← checkEq "C3: an omitted path renders the reference's normalized slash"
      "https://api.example:8443/?token=a%2Fb" (Url.render parsed)
    pure (path && query && rendered)
  -- The optional port is absent: the host-only authority must parse and re-render byte-for-byte.
  let noPort := "https://api.example.com/v1/things?token=a%2Fb~c#d"
  let noPortParsed ← checkUrlParsed "C3: an absolute URL without a port parses" noPort fun parsed => do
    let host ← checkEq "C3: a no-port URL carries its host" "api.example.com" parsed.host
    let port ← checkEq "C3: a no-port URL has no port field" (none : Option Nat) parsed.port
    let query ← checkEq "C3: a no-port URL keeps its signed-style raw query"
      (Query.raw "token=a%2Fb~c#d") parsed.query
    let rendered ← checkEq "C3: a no-port URL re-renders byte-for-byte" noPort (Url.render parsed)
    pure (host && port && query && rendered)
  -- `#` is not a fragment: with no query it stays part of the path and round-trips.
  let fragmentInPath := "https://api.example.com/v1#note"
  let fragmentPath ← checkUrlParsed "C3: a # in the path stays in the path" fragmentInPath fun parsed => do
    let path ← checkEq "C3: a # in the path is preserved in the path field"
      "/v1#note" parsed.path
    let query ← checkEq "C3: a # in the path leaves the query empty" Query.empty parsed.query
    let rendered ← checkEq "C3: a # in the path re-renders byte-for-byte"
      fragmentInPath (Url.render parsed)
    pure (path && query && rendered)
  -- A present-but-empty query is distinct from an absent one: the trailing delimiter is kept.
  let emptyQuery := "https://host/path?"
  let trailingQuery ← checkUrlParsed "C3: a trailing ? parses as a present-but-empty raw query" emptyQuery fun parsed => do
    let query ← checkEq "C3: a trailing ? stores the empty raw query" (Query.raw "") parsed.query
    let rendered ← checkEq "C3: a trailing ? re-renders byte-for-byte" emptyQuery (Url.render parsed)
    pure (query && rendered)
  -- No `?` is the absent query: `Query.empty`, and no delimiter is invented on render.
  let plainUrl := "https://host/path"
  let absentQuery ← checkUrlParsed "C3: a URL with no ? parses with the empty query" plainUrl fun parsed => do
    let query ← checkEq "C3: a URL with no ? stores Query.empty" Query.empty parsed.query
    let rendered ← checkEq "C3: a URL with no ? renders without a trailing ?" plainUrl (Url.render parsed)
    pure (query && rendered)
  -- A canonical decimal port is accepted and re-renders byte-for-byte: the stored port is the
  -- number, and its rendering is that number's canonical decimal text.
  let canonicalPort := "https://host:80/path"
  let canonicalPortParsed ← checkUrlParsed "C3: a canonical decimal port parses" canonicalPort fun parsed => do
    let port ← checkEq "C3: a canonical decimal port carries its numeric value" (some 80) parsed.port
    let rendered ← checkEq "C3: a canonical decimal port re-renders byte-for-byte"
      canonicalPort (Url.render parsed)
    pure (port && rendered)
  -- A noncanonical decimal port is its numeric value; the render is canonical, so the input's
  -- leading zeros are gone rather than preserved.
  let paddedPort := "https://host:080/path"
  let paddedPortParsed ← checkUrlParsed "C3: a leading-zero decimal port parses" paddedPort fun parsed => do
    let port ← checkEq "C3: a leading-zero port carries its numeric value" (some 80) parsed.port
    let rendered ← checkEq "C3: a leading-zero port renders canonically"
      "https://host:80/path" (Url.render parsed)
    pure (port && rendered)
  -- A bracketed IPv6 literal is parsed as one authority: the colons inside the brackets are
  -- address text, not port separators, and the stored host omits the brackets.
  let ipv6 := "https://[2001:db8::1]/a"
  let ipv6Parsed ← checkUrlParsed "C3: a bracketed IPv6 authority parses" ipv6 fun parsed => do
    let host ← checkEq "C3: a bracketed IPv6 authority stores its address unbracketed"
      "2001:db8::1" parsed.host
    let port ← checkEq "C3: an IPv6 authority without a port has no port field"
      (none : Option Nat) parsed.port
    let rendered ← checkEq "C3: an IPv6 authority re-renders with brackets" ipv6 (Url.render parsed)
    pure (host && port && rendered)
  let ipv6Port := "https://[::1]:8443/a"
  let ipv6PortParsed ← checkUrlParsed "C3: an IPv6 authority with a port parses" ipv6Port fun parsed => do
    let host ← checkEq "C3: an IPv6 authority with a port stores its address unbracketed"
      "::1" parsed.host
    let port ← checkEq "C3: an IPv6 authority carries its decimal port" (some 8443) parsed.port
    let rendered ← checkEq "C3: an IPv6 authority with a port re-renders with brackets"
      ipv6Port (Url.render parsed)
    pure (host && port && rendered)
  let ipv6Padded := "https://[2001:db8::1]:080/a"
  let ipv6PaddedParsed ← checkUrlParsed
    "C3: an IPv6 authority with a leading-zero port parses" ipv6Padded fun parsed => do
      let port ← checkEq "C3: an IPv6 authority's leading-zero port carries its numeric value"
        (some 80) parsed.port
      let rendered ← checkEq "C3: an IPv6 authority's port renders canonically"
        "https://[2001:db8::1]:80/a" (Url.render parsed)
      pure (port && rendered)
  -- The scheme delimiter is read only at the start: a later literal `://` is path or query data
  -- and re-renders unchanged.
  let pathDelimiter := "https://api.example/a://b"
  let pathDelimiterParsed ← checkUrlParsed "C3: a literal :// in the path parses" pathDelimiter fun parsed => do
    let host ← checkEq "C3: a path's literal :// leaves the authority at the first delimiter"
      "api.example" parsed.host
    let path ← checkEq "C3: a literal :// in the path stays in the path"
      "/a://b" parsed.path
    let rendered ← checkEq "C3: a literal :// in the path re-renders byte-for-byte"
      pathDelimiter (Url.render parsed)
    pure (host && path && rendered)
  let queryDelimiter := "https://api.example/a?next=https://b/x://y"
  let queryDelimiterParsed ← checkUrlParsed "C3: a literal :// in the query parses" queryDelimiter fun parsed => do
    let path ← checkEq "C3: a literal :// in the query leaves the path" "/a" parsed.path
    let query ← checkEq "C3: a literal :// in the query stays in the raw query"
      (Query.raw "next=https://b/x://y") parsed.query
    let rendered ← checkEq "C3: a literal :// in the query re-renders byte-for-byte"
      queryDelimiter (Url.render parsed)
    pure (path && query && rendered)
  -- The bracketed form accepts every RFC 3986 `IPv6address` shape this check names: a full
  -- eight-group address, a compressed address, and an IPv4-embedded address.
  let ipv6Full := "https://[1:2:3:4:5:6:7:8]/a"
  let ipv6FullParsed ← checkUrlParsed "C3: a full eight-group IPv6 authority parses" ipv6Full fun parsed => do
    let host ← checkEq "C3: a full eight-group IPv6 authority stores its address"
      "1:2:3:4:5:6:7:8" parsed.host
    let rendered ← checkEq "C3: a full eight-group IPv6 authority re-renders with brackets"
      ipv6Full (Url.render parsed)
    pure (host && rendered)
  let ipv4Embedded := "https://[::ffff:192.0.2.1]:443/a"
  let ipv4EmbeddedParsed ← checkUrlParsed "C3: an IPv4-embedded IPv6 authority parses" ipv4Embedded fun parsed => do
    let host ← checkEq "C3: an IPv4-embedded IPv6 authority stores its address"
      "::ffff:192.0.2.1" parsed.host
    let port ← checkEq "C3: an IPv4-embedded IPv6 authority carries its port" (some 443) parsed.port
    let rendered ← checkEq "C3: an IPv4-embedded IPv6 authority re-renders with brackets"
      ipv4Embedded (Url.render parsed)
    pure (host && port && rendered)
  -- The valid absolute URL is the affirmative control for the refusals below: this same reader
  -- accepted a well-formed input in this run, so a `none` below is a refusal, not a dead reader.
  let controlUrl : Url :=
    { scheme := "https", host := "api.example", port := some 8443, path := "/a" }
  let control ← checkEq "C3: the valid absolute URL parses in the refusals' run"
    (some controlUrl) (Url.parse? "https://api.example:8443/a")
  let relative ← checkEq "C3: a relative reference is none, not an error"
    (none : Option Url) (Url.parse? "/v1/things?page=2")
  let emptyHost ← checkEq "C3: an empty host is none"
    (none : Option Url) (Url.parse? "https:///a")
  let emptyPort ← checkEq "C3: an empty port is none"
    (none : Option Url) (Url.parse? "https://host:/path")
  let signedPort ← checkEq "C3: a signed port is none"
    (none : Option Url) (Url.parse? "https://host:+80/path")
  let malformedPort ← checkEq "C3: a non-decimal port is none"
    (none : Option Url) (Url.parse? "https://api.example:8o80/a")
  let malformedIpv6Port ← checkEq "C3: a non-decimal IPv6 authority port is none"
    (none : Option Url) (Url.parse? "https://[::1]:8o80/a")
  let unbracketedIpv6 ← checkEq "C3: an unbracketed multi-colon authority is none"
    (none : Option Url) (Url.parse? "https://::1/a")
  let unclosedBracket ← checkEq "C3: an unclosed IPv6 bracket is none"
    (none : Option Url) (Url.parse? "https://[::1/a")
  let emptyBracket ← checkEq "C3: an empty bracketed authority is none"
    (none : Option Url) (Url.parse? "https://[]/a")
  let bracketWithoutColon ← checkEq "C3: a bracketed authority with no address colon is none"
    (none : Option Url) (Url.parse? "https://[abc]/a")
  let malformedIPv6 ← checkEq "C3: a bracketed authority that is not an IPv6 address is none"
    (none : Option Url) (Url.parse? "https://[a:b]/a")
  let bracketTrailing ← checkEq "C3: trailing text after an IPv6 bracket is none"
    (none : Option Url) (Url.parse? "https://[::1]x/a")
  let shortIPv6 ← checkEq "C3: an IPv6 authority with too few groups is none"
    (none : Option Url) (Url.parse? "https://[1:2:3]/a")
  let longIPv6 ← checkEq "C3: an IPv6 authority with too many groups is none"
    (none : Option Url) (Url.parse? "https://[1:2:3:4:5:6:7:8:9]/a")
  let doubleCompression ← checkEq "C3: an IPv6 authority with two :: runs is none"
    (none : Option Url) (Url.parse? "https://[2001:db8::1::2]/a")
  let overlongGroup ← checkEq "C3: an IPv6 authority with an overlong group is none"
    (none : Option Url) (Url.parse? "https://[12345::]/a")
  let badOctet ← checkEq "C3: an IPv4-embedded authority with an out-of-range octet is none"
    (none : Option Url) (Url.parse? "https://[::ffff:256.0.0.1]/a")
  let leadingZeroOctet ← checkEq "C3: an IPv4-embedded authority with a leading-zero octet is none"
    (none : Option Url) (Url.parse? "https://[::ffff:192.168.001.1]/a")
  let emptyScheme ← checkEq "C3: an empty scheme is none"
    (none : Option Url) (Url.parse? "://api.example/a")
  let controlHost ← checkEq "C3: a control-bearing host is none, not a header injection"
    (none : Option Url) (Url.parse? "https://api.example\r\nInjected/v1")
  pure (a && b && noPortParsed && fragmentPath && trailingQuery && absentQuery
    && canonicalPortParsed && paddedPortParsed && ipv6Parsed && ipv6PortParsed
    && ipv6PaddedParsed && ipv6FullParsed && ipv4EmbeddedParsed
    && pathDelimiterParsed && queryDelimiterParsed && control
    && relative && emptyHost && emptyPort && signedPort && malformedPort
    && malformedIpv6Port && unbracketedIpv6 && unclosedBracket && emptyBracket
    && bracketWithoutColon && malformedIPv6 && bracketTrailing && shortIPv6
    && longIPv6 && doubleCompression && overlongGroup && badOctet
    && leadingZeroOctet && emptyScheme && controlHost)

/-! ## C4: request-head rendering -/

def postUrl : Url :=
  { scheme := "http", host := "api.example", port := some 8080
    path := "/v1/things", query := Query.raw "page=2" }

def getUrlWithoutPort : Url :=
  { scheme := "http", host := "api.example", path := "/v1/things", query := Query.raw "page=2" }

def postBody : ByteArray := utf8 "abc"

/-- A one-character body that occupies two UTF-8 octets, so a rendered `Content-Length` of 2
separates byte counting from character counting. -/
def postBodyUtf8 : ByteArray := utf8 "é"

def emptyHostUrl : Url :=
  { scheme := "http", host := "", path := "/v1/things", query := Query.raw "page=2" }

/-- A URL whose host carries attacker-chosen control bytes; the renderer must refuse the derived
`Host` field rather than write those bytes into the request head. -/
def urlWithHost (host : String) : Url :=
  { scheme := "http", host := host, path := "/v1/things" }

def expectedPostDedup : ByteArray :=
  utf8 "POST /v1/things?page=2 HTTP/1.1\r\nHost: api.example:8080\r\nContent-Length: 3\r\nConnection: close\r\n\r\n"

def expectedPostUtf8 : ByteArray :=
  utf8 "POST /v1/things?page=2 HTTP/1.1\r\nHost: api.example:8080\r\nContent-Length: 2\r\nConnection: close\r\n\r\n"

def expectedGetWithoutPort : ByteArray :=
  utf8 "GET /v1/things?page=2 HTTP/1.1\r\nHost: api.example\r\nConnection: close\r\n\r\n"

def expectedGetWithBody : ByteArray :=
  utf8 "GET /v1/things?page=2 HTTP/1.1\r\nHost: api.example:8080\r\nContent-Length: 3\r\nConnection: close\r\n\r\n"

def expectedPutEmpty : ByteArray :=
  utf8 "PUT /v1/things?page=2 HTTP/1.1\r\nHost: api.example:8080\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"

def checkRendered (label : String) (fixture : Except HeaderError Request)
    (expected : ByteArray) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match renderRequestHead request with
    | .ok actual => checkEqBytes label expected actual
    | .error error => do
      reportFailure label s!"expected a rendered head, got {repr error}"
      pure false

def checkRenderRefused (label : String) (fixture : Except HeaderError Request)
    (expected : WireError) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match renderRequestHead request with
    | .error actual => checkEq label expected actual
    | .ok bytes => do
      reportFailure label s!"expected the refusal {repr expected}, got {describeBytes bytes}"
      pure false

/-- The field lines of a rendered head, split at CRLF and without the terminating empty line. -/
def renderedLines (bytes : ByteArray) : Array String :=
  match String.fromUTF8? bytes with
  | none => #[]
  | some text => (text.splitOn "\r\n").toArray

/-- The values a rendered head carries for field `name`, read back through the public header
constructor so the field name compares case-insensitively. -/
def renderedFieldValues (bytes : ByteArray) (name : String) : Array String :=
  (renderedLines bytes).filterMap fun line =>
    match line.splitOn ":" with
    | fieldName :: rest =>
      if rest.isEmpty then
        none
      else
        match Header.of? fieldName (String.intercalate ":" rest).trimAscii.toString with
        | .ok header => if header.nameEq name then some header.value else none
        | .error _ => none
    | [] => none

/-- Render a caller Host fixture and assert the rendered head carries exactly one Host field
whose value names the URL authority, comparing the value case-insensitively. -/
def checkRenderHost (label : String) (fixture : Except HeaderError Request)
    (expectedAuthority : String) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match renderRequestHead request with
    | .error error => do
      reportFailure label s!"expected a rendered head, got {repr error}"
      pure false
    | .ok bytes => do
      let hosts := renderedFieldValues bytes "host"
      let a ← checkEq s!"{label}: the rendered head carries exactly one Host field" 1 hosts.size
      let b ← checkEq s!"{label}: the Host value names the URL authority ignoring case"
        [expectedAuthority.toLower] (hosts.toList.map (fun value => value.toLower))
      pure (a && b)

/-- Render a caller Connection fixture and assert the exact head, with exactly one Connection
field whose value is `close`. -/
def checkRenderConnection (label : String) (fixture : Except HeaderError Request)
    (expected : ByteArray) : IO Bool :=
  match fixture with
  | .error error => do
    reportFailure label s!"a fixture header was refused: {repr error}"
    pure false
  | .ok request =>
    match renderRequestHead request with
    | .error error => do
      reportFailure label s!"expected a rendered head, got {repr error}"
      pure false
    | .ok actual => do
      let a ← checkEqBytes label expected actual
      let connections := renderedFieldValues actual "connection"
      let b ← checkEq s!"{label}: exactly one Connection field" 1 connections.size
      let c ← checkEq s!"{label}: the Connection value is close" ["close"]
        (connections.toList.map (fun value => value.toLower))
      pure (a && b && c)

def checkRequestHeads : IO Bool := do
  -- The same detector: one matching caller field is admitted and emitted once.
  let dedup ← checkRendered
    "C4: caller Content-Length 3 renders the exact request line, one Host, one Content-Length 3 and one Connection: close"
    (requestOf? .post postUrl #[("Content-Length", "3")] postBody) expectedPostDedup
  let synthesized ← checkRendered
    "C4: an absent caller Content-Length is synthesized from the body's byte count"
    (requestOf? .post postUrl #[] postBody) expectedPostDedup
  let utf8Body ← checkRendered
    "C4: a one-character, two-byte UTF-8 body renders Content-Length: 2"
    (requestOf? .post postUrl #[] postBodyUtf8) expectedPostUtf8
  let hostMatching ← checkRendered
    "C4: a single matching caller Host is emitted exactly once"
    (requestOf? .post postUrl #[("Host", "api.example:8080")] postBody) expectedPostDedup
  let hostCaseInsensitive ← checkRenderHost
    "C4: a caller Host matches the URL host name case-insensitively"
    (requestOf? .post postUrl #[("Host", "API.Example:8080")] postBody) "api.example:8080"
  let noPort ← checkRendered
    "C4: Host synthesis carries the URL host and omits an absent port"
    (requestOf? .get getUrlWithoutPort #[] ByteArray.empty) expectedGetWithoutPort
  let ipv6Url : Url :=
    { scheme := "http", host := "2001:db8::1", port := some 8080
      path := "/v1/things", query := Query.raw "page=2" }
  let ipv6Head ← checkRendered
    "C4: an IPv6 host renders its address bracketed in Host"
    (requestOf? .post ipv6Url #[] postBody)
    (utf8 "POST /v1/things?page=2 HTTP/1.1\r\nHost: [2001:db8::1]:8080\r\nContent-Length: 3\r\nConnection: close\r\n\r\n")
  let ipv6WithoutPortUrl : Url :=
    { scheme := "http", host := "::1", path := "/v1/things", query := Query.raw "page=2" }
  let ipv6WithoutPortHead ← checkRendered
    "C4: an IPv6 host without a port renders a bracketed Host"
    (requestOf? .get ipv6WithoutPortUrl #[] ByteArray.empty)
    (utf8 "GET /v1/things?page=2 HTTP/1.1\r\nHost: [::1]\r\nConnection: close\r\n\r\n")
  let ipv6HostMatching ← checkRenderHost
    "C4: a caller Host matches the bracketed IPv6 authority"
    (requestOf? .post ipv6Url #[("Host", "[2001:db8::1]:8080")] postBody) "[2001:db8::1]:8080"
  let ipv6HostUnbracketed ← checkRenderRefused
    "C4: a caller Host that omits the IPv6 brackets is a typed refusal"
    (requestOf? .post ipv6Url #[("Host", "2001:db8::1:8080")] postBody)
    (.conflictingHost "2001:db8::1:8080" "[2001:db8::1]:8080")
  let delimiterUrl : Url :=
    { scheme := "http", host := "api.example", path := "/next://x", query := Query.raw "q=1" }
  let delimiterHead ← checkRendered
    "C4: a literal :// in the path stays in the origin-form target"
    (requestOf? .get delimiterUrl #[] ByteArray.empty)
    (utf8 "GET /next://x?q=1 HTTP/1.1\r\nHost: api.example\r\nConnection: close\r\n\r\n")
  let getWithBody ← checkRendered
    "C4: a non-empty body determines the synthesized Content-Length for GET"
    (requestOf? .get postUrl #[] postBody) expectedGetWithBody
  let putEmpty ← checkRendered
    "C4: PUT with an empty body emits Content-Length: 0"
    (requestOf? .put postUrl #[] ByteArray.empty) expectedPutEmpty
  let callerConnection ← checkRenderConnection
    "C4: a caller Connection: keep-alive is replaced by exactly one Connection: close"
    (requestOf? .post postUrl #[("Connection", "keep-alive")] postBody) expectedPostDedup
  let mismatch ← checkRenderRefused
    "C4: caller Content-Length 99 is a typed refusal"
    (requestOf? .post postUrl #[("Content-Length", "99")] postBody)
    (.mismatchedContentLength 99 postBody.size)
  let duplicateLength ← checkRenderRefused
    "C4: duplicate caller Content-Length is a typed refusal"
    (requestOf? .post postUrl #[("Content-Length", "3"), ("Content-Length", "3")] postBody)
    .duplicateContentLength
  let duplicateHost ← checkRenderRefused
    "C4: duplicate caller Host is a typed refusal"
    (requestOf? .post postUrl #[("Host", "api.example:8080"), ("Host", "api.example:8080")] postBody)
    .duplicateHost
  let conflictingHost ← checkRenderRefused
    "C4: a caller Host that names another authority is a typed refusal"
    (requestOf? .post postUrl #[("Host", "other.example:8080")] postBody)
    (.conflictingHost "other.example:8080" "api.example:8080")
  let missingPort ← checkRenderRefused
    "C4: a caller Host that omits the URL's explicit port is a typed refusal"
    (requestOf? .post postUrl #[("Host", "api.example")] postBody)
    (.conflictingHost "api.example" "api.example:8080")
  let requestTransferEncoding ← checkRenderRefused
    "C4: request Transfer-Encoding is a typed refusal, never silently normalized"
    (requestOf? .post postUrl #[("Transfer-Encoding", "chunked")] postBody)
    .requestTransferEncoding
  let invalidLength ← checkRenderRefused
    "C4: a non-decimal caller Content-Length is a typed refusal"
    (requestOf? .post postUrl #[("Content-Length", "3x")] postBody)
    (.invalidContentLength "3x")
  let emptyHost ← checkRenderRefused
    "C4: a URL with no host is a typed refusal"
    (requestOf? .get emptyHostUrl #[] ByteArray.empty) .emptyHost
  let hostCrLf ← checkRenderRefused
    "C4: a URL host carrying CRLF is a typed invalidHeader refusal and emits no bytes"
    (requestOf? .get (urlWithHost "api.example\r\nX-Injected: 1") #[] ByteArray.empty)
    (.invalidHeader (.controlInValue "Host"))
  let hostBareCr ← checkRenderRefused
    "C4: a URL host carrying a bare CR is a typed invalidHeader refusal and emits no bytes"
    (requestOf? .get (urlWithHost "api.example\rX-Injected: 1") #[] ByteArray.empty)
    (.invalidHeader (.controlInValue "Host"))
  let hostBareLf ← checkRenderRefused
    "C4: a URL host carrying a bare LF is a typed invalidHeader refusal and emits no bytes"
    (requestOf? .get (urlWithHost "api.example\nX-Injected: 1") #[] ByteArray.empty)
    (.invalidHeader (.controlInValue "Host"))
  let hostNul ← checkRenderRefused
    "C4: a URL host carrying NUL is a typed invalidHeader refusal and emits no bytes"
    (requestOf? .get (urlWithHost ("api.example" ++ String.singleton (Char.ofNat 0)))
      #[] ByteArray.empty)
    (.invalidHeader (.controlInValue "Host"))
  pure (dedup && synthesized && utf8Body && hostMatching && hostCaseInsensitive && noPort
    && ipv6Head && ipv6WithoutPortHead && ipv6HostMatching && ipv6HostUnbracketed
    && delimiterHead
    && getWithBody && putEmpty && callerConnection && mismatch && duplicateLength
    && duplicateHost && conflictingHost && missingPort && requestTransferEncoding
    && invalidLength && emptyHost && hostCrLf && hostBareCr && hostBareLf && hostNul)

/-! ## C1: the canonical authority and target -/

/-- The origin-form target from a rendered request head's request line. The line is
`<method> <target> HTTP/1.1`; the renderer refuses a target carrying SP, so exactly three pieces
arise. -/
def renderedRequestTarget? (bytes : ByteArray) : Option String :=
  match (renderedLines bytes)[0]? with
  | some line =>
    match line.splitOn " " with
    | [_, target, _] => some target
    | _ => none
  | none => none

/-- One URL whose authority and target a signer reads, with the exact values the request head must
carry. -/
structure CanonicalTargetCase where
  label : String
  url : Url
  authority : String
  target : String

/-- The two public accessors a signer reads name exactly what the rendered head writes: for each
URL the request line's target is `requestTarget url` and the sole `Host` value is
`requestAuthority url`. The cases are an IPv6 literal with a port, an explicit default port, an
empty path, an absent query, a present-but-empty query, and a raw query containing `?`. -/
def checkCanonicalAuthorityAndTarget : IO Bool := do
  let cases : List CanonicalTargetCase := [
    { label := "an IPv6 literal with a port"
      url := { scheme := "http", host := "2001:db8::1", port := some 8080
               path := "/v1/things", query := Query.raw "page=2" }
      authority := "[2001:db8::1]:8080"
      target := "/v1/things?page=2" },
    { label := "an explicit default port"
      url := { scheme := "http", host := "api.example", port := some 80
               path := "/v1/things", query := Query.empty }
      authority := "api.example:80"
      target := "/v1/things" },
    { label := "an empty path"
      url := { scheme := "http", host := "api.example", path := "", query := Query.empty }
      authority := "api.example"
      target := "/" },
    { label := "an absent query"
      url := { scheme := "http", host := "api.example", path := "/p", query := Query.empty }
      authority := "api.example"
      target := "/p" },
    { label := "a present-but-empty query"
      url := { scheme := "http", host := "api.example", path := "/p", query := Query.raw "" }
      authority := "api.example"
      target := "/p?" },
    { label := "a raw query containing ?"
      url := { scheme := "http", host := "api.example", path := "/p"
               query := Query.raw "a?b=c" }
      authority := "api.example"
      target := "/p?a?b=c" } ]
  let results ← cases.mapM fun item => do
    let authority ← checkEq
      s!"C1: requestAuthority names the Host value for {item.label}"
      item.authority (requestAuthority item.url)
    let target ← checkEq
      s!"C1: requestTarget names the origin-form target for {item.label}"
      item.target (requestTarget item.url)
    let rendered ←
      match renderRequestHead { method := .get, url := item.url } with
      | .error error => do
        reportFailure s!"C1: the request head renders for {item.label}"
          s!"expected a rendered head, got {repr error}"
        pure false
      | .ok bytes => do
        let hosts := renderedFieldValues bytes "host"
        let host ← checkEq
          s!"C1: the sole Host value is exactly requestAuthority for {item.label}"
          #[item.authority] hosts
        let line ← checkEq
          s!"C1: the request line's target is exactly requestTarget for {item.label}"
          (some item.target) (renderedRequestTarget? bytes)
        pure (host && line)
    pure (authority && target && rendered)
  pure (results.all id)

/-- A canonical description assembled only from a request's public accessors: the authority, the
origin-form target, the repeated field values in wire order combined under RFC 9110's comma-space
rule, and the received query pairs with their `=` presence preserved. The query carries a bare
`flag`, an explicit `empty=`, and a later `=`; the two `Accept` field lines arrive in a known
order with an unrelated field between them. -/
def checkCanonicalSigningDescription : IO Bool := do
  let url : Url :=
    { scheme := "https", host := "api.example", port := some 443
      path := "/v1/things", query := Query.raw "sig=a%2fb&flag&empty=&extra=x=y" }
  match requestOf? .get url
      #[("Accept", "text/plain"), ("X-Trace", "kept"), ("accept", "application/json")]
      ByteArray.empty with
  | .error error => do
    reportFailure "C1: a canonical description is built from a request's public accessors"
      s!"fixture header refused: {repr error}"
    pure false
  | .ok request => do
    let authority ← checkEq "C1: the canonical authority is the request URL's Host authority"
      "api.example:443" (requestAuthority request.url)
    let target ← checkEq "C1: the canonical target is the request URL's origin-form target"
      "/v1/things?sig=a%2fb&flag&empty=&extra=x=y" (requestTarget request.url)
    let combined ← checkEq
      "C1: the canonical field value combines the header lines in wire order with comma-space"
      "text/plain, application/json"
      (String.intercalate ", " (Request.headerValues request "ACCEPT").toList)
    let unrelated ← checkEq "C1: a field between the repeated lines is not combined into them"
      (#["kept"] : Array String) (Request.headerValues request "x-trace")
    let pairs ← checkEq "C1: the canonical query pairs preserve = presence and received order"
      (#[("sig", some "a%2fb"), ("flag", none), ("empty", some ""), ("extra", some "x=y")]
        : Array (String × Option String))
      (Query.encodedPairs request.url.query)
    pure (authority && target && combined && unrelated && pairs)

/-! ## C4: `#` in an origin-form request target -/

/-- Parse an absolute URL fixture and run `asserted` on the parsed value, reporting a refused
parse as a failed check so a `#` scenario never passes on `none`. -/
def checkOriginFormUrl (label input : String) (asserted : Url → IO Bool) : IO Bool :=
  match Url.parse? input with
  | some parsed => asserted parsed
  | none => do
    reportFailure label s!"expected a parsed URL, got none for {repr input}"
    pure false

/-- Render one request head and require the exact typed refusal, distinguishing it from a
rendered head rather than merely from success. The emitted bytes are read from the same result,
so a refusal that still wrote a request line fails here too. -/
def checkOriginFormRefused (label : String) (url : Url) (expected : WireError) : IO Bool := do
  let rendered := renderRequestHead { method := .get, url := url }
  let refused ← (match rendered with
    | .error actual => checkEq label expected actual
    | .ok bytes => do
      reportFailure label s!"expected the refusal {repr expected}, got {describeBytes bytes}"
      pure false)
  let noBytes ← checkTrue s!"{label}: the refusal emits no request-head bytes"
    (match rendered with
     | .error _ => true
     | .ok _ => false)
  pure (refused && noBytes)

/-- A literal `#` in the received path or raw query is data the URL preserves: the parsed value
re-renders byte-for-byte. The same parsed value has no valid origin-form request target, because
`#` begins a fragment and cannot appear in one, so the renderer refuses the complete target with
`.invalidRequestTarget` and writes no bytes. A percent-encoded `%23` is the encoded data octet,
not a literal `#`, and renders normally. The ordinary path and the encoded query are this run's
affirmative controls for the same target check. -/
def checkOriginFormFragment : IO Bool := do
  let pathFragment := "https://h/p#f"
  let pathFragmentChecked ← checkOriginFormUrl
    "C4: a literal # in the received path parses" pathFragment fun parsed => do
      let roundTrip ← checkEq
        "C4: a literal # in the received path re-renders byte-for-byte"
        pathFragment (Url.render parsed)
      let refused ← checkOriginFormRefused
        "C4: a literal # in the origin-form target is exactly invalidRequestTarget for the complete target"
        parsed (.invalidRequestTarget "/p#f")
      pure (roundTrip && refused)
  let queryFragment := "https://h/p?q=v#f"
  let queryFragmentChecked ← checkOriginFormUrl
    "C4: a literal # in the received raw query parses" queryFragment fun parsed => do
      let roundTrip ← checkEq
        "C4: a literal # in the received raw query re-renders the absolute URL byte-for-byte"
        queryFragment (Url.render parsed)
      let refused ← checkOriginFormRefused
        "C4: a literal # after the query is exactly invalidRequestTarget for the complete target"
        parsed (.invalidRequestTarget "/p?q=v#f")
      pure (roundTrip && refused)
  let ordinary := "https://h/p"
  let ordinaryChecked ← checkOriginFormUrl
    "C4: an ordinary path parses in the # refusal's run" ordinary fun parsed =>
      checkRendered
        "C4: an ordinary path renders the exact origin-form request line"
        (requestOf? .get parsed #[] ByteArray.empty)
        (utf8 "GET /p HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
  let encoded := "https://h/p?q=%23"
  let encodedChecked ← checkOriginFormUrl
    "C4: a percent-encoded %23 in the query parses in the same run" encoded fun parsed => do
      let target ← checkEq
        "C4: a percent-encoded %23 stays an encoded data octet in the request target"
        "/p?q=%23" (parsed.path ++ parsed.query.render)
      let rendered ← checkRendered
        "C4: a percent-encoded %23 in the query renders the exact request head"
        (requestOf? .get parsed #[] ByteArray.empty)
        (utf8 "GET /p?q=%23 HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")
      pure (target && rendered)
  pure (pathFragmentChecked && queryFragmentChecked && ordinaryChecked && encodedChecked)

/-! ## C1: an IPv6 Location resolves to a request -/

/-- A consumer's session follows one redirect whose `Location` carries a bracketed IPv6
authority, a noncanonical port, and a literal `://` in its path. The in-memory transport is the
only effect: it queues the 302 then the 200 and records every request it is asked to send, so
the check binds the Location's components to the destination the session resolved, the `Url`
that destination re-renders as, and the head rendered for that same request. -/
def checkIpv6LocationResolution : IO Bool := do
  let location := "https://[2001:db8::1]:080/next://x?q=1"
  match headersOf? #[("Location", location)] with
  | .error error => do
    reportFailure "C1: an IPv6 Location resolves at the session boundary"
      s!"fixture header refused: {repr error}"
    pure false
  | .ok locationHeaders => do
    let received ← IO.mkRef (#[] : Array Request)
    let queue ← IO.mkRef
      (#[Except.ok ({ status := { code := 302 }, headers := locationHeaders } : Response),
         Except.ok ({ status := { code := 200 }, body := utf8 "ok" } : Response)]
        : Array (Except Unit Response))
    let transport : Http.Session.Transport Unit :=
      { send := fun request => do
          received.modify fun requests => requests.push request
          let pending ← queue.get
          match pending.toList with
          | [] => pure (Except.error ())
          | outcome :: rest => do
            queue.set rest.toArray
            pure outcome }
    let session : Http.Session.Session Unit :=
      { config := { classify := fun _ => .permanent, policy := { maxAttempts := 1 } }
        transport, redirectLimits := { maxRedirects := 5 } }
    let initial : Request :=
      { method := .get
        url := { scheme := "https", host := "origin.example", path := "/start" } }
    let result ← Http.Session.Session.run session initial
    let finalStatus :=
      match result with
      | .ok response => some response.status.code
      | .error _ => none
    let final ← checkEq "C1: the IPv6 Location redirect returns the final response"
      (some 200) finalStatus
    let requests ← received.get
    let count ← checkEq "C1: following the Location sends exactly two requests"
      2 requests.size
    let destination ←
      match requests[1]? with
      | none => do
        reportFailure "C1: the resolved destination carries the IPv6 authority and target"
          s!"the transport received {requests.size} request(s)"
        pure false
      | some request => do
        let host ← checkEq "C1: the resolved destination stores the address unbracketed"
          "2001:db8::1" request.url.host
        let port ← checkEq "C1: the resolved destination carries the port's numeric value"
          (some 80) request.url.port
        let path ← checkEq "C1: the resolved destination keeps a literal :// in the path"
          "/next://x" request.url.path
        let query ← checkEq "C1: the resolved destination keeps the raw query"
          (Query.raw "q=1") request.url.query
        let rendered ← checkEq "C1: the resolved destination re-renders canonically"
          "https://[2001:db8::1]:80/next://x?q=1" (Url.render request.url)
        pure (host && port && path && query && rendered)
    let head ←
      match requests[1]? with
      | none => pure false
      | some request =>
        match renderRequestHead request with
        | .ok bytes =>
          checkEqBytes
            "C1: the resolved request renders a bracketed Host and an origin-form target"
            (utf8 "GET /next://x?q=1 HTTP/1.1\r\nHost: [2001:db8::1]:80\r\nConnection: close\r\n\r\n")
            bytes
        | .error error => do
          reportFailure
            "C1: the resolved request renders a bracketed Host and an origin-form target"
            s!"expected a rendered head, got {repr error}"
          pure false
    pure (final && count && destination && head)

/-! ## C5: response-head parsing -/

def checkParsedHead (label : String) (limits : Limits) (input : ByteArray)
    (expected : Except HeaderError ResponseHead) (expectedRest : ByteArray) : IO Bool :=
  match expected with
  | .error error => do
    reportFailure label s!"expected-head fixture refused a header: {repr error}"
    pure false
  | .ok expectedHead =>
    match parseResponseHead limits input with
    | .error error => do
      reportFailure label s!"expected a parsed head, got {repr error}"
      pure false
    | .ok (head, rest) => do
      let a ← checkEq s!"{label}: head" expectedHead head
      let b ← checkEqBytes s!"{label}: bytes after CRLFCRLF" expectedRest rest
      pure (a && b)

def checkHeadAccepted (label : String) (limits : Limits) (input : ByteArray) : IO Bool :=
  match parseResponseHead limits input with
  | .ok _ => do
    IO.println s!"PASS {label}"
    pure true
  | .error error => do
    reportFailure label s!"expected the head to parse, got {repr error}"
    pure false

def checkHeadRefused (label : String) (limits : Limits) (input : ByteArray)
    (expected : WireError) : IO Bool :=
  match parseResponseHead limits input with
  | .error actual => checkEq label expected actual
  | .ok _ => do
    reportFailure label s!"expected the refusal {repr expected}, but the head was accepted"
    pure false

def malformedFieldLine? : WireError → Bool
  | .malformedFieldLine _ => true
  | _ => false

def malformedStatusLine? : WireError → Bool
  | .malformedStatusLine _ => true
  | _ => false

def checkHeadRefusedWhere (label : String) (input : ByteArray)
    (predicate : WireError → Bool) (description : String) : IO Bool :=
  match parseResponseHead defaultLimits input with
  | .error actual =>
    if predicate actual then do
      IO.println s!"PASS {label}"
      pure true
    else do
      reportFailure label s!"expected {description}, got {repr actual}"
      pure false
  | .ok _ => do
    reportFailure label s!"expected {description}, but the head was accepted"
    pure false

/-- Exact octets for a non-empty reason phrase that exercises every permitted character class:
the VCHARs `O` and `K`, an HTAB, a SP, and the raw obs-text octet `0x80`. The last octet is not
valid UTF-8, so the fixture is built byte-level rather than through a Unicode string. -/
def reasonPhraseWithObsText : ByteArray :=
  ByteArray.mk #[0x4F, 0x4B, 0x09, 0x20, 0x80]

/-- A `HTTP/1.1 200` status line whose reason phrase is supplied as exact bytes, followed by its
CRLF and the head's terminating empty line. -/
def statusHeadWithReason (reason : ByteArray) : ByteArray :=
  utf8 "HTTP/1.1 200 " ++ reason ++ utf8 "\r\n\r\n"

/-- The raw obs-text octet `0x80`. On its own it is not valid UTF-8, so a fixture that carries it
is built byte-level, and a field value that holds it must be a byte carrier rather than text. -/
def rawOctet0x80 : ByteArray := ByteArray.mk #[0x80]

/-- The same octet as the one-character-per-octet carrier: code point `0x80` denotes octet
`0x80`, which is not the two-octet UTF-8 spelling of U+0080 (`C2 80`). -/
def rawChar0x80 : String := String.singleton (Char.ofNat 0x80)

/-- The first header a parsed head carries for `name`, matched case-insensitively. -/
def parsedHeader? (head : ResponseHead) (name : String) : Option Header :=
  head.headers.find? fun header => header.nameEq name

/-- The value a parsed head carries for `name`, if it carries the field. -/
def parsedValue? (head : ResponseHead) (name : String) : Option String :=
  (parsedHeader? head name).map fun header => header.value

/-- The exact request head the raw-octet field must render: the synthesized `Host`, the caller
field after it, and exactly one `Connection: close`. The field value is the single raw `0x80`
octet, not its UTF-8 spelling. -/
def opaqueRequestUrl : Url := { scheme := "http", host := "example.test", path := "/" }

def expectedOpaqueRequest : ByteArray :=
  utf8 "GET / HTTP/1.1\r\nHost: example.test\r\nX-Opaque: " ++ rawOctet0x80
    ++ utf8 "\r\nConnection: close\r\n\r\n"

def expectedAsciiFieldRequest : ByteArray :=
  utf8 "GET / HTTP/1.1\r\nHost: example.test\r\nX-Plain: plain\r\nConnection: close\r\n\r\n"

/-- Parse a response head whose field value carries the raw `0x80` octet. The value is checked
through `Header.value`, the field is reused in a request, and the refusals for CR, NUL and a bare
LF are paired with the ASCII field accepted in the same head. -/
def checkRawFieldParsing : IO Bool := do
  let rawHead :=
    utf8 "HTTP/1.1 200 OK\r\nX-Opaque: " ++ rawOctet0x80
      ++ utf8 "\r\nX-Plain: plain\r\n\r\n"
  let parsed ← (match parseResponseHead defaultLimits rawHead with
    | .ok (head, rest) => do
      let value ← checkEq
        "C5: a response field carrying raw octet 0x80 parses into the byte-identical value"
        (some rawChar0x80) (parsedValue? head "X-Opaque")
      let plain ← checkEq
        "C5: an ASCII field in the same raw-octet head parses to its text"
        (some "plain") (parsedValue? head "X-Plain")
      let status ← checkEq "C5: the raw-octet head keeps its status" 200 head.status.code
      let remainder ← checkEqBytes "C5: the raw-octet head ends at its terminating CRLFCRLF"
        ByteArray.empty rest
      pure (value && plain && status && remainder)
    | .error error => do
      reportFailure
        "C5: a response field carrying raw octet 0x80 parses into the byte-identical value"
        s!"expected a parsed head, got {repr error}"
      pure false)
  -- The ASCII field parses in this same run, so the raw-octet refusal is not a dead reader.
  let asciiParsed ← (match parseResponseHead defaultLimits
      (utf8 "HTTP/1.1 200 OK\r\nX-Plain: plain\r\n\r\n") with
    | .ok (head, _) =>
      checkEq "C5: an ASCII field parses to its text in the raw-octet check's run"
        (some "plain") (parsedValue? head "X-Plain")
    | .error error => do
      reportFailure "C5: an ASCII field parses to its text in the raw-octet check's run"
        s!"expected a parsed head, got {repr error}"
      pure false)
  let cr ← checkHeadRefusedWhere
    "C5: a raw CR inside a field value is a malformed field line"
    (utf8 "HTTP/1.1 200 OK\r\nX-Opaque: a\rb\r\n\r\n") malformedFieldLine?
    "a malformed-field-line error"
  let nul ← checkHeadRefusedWhere
    "C5: a raw NUL inside a field value is a malformed field line"
    (utf8 "HTTP/1.1 200 OK\r\nX-Opaque: a" ++ ByteArray.mk #[0] ++ utf8 "b\r\n\r\n")
    malformedFieldLine? "a malformed-field-line error"
  let bareLf ← checkHeadRefused
    "C5: a raw LF inside a field value is bareLf, not a field line"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX-Opaque: a\nb\r\n\r\n") .bareLf
  pure (parsed && asciiParsed && cr && nul && bareLf)

/-- Reuse a parsed raw-octet field in a request and render it, then construct the same value
through `Header.of?`. Both must write exactly one raw `0x80` octet; the ASCII field is the
same-run valid-text control. -/
def checkRawFieldRendering : IO Bool := do
  let rawHead := utf8 "HTTP/1.1 200 OK\r\nX-Opaque: " ++ rawOctet0x80 ++ utf8 "\r\n\r\n"
  let fromParse ← (match parseResponseHead defaultLimits rawHead with
    | .ok (head, _) =>
      match parsedHeader? head "X-Opaque" with
      | some header =>
        checkRendered
          "C5: a parsed raw-octet field is reused in a request and rendered as the same octet"
          (.ok { method := .get, url := opaqueRequestUrl, headers := #[header] })
          expectedOpaqueRequest
      | none => do
        reportFailure
          "C5: a parsed raw-octet field is reused in a request and rendered as the same octet"
          "the parsed head carries no X-Opaque field"
        pure false
    | .error error => do
      reportFailure
        "C5: a parsed raw-octet field is reused in a request and rendered as the same octet"
        s!"expected a parsed head, got {repr error}"
      pure false)
  let constructed ← (match Header.of? "X-Opaque" rawChar0x80 with
    | .error error => do
      reportFailure "C5: Header.of? accepts the raw 0x80 field value" s!"got {repr error}"
      pure false
    | .ok header =>
      match renderRequestHead { method := .get, url := opaqueRequestUrl, headers := #[header] } with
      | .error error => do
        reportFailure "C5: Header.of? with value U+0080 renders exactly one raw 0x80 octet"
          s!"expected a rendered head, got {repr error}"
        pure false
      | .ok bytes => do
        let exact ← checkEqBytes
          "C5: Header.of? with value U+0080 renders exactly one raw 0x80 octet"
          expectedOpaqueRequest bytes
        let rawOnly ← checkTrue
          "C5: the rendered field value is exactly one raw 0x80 octet, not the UTF-8 C2 80 pair"
          (countByte bytes 0x80 == 1 && countByte bytes 0xC2 == 0)
        pure (exact && rawOnly))
  let ascii ← (match Header.of? "X-Plain" "plain" with
    | .error error => do
      reportFailure "C5: an ASCII field renders its text unchanged in the same run"
        s!"fixture refused: {repr error}"
      pure false
    | .ok header =>
      checkRendered "C5: an ASCII field renders its text unchanged in the same run"
        (.ok { method := .get, url := opaqueRequestUrl, headers := #[header] })
        expectedAsciiFieldRequest)
  pure (fromParse && constructed && ascii)

/-! ## HC1: proof-valid headers compose without `Except` -/

/-- Two headers whose literal name/value pairs are known valid, collected directly as a header
array. No `Except` appears in this builder. -/
def traceHeaders : Array Header :=
  #[Header.ofValid "X-Trace" "kept" (by decide),
    Header.ofValid "X-Mode" "raw" (by decide)]

def traceRequestUrl : Url :=
  { scheme := "http", host := "api.example", port := some 8080
    path := "/v1/things", query := Query.raw "page=2" }

def expectedTraceRequest : ByteArray :=
  utf8 "GET /v1/things?page=2 HTTP/1.1\r\nHost: api.example:8080\r\nX-Trace: kept\r\nX-Mode: raw\r\nConnection: close\r\n\r\n"

/-- The downstream builder's array pairs each field name with its exact value, and a request
rendered from it writes those pairs in order. -/
def checkValidHeaderComposition : IO Bool := do
  let pairs ← checkEq
    "HC1: proof-valid headers pair each field name with its exact value"
    #[("X-Trace", "kept"), ("X-Mode", "raw")]
    (traceHeaders.map fun header => (header.name, header.value))
  let rendered ←
    match renderRequestHead
        { method := .get, url := traceRequestUrl, headers := traceHeaders } with
    | .ok bytes =>
      checkEqBytes
        "HC1: a request rendered from the proof-built array writes each exact name and value"
        expectedTraceRequest bytes
    | .error error => do
      reportFailure
        "HC1: a request rendered from the proof-built array writes each exact name and value"
        s!"expected a rendered head, got {repr error}"
      pure false
  pure (pairs && rendered)

/-! ## HC2: UTF-8 text field values carry their bytes one for one -/

/-- A text as the one-character-per-octet carrier: each UTF-8 byte becomes the character of the
same code point, so a fixture spells exactly the octets the wire carries. -/
def carrierOf (text : String) : String :=
  String.ofList (text.toUTF8.toList.map fun b => Char.ofNat b.toNat)

def expectedCaféRequest : ByteArray :=
  utf8 "GET / HTTP/1.1\r\nHost: example.test\r\nX-Text: " ++ utf8 "café"
    ++ utf8 "\r\nConnection: close\r\n\r\n"

/-- `Header.ofText?` stores `café` as the five carrier code points of its UTF-8 bytes, decodes
back to the same text, and renders those bytes onto the wire. -/
def checkTextHeaderEncoding : IO Bool := do
  match Header.ofText? "X-Text" "café" with
  | .error error => do
    reportFailure "HC2: Header.ofText? encodes UTF-8 text into its carrier"
      s!"expected a built header, got {repr error}"
    pure false
  | .ok header => do
    let carrier ← checkEq
      "HC2: Header.ofText? stores the UTF-8 octets 63 61 66 C3 A9 as carrier code points"
      [0x63, 0x61, 0x66, 0xC3, 0xA9] (header.value.toList.map Char.toNat)
    let decoded ← checkEq
      "HC2: Header.textValue? decodes the carrier back to the original text"
      (some "café") (Header.textValue? header)
    let rendered ←
      match renderRequestHead
          { method := .get, url := opaqueRequestUrl, headers := #[header] } with
      | .ok bytes =>
        checkEqBytes
          "HC2: the rendered field value is exactly the input text's UTF-8 bytes"
          expectedCaféRequest bytes
      | .error error => do
        reportFailure "HC2: the rendered field value is exactly the input text's UTF-8 bytes"
          s!"expected a rendered head, got {repr error}"
        pure false
    pure (carrier && decoded && rendered)

/-! ## HC3: a text header still refuses an invalid field name -/

/-- A non-token name is refused with the exact typed error, while a token name with the same
value is accepted in the same run. -/
def checkTextHeaderNameRefusal : IO Bool := do
  let refused ← match Header.ofText? "X Test" "value" with
    | .error error =>
      checkEq "HC3: Header.ofText? refuses a non-token name as .nonTokenName"
        (.nonTokenName "X Test") error
    | .ok header => do
      reportFailure "HC3: Header.ofText? refuses a non-token name as .nonTokenName"
        s!"expected .nonTokenName, but it built {repr header.name} / {repr header.value}"
      pure false
  let accepted ← match Header.ofText? "X-Test" "value" with
    | .error error => do
      reportFailure "HC3: a token name and the same value are accepted in the same run"
        s!"expected an accepted header, got {repr error}"
      pure false
    | .ok header =>
      checkEq "HC3: the accepted text header keeps the name and value it was given"
        ("X-Test", "value") (header.name, header.value)
  pure (refused && accepted)

/-! ## HC4: a text header still refuses a prohibited field-value octet -/

/-- CR/LF in a text value is refused with the exact typed error, while a safe value of the same
name is accepted in the same run. -/
def checkTextHeaderValueRefusal : IO Bool := do
  let refused ← match Header.ofText? "X-Test" "a\r\nInjected: 1" with
    | .error error =>
      checkEq "HC4: Header.ofText? refuses CR/LF in a text value as .controlInValue"
        (.controlInValue "X-Test") error
    | .ok header => do
      reportFailure "HC4: Header.ofText? refuses CR/LF in a text value as .controlInValue"
        s!"expected .controlInValue, but it built {repr header.name} / {repr header.value}"
      pure false
  let accepted ← match Header.ofText? "X-Test" "safe value" with
    | .error error => do
      reportFailure "HC4: a safe value of the same name is accepted in the same run"
        s!"expected an accepted header, got {repr error}"
      pure false
    | .ok header =>
      checkEq "HC4: the accepted text header keeps the safe name and value"
        ("X-Test", "safe value") (header.name, header.value)
  pure (refused && accepted)

/-! ## HC5: text decoding refuses a carrier that is not UTF-8 -/

/-- A raw `0x80` carrier is valid as a field value but has no UTF-8 decoding, while a carrier
holding `café`'s bytes decodes to the text. -/
def checkTextValueDecoding : IO Bool := do
  let rawOpaque ← match Header.of? "X-Opaque" rawChar0x80 with
    | .error error => do
      reportFailure "HC5: a raw 0x80 carrier header is built"
        s!"expected a built header, got {repr error}"
      pure false
    | .ok header =>
      checkEq
        "HC5: Header.textValue? is none for a raw 0x80 carrier that is not UTF-8 text"
        (none : Option String) (Header.textValue? header)
  let utf8Control ← match Header.of? "X-Text" (carrierOf "café") with
    | .error error => do
      reportFailure "HC5: a carrier holding café's UTF-8 bytes is built"
        s!"expected a built header, got {repr error}"
      pure false
    | .ok header =>
      checkEq
        "HC5: Header.textValue? decodes a carrier holding valid UTF-8 bytes to the text"
        (some "café") (Header.textValue? header)
  pure (rawOpaque && utf8Control)

def checkHeadParsing : IO Bool := do
  -- The valid-head control exercises the same status/field grammar as the malformed cases.
  let valid ← checkParsedHead
    "C5: a valid head parses to its exact version, status, fields and remainder"
    defaultLimits
    (utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nX-Test: a\tb\r\n\r\nbody")
    (do
      let headers ← headersOf? #[("Content-Length", "3"), ("X-Test", "a\tb")]
      pure { version := { major := 1, minor := some 1 }, status := { code := 200 },
             headers := headers })
    (utf8 "body")
  let http2 ← checkParsedHead
    "C5: HTTP/2 200 parses textually with its status and field preserved"
    defaultLimits
    (utf8 "HTTP/2 200 OK\r\nA: b\r\n\r\n")
    (do
      let headers ← headersOf? #[("A", "b")]
      pure { version := { major := 2, minor := none }, status := { code := 200 },
             headers := headers })
    ByteArray.empty
  -- RFC 9112 §4: `status-line = HTTP-version SP status-code SP [ reason-phrase ] CRLF`, where
  -- the second SP is mandatory and `reason-phrase = *( HTAB / SP / VCHAR / obs-text )`. The
  -- ordinary, empty and obs-text heads below are this run's affirmative controls for the two
  -- status-line refusals that follow them.
  let ordinaryReason ← checkHeadAccepted
    "C5: a status line with an ordinary reason phrase parses"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\n\r\n")
  let emptyReason ← checkHeadAccepted
    "C5: an empty reason phrase still has its mandatory separator"
    defaultLimits (statusHeadWithReason ByteArray.empty)
  let obsTextReason ← checkHeadAccepted
    "C5: a reason phrase may carry HTAB, SP, VCHAR and raw obs-text"
    defaultLimits (statusHeadWithReason reasonPhraseWithObsText)
  let missingSeparator ← checkHeadRefusedWhere
    "C5: a status code followed by no separator is a malformed status line"
    (utf8 "HTTP/1.1 200\r\n\r\n") malformedStatusLine? "a malformed-status-line error"
  let nulReason ← checkHeadRefusedWhere
    "C5: a NUL byte in the reason phrase is a malformed status line"
    (utf8 ("HTTP/1.1 200 " ++ String.singleton (Char.ofNat 0) ++ "OK\r\n\r\n"))
    malformedStatusLine? "a malformed-status-line error"
  let badVersion ← checkHeadRefused
    "C5: an invalid version token is a typed refusal"
    defaultLimits (utf8 "HTTP/1.x 200 OK\r\n\r\n") (.invalidVersion "HTTP/1.x")
  let badStatus ← checkHeadRefused
    "C5: a non-decimal status code is a typed refusal"
    defaultLimits (utf8 "HTTP/1.1 abc OK\r\n\r\n") (.invalidStatusCode "abc")
  -- A status code is exactly three ASCII digits (RFC 9110 §15.1): a zero-padded `0200` is not
  -- the status 200, so it is refused rather than read as one.
  let paddedStatus ← checkHeadRefused
    "C5: a zero-padded status code is a typed refusal"
    defaultLimits (utf8 "HTTP/1.1 0200 OK\r\n\r\n") (.invalidStatusCode "0200")
  -- A three-digit status code below the 100 floor has valid width but names no status range, so
  -- the refusal is the range error rather than the width error.
  let outOfRange ← checkHeadRefused
    "C5: a three-digit status code below 100 is a typed refusal"
    defaultLimits (utf8 "HTTP/1.1 099 OK\r\n\r\n") (.statusOutOfRange 99)
  let bareLf ← checkHeadRefused
    "C5: a bare LF in the head is a typed refusal"
    defaultLimits (utf8 "HTTP/1.1 200 OK\nContent-Length: 3\r\n\r\n") .bareLf
  let obsFold ← checkHeadRefused
    "C5: an obs-fold continuation line is a typed refusal"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nX: a\r\n folded\r\n\r\n") .obsFold
  let malformed ← checkHeadRefusedWhere
    "C5: a malformed field line is a typed refusal"
    (utf8 "HTTP/1.1 200 OK\r\nBroken\r\n\r\n") malformedFieldLine?
    "a malformed-field-line error"
  let bareCr ← checkHeadRefusedWhere
    "C5: a bare CR in a field value is a typed refusal"
    (utf8 "HTTP/1.1 200 OK\r\nX: v\r\r\n\r\n") malformedFieldLine?
    "a malformed-field-line error"
  let trimmedValue ← checkParsedHead
    "C5: surrounding whitespace in a field value is trimmed to the value"
    defaultLimits
    (utf8 "HTTP/1.1 200 OK\r\nX:  v \r\n\r\n")
    (do
      let headers ← headersOf? #[("X", "v")]
      pure { version := { major := 1, minor := some 1 }, status := { code := 200 },
             headers := headers })
    ByteArray.empty
  let incomplete ← checkHeadRefused
    "C5: an input that ends inside the head is a typed refusal"
    defaultLimits (utf8 "HTTP/1.1 200 OK\r\nContent-Len") .headIncomplete
  -- The byte cap counts octets through the terminating CRLFCRLF, inclusive.
  let capHead := utf8 "HTTP/1.1 200 OK\r\n\r\n"
  let atByteCap ← checkHeadAccepted
    "C5: a head exactly at maxHeadBytes parses"
    { maxHeadBytes := capHead.size } capHead
  let overByteCap ← checkHeadRefused
    "C5: a head one octet over maxHeadBytes is a typed refusal"
    { maxHeadBytes := capHead.size - 1 } capHead (.headTooLarge (capHead.size - 1))
  -- The field cap counts field lines, excluding the status line and the terminator.
  let twoFields := utf8 "HTTP/1.1 200 OK\r\nA: 1\r\nB: 2\r\n\r\n"
  let atFieldCap ← checkHeadAccepted
    "C5: a head exactly at maxHeaderFields parses"
    { maxHeaderFields := 2 } twoFields
  let overFieldCap ← checkHeadRefused
    "C5: a head with one field over maxHeaderFields is a typed refusal"
    { maxHeaderFields := 1 } twoFields (.tooManyHeaderFields 1)
  pure (valid && http2 && ordinaryReason && emptyReason && obsTextReason && missingSeparator
    && nulReason && badVersion && badStatus && paddedStatus && outOfRange && bareLf && obsFold
    && malformed && bareCr && trimmedValue && incomplete && atByteCap && overByteCap
    && atFieldCap && overFieldCap)

/-! ## C6/C9: body framing and decoder outcomes -/

def fixedHead : ByteArray := headWith "Content-Length: 5"
def chunkedHead : ByteArray := headWith "Transfer-Encoding: chunked"
def identityChunkedHead : ByteArray := headWith "Transfer-Encoding: identity, chunked"
def noBody204 : ByteArray := utf8 "HTTP/1.1 204 No Content\r\n\r\n"
def noBody304 : ByteArray := utf8 "HTTP/1.1 304 Not Modified\r\n\r\n"
def head200 : ByteArray := headWith "Content-Length: 5"
def closeDelimitedHead : ByteArray := utf8 "HTTP/1.1 200 OK\r\n\r\n"

def outcomeTag : DecodeOutcome → String
  | .needMore _ => "needMore"
  | .data bytes _ => s!"data ({bytes.size} bytes)"
  | .terminal _ => "terminal"
  | .error _ => "error"

def checkOutcomeError (label : String) (outcome : DecodeOutcome)
    (expected : WireError) : IO Bool :=
  match outcome with
  | .error actual => checkEq label expected actual
  | other => do
    reportFailure label s!"expected the typed error {repr expected}, got {outcomeTag other}"
    pure false

def nonData (label : String) (outcome : DecodeOutcome) : IO Bool := do
  reportFailure label s!"expected a data outcome, got {outcomeTag outcome}"
  pure false

def nonNeedMore (label : String) (outcome : DecodeOutcome) : IO Bool := do
  reportFailure label s!"expected a needMore outcome, got {outcomeTag outcome}"
  pure false

def nonTerminal (label : String) (outcome : DecodeOutcome) : IO Bool := do
  reportFailure label s!"expected a terminal outcome, got {outcomeTag outcome}"
  pure false

def checkTrailers (label : String) (expectedPairs : Array (String × String))
    (actual : Array Header) : IO Bool :=
  match headersOf? expectedPairs with
  | .error error => do
    reportFailure label s!"trailer fixture refused a header: {repr error}"
    pure false
  | .ok expected => checkEq label expected actual

def checkFixedBody : IO Bool :=
  match Decoder.step defaultLimits DecoderState.initial (fixedHead ++ utf8 "hello") with
  | .data bytes next => do
    let a ← checkEqBytes "C6: a Content-Length body emits exactly its declared bytes" (utf8 "hello") bytes
    let b ← checkEq "C6: the completed head is delivered on the data successor" (some 200) (headStatus? next)
    let c ← (match Decoder.endOfInput next with
      | .terminal trailers =>
        checkTrue "C6: a complete Content-Length body terminates with no trailers" trailers.isEmpty
      | other => nonTerminal "C6: Content-Length completion at end of input" other)
    pure (a && b && c)
  | other => nonData "C6: a Content-Length body of 5 bytes with all 5 present" other

def checkChunkedBody : IO Bool :=
  match Decoder.step defaultLimits DecoderState.initial
      (chunkedHead ++ utf8 "5\r\nhello\r\n3\r\nabc\r\n0\r\nX-Trailer: yes\r\n\r\n") with
  | .data bytes next => do
    let a ← checkEqBytes "C6: chunked decoding emits the concatenated chunk data" (utf8 "helloabc") bytes
    let b ← checkEq "C6: the completed head is delivered on the chunked data successor" (some 200) (headStatus? next)
    let c ← (match Decoder.endOfInput next with
      | .terminal trailers =>
        checkTrailers "C6: the parsed trailer fields are reported at completion"
          #[("X-Trailer", "yes")] trailers
      | other => nonTerminal "C6: chunked completion at end of input" other)
    pure (a && b && c)
  | other => nonData "C6: a chunked body with trailers" other

/-- A chunked body whose trailer value is the raw `0x80` octet: the trailer parser must map it
one-to-one to `Header.value`, exactly as a head field does. -/
def checkRawTrailerOctet : IO Bool :=
  match Decoder.step defaultLimits DecoderState.initial
      (chunkedHead ++ utf8 "1\r\nA\r\n0\r\nX-Raw: " ++ rawOctet0x80 ++ utf8 "\r\n\r\n") with
  | .data bytes next => do
    let a ← checkEqBytes "C6: the chunked body before a raw-octet trailer emits its data"
      (utf8 "A") bytes
    let b ← (match Decoder.endOfInput next with
      | .terminal trailers => do
        let count ← checkEq "C6: the raw-octet trailer yields exactly one trailer field" 1
          trailers.size
        let value ← checkEq
          "C6: a chunk trailer carrying raw octet 0x80 maps one-to-one to Header.value"
          (some rawChar0x80)
          ((trailers.find? fun header => header.nameEq "X-Raw").map fun header => header.value)
        pure (count && value)
      | other => nonTerminal "C6: raw-octet trailer completion" other)
    pure (a && b)
  | .error error => do
    reportFailure "C6: a chunked body with a raw-octet trailer"
      s!"expected the body data and a parsed trailer, got {repr error}"
    pure false
  | other => nonData "C6: a chunked body with a raw-octet trailer" other

def checkIdentityChunked : IO Bool :=
  match Decoder.step defaultLimits DecoderState.initial
      (identityChunkedHead ++ utf8 "5\r\nhello\r\n0\r\n\r\n") with
  | .data bytes next => do
    let a ← checkEqBytes "C6: `identity, chunked` selects chunked framing" (utf8 "hello") bytes
    let b ← (match Decoder.endOfInput next with
      | .terminal trailers =>
        checkTrue "C6: an `identity, chunked` body completes at its terminal chunk" trailers.isEmpty
      | other => nonTerminal "C6: `identity, chunked` completion" other)
    pure (a && b)
  | other => nonData "C6: an `identity, chunked` body" other

def checkNoBody (label : String) (start : DecoderState) (input : ByteArray)
    (expectedStatus : Nat) : IO Bool :=
  match Decoder.step defaultLimits start input with
  | .data bytes next => do
    let a ← checkEqBytes s!"{label}: no body bytes are invented" ByteArray.empty bytes
    let b ← checkEq s!"{label}: the completed head is delivered on the successor" (some expectedStatus) (headStatus? next)
    let c ← (match Decoder.endOfInput next with
      | .terminal trailers => checkTrue s!"{label}: the message terminates with no trailers" trailers.isEmpty
      | other => nonTerminal s!"{label}: completion at end of input" other)
    pure (a && b && c)
  | other => nonData label other

def checkNoBodyFraming : IO Bool := do
  let a ← checkNoBody "C6: status 204 has no body" DecoderState.initial noBody204 204
  let b ← checkNoBody "C6: status 304 has no body" DecoderState.initial noBody304 304
  let c ← checkNoBody "C6: a HEAD response has no body despite Content-Length"
    (DecoderState.initialFor .head) head200 200
  pure (a && b && c)

def checkFramingBeforeNoBody : IO Bool := do
  let a ← checkOutcomeError
    "C6: status 204 with Content-Length and Transfer-Encoding is refused before no-body selection"
    (Decoder.step defaultLimits DecoderState.initial
      (utf8 "HTTP/1.1 204 No Content\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n"))
    .conflictingFraming
  let b ← checkOutcomeError
    "C6: status 204 with duplicate Content-Length is refused before no-body selection"
    (Decoder.step defaultLimits DecoderState.initial
      (utf8 "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n"))
    .duplicateContentLength
  let c ← checkOutcomeError
    "C6: bytes after a 204 head are refused as trailing, not exposed as a remainder"
    (Decoder.step defaultLimits DecoderState.initial (noBody204 ++ utf8 "x"))
    (.trailingBytes (utf8 "x").size)
  pure (a && b && c)

def checkFramingRefusals : IO Bool := do
  let duplicate ← checkOutcomeError
    "C6: duplicate Content-Length is a typed refusal"
    (Decoder.step defaultLimits DecoderState.initial (headWith "Content-Length: 3\r\nContent-Length: 3" ++ utf8 "abc"))
    .duplicateContentLength
  let conflicting ← checkOutcomeError
    "C6: Content-Length together with Transfer-Encoding is a typed refusal"
    (Decoder.step defaultLimits DecoderState.initial (headWith "Content-Length: 3\r\nTransfer-Encoding: chunked" ++ utf8 "abc"))
    .conflictingFraming
  let invalidLength ← checkOutcomeError
    "C6: a non-decimal Content-Length is a typed refusal"
    (Decoder.step defaultLimits DecoderState.initial (headWith "Content-Length: 3x"))
    (.invalidContentLength "3x")
  let unsupported ← checkOutcomeError
    "C6: an unsupported transfer coding is a typed refusal"
    (Decoder.step defaultLimits DecoderState.initial (headWith "Transfer-Encoding: gzip"))
    (.unsupportedTransferCoding #["gzip"])
  let repeated ← checkOutcomeError
    "C6: a repeated chunked coding is a typed refusal"
    (Decoder.step defaultLimits DecoderState.initial (headWith "Transfer-Encoding: chunked, chunked"))
    (.unsupportedTransferCoding #["chunked", "chunked"])
  let misordered ← checkOutcomeError
    "C6: the reversed order `chunked, identity` is a typed refusal"
    (Decoder.step defaultLimits DecoderState.initial (headWith "Transfer-Encoding: chunked, identity"))
    (.unsupportedTransferCoding #["chunked", "identity"])
  pure (duplicate && conflicting && invalidLength && unsupported && repeated && misordered)

/-- The marker that names the interim response. It appears in the 103 field, so it must not
survive into the delivered final head, the body, or the trailers. -/
def interimProbeMarker : ByteArray := utf8 "INTERIM-PROBE"

/-- An interim `103 Early Hints` head whose field carries `INTERIM-PROBE`, immediately followed
by the final `200` head and its three-byte body. -/
def informationalThenFinal : ByteArray :=
  utf8 "HTTP/1.1 103 Early Hints\r\nINTERIM-PROBE: 1\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nxyz"

/-- A normal `200` response whose entire body is the marker: the positive control for the
detector the absence assertion uses. -/
def normalProbeResponse : ByteArray :=
  utf8 "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\nINTERIM-PROBE"

def checkFramingEq (label : String) (status : Status) (headers : Array Header)
    (expected : BodyFraming) : IO Bool :=
  match framingFor .get status headers with
  | .ok framing => checkEq label expected framing
  | .error error => do
    reportFailure label s!"expected the framing {repr expected}, got {repr error}"
    pure false

/-- Require `framingFor` to refuse with `expected`, so the 101 refusal is distinguished from any
other framing error rather than merely from success. -/
def checkFramingError (label : String) (status : Status)
    (headers : Array Header) (expected : WireError) : IO Bool :=
  match framingFor .get status headers with
  | .error actual => checkEq label expected actual
  | .ok framing => do
    reportFailure label s!"expected the framing error {repr expected}, got {repr framing}"
    pure false

def checkInformationalFraming : IO Bool := do
  let hundred ← checkFramingEq "C6: status 100 selects no-body framing, never untilClose"
    { code := 100 } #[] .noBody
  let hundredThree ← checkFramingEq "C6: status 103 selects no-body framing, never untilClose"
    { code := 103 } #[] .noBody
  let hundredNinetyNine ← checkFramingEq "C6: status 199 selects no-body framing, never untilClose"
    { code := 199 } #[] .noBody
  let ordinary ← checkFramingEq "C6: an ordinary unframed 200 remains the untilClose control"
    { code := 200 } #[] .untilClose
  let switching ← checkFramingError
    "C6: status 101 is refused with exactly unsupportedProtocolSwitch, not any other framing error"
    { code := 101 } #[] .unsupportedProtocolSwitch
  pure (hundred && hundredThree && hundredNinetyNine && ordinary && switching)

def checkProtocolSwitchRefusal : IO Bool := do
  let outcome := Decoder.step defaultLimits DecoderState.initial
    (utf8 "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\nignored")
  let refused ← checkOutcomeError
    "C6: a 101 response is exactly unsupportedProtocolSwitch, not a delivered head and close-delimited body"
    outcome .unsupportedProtocolSwitch
  let noBody ← checkTrue
    "C6: the 101 refusal emits no body bytes"
    outcome.emittedBody.isEmpty
  let noSuccessor ← checkTrue
    "C6: the 101 refusal delivers no head, so it carries no successor state"
    outcome.nextState?.isNone
  -- The ordinary 200 decode in the same run is the affirmative control: the reader is not dead.
  let control ← (match Decoder.step defaultLimits DecoderState.initial
      (utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc") with
    | .data bytes next => do
      let a ← checkEqBytes "C6: an ordinary 200 response decodes in the 101 refusal's run"
        (utf8 "abc") bytes
      let b ← checkEq
        "C6: the ordinary 200 head is delivered, so the 101 refusal is not a dead reader"
        (some 200) (headStatus? next)
      pure (a && b)
    | other => nonData "C6: an ordinary 200 response in the 101 refusal's run" other)
  pure (refused && noBody && noSuccessor && control)

def checkCloseDelimited : IO Bool := do
  let a ← (match Decoder.step defaultLimits DecoderState.initial closeDelimitedHead with
    | .needMore next => do
      let x ← checkEq "C6: a close-delimited response exposes its completed head on the needMore successor"
        (some 200) (headStatus? next)
      let y ← (match Decoder.endOfInput next with
        | .terminal trailers =>
          checkTrue "C6: a close-delimited body with no bytes completes at end of input" trailers.isEmpty
        | other => nonTerminal "C6: close-delimited empty body completion" other)
      pure (x && y)
    | other => nonNeedMore "C6: a close-delimited response head alone" other)
  let b ← (match Decoder.step defaultLimits DecoderState.initial (closeDelimitedHead ++ utf8 "body") with
    | .data bytes next => do
      let x ← checkEqBytes "C6: a close-delimited body emits its bytes before termination" (utf8 "body") bytes
      let y ← (match Decoder.endOfInput next with
        | .terminal trailers =>
          checkTrue "C6: a close-delimited body completes only at end of input" trailers.isEmpty
        | other => nonTerminal "C6: close-delimited body completion" other)
      pure (x && y)
    | other => nonData "C6: a close-delimited body" other)
  pure (a && b)

def checkIncompleteBodies : IO Bool := do
  let a ← (match Decoder.step defaultLimits DecoderState.initial (fixedHead ++ utf8 "hi") with
    | .data bytes next => do
      let x ← checkEqBytes "C6: a short Content-Length body first emits the bytes it has" (utf8 "hi") bytes
      let y ← checkOutcomeError
        "C6: end of input before the declared length is a typed bodyTooShort"
        (Decoder.endOfInput next) (.bodyTooShort (5 - (utf8 "hi").size))
      pure (x && y)
    | other => nonData "C6: a short Content-Length body" other)
  let b ← (match Decoder.step defaultLimits DecoderState.initial (chunkedHead ++ utf8 "5\r\nhello") with
    | .data bytes next => do
      let x ← checkEqBytes "C6: an unfinished chunk emits its available data" (utf8 "hello") bytes
      let y ← checkOutcomeError
        "C6: end of input inside a chunked body is a typed chunkIncomplete"
        (Decoder.endOfInput next) .chunkIncomplete
      pure (x && y)
    | other => nonData "C6: an unfinished chunked body" other)
  pure (a && b)

def checkTrailingBytes : IO Bool := do
  let sameBatch ← checkOutcomeError
    "C6: bytes beyond a completed Content-Length in the same input are trailingBytes"
    (Decoder.step defaultLimits DecoderState.initial (fixedHead ++ utf8 "hello!"))
    (.trailingBytes (utf8 "!").size)
  let laterBatch ← (match Decoder.step defaultLimits DecoderState.initial (fixedHead ++ utf8 "hello") with
    | .data _ next => checkOutcomeError
        "C6: bytes fed after a completed Content-Length are trailingBytes, not a pipelined remainder"
        (Decoder.step defaultLimits next (utf8 "!")) (.trailingBytes (utf8 "!").size)
    | other => nonData "C6: a completed Content-Length body" other)
  let chunkedTrailing ← checkOutcomeError
    "C6: bytes beyond the terminal chunk are trailingBytes"
    (Decoder.step defaultLimits DecoderState.initial
      (chunkedHead ++ utf8 "5\r\nhello\r\n0\r\n\r\nextra"))
    (.trailingBytes (utf8 "extra").size)
  pure (sameBatch && laterBatch && chunkedTrailing)

def checkDecoderOutcomes : IO Bool := do
  let start : DecoderState := DecoderState.initial
  let initial ← checkEq "C9: the initial decoder state carries no parsed head"
    (none : Option ResponseHead) start.head?
  let partialHead := utf8 "HTTP/1.1 200 OK\r\nContent-Len"
  let a ← (match Decoder.step defaultLimits start partialHead with
    | .needMore next => do
      let x ← checkEqBytes "C9: incomplete input retains exactly the unfinished head prefix"
        partialHead next.retainedHead
      let y ← checkEq "C9: an incomplete head exposes no head on the continuation state"
        (none : Option ResponseHead) next.head?
      let z ← checkEq "C9: an incomplete head stays in the head phase" DecoderPhase.head next.phase
      let w ← checkEqBytes "C9: incomplete input emits no body bytes"
        ByteArray.empty (Decoder.step defaultLimits start partialHead).emittedBody
      let v ← checkTrue "C9: a needMore outcome carries a successor state"
        (Decoder.step defaultLimits start partialHead).nextState?.isSome
      pure (x && y && z && w && v)
    | other => nonNeedMore "C9: an incomplete response head" other)
  let b ← (match Decoder.step defaultLimits start (fixedHead ++ utf8 "ab") with
    | .data first next1 => do
      let x ← checkEqBytes "C9: a body prefix emits only the bytes it received" (utf8 "ab") first
      let y ← checkTrue "C9: the first completed head is delivered on the successor of a data outcome"
        next1.head?.isSome
      let z ← (match Decoder.step defaultLimits next1 (utf8 "c") with
        | .data second next2 => do
          let p ← checkEqBytes "C9: a body continuation emits only the bytes it received" (utf8 "c") second
          let r ← checkEq "C9: the retained head is the one already delivered" next1.head? next2.head?
          pure (p && r)
        | other => nonData "C9: the second body transition" other)
      pure (x && y && z)
    | other => nonData "C9: the first body transition" other)
  let c ← checkTrue "C9: a terminal outcome has no successor state"
    (Decoder.step defaultLimits DecoderState.terminal ByteArray.empty).nextState?.isNone
  let d ← checkTrue "C9: an error outcome has no successor state"
    (Decoder.step defaultLimits DecoderState.initial
      (headWith "Content-Length: 3\r\nContent-Length: 3")).nextState?.isNone
  pure (initial && a && b && c && d)

/-! ## C10/C11: kernel-checked invariant witnesses -/

def checkHeadBoundWitness : IO Bool := do
  let atCap := utf8 "HTTP/1.1"
  let overCap := atCap ++ utf8 "x"
  let limits : Limits := { maxHeadBytes := atCap.size }
  let a ← checkTrue "C10 witness: the premise 0 ≤ maxHeadBytes holds"
    (decide (0 ≤ limits.maxHeadBytes))
  let b ← checkEq "C10 witness: the configured cap is the unfinished prefix's size"
    atCap.size limits.maxHeadBytes
  let c ← checkOutcomeError
    "C10 witness: an unterminated head one byte over the cap is a typed head-size error"
    (Decoder.step limits DecoderState.initial overCap) (.headTooLarge limits.maxHeadBytes)
  let d ← checkTrue "C10 witness: the over-cap error has no successor state"
    (Decoder.step limits DecoderState.initial overCap).nextState?.isNone
  let e ← (match Decoder.step limits DecoderState.initial atCap with
    | .needMore next => do
      let x ← checkEqBytes "C10 witness: an unfinished head exactly at the cap is retained" atCap next.retainedHead
      let y ← checkTrue "C10 witness: the retained prefix stays within the cap"
        (next.retainedHead.size ≤ limits.maxHeadBytes)
      pure (x && y)
    | other => nonNeedMore "C10 witness: an unfinished head exactly at the cap" other)
  pure (a && b && c && d && e)

def checkTerminalWitness : IO Bool := do
  let state := DecoderState.terminal
  let a ← checkTrue "C11 witness: the witness state's phase is terminal" (state.phase == .terminal)
  let b ← (match Decoder.step defaultLimits state ByteArray.empty with
    | .terminal trailers =>
      checkTrue "C11 witness: empty input on a terminal state repeats the terminal observation"
        trailers.isEmpty
    | other => nonTerminal "C11 witness: empty input on a terminal state" other)
  let c ← checkOutcomeError
    "C11 witness: non-empty later input is a typed trailingBytes error"
    (Decoder.step defaultLimits state (utf8 "xy")) (.trailingBytes (utf8 "xy").size)
  let d ← checkTrue "C11 witness: the trailing-input error emits no body bytes"
    (Decoder.step defaultLimits state (utf8 "xy")).emittedBody.isEmpty
  pure (a && b && c && d)

/-! ## C8: segmentation invariance -/

inductive Conclusion where
  | terminal
  | failure (error : WireError)
  | openState
deriving Repr, BEq

/-- The observable result of one decoder run: the newly delivered head, the body framing selected
for that head, the concatenated body bytes, the trailers, and how the run ended. `head?` records
only the head that a transition from a state without one delivered, and `headFraming?` the framing
selected from that head's method, status and fields — not the phase body consumption reached. -/
structure Trace where
  head? : Option ResponseHead
  headFraming? : Option BodyFraming
  body : ByteArray
  trailers : Array Header
  conclusion : Conclusion
deriving BEq

/-- A readable rendering of a decoder trace for failure messages. -/
def describeTrace (trace : Trace) : String :=
  let head := match trace.head? with
    | some delivered => repr delivered
    | none => "none"
  let framing := match trace.headFraming? with
    | some selected => repr selected
    | none => "none"
  let ending := match trace.conclusion with
    | .terminal => "terminal"
    | .failure error => s!"failure {repr error}"
    | .openState => "openState"
  s!"head {head} / framing {framing} / body {describeBytes trace.body} / trailers {repr trace.trailers} / {ending}"

def checkTraceEq (label : String) (expected actual : Trace) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeTrace expected}, got {describeTrace actual}"
    pure false

def deliveredHead (prior : Option ResponseHead) (next : DecoderState) : Option ResponseHead :=
  match prior with
  | some head => some head
  | none => next.head?

def finishTrace (outcome : DecodeOutcome) (head? : Option ResponseHead)
    (headFraming? : Option BodyFraming) (body : ByteArray) : Trace :=
  match outcome with
  | .terminal trailers => { head? := head?, headFraming? := headFraming?, body := body
                            trailers := trailers, conclusion := .terminal }
  | .error error => { head? := head?, headFraming? := headFraming?, body := body
                      trailers := #[], conclusion := .failure error }
  | .data bytes _ => { head? := head?, headFraming? := headFraming?, body := body ++ bytes
                       trailers := #[], conclusion := .openState }
  | .needMore _ => { head? := head?, headFraming? := headFraming?, body := body
                     trailers := #[], conclusion := .openState }

/-- The framing selected for the head the run has just delivered. The record is made only on the
first transition from a state without a delivered head to one with it, from the start method and
that head's status and fields, so the observation records the head's framing rather than the phase
body consumption reaches. -/
def deliveredFraming (method : Method) (priorHead? : Option ResponseHead)
    (priorFraming? : Option BodyFraming) (next : DecoderState) : Option BodyFraming :=
  match priorFraming? with
  | some selected => some selected
  | none =>
    match priorHead?, next.head? with
    | none, some head =>
      match framingFor method head.status head.headers with
      | .ok selected => some selected
      | .error _ => none
    | _, _ => none

/-- Feed a sequence of byte batches to one decoder, finishing the observation at the peer's end
of input when the message has not already ended. -/
def traceOf (limits : Limits) (start : DecoderState) (chunks : List ByteArray) : Trace :=
  let rec go (state : DecoderState) (head? : Option ResponseHead)
      (headFraming? : Option BodyFraming) (body : ByteArray) :
      List ByteArray → Trace
    | [] => finishTrace (Decoder.endOfInput state) head? headFraming? body
    | chunk :: rest =>
      match Decoder.step limits state chunk with
      | .error error => { head? := head?, headFraming? := headFraming?, body := body
                          trailers := #[], conclusion := .failure error }
      | .terminal trailers => { head? := head?, headFraming? := headFraming?, body := body
                                trailers := trailers, conclusion := .terminal }
      | .needMore next =>
        go next (deliveredHead head? next)
          (deliveredFraming start.method head? headFraming? next) body rest
      | .data bytes next =>
        go next (deliveredHead head? next)
          (deliveredFraming start.method head? headFraming? next) (body ++ bytes) rest
  go start start.head? none ByteArray.empty chunks

def expectedTrace? (version : Version) (status : Status)
    (headerPairs : Array (String × String)) (framing : BodyFraming) (body : ByteArray)
    (trailerPairs : Array (String × String)) : Except HeaderError Trace := do
  let headers ← headersOf? headerPairs
  let trailers ← headersOf? trailerPairs
  pure { head? := some { version := version, status := status, headers := headers }
         headFraming? := some framing
         body := body
         trailers := trailers
         conclusion := .terminal }

def sweep (label : String) (limits : Limits) (start : DecoderState) (input : ByteArray)
    (expected : Trace) : IO Bool := do
  let unsplit := traceOf limits start [input]
  let a ← checkTraceEq s!"{label}: the unsplit input yields the expected head, body, trailers and terminal result"
    expected unsplit
  let mut allMatch := true
  for k in List.range (input.size + 1) do
    let split := traceOf limits start [input.extract 0 k, input.extract k input.size]
    if split != unsplit then do
      allMatch := false
      reportFailure s!"{label}: split at byte {k} diverges from the unsplit input"
        s!"unsplit {describeTrace unsplit} / split {describeTrace split}"
  if allMatch then do
    IO.println s!"PASS {label}: all {input.size + 1} split positions match the unsplit input"
  else do
    IO.println s!"FAIL {label}: at least one split position diverged"
  pure (a && allMatch)

def checkSweep (label : String) (start : DecoderState) (input : ByteArray)
    (expected : Except HeaderError Trace) : IO Bool :=
  match expected with
  | .error error => do
    reportFailure label s!"expected-trace fixture refused a header: {repr error}"
    pure false
  | .ok expectedTrace => sweep label defaultLimits start input expectedTrace

def sweepFixedHead : ByteArray := headWith "Content-Length: 3"
def sweepChunkedHead : ByteArray := headWith "Transfer-Encoding: chunked"
def sweepCloseDelimitedHead : ByteArray := closeDelimitedHead

def sweepNoBody : ByteArray := noBody204

/-- A HEAD response announces its entity length but carries no body; the method, not the
`Content-Length`, decides the framing. -/
def sweepHeadResponse : ByteArray := utf8 "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n"

def expectedSweepFixed : Except HeaderError Trace :=
  expectedTrace? { major := 1, minor := some 1 } { code := 200 }
    #[("Content-Length", "3")] (.fixed 3) (utf8 "abc") #[]

def expectedSweepChunked : Except HeaderError Trace :=
  expectedTrace? { major := 1, minor := some 1 } { code := 200 }
    #[("Transfer-Encoding", "chunked")] .chunked (utf8 "hello") #[("X-Trailer", "yes")]

def expectedSweepNoBody : Except HeaderError Trace :=
  expectedTrace? { major := 1, minor := some 1 } { code := 204 } #[] .noBody ByteArray.empty #[]

def expectedSweepClose : Except HeaderError Trace :=
  expectedTrace? { major := 1, minor := some 1 } { code := 200 } #[] .untilClose (utf8 "body") #[]

def expectedSweepHead : Except HeaderError Trace :=
  expectedTrace? { major := 1, minor := some 1 } { code := 200 }
    #[("Content-Length", "3")] .noBody ByteArray.empty #[]

def traceHeadStatus? (trace : Trace) : Option Nat :=
  match trace.head? with
  | some head => some head.status.code
  | none => none

/-- A header as the bytes a result would expose: its name, the field separator, and its value. -/
def headerBytes (header : Header) : ByteArray :=
  header.name.toUTF8 ++ utf8 ": " ++ header.value.toUTF8

/-- Whether a decoder result carries `needle` anywhere it could leak: the delivered head's
fields, the body bytes, or the trailers. -/
def traceContains (trace : Trace) (needle : ByteArray) : Bool :=
  let inBody := containsBytes trace.body needle
  let inTrailers := trace.trailers.any fun header => containsBytes (headerBytes header) needle
  let inHead :=
    match trace.head? with
    | some head => head.headers.any fun header => containsBytes (headerBytes header) needle
    | none => false
  inBody || inTrailers || inHead

/-- Decode `103` followed immediately by a final `200` with a three-byte body. Only the final
response may be delivered; the interim field must not survive into the head, body, or trailers.
The positive marker control runs in the same invocation. -/
def checkInformationalDecoding : IO Bool := do
  match expectedTrace? { major := 1, minor := some 1 } { code := 200 }
      #[("Content-Length", "3")] (.fixed 3) (utf8 "xyz") #[] with
  | .error error => do
    reportFailure "C6: a 103 head followed by a 200 head delivers only the final 200 response"
      s!"expected-trace fixture refused a header: {repr error}"
    pure false
  | .ok expected => do
    let actual := traceOf defaultLimits DecoderState.initial [informationalThenFinal]
    let delivered ← checkTraceEq
      "C6: a 103 head followed by a 200 head delivers only the final 200 response"
      expected actual
    let status ← checkEq "C6: the delivered head is the final 200, not the interim 103"
      (some 200) (traceHeadStatus? actual)
    let framing ← checkEq "C6: the 103/200 sequence selects fixed 3 framing"
      (some (.fixed 3)) actual.headFraming?
    let body ← checkEqBytes "C6: the 103/200 sequence emits exactly the final body bytes"
      (utf8 "xyz") actual.body
    let control := traceOf defaultLimits DecoderState.initial [normalProbeResponse]
    let found ← checkTrue
      "C7: the marker detector finds INTERIM-PROBE in an ordinary 200 body"
      (containsBytes control.body interimProbeMarker)
    let absent ← checkTrue
      "C6: no interim field, trailer, or body byte leaks into the 103/200 result"
      (!traceContains actual interimProbeMarker)
    pure (delivered && status && framing && body && found && absent)

def expectedSweepInformational : Except HeaderError Trace :=
  expectedTrace? { major := 1, minor := some 1 } { code := 200 }
    #[("Content-Length", "3")] (.fixed 3) (utf8 "xyz") #[]

def checkInformationalSegmentation : IO Bool :=
  checkSweep
    "C8 103 then 200 delivers only the final 200 head, fixed 3 framing, and body xyz"
    DecoderState.initial informationalThenFinal expectedSweepInformational

def checkSegmentationInvariance : IO Bool := do
  let a ← checkSweep "C8 fixed Content-Length with body bytes after CRLFCRLF"
    DecoderState.initial (sweepFixedHead ++ utf8 "abc") expectedSweepFixed
  let b ← checkSweep "C8 chunked body with a trailer section"
    DecoderState.initial
    (sweepChunkedHead ++ utf8 "5\r\nhello\r\n0\r\nX-Trailer: yes\r\n\r\n") expectedSweepChunked
  let c ← checkSweep "C8 no-body 204 response"
    DecoderState.initial sweepNoBody expectedSweepNoBody
  let d ← checkSweep "C8 close-delimited body completed at end of input"
    DecoderState.initial (sweepCloseDelimitedHead ++ utf8 "body") expectedSweepClose
  let e ← checkSweep "C8 HEAD response with Content-Length selects no-body framing and emits no body"
    (DecoderState.initialFor .head) sweepHeadResponse expectedSweepHead
  pure (a && b && c && d && e)

/-! ## Content-coding decode -/

/-- One static gzip member: a ten-byte header, one fixed-Huffman DEFLATE block, and the eight-byte
trailer whose CRC32 and ISIZE cover the sixty-four plain `0x41` octets the block expands to. -/
def gzipMemberA64 : ByteArray :=
  ByteArray.mk
    #[0x1F, 0x8B, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x03,
      0x73, 0x74, 0xA4, 0x0C, 0x00, 0x00,
      0x3C, 0x62, 0x4C, 0x41, 0x40, 0x00, 0x00, 0x00]

/-- The plain bytes the gzip fixture expands to. -/
def gzipPlainA64 : ByteArray := ByteArray.mk (Array.replicate 64 0x41)

/-- The plain bytes two concatenated gzip fixtures expand to. -/
def gzipPlainA128 : ByteArray := ByteArray.mk (Array.replicate 128 0x41)

/-- Two consecutive gzip members, which one `gzip` content coding covers. -/
def gzipTwoMembers : ByteArray := gzipMemberA64 ++ gzipMemberA64

/-- The distance from a member's start to the first byte of its trailer: the CRC32 and ISIZE
fields are the last eight bytes of the member. -/
def gzipTrailerOffset : Nat := gzipMemberA64.size - 8

/-- Two members whose second copy carries its first CRC32 trailer byte flipped. The second member
inflates, but its trailer no longer covers the bytes the member produced. -/
def gzipCorruptSecondMember : ByteArray :=
  let corruptAt := gzipMemberA64.size + gzipTrailerOffset
  gzipTwoMembers.set! corruptAt (gzipTwoMembers.get! corruptAt ^^^ 0x01)

/-- A body that ends before a gzip member's ten-byte header is complete. -/
def gzipTruncatedHeader : ByteArray := ByteArray.mk #[0x1F, 0x8B]

/-- One complete gzip member whose single dynamic-Huffman block declares a 5-bit HDIST field of
31, so its header carries 32 distance-code lengths even though RFC 1951 defines only 30 distance
symbols. Every distance length is zero, and the block's data symbols are only the literal `A`
and end-of-block, so the reserved distance symbols 30 and 31 are never decoded. The ten-byte
gzip header, the DEFLATE stream, and the CRC32/ISIZE trailer cover one plain `0x41` octet. -/
def gzipDynamicHdist32Member : ByteArray :=
  ByteArray.mk
    #[0x1F, 0x8B, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0x05, 0xFF,
      0x01, 0x04, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
      0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x10, 0x8B, 0x9E, 0xD9, 0xD3,
      0x01, 0x00, 0x00, 0x00]

/-- Decode a body through the public content-coding entry point for a response whose
`Content-Encoding` carries the single token `coding`. A refused fixture header is reported here,
so a check that expects a decode cannot pass because the fixture field was dropped. -/
def codingResult? (label coding : String) (limits : CodingLimits) (body : ByteArray) :
    IO (Option (Except CodingError ByteArray)) :=
  match headersOf? #[("Content-Encoding", coding)] with
  | .error error => do
    reportFailure label s!"the Content-Encoding fixture was refused: {repr error}"
    pure none
  | .ok headers => pure (some (decodeContentEncoding limits headers body))

/-- Require the decode to have succeeded with exactly `expected` plain bytes, so a refusal is
distinguished from an empty, truncated, or differently decoded success. -/
def checkCodingDecoded (label : String) (expected : ByteArray)
    (result : Except CodingError ByteArray) : IO Bool :=
  match result with
  | .ok actual => checkEqBytes label expected actual
  | .error error => do
    reportFailure label
      s!"expected the decoded bytes {describeBytes expected}, got the coding error {repr error}"
    pure false

/-- Require the exact typed coding refusal, distinguishing it from success and from any other
refusal. -/
def checkCodingError (label : String) (expected : CodingError)
    (result : Except CodingError ByteArray) : IO Bool :=
  match result with
  | .error actual => checkEq label expected actual
  | .ok bytes => do
    reportFailure label
      s!"expected the coding error {repr expected}, got the bytes {describeBytes bytes}"
    pure false

/-- Require a `malformedGzip` refusal without pinning its diagnostic detail, and require that no
partial output accompanies it. -/
def checkCodingMalformed (label : String)
    (result : Except CodingError ByteArray) : IO Bool :=
  match result with
  | .error (.malformedGzip _) => do
    IO.println s!"PASS {label}"
    pure true
  | .error other => do
    reportFailure label s!"expected a malformedGzip refusal, got {repr other}"
    pure false
  | .ok bytes => do
    reportFailure label
      s!"expected a malformedGzip refusal, got the bytes {describeBytes bytes}"
    pure false

/-- A gzip member decodes to its plain bytes, and consecutive members under one `gzip` token
decode as a sequence rather than only the first. -/
def checkGzipDecode : IO Bool := do
  let singleLabel := "coding: one gzip member decodes to exactly 64 plain octets"
  let single ← match (← codingResult? singleLabel "gzip" { maxDecodedBodyBytes := 64 }
      gzipMemberA64) with
    | some result => checkCodingDecoded singleLabel gzipPlainA64 result
    | none => pure false
  let concatenatedLabel :=
    "coding: two concatenated members under one gzip token decode to exactly 128 plain octets"
  let concatenated ← match (← codingResult? concatenatedLabel "gzip"
      { maxDecodedBodyBytes := 128 } gzipTwoMembers) with
    | some result => checkCodingDecoded concatenatedLabel gzipPlainA128 result
    | none => pure false
  pure (single && concatenated)

/-- A coding this package does not decode is a typed refusal, never the same body returned as if
it were plain; the gzip decode of the same bytes is the affirmative control. -/
def checkUnsupportedCoding : IO Bool := do
  let refusedLabel :=
    "coding: Content-Encoding br is exactly unsupportedCoding, not the raw bytes"
  let refused ← match (← codingResult? refusedLabel "br" { maxDecodedBodyBytes := 64 }
      gzipMemberA64) with
    | some result => checkCodingError refusedLabel (.unsupportedCoding #["br"]) result
    | none => pure false
  let controlLabel :=
    "coding: the same body decodes under gzip, so the br refusal is not a dead decoder"
  let control ← match (← codingResult? controlLabel "gzip" { maxDecodedBodyBytes := 64 }
      gzipMemberA64) with
    | some result => checkCodingDecoded controlLabel gzipPlainA64 result
    | none => pure false
  pure (refused && control)

/-- The output bound is the cumulative plain bytes the whole body may produce, and it is enforced
at the byte that would cross it: the limit holding exactly the expansion succeeds, one less is a
typed refusal naming that limit. -/
def checkCodingOutputBound : IO Bool := do
  let single63Label :=
    "coding: a 64-octet gzip expansion is refused with decodedBodyTooLarge 63 at limit 63"
  let single63 ← match (← codingResult? single63Label "gzip" { maxDecodedBodyBytes := 63 }
      gzipMemberA64) with
    | some result => checkCodingError single63Label (.decodedBodyTooLarge 63) result
    | none => pure false
  let single64Label := "coding: the same member decodes at limit 64, so the bound is exact"
  let single64 ← match (← codingResult? single64Label "gzip" { maxDecodedBodyBytes := 64 }
      gzipMemberA64) with
    | some result => checkCodingDecoded single64Label gzipPlainA64 result
    | none => pure false
  let concatenated127Label :=
    "coding: a 128-octet expansion across two members is refused with decodedBodyTooLarge 127 at limit 127"
  let concatenated127 ← match (← codingResult? concatenated127Label "gzip"
      { maxDecodedBodyBytes := 127 } gzipTwoMembers) with
    | some result =>
      checkCodingError concatenated127Label (.decodedBodyTooLarge 127) result
    | none => pure false
  let concatenated128Label :=
    "coding: the same two members decode at limit 128, so the cumulative cap is exact"
  let concatenated128 ← match (← codingResult? concatenated128Label "gzip"
      { maxDecodedBodyBytes := 128 } gzipTwoMembers) with
    | some result => checkCodingDecoded concatenated128Label gzipPlainA128 result
    | none => pure false
  pure (single63 && single64 && concatenated127 && concatenated128)

/-- A body that is not a complete gzip member is a typed refusal, and the full member in the same
run proves the detector is reachable rather than the decoder being dead. -/
def checkMalformedGzip : IO Bool := do
  let refusedLabel := "coding: a two-byte gzip body is refused as malformedGzip, not decoded"
  let refused ← match (← codingResult? refusedLabel "gzip" { maxDecodedBodyBytes := 64 }
      gzipTruncatedHeader) with
    | some result => checkCodingMalformed refusedLabel result
    | none => pure false
  let controlLabel := "coding: the full member decodes in the truncated refusal's run"
  let control ← match (← codingResult? controlLabel "gzip" { maxDecodedBodyBytes := 64 }
      gzipMemberA64) with
    | some result => checkCodingDecoded controlLabel gzipPlainA64 result
    | none => pure false
  pure (refused && control)

/-- Every consecutive member's trailer is validated: a flipped CRC32 byte in the second member's
trailer refuses the whole body instead of returning the first member's bytes, and the valid
two-member control decodes entirely. -/
def checkConcatenatedMemberTrailer : IO Bool := do
  let refusedLabel :=
    "coding: a flipped CRC32 trailer byte in the second member is refused as malformedGzip with no partial output"
  let refused ← match (← codingResult? refusedLabel "gzip" { maxDecodedBodyBytes := 128 }
      gzipCorruptSecondMember) with
    | some result => checkCodingMalformed refusedLabel result
    | none => pure false
  let controlLabel :=
    "coding: the valid two-member body decodes to exactly 128 plain octets, so the trailer check localizes to the corrupt copy"
  let control ← match (← codingResult? controlLabel "gzip" { maxDecodedBodyBytes := 128 }
      gzipTwoMembers) with
    | some result => checkCodingDecoded controlLabel gzipPlainA128 result
    | none => pure false
  pure (refused && control)

/-- A dynamic block that declares 32 distance-code entries but uses none of them decodes to
exactly its literal octet. The declaration is legal even though the distance alphabet defines 30
symbols, because a dynamic header may carry lengths for reserved symbols 30 and 31; using one
would be the malformed case. -/
def checkDynamicDistanceAlphabet : IO Bool := do
  let label :=
    "GZ2: a dynamic block declaring 32 distance-code entries with all-zero lengths decodes to exactly the literal A"
  match (← codingResult? label "gzip" { maxDecodedBodyBytes := 64 }
      gzipDynamicHdist32Member) with
  | some result => checkCodingDecoded label (ByteArray.mk #[0x41]) result
  | none => pure false

/-- The opt-in policy field names the coding the decoder accepts, read from the same constructed
header. -/
def checkAcceptEncodingPolicy : IO Bool := do
  match acceptEncodingHeader? with
  | .error error => do
    reportFailure "coding: the gzip Accept-Encoding field is constructible"
      s!"expected a header, got the header error {repr error}"
    pure false
  | .ok header => do
    let name ← checkTrue "coding: the policy header names Accept-Encoding"
      (header.nameEq "Accept-Encoding")
    let value ← checkEq "coding: the policy header's value is gzip" "gzip" header.value
    pure (name && value)

/-- Applying the policy to a request replaces the caller's existing Accept-Encoding value and
leaves an unrelated field untouched. -/
def checkAcceptEncodingRequest : IO Bool := do
  match requestOf? .get opaqueRequestUrl
      #[("Accept-Encoding", "br"), ("X-Trace", "keep")] ByteArray.empty with
  | .error error => do
    reportFailure "coding: a request carrying Accept-Encoding and X-Trace is built"
      s!"expected a request fixture, got the header error {repr error}"
    pure false
  | .ok request =>
    match withAcceptEncoding? request with
    | .error error => do
      reportFailure "coding: withAcceptEncoding? accepts the gzip value"
        s!"expected a request, got the header error {repr error}"
      pure false
    | .ok updated => do
      let acceptFields := updated.headers.filter fun header =>
        header.nameEq "Accept-Encoding"
      let acceptValues := acceptFields.toList.map fun header => header.value
      let traceValues := (updated.headers.filter fun header =>
        header.nameEq "X-Trace").toList.map fun header => header.value
      let count ← checkEq
        "coding: withAcceptEncoding? leaves exactly one Accept-Encoding field"
        1 acceptValues.length
      let value ← checkEq "coding: withAcceptEncoding? replaces the caller's br with gzip"
        ["gzip"] acceptValues
      let trace ← checkEq "coding: withAcceptEncoding? retains the unrelated X-Trace field"
        ["keep"] traceValues
      let names ← checkTrue
        "coding: the retained Accept-Encoding field's name matches case-insensitively"
        (acceptFields.toList.all fun header => header.nameEq "Accept-Encoding")
      pure (count && value && trace && names)

/-! ## C3/C4: extension methods through the client wire values -/

/-- An arbitrary method token survives the shared method value and the client request-head
renderer with its exact spelling in the request line, and an extension method's body is framed
like any other whole body. Built-in methods keep their canonical text, an exact built-in spelling
maps to its built-in method, and a lowercase spelling is the distinct extension token it is. -/
def checkExtensionMethodWire : IO Bool := do
  let url : Url :=
    { scheme := "http", host := "api.example", path := "/v1", query := Query.raw "q=1" }
  let headerless (method : Method) (body : ByteArray) : Request :=
    { method := method, url := url, body := body }
  let builtinTexts ← checkEq "C4: every built-in method writes its canonical text"
    #["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"]
    #[Method.toString .get, Method.toString .post, Method.toString .put,
      Method.toString .patch, Method.toString .delete, Method.toString .head]
  let builtinMapping ← checkEq "C3: an exact built-in spelling maps to its built-in method"
    (some Method.get) (Method.ofString? "GET")
  match Method.ofString? "PURGE" with
  | none => do
    reportFailure "C3: PURGE parses as an extension method" "the method parser returned none"
    pure false
  | some purge => do
    let text ← checkEq "C4: an extension method's text is its token"
      "PURGE" (Method.toString purge)
    let emptyHead ←
      match renderRequestHead (headerless purge ByteArray.empty) with
      | .error error => do
        reportFailure "C3: the renderer writes an extension method's request line"
          s!"expected a rendered head, got the refusal {repr error}"
        pure false
      | .ok bytes => do
        checkEqBytes
          "C3: the request line's method text is exactly the extension token"
          (utf8 "PURGE /v1?q=1 HTTP/1.1\r\nHost: api.example\r\nConnection: close\r\n\r\n")
          bytes
    let bodyHead ←
      match renderRequestHead (headerless purge (utf8 "abc")) with
      | .error error => do
        reportFailure "C3: an extension method's body is framed"
          s!"expected a rendered head, got the refusal {repr error}"
        pure false
      | .ok bytes => do
        checkEqBytes
          "C3: an extension method's body is framed with Content-Length 3"
          (utf8 "PURGE /v1?q=1 HTTP/1.1\r\nHost: api.example\r\nContent-Length: 3\r\nConnection: close\r\n\r\n")
          bytes
    let lowercase ←
      match Method.ofString? "get" with
      | some method =>
        checkEq "C3: a lowercase get writes its own token text, not the built-in spelling"
          "get" (Method.toString method)
      | none => do
        reportFailure "C3: a lowercase get parses as an extension method"
          "the method parser returned none"
        pure false
    pure (builtinTexts && builtinMapping && text && emptyHead && bodyHead && lowercase)

end WireCheck

open WireCheck

/-! ## Public signatures the checks rest on -/

#check @Http.Request.headerValues
#check @Http.Request.header?
#check @Http.Response.headerValues
#check @Http.Response.header?
#check @Http.Header.of?
#check @Http.Header.ofText?
#check @Http.Header.textValue?
#check @Http.Header.ofValid
#check Http.Wire.requestAuthority
#check Http.Wire.requestTarget
#check @Http.Query.encodedPairs
#check @Http.Wire.Decoder.step
#check @Http.Wire.Decoder.endOfInput
#check Http.Wire.DecodeOutcome
#check @Http.Wire.DecodeOutcome.nextState?
#check @Http.Wire.DecodeOutcome.emittedBody
#check @Http.Wire.DecoderState.initial
#check @Http.Wire.DecoderState.terminal
#check @Http.Wire.renderRequestHead
#check Http.Wire.parseResponseHead
#check @Http.Url.parse?
#check @Http.Wire.decodeContentEncoding
#check Http.Wire.CodingLimits
#check Http.Wire.CodingError
#check Http.Wire.acceptEncodingValue
#check Http.Wire.acceptEncodingHeader?
#check @Http.Wire.withAcceptEncoding?

/-! ## Axiom reports for the kernel-checked framing invariants -/

#print axioms Http.Wire.step_preserves_head_bound
#print axioms Http.Wire.step_from_terminal_rejects_later_bytes

/-! ## Bounded response-body accumulator -/

/-- S11: the accumulator accepts pieces while the assembled count stays at or below the selected
limit, joins exactly those pieces, then refuses the first piece past the limit with the typed
failure and leaves the earlier accumulator unchanged. -/
def checkBoundedAccumulator : IO Bool := do
  let first := ByteArray.mk #[0x61, 0x62]
  let second := ByteArray.mk #[0x63, 0x64]
  let extra := ByteArray.mk #[0x65]
  match (Http.Wire.BodyAccumulator.bounded 4).add first with
  | .error error => do
      reportFailure "S11: a piece inside the selected limit is accepted" (reprStr error)
      pure false
  | .ok afterFirst =>
      match afterFirst.add second with
      | .error error => do
          reportFailure "S11: the exact-limit piece is accepted" (reprStr error)
          pure false
      | .ok full => do
          let mut ok := true
          ok := (← checkEq
            "S11: the accepted accumulator reports size 4" 4 full.size) && ok
          ok := (← checkEqBytes
            "S11: the accepted accumulator joins the four fixture octets"
            (first ++ second) full.body) && ok
          match full.add extra with
          | .error (.bodyTooLarge 4) => do
              IO.println "PASS S11: the first piece past the limit is refused as bodyTooLarge 4"
          | .error error => do
              reportFailure "S11: the first piece past the limit is refused as bodyTooLarge 4"
                s!"got the refusal {reprStr error}"
              ok := false
          | .ok accepted => do
              reportFailure "S11: the first piece past the limit is refused as bodyTooLarge 4"
                s!"the accumulator retained {accepted.size} octets"
              ok := false
          ok := (← checkEq
            "S11: the refused piece leaves the prior accumulator at size 4" 4 full.size) && ok
          ok := (← checkEqBytes
            "S11: the refused piece leaves the prior accumulator's four octets unchanged"
            (first ++ second) full.body) && ok
          pure ok

/-- A readable rendering of one body-read observation, since `BodyRead` derives only `BEq`. -/
def describeBodyRead : BodyRead → String
  | .piece bytes => s!".piece {describeBytes bytes}"
  | .end => ".end"
  | .error detail => s!".error {reprStr detail}"

/-- H13: a consumer builds a body source with `BodySource.ofBytes` and reads its public
capability and cursor, while an ordinary record literal reports no eager attestation and keeps
its supplied length and reader behavior. -/
def checkEagerBodySource : IO Bool := do
  let bytes := ByteArray.mk #[0x61, 0x62, 0x63]
  let source := BodySource.ofBytes bytes
  let mut ok := true
  ok := (← checkEq
    "H13: BodySource.ofBytes reports its byte count as its length"
    (some bytes.size) source.length) && ok
  match BodySource.eagerBytes? source with
  | none => do
    reportFailure "H13: BodySource.ofBytes attests its exact fixed bytes as eager"
      "eagerBytes? returned none"
    ok := false
  | some attested =>
    ok := (← checkEqBytes
      "H13: BodySource.ofBytes attests its exact fixed bytes as eager"
      bytes attested) && ok
  let reader ← source.openReader
  match ← reader.next with
  | .piece delivered => do
    ok := (← checkEqBytes
      "H13: a fresh cursor over a non-empty ofBytes source yields the bytes as one piece"
      bytes delivered) && ok
    match ← reader.next with
    | .end =>
      IO.println "H13: the cursor reports end after the single piece"
    | other => do
      reportFailure "H13: the cursor reports end after the single piece"
        s!"got {describeBodyRead other}"
      ok := false
  | other => do
    reportFailure "H13: a fresh cursor over a non-empty ofBytes source yields the bytes as one piece"
      s!"got {describeBodyRead other}"
    ok := false
  let secondReader ← source.openReader
  match ← secondReader.next, ← secondReader.next with
  | .piece delivered, .end => do
    ok := (← checkEqBytes
      "H13: a second fresh cursor over a non-empty ofBytes source repeats the single piece"
      bytes delivered) && ok
  | first, rest => do
    reportFailure "H13: a second fresh cursor over a non-empty ofBytes source repeats the single piece"
      s!"got {describeBodyRead first} then {describeBodyRead rest}"
    ok := false
  let empty := ByteArray.empty
  let emptySource := BodySource.ofBytes empty
  ok := (← checkEq
    "H13: BodySource.ofBytes of empty bytes reports length zero"
    (some empty.size) emptySource.length) && ok
  match BodySource.eagerBytes? emptySource with
  | none => do
    reportFailure "H13: BodySource.ofBytes of empty bytes attests the empty bytes as eager"
      "eagerBytes? returned none"
    ok := false
  | some attested =>
    ok := (← checkEqBytes
      "H13: BodySource.ofBytes of empty bytes attests the empty bytes as eager"
      empty attested) && ok
  for attempt in [1, 2] do
    let emptyReader ← emptySource.openReader
    match ← emptyReader.next with
    | .end =>
      IO.println s!"H13: fresh empty cursor {attempt} reports end immediately"
    | other => do
      reportFailure s!"H13: fresh empty cursor {attempt} reports end immediately"
        s!"got {describeBodyRead other}"
      ok := false
  let literal : BodySource :=
    { length := some 3, openReader := pure { next := pure .end } }
  ok := (← checkEq
    "H13: an ordinary BodySource literal keeps its supplied length"
    (some 3) literal.length) && ok
  match BodySource.eagerBytes? literal with
  | none =>
    IO.println "PASS H13: an ordinary BodySource literal reports no eager bytes"
  | some attested => do
    reportFailure "H13: an ordinary BodySource literal reports no eager bytes"
      s!"got {describeBytes attested}"
    ok := false
  let literalReader ← literal.openReader
  match ← literalReader.next with
  | .end =>
    IO.println "PASS H13: an ordinary BodySource literal keeps its supplied reader behavior"
  | other => do
    reportFailure "H13: an ordinary BodySource literal keeps its supplied reader behavior"
      s!"got {describeBodyRead other}"
    ok := false
  pure ok

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkValueTypes) && allOk
  allOk := (← checkRequestHeaderValues) && allOk
  allOk := (← checkResponseHeaderValues) && allOk
  allOk := (← checkQueryEncodedPairs) && allOk
  allOk := (← checkSignedHeadThroughAccessors) && allOk
  allOk := (← checkHeaderConstruction) && allOk
  allOk := (← checkValidHeaderComposition) && allOk
  allOk := (← checkTextHeaderEncoding) && allOk
  allOk := (← checkTextHeaderNameRefusal) && allOk
  allOk := (← checkTextHeaderValueRefusal) && allOk
  allOk := (← checkTextValueDecoding) && allOk
  allOk := (← checkUrlEncoding) && allOk
  allOk := (← checkUrlParsing) && allOk
  allOk := (← checkRequestHeads) && allOk
  allOk := (← checkExtensionMethodWire) && allOk
  allOk := (← checkCanonicalAuthorityAndTarget) && allOk
  allOk := (← checkCanonicalSigningDescription) && allOk
  allOk := (← checkOriginFormFragment) && allOk
  allOk := (← checkIpv6LocationResolution) && allOk
  allOk := (← checkHeadParsing) && allOk
  allOk := (← checkRawFieldParsing) && allOk
  allOk := (← checkRawFieldRendering) && allOk
  allOk := (← checkFixedBody) && allOk
  allOk := (← checkChunkedBody) && allOk
  allOk := (← checkRawTrailerOctet) && allOk
  allOk := (← checkIdentityChunked) && allOk
  allOk := (← checkNoBodyFraming) && allOk
  allOk := (← checkFramingBeforeNoBody) && allOk
  allOk := (← checkFramingRefusals) && allOk
  allOk := (← checkInformationalFraming) && allOk
  allOk := (← checkProtocolSwitchRefusal) && allOk
  allOk := (← checkCloseDelimited) && allOk
  allOk := (← checkIncompleteBodies) && allOk
  allOk := (← checkTrailingBytes) && allOk
  allOk := (← checkDecoderOutcomes) && allOk
  allOk := (← checkHeadBoundWitness) && allOk
  allOk := (← checkTerminalWitness) && allOk
  allOk := (← checkSegmentationInvariance) && allOk
  allOk := (← checkInformationalDecoding) && allOk
  allOk := (← checkInformationalSegmentation) && allOk
  allOk := (← checkGzipDecode) && allOk
  allOk := (← checkUnsupportedCoding) && allOk
  allOk := (← checkCodingOutputBound) && allOk
  allOk := (← checkMalformedGzip) && allOk
  allOk := (← checkConcatenatedMemberTrailer) && allOk
  allOk := (← checkDynamicDistanceAlphabet) && allOk
  allOk := (← checkAcceptEncodingPolicy) && allOk
  allOk := (← checkAcceptEncodingRequest) && allOk
  allOk := (← checkBoundedAccumulator) && allOk
  allOk := (← checkEagerBodySource) && allOk
  if allOk then
    IO.println "wire check: all assertions passed"
  else
    throw (IO.userError "wire check: at least one assertion failed")
