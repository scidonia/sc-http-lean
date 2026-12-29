/-
W3C `traceparent`/`tracestate` extraction and injection for HTTP headers.

Header-name matching is ASCII case-insensitive and the first occurrence wins when a name repeats.
Value validation and formatting delegate to the observer API's W3C helpers, which keep strict
lowercase version-`00` traceparent values and reject invalid or zero identifiers. Injection
produces `Http.Header` values through `Http.Header.of?`; an invalid span context injects no
headers.
-/
import Http.Value
import Otel.Observer

namespace HttpOtel

/-- Fold one character from ASCII `A`-`Z` to `a`-`z`, leaving every other character unchanged. -/
private def asciiLowerChar (c : Char) : Char :=
  let n := c.toNat
  if 65 <= n && n <= 90 then Char.ofNat (n + 32) else c

/-- Fold the ASCII letters of a string to lowercase. -/
private def asciiLower (s : String) : String :=
  String.ofList (s.toList.map asciiLowerChar)

/-- Find the first header value whose name equals `name` ignoring ASCII case. -/
def lookupHeader? (headers : Array (String × String)) (name : String) : Option String :=
  let target := asciiLower name
  headers.findSome? fun (headerName, headerValue) =>
    if asciiLower headerName == target then some headerValue else none

/-- Extract a valid W3C span context from header pairs, looking up `traceparent` and optional
`tracestate` through an ASCII-case-insensitive first-occurrence name match. -/
def extractSpanContext (headers : Array (String × String)) : Option Otel.SpanContext :=
  Otel.Observer.extractSpanContext (lookupHeader? headers)

/-- Extract a valid W3C span context from an HTTP request's headers. -/
def extractFromRequest (request : Http.Request) : Option Otel.SpanContext :=
  extractSpanContext (request.headers.map fun header => (header.name, header.value))

/-- Format a span context as W3C headers. A valid context yields `traceparent` and, when its
tracestate is valid and nonempty, `tracestate`; an invalid context yields no headers. -/
def injectHeaders (context : Otel.SpanContext) : Array Http.Header :=
  (Otel.Observer.injectSpanContext context).foldl (init := #[]) fun headers (name, value) =>
    match Http.Header.of? name value with
    | .ok header => headers.push header
    | .error _ => headers

end HttpOtel
