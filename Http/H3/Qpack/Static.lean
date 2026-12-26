/-
  The QPACK static table (RFC 9204 Appendix A).

  The table holds exactly the 99 entries RFC 9204 Appendix A defines, each a raw name and value
  octet pair. RFC 9204 §3.1 and Appendix A index the static table from 0 through 98: wire
  index 0 is the first entry (`:authority`) and wire index 98 is the last
  (`x-frame-options: sameorigin`). QPACK field-line and encoder-stream references carry that
  zero-based wire index.

  `lookup?` takes the zero-based wire index a QPACK reference carries. `get?` is a one-based
  ordinal convenience (1 is `:authority`, 99 is the last entry), not the wire index.
  `findName?` and `findExact?` return the zero-based wire index of the first matching entry,
  which is the value an encoder writes.
-/
import Http.H3.Field

namespace Http.H3

namespace Qpack

namespace Static

/-- One static table entry: raw name and value octets. -/
structure Entry where
  /-- The field name octets. -/
  name : ByteArray
  /-- The field value octets. -/
  value : ByteArray
  deriving Inhabited, BEq

/-- The static entries render their ASCII names and values for diagnostics. -/
instance : Repr Entry where
  reprPrec entry _ :=
    reprStr s!"Static.Entry({String.fromUTF8! entry.name}, {String.fromUTF8! entry.value})"

private def ascii (text : String) : ByteArray := text.toUTF8

private def entry (name value : String) : Entry := ⟨ascii name, ascii value⟩

private def nameOnly (name : String) : Entry := ⟨ascii name, ByteArray.empty⟩

/-- The RFC 9204 Appendix A static table, in wire-index order: index 0 is `:authority` and
index 98 is `x-frame-options: sameorigin`. -/
def table : Array Entry := #[
  nameOnly ":authority",
  entry ":path" "/",
  entry "age" "0",
  nameOnly "content-disposition",
  entry "content-length" "0",
  nameOnly "cookie",
  nameOnly "date",
  nameOnly "etag",
  nameOnly "if-modified-since",
  nameOnly "if-none-match",
  nameOnly "last-modified",
  nameOnly "link",
  nameOnly "location",
  nameOnly "referer",
  nameOnly "set-cookie",
  entry ":method" "CONNECT",
  entry ":method" "DELETE",
  entry ":method" "GET",
  entry ":method" "HEAD",
  entry ":method" "OPTIONS",
  entry ":method" "POST",
  entry ":method" "PUT",
  entry ":scheme" "http",
  entry ":scheme" "https",
  entry ":status" "103",
  entry ":status" "200",
  entry ":status" "304",
  entry ":status" "404",
  entry ":status" "503",
  entry "accept" "*/*",
  entry "accept" "application/dns-message",
  entry "accept-encoding" "gzip, deflate, br",
  entry "accept-ranges" "bytes",
  entry "access-control-allow-headers" "cache-control",
  entry "access-control-allow-headers" "content-type",
  entry "access-control-allow-origin" "*",
  entry "cache-control" "max-age=0",
  entry "cache-control" "max-age=2592000",
  entry "cache-control" "max-age=604800",
  entry "cache-control" "no-cache",
  entry "cache-control" "no-store",
  entry "cache-control" "public, max-age=31536000",
  entry "content-encoding" "br",
  entry "content-encoding" "gzip",
  entry "content-type" "application/dns-message",
  entry "content-type" "application/javascript",
  entry "content-type" "application/json",
  entry "content-type" "application/x-www-form-urlencoded",
  entry "content-type" "image/gif",
  entry "content-type" "image/jpeg",
  entry "content-type" "image/png",
  entry "content-type" "text/css",
  entry "content-type" "text/html; charset=utf-8",
  entry "content-type" "text/plain",
  entry "content-type" "text/plain;charset=utf-8",
  entry "range" "bytes=0-",
  entry "strict-transport-security" "max-age=31536000",
  entry "strict-transport-security" "max-age=31536000; includesubdomains",
  entry "strict-transport-security" "max-age=31536000; includesubdomains; preload",
  entry "vary" "accept-encoding",
  entry "vary" "origin",
  entry "x-content-type-options" "nosniff",
  entry "x-xss-protection" "1; mode=block",
  entry ":status" "100",
  entry ":status" "204",
  entry ":status" "206",
  entry ":status" "302",
  entry ":status" "400",
  entry ":status" "403",
  entry ":status" "421",
  entry ":status" "425",
  entry ":status" "500",
  nameOnly "accept-language",
  entry "access-control-allow-credentials" "FALSE",
  entry "access-control-allow-credentials" "TRUE",
  entry "access-control-allow-headers" "*",
  entry "access-control-allow-methods" "get",
  entry "access-control-allow-methods" "get, post, options",
  entry "access-control-allow-methods" "options",
  entry "access-control-expose-headers" "content-length",
  entry "access-control-request-headers" "content-type",
  entry "access-control-request-method" "get",
  entry "access-control-request-method" "post",
  entry "alt-svc" "clear",
  nameOnly "authorization",
  entry "content-security-policy" "script-src 'none'; object-src 'none'; base-uri 'none'",
  entry "early-data" "1",
  nameOnly "expect-ct",
  nameOnly "forwarded",
  nameOnly "if-range",
  nameOnly "origin",
  entry "purpose" "prefetch",
  nameOnly "server",
  entry "timing-allow-origin" "*",
  entry "upgrade-insecure-requests" "1",
  nameOnly "user-agent",
  nameOnly "x-forwarded-for",
  entry "x-frame-options" "deny",
  entry "x-frame-options" "sameorigin"
]

/-- The number of static table entries: 99. -/
def size : Nat := table.size

/-- One-based ordinal lookup (not the QPACK wire index): index 1 is `:authority` and index 99
is `x-frame-options: sameorigin`. Index 0 and indices past 99 name nothing. RFC 9204 §3.1 and
Appendix A number the static table from 0 through 98, and `lookup?` takes that wire index. -/
def get? (index : Nat) : Option Entry :=
  if index == 0 || index > table.size then none
  else some table[index - 1]!

/-- Zero-based wire lookup: the index a QPACK field-line or encoder-stream reference carries.
Wire index 0 is `:authority`; an index of 99 or more names nothing. -/
def lookup? (wireIndex : Nat) : Option Entry :=
  if wireIndex < table.size then some table[wireIndex]! else none

/-- The zero-based wire index of the first static entry with `name`, or `none`. Encoder
references use the lowest matching wire index. -/
def findName? (name : ByteArray) : Option Nat :=
  table.findIdx? (fun e => e.name == name)

/-- The zero-based wire index of the first static entry with both `name` and `value`, or
`none`. -/
def findExact? (name value : ByteArray) : Option Nat :=
  table.findIdx? (fun e => e.name == name && e.value == value)

/-- The static field at a zero-based wire index, or `none`. -/
def field? (wireIndex : Nat) : Option Field :=
  (lookup? wireIndex).map (fun e => ⟨e.name, e.value⟩)

end Static

end Qpack

end Http.H3
