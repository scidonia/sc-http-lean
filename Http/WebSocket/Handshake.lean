/-
  The RFC 6455 handshake, both directions.

  The client direction renders the upgrade request and checks the `101` response. The request
  renderer takes the target URL and the caller's key, which is the nonce the peer must
  acknowledge, and writes a complete upgrade head. It is separate from
  `Http.Wire.renderRequestHead` because that renderer manages `Connection` and therefore cannot
  emit `Connection: Upgrade`; the handshake owns both upgrade fields here.

  The response check is the client's security boundary. A `101` response is accepted only when it
  carries exactly one `Upgrade: websocket`, exactly one `Connection` field with the `Upgrade`
  token, and exactly one `Sec-WebSocket-Accept` whose value equals `base64(SHA-1(key ++ GUID))`.
  A selected subprotocol must be echoed exactly once, and a peer-selected subprotocol the caller
  did not request is refused. Missing, duplicated, or wrong-valued fields are typed refusals
  rather than an accepted handshake, and every accept comparison trims only optional whitespace
  (SP and HTAB) so a parser-produced value and a directly constructed one are judged identically.

  The server direction is `validateServerRequest`, the request-side security boundary. It takes
  the `Http.H1.RequestHead` a server has read and the subprotocols that server supports, and
  either refuses the upgrade with a typed `ServerHandshakeError` or returns the
  `Sec-WebSocket-Accept` value and the selected subprotocol for the `101` response. `Host`,
  `Sec-WebSocket-Key`, and `Sec-WebSocket-Version` are singletons; `Upgrade`, `Connection`, and
  `Sec-WebSocket-Protocol` are list-valued, so repeated occurrences and comma-separated tokens
  are combined as RFC 9110 defines them. The key is decoded strictly to exactly 16 octets, and
  the selected subprotocol is the first supported one the client offered, in the server's
  preference order.

  Both modules are pure: no `IO`, no `LeanIn`, and no `Std.Async`.
-/
import Http.H1
import Http.Value
import Http.Wire.Body
import Http.WebSocket.Base64
import Http.WebSocket.Sha1

namespace Http.WebSocket.Handshake

open Http

/-- The RFC 6455 GUID appended to the caller's key before hashing. -/
def guid : String := "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

/-- A field value's octets: each character's code point is written as the octet of the same code
point, matching `Http.Wire`'s one-character-per-octet carrier. -/
private def fieldValueBytes (value : String) : ByteArray :=
  ByteArray.mk (value.toList.map (fun c => UInt8.ofNat c.toNat)).toArray

/-- The `Sec-WebSocket-Accept` value for a caller's key: `base64(SHA-1(key ++ GUID))`. The key is
hashed as the field-value octets the upgrade request writes, so the accept value is derived from
the same bytes the peer sees even where a caller supplied non-ASCII key text. -/
def acceptKey (key : String) : String :=
  Http.WebSocket.Base64.encode
    (Http.WebSocket.Sha1.sha1 ((fieldValueBytes key).append (fieldValueBytes guid)))

/-- Why an upgrade request or a `101` response cannot be used. Each refusal names the field or
condition that failed, so a caller never has to guess which part of the handshake was rejected. -/
inductive HandshakeError where
  /-- The URL has no host, so no `Host` authority can be derived. -/
  | emptyHost
  /-- A computed request target is not an origin-form target. -/
  | invalidRequestTarget (target : String)
  /-- A field name or value is not safe to write. -/
  | invalidHeader (error : HeaderError)
  /-- A selected subprotocol is not a token (RFC 6455 §4.1). -/
  | invalidProtocol (value : String)
  /-- The response HTTP version is not `HTTP/1.1`; RFC 6455 §4.1 requires a `101` response at
  HTTP/1.1. -/
  | unsupportedVersion (version : Version)
  /-- The response status is not `101 Switching Protocols`. -/
  | wrongStatus (status : Status)
  /-- The response carries no `Upgrade` field. -/
  | missingUpgrade
  /-- The response carries more than one `Upgrade` field. -/
  | duplicateUpgrade (count : Nat)
  /-- The single `Upgrade` value is not `websocket` (ASCII case-insensitive). -/
  | upgradeNotWebsocket (value : String)
  /-- The response carries no `Connection` field. -/
  | missingConnection
  /-- The response carries more than one `Connection` field. -/
  | duplicateConnection (count : Nat)
  /-- The single `Connection` field carries no `Upgrade` token. -/
  | connectionNotUpgrade (value : String)
  /-- The caller selected a subprotocol and the response echoes none. -/
  | missingSubprotocol
  /-- The response echoes the selected subprotocol more than once. -/
  | duplicateSubprotocol (count : Nat)
  /-- The response echoes a subprotocol other than the one the caller selected. -/
  | subprotocolMismatch (expected actual : String)
  /-- The caller selected no subprotocol and the response names one. -/
  | unexpectedSubprotocol (value : String)
  /-- The response carries no `Sec-WebSocket-Accept` field. -/
  | missingAccept
  /-- The response carries more than one `Sec-WebSocket-Accept` field. -/
  | duplicateAccept (count : Nat)
  /-- The single accept value is not the value computed from the caller's key. -/
  | acceptMismatch (expected actual : String)
deriving Repr, BEq, DecidableEq

/-- Trim only optional whitespace, SP and HTAB, from both ends of a field value (RFC 9110
§5.6.3). Other characters, including a line break, are not optional whitespace and stay in the
value so they fail a comparison rather than being silently accepted. -/
private def trimOws (value : String) : String :=
  let isOws (c : Char) : Bool := c == ' ' || c == '\t'
  let front := value.toList.dropWhile isOws
  String.ofList (front.reverse.dropWhile isOws).reverse

/-- Lowercase ASCII letters only, so case-insensitive comparison of protocol tokens does not
depend on Unicode case mapping. -/
private def asciiLower (value : String) : String :=
  String.ofList (value.toList.map fun c =>
    if 65 ≤ c.toNat && c.toNat ≤ 90 then Char.ofNat (c.toNat + 32) else c)

/-- Render a complete RFC 6455 upgrade request head for `url`, the caller's key, and an optional
selected subprotocol.

The request line is origin form, `Host` is the URL's authority, and the handshake fields are
written in one place: `Upgrade: websocket`, `Connection: Upgrade`, the caller's key exactly as
given, `Sec-WebSocket-Version: 13`, and `Sec-WebSocket-Protocol` exactly as given when a
protocol is selected. A key or protocol that is not safe field content, a protocol that is not a
token, and a target that is not an origin-form target are typed refusals. -/
def renderRequest (url : Url) (key : String) (protocol : Option String := none) :
    Except HandshakeError ByteArray := do
  if url.host.isEmpty then
    throw .emptyHost
  let path := if url.path.isEmpty then "/" else url.path
  let target := path ++ url.query.render
  if !target.startsWith "/" then
    throw (.invalidRequestTarget target)
  if target.toList.any (fun c => c == '#') then
    throw (.invalidRequestTarget target)
  for c in target.toList do
    let n := c.toNat
    if n < 0x21 || n > 0x7E then
      throw (.invalidRequestTarget target)
  let authority := Url.authorityHost url.host ++
    (match url.port with
     | some port => ":" ++ toString port
     | none => "")
  match Header.of? "Host" authority with
  | .error error => throw (.invalidHeader error)
  | .ok _ => pure ()
  match Header.of? "Sec-WebSocket-Key" key with
  | .error error => throw (.invalidHeader error)
  | .ok _ => pure ()
  match protocol with
  | some p =>
      if p.isEmpty || !p.toList.all isTokenChar then
        throw (.invalidProtocol p)
  | none => pure ()
  let mut lines : Array ByteArray := #[
    String.toUTF8 s!"GET {target} HTTP/1.1",
    String.toUTF8 "Host: " ++ fieldValueBytes authority,
    String.toUTF8 "Upgrade: websocket",
    String.toUTF8 "Connection: Upgrade",
    String.toUTF8 "Sec-WebSocket-Key: " ++ fieldValueBytes key,
    String.toUTF8 "Sec-WebSocket-Version: 13" ]
  match protocol with
  | some p =>
      lines := lines.push (String.toUTF8 "Sec-WebSocket-Protocol: " ++ fieldValueBytes p)
  | none => pure ()
  let crlf := String.toUTF8 "\r\n"
  let mut pieces : Array ByteArray := #[]
  for line in lines do
    pieces := pieces.push line
    pieces := pieces.push crlf
  pure (Http.Wire.concatBytes (pieces.push crlf))

/-- Validate a peer's response to the upgrade request that carried `key`.

On success the response is a `101` at `HTTP/1.1` whose handshake fields and accept value are
consistent with the request. RFC 6455 §4.1 defines the upgrade response as a `101` at HTTP/1.1,
so a response carrying valid handshake fields at any other version, such as a `101` at
`HTTP/1.0`, is refused rather than taken over. `requestedProtocol` is the subprotocol the caller
selected, if any; the peer must echo exactly that value, and a peer that names a subprotocol the
caller did not request is refused. Each required field is a strict singleton: a missing or
repeated `Upgrade`, `Connection`, `Sec-WebSocket-Accept`, or selected `Sec-WebSocket-Protocol` is
a typed refusal under the handshake's occurrence policy. The accept comparison trims optional
whitespace from the received value, so a parsed head and a directly constructed `Response` agree
on an otherwise valid response. -/
def validateResponse (key : String) (requestedProtocol : Option String)
    (response : Response) : Except HandshakeError Unit := do
  if response.version != Version.http11 then
    throw (.unsupportedVersion response.version)
  if response.status.code != 101 then
    throw (.wrongStatus response.status)
  let upgrades := Http.Wire.headerValues response.headers "upgrade"
  if upgrades.isEmpty then
    throw .missingUpgrade
  if upgrades.size > 1 then
    throw (.duplicateUpgrade upgrades.size)
  let upgrade := trimOws upgrades[0]!
  if asciiLower upgrade != "websocket" then
    throw (.upgradeNotWebsocket upgrade)
  let connections := Http.Wire.headerValues response.headers "connection"
  if connections.isEmpty then
    throw .missingConnection
  if connections.size > 1 then
    throw (.duplicateConnection connections.size)
  let connection := connections[0]!
  if !(connection.splitOn ",").any (fun token => asciiLower (trimOws token) == "upgrade") then
    throw (.connectionNotUpgrade connection)
  let protocols := Http.Wire.headerValues response.headers "sec-websocket-protocol"
  match requestedProtocol with
  | some selected =>
      if protocols.isEmpty then
        throw .missingSubprotocol
      if protocols.size > 1 then
        throw (.duplicateSubprotocol protocols.size)
      let echoed := trimOws protocols[0]!
      if echoed != selected then
        throw (.subprotocolMismatch selected echoed)
  | none =>
      if !protocols.isEmpty then
        throw (.unexpectedSubprotocol (trimOws protocols[0]!))
  let accepts := Http.Wire.headerValues response.headers "sec-websocket-accept"
  if accepts.isEmpty then
    throw .missingAccept
  if accepts.size > 1 then
    throw (.duplicateAccept accepts.size)
  let expected := acceptKey key
  let actual := trimOws accepts[0]!
  if actual == expected then
    pure ()
  else
    throw (.acceptMismatch expected actual)

/-! ## Server-side preflight -/

/-- Why a server cannot accept an upgrade request. Each refusal names the field or condition that
failed, so an adapter answers or closes on the cause rather than on a guess. -/
inductive ServerHandshakeError where
  /-- The request method is not `GET`. -/
  | wrongMethod (method : Method)
  /-- The request HTTP version is lower than 1.1. RFC 6455 §4.2.1 requires an HTTP/1.1 or higher
  `GET` request. -/
  | unsupportedHttpVersion (version : Version)
  /-- The request carries no `Host` field. -/
  | missingHost
  /-- The request carries more than one `Host` field. -/
  | duplicateHost (count : Nat)
  /-- The single `Host` value is empty. -/
  | emptyHost
  /-- The request carries no `Upgrade` field. -/
  | missingUpgrade
  /-- No `Upgrade` token is `websocket` (ASCII case-insensitive). The carried value is every
  received occurrence joined with `, `. -/
  | upgradeNotWebsocket (value : String)
  /-- The request carries no `Connection` field. -/
  | missingConnection
  /-- No `Connection` token is `Upgrade` (ASCII case-insensitive). The carried value is every
  received occurrence joined with `, `. -/
  | connectionNotUpgrade (value : String)
  /-- The request carries no `Sec-WebSocket-Key` field. -/
  | missingKey
  /-- The request carries more than one `Sec-WebSocket-Key` field. -/
  | duplicateKey (count : Nat)
  /-- The key is not strict RFC 4648 base64. -/
  | invalidKey (error : Http.WebSocket.Base64.DecodeError)
  /-- The key decodes to a byte count other than 16. -/
  | wrongKeyLength (octets : Nat)
  /-- The request carries no `Sec-WebSocket-Version` field. -/
  | missingWebSocketVersion
  /-- The request carries more than one `Sec-WebSocket-Version` field. -/
  | duplicateWebSocketVersion (count : Nat)
  /-- The single `Sec-WebSocket-Version` value is not `13`. -/
  | unsupportedWebSocketVersion (value : String)
  /-- An offered `Sec-WebSocket-Protocol` token is empty or not an RFC 9110 token. -/
  | invalidProtocol (value : String)
deriving Repr, BEq, DecidableEq

/-- The values a server puts in its `101` response after accepting an upgrade request. -/
structure ServerHandshake where
  /-- The computed `Sec-WebSocket-Accept` field value. -/
  acceptValue : String
  /-- The subprotocol the server selected, or `none` when it selected none. -/
  selectedProtocol : Option String
deriving Repr, BEq, DecidableEq

/-- Whether an HTTP version is 1.1 or higher: a greater major version, or major 1 with a minor
of at least 1. An absent minor counts as 0. -/
private def versionAtLeastHttp11 (version : Version) : Bool :=
  version.major > 1 || (version.major == 1 && version.minor.getD 0 >= 1)

/-- The tokens a list-valued field carries: every occurrence split on commas and trimmed of
optional whitespace, in received order. -/
private def fieldTokens (values : Array String) : List String :=
  values.toList.flatMap fun value => (value.splitOn ",").map trimOws

/-- Validate one request head as an RFC 6455 upgrade, returning the values for the `101`
response.

The request must be a `GET` at HTTP/1.1 or higher. `Host`, `Sec-WebSocket-Key`, and
`Sec-WebSocket-Version` are singletons: an absent or repeated field is a typed refusal. The
`Upgrade` field's combined tokens must contain `websocket` and the `Connection` field's combined
tokens must contain `Upgrade`, both ASCII case-insensitively; repeated occurrences and
comma-separated values are combined rather than refused. The key is trimmed of optional
whitespace, decoded strictly as RFC 4648 base64, and must be exactly 16 octets; the returned
`acceptValue` is computed from the trimmed key octets as field-value text, the same way
`acceptKey` computes it for a caller-supplied key. The `Sec-WebSocket-Version` value must be
`13`.

`Sec-WebSocket-Protocol` is list-valued: every offered token must be a nonempty token, and the
selected subprotocol is the first entry of `supportedProtocols` that appears exactly, with no
case folding, among the offered tokens. The server's array order is therefore its preference
order. A request whose offers are disjoint from `supportedProtocols`, or a server that supports
no subprotocol, selects `none`; a server never selects a protocol the client did not offer. -/
def validateServerRequest (head : Http.H1.RequestHead)
    (supportedProtocols : Array String := #[]) :
    Except ServerHandshakeError ServerHandshake := do
  if head.method != .get then
    throw (.wrongMethod head.method)
  if !versionAtLeastHttp11 head.version then
    throw (.unsupportedHttpVersion head.version)
  let hosts := Http.Wire.headerValues head.headers "host"
  if hosts.isEmpty then
    throw .missingHost
  if hosts.size > 1 then
    throw (.duplicateHost hosts.size)
  if (trimOws hosts[0]!).isEmpty then
    throw .emptyHost
  let upgrades := Http.Wire.headerValues head.headers "upgrade"
  if upgrades.isEmpty then
    throw .missingUpgrade
  if !(fieldTokens upgrades).any (fun token => asciiLower token == "websocket") then
    throw (.upgradeNotWebsocket (String.intercalate ", " upgrades.toList))
  let connections := Http.Wire.headerValues head.headers "connection"
  if connections.isEmpty then
    throw .missingConnection
  if !(fieldTokens connections).any (fun token => asciiLower token == "upgrade") then
    throw (.connectionNotUpgrade (String.intercalate ", " connections.toList))
  let keys := Http.Wire.headerValues head.headers "sec-websocket-key"
  if keys.isEmpty then
    throw .missingKey
  if keys.size > 1 then
    throw (.duplicateKey keys.size)
  let key := trimOws keys[0]!
  let keyOctets ←
    match Http.WebSocket.Base64.decode key with
    | .error error => throw (.invalidKey error)
    | .ok octets => pure octets
  if keyOctets.size != 16 then
    throw (.wrongKeyLength keyOctets.size)
  let versions := Http.Wire.headerValues head.headers "sec-websocket-version"
  if versions.isEmpty then
    throw .missingWebSocketVersion
  if versions.size > 1 then
    throw (.duplicateWebSocketVersion versions.size)
  let versionField := trimOws versions[0]!
  if versionField != "13" then
    throw (.unsupportedWebSocketVersion versionField)
  let offered := fieldTokens (Http.Wire.headerValues head.headers "sec-websocket-protocol")
  for protocol in offered do
    if protocol.isEmpty || !protocol.toList.all isTokenChar then
      throw (.invalidProtocol protocol)
  let selected := supportedProtocols.findSome? fun supported =>
    if offered.contains supported then some supported else none
  pure { acceptValue := acceptKey key, selectedProtocol := selected }

end Http.WebSocket.Handshake
