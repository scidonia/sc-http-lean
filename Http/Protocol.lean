/-
  Protocol preference and the pure negotiation decision.

  A client states what protocol it prefers, what security the destination has, and which
  protocols the adapter carries; this module decides the protocol to use and the exact ALPN
  offer or cleartext mode to apply.

  Client protocol policy: automatic `.negotiate` is HTTP/2-eligible with HTTP/1.1 fallback in one
  ALPN handshake and excludes HTTP/3; its ALPN offer never contains `h3`. HTTP/3 is explicit
  opt-in only and is never auto-selected; `.http3` is a typed reserved refusal. There is no silent
  fallback or upgrade between HTTP/2 and HTTP/3, and no Alt-Svc discovery or UDP/QUIC probing at
  this layer. Nothing here opens a socket or reads a clock: the decision is a value, and an
  adapter returns its typed refusal before any carrier work when the preference or scheme cannot
  be served.
-/
import Http.Value

namespace Http.Protocol

/-- What a client asks the adapter to negotiate. `.negotiate` picks the best protocol the
destination and adapter support (HTTP/2 with HTTP/1.1 fallback over TLS in one ALPN handshake,
never HTTP/3); `.http1`, `.http2`, and `.http3` force one protocol and refuse typed when the
adapter does not carry it. `.http3` is the only explicit HTTP/3 opt-in. -/
inductive Preference where
  | negotiate
  | http1
  | http2
  | http3
deriving Repr, BEq, DecidableEq

namespace Preference

/-- Whether `preference` asks the adapter to choose automatically (`.negotiate`).
Automatic negotiation selects HTTP/2 over TLS with HTTP/1.1 fallback in one ALPN handshake (or
the carried cleartext h2c/HTTP/1.1 choice) and never selects HTTP/3. -/
def isAutomatic : Preference → Bool
  | .negotiate => true
  | .http1 | .http2 | .http3 => false

/-- Whether `preference` explicitly opts in to HTTP/3. Only `.http3` does; `.negotiate`,
`.http1`, and `.http2` never select HTTP/3 and no route upgrades HTTP/2 to HTTP/3. -/
def requestsHttp3 : Preference → Bool
  | .http3 => true
  | .negotiate | .http1 | .http2 => false

end Preference

/-- The protocol a plan selected to carry the exchange. -/
inductive Selected where
  | http1
  | http2
  | http3
deriving Repr, BEq, DecidableEq

/-- Whether the destination connection is cleartext or TLS. -/
inductive Security where
  | cleartext
  | tls
deriving Repr, BEq, DecidableEq

/-- How cleartext HTTP/2 is reached on a destination without TLS. -/
inductive H2Cleartext where
  /-- An h2c upgrade of an HTTP/1.1 request. -/
  | upgrade
  /-- A prior-knowledge h2c connection from the first byte. -/
  | priorKnowledge
deriving Repr, BEq, DecidableEq

/-- Why a protocol preference cannot be carried for a destination. -/
inductive Refusal where
  /-- The URL scheme is neither `http` nor `https`. -/
  | unsupportedScheme (scheme : String)
  /-- The adapter does not carry the requested protocol on this security. -/
  | unsupported (preference : Preference) (security : Security)
  /-- The protocol is reserved and no transport implements it. -/
  | reserved (preference : Preference)
deriving Repr, BEq, DecidableEq

/-- The protocols one adapter route carries. Defaults leave only HTTP/1.1 enabled. -/
structure Capabilities where
  http1 : Bool := true
  h2OverTls : Bool := false
  h2cUpgrade : Bool := false
  h2cPriorKnowledge : Bool := false
deriving Repr, BEq

/-- The decision for one destination: the selected protocol, its security, the ALPN offer to hand
to the TLS session, any cleartext h2c mode, and the HTTP/1.1 fallback where the wire mechanism
supports one. -/
structure Plan where
  selected : Selected
  security : Security
  alpn : Array String := #[]
  cleartextH2 : Option H2Cleartext := none
  fallback : Option Selected := none
deriving Repr, BEq

/-- The ALPN offer automatic `.negotiate` negotiation sends in its single `https` handshake:
`["h2", "http/1.1"]` when HTTP/2 over TLS is carried (with HTTP/1.1 fallback), `["http/1.1"]`
when only HTTP/1.1 is carried, and `#[]` when neither is carried. It never contains `"h3"`. -/
def automaticAlpn (caps : Capabilities) : Array String :=
  if caps.h2OverTls then #["h2", "http/1.1"]
  else if caps.http1 then #["http/1.1"]
  else #[]

/-- The security of a destination URL: `http` and `https` (case-insensitive) are carried, and
any other scheme is refused before any carrier work. -/
def securityOfUrl (url : Url) : Except Refusal Security :=
  match url.scheme.toLower with
  | "http" => .ok .cleartext
  | "https" => .ok .tls
  | scheme => .error (.unsupportedScheme scheme)

/-- Decide the protocol for a preference, destination security, and adapter capabilities.

`.http1` selects HTTP/1.1 when carried and offers `http/1.1` over TLS. `.http2` over TLS needs
`h2OverTls` and offers only `h2`; on cleartext it prefers h2c upgrade over prior knowledge.
`.http3` is reserved and always refused as `.error (.reserved .http3)` with no silent fallback.
`.negotiate` picks h2 over TLS with the offer from `automaticAlpn caps` (`["h2", "http/1.1"]`)
and an h1.1 fallback, prefers h2c upgrade then prior knowledge on cleartext, and falls back to
HTTP/1.1 when it is carried. Automatic negotiation never selects or offers `h3`, and no plan
upgrades HTTP/2 to HTTP/3. -/
def decide (preference : Preference) (security : Security)
    (caps : Capabilities) : Except Refusal Plan :=
  match preference, security with
  | .http1, security =>
      if caps.http1 then
        .ok { selected := .http1, security := security
              alpn := if security == .tls then #["http/1.1"] else #[] }
      else
        .error (.unsupported .http1 security)
  | .http2, .tls =>
      if caps.h2OverTls then
        .ok { selected := .http2, security := .tls, alpn := #["h2"] }
      else
        .error (.unsupported .http2 .tls)
  | .http2, .cleartext =>
      if caps.h2cUpgrade then
        .ok { selected := .http2, security := .cleartext
              cleartextH2 := some .upgrade }
      else if caps.h2cPriorKnowledge then
        .ok { selected := .http2, security := .cleartext
              cleartextH2 := some .priorKnowledge }
      else
        .error (.unsupported .http2 .cleartext)
  | .http3, _ => .error (.reserved .http3)
  | .negotiate, .tls =>
      if caps.h2OverTls then
        .ok { selected := .http2, security := .tls
              alpn := automaticAlpn caps, fallback := some .http1 }
      else if caps.http1 then
        .ok { selected := .http1, security := .tls, alpn := automaticAlpn caps }
      else
        .error (.unsupported .negotiate .tls)
  | .negotiate, .cleartext =>
      if caps.h2cUpgrade then
        .ok { selected := .http2, security := .cleartext
              cleartextH2 := some .upgrade, fallback := some .http1 }
      else if caps.h2cPriorKnowledge then
        .ok { selected := .http2, security := .cleartext
              cleartextH2 := some .priorKnowledge }
      else if caps.http1 then
        .ok { selected := .http1, security := .cleartext }
      else
        .error (.unsupported .negotiate .cleartext)

end Http.Protocol
