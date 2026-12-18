/-
  Protocol preference and the pure negotiation decision.

  A client states what protocol it prefers, what security the destination has, and which
  protocols the adapter carries; this module decides the protocol to use and the exact ALPN
  offer or cleartext mode to apply. Nothing here opens a socket or reads a clock: the decision
  is a value, and an adapter returns its typed refusal before any carrier work when the
  preference or scheme cannot be served.
-/
import Http.Value

namespace Http.Protocol

/-- What a client asks the adapter to negotiate. `.negotiate` picks the best protocol the
destination and adapter support; `.http1`, `.http2`, and `.http3` force one protocol and refuse
typed when the adapter does not carry it. -/
inductive Preference where
  | negotiate
  | http1
  | http2
  | http3
deriving Repr, BEq, DecidableEq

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
`.http3` is reserved and always refused. `.negotiate` picks h2 over TLS with the offer
`["h2", "http/1.1"]` and an h1.1 fallback, prefers h2c upgrade then prior knowledge on
cleartext, and falls back to HTTP/1.1 when it is carried. -/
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
              alpn := #["h2", "http/1.1"], fallback := some .http1 }
      else if caps.http1 then
        .ok { selected := .http1, security := .tls, alpn := #["http/1.1"] }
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
