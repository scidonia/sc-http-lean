/-
  Protocol negotiation for the `TransportStd` adapter.

  This seam turns a `Config.protocol` preference and a request destination into a pure
  `Http.Protocol.Plan` and applies that plan to the existing routes. `.negotiate` on `https`
  offers `h2` then `http/1.1` through `TransportStd.exchange`, so the peer's ALPN selection picks
  the one-shot HTTP/2 exchange or falls back to HTTP/1.1. Explicit `.http2` on `https` uses
  `TransportStd.H2Carrier.connect`, which offers only `h2` and refuses any other selection before
  a request byte is written. Cleartext carries HTTP/1.1 only; `.http2` on cleartext and `.http3`
  are refused typed before any socket or carrier work. `.negotiate` is the single adaptive H2/H1
  ALPN handshake and never offers `h3`; `.http3` is explicit-only and refused typed before any
  socket or carrier work, never auto-selected. This adapter is the TCP/TLS HTTP/1.1 and HTTP/2
  route while `TransportQuic` is the separate UDP/QUIC explicit HTTP/3 route until unified
  integration. Existing routes are unchanged and read only their existing fields and `tlsAlpn`;
  callers reach this seam through `TransportStd.Negotiation`.
-/
import Http.Protocol
import TransportStd.Config
import TransportStd.Error
import TransportStd.Exchange

namespace TransportStd

namespace Negotiation

open Http

/-- What this adapter carries: HTTP/1.1 over `http` and `https`, and HTTP/2 over TLS. It has no
cleartext h2c route. -/
def capabilities : Http.Protocol.Capabilities := {
  http1 := true
  h2OverTls := true
  h2cUpgrade := false
  h2cPriorKnowledge := false
}

/-- Plan the protocol for a request destination under the adapter's capabilities. The URL scheme
and preference are decided before any carrier work, and an unsupported preference or scheme
returns a typed refusal. -/
def plan (config : Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  match Http.Protocol.securityOfUrl request.url with
  | .error refusal => .error refusal
  | .ok security => Http.Protocol.decide config.protocol security capabilities

/-- Apply a plan's ALPN offer to a configuration, leaving every other field unchanged. -/
def configure (config : Config) (plan : Http.Protocol.Plan) : Config :=
  { config with tlsAlpn := plan.alpn }

/-- Why negotiation did not open an exchange: a typed preference or scheme refusal, or the
underlying route's own error. -/
inductive Error where
  | refused (refusal : Http.Protocol.Refusal)
  | exchange (error : TransportStd.Error)
  | h2Carrier (error : TransportStd.H2Carrier.ConnectError)
deriving Repr, BEq

/-- The error as one line, preserving each underlying error's own rendering. -/
def Error.toString : Error → String
  | .refused refusal => s!"protocol negotiation refused: {reprStr refusal}"
  | .exchange error => error.toString
  | .h2Carrier error => error.toString

instance : ToString Error := ⟨Error.toString⟩

/-- A successfully opened exchange: either the one-shot HTTP/1.1/h2 exchange handle or the forced
TLS h2 carrier. Both are the existing handles unchanged. -/
inductive Opened where
  | exchange (exchange : TransportStd.Exchange)
  | h2Carrier (carrier : TransportStd.H2Carrier)

/-- Open one exchange under the configured protocol preference.

  The pure plan is decided first: an unsupported scheme or preference returns `.error
  (.refused refusal)` before any socket or carrier call, so nothing is written. Explicit
  `.http2` over TLS drives `TransportStd.H2Carrier.connect` with the plan's `h2`-only offer and
  maps its setup and ALPN refusal unchanged into `Error.h2Carrier`. Every other supported plan
  drives `TransportStd.exchange` with the plan's ALPN offer, so `.negotiate` on `https` offers
  `["h2", "http/1.1"]` and lets the peer select the one-shot h2 exchange or HTTP/1.1 fallback,
  while explicit `.http1` offers only `http/1.1` and cleartext carries HTTP/1.1. -/
def «open» (config : Config) (request : Request) : IO (Except Error Opened) := do
  match plan config request with
  | .error refusal => return .error (.refused refusal)
  | .ok decision => do
      let configured := configure config decision
      if config.protocol == .http2
          && decision.selected == .http2
          && decision.security == .tls then
        match ← TransportStd.H2Carrier.connect configured request with
        | .error error => return .error (.h2Carrier error)
        | .ok carrier => return .ok (Opened.h2Carrier carrier)
      else
        match ← TransportStd.exchange configured request with
        | .error error => return .error (.exchange error)
        | .ok opened => return .ok (Opened.exchange opened)

end Negotiation

end TransportStd
