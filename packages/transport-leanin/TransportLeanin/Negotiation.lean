/-
  Protocol negotiation for the `TransportLeanin` adapter.

  This seam turns a `Config.protocol` preference and a request destination into a pure
  `Http.Protocol.Plan` and applies that plan to the existing routes. This adapter carries
  HTTP/1.1 over `http` and `https`, cleartext h2c prior knowledge, and verified TLS HTTP/2 with
  ALPN `h2` on the pooled/multiplexed client routes; `.http3` is explicit-only and refused typed
  before any carrier work, never auto-selected. The policy is that `.negotiate` is the single
  adaptive H2/H1 ALPN handshake and never offers `h3`; `TransportLeanin.Client` is the TCP/TLS
  HTTP/1.1 and HTTP/2 route while `TransportQuic` is the separate UDP/QUIC explicit HTTP/3 route
  until unified integration. The overall `plan` reports `http2`/`tls` with ALPN `["h2"]` for
  explicit `.http2` on `https`, and `http2`/`tls` with ALPN `["h2", "http/1.1"]` and
  `fallback := some .http1` for
  `.negotiate` on `https` (the pooled/multiplexed backend performs one verified TLS handshake
  offering that list and selects an HTTP/2 actor for `h2` or its bounded HTTP/1.1 TLS pool for
  `http/1.1` or no ALPN); cleartext `.negotiate` and `.http2` select h2c prior knowledge.
  `openStream` and
  `openExchange` wrap the existing HTTP/1.1 routes under `planHttp1`: one-shot `.negotiate` falls
  back to HTTP/1.1 there and cleartext still offers no ALPN extension, so explicit `.http2` on
  `https` stays refused on that route. `planH2c` decides the h2c-only view before any socket.
  Existing routes are unchanged and read only their existing fields, `tlsServerName`, and `tlsAlpn`.
-/
import Http.Protocol
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange

namespace TransportLeanin

namespace Negotiation

open Http

/-- What this adapter carries: HTTP/1.1 over `http` and `https`, HTTP/2 over verified TLS, and
cleartext h2c prior knowledge. -/
def capabilities : Http.Protocol.Capabilities := {
  http1 := true
  h2OverTls := true
  h2cUpgrade := false
  h2cPriorKnowledge := true
}

/-- The HTTP/1.1 route's capabilities: only `http1` is carried, so `.negotiate` falls back to
HTTP/1.1 and explicit `.http2` is refused typed before any carrier work. -/
def http1Capabilities : Http.Protocol.Capabilities := {
  http1 := true
  h2OverTls := false
  h2cUpgrade := false
  h2cPriorKnowledge := false
}

/-- The cleartext h2c prior-knowledge route's capabilities: only `h2cPriorKnowledge` is carried,
so cleartext `.negotiate` and `.http2` select prior knowledge while `.http1`, `https` (including
explicit `.http2`), and `.http3` are refused typed before any socket work. -/
def h2cCapabilities : Http.Protocol.Capabilities := {
  http1 := false
  h2OverTls := false
  h2cUpgrade := false
  h2cPriorKnowledge := true
}

/-- Plan the protocol for a request destination under an explicit set of route capabilities. -/
def planWith (caps : Http.Protocol.Capabilities) (config : Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  match Http.Protocol.securityOfUrl request.url with
  | .error refusal => .error refusal
  | .ok security => Http.Protocol.decide config.protocol security caps

/-- Plan under the adapter's overall capabilities. `.negotiate` on cleartext selects h2c prior
knowledge so callers dispatch to the existing h2c route; `.negotiate` on `https` selects
`http2`/`tls` with ALPN `["h2", "http/1.1"]` and the HTTP/1.1 fallback, which the pooled client
backend resolves by one adaptive handshake, and explicit `.http2` on `https` selects `http2`/`tls`
offering only `h2`. -/
def plan (config : Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  planWith capabilities config request

/-- Plan for the HTTP/1.1 route: `.negotiate` falls back to HTTP/1.1 and explicit `.http2` is
refused typed before any carrier work. -/
def planHttp1 (config : Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  planWith http1Capabilities config request

/-- Plan for the cleartext h2c prior-knowledge route: `.negotiate` and `.http2` on `http`
select h2c; `.http1`, `https`, and `.http3` are refused typed before any socket work. -/
def planH2c (config : Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  planWith h2cCapabilities config request

/-- Apply a plan's ALPN offer to a configuration, leaving every other field unchanged. -/
def configure (config : Config) (plan : Http.Protocol.Plan) : Config :=
  { config with tlsAlpn := plan.alpn }

/-- Plan and configuration in one value, or the typed refusal before any carrier work. -/
def prepare (config : Config) (request : Request) :
    Except Http.Protocol.Refusal (Http.Protocol.Plan × Config) :=
  match plan config request with
  | .error refusal => .error refusal
  | .ok decision => .ok (decision, configure config decision)

/-- Open a response stream under the configured protocol preference.

  The HTTP/1.1 plan is decided first: an unsupported preference or scheme returns `.error
  refusal` inside the result before any carrier or socket work, so `.http3`, explicit `.http2`,
  and unsupported schemes are refused typed before writing. A supported plan calls the existing
  `TransportLeanin.openStream` with the plan's ALPN offer; transport failures stay on the
  `TransportLeanin.Error` channel. -/
def openStream (config : Config) (request : Request) (controls : Controls) :
    EA (Except Http.Protocol.Refusal Stream) :=
  match planHttp1 config request with
  | .error refusal => pure (.error refusal)
  | .ok decision => do
      let stream ← TransportLeanin.openStream (configure config decision) request controls
      pure (.ok stream)

/-- Open an early exchange handle under the configured protocol preference.

  The HTTP/1.1 plan is decided first and an unsupported preference or scheme returns `.error
  refusal` before any carrier or socket work. A supported plan calls the existing
  `TransportLeanin.openExchange` with the plan's ALPN offer; transport failures stay on the
  `TransportLeanin.Error` channel. -/
def openExchange (config : Config) (request : Request) (controls : Controls) :
    EA (Except Http.Protocol.Refusal Exchange) :=
  match planHttp1 config request with
  | .error refusal => pure (.error refusal)
  | .ok decision => do
      let exchange ← TransportLeanin.openExchange (configure config decision) request controls
      pure (.ok exchange)

end Negotiation

end TransportLeanin
