/-
  Pure client destination configuration.

  A destination is keyed by its canonical origin: lowercased scheme and host with the effective
  port, ignoring path and query. Non-http(s) schemes and empty hosts have no origin and are refused
  rather than normalized to a plausible default. `Origin` is canonical by construction: its
  constructor is private, so every public value comes from `Origin.ofUrl?` with readable fields.

  Connection-level security lives here and never on a request: TLS verification is always enabled
  with an optional additional CA bundle and an optional server-name override for SNI and
  peer-certificate verification, a client identity is a certificate and key pair, and
  TLS 1.3 post-handshake authentication is off by default. Retry, redirect and body limits reuse
  the existing policy and wire defaults, and the protocol plan is decided by `Http.Protocol.decide`
  from the destination's strategy and security. The default `.negotiate` preference is HTTP/2-
  eligible with HTTP/1.1 fallback and never requests HTTP/3; only an explicit `.http3` preference
  does, and `protocolPlan` still returns the typed `.reserved .http3` refusal. Nothing here opens
  a connection, probes Alt-Svc, or reads a clock.
-/
import Http.Value
import Http.Policy.Redirect
import Http.Policy.Retry
import Http.Protocol
import Http.Wire.Types

namespace Http.Client

/-- A canonical destination origin: lowercased scheme and host with the effective port. Path and
query do not participate, so subclients or requests to different paths of one authority share it.
Its constructor is private, so every public value comes from `Origin.ofUrl?` and the fields stay
readable. -/
structure Origin where
  private mk ::
  /-- Lowercased URL scheme; only `http` and `https` are keyed. Readable, not externally
  constructible. -/
  scheme : String
  /-- Lowercased URL host; empty hosts are refused. Readable. -/
  host : String
  /-- Effective port: the explicit port, or 80 for `http` / 443 for `https`. Readable. -/
  port : Nat
deriving Repr, BEq, DecidableEq

namespace Origin

/-- Canonical origin of `url`, or `none` for a non-http(s) scheme or an empty host. Path
and query do not participate. Uses `Http.Policy.Redirect.effectivePort` for the default
port and lowercases scheme and host with `String.toLower`. -/
def ofUrl? (url : Url) : Option Origin :=
  let scheme := url.scheme.toLower
  if scheme != "http" && scheme != "https" then none
  else
    let host := url.host.toLower
    if host.isEmpty then none
    else
      match Http.Policy.Redirect.effectivePort url with
      | some port => some { scheme, host, port }
      | none => none

/-- The protocol security of a canonical origin: `https` (compared case-insensitively on the
scheme) is `.tls`, `http` is `.cleartext`. -/
def security (origin : Origin) : Http.Protocol.Security :=
  if origin.scheme.toLower == "https" then .tls else .cleartext

end Origin

/-- Server-certificate trust configuration for a TLS connection. Verification is always
enabled; the only caller input is an optional additional PEM CA bundle. -/
structure Verification where
  /-- PEM CA file added to the platform trust store; `none` trusts platform roots only. -/
  caFile : Option String := none
deriving Repr, BEq, DecidableEq

/-- A client certificate and its matching private key, presented for mTLS when a peer
requests an identity. Both paths are present together by construction. -/
structure ClientIdentity where
  certFile : String
  keyFile : String
deriving Repr, BEq, DecidableEq

/-- Connection-level TLS/mTLS/verification settings. Never per-request. -/
structure TlsConfig where
  verification : Verification := {}
  clientIdentity : Option ClientIdentity := none
  /-- Optional TLS server name used for SNI and peer-certificate verification instead of the URL
  authority. `none` verifies the connection against the URL host as before; the authority still
  names the connection address, origin, redirect/credential policy, and `Host` header. The
  override is a DNS server name and is never resolved. -/
  serverName : Option String := none
  /-- Whether TLS 1.3 post-handshake authentication is offered, default `false`. -/
  postHandshakeAuth : Bool := false
deriving Repr, BEq, DecidableEq

namespace TlsConfig

/-- Whether `name` is a valid DNS server name for `TlsConfig.serverName`: a non-empty ASCII
hostname of dot-separated labels, each 1–63 characters of ASCII letters, digits, or hyphens,
starting and ending with a letter or digit, with a total length of at most 253 bytes, no leading
or trailing dot, and no empty label. Dotted-decimal IPv4 matches the grammar; an IPv6 literal,
whitespace or control characters, non-ASCII text, `_`, `:`, `/`, a leading or trailing hyphen, the
empty string, and an overlong name do not. -/
def validServerName (name : String) : Bool :=
  let isAlnum (c : Char) : Bool :=
    ('A' ≤ c && c ≤ 'Z') || ('a' ≤ c && c ≤ 'z') || ('0' ≤ c && c ≤ '9')
  let validLabel (label : String) : Bool :=
    let chars := label.toList
    let bounded := chars.length ≥ 1 && chars.length ≤ 63
    let edges :=
      match chars.head?, chars.getLast? with
      | some first, some last => isAlnum first && isAlnum last
      | _, _ => false
    bounded && edges && chars.all (fun c => isAlnum c || c == '-')
  !name.isEmpty && name.length ≤ 253 && (name.splitOn ".").all validLabel

end TlsConfig

/-- Pure destination configuration keyed by canonical origin. Its public constructor accepts only
a canonical `Origin` value, since that type cannot be built noncanonically from outside. -/
structure DestinationConfig where
  origin : Origin
  /-- Strategy-level protocol preference; never a per-request field. The default `.negotiate` is
  HTTP/2-eligible with HTTP/1.1 fallback and excludes HTTP/3; only an explicit `.http3` opts in. -/
  protocol : Http.Protocol.Preference := .negotiate
  /-- Connection-level TLS/mTLS/verification config. -/
  tls : TlsConfig := {}
  /-- Retry policy, reusing `Http.Policy.Retry.Policy` defaults. -/
  retry : Http.Policy.Retry.Policy Nat := {}
  /-- Redirect hop limits, reusing `Http.Policy.Redirect.Limits`. -/
  redirectLimits : Http.Policy.Redirect.Limits := {}
  /-- Whole-response body bound in octets. -/
  maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes
deriving Repr, BEq

namespace DestinationConfig

/-- Build a default destination config from `url`'s canonical origin, or `none` when the
URL has no accepted canonical origin. -/
def ofUrl? (url : Url) : Option DestinationConfig :=
  (Origin.ofUrl? url).map fun origin => { origin }

/-- Whether this destination explicitly opts into HTTP/3. Only an explicit `.http3` preference
returns `true`; the default `.negotiate`, `.http1`, and `.http2` return `false` and never open
QUIC or UDP or probe Alt-Svc. `protocolPlan` still refuses `.http3` as `.reserved .http3` until a
unified HTTP/3 client route exists. -/
def requestsHttp3 (config : DestinationConfig) : Bool :=
  Http.Protocol.Preference.requestsHttp3 config.protocol

/-- Decide the protocol plan for this destination from its strategy and the caller's adapter
capabilities through `Http.Protocol.decide` and `Origin.security`. Automatic `.negotiate` plans
exclude HTTP/3, and an explicit `.http3` preference keeps the typed `.reserved .http3` refusal
with no silent fallback. -/
def protocolPlan (config : DestinationConfig) (caps : Http.Protocol.Capabilities)
    : Except Http.Protocol.Refusal Http.Protocol.Plan :=
  Http.Protocol.decide config.protocol (Origin.security config.origin) caps

end DestinationConfig

end Http.Client
