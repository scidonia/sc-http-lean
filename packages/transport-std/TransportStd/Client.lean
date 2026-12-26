/-
  A standalone-shaped client for the `TransportStd` adapter.

  One `Client` owns one lazy, serialized, reusable HTTP/1.1 connection to a canonical
  destination origin. Construction runs the pure negotiation plan with HTTP/1.1-only
  capabilities, so an unsupported preference or scheme returns a typed refusal before any socket
  work; `.negotiate` over `https` plans HTTP/1.1 with the `["http/1.1"]` ALPN offer, and explicit
  `.http2` or `.http3` is refused typed. A successful plan derives the adapter configuration
  (including TLS verification, the server-name override, client identity, post-handshake
  authentication, ALPN and protocol) from `DestinationConfig` and builds the existing
  `TransportStd.pooledCarrier`, opening no
  connection until the first run.

  `Client.run` binds the request to the configured destination origin before any connection or
  write: an unresolved URL reports `Error.unresolvedDestination` and a different canonical origin
  reports `Error.foreignOrigin`. It drives `Http.Session.Session.runWithBodyLimit` over the
  single serialized connection so the shared session keeps its defaults/profile header merge,
  redirect policy, per-attempt and per-hop signer hooks, retry policy, and bounded body route
  through the carrier's `exchangeBounded?`. Every exchange is serialized behind the client state
  mutex: the connection is opened only when needed, retained after a reusable response, and closed
  and dropped when it is no longer reusable or the exchange failed; a clean close preserves the
  exchange outcome while a non-clean close reports the typed teardown error. A same-origin
  redirect hop is followed within the destination's redirect limits and each hop is rechecked
  against the destination and signed afresh; a cross-origin hop is refused typed before any
  connection or write. The body bound is always the destination's `maxBodyBytes`, with no
  fallback to the legacy unbounded route.

  `Client.close` is idempotent: it marks the client closed, closes any retained connection through
  the carrier and returns that close note or failure, and later runs report `Error.closed` before
  any connection or write. `Client.newPerWorker` always returns `Error.perWorkerUnsupported`
  without opening a socket. This surface has no per-worker map, no owner-lane capability, no
  `OriginPool`, no streaming route and no source-body route; the package root remains unchanged
  and callers import `TransportStd.Client` directly. The module imports no `LeanIn` or owner-lane
  type.
-/
import Http.Client.Config
import Http.Client.Profile
import Http.Client.Signer
import Http.Session
import Http.Session.Pool
import Http.Value
import TransportStd.Cancel
import TransportStd.Config
import TransportStd.Error
import TransportStd.Exchange
import TransportStd.Pool

namespace TransportStd
namespace Client

open Http

/-- Why the standalone client did not construct or carry an exchange. -/
inductive Error where
  /-- The destination protocol preference or scheme was refused before any socket work. -/
  | protocolRefused (refusal : Http.Protocol.Refusal)
  /-- The request URL has no canonical `http`/`https` origin. -/
  | unresolvedDestination (url : Http.Url)
  /-- The request or a redirect hop differs from the client's configured destination origin. -/
  | foreignOrigin (expected actual : Http.Client.Origin)
  /-- The client was closed before the request could be sent. -/
  | closed
  /-- Per-worker client acquisition is unsupported on `TransportStd`. -/
  | perWorkerUnsupported
  /-- The carrier cannot enforce the selected response-body bound. -/
  | cannotEnforceBodyBound
  /-- The adapter's own typed exchange error. -/
  | transport (error : TransportStd.Error)
deriving Repr, BEq

/-- The error as one line, preserving the adapter's own rendering for transport errors. -/
def Error.toString : Error → String
  | .protocolRefused refusal => s!"protocol negotiation refused: {reprStr refusal}"
  | .unresolvedDestination url =>
      s!"unresolved destination: {url.render}"
  | .foreignOrigin expected actual =>
      s!"foreign origin: expected {expected.scheme}://{expected.host}:{expected.port}, got {actual.scheme}://{actual.host}:{actual.port}"
  | .closed => "the client is closed"
  | .perWorkerUnsupported => "per-worker clients are not supported by TransportStd"
  | .cannotEnforceBodyBound => "the carrier cannot enforce a response-body bound"
  | .transport error => error.toString

instance : ToString Error := ⟨Error.toString⟩

/-- What one standalone client is configured with: its canonical destination (including TLS,
retry, redirect and body limits), the adapter engine settings, and the session's profile, signer
and timestamp hooks. -/
structure Config where
  /-- Canonical origin, protocol preference, connection-level TLS/mTLS/verification, retry
  policy, redirect limits and whole-response body bound. -/
  destination : Http.Client.DestinationConfig
  /-- The head and trailer bounds the engine enforces while decoding a response. -/
  limits : Http.Wire.Limits := {}
  /-- The most bytes one parked read asks the socket for. -/
  recvChunkSize : UInt64 := 65536
  /-- The exchange-wide deadline. -/
  deadline : Option Std.Time.Millisecond.Offset := none
  /-- The budget for establishing the carrier. -/
  connectTimeout : Option Std.Time.Millisecond.Offset := none
  /-- The cancellation handle a caller fires. -/
  cancel : Option Cancel := none
  /-- Profile defaults/auth/overrides applied per attempt and hop. -/
  profile : Option Http.Client.Profile := none
  /-- Request signer run per attempt and hop. -/
  signer : Option Http.Client.RequestSigner := none
  /-- Injected timestamp source for `SignerContext.timestampMs`. -/
  now : IO Nat := pure 0

/-- The protocols the reusable standalone connection shape carries: HTTP/1.1 only. -/
def capabilities : Http.Protocol.Capabilities := { http1 := true }

/-- Decide the protocol plan for `config`'s destination under this client's capabilities. Pure:
no socket is opened and no clock is read. -/
def plan (config : Config) : Except Http.Protocol.Refusal Http.Protocol.Plan :=
  config.destination.protocolPlan capabilities

/-- The client's mutable connection state: at most one retained connection, plus the closed
flag. Guarded by the client's mutex so acquisition, exchange, reuse and close are serialized. -/
private structure State where
  connection : Option Connection := none
  closed : Bool := false

/-- The private implementation behind `Client`: its configured destination and adapter settings,
its carrier over `Connection`, and its serialized connection/closed state. -/
private structure Impl where
  config : Config
  transportConfig : TransportStd.Config
  carrier : Http.Session.Pool.Carrier Connection TransportStd.Error
  state : Std.Mutex State

/-- The private parameterised wrapper through which `Client` is exposed opaquely. -/
private structure ClientSpec where
  ty : Type
  ofImpl : Impl → ty
  toImpl : ty → Impl

private def clientSpecImpl : ClientSpec where
  ty := Impl
  ofImpl := id
  toImpl := id

private opaque clientSpec : ClientSpec := clientSpecImpl

/-- One standalone client for a canonical destination origin. The type is opaque: no public
constructor, field, eliminator or recursor reaches the configuration, carrier or connection
state, and every value comes from `Client.new` or `Client.newPerWorker`. -/
def Client : Type := clientSpec.ty

private def Client.ofImpl (impl : Impl) : Client := clientSpec.ofImpl impl

private def Client.toImpl (client : Client) : Impl := clientSpec.toImpl client

/-- Build a standalone client for `config`. The protocol plan is decided first; a refusal is
returned as `Error.protocolRefused` before any socket is allocated. On success the adapter
configuration is derived from the destination's TLS settings and plan ALPN, the carrier is
constructed, and the empty state is allocated with no connection opened and no clock read. -/
def Client.new (config : Config) : IO (Except Error Client) := do
  match plan config with
  | .error refusal => pure (.error (.protocolRefused refusal))
  | .ok decision => do
      let transportConfig : TransportStd.Config := {
        limits := config.limits
        recvChunkSize := config.recvChunkSize
        deadline := config.deadline
        connectTimeout := config.connectTimeout
        cancel := config.cancel
        tlsCaFile := config.destination.tls.verification.caFile
        tlsServerName := config.destination.tls.serverName
        tlsClientCertFile := config.destination.tls.clientIdentity.map (·.certFile)
        tlsClientKeyFile := config.destination.tls.clientIdentity.map (·.keyFile)
        tlsPostHandshakeAuth := config.destination.tls.postHandshakeAuth
        tlsAlpn := decision.alpn
        protocol := config.destination.protocol }
      let state ← Std.Mutex.new ({} : State)
      let carrier := TransportStd.pooledCarrier transportConfig
      pure (.ok (Client.ofImpl {
        config := config
        transportConfig := transportConfig
        carrier := carrier
        state := state }))

/-- Acquire a per-worker client. Always refused typed on `TransportStd`: no owner-lane
capability exists in this adapter and no socket is opened. -/
def Client.newPerWorker (config : Config) : IO (Except Error Client) :=
  let _ := config
  pure (.error .perWorkerUnsupported)

/-- Classify a client error for the session's retry policy: resolve, connect, send and receive
failures, and a wire protocol failure where the peer closed before any response head
(`headIncomplete`), are retryable; every other error is permanent. -/
private def classifyError : Error → Http.Session.RetryClass
  | .transport (.resolveFailed _) => .retryable
  | .transport (.connectFailed _) => .retryable
  | .transport (.sendFailed _) => .retryable
  | .transport (.receiveFailed _) => .retryable
  | .transport (.protocolFailed (.wire .headIncomplete)) => .retryable
  | _ => .permanent

/-- Carry one exchange over `connection`, using the bounded carrier route when `limit?` is
present and the legacy buffered route otherwise, and map the carrier's typed failure into this
client's error channel. -/
private def exchangeOnConnection (client : Client) (connection : Connection)
    (limit? : Option Nat) (request : Request) : IO (Except Error Response) := do
  let carrier := (Client.toImpl client).carrier
  match limit? with
  | none =>
      match ← carrier.exchange connection request with
      | .ok response => pure (.ok response)
      | .error error => pure (.error (.transport error))
  | some limit =>
      match carrier.exchangeBounded? with
      | none => pure (.error .cannotEnforceBodyBound)
      | some bounded =>
          match ← bounded limit connection request with
          | .ok response => pure (.ok response)
          | .error (.error error) => pure (.error (.transport error))
          | .error .cannotEnforceBodyBound => pure (.error .cannotEnforceBodyBound)

/-- Run one exchange over `connection` and decide its reuse disposition. A response whose
carrier remains reusable keeps the connection; a failure or a non-reusable response closes the
connection through the carrier and reports that it should be dropped. A clean close preserves
the exchange outcome; a non-clean close returns `.error (.transport closeError)` with the
connection dropped. -/
private def exchangeAndSettle (client : Client) (connection : Connection)
    (limit? : Option Nat) (request : Request) :
    IO (Except Error Response × Bool) := do
  let outcome ← exchangeOnConnection client connection limit? request
  let carrier := (Client.toImpl client).carrier
  let reusable ←
    match outcome with
    | .error _ => pure false
    | .ok _ =>
        match ← carrier.reusable? connection with
        | .ok true => pure true
        | .ok false => pure false
        | .error _ => pure false
  if reusable then
    pure (outcome, true)
  else do
    match ← carrier.close connection with
    | none => pure (outcome, false)
    | some closeError => pure (.error (.transport closeError), false)

/-- Send one exchange over the client's single connection, serialized by the client state mutex.
The request origin is rechecked before the lock so a redirect hop to a foreign origin is refused
typed before any acquisition or write. Under the lock: a closed client returns `Error.closed`; a
missing connection is acquired lazily; the exchange runs on that one connection; the carrier's
reuse probe decides whether the connection is kept or closed and dropped. -/
private def sendWithin (client : Client) (limit? : Option Nat) (request : Request) :
    IO (Except Error Response) := do
  let impl := Client.toImpl client
  match Http.Client.Origin.ofUrl? request.url with
  | none => pure (.error (.unresolvedDestination request.url))
  | some actual =>
      if actual != impl.config.destination.origin then
        pure (.error (.foreignOrigin impl.config.destination.origin actual))
      else
        match limit?, impl.carrier.exchangeBounded? with
        | some _, none => pure (.error .cannotEnforceBodyBound)
        | _, _ =>
            impl.state.atomically do
              let state ← get
              if state.closed then
                pure (.error .closed)
              else
                match state.connection with
                | some connection =>
                    let (outcome, keep) ←
                      exchangeAndSettle client connection limit? request
                    if keep then
                      set { state with connection := some connection }
                    else
                      set { state with connection := none }
                    pure outcome
                | none =>
                    match ← impl.carrier.acquire request with
                    | .error error => pure (.error (.transport error))
                    | .ok connection =>
                        let (outcome, keep) ←
                          exchangeAndSettle client connection limit? request
                        if keep then
                          set { state with connection := some connection }
                        else
                          set { state with connection := none }
                        pure outcome

/-- Send `request` through the standalone client: preflight its canonical origin against the
configured destination, then drive `Http.Session.Session.runWithBodyLimit` with the destination's
retry policy, redirect limits and body bound, the configured profile, signer and timestamp hooks,
and the serialized single connection as the transport. -/
def Client.run (client : Client) (request : Request) :
    IO (Except (Http.Session.Failure Error) Response) := do
  let impl := Client.toImpl client
  match Http.Client.Origin.ofUrl? request.url with
  | none =>
      pure (.error (.transport (.unresolvedDestination request.url)))
  | some actual =>
      if actual != impl.config.destination.origin then
        pure (.error (.transport
          (.foreignOrigin impl.config.destination.origin actual)))
      else do
        let transport : Http.Session.Transport Error := {
          send := fun request => sendWithin client none request
          sendBounded? := some fun limit request => do
            match ← sendWithin client (some limit) request with
            | .ok response => pure (.ok response)
            | .error error => pure (.error (.error error))
          openStream? := none
          openStreamPolicy? := none }
        let session : Http.Session.Session Error := {
          config := {
            classify := classifyError
            policy := impl.config.destination.retry
            profile := impl.config.profile
            signer := impl.config.signer
            now := impl.config.now }
          transport := transport
          redirectLimits := impl.config.destination.redirectLimits }
        match ← Http.Session.Session.runWithBodyLimit session request
            impl.config.destination.maxBodyBytes with
        | .ok response => pure (.ok response)
        | .error (.error failure) => pure (.error failure)
        | .error .cannotEnforceBodyBound =>
            pure (.error (.transport .cannotEnforceBodyBound))

/-- Close the client idempotently. Under the state mutex the closed flag is set and any retained
connection is closed through the carrier; the carrier's close note or failure is returned as
`some`, while a clean close and any repeated close return `none`. A later `Client.run` reports
`Error.closed` before any connection or write. -/
def Client.close (client : Client) : IO (Option Error) :=
  let impl := Client.toImpl client
  impl.state.atomically do
    let state ← get
    if state.closed then
      pure none
    else
      set { state with closed := true, connection := none }
      match state.connection with
      | none => pure none
      | some connection =>
          match ← impl.carrier.close connection with
          | none => pure none
          | some error => pure (some (.transport error))

end Client
end TransportStd
