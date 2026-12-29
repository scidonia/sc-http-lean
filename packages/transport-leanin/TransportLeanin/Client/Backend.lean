/-
  Shared per-worker connection backends for `Standalone`, `Client` and `OriginPool` entries.

  A backend is either one HTTP/2 connection actor or a bounded per-worker HTTP/1.1 pool, or the
  adaptive HTTPS `.negotiate` state that selects one of them from a single verified TLS ALPN
  handshake: `h2` adopts the already-handshaked connection as the first HTTP/2 episode, while
  `http/1.1` or no ALPN seeds the bounded H1 pool with that connection. Both are started on the
  owning worker's pinned lane through `Runtime.Pinned.start` and retained as a `PinnedEntry`.
  Construction plans the protocol through `Negotiation.plan` and opens no socket; the actor and,
  for an adaptive backend, the first negotiation open lazily on the first request. All socket and
  protocol state stays on the owner lane; a selected protocol never falls back to the other.
  The client protocol policy is `.negotiate` as the single adaptive H2/H1 ALPN handshake that
  never offers `h3`; `.http3` is explicit-only and refused typed before any socket or pool work;
  `TransportLeanin.Client` is the TCP/TLS HTTP/1.1 and HTTP/2 route while `TransportQuic` is the
  separate UDP/QUIC explicit HTTP/3 route until unified integration.

  HTTP/1.1 `.streaming` is request-body write-first: `Connection.start` writes the rendered
  request head and the whole request body or `bodySource` before the response head is read, so
  HTTP/1.1 does not interleave request-body streaming with response streaming; `.duplex` stays
  refused typed before any pool work. A completed `.streaming` exchange returns its carrier to
  the H1 pool when `Connection.reusable?` allows it, and an abandoned or failed one closes its
  carrier instead.
-/
import Http.Client.Config
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Wire.BodyAccumulator
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange
import TransportLeanin.Negotiation
import TransportLeanin.Client.Error
import TransportLeanin.Client.Connection
import TransportLeanin.Client.Runtime
import TransportLeanin.Client.H1Pool
import TransportLeanin.Client.H2Connection
import TransportLeanin.Client.Stream

namespace TransportLeanin.Client.Internal

open Http

/-- One selected protocol backend of an adaptive HTTPS `.negotiate` entry: the HTTP/1.1 pool or
the HTTP/2 connection actor with its pinned entry. -/
inductive SelectedBackend where
  | h1 (pool : H1Pool) (entry : LeanIn.Runtime.PinnedEntry Unit)
  | h2 (conn : H2Connection) (entry : LeanIn.Runtime.PinnedEntry Unit)

/-- In-flight negotiation latch and cached selection of an adaptive backend. -/
inductive AdaptiveSelection where
  | idle
  | negotiating (latch : Latch SelectedBackend)
  | selected (backend : SelectedBackend)

/-- Lifecycle phase of an adaptive backend. -/
inductive AdaptivePhase where
  | open
  | closing
  | closed

/-- Guarded state of an adaptive backend: the single-flight first negotiation, the cached selected
backend, and the close waiters. -/
structure AdaptiveState where
  phase : AdaptivePhase := .open
  selection : AdaptiveSelection := .idle
  closeWaiters : Array (Latch (Option Error)) := #[]
  closeError? : Option Error := none

/-- One adaptive HTTPS `.negotiate` backend: the endpoint and plan used for its single verified
TLS handshake, the fixed HTTP/1.1 pool configuration for later pool slots, the owner binding and
controls, and the guarded selection state. -/
structure AdaptiveBackend where
  binding : OwnerBinding
  endpoint : EndpointConfig
  controls : IO TransportLeanin.Controls
  plan : Http.Protocol.Plan
  h1Plan : Http.Protocol.Plan
  push : LeanIn.Task.Item → BaseIO Unit
  state : Std.Mutex AdaptiveState

/-- One per-worker connection/pool backing a standalone client, a multi-worker client's worker
entry or an `OriginPool` entry. -/
inductive Backend where
  | h1 (pool : H1Pool) (entry : LeanIn.Runtime.PinnedEntry Unit)
  | h2 (conn : H2Connection) (entry : LeanIn.Runtime.PinnedEntry Unit)
  | adaptive (state : AdaptiveBackend)

/-- The origin's URL for planning and connecting. -/
def originUrl (origin : Http.Client.Origin) : Url :=
  { scheme := origin.scheme, host := origin.host, port := some origin.port, path := "/" }

/-- Build the adapter exchange configuration for one connection endpoint. -/
def exchangeConfigFor (endpoint : EndpointConfig) (alpn : Array String) :
    TransportLeanin.Config :=
  { limits := endpoint.connection.limits
    recvChunkSize := endpoint.connection.recvChunkSize
    connectTimeout := endpoint.connection.connectTimeout
    clientKind := .pinned
    resolver := endpoint.connection.resolver
    caFile := endpoint.connection.tls.verification.caFile
    tlsClientCertFile := endpoint.connection.tls.clientIdentity.map fun id => id.certFile
    tlsClientKeyFile := endpoint.connection.tls.clientIdentity.map fun id => id.keyFile
    tlsServerName := endpoint.connection.tls.serverName
    tlsAlpn := alpn
    protocol := endpoint.connection.protocol }

/-- Validate the endpoint's HTTP/2 receive-window configuration for an H2-capable plan. -/
private def validateH2ReceiveWindow (endpoint : EndpointConfig) : Except Error Unit :=
  match endpoint.connection.h2ReceiveWindow.validate with
  | .ok () => .ok ()
  | .error detail => .error (.invalidH2ReceiveWindow detail)

/-- Whether the endpoint's TLS server-name override is acceptable for its security: an `https`
origin with a configured override requires `Http.Client.TlsConfig.validServerName`; `http` origins
and `none` pass. -/
private def validTlsServerName (endpoint : EndpointConfig) : Bool :=
  match endpoint.connection.tls.serverName with
  | none => true
  | some name =>
      endpoint.origin.security != .tls || Http.Client.TlsConfig.validServerName name

private def poolBackend {cap : Nat} (e : LeanIn.Runtime.Executor cap) (binding : OwnerBinding)
    (endpoint : EndpointConfig) (controls : IO TransportLeanin.Controls)
    (plan : Http.Protocol.Plan) (probe : Request) : LeanIn.Task.Async (Except Error Backend) := do
  let connectConfig :=
    TransportLeanin.Negotiation.configure (exchangeConfigFor endpoint #[]) plan
  let pool ← LeanIn.Task.Async.ofIO
    (H1Pool.create connectConfig probe controls endpoint.maxConnections
      endpoint.pendingLimit endpoint.drainDeadlineMs
      (LeanIn.Runtime.sharedPush e) binding)
  match ← startEntry e (H1Pool.actorLoop pool) with
  | .error err => pure (.error err)
  | .ok entry => pure (.ok (.h1 pool entry))

/-- Create a backend for `endpoint` on the owner lane. An `https` origin with a configured server
name override that fails `Http.Client.TlsConfig.validServerName` returns
`.transport (.tlsFailed .setup)` before any socket or backend is constructed. The protocol is
planned first with the adapter's capabilities; unsupported preferences and schemes return
`protocolRefused` before any socket. Cleartext `.negotiate`/`.http2` select one h2c
prior-knowledge actor with no TLS; explicit `.http2` on `https` selects one verified TLS HTTP/2
actor offering only ALPN `h2`; `.negotiate` on `https` builds the adaptive state whose first
request performs one verified TLS handshake offering `["h2", "http/1.1"]` and selects H2 (`h2`)
or the seeded bounded H1 TLS pool (`http/1.1` or no ALPN); `.http1` uses that H1 TLS pool
unchanged. A zero `recvChunkSize` on the explicit TLS HTTP/2 route is refused typed before
connecting, while on the adaptive route it is refused typed on first use. The owner-lane actor is
started with `Runtime.Pinned.start` and retained as a `PinnedEntry`. -/
def Backend.create {cap : Nat} (e : LeanIn.Runtime.Executor cap) (binding : OwnerBinding)
    (endpoint : EndpointConfig) (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Backend) := do
  if !validTlsServerName endpoint then
    pure (.error (.transport (.tlsFailed .setup)))
  else
    let probeUrl := originUrl endpoint.origin
    let probe : Request := { method := .get, url := probeUrl }
    let base := exchangeConfigFor endpoint #[]
    match TransportLeanin.Negotiation.plan base probe with
    | .error refusal => pure (.error (.protocolRefused refusal))
    | .ok plan =>
        match plan.selected with
        | .http2 =>
            if plan.security == .tls then
              match plan.fallback with
              | some _ =>
                  -- `.negotiate` over https: single adaptive handshake selecting H2 or seeded H1.
                  match TransportLeanin.Negotiation.planHttp1 base probe with
                  | .error refusal => pure (.error (.protocolRefused refusal))
                  | .ok h1Plan =>
                      match validateH2ReceiveWindow endpoint with
                      | .error error => pure (.error error)
                      | .ok () =>
                          let state ← LeanIn.Task.Async.ofIO (Std.Mutex.new ({} : AdaptiveState))
                          pure (.ok (.adaptive {
                            binding := binding
                            endpoint := endpoint
                            controls := controls
                            plan := plan
                            h1Plan := h1Plan
                            push := LeanIn.Runtime.sharedPush e
                            state := state }))
              | none =>
                  if endpoint.connection.recvChunkSize == 0 then
                    pure (.error (.transport (.invalidRecvChunkSize)))
                  else
                    match validateH2ReceiveWindow endpoint with
                    | .error error => pure (.error error)
                    | .ok () =>
                        let caFile := endpoint.connection.tls.verification.caFile
                        let clientCertFile :=
                          endpoint.connection.tls.clientIdentity.map fun id => id.certFile
                        let clientKeyFile :=
                          endpoint.connection.tls.clientIdentity.map fun id => id.keyFile
                        let tlsServerName := endpoint.connection.tls.serverName
                        let conn ← LeanIn.Task.Async.ofIO
                          (H2Connection.create e binding.worker
                            endpoint.origin.host endpoint.origin.port endpoint.connection.resolver
                            endpoint.connection.connectTimeout endpoint.pendingLimit
                            endpoint.drainDeadlineMs endpoint.maxBodyBytes controls
                            (some plan.alpn) caFile clientCertFile clientKeyFile
                            endpoint.connection.recvChunkSize.toNat true tlsServerName
                            endpoint.connection.h2ReceiveWindow)
                        match ← startEntry e (H2Connection.actorLoop e conn) with
                        | .error err => pure (.error err)
                        | .ok entry => pure (.ok (.h2 conn entry))
            else
              match validateH2ReceiveWindow endpoint with
              | .error error => pure (.error error)
              | .ok () =>
                  let conn ← LeanIn.Task.Async.ofIO
                    (H2Connection.create e binding.worker
                      endpoint.origin.host endpoint.origin.port endpoint.connection.resolver
                      endpoint.connection.connectTimeout endpoint.pendingLimit
                      endpoint.drainDeadlineMs endpoint.maxBodyBytes controls
                      (receiveWindow := endpoint.connection.h2ReceiveWindow))
                  match ← startEntry e (H2Connection.actorLoop e conn) with
                  | .error err => pure (.error err)
                  | .ok entry => pure (.ok (.h2 conn entry))
        | .http1 =>
            poolBackend e binding endpoint controls plan probe
        | .http3 => pure (.error (.protocolRefused (.reserved .http3)))

/-- The protocol a destination's plan fixes before any handshake. An explicit protocol and
cleartext h2c prior knowledge are known up front; the adaptive HTTPS `.negotiate` handshake has
no protocol until the backend caches its selection, so its hint is `none`. -/
def fixedPlanProtocolHint (endpoint : EndpointConfig) : Option Http.Protocol.Selected :=
  let probe : Request := { method := .get, url := originUrl endpoint.origin }
  let base := exchangeConfigFor endpoint #[]
  match TransportLeanin.Negotiation.plan base probe with
  | .error _ => none
  | .ok plan =>
      if plan.security == .tls && plan.selected == .http2 && plan.fallback.isSome then
        none
      else
        some plan.selected

/-- Read the cached selected protocol of a backend without negotiating or mutating its state. -/
def Backend.protocolHint (backend : Backend) : IO (Option Http.Protocol.Selected) := do
  match backend with
  | .h1 _ _ => pure (some .http1)
  | .h2 _ _ => pure (some .http2)
  | .adaptive adaptiveBackend =>
      adaptiveBackend.state.atomically do
        match (← get).selection with
        | .selected (.h1 _ _) => pure (some .http1)
        | .selected (.h2 _ _) => pure (some .http2)
        | _ => pure none

/-! ## Adaptive first negotiation -/

private inductive AdaptiveEnsureDecision where
  | ready (backend : SelectedBackend)
  | reject (error : Error)
  | wait (latch : Latch SelectedBackend)
  | negotiate (latch : Latch SelectedBackend)

private def negotiateAdaptiveOnOwner (adaptive : AdaptiveBackend) :
    LeanIn.Task.Async (Except Error SelectedBackend) := do
  let probeUrl := originUrl adaptive.endpoint.origin
  let probe : Request := { method := .get, url := probeUrl }
  let connectConfig :=
    TransportLeanin.Negotiation.configure (exchangeConfigFor adaptive.endpoint #[]) adaptive.plan
  let h1Config :=
    TransportLeanin.Negotiation.configure (exchangeConfigFor adaptive.endpoint #[]) adaptive.h1Plan
  let actorControls ← LeanIn.Task.Async.ofIO adaptive.controls
  let handshakeOutcome ←
    TransportLeanin.Internal.adaptiveConnect connectConfig probe actorControls
  match handshakeOutcome with
  | .error error => pure (.error (errorOfTransportError error))
  | .ok outcome =>
      match adaptive.binding.executor with
      | ⟨_, e⟩ =>
          match outcome with
          | .h2 seed =>
              let conn ← LeanIn.Task.Async.ofIO
                (H2Connection.createAdopted e adaptive.binding.worker
                  adaptive.endpoint.origin.host adaptive.endpoint.origin.port
                  adaptive.endpoint.connection.resolver
                  adaptive.endpoint.connection.connectTimeout adaptive.endpoint.pendingLimit
                  adaptive.endpoint.drainDeadlineMs adaptive.endpoint.maxBodyBytes
                  adaptive.controls
                  adaptive.endpoint.connection.tls.verification.caFile
                  (adaptive.endpoint.connection.tls.clientIdentity.map fun id => id.certFile)
                  (adaptive.endpoint.connection.tls.clientIdentity.map fun id => id.keyFile)
                  seed adaptive.endpoint.connection.tls.serverName
                  adaptive.endpoint.connection.h2ReceiveWindow)
              match ← startEntry e (H2Connection.actorLoop e conn) with
              | .error err =>
                  let _ ← LeanIn.Net.Tcp.PinnedClient.close seed.client
                  LeanIn.Task.Async.ofIO (Tls.Session.free seed.session)
                  pure (.error err)
              | .ok entry => pure (.ok (.h2 conn entry))
          | .h1 connection =>
              let pool ← LeanIn.Task.Async.ofIO
                (H1Pool.createSeeded h1Config probe adaptive.controls connection
                  adaptive.endpoint.maxConnections adaptive.endpoint.pendingLimit
                  adaptive.endpoint.drainDeadlineMs adaptive.push adaptive.binding)
              match ← startEntry e (H1Pool.actorLoop pool) with
              | .error err =>
                  let _ ← TransportLeanin.Connection.close connection
                  pure (.error err)
              | .ok entry => pure (.ok (.h1 pool entry))

/-- Perform the adaptive first negotiation on the backend's owner lane with a freshly minted
owner context, so the handshake's pinned connect, the adopted or seeded connection, and the
started actor all carry the owner worker's lane identity rather than the caller's possibly
shared or resumed context. -/
private def negotiateAdaptive (adaptive : AdaptiveBackend) :
    LeanIn.Task.Async (Except Error SelectedBackend) :=
  adaptive.binding.runAsync (negotiateAdaptiveOnOwner adaptive)

/-- Resolve the adaptive backend's selection on the owner lane, single-flight: the first caller
performs one verified TLS handshake and all concurrent first callers wait on its latch and share
its outcome. A selected backend is cached; a failed negotiation returns to idle so a later
request retries one fresh negotiation. Closing or closed state refuses new work typed
`closing`/`closed`. -/
private def adaptiveEnsure (adaptive : AdaptiveBackend) :
    LeanIn.Task.Async (Except Error SelectedBackend) := do
  let decision ← LeanIn.Task.Async.ofIO (α := AdaptiveEnsureDecision) do
    adaptive.state.atomically do
      let st ← get
      match st.phase with
      | .closing => pure (.reject .closing)
      | .closed => pure (.reject .closed)
      | .open =>
          match st.selection with
          | .selected backend => pure (.ready backend)
          | .negotiating latch => pure (.wait latch)
          | .idle =>
              let latch ← Latch.new (α := SelectedBackend)
              set { st with selection := .negotiating latch }
              pure (.negotiate latch)
  match decision with
  | .reject error => pure (.error error)
  | .ready backend => pure (.ok backend)
  | .wait latch => latch.await
  | .negotiate latch =>
      let outcome ← negotiateAdaptive adaptive
      LeanIn.Task.Async.ofIO do
        adaptive.state.atomically do
          let st ← get
          let selection :=
            match outcome with
            | .ok backend => AdaptiveSelection.selected backend
            | .error _ => AdaptiveSelection.idle
          set { st with selection := selection }
      LeanIn.Task.Async.ofIO (Latch.resolve latch adaptive.push outcome)
      pure outcome

private inductive AdaptiveCloseDecision where
  | already (result : Except Error (Option Error))
  | wait (latch : Latch (Option Error))
  | closeSelected (backend : SelectedBackend)
  | awaitNegotiation (latch : Latch SelectedBackend)

private def finishAdaptiveClose (adaptive : AdaptiveBackend)
    (result : Except Error (Option Error)) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  let waiters ← LeanIn.Task.Async.ofIO do
    adaptive.state.atomically do
      let st ← get
      let waiters := st.closeWaiters
      set { st with
        phase := .closed
        closeWaiters := #[]
        closeError? :=
          match result with
          | .error error => some error
          | .ok _ => none }
      pure waiters
  LeanIn.Task.Async.ofIO do
    for waiter in waiters.toList do
      Latch.resolve waiter adaptive.push result
  pure result

private def h1Error (pool : H1Pool) (base : Error) : LeanIn.Task.Async Error := do
  if ← LeanIn.Task.Async.ofIO (H1Pool.drainExpired pool) then
    pure .drainDeadline
  else
    pure base

private inductive H1ExchangeOutcome where
  | success (response : Response) (reusable : Bool)
  | failure (error : Error)

private def runBufferedH1 (binding : OwnerBinding) (pool : H1Pool)
    (controls : IO TransportLeanin.Controls) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match ← H1Pool.acquire pool with
  | .error err => pure (.error err)
  | .ok lease =>
      let exchange : LeanIn.Task.Async H1ExchangeOutcome := do
        let baseControls ← LeanIn.Task.Async.ofIO controls
        let exControls : TransportLeanin.Controls :=
          { baseControls with stop := lease.stop }
        match ← TransportLeanin.Connection.start lease.connection request
            exControls .keepAlive with
        | .error terr => pure (.failure (errorOfTransportError terr))
        | .ok (.error cerr) => pure (.failure (errorOfConnectionError cerr))
        | .ok (.ok stream) =>
            match ← drainStream (fun action => action) stream
                (Http.Wire.BodyAccumulator.bounded limit) with
            | .error err =>
                let _ ← TransportLeanin.Stream.close stream
                pure (.failure err)
            | .ok response =>
                let reusableRes ← TransportLeanin.Connection.reusable? lease.connection
                let reusable :=
                  match reusableRes with
                  | .ok value => value
                  | .error _ => false
                pure (.success response reusable)
      match ← binding.runAsync exchange with
      | .failure err => do
          let _ ← H1Pool.release pool lease false
          pure (.error (← h1Error pool err))
      | .success response reusable => do
          let _ ← H1Pool.release pool lease reusable
          pure (.ok response)

private def runBufferedH2 (conn : H2Connection) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match ← H2Connection.runBuffered conn request limit with
  | .error err => pure (.error err)
  | .ok response =>
      if response.body.size > limit then
        pure (.error (.transport (.protocolFailed (.wire (.bodyTooLarge limit)))))
      else
        pure (.ok response)

/-- Carry one whole request over one selected protocol backend under `limit`. -/
private def runBufferedSelected (binding : OwnerBinding) (backend : SelectedBackend)
    (controls : IO TransportLeanin.Controls) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match backend with
  | .h2 conn _ => runBufferedH2 conn request limit
  | .h1 pool _ => runBufferedH1 binding pool controls request limit

/-- Carry one whole request over one non-adaptive backend under `limit`. -/
private def runBufferedDispatch (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match backend with
  | .h2 conn _ => runBufferedH2 conn request limit
  | .h1 pool _ => runBufferedH1 binding pool controls request limit
  | .adaptive _ => pure (.error .closed)

/-- Carry one whole request over the backend under `limit`, assembling the response body and
returning the adapter's typed error. `controls` supplies the caller's hooks and clock; each
HTTP/1.1 exchange gets its own stop task from the pool lease. An adaptive backend resolves its
single verified ALPN selection first and then dispatches to the selected protocol. -/
def Backend.runBuffered (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match backend with
  | Backend.adaptive state =>
      match ← adaptiveEnsure state with
      | .error err => pure (.error err)
      | .ok selected => runBufferedSelected binding selected controls request limit
  | _ => runBufferedDispatch binding backend controls request limit

private def openStreamRawH2 (conn : H2Connection) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool)
    (coalesceChunkSize : Option Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend) := do
  match ← H2Connection.openStream conn request kind limit retainBody coalesceChunkSize with
  | .error err => pure (.error (.stream (.transport err)))
  | .ok handle =>
      pure (.ok (.h2 conn handle kind limit))

private def openStreamRawH1 (binding : OwnerBinding) (pool : H1Pool)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend) := do
  match kind with
  | .awaitOnly | .streaming =>
      match ← H1Pool.acquire pool with
      | .error err => pure (.error (.stream (.transport err)))
      | .ok lease =>
          let baseControls ← LeanIn.Task.Async.ofIO controls
          let exControls : TransportLeanin.Controls :=
            { baseControls with stop := lease.stop }
          match ← binding.runAsync
              (TransportLeanin.Connection.start lease.connection request
                exControls .keepAlive) with
          | .error terr => do
              let _ ← H1Pool.release pool lease false
              let mapped := errorOfTransportError terr
              pure (.error (.stream (.transport (← h1Error pool mapped))))
          | .ok (.error cerr) => do
              let _ ← H1Pool.release pool lease false
              let mapped := errorOfConnectionError cerr
              pure (.error (.stream (.transport (← h1Error pool mapped))))
          | .ok (.ok stream) => do
              let state ← LeanIn.Task.Async.ofIO (Std.Mutex.new ({
                stream? := some stream
                lease := lease
                head := stream.response
                streaming := kind == .streaming
                completed := false
                released := false
                result? := none
                failure? := none } : HandleState))
              pure (.ok (.h1 pool state limit))
  | other => pure (.error (.refusal (.unsupportedKind other)))

private def openStreamRawSelected (binding : OwnerBinding) (backend : SelectedBackend)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool)
    (coalesceChunkSize : Option Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend) := do
  match backend with
  | .h2 conn _ => openStreamRawH2 conn request kind limit retainBody coalesceChunkSize
  | .h1 pool _ => openStreamRawH1 binding pool controls request kind limit

private def openStreamRawDispatch (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool)
    (coalesceChunkSize : Option Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend) := do
  match backend with
  | .h2 conn _ => openStreamRawH2 conn request kind limit retainBody coalesceChunkSize
  | .h1 pool _ => openStreamRawH1 binding pool controls request kind limit
  | .adaptive _ => pure (.error (.stream (.transport .closed)))

/-- Open one raw stream of `kind` over the backend. HTTP/2 serves await-only, duplex,
subscription and streaming streams; streaming emits the final response head before body DATA,
then DATA pieces, optional trailers and end through `StreamHandle.next?`, and with
`retainBody := false` a `.streaming` response is non-retaining (metadata/trailers with an empty
body from `await`, stream credit acknowledged on consumption). On HTTP/2 `.streaming`,
`coalesceChunkSize := some n` with `n > 0` coalesces already-queued consecutive DATA events up
to `n` payload octets at pop time; HTTP/1.1 and other kinds ignore it. HTTP/1.1 serves await-only and
streaming; streaming acquires an `H1Pool` lease, runs `Connection.start ... .keepAlive` on the
owner lane and delivers the head before pulling `Stream.read?` pieces, with keep-alive reuse on
completion and close-on-abandon. HTTP/1.1 `.streaming` is request-body write-first: the rendered
request head and whole body/bodySource are written before the response head is read. HTTP/1.1
refuses `.duplex` and `.subscription` typed before any pool work. An adaptive backend resolves its
single verified ALPN selection first and dispatches to the selected protocol. -/
def Backend.openStreamRaw (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool := true)
    (coalesceChunkSize : Option Nat := none) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend) := do
  match backend with
  | Backend.adaptive state =>
      match ← adaptiveEnsure state with
      | .error err => pure (.error (.stream (.transport err)))
      | .ok selected =>
          openStreamRawSelected binding selected controls request kind limit retainBody
            coalesceChunkSize
  | _ =>
      openStreamRawDispatch binding backend controls request kind limit retainBody
        coalesceChunkSize

/-- Open one stream of `kind` and wrap its raw handle in the owner-bound public handle. -/
def Backend.openStream (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  match ← Backend.openStreamRaw binding backend controls request kind limit with
  | .error failure => pure (.error failure)
  | .ok raw => pure (.ok (mkStreamHandle { binding := binding, backend := .raw raw }))

private def closeH1 (binding : OwnerBinding) (pool : H1Pool)
    (entry : LeanIn.Runtime.PinnedEntry Unit) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  match ← H1Pool.close pool with
  | .error err => pure (.error err)
  | .ok closeError? => do
      let _ ← cancelEntry entry (IO.userError "client closed")
      let _ ← binding.runAsync (awaitEntry entry)
      pure (.ok closeError?)

private def closeH2 (binding : OwnerBinding) (conn : H2Connection)
    (entry : LeanIn.Runtime.PinnedEntry Unit) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  match ← H2Connection.close conn with
  | .error err => pure (.error err)
  | .ok closeError? => do
      let _ ← cancelEntry entry (IO.userError "client closed")
      let _ ← binding.runAsync (awaitEntry entry)
      pure (.ok closeError?)

private def closeBackendSelected (binding : OwnerBinding) (backend : SelectedBackend) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  match backend with
  | .h1 pool entry => closeH1 binding pool entry
  | .h2 conn entry => closeH2 binding conn entry

private def closeAdaptive (binding : OwnerBinding) (adaptive : AdaptiveBackend) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  let decision ← LeanIn.Task.Async.ofIO (α := AdaptiveCloseDecision) do
    adaptive.state.atomically do
      let st ← get
      match st.phase with
      | .closed =>
          let result : Except Error (Option Error) :=
            match st.closeError? with
            | some error => .error error
            | none => .ok none
          pure (.already result)
      | .closing =>
          let latch ← Latch.new (α := Option Error)
          set { st with closeWaiters := st.closeWaiters.push latch }
          pure (.wait latch)
      | .open =>
          match st.selection with
          | .idle =>
              set { st with phase := .closed }
              pure (.already (.ok none))
          | .selected backend =>
              let latch ← Latch.new (α := Option Error)
              set { st with
                phase := .closing
                selection := .idle
                closeWaiters := st.closeWaiters.push latch }
              pure (.closeSelected backend)
          | .negotiating latch =>
              let closeLatch ← Latch.new (α := Option Error)
              set { st with
                phase := .closing
                closeWaiters := st.closeWaiters.push closeLatch }
              pure (.awaitNegotiation latch)
  match decision with
  | .already result => pure result
  | .wait latch => latch.await
  | .closeSelected backend => do
      let result ← closeBackendSelected binding backend
      finishAdaptiveClose adaptive result
  | .awaitNegotiation latch => do
      let _ ← latch.await
      let selected? ← LeanIn.Task.Async.ofIO (α := Option SelectedBackend) do
        adaptive.state.atomically do
          let st ← get
          match st.selection with
          | .selected backend =>
              set { st with selection := .idle }
              pure (some backend)
          | _ => pure none
      let result ←
        match selected? with
        | some backend => closeBackendSelected binding backend
        | none => pure (.ok none)
      finishAdaptiveClose adaptive result

/-- Close a backend actor: drain admitted work up to the configured deadline, close its
connections and settle the retained pinned entry. An adaptive backend marks itself closing, lets an
in-flight first negotiation settle, closes the selected backend (or the unconsumed H2 seed inside
it if no stream adopted it), and is idempotent. -/
def Backend.close (binding : OwnerBinding) : Backend →
    LeanIn.Task.Async (Except Error (Option Error))
  | .h1 pool entry => closeH1 binding pool entry
  | .h2 conn entry => closeH2 binding conn entry
  | Backend.adaptive state => closeAdaptive binding state

end TransportLeanin.Client.Internal
