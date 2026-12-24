/-
  Shared per-worker connection backends for `Standalone`, `Client` and `OriginPool` entries.

  A backend is either one HTTP/2 connection actor or a bounded per-worker HTTP/1.1 pool, both
  started on the owning worker's pinned lane through `Runtime.Pinned.start` and retained as a
  `PinnedEntry`. Construction plans the protocol through `Negotiation.plan` and opens no socket;
  the actor opens lazily on the first request. All socket and protocol state stays on the owner
  lane.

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

/-- One per-worker connection/pool backing a standalone client, a multi-worker client's worker
entry or an `OriginPool` entry. -/
inductive Backend where
  | h1 (pool : H1Pool) (entry : LeanIn.Runtime.PinnedEntry Unit)
  | h2 (conn : H2Connection) (entry : LeanIn.Runtime.PinnedEntry Unit)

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
    tlsAlpn := alpn
    protocol := endpoint.connection.protocol }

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

/-- Create a backend for `endpoint` on the owner lane. The protocol is planned first with the
adapter's capabilities; unsupported preferences and schemes return `protocolRefused` before any
socket. Cleartext `.negotiate`/`.http2` select one h2c prior-knowledge actor with no TLS; explicit
`.http2` on `https` selects one verified TLS HTTP/2 actor offering only ALPN `h2`; `.negotiate`
on `https` takes the plan's HTTP/1.1 fallback on the bounded TLS pool; `.http1` uses that pool
unchanged. A zero `recvChunkSize` on the TLS HTTP/2 route is refused typed before connecting. The
owner-lane actor is started with `Runtime.Pinned.start` and retained as a `PinnedEntry`. -/
def Backend.create {cap : Nat} (e : LeanIn.Runtime.Executor cap) (binding : OwnerBinding)
    (endpoint : EndpointConfig) (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Backend) := do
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
                -- `.negotiate` over https takes the HTTP/1.1 TLS fallback on the bounded pool.
                match TransportLeanin.Negotiation.planHttp1 base probe with
                | .error refusal => pure (.error (.protocolRefused refusal))
                | .ok h1Plan => poolBackend e binding endpoint controls h1Plan probe
            | none =>
                if endpoint.connection.recvChunkSize == 0 then
                  pure (.error (.transport (.invalidRecvChunkSize)))
                else
                  let caFile := endpoint.connection.tls.verification.caFile
                  let clientCertFile :=
                    endpoint.connection.tls.clientIdentity.map fun id => id.certFile
                  let clientKeyFile :=
                    endpoint.connection.tls.clientIdentity.map fun id => id.keyFile
                  let conn ← LeanIn.Task.Async.ofIO
                    (H2Connection.create e binding.worker
                      endpoint.origin.host endpoint.origin.port endpoint.connection.resolver
                      endpoint.connection.connectTimeout endpoint.pendingLimit
                      endpoint.drainDeadlineMs endpoint.maxBodyBytes controls
                      (some plan.alpn) caFile clientCertFile clientKeyFile
                      endpoint.connection.recvChunkSize.toNat true)
                  match ← startEntry e (H2Connection.actorLoop e conn) with
                  | .error err => pure (.error err)
                  | .ok entry => pure (.ok (.h2 conn entry))
          else
            let conn ← LeanIn.Task.Async.ofIO
              (H2Connection.create e binding.worker
                endpoint.origin.host endpoint.origin.port endpoint.connection.resolver
                endpoint.connection.connectTimeout endpoint.pendingLimit
                endpoint.drainDeadlineMs endpoint.maxBodyBytes controls)
            match ← startEntry e (H2Connection.actorLoop e conn) with
            | .error err => pure (.error err)
            | .ok entry => pure (.ok (.h2 conn entry))
      | .http1 =>
          poolBackend e binding endpoint controls plan probe
      | .http3 => pure (.error (.protocolRefused (.reserved .http3)))

private def h1Error (pool : H1Pool) (base : Error) : LeanIn.Task.Async Error := do
  if ← LeanIn.Task.Async.ofIO (H1Pool.drainExpired pool) then
    pure .drainDeadline
  else
    pure base

private inductive H1ExchangeOutcome where
  | success (response : Response) (reusable : Bool)
  | failure (error : Error)

/-- Carry one whole request over the backend under `limit`, assembling the response body and
returning the adapter's typed error. `controls` supplies the caller's hooks and clock; each
HTTP/1.1 exchange gets its own stop task from the pool lease. -/
def Backend.runBuffered (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request) (limit : Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match backend with
  | .h2 conn _ =>
      match ← H2Connection.runBuffered conn request limit with
      | .error err => pure (.error err)
      | .ok response =>
          if response.body.size > limit then
            pure (.error (.transport (.protocolFailed (.wire (.bodyTooLarge limit)))))
          else
            pure (.ok response)
  | .h1 pool _ =>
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

/-- Open one raw stream of `kind` over the backend. HTTP/2 serves await-only, duplex,
subscription and streaming streams; streaming emits the final response head before body DATA,
then DATA pieces, optional trailers and end through `StreamHandle.next?`, and with
`retainBody := false` a `.streaming` response is non-retaining (metadata/trailers with an empty
body from `await`, stream credit acknowledged on consumption). HTTP/1.1 serves await-only and
streaming; streaming acquires an `H1Pool` lease, runs `Connection.start ... .keepAlive` on the
owner lane and delivers the head before pulling `Stream.read?` pieces, with keep-alive reuse on
completion and close-on-abandon. HTTP/1.1 `.streaming` is request-body write-first: the rendered
request head and whole body/bodySource are written before the response head is read. HTTP/1.1
refuses `.duplex` and `.subscription` typed before any pool work. -/
def Backend.openStreamRaw (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) (retainBody : Bool := true) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend) := do
  match backend with
  | .h2 conn _ =>
      match ← H2Connection.openStream conn request kind limit retainBody with
      | .error err => pure (.error (.stream (.transport err)))
      | .ok handle =>
          pure (.ok (.h2 conn handle kind limit))
  | .h1 pool _ =>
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

/-- Open one stream of `kind` and wrap its raw handle in the owner-bound public handle. -/
def Backend.openStream (binding : OwnerBinding) (backend : Backend)
    (controls : IO TransportLeanin.Controls) (request : Request)
    (kind : Http.Session.StreamKind) (limit : Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  match ← Backend.openStreamRaw binding backend controls request kind limit with
  | .error failure => pure (.error failure)
  | .ok raw => pure (.ok (mkStreamHandle { binding := binding, backend := .raw raw }))

/-- Close a backend actor: drain admitted work up to the configured deadline, close its
connections and settle the retained pinned entry. -/
def Backend.close (binding : OwnerBinding) : Backend →
    LeanIn.Task.Async (Except Error (Option Error))
  | .h1 pool entry => do
      match ← H1Pool.close pool with
      | .error err => pure (.error err)
      | .ok closeError? => do
          let _ ← cancelEntry entry (IO.userError "client closed")
          let _ ← binding.runAsync (awaitEntry entry)
          pure (.ok closeError?)
  | .h2 conn entry => do
      match ← H2Connection.close conn with
      | .error err => pure (.error err)
      | .ok closeError? => do
          let _ ← cancelEntry entry (IO.userError "client closed")
          let _ ← binding.runAsync (awaitEntry entry)
          pure (.ok closeError?)

end TransportLeanin.Client.Internal
