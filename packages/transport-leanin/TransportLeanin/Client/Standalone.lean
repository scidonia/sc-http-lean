/-
  Worker-bound standalone client over the LeanIn adapter.

  A `Standalone` value is bound to the owner worker that constructed it. Its operations are
  `LeanIn.Task.Async` operations that observe `Async.currentOwnerLane?` before touching the
  pool or a live stream handle, refusing an absent lane (`unboundContext`), a lane of another
  executor (`wrongExecutor`) and another worker of the same executor (`wrongWorker`). Live
  stream handles are owner-bound in the same way; their operations refuse with the policy
  refusal vocabulary before touching the adapter.

  This slice carries the HTTP/1.1 path: construction plans the destination under HTTP/1.1
  capabilities (`Negotiation.planHttp1`), unsupported preferences and schemes return typed
  `protocolRefused` before any socket, and `.http2` selection is refused until the HTTP/2 actor
  is wired. The bounded HTTP/1.1 pool is per-standalone (no registry, no shared entry): two
  standalones keep independent connections. `run` is one keep-alive HTTP/1.1 exchange assembled
  under the destination's body bound; `openStream` serves the await-only kind and refuses other
  kinds typed. Retry, redirect, profile and signer policy are wired with the multi-worker session
  in the later slice.
-/
import Http.Client.Config
import Http.Client.Profile
import Http.Client.Signer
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
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange
import TransportLeanin.Negotiation
import TransportLeanin.Client.Error
import TransportLeanin.Client.Config
import TransportLeanin.Client.Runtime
import TransportLeanin.Client.H1Pool

namespace TransportLeanin.Client

open Http

namespace Standalone

/-- Configuration of one worker-bound standalone client. -/
structure Config where
  /-- Canonical destination: origin, protocol preference, TLS security and body bound. -/
  destination : Http.Client.DestinationConfig
  /-- Wire head and trailer limits. -/
  limits : Http.Wire.Limits := {}
  /-- The most plaintext bytes one TLS read asks for. -/
  recvChunkSize : UInt64 := 65536
  /-- The total connect budget. -/
  connectTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 10000
  /-- The host resolver for the pinned carrier. -/
  resolver : LeanIn.Net.Resolver := LeanIn.Net.Resolver.default
  /-- The most HTTP/1.1 connections this standalone lazily grows to on its owner lane. -/
  maxConnections : Nat := 1
  /-- The bounded pending queue length. -/
  pendingLimit : Nat := 64
  /-- The finite drain deadline in milliseconds. -/
  drainDeadlineMs : Nat := 5000
  /-- Optional defaults/profile view applied per attempt and hop. -/
  profile : Option Http.Client.Profile := none
  /-- Optional request signer. -/
  signer : Option Http.Client.RequestSigner := none
  /-- Injected timestamp source for the signer context. -/
  now : IO Nat := pure 0

end Standalone

private def originUrl (origin : Http.Client.Origin) : Url :=
  { scheme := origin.scheme, host := origin.host, port := some origin.port, path := "/" }

private def exchangeConfig (config : TransportLeanin.Client.Standalone.Config)
    (alpn : Array String) : TransportLeanin.Config :=
  { limits := config.limits
    recvChunkSize := config.recvChunkSize
    connectTimeout := config.connectTimeout
    clientKind := .pinned
    resolver := config.resolver
    caFile := config.destination.tls.verification.caFile
    tlsClientCertFile := config.destination.tls.clientIdentity.map (fun id => id.certFile)
    tlsClientKeyFile := config.destination.tls.clientIdentity.map (fun id => id.keyFile)
    tlsAlpn := alpn
    protocol := config.destination.protocol }

private def checkRequestDestination (config : TransportLeanin.Client.Standalone.Config)
    (request : Request) : Except Error Http.Client.Origin :=
  match Http.Client.Origin.ofUrl? request.url with
  | none => .error (.unresolvedDestination request.url)
  | some actual =>
      if actual == config.destination.origin then
        .ok actual
      else
        .error (.wrongDestination config.destination.origin actual)

private partial def drainStream
    (run : {β : Type} → LeanIn.Task.Async β → LeanIn.Task.Async β)
    (stream : TransportLeanin.Stream)
    (acc : Http.Wire.BodyAccumulator) :
    LeanIn.Task.Async (Except Error Response) := do
  match ← run (TransportLeanin.Stream.read? stream) with
  | .error err => pure (.error (Internal.errorOfTransportError err))
  | .ok none =>
      pure (.ok {
        version := stream.response.version
        status := stream.response.status
        headers := stream.response.headers
        body := acc.body })
  | .ok (some (.data bytes)) =>
      match acc.add bytes with
      | .error wireError =>
          pure (.error (.transport (.protocolFailed (.wire wireError))))
      | .ok next => drainStream run stream next
  | .ok (some (.trailers _)) => drainStream run stream acc

private structure StandaloneImpl where
  binding : Internal.OwnerBinding
  config : TransportLeanin.Client.Standalone.Config
  pool : Internal.H1Pool
  entry : LeanIn.Runtime.PinnedEntry Unit
  controls : IO TransportLeanin.Controls
  closed : Std.Mutex Bool

private structure StandaloneSpec where
  ty : Type
  ofImpl : StandaloneImpl → ty
  toImpl : ty → StandaloneImpl

private def standaloneSpecImpl : StandaloneSpec where
  ty := StandaloneImpl
  ofImpl := id
  toImpl := id

private opaque standaloneSpec : StandaloneSpec := standaloneSpecImpl

/-- A worker-bound standalone client. The type is opaque: no public constructor, field or
eliminator reaches its configuration, pool or retained pinned entry. -/
def Standalone : Type := standaloneSpec.ty

private def mkStandalone (impl : StandaloneImpl) : Standalone := standaloneSpec.ofImpl impl

private def standaloneImpl (s : Standalone) : StandaloneImpl := standaloneSpec.toImpl s

private def implIsClosed (impl : StandaloneImpl) : IO Bool :=
  impl.closed.atomically do
    pure (← get)

private def markClosed (impl : StandaloneImpl) : IO Unit :=
  impl.closed.atomically do
    set (true : Bool)

/-! ## Live owner-bound stream handle -/

private structure HandleState where
  stream? : Option TransportLeanin.Stream
  lease : Internal.Lease
  head : StreamResponse
  completed : Bool := false
  released : Bool := false
  result? : Option Response := none
  failure? : Option Error := none

private structure HandleImpl where
  binding : Internal.OwnerBinding
  pool : Internal.H1Pool
  state : Std.Mutex HandleState
  limit : Nat

private structure HandleSpec where
  ty : Type
  ofImpl : HandleImpl → ty
  toImpl : ty → HandleImpl

private def handleSpecImpl : HandleSpec where
  ty := HandleImpl
  ofImpl := id
  toImpl := id

private opaque handleSpec : HandleSpec := handleSpecImpl

/-- An owner-bound live stream handle. -/
def StreamHandle : Type := handleSpec.ty

private def mkStreamHandle (impl : HandleImpl) : StreamHandle := handleSpec.ofImpl impl

private def handleImpl (handle : StreamHandle) : HandleImpl := handleSpec.toImpl handle

namespace Standalone

/-- Construct a standalone client bound to the current owner lane of executor `e`. The protocol
plan is decided first with HTTP/1.1-only capabilities; unsupported preferences and schemes
return `protocolRefused` before any socket. The owner-lane actor is started with
`Runtime.Pinned.start` and retained as a `PinnedEntry`. -/
def new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Standalone) := do
  match ← Internal.bindOwner e with
  | .error err => pure (.error err)
  | .ok binding =>
      let probeUrl := originUrl config.destination.origin
      let probe : Request := { method := .get, url := probeUrl }
      let base := exchangeConfig config #[]
      match TransportLeanin.Negotiation.planHttp1 base probe with
      | .error refusal => pure (.error (.protocolRefused refusal))
      | .ok plan =>
          let connectConfig := TransportLeanin.Negotiation.configure base plan
          let pool ← LeanIn.Task.Async.ofIO
            (Internal.H1Pool.create connectConfig probe controls config.maxConnections
              config.pendingLimit (LeanIn.Runtime.sharedPush e) binding)
          match ← Internal.startEntry e (Internal.H1Pool.actorLoop pool) with
          | .error err => pure (.error err)
          | .ok entry =>
              let closed ← LeanIn.Task.Async.ofIO (Std.Mutex.new (false : Bool))
              pure (.ok (mkStandalone {
                binding := binding
                config := config
                pool := pool
                entry := entry
                controls := controls
                closed := closed }))

/-- Carry one request over the standalone's HTTP/1.1 pool. The caller's task must run on the
owner lane; a foreign or absent lane returns typed refusals before any pool or socket work. -/
def run (s : Standalone) (request : Request) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let impl := standaloneImpl s
  match ← Internal.checkOwner impl.binding with
  | .error err => pure (.error (.transport err))
  | .ok _ =>
      let closed ← LeanIn.Task.Async.ofIO (implIsClosed impl)
      if closed then
        pure (.error (.transport .closed))
      else
        match checkRequestDestination impl.config request with
        | .error err => pure (.error (.transport err))
        | .ok _ =>
            match ← Internal.H1Pool.acquire impl.pool with
            | .error err => pure (.error (.transport err))
            | .ok lease =>
                let baseControls ← LeanIn.Task.Async.ofIO impl.controls
                let exControls : TransportLeanin.Controls :=
                  { baseControls with stop := lease.stop }
                match ← impl.binding.runAsync
                    (TransportLeanin.Connection.start lease.connection request
                      exControls .keepAlive) with
                | .error terr => do
                    let _ ← Internal.H1Pool.release impl.pool lease false
                    pure (.error (.transport (Internal.errorOfTransportError terr)))
                | .ok (.error cerr) => do
                    let _ ← Internal.H1Pool.release impl.pool lease false
                    pure (.error (.transport (Internal.errorOfConnectionError cerr)))
                | .ok (.ok stream) => do
                    let limit := impl.config.destination.maxBodyBytes
                    match ← drainStream impl.binding.runAsync stream
                        (Http.Wire.BodyAccumulator.bounded limit) with
                    | .error err => do
                        let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
                        let _ ← Internal.H1Pool.release impl.pool lease false
                        pure (.error (.transport err))
                    | .ok response => do
                        let reusableRes ← impl.binding.runAsync
                          (TransportLeanin.Connection.reusable? lease.connection)
                        let reusable :=
                          match reusableRes with
                          | .ok value => value
                          | .error _ => false
                        let _ ← Internal.H1Pool.release impl.pool lease reusable
                        pure (.ok response)

/-- Open an await-only response stream on the standalone's HTTP/1.1 pool. The returned handle is
bound to the opening owner lane; other kinds are refused typed before any pool work. -/
def openStream (s : Standalone) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let impl := standaloneImpl s
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match kind with
      | .awaitOnly =>
          let closed ← LeanIn.Task.Async.ofIO (implIsClosed impl)
          if closed then
            pure (.error (.stream (.transport .closed)))
          else
            match checkRequestDestination impl.config request with
            | .error err => pure (.error (.stream (.transport err)))
            | .ok _ =>
                match ← Internal.H1Pool.acquire impl.pool with
                | .error err => pure (.error (.stream (.transport err)))
                | .ok lease =>
                    let baseControls ← LeanIn.Task.Async.ofIO impl.controls
                    let exControls : TransportLeanin.Controls :=
                      { baseControls with stop := lease.stop }
                    match ← impl.binding.runAsync
                        (TransportLeanin.Connection.start lease.connection request
                          exControls .keepAlive) with
                    | .error terr => do
                        let _ ← Internal.H1Pool.release impl.pool lease false
                        pure (.error (.stream (.transport
                          (Internal.errorOfTransportError terr))))
                    | .ok (.error cerr) => do
                        let _ ← Internal.H1Pool.release impl.pool lease false
                        pure (.error (.stream (.transport
                          (Internal.errorOfConnectionError cerr))))
                    | .ok (.ok stream) => do
                        let state ← LeanIn.Task.Async.ofIO (Std.Mutex.new ({
                          stream? := some stream
                          lease := lease
                          head := stream.response
                          completed := false
                          released := false
                          result? := none
                          failure? := none } : HandleState))
                        let limit := options.maxBodyBytes.getD impl.config.destination.maxBodyBytes
                        pure (.ok (mkStreamHandle {
                          binding := impl.binding
                          pool := impl.pool
                          state := state
                          limit := limit }))
      | other => pure (.error (.refusal (.unsupportedKind other)))

/-- Close the standalone: owner-lane only, refuses queued work with `closing`, drains active
leases, closes the pool's connections and cancels its pinned actor. Idempotent. -/
def close (s : Standalone) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  let impl := standaloneImpl s
  match ← Internal.checkOwner impl.binding with
  | .error err => pure (.error err)
  | .ok _ =>
      let already ← LeanIn.Task.Async.ofIO (implIsClosed impl)
      if already then
        pure (.ok none)
      else
        match ← Internal.H1Pool.close impl.pool with
        | .error err => pure (.error err)
        | .ok closeError? => do
            let _ ← Internal.cancelEntry impl.entry (IO.userError "client closed")
            let _ ← impl.binding.runAsync (Internal.awaitEntry impl.entry)
            LeanIn.Task.Async.ofIO (markClosed impl)
            pure (.ok closeError?)

end Standalone

namespace StreamHandle

/-- Report the stream identifier, or `none` when the transport exposes none. Owner-checked. -/
def streamId? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) (Option UInt32)) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () => pure (.ok none)

/-- Await-only streams never consult the incremental surface. Owner-checked. -/
def next? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () => pure (.ok none)

/-- Wait for the stream's terminal response, draining its body under the handle's body bound.
Owner-checked before touching the stream. -/
def await (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      let st ← LeanIn.Task.Async.ofIO (impl.state.atomically do pure (← get))
      match st.result? with
      | some response => pure (.ok response)
      | none =>
          match st.failure? with
          | some err => pure (.error (.stream (.transport err)))
          | none =>
              match st.stream? with
              | none =>
                  if st.completed then
                    pure (.ok { version := st.head.version, status := st.head.status,
                                headers := st.head.headers, body := ByteArray.empty })
                  else
                    pure (.error (.stream (.transport .closed)))
              | some stream =>
                  match ← drainStream impl.binding.runAsync stream
                      (Http.Wire.BodyAccumulator.bounded impl.limit) with
                  | .error err => do
                      let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
                      let _ ← Internal.H1Pool.release impl.pool st.lease false
                      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
                        let cur ← get
                        set { cur with completed := true, released := true,
                                       stream? := none, failure? := some err })
                      pure (.error (.stream (.transport err)))
                  | .ok response => do
                      let reusableRes ← impl.binding.runAsync
                        (TransportLeanin.Connection.reusable? st.lease.connection)
                      let reusable :=
                        match reusableRes with
                        | .ok value => value
                        | .error _ => false
                      let _ ← Internal.H1Pool.release impl.pool st.lease reusable
                      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
                        let cur ← get
                        set { cur with completed := true, released := true,
                                       stream? := none, result? := some response })
                      pure (.ok response)

/-- Complete the client side of the stream. Owner-checked. -/
def complete (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () => pure (.ok ())

private def cancelCore (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := handleImpl handle
  let st ← LeanIn.Task.Async.ofIO (impl.state.atomically do pure (← get))
  match st.stream? with
  | some stream => do
      let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
      let _ ← Internal.H1Pool.release impl.pool st.lease false
      let _ ← LeanIn.Task.Async.ofIO (impl.state.atomically do
        let cur ← get
        set { cur with completed := true, released := true, stream? := none })
      pure (.ok ())
  | none => pure (.ok ())

/-- Cancel the stream, closing its connection when the stream is live. Owner-checked first. -/
def cancel (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () => cancelCore handle

/-- Deliver the deadline signal, closing the stream when live. Owner-checked first. -/
def deadline (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () => cancelCore handle

end StreamHandle

end TransportLeanin.Client
