/-
  Worker-bound standalone client over the LeanIn adapter.

  A `Standalone` value is bound to the owner worker that constructed it. Its operations are
  `LeanIn.Task.Async` operations that observe `Async.currentOwnerLane?` before touching the
  pool, connection actor or a live stream handle, refusing an absent lane (`unboundContext`), a
  lane of another executor (`wrongExecutor`) and another worker of the same executor
  (`wrongWorker`). Live stream handles are owner-bound in the same way; their operations refuse
  with the policy refusal vocabulary before touching the adapter.

  Construction decides the per-destination protocol through `Negotiation.plan` before any
  socket: cleartext `.negotiate` and `.http2` select one h2c prior-knowledge connection actor,
  `.http1` and `https` negotiate select the bounded HTTP/1.1 pool, and explicit `.http2` on
  `https`, `.http3` and unsupported schemes return typed `protocolRefused`. The selection belongs
  to this standalone instance only, never to a global cache, and two standalones of one origin
  keep independent connections.

  HTTP/1.1 serves await-only streams as in the first slice. HTTP/2 serves await-only, duplex and
  subscription streams through one connection actor per standalone: await-only streams return a
  response, duplex and subscription handles pull incremental response pieces with `next?`.
  `run` is a bounded exchange assembled under the destination's body bound.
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
import TransportLeanin.Client.H2Connection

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

private inductive StandaloneBackend where
  | h1 (pool : Internal.H1Pool) (entry : LeanIn.Runtime.PinnedEntry Unit)
  | h2 (conn : Internal.H2Connection) (entry : LeanIn.Runtime.PinnedEntry Unit)

private structure StandaloneImpl where
  binding : Internal.OwnerBinding
  config : TransportLeanin.Client.Standalone.Config
  backend : StandaloneBackend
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
eliminator reaches its configuration, pool, connection actor or retained pinned entry. -/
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

private inductive HandleBackend where
  | h1 (pool : Internal.H1Pool) (state : Std.Mutex HandleState) (limit : Nat)
  | h2 (conn : Internal.H2Connection) (handleId : Nat)
      (kind : Http.Session.StreamKind) (limit : Nat)

private structure HandleImpl where
  binding : Internal.OwnerBinding
  backend : HandleBackend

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
is planned first with the adapter's capabilities; unsupported preferences and schemes return
`protocolRefused` before any socket. The owner-lane actor is started with `Runtime.Pinned.start`
and retained as a `PinnedEntry`. -/
def new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Standalone) := do
  match ← Internal.bindOwner e with
  | .error err => pure (.error err)
  | .ok binding =>
      let probeUrl := originUrl config.destination.origin
      let probe : Request := { method := .get, url := probeUrl }
      let base := exchangeConfig config #[]
      match TransportLeanin.Negotiation.plan base probe with
      | .error refusal => pure (.error (.protocolRefused refusal))
      | .ok plan =>
          match plan.selected with
          | .http2 =>
              let conn ← LeanIn.Task.Async.ofIO
                (Internal.H2Connection.create e binding.worker
                  config.destination.origin.host
                  config.destination.origin.port config.resolver config.connectTimeout
                  config.pendingLimit config.drainDeadlineMs
                  config.destination.maxBodyBytes controls)
              match ← Internal.startEntry e (Internal.H2Connection.actorLoop e conn) with
              | .error err => pure (.error err)
              | .ok entry =>
                  let closed ← LeanIn.Task.Async.ofIO (Std.Mutex.new (false : Bool))
                  pure (.ok (mkStandalone {
                    binding := binding
                    config := config
                    backend := .h2 conn entry
                    controls := controls
                    closed := closed }))
          | .http1 =>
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
                    backend := .h1 pool entry
                    controls := controls
                    closed := closed }))
          | .http3 => pure (.error (.protocolRefused (.reserved .http3)))

/-- Carry one request over the standalone's connection. The caller's task must run on the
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
            match impl.backend with
            | .h2 conn _ =>
                match ← Internal.H2Connection.runBuffered conn request
                    impl.config.destination.maxBodyBytes with
                | .error err => pure (.error (.transport err))
                | .ok response =>
                    let limit := impl.config.destination.maxBodyBytes
                    if response.body.size > limit then
                      pure (.error (.transport
                        (.transport (.protocolFailed (.wire (.bodyTooLarge limit))))))
                    else
                      pure (.ok response)
            | .h1 pool _ =>
                match ← Internal.H1Pool.acquire pool with
                | .error err => pure (.error (.transport err))
                | .ok lease =>
                    let baseControls ← LeanIn.Task.Async.ofIO impl.controls
                    let exControls : TransportLeanin.Controls :=
                      { baseControls with stop := lease.stop }
                    match ← impl.binding.runAsync
                        (TransportLeanin.Connection.start lease.connection request
                          exControls .keepAlive) with
                    | .error terr => do
                        let _ ← Internal.H1Pool.release pool lease false
                        pure (.error (.transport (Internal.errorOfTransportError terr)))
                    | .ok (.error cerr) => do
                        let _ ← Internal.H1Pool.release pool lease false
                        pure (.error (.transport (Internal.errorOfConnectionError cerr)))
                    | .ok (.ok stream) => do
                        let limit := impl.config.destination.maxBodyBytes
                        match ← drainStream impl.binding.runAsync stream
                            (Http.Wire.BodyAccumulator.bounded limit) with
                        | .error err => do
                            let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
                            let _ ← Internal.H1Pool.release pool lease false
                            pure (.error (.transport err))
                        | .ok response => do
                            let reusableRes ← impl.binding.runAsync
                              (TransportLeanin.Connection.reusable? lease.connection)
                            let reusable :=
                              match reusableRes with
                              | .ok value => value
                              | .error _ => false
                            let _ ← Internal.H1Pool.release pool lease reusable
                            pure (.ok response)

/-- Open a response stream on the standalone's connection. The returned handle is bound to the
opening owner lane; HTTP/1.1 serves await-only streams and refuses other kinds typed before any
pool work; HTTP/2 serves await-only, duplex and subscription streams. -/
def openStream (s : Standalone) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let impl := standaloneImpl s
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      let closed ← LeanIn.Task.Async.ofIO (implIsClosed impl)
      if closed then
        pure (.error (.stream (.transport .closed)))
      else
        match checkRequestDestination impl.config request with
        | .error err => pure (.error (.stream (.transport err)))
        | .ok _ =>
            match impl.backend with
            | .h2 conn _ =>
                let limit :=
                  options.maxBodyBytes.getD impl.config.destination.maxBodyBytes
                match ← Internal.H2Connection.openStream conn request kind limit with
                | .error err => pure (.error (.stream (.transport err)))
                | .ok handleId =>
                    pure (.ok (mkStreamHandle {
                      binding := impl.binding
                      backend := .h2 conn handleId kind limit }))
            | .h1 pool _ =>
                match kind with
                | .awaitOnly =>
                    match ← Internal.H1Pool.acquire pool with
                    | .error err => pure (.error (.stream (.transport err)))
                    | .ok lease =>
                        let baseControls ← LeanIn.Task.Async.ofIO impl.controls
                        let exControls : TransportLeanin.Controls :=
                          { baseControls with stop := lease.stop }
                        match ← impl.binding.runAsync
                            (TransportLeanin.Connection.start lease.connection request
                              exControls .keepAlive) with
                        | .error terr => do
                            let _ ← Internal.H1Pool.release pool lease false
                            pure (.error (.stream (.transport
                              (Internal.errorOfTransportError terr))))
                        | .ok (.error cerr) => do
                            let _ ← Internal.H1Pool.release pool lease false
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
                            let limit :=
                              options.maxBodyBytes.getD impl.config.destination.maxBodyBytes
                            pure (.ok (mkStreamHandle {
                              binding := impl.binding
                              backend := .h1 pool state limit }))
                | other => pure (.error (.refusal (.unsupportedKind other)))

/-- Close the standalone: owner-lane only, refuses queued work with `closing`, drains active
work up to the configured deadline, closes the connection(s) and cancels its pinned actor.
Idempotent. -/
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
        match impl.backend with
        | .h1 pool entry =>
            match ← Internal.H1Pool.close pool with
            | .error err => pure (.error err)
            | .ok closeError? => do
                let _ ← Internal.cancelEntry entry (IO.userError "client closed")
                let _ ← impl.binding.runAsync (Internal.awaitEntry entry)
                LeanIn.Task.Async.ofIO (markClosed impl)
                pure (.ok closeError?)
        | .h2 conn entry =>
            match ← Internal.H2Connection.close conn with
            | .error err => pure (.error err)
            | .ok closeError? => do
                let _ ← Internal.cancelEntry entry (IO.userError "client closed")
                let _ ← impl.binding.runAsync (Internal.awaitEntry entry)
                LeanIn.Task.Async.ofIO (markClosed impl)
                pure (.ok closeError?)

end Standalone

namespace StreamHandle

private def h1StateAndPool (backend : HandleBackend) :
    Option (Internal.H1Pool × Std.Mutex HandleState × Nat) :=
  match backend with
  | .h1 pool state limit => some (pool, state, limit)
  | .h2 _ _ _ _ => none

/-- Report the stream identifier, or `none` when the transport exposes none. Owner-checked. -/
def streamId? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) (Option UInt32)) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .h1 _ _ _ => pure (.ok none)
      | .h2 conn handleId _ _ =>
          match ← Internal.H2Connection.streamId? conn handleId with
          | .ok id? => pure (.ok id?)
          | .error err => pure (.error (.stream (.transport err)))

/-- Pull the next incremental stream event. Await-only streams never consult the incremental
surface. Owner-checked. -/
def next? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .h1 _ _ _ => pure (.ok none)
      | .h2 conn handleId kind _ =>
          match kind with
          | .awaitOnly => pure (.ok none)
          | .duplex =>
              match ← Internal.H2Connection.nextPiece conn handleId with
              | .ok none => pure (.ok none)
              | .ok (some bytes) =>
                  pure (.ok (some (.piece (.data bytes))))
              | .error err => pure (.error (.stream (.transport err)))
          | .subscription =>
              match ← Internal.H2Connection.nextPiece conn handleId with
              | .ok none => pure (.ok none)
              | .ok (some bytes) => pure (.ok (some (.message bytes)))
              | .error err => pure (.error (.stream (.transport err)))

/-- Wait for the stream's terminal response, draining its body under the handle's body bound.
Owner-checked before touching the stream. -/
def await (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .h2 conn handleId _ limit =>
          match ← Internal.H2Connection.awaitResponse conn handleId with
          | .error err => pure (.error (.stream (.transport err)))
          | .ok result =>
              match result with
              | .response response =>
                  if response.body.size > limit then
                    pure (.error (.refusal (.bodyTooLarge limit)))
                  else
                    pure (.ok response)
              | .cancelled => pure (.error (.stream .cancelled))
              | .deadline => pure (.error (.stream .deadline))
              | .failure err => pure (.error (.stream (.transport err)))
      | .h1 pool state limit =>
          let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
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
                          (Http.Wire.BodyAccumulator.bounded limit) with
                      | .error err => do
                          let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
                          let _ ← Internal.H1Pool.release pool st.lease false
                          let _ ← LeanIn.Task.Async.ofIO (state.atomically do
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
                          let _ ← Internal.H1Pool.release pool st.lease reusable
                          let _ ← LeanIn.Task.Async.ofIO (state.atomically do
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
  | .ok () =>
      match impl.backend with
      | .h1 _ _ _ => pure (.ok ())
      | .h2 conn handleId kind _ =>
          match kind with
          | .subscription =>
              match ← Internal.H2Connection.completeStream conn handleId with
              | .ok () => pure (.ok ())
              | .error err => pure (.error (.stream (.transport err)))
          | _ => pure (.ok ())

/-- Cancel the stream, closing its connection when the stream is live. Owner-checked first. -/
def cancel (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .h2 conn handleId _ _ =>
          match ← Internal.H2Connection.cancelStream conn handleId with
          | .ok () => pure (.ok ())
          | .error err => pure (.error (.stream (.transport err)))
      | .h1 pool state limit => do
          let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
          match st.stream? with
          | some stream => do
              let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
              let _ ← Internal.H1Pool.release pool st.lease false
              let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                let cur ← get
                set { cur with completed := true, released := true, stream? := none })
              pure (.ok ())
          | none => pure (.ok ())

/-- Deliver the deadline signal, closing the stream when live. Owner-checked first. -/
def deadline (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .h2 conn handleId _ _ =>
          match ← Internal.H2Connection.deadlineStream conn handleId with
          | .ok () => pure (.ok ())
          | .error err => pure (.error (.stream (.transport err)))
      | .h1 pool state _ => do
          let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
          match st.stream? with
          | some stream => do
              let _ ← impl.binding.runAsync (TransportLeanin.Stream.close stream)
              let _ ← Internal.H1Pool.release pool st.lease false
              let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                let cur ← get
                set { cur with completed := true, released := true, stream? := none })
              pure (.ok ())
          | none => pure (.ok ())

end StreamHandle

end TransportLeanin.Client
