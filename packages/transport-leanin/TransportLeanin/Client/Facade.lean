/-
  Multi-worker client facade.

  `Client` is a program-level, shareable handle. Each call to `Client.run` or
  `Client.openStream` observes the current owner lane (`Async.currentOwnerLane?`) before any
  state access and routes the request to that worker's private connection state, or to a
  refcounted `OriginPool` entry when one is configured. Per-worker state is keyed by
  `(worker, PoolKey)` and created lazily single-flight; HTTP/2 uses one connection per
  worker/destination and HTTP/1.1 uses the bounded per-worker pool. There is no cross-worker
  stream dispatch and no public `Subclient`.

  `Client.close` is an `IO` entry point callable from an unpinned task: it marks the client
  closing first so new and queued calls report `closing`/`closed`, drains active work across
  every per-worker backend up to the configured `drainDeadlineMs`, closes connections on their
  owner workers, and returns the first typed close failure or `none` idempotently. The caller
  must not be one of the client executor's worker lanes (the blocking bridge needs that lane
  to make progress); such a call returns `some (.busy ...)` without changing the client.
-/
import Http.Client.Config
import Http.Session
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Client.Error
import TransportLeanin.Client.Connection
import TransportLeanin.Client.Config
import TransportLeanin.Client.CallOptions
import TransportLeanin.Client.Runtime
import TransportLeanin.Client.Backend
import TransportLeanin.Client.Policy
import TransportLeanin.Client.OriginPool
import TransportLeanin.Client.Stream

namespace TransportLeanin.Client

open Http

namespace Internal

/-- The per-client retained backend handle. -/
structure ClientBackend where
  backend : Backend
  binding : OwnerBinding
  endpoint : EndpointConfig
  controls : IO TransportLeanin.Controls
  pooled : Bool
  poolEntryId? : Option Nat

private inductive ClientEntryStatus where
  | pending (latch : Latch ClientBackend)
  | ready (backend : ClientBackend)

private structure ClientEntry where
  worker : Nat
  key : PoolKey
  status : ClientEntryStatus

private inductive ClientPhase where
  | open
  | closing
  | closed
deriving DecidableEq, BEq

private structure ClientState where
  phase : ClientPhase := .open
  entries : Array ClientEntry := #[]

private structure ClientImpl where
  execToken : LeanIn.Sched.Executor.OwnerToken
  instanceId : Nat
  executor : Sigma (fun cap : Nat => LeanIn.Runtime.Executor cap)
  config : Config
  pool? : Option OriginPool
  controls : IO TransportLeanin.Controls
  push : LeanIn.Task.Item → BaseIO Unit
  state : Std.Mutex ClientState

private structure ClientSpec where
  ty : Type
  ofImpl : ClientImpl → ty
  toImpl : ty → ClientImpl

private def clientSpecImpl : ClientSpec where
  ty := ClientImpl
  ofImpl := id
  toImpl := id

private opaque clientSpec : ClientSpec := clientSpecImpl

/-- An opaque multi-worker client. No public constructor, field or eliminator reaches its
configuration, per-worker state or retained backends. -/
def Client : Type := clientSpec.ty

private def mkClient (impl : ClientImpl) : Client := clientSpec.ofImpl impl

private def clientImpl (client : Client) : ClientImpl := clientSpec.toImpl client

private def findClientEntryIndex (entries : Array ClientEntry) (worker : Nat) (key : PoolKey) :
    Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i < entries.size then
      match entries[i]? with
      | some entry =>
          if entry.worker == worker && entry.key == key then some i else go (i + 1)
      | none => none
    else none
  go 0

private def phaseError (impl : ClientImpl) : IO (Option Error) :=
  impl.state.atomically do
    match (← get).phase with
    | .open => pure none
    | .closing => pure (some .closing)
    | .closed => pure (some .closed)

private def checkUsable (impl : ClientImpl) : IO (Option Error) := do
  match ← phaseError impl with
  | some error => pure (some error)
  | none =>
      match impl.pool? with
      | some pool =>
          if ← Internal.OriginPool.isClosed pool then pure (some .closed)
          else
            match impl.executor with
            | ⟨_, e⟩ =>
                if ← LeanIn.Sched.Executor.isStopping e then pure (some .closed) else pure none
      | none =>
          match impl.executor with
          | ⟨_, e⟩ =>
              if ← LeanIn.Sched.Executor.isStopping e then pure (some .closed) else pure none

private def endpointFor (config : Config) (origin : Http.Client.Origin) : EndpointConfig :=
  { origin := origin
    connection := config.connection
    maxConnections := config.maxConnections
    pendingLimit := config.pendingLimit
    drainDeadlineMs := config.drainDeadlineMs
    maxBodyBytes := config.maxBodyBytes }

private def cachedBackend? (impl : ClientImpl) (worker : Nat) (key : PoolKey) :
    IO (Option Backend) :=
  impl.state.atomically do
    let st ← get
    match findClientEntryIndex st.entries worker key with
    | none => pure none
    | some idx =>
        match st.entries[idx]? with
        | none => pure none
        | some entry =>
            match entry.status with
            | .ready cb => pure (some cb.backend)
            | .pending _ => pure none

private def protocolHintFor (impl : ClientImpl) (binding : OwnerBinding)
    (initialFacts : Option (Http.Client.Origin × PoolKey × EndpointConfig)) :
    IO (Option Http.Protocol.Selected) := do
  match initialFacts with
  | none => pure none
  | some (_, key, endpoint) =>
      match ← cachedBackend? impl binding.worker key with
      | some backend => Backend.protocolHint backend
      | none => pure (fixedPlanProtocolHint endpoint)

private def settingsFor (impl : ClientImpl) (binding : OwnerBinding)
    (initialFacts : Option (Http.Client.Origin × PoolKey × EndpointConfig)) :
    PolicySettings :=
  { profile := impl.config.profile
    signer := impl.config.signer
    now := impl.config.now
    retry := impl.config.retry
    redirectLimits := impl.config.redirectLimits
    maxBodyBytes := impl.config.maxBodyBytes
    telemetry := impl.config.telemetry
    protocolHint := protocolHintFor impl binding initialFacts }

private def closeClientBackend (impl : ClientImpl) (cb : ClientBackend) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  if cb.pooled then
    match impl.pool?, cb.poolEntryId? with
    | some pool, some entryId => do
        match ← LeanIn.Task.Async.ofIO (Internal.OriginPool.release pool entryId) with
        | some entry => Backend.close entry.binding entry.backend
        | none => pure (.ok none)
    | _, _ => pure (.ok none)
  else
    Backend.close cb.binding cb.backend

private inductive ClientAcquireStep where
  | reject (error : Error)
  | ready (backend : ClientBackend)
  | wait (latch : Latch ClientBackend)
  | create (latch : Latch ClientBackend)

/-- Acquire (or lazily create single-flight) this client's per-worker backend for the entry
keyed by `key` on the current owner lane. A pending latch is always installed in the client
entry table before anyone awaits it; a concurrent close can therefore only resolve it, never
leave a local latch stranded. -/
private def acquireBackend (impl : ClientImpl) (binding : OwnerBinding)
    (key : PoolKey) (endpoint : EndpointConfig) :
    LeanIn.Task.Async (Except Error ClientBackend) := do
  let step ← LeanIn.Task.Async.ofIO (α := ClientAcquireStep)
    (impl.state.atomically do
      let st ← get
      match st.phase with
      | .closing => pure (.reject .closing)
      | .closed => pure (.reject .closed)
      | .open =>
          match findClientEntryIndex st.entries binding.worker key with
          | some idx =>
              match st.entries[idx]? with
              | some entry =>
                  match entry.status with
                  | .ready backend => pure (.ready backend)
                  | .pending latch => pure (.wait latch)
              | none => pure (.reject .closed)
          | none =>
              let latch ← Latch.new (α := ClientBackend)
              let entry : ClientEntry := {
                worker := binding.worker, key := key, status := .pending latch }
              set { st with entries := st.entries.push entry }
              pure (.create latch))
  match step with
  | .reject error => pure (.error error)
  | .ready backend => pure (.ok backend)
  | .wait latch => latch.await
  | .create ownLatch =>
      let created : Except Error ClientBackend ←
        match impl.pool? with
        | some pool => do
            match ← Internal.OriginPool.acquire pool binding endpoint impl.controls with
            | .error error => pure (.error error)
            | .ok lease =>
                pure (.ok {
                  backend := lease.backend
                  binding := lease.binding
                  endpoint := lease.endpoint
                  controls := lease.controls
                  pooled := true
                  poolEntryId? := some lease.entryId })
        | none =>
            match impl.executor with
            | ⟨_, e⟩ =>
                match ← Backend.create e binding endpoint impl.controls with
                | .error error => pure (.error error)
                | .ok backend =>
                    pure (.ok {
                      backend := backend
                      binding := binding
                      endpoint := endpoint
                      controls := impl.controls
                      pooled := false
                      poolEntryId? := none })
      match created with
      | .error error => do
          LeanIn.Task.Async.ofIO do
            impl.state.atomically do
              let st ← get
              set { st with entries := st.entries.filter (fun e =>
                !(e.worker == binding.worker && e.key == key)) }
          LeanIn.Task.Async.ofIO (Latch.resolve ownLatch impl.push (.error error))
          pure (.error error)
      | .ok cb => do
          let installed ← LeanIn.Task.Async.ofIO (α := Bool)
            (impl.state.atomically do
              let st ← get
              if st.phase != .open then
                pure false
              else
                match findClientEntryIndex st.entries binding.worker key with
                | some idx =>
                    set { st with entries := st.entries.modify idx (fun _ =>
                      { worker := binding.worker, key := key,
                        status := .ready cb }) }
                    pure true
                | none => pure false)
          if installed then do
            LeanIn.Task.Async.ofIO (Latch.resolve ownLatch impl.push (.ok cb))
            pure (.ok cb)
          else do
            let _ ← closeClientBackend impl cb
            let closeError ← LeanIn.Task.Async.ofIO
              (impl.state.atomically do
                let st ← get
                match st.phase with
                | .closed => pure Error.closed
                | _ => pure Error.closing)
            LeanIn.Task.Async.ofIO (Latch.resolve ownLatch impl.push (.error closeError))
            pure (.error closeError)

private def mapOwnerToStreamFailure : Error →
    Http.Session.StreamPolicyFailure Error
  | .unboundContext => .refusal .unboundContext
  | .wrongWorker _ _ => .refusal .wrongWorker
  | .wrongExecutor => .refusal .wrongWorker
  | error => .stream (.transport error)

end Internal

/-- An opaque multi-worker client. The underlying representation is private to the internal
module, so no public constructor, field or eliminator reaches its state. -/
abbrev Client : Type := Internal.Client

/-- Construct a multi-worker client for executor `e`. Validates the optional shared pool
compatibility and allocates empty state without opening any socket. -/
def Client.new {cap : Nat} (e : LeanIn.Runtime.Executor cap) (config : Config)
    (controls : IO TransportLeanin.Controls) : IO (Except Error Client) := do
  match config.pool with
  | some pool =>
      if !Internal.OriginPool.matchesExecutor pool e then
        pure (.error .wrongExecutor)
      else if ← Internal.OriginPool.isClosed pool then
        pure (.error .closed)
      else do
        let state ← Std.Mutex.new ({} : Internal.ClientState)
        let impl : Internal.ClientImpl := {
          execToken := LeanIn.Sched.Executor.ownerToken e
          instanceId := LeanIn.Sched.Executor.ownerInstanceId e
          executor := ⟨cap, e⟩
          config := config
          pool? := some pool
          controls := controls
          push := LeanIn.Runtime.sharedPush e
          state := state }
        pure (.ok (Internal.mkClient impl))
  | none => do
      let state ← Std.Mutex.new ({} : Internal.ClientState)
      let impl : Internal.ClientImpl := {
        execToken := LeanIn.Sched.Executor.ownerToken e
        instanceId := LeanIn.Sched.Executor.ownerInstanceId e
        executor := ⟨cap, e⟩
        config := config
        pool? := none
        controls := controls
        push := LeanIn.Runtime.sharedPush e
        state := state }
      pure (.ok (Internal.mkClient impl))

/-- Carry one buffered request on the resolved call's settings. The lane is observed before any
client state is read; an absent lane returns typed `unboundContext`, a foreign executor
`wrongExecutor`, and the request is then routed to this worker's state for its canonical
origin, applying profile defaults/overrides, signer, retry and redirect policy and the body
bound. -/
private def runWithResolved (client : Client) (request : Request)
    (call : Internal.ResolvedCall) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let impl := Internal.clientImpl client
  let ownerOut ←
    match impl.executor with
    | ⟨_, e⟩ => Internal.bindOwner e
  match ownerOut with
  | .error error => pure (.error (.transport error))
  | .ok binding => do
      match ← LeanIn.Task.Async.ofIO (Internal.checkUsable impl) with
      | some error => pure (.error (.transport error))
      | none =>
          let initialUrl := request.url
          match Http.Client.Origin.ofUrl? initialUrl with
          | none => pure (.error (.transport (.unresolvedDestination initialUrl)))
          | some origin =>
              let initialFacts := some (origin,
                impl.config.connection.poolKey origin,
                Internal.endpointFor impl.config origin)
              let settings :=
                Internal.applyResolvedCall
                  (Internal.settingsFor impl binding initialFacts) call
              let send : Request → Nat → LeanIn.Task.Async (Except Error Response) :=
                fun req limit => do
                  match ← LeanIn.Task.Async.ofIO (Internal.checkUsable impl) with
                  | some error => pure (.error error)
                  | none =>
                      let facts :=
                        if req.url == initialUrl then initialFacts
                        else
                          match Http.Client.Origin.ofUrl? req.url with
                          | none => none
                          | some reqOrigin =>
                              some (reqOrigin, impl.config.connection.poolKey reqOrigin,
                                Internal.endpointFor impl.config reqOrigin)
                      match facts with
                      | none => pure (.error (.unresolvedDestination req.url))
                      | some (_, key, endpoint) => do
                          match ← Internal.acquireBackend impl binding key endpoint with
                          | .error error => pure (.error error)
                          | .ok cb =>
                              Internal.Backend.runBuffered cb.binding cb.backend cb.controls
                                req limit
              Internal.runBuffered settings send request

/-- Carry one buffered request on the current owner lane. The lane is observed before any
client state is read; an absent lane returns typed `unboundContext`, a foreign executor
`wrongExecutor`, and the request is then routed to this worker's state for its canonical
origin, applying profile defaults/overrides, signer, retry and redirect policy and the body
bound. -/
def Client.run (client : Client) (request : Request)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let call ← Internal.resolveCall options
  runWithResolved client request call

/-- Carry one buffered request from `worker`'s lane of the client's executor, placing the
operation on that worker. A placement refusal is returned as `.error (.transport mapped)`. -/
def Client.runOn (client : Client) (worker : Nat) (request : Request)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let impl := Internal.clientImpl client
  let call ← Internal.resolveCall options
  match impl.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e worker (runWithResolved client request call) with
      | .error error => pure (.error (.transport error))
      | .ok outcome => pure outcome

/-- Open a stream on the current owner lane using a resolved call. Owner refusals use the stream
policy refusal vocabulary; profile defaults and signing apply at open, the body bound comes from
`options` or the client default, and the returned handle is owner-bound to this worker. -/
private def openStreamWithResolved (client : Client) (request : Request)
    (kind : Http.Session.StreamKind)
    (options : Http.Session.StreamOptions)
    (call : Internal.ResolvedCall) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let impl := Internal.clientImpl client
  let ownerOut ←
    match impl.executor with
    | ⟨_, e⟩ => Internal.bindOwner e
  match ownerOut with
  | .error error => pure (.error (Internal.mapOwnerToStreamFailure error))
  | .ok binding => do
      match ← LeanIn.Task.Async.ofIO (Internal.checkUsable impl) with
      | some error => pure (.error (.stream (.transport error)))
      | none =>
          match Http.Client.Origin.ofUrl? request.url with
          | none => pure (.error (.stream (.transport (.unresolvedDestination request.url))))
          | some origin => do
              let key := impl.config.connection.poolKey origin
              let endpoint := Internal.endpointFor impl.config origin
              match ← Internal.acquireBackend impl binding key endpoint with
              | .error error => pure (.error (.stream (.transport error)))
              | .ok _ => do
                  let settings :=
                    Internal.applyResolvedCall
                      (Internal.settingsFor impl binding (some (origin, key, endpoint))) call
                  let initialUrl := request.url
                  let openRaw : Request → Http.Session.StreamKind → Nat →
                      LeanIn.Task.Async
                        (Except (Http.Session.StreamPolicyFailure Error)
                          Internal.RawHandleBackend) :=
                    fun req kind limit => do
                      match ← LeanIn.Task.Async.ofIO (Internal.checkUsable impl) with
                      | some error => pure (.error (.stream (.transport error)))
                      | none =>
                          let resolved :=
                            if req.url == initialUrl then
                              some (origin, key, endpoint)
                            else
                              match Http.Client.Origin.ofUrl? req.url with
                              | none => none
                              | some reqOrigin =>
                                  some (reqOrigin,
                                    impl.config.connection.poolKey reqOrigin,
                                    Internal.endpointFor impl.config reqOrigin)
                          match resolved with
                          | none => pure (.error (.stream (.transport
                            (.unresolvedDestination req.url))))
                          | some (_, reqKey, reqEndpoint) => do
                              match ← Internal.acquireBackend impl binding reqKey reqEndpoint with
                              | .error error => pure (.error (.stream (.transport error)))
                              | .ok reqCb =>
                                  Internal.Backend.openStreamRaw reqCb.binding reqCb.backend
                                    reqCb.controls req kind limit options.retainBody
                                    options.coalesceChunkSize
                  Internal.openPolicyStream binding settings openRaw request kind options
                    impl.config.maxBodyBytes

/-- Open a stream on the current owner lane. Owner refusals use the stream policy refusal
vocabulary; profile defaults and signing apply at open, the body bound comes from `options`
or the client default, and the returned handle is owner-bound to this worker. -/
def Client.openStream (client : Client) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {})
    (call : CallOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let resolved ← Internal.resolveCall call
  openStreamWithResolved client request kind options resolved

/-- Open a stream from `worker`'s lane of the client's executor, placing the operation on that
worker so the returned handle is owner-bound to it. A placement refusal is returned as
`.error (.stream (.transport mapped))`. -/
def Client.openStreamOn (client : Client) (worker : Nat) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {})
    (call : CallOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let impl := Internal.clientImpl client
  let resolved ← Internal.resolveCall call
  match impl.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e worker
          (openStreamWithResolved client request kind options resolved) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

/-- Close the client from an unpinned task: mark it closing first so new calls report
`closing`, drain and close every per-worker state on its owner worker up to the configured
deadline, release pooled references (closing entries whose last reference drops), mark the
client closed and return the first typed close failure or `none` idempotently. -/
def Client.close (client : Client) : IO (Option Error) := do
  let impl := Internal.clientImpl client
  match impl.executor with
  | ⟨_, e⟩ =>
      if ← Internal.onOwnExecutorLane e then
        pure (some (.busy
          "Client.close must be called from an unpinned task, not one of the client's worker lanes"))
      else if ← LeanIn.Sched.Executor.isStopping e then do
        impl.state.atomically do
          let st ← get
          set { st with phase := .closed, entries := #[] }
        pure none
      else do
        let entries? ← impl.state.atomically do
          let st ← get
          match st.phase with
          | .open =>
              set { st with phase := .closing }
              pure (some st.entries)
          | .closing => pure none
          | .closed => pure none
        match entries? with
        | none => pure none
        | some entries =>
            let mut jobs : List (Nat × LeanIn.Task.Async (Except Error (Option Error))) := []
            for entry in entries.toList do
              match entry.status with
              | .ready cb =>
                  jobs := jobs ++ [(entry.worker, Internal.closeClientBackend impl cb)]
              | .pending latch =>
                  jobs := jobs ++ [(entry.worker, do
                    match ← latch.await with
                    | .error _ => pure (.ok none)
                    | .ok cb => Internal.closeClientBackend impl cb)]
            let outcomes ← Internal.runLaneIOMany e jobs
            impl.state.atomically do
              let st ← get
              set { st with phase := .closed, entries := #[] }
            let mut first : Option Error := none
            for outcome in outcomes do
              match outcome with
              | .error ioError =>
                  if first.isNone then first := some (.connectionLost (toString ioError))
              | .ok (.error error) =>
                  if first.isNone then first := some error
              | .ok (.ok (some error)) =>
                  if first.isNone then first := some error
              | .ok (.ok none) => pure ()
            pure first

/-- Close the client without blocking a runtime lane: mark it closing first, snapshot the
pending and ready per-worker backends, place each backend's close on its owner worker through
`Runtime.Spawn.spawnOn`, await them cooperatively, mark the client closed and return the first
typed close failure or `none` idempotently. Already-stopping executors are marked closed and
return `none`. -/
def Client.closeAsync (client : Client) :
    LeanIn.Task.Async (Option Error) := do
  let impl := Internal.clientImpl client
  match impl.executor with
  | ⟨_, e⟩ =>
      if ← LeanIn.Task.Async.ofIO (LeanIn.Sched.Executor.isStopping e) then
        LeanIn.Task.Async.ofIO do
          impl.state.atomically do
            let st ← get
            set { st with phase := .closed, entries := #[] }
        pure none
      else do
        let entries? ← LeanIn.Task.Async.ofIO (α := Option (Array Internal.ClientEntry))
          (impl.state.atomically do
            let st ← get
            match st.phase with
            | .open =>
                set { st with phase := .closing }
                pure (some st.entries)
            | .closing => pure none
            | .closed => pure none)
        match entries? with
        | none => pure none
        | some entries =>
            let slots : List (Except Error
                (LeanIn.Task.Task (Except Error (Option Error)))) ←
              entries.toList.mapM fun entry => do
                let action : LeanIn.Task.Async (Except Error (Option Error)) :=
                  match entry.status with
                  | .ready cb => Internal.closeClientBackend impl cb
                  | .pending latch => do
                      match ← latch.await with
                      | .error _ => pure (.ok none)
                      | .ok cb => Internal.closeClientBackend impl cb
                match ← LeanIn.Task.Async.ofIO
                    (LeanIn.Runtime.Spawn.spawnOn e entry.worker action) with
                | .error reason =>
                    pure (.error (Internal.mapPlacementRefusal entry.worker reason))
                | .ok task => pure (.ok task)
            let outcomes ← slots.mapM fun slot =>
              match slot with
              | .error error => pure (.error error)
              | .ok task => LeanIn.Task.Async.await task
            LeanIn.Task.Async.ofIO do
              impl.state.atomically do
                let st ← get
                set { st with phase := .closed, entries := #[] }
            let first := outcomes.foldl (fun first outcome =>
              match first, outcome with
              | some _, _ => first
              | none, .error error => some error
              | none, .ok (some error) => some error
              | none, .ok none => none) none
            pure first

end TransportLeanin.Client
