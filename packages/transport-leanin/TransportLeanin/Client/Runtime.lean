/-
  Shared P252 runtime helpers for the LeanIn client facade.

  Owner observation reads `Async.currentOwnerLane?` at every call and compares the opaque
  executor token with `Executor.ownerToken`. Actor lifecycle uses the public
  `Runtime.Pinned.start`/`startOn` and `PinnedEntry.await`/`cancel` routes, and latches are
  one-shot `Task.Join` cells awaited by the caller's own task context. Nothing here reaches
  into the runtime's private pinned representation.

  This is an internal module; its declarations are implementation helpers for the client
  modules and are not re-exported as the public facade.
-/
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Sched.LaneProvenance
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin.Exchange
import TransportLeanin.Error
import TransportLeanin.Client.Error

namespace TransportLeanin.Client.Internal

open Http

/-! ## Owner observation -/

/-- Run one owner-affine `Async` computation under a `Task.Ctx` pinned to `worker`'s lane of
`e`: every local, table, shared and owner-wake route pushes to that worker's pinned lane, and
the context names that worker's identity and close capability. The completion cell resumes the
caller on the worker lane it observed when awaiting. -/
def runPinnedOn {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => do
    let cell ← LeanIn.Task.Join.new (α := Except IO.Error α)
    let token ← LeanIn.Task.Cancel.new
    let resolvePush : LeanIn.Task.Item → BaseIO Unit :=
      match ctx.ownerWake? with
      | some wake =>
          fun item => do
            let _ ← wake item
            pure ()
      | none => LeanIn.Runtime.sharedPush e
    let complete (outcome : Except IO.Error α) : IO Unit := do
      let _ ← LeanIn.Task.Join.resolveFirst? cell resolvePush outcome
      pure ()
    let guardItem (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
      { item with act := fun firing => do
          try item.act firing
          catch error => complete (.error error) }
    let pushItem (item : LeanIn.Task.Item) : BaseIO Unit := do
      LeanIn.Sched.Executor.pushPinnedRaw e worker
        (LeanIn.Task.Item.sendable (guardItem item)).val
    let pushWake (item : LeanIn.Task.Item) :
        BaseIO LeanIn.Sched.Executor.PinnedAdmission := do
      LeanIn.Sched.Executor.tryPushPinnedRaw e worker
        (LeanIn.Task.Item.sendable (guardItem item)).val
    let bodyCtx : LeanIn.Task.Ctx :=
      LeanIn.Task.Ctx.at token
        (fun _ item => pushItem item)
        (fun item => pushItem item)
        (fun _ item => pushWake item)
        (LeanIn.Sched.Executor.ownerToken e) {} worker
        (some fun item => pushWake item)
        (some (LeanIn.Sched.Executor.ownerStop e
          (LeanIn.Sched.Executor.workerId e worker)))
        (LeanIn.Runtime.ownerIdentities e)
    let root : LeanIn.Task.Item :=
      LeanIn.Task.Item.ofIndexed (some token) (fun _ => do
        try
          action.step (fun value _ => complete (.ok value)) bodyCtx
        catch error => complete (.error error))
    let admitted ← BaseIO.toIO
      (LeanIn.Sched.Executor.tryPushPinnedRaw e worker
        (LeanIn.Task.Item.sendable root).val)
    match admitted with
    | .accepted =>
        LeanIn.Task.Join.onReady cell ctx fun outcome _ =>
          match outcome with
          | .ok value => k value ctx
          | .error error => throw error
    | .refused =>
        throw (IO.userError "the pinned owner lane refused the operation")⟩

/-- Run one owner-affine `Async` computation on `worker`'s pinned lane and return its outcome
without rethrowing a body failure. The push refusal is reported as an `IO.Error`. -/
def runPinnedOnResult {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async (Except IO.Error α) :=
  ⟨fun k ctx => do
    let cell ← LeanIn.Task.Join.new (α := Except IO.Error α)
    let token ← LeanIn.Task.Cancel.new
    let resolvePush : LeanIn.Task.Item → BaseIO Unit :=
      match ctx.ownerWake? with
      | some wake =>
          fun item => do
            let _ ← wake item
            pure ()
      | none => LeanIn.Runtime.sharedPush e
    let complete (outcome : Except IO.Error α) : IO Unit := do
      let _ ← LeanIn.Task.Join.resolveFirst? cell resolvePush outcome
      pure ()
    let guardItem (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
      { item with act := fun firing => do
          try item.act firing
          catch error => complete (.error error) }
    let pushItem (item : LeanIn.Task.Item) : BaseIO Unit := do
      LeanIn.Sched.Executor.pushPinnedRaw e worker
        (LeanIn.Task.Item.sendable (guardItem item)).val
    let pushWake (item : LeanIn.Task.Item) :
        BaseIO LeanIn.Sched.Executor.PinnedAdmission := do
      LeanIn.Sched.Executor.tryPushPinnedRaw e worker
        (LeanIn.Task.Item.sendable (guardItem item)).val
    let bodyCtx : LeanIn.Task.Ctx :=
      LeanIn.Task.Ctx.at token
        (fun _ item => pushItem item)
        (fun item => pushItem item)
        (fun _ item => pushWake item)
        (LeanIn.Sched.Executor.ownerToken e) {} worker
        (some fun item => pushWake item)
        (some (LeanIn.Sched.Executor.ownerStop e
          (LeanIn.Sched.Executor.workerId e worker)))
        (LeanIn.Runtime.ownerIdentities e)
    let root : LeanIn.Task.Item :=
      LeanIn.Task.Item.ofIndexed (some token) (fun _ => do
        try
          action.step (fun value _ => complete (.ok value)) bodyCtx
        catch error => complete (.error error))
    let admitted ← BaseIO.toIO
      (LeanIn.Sched.Executor.tryPushPinnedRaw e worker
        (LeanIn.Task.Item.sendable root).val)
    match admitted with
    | .accepted =>
        LeanIn.Task.Join.onReady cell ctx fun outcome _ => k outcome ctx
    | .refused =>
        k (.error (IO.userError "the pinned owner lane refused the operation")) ctx⟩

/-- Whether the calling thread is currently registered as a lane of `e`'s executor. A blocking
IO bridge must not wait for that same executor's pinned lane while occupying it. -/
def onOwnExecutorLane {cap : Nat} (e : LeanIn.Runtime.Executor cap) : IO Bool := do
  match ← LeanIn.Sched.LaneProvenance.currentLane? with
  | some (instanceId, _) => pure (instanceId == LeanIn.Sched.Executor.ownerInstanceId e)
  | none => pure false

/-- Run one `Async` action on `worker`'s pinned lane and block the calling unpinned IO thread until
it settles. The caller must not be on one of `e`'s lanes; that is the documented precondition of
the bridge. Carriers for `e` must be running. -/
def runLaneIO {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (action : LeanIn.Task.Async α) : IO (Except IO.Error α) := do
  let state ← Std.Mutex.new (none : Option (Except IO.Error α))
  let cv ← Std.Condvar.new
  let token ← LeanIn.Task.Cancel.new
  let publish (outcome : Except IO.Error α) : IO Unit := do
    state.atomically do
      let current ← get
      if current.isNone then
        set (some outcome)
    cv.notifyAll
  let complete (outcome : Except IO.Error α) : IO Unit := publish outcome
  let guardItem (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
    { item with act := fun firing => do
        try item.act firing
        catch error => complete (.error error) }
  let pushItem (item : LeanIn.Task.Item) : BaseIO Unit := do
    LeanIn.Sched.Executor.pushPinnedRaw e worker
      (LeanIn.Task.Item.sendable (guardItem item)).val
  let pushWake (item : LeanIn.Task.Item) :
      BaseIO LeanIn.Sched.Executor.PinnedAdmission := do
    LeanIn.Sched.Executor.tryPushPinnedRaw e worker
      (LeanIn.Task.Item.sendable (guardItem item)).val
  let bodyCtx : LeanIn.Task.Ctx :=
    LeanIn.Task.Ctx.at token
      (fun _ item => pushItem item)
      (fun item => pushItem item)
      (fun _ item => pushWake item)
      (LeanIn.Sched.Executor.ownerToken e) {} worker
      (some fun item => pushWake item)
      (some (LeanIn.Sched.Executor.ownerStop e
        (LeanIn.Sched.Executor.workerId e worker)))
      (LeanIn.Runtime.ownerIdentities e)
  let root : LeanIn.Task.Item :=
    LeanIn.Task.Item.ofIndexed (some token) (fun _ => do
      try
        action.step (fun value _ => complete (.ok value)) bodyCtx
      catch error => complete (.error error))
  match ← LeanIn.Sched.Executor.tryPushPinnedRaw e worker
      (LeanIn.Task.Item.sendable root).val with
  | .refused => pure (.error (IO.userError "the pinned owner lane refused the operation"))
  | .accepted =>
      state.atomicallyOnce cv (pred := do return (← get).isSome) (k := pure ())
      match ← state.atomically do pure (← get) with
      | some outcome => pure outcome
      | none => pure (.error (IO.userError "the pinned owner lane did not settle"))

/-- Run several `Async` actions on their workers' pinned lanes concurrently and block the
unpinned caller until all settle. The caller must not be on one of `e`'s lanes. -/
def runLaneIOMany {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap)
    (jobs : List (Nat × LeanIn.Task.Async α)) : IO (List (Except IO.Error α)) := do
  let count := jobs.length
  if count == 0 then pure [] else do
  let initial : Array (Option (Except IO.Error α)) :=
    (List.replicate count none).toArray
  let state ← Std.Mutex.new initial
  let cv ← Std.Condvar.new
  let publish (index : Nat) (outcome : Except IO.Error α) : IO Unit := do
    state.atomically do
      let current : Array (Option (Except IO.Error α)) ← get
      match current[index]? with
      | some none => set (current.set! index (some outcome))
      | _ => pure ()
    cv.notifyAll
  let mut index : Nat := 0
  for job in jobs do
    let worker := job.1
    let action := job.2
    let idx := index
    index := index + 1
    let token ← LeanIn.Task.Cancel.new
    let complete (outcome : Except IO.Error α) : IO Unit := publish idx outcome
    let guardItem (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
      { item with act := fun firing => do
          try item.act firing
          catch error => complete (.error error) }
    let pushItem (item : LeanIn.Task.Item) : BaseIO Unit := do
      LeanIn.Sched.Executor.pushPinnedRaw e worker
        (LeanIn.Task.Item.sendable (guardItem item)).val
    let pushWake (item : LeanIn.Task.Item) :
        BaseIO LeanIn.Sched.Executor.PinnedAdmission := do
      LeanIn.Sched.Executor.tryPushPinnedRaw e worker
        (LeanIn.Task.Item.sendable (guardItem item)).val
    let bodyCtx : LeanIn.Task.Ctx :=
      LeanIn.Task.Ctx.at token
        (fun _ item => pushItem item)
        (fun item => pushItem item)
        (fun _ item => pushWake item)
        (LeanIn.Sched.Executor.ownerToken e) {} worker
        (some fun item => pushWake item)
        (some (LeanIn.Sched.Executor.ownerStop e
          (LeanIn.Sched.Executor.workerId e worker)))
        (LeanIn.Runtime.ownerIdentities e)
    let root : LeanIn.Task.Item :=
      LeanIn.Task.Item.ofIndexed (some token) (fun _ => do
        try
          action.step (fun value _ => complete (.ok value)) bodyCtx
        catch error => complete (.error error))
    match ← LeanIn.Sched.Executor.tryPushPinnedRaw e worker
        (LeanIn.Task.Item.sendable root).val with
    | .accepted => pure ()
    | .refused =>
        complete (.error (IO.userError "the pinned owner lane refused the operation"))
  state.atomicallyOnce cv
    (pred := do
      let current : Array (Option (Except IO.Error α)) ← get
      return current.all (fun entry => entry.isSome))
    (k := pure ())
  let entries : Array (Option (Except IO.Error α)) ← state.atomically do pure (← get)
  pure (entries.toList.map (fun entry =>
    entry.getD (.error (IO.userError "missing job outcome"))))

/-- The identity a worker-bound resource records: the runtime executor token, the executor's
instance id, the normalized worker index and the public session owner token minted from them. -/
structure OwnerBinding where
  /-- The runtime executor token the binding was minted for. -/
  execToken : LeanIn.Sched.Executor.OwnerToken
  /-- The executor instance id used to mint public owner tokens. -/
  instanceId : Nat
  /-- The normalized owner worker index. -/
  worker : Nat
  /-- The public owner token of the bound worker. -/
  token : Http.Session.OwnerToken
  /-- The executor the binding was minted for, existentially over its carrier capacity. -/
  executor : Sigma (fun cap : Nat => LeanIn.Runtime.Executor cap)

/-- Run owner-affine asynchronous work on the binding's worker's pinned lane. -/
def OwnerBinding.runAsync {α : Type} (binding : OwnerBinding)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async α :=
  match binding.executor with
  | ⟨_, e⟩ => runPinnedOn e binding.worker action

/-- Mint the public owner token of worker `worker` of an executor instance. -/
def publicOwnerToken (instanceId worker : Nat) : Http.Session.OwnerToken :=
  Http.Session.OwnerToken.ofWorker instanceId worker

/-- Bind to the current firing owner lane of executor `e`, or refuse with the typed class: an
absent identity is `unboundContext`, a lane of another executor is `wrongExecutor`. -/
def bindOwner {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    LeanIn.Task.Async (Except Error OwnerBinding) := do
  match ← LeanIn.Task.Async.currentOwnerLane? with
  | none => pure (.error .unboundContext)
  | some (token, worker) =>
      if LeanIn.Sched.Executor.OwnerToken.same token (LeanIn.Sched.Executor.ownerToken e) then
        let instanceId := LeanIn.Sched.Executor.ownerInstanceId e
        pure (.ok {
          execToken := LeanIn.Sched.Executor.ownerToken e
          instanceId := instanceId
          worker := worker
          token := publicOwnerToken instanceId worker
          executor := ⟨cap, e⟩ })
      else
        pure (.error .wrongExecutor)

/-- Check that the current firing owner lane is `binding`'s executor and worker. Absent identity
is `unboundContext`, another executor is `wrongExecutor`, another worker of the same executor is
`wrongWorker`. -/
def checkOwner (binding : OwnerBinding) :
    LeanIn.Task.Async (Except Error Http.Session.OwnerToken) := do
  match ← LeanIn.Task.Async.currentOwnerLane? with
  | none => pure (.error .unboundContext)
  | some (token, worker) =>
      if !LeanIn.Sched.Executor.OwnerToken.same token binding.execToken then
        pure (.error .wrongExecutor)
      else if worker == binding.worker then
        pure (.ok binding.token)
      else
        let actual := publicOwnerToken binding.instanceId worker
        pure (.error (.wrongWorker binding.token actual))

/-- Check an owner guard against the current owner lane for a stream handle, returning the
policy refusal vocabulary the stream handle uses. -/
def checkStreamOwner (binding : OwnerBinding) :
    LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  match ← checkOwner binding with
  | .ok _ => pure (.ok ())
  | .error .unboundContext => pure (.error (.refusal .unboundContext))
  | .error (.wrongWorker _ _) => pure (.error (.refusal .wrongWorker))
  | .error .wrongExecutor => pure (.error (.refusal .wrongWorker))
  | .error err => pure (.error (.stream (.transport err)))

/-! ## Typed error mapping -/

/-- Map an adapter transport failure onto the client error vocabulary. Active carrier read,
write and cleanup failures become `connectionLost`; everything else keeps the adapter's typed
error under `transport`. -/
def errorOfTransportError : TransportLeanin.Error → Error
  | .sendFailed detail => .connectionLost s!"carrier write failed: {detail}"
  | .receiveFailed detail => .connectionLost s!"carrier read failed: {detail}"
  | .cleanupFailed detail => .connectionLost s!"cleanup failed: {detail}"
  | error => .transport error

/-- Map a connection refusal onto the client error vocabulary. -/
def errorOfConnectionError : TransportLeanin.ConnectionError → Error
  | .busy => .busy "the connection was already carrying an exchange or releasing its carrier"
  | .notReusable detail => .connectionLost detail
  | .exchange error => errorOfTransportError error

/-! ## Async / Pinned bridges -/

/-- Read the current task's cancellation token from the firing context. -/
def currentCancel : LeanIn.Task.Async LeanIn.Task.Cancel :=
  ⟨fun k ctx => k ctx.cancel ctx⟩

/-- Sequence two `Async (Except ε)` computations, short-circuiting on the first error. -/
def exceptBind {ε α β : Type} (a : LeanIn.Task.Async (Except ε α))
    (f : α → LeanIn.Task.Async (Except ε β)) : LeanIn.Task.Async (Except ε β) := do
  match ← a with
  | .ok value => f value
  | .error error => pure (.error error)

/-- Run one `IO` action inside the pinned monad. -/
def pinnedIO {α : Type} (act : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)))

/-- Run one short non-blocking `IO` action inline on the owner lane. The action cannot be
preempted while it runs, so callers use this only for short state updates and never for an
action that may block or schedules a timer. -/
def pinnedLift {α : Type} (act : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.liftIO act

/-- Run one `Async` computation inside the pinned monad. -/
def pinnedAsync {α : Type} (a : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared (LeanIn.Runtime.Shared.ofEAsync
    (LeanIn.Task.EAsync.ofAsync a))

/-- Observe the current owner lane from a pinned body. -/
def pinnedLane? : LeanIn.Runtime.Pinned
    (Option (LeanIn.Sched.Executor.OwnerToken × Nat)) :=
  pinnedAsync LeanIn.Task.Async.currentOwnerLane?

/-- Observe the firing worker's scheduling metadata from a pinned body. -/
def pinnedWorker? : LeanIn.Runtime.Pinned (Option Nat) :=
  pinnedAsync LeanIn.Task.Async.worker?

/-- Map a pinned-entry start refusal onto the client error vocabulary. -/
def pinnedRefusalError : LeanIn.Runtime.PinnedEntryRefusal → Error
  | .noIdentity => .unboundContext
  | .wrongExecutor => .wrongExecutor
  | .unregisteredThread => .wrongExecutor
  | .stoppedLane => .closed

/-- Start one pinned computation on the current firing worker's pinned lane of `e`. -/
def startEntry {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap)
    (body : LeanIn.Runtime.Pinned α) :
    LeanIn.Task.Async (Except Error (LeanIn.Runtime.PinnedEntry α)) := do
  match ← LeanIn.Runtime.Pinned.start e body with
  | .ok entry => pure (.ok entry)
  | .error refusal => pure (.error (pinnedRefusalError refusal))

/-- Start one pinned computation on an explicitly selected worker's pinned lane of `e`. -/
def startEntryOn {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (body : LeanIn.Runtime.Pinned α) :
    LeanIn.Task.Async (Except Error (LeanIn.Runtime.PinnedEntry α)) := do
  match ← LeanIn.Runtime.Pinned.startOn e worker body with
  | .ok entry => pure (.ok entry)
  | .error refusal => pure (.error (pinnedRefusalError refusal))

/-- Await a pinned entry's one-shot settlement. -/
def awaitEntry {α : Type} (entry : LeanIn.Runtime.PinnedEntry α) :
    LeanIn.Task.Async (LeanIn.Runtime.PinnedEntrySettlement α) :=
  LeanIn.Runtime.PinnedEntry.await entry

/-- Request cancellation of a pinned entry on its owner lane. -/
def cancelEntry {α : Type} (entry : LeanIn.Runtime.PinnedEntry α) (reason : IO.Error) :
    LeanIn.Task.Async LeanIn.Runtime.PinnedEntryCancel :=
  LeanIn.Task.Async.ofIO (LeanIn.Runtime.PinnedEntry.cancel entry reason)

/-! ## Lane latches and bounded FIFO -/

/-- A one-shot completion cell resolved by the owner-lane actor and awaited by its caller. -/
structure Latch (α : Type) where
  /-- The join cell the outcome is published into. -/
  cell : LeanIn.Task.Join (Except Error α)
  /-- The awaiting worker's foreign-safe lane push, captured when the caller awaits so a
  resolution resumes the caller on its own worker lane instead of migrating it. -/
  waiterPush : IO.Ref (Option (LeanIn.Task.Item → BaseIO Unit))

/-- A fresh unresolved latch. -/
def Latch.new {α : Type} : IO (Latch α) := do
  pure ⟨← LeanIn.Task.Join.new, ← IO.mkRef (none : Option (LeanIn.Task.Item → BaseIO Unit))⟩

/-- Publish the latch's outcome first-wins, resuming the waiter on the lane it captured. -/
def Latch.resolve {α : Type} (latch : Latch α)
    (fallbackPush : LeanIn.Task.Item → BaseIO Unit) (value : Except Error α) : IO Unit := do
  let push ← match ← latch.waiterPush.get with
    | some push => pure push
    | none => pure fallbackPush
  let _ ← LeanIn.Task.Join.resolveFirst? latch.cell push value
  pure ()

/-- Await the latch's outcome in the caller's own task context. The owner-lane delivery push
of the awaiting worker is captured so the resolving actor resumes the caller on that worker. -/
def Latch.await {α : Type} (latch : Latch α) :
    LeanIn.Task.Async (Except Error α) :=
  ⟨fun k ctx => do
    match ctx.ownerWake? with
    | some ownerPush =>
        let push : LeanIn.Task.Item → BaseIO Unit := fun item => do
          let _ ← ownerPush item
          pure ()
        latch.waiterPush.set (some push)
    | none => pure ()
    LeanIn.Task.Join.onReady latch.cell ctx k⟩

/-- Await any join cell in the caller's own task context. -/
def awaitJoin {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-- Resolve any join cell first-wins. -/
def resolveJoin {α : Type} (cell : LeanIn.Task.Join α)
    (push : LeanIn.Task.Item → BaseIO Unit) (value : α) : IO Unit := do
  let _ ← LeanIn.Task.Join.resolveFirst? cell push value
  pure ()

/-- A bounded FIFO collection with a fixed capacity. -/
structure BoundedFifo (α : Type) where
  /-- The maximum number of retained entries. -/
  limit : Nat := 0
  /-- Retained entries, oldest first. -/
  items : Array α := #[]

/-- An empty bounded FIFO of capacity `limit`. -/
def BoundedFifo.empty {α : Type} (limit : Nat) : BoundedFifo α :=
  { limit := limit, items := #[] }

/-- Append `item` when the queue is below its limit. -/
def BoundedFifo.push? {α : Type} (queue : BoundedFifo α) (item : α) :
    Option (BoundedFifo α) :=
  if queue.items.size < queue.limit then
    some { queue with items := queue.items.push item }
  else
    none

/-- Remove the oldest entry, or `none` when empty. -/
def BoundedFifo.pop? {α : Type} (queue : BoundedFifo α) :
    Option (α × BoundedFifo α) :=
  match queue.items[0]? with
  | some item =>
      some (item, { queue with items := queue.items.extract 1 queue.items.size })
  | none => none

/-- The number of retained entries. -/
def BoundedFifo.size {α : Type} (queue : BoundedFifo α) : Nat :=
  queue.items.size

/-- A fresh one-shot stop task for one exchange's `Controls`. -/
def newStopTask : IO (LeanIn.Task.Task Unit) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let token ← LeanIn.Task.Cancel.new
  pure ⟨cell, token⟩

/-- Whether a stop task can be handed to another exchange: its cancellation token is unset and
its join cell is unresolved. A set or cancelled stop must be replaced with a fresh task. -/
def stopTaskReusable (t : LeanIn.Task.Task Unit) : IO Bool := do
  let set ← BaseIO.toIO (LeanIn.Task.Cancel.isSet t.token)
  if set then
    pure false
  else
    match ← LeanIn.Task.Join.value? t.cell with
    | some _ => pure false
    | none => pure true

end TransportLeanin.Client.Internal
