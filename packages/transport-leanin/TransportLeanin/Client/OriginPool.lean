/-
  Opt-in shared origin pool for the LeanIn client facade.

  An `OriginPool` holds refcounted per-worker entries keyed by `(worker, PoolKey)`; the
  `PoolKey` is the canonical origin plus the connection security, protocol and transport
  configuration, including the TLS server-name override carried by `TlsConfig.serverName`
  (resolver excluded). Multiple `Client`s that reference the pool and use the
  same key on the same worker share one connection backend; a differing key never shares.
  `Client.close` decrements the entries it referenced and an entry closes when its last
  reference drops. `OriginPool.close` refuses new retains/uses with the typed `closed` error
  and closes entries as their references drop; it is idempotent. Standalone clients never
  touch a pool.

  The public surface is the opaque `OriginPool` type and `OriginPool.new`/`OriginPool.close`.
  Retain/release and lookup helpers live under `TransportLeanin.Client.Internal` for the
  client facade.
-/
import Http.Client.Config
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
import TransportLeanin.Client.Runtime
import TransportLeanin.Client.Backend

namespace TransportLeanin.Client

open Http

namespace Internal

/-- One ready pooled backend together with the owner binding and configuration of the entry. -/
structure PoolEntryBackend where
  backend : Backend
  binding : OwnerBinding
  endpoint : EndpointConfig
  controls : IO TransportLeanin.Controls

/-- A retained lease on one pooled entry for one referencing client. -/
structure PooledLease where
  entryId : Nat
  backend : Backend
  binding : OwnerBinding
  endpoint : EndpointConfig
  controls : IO TransportLeanin.Controls

private inductive PoolEntryStatus where
  | pending (latch : Latch PoolEntryBackend)
  | ready (entry : PoolEntryBackend)

private structure PoolEntry where
  id : Nat
  worker : Nat
  key : PoolKey
  refs : Nat := 0
  status : PoolEntryStatus

private structure PoolState where
  nextId : Nat := 0
  entries : Array PoolEntry := #[]
  closed : Bool := false

private structure OriginPoolImpl where
  execToken : LeanIn.Sched.Executor.OwnerToken
  instanceId : Nat
  executor : Sigma (fun cap : Nat => LeanIn.Runtime.Executor cap)
  controls : IO TransportLeanin.Controls
  push : LeanIn.Task.Item → BaseIO Unit
  state : Std.Mutex PoolState

private structure OriginPoolSpec where
  ty : Type
  ofImpl : OriginPoolImpl → ty
  toImpl : ty → OriginPoolImpl

private def originPoolSpecImpl : OriginPoolSpec where
  ty := OriginPoolImpl
  ofImpl := id
  toImpl := id

private opaque originPoolSpec : OriginPoolSpec := originPoolSpecImpl

/-- Internal opaque origin pool representation. -/
def OriginPool : Type := originPoolSpec.ty

private def OriginPool.ofImpl (impl : OriginPoolImpl) : OriginPool :=
  originPoolSpec.ofImpl impl

private def OriginPool.toImpl (pool : OriginPool) : OriginPoolImpl :=
  originPoolSpec.toImpl pool

private def OriginPool.impl (pool : OriginPool) : OriginPoolImpl := OriginPool.toImpl pool

private def findEntryIndex (entries : Array PoolEntry) (worker : Nat) (key : PoolKey) :
    Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i < entries.size then
      match entries[i]? with
      | some entry =>
          if entry.worker == worker && entry.key == key then some i else go (i + 1)
      | none => none
    else none
  go 0

private def findEntryIndexById (entries : Array PoolEntry) (id : Nat) : Option Nat :=
  let rec go (i : Nat) : Option Nat :=
    if i < entries.size then
      match entries[i]? with
      | some entry => if entry.id == id then some i else go (i + 1)
      | none => none
    else none
  go 0

private def mkLease (entryId : Nat) (entry : PoolEntryBackend) : PooledLease :=
  { entryId := entryId
    backend := entry.backend
    binding := entry.binding
    endpoint := entry.endpoint
    controls := entry.controls }

private inductive AcquireDecision where
  | reject (error : Error)
  | ready (entryId : Nat) (entry : PoolEntryBackend)
  | wait (entryId : Nat) (latch : Latch PoolEntryBackend)
  | create (entryId : Nat) (latch : Latch PoolEntryBackend)

private def closeBackendOnWorker {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (entry : PoolEntryBackend) : IO Unit := do
  match ← runLaneIO e entry.binding.worker
      (Backend.close entry.binding entry.backend) with
  | _ => pure ()

end Internal

/-- An opaque shared origin pool. The underlying representation is private to the internal
module, so no public constructor, field or eliminator reaches its state or entries. -/
abbrev OriginPool : Type := Internal.OriginPool

/-- Construct an empty origin pool on executor `e`. No socket is opened and no entry is created. -/
def OriginPool.new {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) : IO OriginPool := do
  let state ← Std.Mutex.new ({} : Internal.PoolState)
  let impl : Internal.OriginPoolImpl := {
    execToken := LeanIn.Sched.Executor.ownerToken e
    instanceId := LeanIn.Sched.Executor.ownerInstanceId e
    executor := ⟨cap, e⟩
    controls := controls
    push := LeanIn.Runtime.sharedPush e
    state := state }
  pure (Internal.OriginPool.ofImpl impl)

namespace Internal

/-- Whether the pool is closed (new retains/uses are refused). -/
def OriginPool.isClosed (pool : OriginPool) : IO Bool :=
  (OriginPool.impl pool).state.atomically do
    pure (← get).closed

/-- Whether executor `e` names the pool's executor. -/
def OriginPool.matchesExecutor {cap : Nat} (pool : OriginPool)
    (e : LeanIn.Runtime.Executor cap) : Bool :=
  LeanIn.Sched.Executor.OwnerToken.same (OriginPool.impl pool).execToken
    (LeanIn.Sched.Executor.ownerToken e)

/-- Acquire (retain) the per-worker entry for `endpoint`'s connection key on the calling
worker's lane, creating its backend lazily and single-flight if absent. Called only from a
client operation already checked against the pool's executor. -/
def OriginPool.acquire (pool : OriginPool) (binding : OwnerBinding)
    (endpoint : Internal.EndpointConfig) (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Internal.PooledLease) := do
  let impl := OriginPool.impl pool
  if !LeanIn.Sched.Executor.OwnerToken.same binding.execToken impl.execToken then
    pure (.error .wrongExecutor)
  else
    let key := endpoint.connection.poolKey endpoint.origin
    let worker := binding.worker
    let decision ← LeanIn.Task.Async.ofIO (α := AcquireDecision) (impl.state.atomically do
      let st ← get
      if st.closed then
        pure (AcquireDecision.reject .closed)
      else
        match findEntryIndex st.entries worker key with
        | some idx =>
            match st.entries[idx]? with
            | some entry =>
                match entry.status with
                | .pending latch => pure (AcquireDecision.wait entry.id latch)
                | .ready readyEntry =>
                    let updated := { entry with refs := entry.refs + 1 }
                    set { st with entries := st.entries.modify idx (fun _ => updated) }
                    pure (AcquireDecision.ready entry.id readyEntry)
            | none => pure (AcquireDecision.reject .closed)
        | none =>
            let latch ← Latch.new (α := PoolEntryBackend)
            let id := st.nextId
            let entry : PoolEntry := {
              id := id, worker := worker, key := key, refs := 1,
              status := .pending latch }
            set { st with nextId := id + 1, entries := st.entries.push entry }
            pure (AcquireDecision.create id latch))
    match decision with
    | .reject error => pure (.error error)
    | .ready entryId entry => pure (.ok (mkLease entryId entry))
    | .wait entryId latch =>
        match ← latch.await with
        | .error error => pure (.error error)
        | .ok readyEntry =>
            let retained ← LeanIn.Task.Async.ofIO (α := Except Error Unit)
              (impl.state.atomically do
                let st ← get
                if st.closed then
                  pure (.error .closed)
                else
                  match findEntryIndexById st.entries entryId with
                  | some idx =>
                      match st.entries[idx]? with
                      | some entry =>
                          let updated := { entry with refs := entry.refs + 1 }
                          set { st with entries := st.entries.modify idx (fun _ => updated) }
                          pure (.ok ())
                      | none => pure (.error .closed)
                  | none => pure (.error .closed))
            match retained with
            | .error error => pure (.error error)
            | .ok () => pure (.ok (mkLease entryId readyEntry))
    | .create entryId latch =>
        let created ←
          match binding.executor with
          | ⟨_, e⟩ => Backend.create e binding endpoint controls
        match created with
        | .error error => do
            LeanIn.Task.Async.ofIO do
              impl.state.atomically do
                let st ← get
                set { st with entries := st.entries.filter (fun e => e.id != entryId) }
            LeanIn.Task.Async.ofIO (Latch.resolve latch impl.push (.error error))
            pure (.error error)
        | .ok backend => do
            let readyEntry : PoolEntryBackend := {
              backend := backend, binding := binding,
              endpoint := endpoint, controls := controls }
            LeanIn.Task.Async.ofIO do
              impl.state.atomically do
                let st ← get
                match findEntryIndexById st.entries entryId with
                | some idx =>
                    set { st with entries := st.entries.modify idx (fun old =>
                      { old with status := .ready readyEntry }) }
                | none => pure ()
            LeanIn.Task.Async.ofIO (Latch.resolve latch impl.push (.ok readyEntry))
            pure (.ok (mkLease entryId readyEntry))

/-- Release one client reference to `entryId`. Returns the entry backend when the reference
count reaches zero so the caller can close it on its owner worker. -/
def OriginPool.release (pool : OriginPool) (entryId : Nat) :
    IO (Option PoolEntryBackend) := do
  let impl := OriginPool.impl pool
  impl.state.atomically do
    let st ← get
    match findEntryIndexById st.entries entryId with
    | none => pure none
    | some idx =>
        match st.entries[idx]? with
        | none => pure none
        | some entry =>
            if entry.refs > 1 then
              let updated := { entry with refs := entry.refs - 1 }
              set { st with entries := st.entries.modify idx (fun _ => updated) }
              pure none
            else
              set { st with entries := st.entries.filter (fun e => e.id != entryId) }
              match entry.status with
              | .ready readyEntry => pure (some readyEntry)
              | .pending _ => pure none

/-- Internal close implementation behind public `OriginPool.close`. -/
def OriginPool.closeImpl (pool : OriginPool) : IO Unit := do
  let impl := OriginPool.impl pool
  let extracted ← impl.state.atomically do
    let st ← get
    if st.closed then
      pure (#[] : Array PoolEntryBackend)
    else
      let readyZero : Array PoolEntryBackend :=
        st.entries.filterMap fun entry =>
          if entry.refs == 0 then
            match entry.status with
            | .ready readyEntry => some readyEntry
            | .pending _ => none
          else none
      let kept := st.entries.filter fun entry => entry.refs != 0
      set { st with closed := true, entries := kept }
      pure readyZero
  match impl.executor with
  | ⟨_, e⟩ =>
      let ownLane ← onOwnExecutorLane e
      let stopping ← LeanIn.Sched.Executor.isStopping e
      if ownLane || stopping then
        pure ()
      else
        for entry in extracted.toList do
          closeBackendOnWorker e entry

end Internal

/-- Close the pool: refuse new retains and uses typed `closed`, close any zero-reference entries
on their owner workers, and close referenced entries as their references drop. Idempotent. -/
def OriginPool.close (pool : OriginPool) : IO Unit :=
  Internal.OriginPool.closeImpl pool

end TransportLeanin.Client
