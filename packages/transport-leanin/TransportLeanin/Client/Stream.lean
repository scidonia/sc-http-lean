/-
  Owner-bound live stream handles shared by `Standalone` and the multi-worker `Client`.

  Every public operation observes `Async.currentOwnerLane?` through
  `Internal.checkStreamOwner` before touching the adapter: an absent lane refuses
  `.refusal .unboundContext`, another worker or executor refuses `.refusal .wrongWorker`,
  and only the opening owner lane reaches the pool lease, HTTP/2 connection actor or policy
  driver. Handles never migrate.

  A handle either wraps a raw HTTP/1.1 lease or HTTP/2 stream, or a policy driver that applies
  the shared profile/signer per attempt and hop, retry policy (idempotence and signer
  `allowRetry`), redirect policy, `followRedirects` and body bound over replacement raw
  handles. All driver state stays on the owner lane. An HTTP/2 `.streaming` handle maps
  `next?` onto `H2Connection.nextEvent`, delivering the response head, DATA pieces, optional
  trailers and end in order, and `await` returns the terminal `Response` with its trailers.
  With `retainBody := false`, HTTP/2 `.streaming` is non-retaining: `next?` delivers the same
  head, non-empty data pieces, non-empty trailers and end order without the pure core or
  handle accumulating the body; `await` drains unread events without retaining them,
  acknowledges their data credit, counts delivered and drained application payload octets
  cumulatively for `maxBodyBytes`, and returns the terminal `Response` with metadata and
  trailers and an empty body (cached on repeated `await`). Crossing `maxBodyBytes` returns a
  sticky `.refusal (.bodyTooLarge limit)` and resets only that stream with `RST_STREAM`
  CANCEL, so the connection and siblings stay usable. Unread non-retaining DATA on one stream
  is bounded by the stream receive window (65,535 octets by default, or the connection's
  configured HTTP/2 receive window) and non-retaining DATA
  frames are exempt from the 1,024-frame response budget (header blocks keep that bound).
  With `coalesceChunkSize := some n` (`n > 0`), HTTP/2 `.streaming` coalesces already-queued
  consecutive DATA events up to `n` application payload octets at pop time, without waiting for
  network data; `none` and `some 0` keep per-piece delivery, HTTP/1.1 ignores the option, and
  non-`.streaming` kinds do not coalesce. Replacement and redirect attempts carry the option
  with the other per-call stream options. `StreamHandle.unprocessed?` reports, owner-checked,
  whether an error proves the peer left this handle's allocated stream unprocessed, returning
  `false` when no stream identifier is allocated.

  An HTTP/1.1 `.streaming` handle acquires an `H1Pool` lease and runs
  `Connection.start ... .keepAlive` on the owner lane, then delivers `next?` as the response
  head before any body piece, DATA pieces in wire order (empty pieces omitted), non-empty
  trailers and end; with the default `StreamOptions.retainBody := true`, `await` drains the
  remaining pieces and returns the terminal `Response` with its trailers. With
  `retainBody := false`, HTTP/1.1 `.streaming` is non-retaining: `next?` delivers the same
  head, non-empty data pieces, non-empty trailers and end order without retaining or appending
  the body, and `await` drains any unread pieces without retaining, counts delivered octets
  cumulatively for `maxBodyBytes`, and returns the terminal `Response` with metadata and
  trailers and an empty body (cached on repeated `await`). Non-`.streaming` kinds with
  `retainBody := false` refuse typed as `.refusal (.unsupportedKind …)` before any open;
  default retaining HTTP/2 `.streaming` keeps its assembled body and per-frame event path.
  HTTP/1.1 `.streaming` is request-body write-first: the rendered request head and the whole
  request body or `bodySource` are written before the response head is read, so HTTP/1.1 does
  not interleave request-body streaming with response streaming. HTTP/1.1 `.duplex` remains
  refused typed `.refusal (.unsupportedKind .duplex)` before any pool work. A `.streaming`
  exchange that completes normally returns its carrier to the H1 pool when
  `Connection.reusable?` allows it, so the connection can serve the next request; cancellation,
  deadline, over-bound refusal, abandon or a read failure closes the carrier and removes it
  from the pool instead.
-/
import Http.Session
import Http.Session.Transport
import Http.Telemetry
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
import TransportLeanin.Client.Error
import TransportLeanin.Client.Runtime
import TransportLeanin.Client.H1Pool
import TransportLeanin.Client.H2Connection
import TransportLeanin.Client.Policy

namespace TransportLeanin.Client

open Http

namespace Internal

/-- Map a runtime placement refusal onto the client's existing typed error classes. -/
def mapPlacementRefusal (worker : Nat) :
    LeanIn.Runtime.WorkerPlacementRefusal → Error
  | .invalidWorker =>
      .busy s!"worker placement refused: worker {worker} is outside the executor's lane range"
  | .foreignWorker => .wrongExecutor
  | .stoppedLane => .closed

/-- Place one `Async` action on `worker`'s lane of executor `e` and await it cooperatively.
An out-of-range, foreign or stopped placement is returned as a typed `Error`. -/
def placeOnWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap)
    (worker : Nat) (action : LeanIn.Task.Async α) :
    LeanIn.Task.Async (Except Error α) := do
  match ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.Spawn.spawnOn e worker action) with
  | .error reason => pure (.error (mapPlacementRefusal worker reason))
  | .ok task => pure (.ok (← LeanIn.Task.Async.await task))

/-- Drain one HTTP/1.1 stream into a bounded accumulator on the owner lane. -/
partial def drainStreamObserved
    (run : {β : Type} → LeanIn.Task.Async β → LeanIn.Task.Async β)
    (stream : TransportLeanin.Stream)
    (acc : Http.Wire.BodyAccumulator)
    (observed : IO.Ref Nat) :
    LeanIn.Task.Async (Except Error Response) := do
  match ← run (TransportLeanin.Stream.read? stream) with
  | .error err => pure (.error (errorOfTransportError err))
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
      | .ok next =>
          observed.modify (· + bytes.size)
          drainStreamObserved run stream next observed
  | .ok (some (.trailers _)) => drainStreamObserved run stream acc observed

/-- Drain one HTTP/1.1 stream into a bounded accumulator on the owner lane. -/
partial def drainStream
    (run : {β : Type} → LeanIn.Task.Async β → LeanIn.Task.Async β)
    (stream : TransportLeanin.Stream)
    (acc : Http.Wire.BodyAccumulator) :
    LeanIn.Task.Async (Except Error Response) := do
  let observed ← LeanIn.Task.Async.ofIO (IO.mkRef (0 : Nat))
  drainStreamObserved run stream acc observed

/-- The live HTTP/1.1 handle state guarded by one mutex. -/
structure HandleState where
  stream? : Option TransportLeanin.Stream
  lease : Lease
  head : StreamResponse
  completed : Bool := false
  released : Bool := false
  result? : Option Response := none
  failure? : Option Error := none
  streaming : Bool := false
  headEmitted : Bool := false
  body : ByteArray := ByteArray.empty
  trailers : Array Header := #[]
  ended : Bool := false
  signal? : Option (Http.Session.StreamFailure Error) := none
  retainBody : Bool := true
  deliveredBytes : Nat := 0
  refusal? : Option Http.Session.StreamRefusal := none

/-- The raw backend handle for one concrete attempt. -/
inductive RawHandleBackend where
  | h1 (pool : H1Pool) (state : Std.Mutex HandleState) (limit : Nat)
  | h2 (conn : H2Connection) (handle : H2Handle)
      (kind : Http.Session.StreamKind) (limit : Nat)

/-- The mutable policy state shared by one owner-bound policy stream handle. -/
structure PolicyStreamState where
  raw : RawHandleBackend
  request : Request
  originRequest : Request
  base : Request
  hops : Nat
  remaining : Nat
  attempt : Nat := 1
  bodyStarted? : Option (IO.Ref Bool)
  signal : Option (Http.Session.StreamFailure Error) := none
  deliveryStarted : Bool := false
  deliveredBytes : Nat := 0
  terminalRefusal : Option Http.Session.StreamRefusal := none
  protocol : Option Http.Protocol.Selected := none
  totals : IO.Ref TelemetryTotals
  attemptBytes : IO.Ref Http.Telemetry.PayloadBytes
  completed : Bool := false
  attemptReported : Bool := false

/-- The policy driver attached to a live stream handle: shared settings, the opener for a
replacement raw attempt, per-call options and mutable run state. -/
structure PolicyHandleBackend where
  settings : PolicySettings
  kind : Http.Session.StreamKind
  options : Http.Session.StreamOptions
  retainBody : Bool
  baseLimit : Nat
  openRaw : Request → Http.Session.StreamKind → Nat →
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend)
  state : Std.Mutex PolicyStreamState

/-- Which backend owns a live handle: a raw attempt or a policy driver over raw attempts. -/
inductive HandleBackend where
  | raw (backend : RawHandleBackend)
  | policy (backend : PolicyHandleBackend)

structure HandleImpl where
  binding : OwnerBinding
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

end Internal

/-- An owner-bound live stream handle. -/
def StreamHandle : Type := Internal.handleSpec.ty

namespace Internal

/-- Construct the owner-bound handle representation shared by `Standalone` and `Client`. -/
def mkStreamHandle (impl : HandleImpl) : StreamHandle := handleSpec.ofImpl impl

/-- Project the handle representation for the operations in this module. -/
def handleImpl (handle : StreamHandle) : HandleImpl := handleSpec.toImpl handle

private def streamSignerFailure {Error : Type} (error : Http.Client.SignerFailure) :
    Http.Session.StreamPolicyFailure Error :=
  .stream (.adapterFailure (error.describe))

private def checkBodyBound? (limit : Nat) (size : Nat) :
    Option Http.Session.StreamRefusal :=
  if size > limit then some (.bodyTooLarge limit) else none

private def observeStreamRequestBody (request : Request)
    (bodyStarted? : Option (IO.Ref Bool)) : Request :=
  match bodyStarted? with
  | some started => observeRequestBody request started
  | none => request

private inductive H1AwaitOutcome where
  | success (response : Response) (reusable : Bool) (observed : Nat)
  | failure (error : Error) (observed : Nat)

private inductive H1StreamingAwaitOutcome where
  | success (body : ByteArray) (trailers : Array Header) (reusable : Bool)
      (observed : Nat)
  | failure (error : Error) (observed : Nat)

private inductive H1CountAwaitOutcome where
  | success (trailers : Array Header) (reusable : Bool) (observed : Nat)
  | overBound (observed : Nat)
  | failure (error : Error) (observed : Nat)

/-- Drain the remaining pieces of an HTTP/1.1 `.streaming` response into a bounded accumulator
and accumulate trailing fields in wire order. -/
private partial def drainH1Streaming (stream : TransportLeanin.Stream)
    (body : Http.Wire.BodyAccumulator) (trailers : Array Header)
    (observed : IO.Ref Nat) :
    LeanIn.Task.Async (Except Error (Http.Wire.BodyAccumulator × Array Header)) := do
  match ← TransportLeanin.Stream.read? stream with
  | .error err => pure (.error (errorOfTransportError err))
  | .ok none => pure (.ok (body, trailers))
  | .ok (some (.data bytes)) =>
      match body.add bytes with
      | .error wireError =>
          pure (.error (.transport (.protocolFailed (.wire wireError))))
      | .ok next =>
          observed.modify (· + bytes.size)
          drainH1Streaming stream next trailers observed
  | .ok (some (.trailers fields)) =>
      drainH1Streaming stream body (trailers ++ fields) observed

/-- Drain the remaining pieces of an HTTP/1.1 `.streaming` response without retaining body
bytes, counting each data piece against `limit` and collecting trailing fields in wire order.
Returns `.ok none` when the cumulative count exceeds `limit`. -/
private partial def drainH1StreamingCount (limit : Nat) (stream : TransportLeanin.Stream)
    (count : Nat) (trailers : Array Header) (observed : IO.Ref Nat) :
    LeanIn.Task.Async (Except Error (Option (Nat × Array Header))) := do
  match ← TransportLeanin.Stream.read? stream with
  | .error err => pure (.error (errorOfTransportError err))
  | .ok none => pure (.ok (some (count, trailers)))
  | .ok (some (.data bytes)) =>
      let next := count + bytes.size
      if next > limit then
        pure (.ok none)
      else
        observed.modify (· + bytes.size)
        drainH1StreamingCount limit stream next trailers observed
  | .ok (some (.trailers fields)) =>
      drainH1StreamingCount limit stream count (trailers ++ fields) observed

/-- Pull the next incremental event of an HTTP/1.1 `.streaming` response: the response head
once, then non-empty DATA pieces, non-empty trailers, and end on normal completion. Completion
applies the reusable check and returns the carrier to the pool once; a read failure closes the
stream, releases the carrier without reuse, and records a terminal typed failure. -/
private partial def rawNextH1Streaming (binding : OwnerBinding)
    (pool : H1Pool) (state : Std.Mutex HandleState) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let pre ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
  match pre.refusal?, pre.signal?, pre.failure? with
  | some refusal, _, _ => pure (.error (.refusal refusal))
  | none, some signal, _ => pure (.error (.stream signal))
  | none, none, some err => pure (.error (.stream (.transport err)))
  | none, none, none =>
          if pre.ended then
            pure (.ok none)
          else if !pre.headEmitted then
            let claimed ← LeanIn.Task.Async.ofIO (state.atomically do
              let cur ← get
              if cur.headEmitted || cur.ended || cur.completed then
                pure false
              else
                set { cur with headEmitted := true }
                pure true)
            if claimed then
              pure (.ok (some (.head pre.head)))
            else
              rawNextH1Streaming binding pool state
          else
            match pre.stream? with
            | none =>
                if pre.completed then
                  pure (.ok none)
                else
                  pure (.error (.stream (.transport .closed)))
            | some stream =>
                let pulled ← binding.runAsync (TransportLeanin.Stream.read? stream)
                match pulled with
                | .error err =>
                    let _ ← binding.runAsync (TransportLeanin.Stream.close stream)
                    let _ ← H1Pool.release pool pre.lease false
                    let base := errorOfTransportError err
                    let mapped ← LeanIn.Task.Async.ofIO do
                      if ← H1Pool.drainExpired pool then
                        pure Error.drainDeadline
                      else
                        pure base
                    let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                      let cur ← get
                      set { cur with completed := true, released := true,
                                     stream? := none, ended := true,
                                     failure? := some mapped })
                    pure (.error (.stream (.transport mapped)))
                | .ok none =>
                    let reusableRes ← binding.runAsync
                      (TransportLeanin.Connection.reusable? pre.lease.connection)
                    let reusable :=
                      match reusableRes with
                      | .ok value => value
                      | .error _ => false
                    let decided ← LeanIn.Task.Async.ofIO
                      (α := Except (Http.Session.StreamFailure Error) Bool)
                      (state.atomically do
                        let cur ← get
                        match cur.signal? with
                        | some signal => pure (.error signal)
                        | none =>
                            if cur.completed then
                              pure (.ok false)
                            else
                              let response : Response := {
                                version := cur.head.version
                                status := cur.head.status
                                headers := cur.head.headers
                                body := cur.body
                                trailers := cur.trailers }
                              set { cur with ended := true, completed := true,
                                              stream? := none, released := true,
                                              result? := some response }
                              pure (.ok true))
                    match decided with
                    | .error signal => pure (.error (.stream signal))
                    | .ok false => pure (.ok none)
                    | .ok true =>
                        let _ ← H1Pool.release pool pre.lease reusable
                        pure (.ok (some .end))
                | .ok (some (.data bytes)) =>
                    if bytes.isEmpty then
                      rawNextH1Streaming binding pool state
                    else do
                      let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                        let cur ← get
                        set { cur with
                          deliveredBytes := cur.deliveredBytes + bytes.size
                          body := if cur.retainBody then cur.body ++ bytes else cur.body })
                      pure (.ok (some (.data bytes)))
                | .ok (some (.trailers fields)) =>
                    if fields.isEmpty then
                      rawNextH1Streaming binding pool state
                    else do
                      let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                        let cur ← get
                        set { cur with trailers := cur.trailers ++ fields })
                      pure (.ok (some (.trailers fields)))

/-- Wait for the terminal response of an HTTP/1.1 `.streaming` handle. A cancelled or
deadline-signalled handle reports the typed signal, a cached result is returned unchanged, and
otherwise the remaining pieces are drained under the handle's body bound before the carrier's
reuse check and one release. -/
private def rawAwaitH1Streaming (binding : OwnerBinding) (pool : H1Pool)
    (state : Std.Mutex HandleState) (limit : Nat) :
    LeanIn.Task.Async
      ((Except (Http.Session.StreamPolicyFailure Error) Response) × Nat) := do
  let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
  let reported := if st.retainBody then st.body.size else st.deliveredBytes
  match st.refusal? with
  | some refusal => pure (.error (.refusal refusal), reported)
  | none =>
      match st.signal? with
      | some signal => pure (.error (.stream signal), reported)
      | none =>
          match st.result? with
          | some response =>
              let total := if st.retainBody then response.body.size else st.deliveredBytes
              pure (.ok response, total)
          | none =>
              match st.failure? with
              | some err => pure (.error (.stream (.transport err)), reported)
              | none =>
                  if st.completed then
                    pure (.ok { version := st.head.version, status := st.head.status,
                                headers := st.head.headers, body := st.body,
                                trailers := st.trailers },
                          if st.retainBody then st.body.size else st.deliveredBytes)
                  else
                    match st.stream? with
                    | none => pure (.error (.stream (.transport .closed)), reported)
                    | some stream =>
                        if st.retainBody then
                          let exchange : LeanIn.Task.Async H1StreamingAwaitOutcome := do
                            let observed ← IO.mkRef (0 : Nat)
                            let seed := Http.Wire.BodyAccumulator.bounded limit
                            match seed.add st.body with
                            | .error wireError =>
                                let _ ← TransportLeanin.Stream.close stream
                                pure (.failure (.transport (.protocolFailed (.wire wireError))) 0)
                            | .ok acc =>
                                match ← drainH1Streaming stream acc st.trailers observed with
                                | .error err =>
                                    let seen ← observed.get
                                    let _ ← TransportLeanin.Stream.close stream
                                    pure (.failure err seen)
                                | .ok (acc, trailers) =>
                                    let seen ← observed.get
                                    let reusableRes ← TransportLeanin.Connection.reusable?
                                      st.lease.connection
                                    let reusable :=
                                      match reusableRes with
                                      | .ok value => value
                                      | .error _ => false
                                    pure (.success acc.body trailers reusable seen)
                          match ← binding.runAsync exchange with
                          | .failure err observed => do
                              let _ ← H1Pool.release pool st.lease false
                              let mapped ← LeanIn.Task.Async.ofIO do
                                if ← H1Pool.drainExpired pool then
                                  pure Error.drainDeadline
                                else
                                  pure err
                              let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                                let cur ← get
                                set { cur with completed := true, released := true,
                                               stream? := none, ended := true,
                                               failure? := some mapped })
                              pure (.error (.stream (.transport mapped)), st.body.size + observed)
                          | .success body trailers reusable observed => do
                              let response : Response := {
                                version := st.head.version
                                status := st.head.status
                                headers := st.head.headers
                                body := body
                                trailers := trailers }
                              let installed ← LeanIn.Task.Async.ofIO
                                (α := Except (Http.Session.StreamFailure Error) Bool)
                                (state.atomically do
                                  let cur ← get
                                  match cur.signal? with
                                  | some signal => pure (.error signal)
                                  | none =>
                                      if cur.completed then
                                        pure (.ok false)
                                      else
                                        set { cur with completed := true, released := true,
                                                        stream? := none, ended := true,
                                                        body := body, trailers := trailers,
                                                        result? := some response }
                                        pure (.ok true))
                              match installed with
                              | .error signal =>
                                  pure (.error (.stream signal), st.body.size + observed)
                              | .ok false => pure (.ok response, body.size)
                              | .ok true =>
                                  let _ ← H1Pool.release pool st.lease reusable
                                  pure (.ok response, body.size)
                        else
                          let exchange : LeanIn.Task.Async H1CountAwaitOutcome := do
                            let observed ← IO.mkRef (0 : Nat)
                            match ← drainH1StreamingCount limit stream st.deliveredBytes
                                st.trailers observed with
                            | .error err =>
                                let seen ← observed.get
                                let _ ← TransportLeanin.Stream.close stream
                                pure (.failure err seen)
                            | .ok none =>
                                let seen ← observed.get
                                let _ ← TransportLeanin.Stream.close stream
                                pure (.overBound seen)
                            | .ok (some (_, trailers)) =>
                                let seen ← observed.get
                                let reusableRes ← TransportLeanin.Connection.reusable?
                                  st.lease.connection
                                let reusable :=
                                  match reusableRes with
                                  | .ok value => value
                                  | .error _ => false
                                pure (.success trailers reusable seen)
                          match ← binding.runAsync exchange with
                          | .failure err observed => do
                              let _ ← H1Pool.release pool st.lease false
                              let mapped ← LeanIn.Task.Async.ofIO do
                                if ← H1Pool.drainExpired pool then
                                  pure Error.drainDeadline
                                else
                                  pure err
                              let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                                let cur ← get
                                set { cur with completed := true, released := true,
                                               stream? := none, ended := true,
                                               failure? := some mapped })
                              pure (.error (.stream (.transport mapped)),
                                st.deliveredBytes + observed)
                          | .overBound observed => do
                              let _ ← H1Pool.release pool st.lease false
                              let refusal := Http.Session.StreamRefusal.bodyTooLarge limit
                              let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                                let cur ← get
                                set { cur with completed := true, released := true,
                                               stream? := none, ended := true,
                                               refusal? := some refusal })
                              pure (.error (.refusal refusal),
                                st.deliveredBytes + observed)
                          | .success trailers reusable observed => do
                              let response : Response := {
                                version := st.head.version
                                status := st.head.status
                                headers := st.head.headers
                                body := ByteArray.empty
                                trailers := trailers }
                              let installed ← LeanIn.Task.Async.ofIO
                                (α := Except (Http.Session.StreamFailure Error) Bool)
                                (state.atomically do
                                  let cur ← get
                                  match cur.signal? with
                                  | some signal => pure (.error signal)
                                  | none =>
                                      if cur.completed then
                                        pure (.ok false)
                                      else
                                        set { cur with completed := true, released := true,
                                                        stream? := none, ended := true,
                                                        trailers := trailers,
                                                        result? := some response }
                                        pure (.ok true))
                              match installed with
                              | .error signal =>
                                  pure (.error (.stream signal),
                                    st.deliveredBytes + observed)
                              | .ok false =>
                                  pure (.ok response, st.deliveredBytes + observed)
                              | .ok true =>
                                  let _ ← H1Pool.release pool st.lease reusable
                                  pure (.ok response, st.deliveredBytes + observed)

/-- Cancel or deadline-signal a live HTTP/1.1 `.streaming` handle: claim the terminal outcome
once, close the stream, release the carrier without reuse, and record the typed signal for
later `next?`/`await` calls. A completed handle is left unchanged. -/
private def rawSignalH1Streaming (binding : OwnerBinding) (pool : H1Pool)
    (state : Std.Mutex HandleState) (signal : Http.Session.StreamFailure Error) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let claim ← LeanIn.Task.Async.ofIO (state.atomically do
    let cur ← get
    if cur.completed then
      pure none
    else
      set { cur with completed := true, released := true, stream? := none,
                     signal? := some signal }
      pure (some (cur.lease, cur.stream?)))
  match claim with
  | none => pure (.ok ())
  | some (lease, stream?) => do
      match stream? with
      | some stream =>
          let _ ← binding.runAsync (TransportLeanin.Stream.close stream)
          pure ()
      | none => pure ()
      let _ ← H1Pool.release pool lease false
      pure (.ok ())

/-! ## Raw backend operations -/

private def rawStreamId? (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) (Option UInt32)) := do
  let _ := binding
  match backend with
  | .h1 _ _ _ => pure (.ok none)
  | .h2 conn handle _ _ =>
      match ← H2Connection.streamId? conn handle with
      | .ok id? => pure (.ok id?)
      | .error err => pure (.error (.stream (.transport err)))

private def rawNext? (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let _ := binding
  match backend with
  | .h1 pool state _ => do
      let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
      if st.streaming then
        rawNextH1Streaming binding pool state
      else
        pure (.ok none)
  | .h2 conn handle kind _ =>
      match kind with
      | .awaitOnly => pure (.ok none)
      | .duplex =>
          match ← H2Connection.nextPiece conn handle with
          | .ok none => pure (.ok none)
          | .ok (some bytes) => pure (.ok (some (.piece (.data bytes))))
          | .error err => pure (.error (.stream (.transport err)))
      | .subscription =>
          match ← H2Connection.nextPiece conn handle with
          | .ok none => pure (.ok none)
          | .ok (some bytes) => pure (.ok (some (.message bytes)))
          | .error err => pure (.error (.stream (.transport err)))
      | .streaming =>
          match ← H2Connection.nextEvent conn handle with
          | .event? none => pure (.ok none)
          | .event? (some event) => pure (.ok (some event))
          | .refusal refusal => pure (.error (.refusal refusal))
          | .failure err =>
              match err with
              | .transport te =>
                  if te.isCancelled then
                    pure (.error (.stream .cancelled))
                  else if te.isDeadlineExpired then
                    pure (.error (.stream .deadline))
                  else
                    pure (.error (.stream (.transport err)))
              | _ => pure (.error (.stream (.transport err)))

private def rawAwaitObserved (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      ((Except (Http.Session.StreamPolicyFailure Error) Response) × Nat) := do
  match backend with
  | .h2 conn handle _ limit =>
      let result ← H2Connection.awaitResponse conn handle
      let delivered ← LeanIn.Task.Async.ofIO
        (H2Connection.deliveredResponseBytes conn handle)
      match result with
      | .error err => pure (.error (.stream (.transport err)), delivered)
      | .ok result =>
          match result with
          | .response response =>
              let total := if response.body.size > 0 then response.body.size else delivered
              if response.body.size > limit then
                pure (.error (.refusal (.bodyTooLarge limit)), total)
              else
                pure (.ok response, total)
          | .cancelled => pure (.error (.stream .cancelled), delivered)
          | .deadline => pure (.error (.stream .deadline), delivered)
          | .refused refusal => pure (.error (.refusal refusal), delivered)
          | .failure err => pure (.error (.stream (.transport err)), delivered)
  | .h1 pool state limit =>
      let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
      if st.streaming then
        rawAwaitH1Streaming binding pool state limit
      else
        match st.result? with
        | some response => pure (.ok response, response.body.size)
        | none =>
            match st.failure? with
            | some err => pure (.error (.stream (.transport err)), 0)
            | none =>
                match st.stream? with
                | none =>
                    if st.completed then
                      pure (.ok { version := st.head.version, status := st.head.status,
                                  headers := st.head.headers, body := ByteArray.empty }, 0)
                    else
                      pure (.error (.stream (.transport .closed)), 0)
                | some stream =>
                    let exchange : LeanIn.Task.Async H1AwaitOutcome := do
                      let observed ← IO.mkRef (0 : Nat)
                      match ← drainStreamObserved (fun action => action) stream
                          (Http.Wire.BodyAccumulator.bounded limit) observed with
                      | .error err =>
                          let seen ← observed.get
                          let _ ← TransportLeanin.Stream.close stream
                          pure (.failure err seen)
                      | .ok response =>
                          let seen ← observed.get
                          let reusableRes ←
                            TransportLeanin.Connection.reusable? st.lease.connection
                          let reusable :=
                            match reusableRes with
                            | .ok value => value
                            | .error _ => false
                          pure (.success response reusable seen)
                    match ← binding.runAsync exchange with
                    | .failure err observed => do
                        let _ ← H1Pool.release pool st.lease false
                        let mapped ← LeanIn.Task.Async.ofIO do
                          if ← H1Pool.drainExpired pool then pure Error.drainDeadline else pure err
                        let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                          let cur ← get
                          set { cur with completed := true, released := true,
                                         stream? := none, failure? := some mapped })
                        pure (.error (.stream (.transport mapped)), observed)
                    | .success response reusable observed => do
                        let _ ← H1Pool.release pool st.lease reusable
                        let _ ← LeanIn.Task.Async.ofIO (state.atomically do
                          let cur ← get
                          set { cur with completed := true, released := true,
                                         stream? := none, result? := some response })
                        pure (.ok response, observed)

private def rawAwait (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  let (outcome, _) ← rawAwaitObserved binding backend
  pure outcome

private def rawComplete (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let _ := binding
  match backend with
  | .h1 _ _ _ => pure (.ok ())
  | .h2 conn handle kind _ =>
      match kind with
      | .subscription =>
          match ← H2Connection.completeStream conn handle with
          | .ok () => pure (.ok ())
          | .error err => pure (.error (.stream (.transport err)))
      | _ => pure (.ok ())

private def rawCancel (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  match backend with
  | .h2 conn handle _ _ =>
      match ← H2Connection.cancelStream conn handle with
      | .ok () => pure (.ok ())
      | .error err => pure (.error (.stream (.transport err)))
  | .h1 pool state _ => do
      let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
      if st.streaming then
        rawSignalH1Streaming binding pool state .cancelled
      else
        match st.stream? with
        | some stream => do
            let _ ← binding.runAsync (TransportLeanin.Stream.close stream)
            let _ ← H1Pool.release pool st.lease false
            let _ ← LeanIn.Task.Async.ofIO (state.atomically do
              let cur ← get
              set { cur with completed := true, released := true, stream? := none })
            pure (.ok ())
        | none => pure (.ok ())

private def rawDeadline (binding : OwnerBinding) (backend : RawHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  match backend with
  | .h2 conn handle _ _ =>
      match ← H2Connection.deadlineStream conn handle with
      | .ok () => pure (.ok ())
      | .error err => pure (.error (.stream (.transport err)))
  | .h1 pool state _ => do
      let st ← LeanIn.Task.Async.ofIO (state.atomically do pure (← get))
      if st.streaming then
        rawSignalH1Streaming binding pool state .deadline
      else
        match st.stream? with
        | some stream => do
            let _ ← binding.runAsync (TransportLeanin.Stream.close stream)
            let _ ← H1Pool.release pool st.lease false
            let _ ← LeanIn.Task.Async.ofIO (state.atomically do
              let cur ← get
              set { cur with completed := true, released := true, stream? := none })
            pure (.ok ())
        | none => pure (.ok ())

/-! ## Policy stream operations -/

/-- Configure the non-retaining body flag on an HTTP/1.1 raw handle under its mutex; an HTTP/2
raw handle already carries its response mode and coalescing target from
`H2Connection.openStream`. -/
private def configureRawRetainBody (raw : RawHandleBackend) (retainBody : Bool) :
    LeanIn.Task.Async Unit := do
  match raw with
  | .h1 _ state _ =>
      LeanIn.Task.Async.ofIO (state.atomically do
        let cur ← get
        set { cur with retainBody := retainBody })
  | .h2 _ _ _ _ => pure ()

private def finishPolicyBounded (pb : PolicyHandleBackend) (response : Response) :
    Except (Http.Session.StreamPolicyFailure Error) Response :=
  let limit := pb.options.maxBodyBytes.getD pb.baseLimit
  match checkBodyBound? limit response.body.size with
  | some refusal => .error (.refusal refusal)
  | none => .ok response

private def policyNotCompleted (pb : PolicyHandleBackend) :
    LeanIn.Task.Async Bool :=
  LeanIn.Task.Async.ofIO (pb.state.atomically do pure !(← get).completed)

private def claimPolicyAttempt (pb : PolicyHandleBackend) :
    LeanIn.Task.Async Bool :=
  LeanIn.Task.Async.ofIO (pb.state.atomically do
    let st ← get
    if st.completed || st.attemptReported then
      pure false
    else
      set { st with attemptReported := true }
      pure true)

private def emitPolicyAttemptOnce (pb : PolicyHandleBackend)
    (hop attempt : Nat) (bytesRef : IO.Ref Http.Telemetry.PayloadBytes)
    (outcome : Http.Telemetry.Outcome) : LeanIn.Task.Async Unit := do
  if ← claimPolicyAttempt pb then
    LeanIn.Task.Async.ofIO (emitAttempt pb.settings bytesRef hop attempt outcome)

private def completePolicyTelemetry (pb : PolicyHandleBackend)
    (outcome : Http.Telemetry.Outcome) : LeanIn.Task.Async Unit := do
  let claim ← LeanIn.Task.Async.ofIO (pb.state.atomically do
    let st ← get
    if st.completed then
      pure none
    else
      set { st with completed := true }
      let totals ← st.totals.get
      pure (some (st.originRequest, totals)))
  match claim with
  | none => pure ()
  | some (request, totals) =>
      LeanIn.Task.Async.ofIO
        (emitClientComplete pb.settings request outcome totals)

private def finishPolicyTelemetry (pb : PolicyHandleBackend)
    (outcome : Except (Http.Session.StreamPolicyFailure Error) Response) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  completePolicyTelemetry pb (outcomeOfPolicyResult outcome)
  pure outcome

private def finishPolicyRefusal (pb : PolicyHandleBackend)
    (refusal : Http.Session.StreamRefusal) : LeanIn.Task.Async Unit := do
  let claimed ← LeanIn.Task.Async.ofIO (pb.state.atomically do
    let st ← get
    let st :=
      if st.terminalRefusal.isNone then { st with terminalRefusal := some refusal } else st
    if st.completed then
      set st
      pure none
    else
      let emitAttemptObs := !st.attemptReported
      set { st with completed := true, attemptReported := true }
      let totals ← st.totals.get
      pure (some (st.originRequest, totals, st.attemptBytes, st.hops, st.attempt,
        emitAttemptObs)))
  match claimed with
  | none => pure ()
  | some (request, totals, attemptBytes, hops, attempt, emitAttemptObs) => do
      if emitAttemptObs then
        LeanIn.Task.Async.ofIO (emitAttempt pb.settings attemptBytes hops attempt
          (outcomeOfStreamRefusal refusal))
      LeanIn.Task.Async.ofIO
        (emitClientComplete pb.settings request (outcomeOfStreamRefusal refusal) totals)

private partial def policyAwait (binding : OwnerBinding) (pb : PolicyHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  let snapshot ← LeanIn.Task.Async.ofIO (pb.state.atomically do pure (← get))
  match snapshot.terminalRefusal with
  | some refusal => pure (.error (.refusal refusal))
  | none => do
      let raw := snapshot.raw
      let request := snapshot.request
      let base := snapshot.base
      let hops := snapshot.hops
      let remaining := snapshot.remaining
      let attempt := snapshot.attempt
      let bodyStarted? := snapshot.bodyStarted?
      let deliveryStarted := snapshot.deliveryStarted
      let totals := snapshot.totals
      let attemptBytes := snapshot.attemptBytes
      let (outcome, totalBytes) ← rawAwaitObserved binding raw
      -- A raw body-bound refusal is recorded on the policy handle so later `next?`/`await` calls
      -- return the same sticky refusal.
      match outcome with
      | .error (.refusal refusal) =>
          LeanIn.Task.Async.ofIO (pb.state.atomically do
            let st ← get
            if st.terminalRefusal.isNone then
              set { st with terminalRefusal := some refusal })
      | _ => pure ()
      if ← policyNotCompleted pb then
        let reported ← LeanIn.Task.Async.ofIO attemptBytes.get
        let remainder :=
          if totalBytes > reported.responseBytes then
            totalBytes - reported.responseBytes
          else 0
        LeanIn.Task.Async.ofIO
          (emitPayload pb.settings totals attemptBytes hops attempt .response remainder)
      emitPolicyAttemptOnce pb hops attempt attemptBytes (outcomeOfPolicyResult outcome)
      let sourceStarted ←
        match bodyStarted? with
        | some bodyStarted => LeanIn.Task.Async.ofIO bodyStarted.get
        | none => pure false
      let started := deliveryStarted || sourceStarted
      let idempotent := Http.Policy.Retry.isIdempotent request.method
      let replay? : Option Nat ←
        if !signerAllowsReplay pb.settings then
          pure none
        else
          match outcome with
          | .ok response =>
              if started then pure none
              else
                let failed : Http.Policy.Retry.Attempt Nat :=
                  { attempt := attempt, code := some response.status.code }
                pure (replayDelay? pb.settings idempotent failed)
          | .error (.stream (.transport error)) =>
              if started then pure none
              else
                match classifyError error with
                | .permanent => pure none
                | .retryable =>
                    let failed : Http.Policy.Retry.Attempt Nat :=
                      { attempt := attempt, transportFailure := true }
                    pure (replayDelay? pb.settings idempotent failed)
                | .unprocessed =>
                    let failed : Http.Policy.Retry.Attempt Nat :=
                      { attempt := attempt, transportFailure := true }
                    pure (replayDelay? pb.settings idempotent failed)
          | _ => pure none
      match replay? with
      | some delayMs => do
          let sig? ← LeanIn.Task.Async.ofIO (pb.state.atomically do pure (← get).signal)
          match sig? with
          | some failure =>
              completePolicyTelemetry pb (outcomeOfStreamFailure failure)
              pure (.error (.stream failure))
          | none => do
              if ← policyNotCompleted pb then
                LeanIn.Task.Async.ofIO
                  (emitRetry pb.settings totals hops attempt delayMs
                    (outcomeOfPolicyResult outcome))
              match ← signAttempt pb.settings hops (attempt + 1) base with
              | .error signerFailure =>
                  completePolicyTelemetry pb (.failure .signer)
                  pure (.error (streamSignerFailure signerFailure))
              | .ok nextSigned => do
                  let nextPrepared ← LeanIn.Task.Async.ofIO
                    (prepareAttemptRequest pb.settings hops (attempt + 1) nextSigned)
                  let nextAttemptBytes ← LeanIn.Task.Async.ofIO
                    (IO.mkRef ({} : Http.Telemetry.PayloadBytes))
                  LeanIn.Task.Async.ofIO
                    (emitWholeBodyRequestBytes pb.settings totals nextAttemptBytes hops
                      (attempt + 1) nextPrepared)
                  let counted := countRequestBody pb.settings totals nextAttemptBytes hops
                    (attempt + 1) nextPrepared
                  let submitRequest := observeStreamRequestBody counted bodyStarted?
                  let _ ← rawCancel binding raw
                  let limit := pb.options.maxBodyBytes.getD pb.baseLimit
                  match ← pb.openRaw submitRequest pb.kind limit with
                  | .error failure =>
                      let sig2? ← LeanIn.Task.Async.ofIO
                        (pb.state.atomically do pure (← get).signal)
                      match sig2? with
                      | some signal =>
                          completePolicyTelemetry pb (outcomeOfStreamFailure signal)
                          pure (.error (.stream signal))
                      | none => do
                          if ← policyNotCompleted pb then
                            LeanIn.Task.Async.ofIO
                              (emitAttempt pb.settings nextAttemptBytes hops (attempt + 1)
                                (outcomeOfPolicyFailure failure))
                          completePolicyTelemetry pb (outcomeOfPolicyFailure failure)
                          pure (.error failure)
                  | .ok nextRaw =>
                      let _ ← configureRawRetainBody nextRaw pb.retainBody
                      let installed ← LeanIn.Task.Async.ofIO (pb.state.atomically do
                        let st ← get
                        match st.signal with
                        | some failure => pure (some failure)
                        | none =>
                            set { st with raw := nextRaw, request := nextSigned, attempt := attempt + 1, attemptBytes := nextAttemptBytes, attemptReported := false }
                            pure none)
                      match installed with
                      | some failure => do
                          let _ ← rawCancel binding nextRaw
                          completePolicyTelemetry pb (outcomeOfStreamFailure failure)
                          pure (.error (.stream failure))
                      | none => policyAwait binding pb
      | none =>
          match outcome with
          | .error failure =>
              completePolicyTelemetry pb (outcomeOfPolicyFailure failure)
              pure (.error failure)
          | .ok response => do
              if !pb.options.followRedirects then
                finishPolicyTelemetry pb (finishPolicyBounded pb response)
              else
                match resolveRedirectStep pb.settings base response hops with
                | .notFollowable =>
                    finishPolicyTelemetry pb (finishPolicyBounded pb response)
                | .noLocation =>
                    finishPolicyTelemetry pb (finishPolicyBounded pb response)
                | .unsupported reference =>
                    if ← policyNotCompleted pb then
                      LeanIn.Task.Async.ofIO
                        (emitRedirect pb.settings hops response.status .unsupportedLocation)
                    let failure : Except (Http.Session.StreamPolicyFailure Error) Response :=
                      .error (.refusal (.unsupportedLocation reference))
                    finishPolicyTelemetry pb failure
                | .decided _ _ decision =>
                    match decision with
                    | .notFollowed _ =>
                        if ← policyNotCompleted pb then
                          LeanIn.Task.Async.ofIO
                            (emitRedirect pb.settings hops response.status
                              (redirectKindOfDecision decision))
                        finishPolicyTelemetry pb (finishPolicyBounded pb response)
                    | .follow next =>
                        let retainsStartedSource :=
                          next.request.bodySource.isSome && sourceStarted
                        let continuesDelivered := deliveryStarted
                        if retainsStartedSource || continuesDelivered then
                          if ← policyNotCompleted pb then
                            LeanIn.Task.Async.ofIO
                              (emitRedirect pb.settings hops response.status .blocked)
                          finishPolicyTelemetry pb (finishPolicyBounded pb response)
                        else
                          match remaining with
                          | 0 =>
                              finishPolicyTelemetry pb (finishPolicyBounded pb response)
                          | remaining + 1 => do
                              if ← policyNotCompleted pb then
                                LeanIn.Task.Async.ofIO
                                  (emitRedirect pb.settings hops response.status .followed)
                              let hopBase ← LeanIn.Task.Async.ofIO
                                (prepareHopRequest pb.settings next.followed next.request)
                              if ← policyNotCompleted pb then
                                LeanIn.Task.Async.ofIO
                                  (totals.modify fun current =>
                                    { current with redirects := current.redirects + 1 })
                              match ← signAttempt pb.settings next.followed 1 hopBase with
                              | .error signerFailure =>
                                  completePolicyTelemetry pb (.failure .signer)
                                  pure (.error (streamSignerFailure signerFailure))
                              | .ok nextSigned => do
                                  let nextPrepared ← LeanIn.Task.Async.ofIO
                                    (prepareAttemptRequest pb.settings next.followed 1 nextSigned)
                                  let nextAttemptBytes ← LeanIn.Task.Async.ofIO
                                    (IO.mkRef ({} : Http.Telemetry.PayloadBytes))
                                  let newBodyStarted? ← LeanIn.Task.Async.ofIO do
                                    match nextPrepared.bodySource with
                                    | some _ => pure (some (← IO.mkRef false))
                                    | none => pure none
                                  LeanIn.Task.Async.ofIO
                                    (emitWholeBodyRequestBytes pb.settings totals
                                      nextAttemptBytes next.followed 1 nextPrepared)
                                  let counted := countRequestBody pb.settings totals
                                    nextAttemptBytes next.followed 1 nextPrepared
                                  let submitRequest :=
                                    observeStreamRequestBody counted newBodyStarted?
                                  let _ ← rawCancel binding raw
                                  let limit := pb.options.maxBodyBytes.getD pb.baseLimit
                                  match ← pb.openRaw submitRequest pb.kind limit with
                                  | .error failure => do
                                      if ← policyNotCompleted pb then
                                        LeanIn.Task.Async.ofIO
                                          (emitAttempt pb.settings nextAttemptBytes
                                            next.followed 1 (outcomeOfPolicyFailure failure))
                                      completePolicyTelemetry pb
                                        (outcomeOfPolicyFailure failure)
                                      pure (.error failure)
                                  | .ok nextRaw => do
                                      let _ ← configureRawRetainBody nextRaw pb.retainBody
                                      let installed ← LeanIn.Task.Async.ofIO
                                        (pb.state.atomically do
                                          let st ← get
                                          match st.signal with
                                          | some failure => pure (some failure)
                                          | none =>
                                              set { st with raw := nextRaw, request := nextSigned, base := hopBase, hops := next.followed, remaining := remaining, attempt := 1, bodyStarted? := newBodyStarted?, deliveryStarted := false, deliveredBytes := 0, terminalRefusal := none, attemptBytes := nextAttemptBytes, attemptReported := false }
                                              pure none)
                                      match installed with
                                      | some failure => do
                                          let _ ← rawCancel binding nextRaw
                                          completePolicyTelemetry pb
                                            (outcomeOfStreamFailure failure)
                                          pure (.error (.stream failure))
                                      | none => policyAwait binding pb

private def policyNext? (binding : OwnerBinding) (pb : PolicyHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let _ := binding
  if pb.kind == .awaitOnly then
    pure (.ok none)
  else do
    let snapshot ← LeanIn.Task.Async.ofIO (pb.state.atomically do pure (← get))
    match snapshot.terminalRefusal with
    | some refusal => pure (.error (.refusal refusal))
    | none =>
        let raw := snapshot.raw
        match ← rawNext? binding raw with
        | .error (.refusal refusal) => do
            finishPolicyRefusal pb refusal
            pure (.error (.refusal refusal))
        | .error failure => pure (.error failure)
        | .ok none => pure (.ok none)
        | .ok (some event) => do
            let bytes :=
              match event with
              | .piece (.data data) => data.size
              | .piece (.trailers _) => 0
              | .message payload => payload.size
              | .head _ => 0
              | .data data => data.size
              | .trailers _ => 0
              | .end => 0
            let limit := pb.options.maxBodyBytes.getD pb.baseLimit
            let updated ← LeanIn.Task.Async.ofIO
              (α := Except Http.Session.StreamRefusal Http.Session.StreamEvent)
              (pb.state.atomically do
                let st ← get
                let total := st.deliveredBytes + bytes
                match checkBodyBound? limit total with
                | some refusal =>
                    set { st with terminalRefusal := some refusal }
                    pure (.error refusal)
                | none =>
                    set { st with deliveredBytes := total, deliveryStarted := true }
                    pure (.ok event))
            match updated with
            | .error refusal => do
                let _ ← rawCancel binding raw
                finishPolicyRefusal pb refusal
                pure (.error (.refusal refusal))
            | .ok event => do
                if ← policyNotCompleted pb then
                  LeanIn.Task.Async.ofIO
                    (emitPayload pb.settings snapshot.totals snapshot.attemptBytes
                      snapshot.hops snapshot.attempt .response bytes)
                pure (.ok (some event))

private def policyCompleteRaw (binding : OwnerBinding) (pb : PolicyHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  match pb.kind with
  | .subscription =>
      let raw ← LeanIn.Task.Async.ofIO (pb.state.atomically do pure (← get).raw)
      rawComplete binding raw
  | _ => pure (.ok ())

private def policySignal (binding : OwnerBinding) (pb : PolicyHandleBackend)
    (signal : Http.Session.StreamFailure Error)
    (forward : OwnerBinding → RawHandleBackend →
      LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) Unit)) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let outcome : Http.Telemetry.Outcome :=
    match signal with
    | .cancelled => .failure .cancelled
    | .deadline => .failure .deadline
    | other => outcomeOfStreamFailure other
  let (raw, claim) ← LeanIn.Task.Async.ofIO (pb.state.atomically do
    let st ← get
    if st.completed then
      set { st with signal := some signal }
      pure (st.raw, none)
    else
      let previous := st
      set { st with signal := some signal, completed := true }
      let totals ← previous.totals.get
      pure (previous.raw, some (previous.originRequest, totals)))
  let result ← forward binding raw
  match claim with
  | some (request, totals) =>
      LeanIn.Task.Async.ofIO (emitClientComplete pb.settings request outcome totals)
  | none => pure ()
  pure result

private def policyCancel (binding : OwnerBinding) (pb : PolicyHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) :=
  policySignal binding pb .cancelled rawCancel

private def policyDeadline (binding : OwnerBinding) (pb : PolicyHandleBackend) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) :=
  policySignal binding pb .deadline rawDeadline

/-- Open one policy stream: check the attempt budget, prepare and sign the first attempt, open
its raw handle and wrap it in an owner-bound `StreamHandle` whose await applies retry,
redirect, signer and body-bound policy over replacement raw attempts. -/
def openPolicyStream (binding : OwnerBinding) (settings : PolicySettings)
    (openRaw : Request → Http.Session.StreamKind → Nat →
      LeanIn.Task.Async
        (Except (Http.Session.StreamPolicyFailure Error) RawHandleBackend))
    (request : Request) (kind : Http.Session.StreamKind)
    (options : Http.Session.StreamOptions) (baseLimit : Nat) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  if !options.retainBody && kind != .streaming then
    pure (.error (.refusal (.unsupportedKind kind)))
  else if settings.retry.maxAttempts == 0 then
    pure (.error (.stream .invalidRetryBudget))
  else
    match Http.Client.prepareBaseRequest settings.profile request with
    | .error signerFailure => pure (.error (streamSignerFailure signerFailure))
    | .ok base => do
        let protocol ← LeanIn.Task.Async.ofIO settings.protocolHint
        LeanIn.Task.Async.ofIO (settings.telemetry.onClientStart
          { method := request.method, url := request.url, protocol := protocol })
        let hopBase ← LeanIn.Task.Async.ofIO (prepareHopRequest settings 0 base)
        let totals ← LeanIn.Task.Async.ofIO (IO.mkRef ({} : TelemetryTotals))
        let attemptBytes ← LeanIn.Task.Async.ofIO
          (IO.mkRef ({} : Http.Telemetry.PayloadBytes))
        match ← signAttempt settings 0 1 hopBase with
        | .error signerFailure => do
            let currentTotals ← LeanIn.Task.Async.ofIO totals.get
            LeanIn.Task.Async.ofIO (emitClientComplete settings request (.failure .signer)
              currentTotals)
            pure (.error (streamSignerFailure signerFailure))
        | .ok signed => do
            let prepared ← LeanIn.Task.Async.ofIO (prepareAttemptRequest settings 0 1 signed)
            let bodyStarted? ← LeanIn.Task.Async.ofIO do
              match prepared.bodySource with
              | some _ => pure (some (← IO.mkRef false))
              | none => pure none
            LeanIn.Task.Async.ofIO (emitWholeBodyRequestBytes settings totals attemptBytes 0 1
              prepared)
            let counted := countRequestBody settings totals attemptBytes 0 1 prepared
            let submitRequest := observeStreamRequestBody counted bodyStarted?
            let limit := options.maxBodyBytes.getD baseLimit
            match ← openRaw submitRequest kind limit with
            | .error failure => do
                LeanIn.Task.Async.ofIO (emitAttempt settings attemptBytes 0 1
                  (outcomeOfPolicyFailure failure))
                let currentTotals ← LeanIn.Task.Async.ofIO totals.get
                LeanIn.Task.Async.ofIO (emitClientComplete settings request
                  (outcomeOfPolicyFailure failure) currentTotals)
                pure (.error failure)
            | .ok firstRaw =>
                let _ ← configureRawRetainBody firstRaw options.retainBody
                let state ← LeanIn.Task.Async.ofIO (Std.Mutex.new ({
                  raw := firstRaw
                  request := signed
                  originRequest := request
                  base := hopBase
                  hops := 0
                  remaining := settings.redirectLimits.maxRedirects
                  attempt := 1
                  bodyStarted? := bodyStarted?
                  signal := none
                  deliveryStarted := false
                  deliveredBytes := 0
                  terminalRefusal := none
                  protocol := protocol
                  totals := totals
                  attemptBytes := attemptBytes
                  completed := false
                  attemptReported := false } : PolicyStreamState))
                let pb : PolicyHandleBackend := {
                  settings := settings
                  kind := kind
                  options := options
                  retainBody := options.retainBody
                  baseLimit := baseLimit
                  openRaw := openRaw
                  state := state }
                pure (.ok (mkStreamHandle {
                  binding := binding
                  backend := .policy pb }))

end Internal

namespace StreamHandle

/-- Report the stream identifier, or `none` when the transport exposes none. Owner-checked. -/
def streamId? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) (Option UInt32)) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .raw backend => Internal.rawStreamId? impl.binding backend
      | .policy pb =>
          let raw ← LeanIn.Task.Async.ofIO (pb.state.atomically do pure (← get).raw)
          Internal.rawStreamId? impl.binding raw

/-- Whether `error` proves the peer left this handle's allocated stream unprocessed, using the
handle's current raw attempt's stream identifier and matching `Http.Session.h2Unprocessed?`
semantics bound to that identifier. Returns `false` when the handle has no allocated stream
identifier. Owner-checked; the handle remains opaque. -/
def unprocessed? (handle : StreamHandle) (error : Error) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Bool) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      let id? ←
        match impl.backend with
        | .raw backend => Internal.rawStreamId? impl.binding backend
        | .policy pb =>
            let raw ← LeanIn.Task.Async.ofIO (pb.state.atomically do pure (← get).raw)
            Internal.rawStreamId? impl.binding raw
      match id? with
      | .error failure => pure (.error failure)
      | .ok none => pure (.ok false)
      | .ok (some streamId) => pure (.ok (Error.unprocessedFor? streamId error))

/-- Pull the next incremental stream event. Await-only streams never consult the incremental
surface. Owner-checked. -/
def next? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .raw backend => Internal.rawNext? impl.binding backend
      | .policy pb => Internal.policyNext? impl.binding pb

/-- Wait for the stream's terminal response, draining its body under the handle's body bound
(and applying retry/redirect/signer policy for a policy-backed handle). The returned `Response`
carries the trailers assembled from trailing fields, if any. Owner-checked before touching the
stream. -/
def await (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .raw backend => Internal.rawAwait impl.binding backend
      | .policy pb => Internal.policyAwait impl.binding pb

/-- Complete the client side of the stream. Owner-checked. -/
def complete (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .raw backend => Internal.rawComplete impl.binding backend
      | .policy pb => Internal.policyCompleteRaw impl.binding pb

/-- Cancel the stream, closing its connection when the stream is live. Owner-checked first. -/
def cancel (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .raw backend => Internal.rawCancel impl.binding backend
      | .policy pb => Internal.policyCancel impl.binding pb

/-- Deliver the deadline signal, closing the stream when live. Owner-checked first. -/
def deadline (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := Internal.handleImpl handle
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      match impl.backend with
      | .raw backend => Internal.rawDeadline impl.binding backend
      | .policy pb => Internal.policyDeadline impl.binding pb

/-- Report the stream identifier from the handle's owner lane, placing the operation there when
called from another lane or executor. -/
def streamIdOn? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) (Option UInt32)) := do
  let impl := Internal.handleImpl handle
  let binding := impl.binding
  match binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e binding.worker (StreamHandle.streamId? handle) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

/-- Pull the next incremental stream event from the handle's owner lane, placing the operation
there when called from another lane or executor. -/
def nextOn? (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error)
        (Option Http.Session.StreamEvent)) := do
  let impl := Internal.handleImpl handle
  let binding := impl.binding
  match binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e binding.worker (StreamHandle.next? handle) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

/-- Wait for the terminal response from the handle's owner lane, placing the operation there when
called from another lane or executor. -/
def awaitOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Response) := do
  let impl := Internal.handleImpl handle
  let binding := impl.binding
  match binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e binding.worker (StreamHandle.await handle) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

/-- Complete the stream from the handle's owner lane, placing the operation there when called from
another lane or executor. -/
def completeOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := Internal.handleImpl handle
  let binding := impl.binding
  match binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e binding.worker (StreamHandle.complete handle) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

/-- Cancel the stream from the handle's owner lane, placing the operation there when called from
another lane or executor. -/
def cancelOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := Internal.handleImpl handle
  let binding := impl.binding
  match binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e binding.worker (StreamHandle.cancel handle) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

/-- Deliver the deadline signal from the handle's owner lane, placing the operation there when
called from another lane or executor. -/
def deadlineOn (handle : StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure Error) Unit) := do
  let impl := Internal.handleImpl handle
  let binding := impl.binding
  match binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e binding.worker (StreamHandle.deadline handle) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

end StreamHandle

end TransportLeanin.Client
