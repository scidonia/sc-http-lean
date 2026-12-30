/-
  A fixed-authority HTTP/1.1 client over a filesystem-path Unix-domain socket.

  `FixedAuthority` is the connection's one canonical authority: a validated, lowercased host and an
  effective port, built only through `FixedAuthority.of?`. `FixedAuthority.hostHeader` renders the
  canonical `Host` value from those stored fields. `carrier` adapts an owner-lane
  `LeanIn.Runtime.PinnedConn` obtained from `LeanIn.Net.Unix.connectPinned` to the exchange seam's
  `Transport` record. `sessionTransport` is the public `Http.Session.Transport` entry: it refuses a
  request whose URL authority or single `Host` field does not match the fixed authority before any
  connect or write, opens exactly one pinned Unix carrier per `send`/`sendBounded?`, carries one
  closing whole-response HTTP/1.1 exchange, and closes the carrier exactly once on every path.

  The transport never injects, replaces, trims, or canonicalizes `Host`; the caller supplies the
  canonical `Host` field (or its `Http.Session.Config.telemetry.prepareHop` hook does on a followed
  redirect hop). An accepted request is mapped to the fixed authority (`http`, stored canonical
  host, canonical port, the caller's path and query) while the caller's own `Request` value stays
  untouched.

  The carrier operations and the connect require the worker-0 pinned lane of the supplied executor.
  `sessionTransport` requires the calling OS thread to be its carrier loop's exact owner thread and
  to own a registered carrier loop, and refuses before connect or write otherwise.
-/
import LeanIn.Async
import LeanIn.Net.Unix
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Error
import Std.Sync.Mutex
import Http.Session.Transport
import Http.Value
import TransportLeanin.Config
import TransportLeanin.Error
import TransportLeanin.Exchange

namespace TransportLeanin.Unix

open Http

/-- An `IO` action that this module models as infallible. -/
private def liftIO {α : Type} (action : IO α) : EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)

/-- Run a carrier computation on the `LeanIn.Net.Error` channel and hand its result back as a
value, preserving the step's owner-lane context. -/
private def captureNet {α : Type} (action : LeanIn.Task.EAsync LeanIn.Net.Error α) :
    EA (Except LeanIn.Net.Error α) :=
  LeanIn.Task.EAsync.ofAsync action

/-- A carrier failure's text, without re-classifying it. -/
private def netMessage : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is already busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- The detail of a failure, without its class prefix, so it can be named beside a primary failure. -/
private def cleanupDetail : Error → String
  | .cleanupFailed detail => detail
  | error => toString error

/-- The failure to report when releasing the carrier fails while another failure is being reported:
the original failure and the release failure are both named. -/
private def releaseFailure (primary cleanup : Error) : Error :=
  .cleanupFailed s!"{toString primary}; releasing the carrier failed: {cleanupDetail cleanup}"

/-! ## Fixed authority -/

/-- What a host character may not be: brackets, whitespace, or a control character. -/
private def forbiddenHostChar (c : Char) : Bool :=
  c == '[' || c == ']' || c.isWhitespace || c.toNat < 0x20 || c.toNat == 0x7F

/-- Whether a host string contains a colon, using a structural scan. -/
private def hostHasColon : List Char → Bool
  | [] => false
  | c :: rest => c == ':' || hostHasColon rest

/-- The connection's one canonical authority. Its constructor is private: `FixedAuthority.of?` is
the only builder, and the public fields are read-only canonical observations rather than forgeable
identity state. -/
structure FixedAuthority where
  private mk ::
  /-- Canonical lowercase host text, `Http.Url` spelling (IPv6 unbracketed). -/
  host : String
  /-- Effective port, 1..65535; default 80. -/
  port : Nat := 80
deriving Repr, BEq, DecidableEq

/-- Refuses invalid host and port text; canonicalizes an accepted host to lowercase, stores an
IPv6 host unbracketed, and defaults the port to 80. -/
def FixedAuthority.of? (host : String) (port : Nat := 80) : Option FixedAuthority :=
  if host.isEmpty then none
  else if host.toList.any forbiddenHostChar then none
  else if port == 0 || port > 65535 then none
  else
    let lower := host.toLower
    if hostHasColon lower.toList then
      -- A colon-bearing host must be an unbracketed RFC 3986 IPv6 literal; `Url.parse?` validates
      -- the bracketed spelling, and the round-trip confirms it is stored unbracketed and brackets
      -- again on rendering.
      match Http.Url.parse? ("http://[" ++ lower ++ "]/") with
      | some parsed =>
          if parsed.host == lower &&
              Http.Url.authorityHost parsed.host == "[" ++ lower ++ "]" then
            some { host := lower, port := port }
          else none
      | none => none
    else
      some { host := lower, port := port }

/-- The canonical `Host` rendering from the stored fields: `Http.Url.authorityHost host` plus
`:port` only when the port is not 80. -/
def FixedAuthority.hostHeader (authority : FixedAuthority) : String :=
  Http.Url.authorityHost authority.host ++
    (if authority.port == 80 then "" else ":" ++ toString authority.port)

/-! ## Request validation and the fixed-authority mapping -/

/-- Validate a request against the fixed authority before any connect or write: the URL scheme
must be `http`, its effective port and lowercased host must equal the authority, and there must be
exactly one `Host` field whose value equals the canonical rendering exactly. -/
private def validateFixedAuthority (authority : FixedAuthority) (request : Request) :
    Except Error Unit := do
  let scheme := request.url.scheme.toLower
  if scheme != "http" then
    throw (.unsupportedScheme scheme)
  let port := request.url.port.getD 80
  if port == 0 || port > 65535 then
    throw (.invalidUrl s!"port {port} is outside 1..65535")
  if port != authority.port then
    throw (.invalidUrl
      s!"the request names port {port}, but the fixed authority carries port {authority.port}")
  if request.url.host.toLower != authority.host then
    throw (.invalidUrl
      s!"the request names host {request.url.host}, but the fixed authority carries {authority.host}")
  let hosts := request.headers.filter (fun header => header.nameEq "Host")
  match hosts.toList with
  | [] => throw (.invalidHost "the request carries no Host field")
  | [host] =>
      if host.value != authority.hostHeader then
        throw (.invalidHost
          s!"the Host field is {host.value}, but the fixed authority requires {authority.hostHeader}")
  | _ => throw (.invalidHost "the request carries more than one Host field")

/-- The exchange view of an accepted request: the fixed canonical authority, preserving the
caller's path, query, method, headers, and body or body source. The caller's request is untouched. -/
private def fixedAuthorityRequest (authority : FixedAuthority) (request : Request) : Request :=
  { request with
    url := {
      scheme := "http"
      host := authority.host
      port := if authority.port == 80 then none else some authority.port
      path := request.url.path
      query := request.url.query } }

/-! ## The byte-carrier record over a pinned Unix connection -/

/-- Release a pinned Unix connection on its owner lane. `PinnedConn.close` is a `Pinned`-monad
operation, so it is started as a pinned entry on the supplied executor's worker-0 lane and its
settlement is mapped onto this adapter's typed cleanup failure. Off-owner, the pinned entry start
refuses typed and the refusal becomes `.cleanupFailed`. -/
private def closePinnedConn {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (connection : LeanIn.Runtime.PinnedConn) : EA Unit := do
  let started ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Runtime.Pinned.start executor (LeanIn.Runtime.PinnedConn.close connection))
  match started with
  | .error refusal =>
      throw (.cleanupFailed s!"the pinned Unix carrier close was refused: {reprStr refusal}")
  | .ok entry =>
      let settlement ← LeanIn.Task.EAsync.ofAsync (LeanIn.Runtime.PinnedEntry.await entry)
      match settlement with
      | .completed () => pure ()
      | .failed cause =>
          throw (.cleanupFailed s!"the pinned Unix carrier close failed: {cause.toString}")
      | .cancelled reason =>
          throw (.cleanupFailed s!"the pinned Unix carrier close was cancelled: {reason.toString}")
      | .laneStopped =>
          throw (.cleanupFailed "the pinned Unix carrier close stopped with its owner lane")

/-- Best-effort close returning its failure as a value, so a caller that already failed can name
both failures. -/
private def tryClosePinnedConn {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (connection : LeanIn.Runtime.PinnedConn) : EA (Option Error) := do
  try
    closePinnedConn executor connection
    pure none
  catch error => pure (some error)

/-- The byte-carrier record over an already-connected owner-lane `PinnedConn`. `recv` arms
`PinnedConn.recvWith?` with the exchange's relative or absolute per-read bound and the caller's
stop token, translating its outcome to the record's established shape: `.ok none` (per-call
deadline or stall) becomes `.error .deadline`, and `.error .cancelled` (caller stop) becomes
`.ok none` (a stop that won). `send` elides empty bytes and writes nonempty bytes through
`sendAllAsync`. `close` releases the connection on its owner lane through `Pinned.start`. -/
def carrier {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (connection : LeanIn.Runtime.PinnedConn) : TransportLeanin.Transport :=
  { recv := fun controls clock deadline => do
      let outcome ← captureNet
        (LeanIn.Runtime.PinnedConn.recvWith? connection clock
          { size := 65536, deadline := deadline, stop := some controls.stop })
      match outcome with
      | .ok (some (some bytes)) => pure (.ok (some (some bytes)))
      | .ok (some none) => pure (.ok (some none))
      | .ok none => pure (.error .deadline)
      | .error .cancelled => pure (.ok none)
      | .error error => pure (.error error)
    send := fun bytes => do
      if bytes.isEmpty then
        pure ()
      else
        match ← captureNet (LeanIn.Runtime.PinnedConn.sendAllAsync connection #[bytes]) with
        | .ok () => pure ()
        | .error error => throw (.sendFailed (netMessage error))
    close := fun () => closePinnedConn executor connection }

/-! ## Owner-lane dispatch -/

/-- One carrier program dispatched to worker 0's pinned lane, with the first-wins outcome cell the
driving owner thread awaits. Its guarded steps skip once a failure has been published, and every
scheduling route keeps the program on worker 0 while naming the lane the pinned operations verify
against. -/
private structure OwnerCall (β : Type) where
  cancel : LeanIn.Task.Cancel
  cell : LeanIn.Task.Join (Except IO.Error β)
  task : LeanIn.Task.Task (Except IO.Error β)
  push : LeanIn.Task.Item → BaseIO Unit
  published : Std.Mutex Bool

namespace OwnerCall

variable {β : Type}

private def new {cap : Nat} (executor : LeanIn.Runtime.Executor cap) (resultType : Type) :
    IO (OwnerCall resultType) := do
  let cancel ← LeanIn.Task.Cancel.new
  let cell ← (LeanIn.Task.Join.new :
    IO (LeanIn.Task.Join (Except IO.Error resultType)))
  let published ← Std.Mutex.new false
  return {
    cancel := cancel
    cell := cell
    task := ⟨cell, cancel⟩
    push := fun item => LeanIn.Sched.Executor.pushPinnedRaw executor 0 item
    published := published }

private def publish (call : OwnerCall β) (outcome : Except IO.Error β) (cancel : Bool) :
    IO Unit := do
  let won ← call.published.atomically do
    let done ← get
    if done then
      pure false
    else do
      set true
      if cancel then
        BaseIO.toIO call.cancel.set
      pure true
  if won then
    let _ ← LeanIn.Task.Join.resolveFirst? call.cell call.push outcome
    pure ()

private def complete (call : OwnerCall β) (value : β) : IO Unit :=
  call.publish (.ok value) false

private def fail (call : OwnerCall β) (error : IO.Error) : IO Unit :=
  call.publish (.error error) true

private def guard (call : OwnerCall β) (item : LeanIn.Task.Item) : LeanIn.Task.Item :=
  { item with
    act := fun worker => do
      unless ← BaseIO.toIO (LeanIn.Task.Cancel.isSet call.cancel) do
        try item.act worker catch error => call.fail error }

/-- The context a dispatched program's steps run under: every route pins guarded items to worker
0, and the context names worker 0's owner capability and identity lookup so pinned connects and
operations verify the lane. -/
private def context {cap : Nat} (call : OwnerCall β)
    (executor : LeanIn.Runtime.Executor cap) : LeanIn.Task.Ctx :=
  LeanIn.Task.Ctx.at call.cancel
    (fun _ item => LeanIn.Sched.Executor.pushPinnedRaw executor 0
      (LeanIn.Task.Item.sendable (call.guard item)).val)
    (fun item => LeanIn.Sched.Executor.pushPinnedRaw executor 0
      (LeanIn.Task.Item.sendable (call.guard item)).val)
    (fun _ item => LeanIn.Sched.Executor.tryPushPinnedRaw executor 0
      (LeanIn.Task.Item.sendable (call.guard item)).val)
    (LeanIn.Sched.Executor.ownerToken executor) {} 0
    (ownerStop := some
      (LeanIn.Sched.Executor.ownerStop executor
        (LeanIn.Sched.Executor.workerId executor 0)))
    (ownerIdentities := LeanIn.Runtime.ownerIdentities executor)

private def root {cap : Nat} (call : OwnerCall β)
    (executor : LeanIn.Runtime.Executor cap) (program : LeanIn.Task.Async β) :
    LeanIn.Task.Item :=
  call.guard (LeanIn.Task.Item.ofIndexed (some call.cancel) (fun _ =>
    program.step (fun value _ => call.complete value) (call.context executor)))

end OwnerCall

/-- The owner-thread and registered-loop precondition: the calling OS thread must be `lp`'s exact
recorded owner thread, must own a registered carrier loop, and the executor must not be stopping.
Returns the typed refusal before anything is enqueued, connected, or written. -/
private def ownerPrecondition {cap : Nat} (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) : IO (Option Error) := do
  let here := (← IO.getTID).toNat
  match ← lp.ownerTid? with
  | some owner =>
      unless here == owner do
        return some (.connectFailed
          s!"connect: the calling thread ({here}) is not the carrier loop's owner thread ({owner})")
  | none =>
      return some (.connectFailed
        "connect: the carrier loop has no owning carrier thread; the calling thread must own a registered carrier loop")
  unless ← LeanIn.Runtime.Io.ownsCarrierLoop do
    return some (.connectFailed
      "connect: the calling thread does not own a registered carrier loop")
  if ← LeanIn.Sched.Executor.isStopping executor then
    return some (.connectFailed "connect: the executor is stopping")
  return none

/-- Dispatch one carrier program to worker 0's pinned lane of `executor` and drive the calling
owner thread's carrier loop until the program's outcome is delivered. The precondition is checked
before the root is enqueued, so a non-owner call queues nothing. -/
private def dispatchOnOwner {cap : Nat} {β : Type} (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (program : EA β) : IO (Except Error β) := do
  match ← ownerPrecondition executor lp with
  | some error => pure (.error error)
  | none =>
      let call ← OwnerCall.new executor (Except Error β)
      BaseIO.toIO (LeanIn.Sched.Executor.pushPinnedRaw executor 0
        (LeanIn.Task.Item.sendable (call.root executor program)).val)
      let result ← LeanIn.Runtime.runOn lp executor (LeanIn.Task.Async.await call.task)
      match result with
      | .ok value => pure value
      | .error error =>
          pure (.error (.connectFailed s!"the Unix carrier program failed: {error.toString}"))

/-! ## The session transport -/

/-- Whether the caller's absolute exchange deadline has been reached on its clock. -/
private def deadlineReached (controls : Controls) : EA Bool := do
  match controls.deadlineAt with
  | none => pure false
  | some instant =>
      let now ← liftIO controls.clock.now
      pure (instant <= now)

/-- Whether the caller's stop token is already set. -/
private def stopTokenSet (controls : Controls) : EA Bool :=
  liftIO (BaseIO.toIO (LeanIn.Task.Cancel.isSet controls.stop.token))

/-- Refuse a boundary at which the stop token is already set, or the absolute connect deadline is
already reached. -/
private def beforeConnect (controls : Controls) : EA Unit := do
  match controls.deadlineAt with
  | some instant =>
      let now ← liftIO controls.clock.now
      if instant <= now then
        if ← stopTokenSet controls then
          throw (.protocolFailed .cancelled)
        else
          throw (.connectFailed "connect: the deadline expired")
      else if ← stopTokenSet controls then
        throw (.protocolFailed .cancelled)
  | none =>
      if ← stopTokenSet controls then
        throw (.protocolFailed .cancelled)

/-- A connect timeout in whole milliseconds, clamped the way the pinned connect clamps it. -/
private def budgetMilliseconds (timeout : Std.Time.Millisecond.Offset) : Nat :=
  let requested := timeout.toInt
  if requested <= 0 then 0 else requested.toNat.min 0xFFFFFFFF

/-- The pinned Unix connect timeout: the configured timeout clamped to `UInt32`, reduced by the
floored whole-millisecond remainder of the absolute deadline when one is configured. -/
private def connectTimeoutMs (controls : Controls)
    (timeout : Std.Time.Millisecond.Offset) : EA UInt32 := do
  let configured := budgetMilliseconds timeout
  match controls.deadlineAt with
  | none => pure (UInt32.ofNat configured)
  | some instant =>
      let now ← liftIO controls.clock.now
      let remaining := if now < instant then (instant - now) / 1000000 else 0
      let milliseconds := if configured <= remaining then configured else remaining
      pure (UInt32.ofNat milliseconds)

/-- One pinned Unix carrier program: connect once, build the byte carrier, and carry one closing
H1 exchange over it. `exchangeOverTransport` owns and closes the carrier exactly once on every
path; a post-connect deadline closes the fresh connection explicitly before any exchange starts. -/
private def carrierProgram {cap : Nat} (path : ByteArray) (config : Config)
    (executor : LeanIn.Runtime.Executor cap) (request : Request)
    (controls : Controls) (limit? : Option Nat) : EA Response := do
  beforeConnect controls
  let timeoutMs ← connectTimeoutMs controls config.connectTimeout
  let connected ← LeanIn.Task.EAsync.ofAsync
    (LeanIn.Net.Unix.connectPinned executor path timeoutMs)
  let connection ←
    match connected with
    | .ok connection => pure connection
    | .error .timedOut => throw (.connectFailed "connect: the deadline expired")
    | .error (.failed message) => throw (.connectFailed s!"connect: {message}")
    | .error (.local message) => throw (.connectFailed s!"connect: {message}")
  if ← deadlineReached controls then
    let primary := Error.connectFailed "connect: the deadline expired"
    match ← tryClosePinnedConn executor connection with
    | none => throw primary
    | some cleanup => throw (releaseFailure primary cleanup)
  exchangeOverTransport config request controls (carrier executor connection) limit?

/-- Carry one `send` or `sendBounded?` over the fixed-authority Unix carrier. The URL-authority
and single canonical `Host` checks run first; the owner-thread and registered-loop precondition
runs next; only then is a fresh `Controls` obtained and one carrier program dispatched. -/
private def sendOnce {cap : Nat} (path : ByteArray) (authority : FixedAuthority)
    (config : Config) (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (controls : IO Controls)
    (limit? : Option Nat) (request : Request) : IO (Except Error Response) := do
  match validateFixedAuthority authority request with
  | .error error => pure (.error error)
  | .ok () =>
      match ← ownerPrecondition executor lp with
      | some error => pure (.error error)
      | none =>
          let exchangeControls ← controls
          let mapped := fixedAuthorityRequest authority request
          dispatchOnOwner executor lp
            (carrierProgram path config executor mapped exchangeControls limit?)

/-- The public `Http.Session.Transport` over a fixed-authority Unix-domain socket. Only `send`
and `sendBounded?` are provided; every other capability stays absent. Each call validates the
request's URL authority and single canonical `Host` field before any connect or write, requires
the calling OS thread to own the supplied carrier loop, opens one pinned Unix carrier per attempt,
carries one closing whole-response HTTP/1.1 exchange, and closes the carrier exactly once. -/
def sessionTransport {cap : Nat}
    (path : ByteArray)
    (authority : FixedAuthority)
    (config : TransportLeanin.Config)
    (executor : LeanIn.Runtime.Executor cap)
    (lp : LeanIn.Runtime.Io.CarrierLoop)
    (controls : IO TransportLeanin.Controls) :
    Http.Session.Transport TransportLeanin.Error IO :=
  { send := fun request =>
      sendOnce path authority config executor lp controls none request
    sendBounded? := some fun limit request => do
      match ← sendOnce path authority config executor lp controls (some limit) request with
      | .error error => pure (Except.error (Http.Session.BoundedFailure.error error))
      | .ok response => pure (Except.ok response) }

end TransportLeanin.Unix
