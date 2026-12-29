/-
  Worker-bound standalone client over the LeanIn adapter.

  A `Standalone` value is bound to the owner worker that constructed it. Its operations are
  `LeanIn.Task.Async` operations that observe `Async.currentOwnerLane?` before touching the
  backend or a live stream handle, refusing an absent lane (`unboundContext`), a lane of
  another executor (`wrongExecutor`) and another worker of the same executor (`wrongWorker`).
  Live stream handles are owner-bound in the same way; their operations refuse with the policy
  refusal vocabulary before touching the adapter.

  Construction plans the destination protocol through `Negotiation.plan` before any socket:
  cleartext `.negotiate` and `.http2` select one h2c prior-knowledge connection actor, `https`
  `.negotiate` performs one verified TLS handshake offering ALPN `["h2", "http/1.1"]` on first
  use and selects an HTTP/2 connection actor or the seeded bounded H1 TLS pool (for `http/1.1` or
  no ALPN), explicit `.http1` selects the bounded HTTP/1.1 TLS pool, explicit `.http2` on `https`
  selects one verified TLS HTTP/2 connection actor with ALPN `h2` and no silent fallback, and
  `.http3` and unsupported schemes return typed `protocolRefused`. `.negotiate` is the single
  adaptive H2/H1 ALPN handshake and never offers `h3`; `.http3` is explicit-only and refused
  typed before any socket or pool work. This client is the TCP/TLS HTTP/1.1 and HTTP/2 route
  while `TransportQuic` is the separate UDP/QUIC explicit HTTP/3 route until unified
  integration. The selection belongs to this standalone instance only, never to a global cache,
  and two standalones of one origin keep independent connections. `Standalone` never touches an
  `OriginPool`.

  `run` and `openStream` apply the destination's profile, signer, retry and redirect policy
  through the shared Async policy engine. `run` returns a bounded response; `openStream`
  serves await-only and streaming HTTP/1.1 streams (refusing `.duplex`/`.subscription` typed)
  and await-only, duplex, subscription and streaming HTTP/2 streams.
-/
import Http.Client.Config
import Http.H2.Connection
import Http.Client.Profile
import Http.Client.Signer
import Http.Session
import Http.Session.Transport
import Http.Telemetry
import Http.Value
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
import TransportLeanin.Client.Connection
import TransportLeanin.Client.Config
import TransportLeanin.Client.CallOptions
import TransportLeanin.Client.Runtime
import TransportLeanin.Client.Backend
import TransportLeanin.Client.Policy
import TransportLeanin.Client.Stream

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
  /-- HTTP/2 receive-window scaling and credit batching; ignored by HTTP/1.1 routes and
  validated when an HTTP/2 route is selected. The default keeps the 65,535-octet windows and
  immediate credit return. -/
  h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {}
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
  /-- Observer-agnostic telemetry seam. The default is inert: no headers are prepared or
  injected, no callback has an effect, and the standalone client's behavior is unchanged. -/
  telemetry : Http.Telemetry.Observer := {}

end Standalone

private def standaloneEndpoint (config : TransportLeanin.Client.Standalone.Config) :
    Internal.EndpointConfig :=
  { origin := config.destination.origin
    connection := {
      protocol := config.destination.protocol
      tls := config.destination.tls
      limits := config.limits
      recvChunkSize := config.recvChunkSize
      connectTimeout := config.connectTimeout
      h2ReceiveWindow := config.h2ReceiveWindow
      resolver := config.resolver }
    maxConnections := config.maxConnections
    pendingLimit := config.pendingLimit
    drainDeadlineMs := config.drainDeadlineMs
    maxBodyBytes := config.destination.maxBodyBytes }

private def standalonePolicy (config : TransportLeanin.Client.Standalone.Config)
    (backend : Internal.Backend) : Internal.PolicySettings :=
  { profile := config.profile
    signer := config.signer
    now := config.now
    retry := config.destination.retry
    redirectLimits := config.destination.redirectLimits
    maxBodyBytes := config.destination.maxBodyBytes
    telemetry := config.telemetry
    protocolHint := Internal.Backend.protocolHint backend }

private def checkRequestDestination (config : TransportLeanin.Client.Standalone.Config)
    (request : Request) : Except Error Http.Client.Origin :=
  match Http.Client.Origin.ofUrl? request.url with
  | none => .error (.unresolvedDestination request.url)
  | some actual =>
      if actual == config.destination.origin then
        .ok actual
      else
        .error (.wrongDestination config.destination.origin actual)

private structure StandaloneImpl where
  binding : Internal.OwnerBinding
  config : TransportLeanin.Client.Standalone.Config
  endpoint : Internal.EndpointConfig
  backend : Internal.Backend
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
eliminator reaches its configuration, backend or retained pinned entry. -/
def Standalone : Type := standaloneSpec.ty

private def mkStandalone (impl : StandaloneImpl) : Standalone := standaloneSpec.ofImpl impl

private def standaloneImpl (s : Standalone) : StandaloneImpl := standaloneSpec.toImpl s

private def implIsClosed (impl : StandaloneImpl) : IO Bool :=
  impl.closed.atomically do
    pure (← get)

private def markClosed (impl : StandaloneImpl) : IO Unit :=
  impl.closed.atomically do
    set (true : Bool)

private def standaloneClosed? (impl : StandaloneImpl) : IO Bool := do
  if ← implIsClosed impl then
    pure true
  else
    match impl.binding.executor with
    | ⟨_, e⟩ => LeanIn.Sched.Executor.isStopping e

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
      let endpoint := standaloneEndpoint config
      match ← Internal.Backend.create e binding endpoint controls with
      | .error err => pure (.error err)
      | .ok backend =>
          let closed ← LeanIn.Task.Async.ofIO (Std.Mutex.new (false : Bool))
          pure (.ok (mkStandalone {
            binding := binding
            config := config
            endpoint := endpoint
            backend := backend
            controls := controls
            closed := closed }))

/-- Construct a standalone client bound to `worker` of executor `e`, placing construction on that
worker's lane. An out-of-range or stopped placement returns a typed `Error`. -/
def newOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (config : Config) (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async (Except Error Standalone) := do
  match ← Internal.placeOnWorker e worker (new e config controls) with
  | .error error => pure (.error error)
  | .ok outcome => pure outcome

/-- Carry one request over the standalone's backend using a resolved call. The caller's task must
run on the owner lane; a foreign or absent lane returns typed refusals before any backend or
socket work. Profile defaults/overrides, signer, retry and redirect policy and the destination's
body bound are applied by the shared policy engine. -/
private def runWithResolved (s : Standalone) (request : Request)
    (call : Internal.ResolvedCall) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let impl := standaloneImpl s
  match ← Internal.checkOwner impl.binding with
  | .error err => pure (.error (.transport err))
  | .ok _ =>
      let closed ← LeanIn.Task.Async.ofIO (standaloneClosed? impl)
      if closed then
        pure (.error (.transport .closed))
      else
        match checkRequestDestination impl.config request with
        | .error err => pure (.error (.transport err))
        | .ok actualOrigin =>
            let settings :=
              Internal.applyResolvedCall
                (standalonePolicy impl.config impl.backend) call
            let initialUrl := request.url
            let send : Request → Nat → LeanIn.Task.Async (Except Error Response) :=
              fun req limit =>
                let destination :=
                  if req.url == initialUrl then .ok actualOrigin
                  else checkRequestDestination impl.config req
                match destination with
                | .error err => pure (.error err)
                | .ok _ =>
                    Internal.Backend.runBuffered impl.binding impl.backend impl.controls
                      req limit
            Internal.runBuffered settings send request

/-- Carry one request over the standalone's backend. The caller's task must run on the
owner lane; a foreign or absent lane returns typed refusals before any backend or socket work.
Profile defaults/overrides, signer, retry and redirect policy and the destination's body bound
are applied by the shared policy engine. -/
def run (s : Standalone) (request : Request)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let call ← Internal.resolveCall options
  runWithResolved s request call

/-- Carry one request over the standalone's backend from `worker`'s lane of its executor.
Placement runs on that lane, where the standalone's owner check still governs whether the request
is accepted; a placement refusal is returned as `.error (.transport mapped)`. -/
def runOn (s : Standalone) (worker : Nat) (request : Request)
    (options : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.Failure Error) Response) := do
  let impl := standaloneImpl s
  let call ← Internal.resolveCall options
  match impl.binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e worker (runWithResolved s request call) with
      | .error error => pure (.error (.transport error))
      | .ok outcome => pure outcome

/-- Open a response stream on the standalone's backend using a resolved call. The returned handle
is bound to the opening owner lane; HTTP/1.1 serves await-only and streaming streams and refuses
`.duplex`/`.subscription` typed before any pool work (streaming writes the request head and whole
body or `bodySource` before reading the response head); HTTP/2 serves await-only, duplex,
subscription and streaming streams. Profile defaults and signing apply at open and the body bound
comes from `options` or the destination default. -/
private def openStreamWithResolved (s : Standalone) (request : Request)
    (kind : Http.Session.StreamKind)
    (options : Http.Session.StreamOptions)
    (call : Internal.ResolvedCall) :
    LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let impl := standaloneImpl s
  match ← Internal.checkStreamOwner impl.binding with
  | .error failure => pure (.error failure)
  | .ok () =>
      let closed ← LeanIn.Task.Async.ofIO (standaloneClosed? impl)
      if closed then
        pure (.error (.stream (.transport .closed)))
      else
        match checkRequestDestination impl.config request with
        | .error err => pure (.error (.stream (.transport err)))
        | .ok actualOrigin =>
            let settings :=
              Internal.applyResolvedCall
                (standalonePolicy impl.config impl.backend) call
            let initialUrl := request.url
            let openRaw : Request → Http.Session.StreamKind → Nat →
                LeanIn.Task.Async
                  (Except (Http.Session.StreamPolicyFailure Error)
                    Internal.RawHandleBackend) :=
              fun req kind limit =>
                let destination :=
                  if req.url == initialUrl then .ok actualOrigin
                  else checkRequestDestination impl.config req
                match destination with
                | .error err => pure (.error (.stream (.transport err)))
                | .ok _ =>
                    Internal.Backend.openStreamRaw impl.binding impl.backend impl.controls
                      req kind limit options.retainBody options.coalesceChunkSize
            Internal.openPolicyStream impl.binding settings openRaw request kind options
              impl.config.destination.maxBodyBytes

/-- Open a response stream on the standalone's backend. The returned handle is bound to the
opening owner lane; HTTP/1.1 serves await-only and streaming streams and refuses `.duplex`/
`.subscription` typed before any pool work (streaming writes the request head and whole body or
`bodySource` before reading the response head); HTTP/2 serves await-only, duplex, subscription
and streaming streams. Profile defaults and signing apply at open and the body bound comes from
`options` or the destination default. -/
def openStream (s : Standalone) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {})
    (call : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let resolved ← Internal.resolveCall call
  openStreamWithResolved s request kind options resolved

/-- Open a response stream on the standalone's backend from `worker`'s lane of its executor.
Placement runs on that lane, where the standalone's owner check still governs whether the stream
is accepted; a placement refusal is returned as `.error (.stream (.transport mapped))`. -/
def openStreamOn (s : Standalone) (worker : Nat) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {})
    (call : CallOptions := {}) :
    LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure Error) StreamHandle) := do
  let impl := standaloneImpl s
  let resolved ← Internal.resolveCall call
  match impl.binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e worker
          (openStreamWithResolved s request kind options resolved) with
      | .error error => pure (.error (.stream (.transport error)))
      | .ok outcome => pure outcome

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
        match ← Internal.Backend.close impl.binding impl.backend with
        | .error err => pure (.error err)
        | .ok closeError? => do
            LeanIn.Task.Async.ofIO (markClosed impl)
            pure (.ok closeError?)

/-- Close the standalone from `worker`'s lane of its executor, placing close there. Placement
runs on that lane, where the standalone's owner check still governs whether close is accepted; a
placement refusal is returned as `.error mapped`. -/
def closeOn (s : Standalone) (worker : Nat) :
    LeanIn.Task.Async (Except Error (Option Error)) := do
  let impl := standaloneImpl s
  match impl.binding.executor with
  | ⟨_, e⟩ =>
      match ← Internal.placeOnWorker e worker (close s) with
      | .error error => pure (.error error)
      | .ok outcome => pure outcome

end Standalone

end TransportLeanin.Client
