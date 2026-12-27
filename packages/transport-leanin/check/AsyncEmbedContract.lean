/-
  Focused loopback TLS behavior contract for the async shared-Executor embedding surface
  on `TransportLeanin.Client`, `Standalone` and `StreamHandle`.

  Actor: Lean caller tasks on multi-worker `LeanIn.Runtime.Executor`s with carriers, calling the
  public placement helpers from an arbitrary lane, another worker, a foreign executor or an
  unbound context; the wire actor is the check-owned `AsyncEmbedPeer` process compiled from
  `AsyncEmbedPeer.c` and bound only to `127.0.0.1` at an ephemeral port with certificates generated
  at runtime into `TRANSPORT_LEANIN_ASYNC_CERTS`.

  Boundary: public facade declarations and typed outcomes (`Http.Session.Failure`,
  `Http.Session.StreamPolicyFailure`, `TransportLeanin.Client.Error`), the peer's accepted
  connection count, ALPN selection, request and response/gate/client-RST records, and the
  process exit status. No private backend, pool, lane state or handle representation is named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `AE1 async-embed-placement-api`: compile-time exact-signature bindings for the new public
    placement/close helpers and preservation bindings for existing Client/Standalone/StreamHandle
    operations, Pool/Exchange/H2 entries and negotiation capabilities; `runOn`/`openStreamOn`
    from arbitrary lanes return exact HTTP/2 responses; an out-of-range worker returns typed
    `.busy` placement refusals; a stopped executor returns typed `.closed`; `closeAsync` returns
    `none` and closes the observed connections.
  * `AE2 async-embed-standalone-on`: `newOn` binds a chosen worker from another lane and opens no
    socket; `runOn`/`openStreamOn` on the owner succeed with exact HTTP/2 responses from another
    executor lane and another worker lane; a wrong-worker placement and direct foreign-lane run
    return typed `wrongWorker` refusals; `closeOn` on the owner returns `.ok none`, is idempotent,
    and post-close calls report typed `closed` with no refused request bytes.
  * `AE3 async-embed-stream-owner-lane`: a handle opened on worker `w` refuses direct
    `streamId?`/`next?`/`await`/`complete`/`cancel`/`deadline` from another worker, a foreign
    executor and an unbound context with typed `.refusal .wrongWorker`/`.unboundContext` and no
    peer effect; a sibling stream completes while one stream is gated; `*On` helpers called from a
    foreign lane place on the handle's own worker and return its own stream id, events, response,
    completion, cancel and deadline outcomes while the peer observes scoped CANCEL resets; a
    stopped-lane placement returns typed `.stream (.transport .closed)`.
  * `AE4 async-embed-h1-pool-sizing`: one shared multi-carrier Executor over an HTTP/1.1-only
    loopback TLS endpoint with `.negotiate` selecting HTTP/1.1; `Client.runOn`/`openStreamOn`
    complete exact 4 KiB `/small`/`/page` GETs at concurrency 8/16/32 for `maxConnections`
    1/2/4/8 with accepted connections bounded per worker and reuse observed; a held request with
    small `pendingLimit` returns typed `busy` before any refused request bytes are written; 16 MiB
    and 64 MiB non-retaining `.streaming` responses deliver exact streamed byte counts and
    repeated-tag patterns with empty-body metadata from `awaitOn`.
  * `AE5 async-embed-h2-multiplex`: one shared multi-carrier Executor over an HTTP/2 loopback TLS
    endpoint with `.negotiate` selecting `h2`; `Client.openStreamOn`/`runOn` run gated concurrent
    batches at concurrency 2/4/8 on one reused HTTP/2 connection per worker and origin, with
    distinct positive odd stream ids bound to the peer's requests and exact HTTP/2 responses,
    independent sibling completion, observed accepted connection counts, and no HTTP/1.1
    application bytes.
  * `AE6 async-embed-stream-signals-reset-goaway`: owner-lane `cancelOn` and `deadlineOn` each
    send exactly one client `RST_STREAM` CANCEL for only their stream while a sibling completes;
    the peer's `/reset/<tag>` sends RST_STREAM code 7 scoped to its stream while a sibling
    completes and a later request reuses the connection; the `h2-goaway` peer mode leaves the
    stream above last-stream-id 1 typed `goAwayUnprocessed 1` with no replay, drains the below
    stream and serves a fresh request on a replacement connection; calls use
    `nextOn?`/`awaitOn`/`cancelOn`/`deadlineOn`.
  * `AE7 async-embed-mixed-nonblocking`: one shared multi-carrier Executor at worker counts
    1/2/4/8 runs FUSE-like lane tasks with 16 small page GETs, four small HTTP/2 queries and two
    large non-retaining streams across the HTTP/1.1 and HTTP/2 endpoints while one `/gate` response
    is held at the peer until `RELEASE`; lane counters and join entries record progress without
    elapsed assertions; owner-lane `*On` stream operations succeed while direct foreign/unbound
    calls refuse typed; `closeAsync` is typed/idempotent, connections are observed closed, and
    post-close calls report typed `closed`.
  * `AE8 async-embed-negotiate-per-endpoint`: two loopback TLS endpoints in one shared Executor,
    an `h2`-selecting endpoint and an `h1-only` endpoint; `.negotiate` selects `h2`/version 2 on
    one and `http/1.1`/version 1 on the other; explicit `.http2` against `h1-only` is refused
    typed `Failure.transport (.transport (.tlsFailed .handshake))` with zero application bytes
    and no fallback; explicit `.http1` and `.negotiate` controls succeed; `.http3` returns typed
    `protocolRefused` without opening a socket.
  * `AE9 async-embed-close-async`: `closeAsync` called on a shared-executor lane while another
    task holds active work marks closing first so new/queued calls return typed `closing` with no
    new wire bytes; active work drains on release or fails typed `drainDeadline` under the
    harness clock; pooled refcount release and connection close are observed; the first typed
    close failure is returned on peer loss and `none` on clean close; concurrent/second
    `closeAsync` return `none`, post-close calls report `closed`; worker-lane IO `Client.close`
    returns typed `.busy`, unpinned IO `Client.close` returns `none`, already-stopped executors
    return `none`; `Standalone.closeOn` is owner-bound and idempotent.
  * `AE10 async-embed-shared-matrix-diagnostic`: one process runs the shared-executor matrix
    over workers 1/2/4/8, HTTP/1.1 `maxConnections` 1/2/4/8 with concurrency 8/16/32, HTTP/2
    multiplex concurrency 2/4/8, representative 16 MiB HTTP/1.1 and 64 MiB HTTP/2 non-retaining
    streams, and the mixed run; every cell asserts exact bodies/patterns, stream binding and
    connection bounds and prints `OBSERVE` diagnostics (`worker_count`, `max_connections`,
    `concurrency`, `endpoint_mode`, `accepted_connections`, `completed_requests`,
    `streamed_bytes`, `elapsed_ms`, `stream_ids`) with no timing threshold; loopback peers and
    runtime-generated certificates only.

  Run from the package directory after compiling the peer outside the repository:
    cc -O2 -std=c11 -Wall -Wextra -pthread -o <tmp>/async-embed-peer check/AsyncEmbedPeer.c \
      -lssl -lcrypto
    TRANSPORT_LEANIN_ASYNC_PEER=<tmp>/async-embed-peer \
    TRANSPORT_LEANIN_ASYNC_CERTS=<tmp>/certificates \
      lake exe transport-leanin-async-embed-contract
-/
import Http.Client.Config
import Http.Client.Profile
import Http.H2
import Http.Client.Signer
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Wire.Types
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex
import TransportLeanin
import TransportLeanin.Client
import TransportLeanin.Pool
import TransportLeanin.H2.Carrier
import TransportLeanin.H2.Pool
import TransportLeanin.H2.Outbound
import TransportLeanin.Negotiation

open Http
open TransportLeanin.Client

namespace TransportLeaninAsyncEmbedContract

/-! ## Compile-time exact-signature bindings -/

-- New additive placement and close helpers.

def ae1ClientRunOn (client : TransportLeanin.Client.Client) (worker : Nat) (request : Request) :
    LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.Client.runOn client worker request

def ae1ClientOpenStreamOn (client : TransportLeanin.Client.Client) (worker : Nat)
    (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        TransportLeanin.Client.StreamHandle) :=
  TransportLeanin.Client.Client.openStreamOn client worker request kind options

def ae1ClientCloseAsync (client : TransportLeanin.Client.Client) :
    LeanIn.Task.Async (Option TransportLeanin.Client.Error) :=
  TransportLeanin.Client.Client.closeAsync client

def ae1StandaloneNewOn {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (config : TransportLeanin.Client.Standalone.Config)
    (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async
      (Except TransportLeanin.Client.Error TransportLeanin.Client.Standalone) :=
  TransportLeanin.Client.Standalone.newOn e worker config controls

def ae1StandaloneRunOn (s : TransportLeanin.Client.Standalone) (worker : Nat)
    (request : Request) :
    LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.Standalone.runOn s worker request

def ae1StandaloneOpenStreamOn (s : TransportLeanin.Client.Standalone) (worker : Nat)
    (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        TransportLeanin.Client.StreamHandle) :=
  TransportLeanin.Client.Standalone.openStreamOn s worker request kind options

def ae1StandaloneCloseOn (s : TransportLeanin.Client.Standalone) (worker : Nat) :
    LeanIn.Task.Async
      (Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :=
  TransportLeanin.Client.Standalone.closeOn s worker

def ae1StreamIdOn? (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option UInt32)) :=
  TransportLeanin.Client.StreamHandle.streamIdOn? handle

def ae1StreamNextOn? (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option Http.Session.StreamEvent)) :=
  TransportLeanin.Client.StreamHandle.nextOn? handle

def ae1StreamAwaitOn (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.StreamHandle.awaitOn handle

def ae1StreamCompleteOn (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.completeOn handle

def ae1StreamCancelOn (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.cancelOn handle

def ae1StreamDeadlineOn (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.deadlineOn handle

-- Existing Client, Standalone and StreamHandle declarations preserved.

def ae1ClientNew {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : TransportLeanin.Client.Config)
    (controls : IO TransportLeanin.Controls) :
    IO (Except TransportLeanin.Client.Error TransportLeanin.Client.Client) :=
  TransportLeanin.Client.Client.new e config controls

def ae1ClientRun (client : TransportLeanin.Client.Client) (request : Request) :
    LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.Client.run client request

def ae1ClientOpenStream (client : TransportLeanin.Client.Client) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        TransportLeanin.Client.StreamHandle) :=
  TransportLeanin.Client.Client.openStream client request kind options

def ae1ClientClose (client : TransportLeanin.Client.Client) :
    IO (Option TransportLeanin.Client.Error) :=
  TransportLeanin.Client.Client.close client

def ae1StandaloneNew {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (config : TransportLeanin.Client.Standalone.Config)
    (controls : IO TransportLeanin.Controls) :
    LeanIn.Task.Async
      (Except TransportLeanin.Client.Error TransportLeanin.Client.Standalone) :=
  TransportLeanin.Client.Standalone.new e config controls

def ae1StandaloneRun (s : TransportLeanin.Client.Standalone) (request : Request) :
    LeanIn.Task.Async
      (Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.Standalone.run s request

def ae1StandaloneOpenStream (s : TransportLeanin.Client.Standalone) (request : Request)
    (kind : Http.Session.StreamKind := .awaitOnly)
    (options : Http.Session.StreamOptions := {}) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        TransportLeanin.Client.StreamHandle) :=
  TransportLeanin.Client.Standalone.openStream s request kind options

def ae1StandaloneClose (s : TransportLeanin.Client.Standalone) :
    LeanIn.Task.Async
      (Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :=
  TransportLeanin.Client.Standalone.close s

def ae1StreamId? (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option UInt32)) :=
  TransportLeanin.Client.StreamHandle.streamId? handle

def ae1StreamNext? (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option Http.Session.StreamEvent)) :=
  TransportLeanin.Client.StreamHandle.next? handle

def ae1StreamAwait (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :=
  TransportLeanin.Client.StreamHandle.await handle

def ae1StreamComplete (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.complete handle

def ae1StreamCancel (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.cancel handle

def ae1StreamDeadline (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async
      (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
  TransportLeanin.Client.StreamHandle.deadline handle

-- Pool / Exchange preservation.

def ae1OriginPoolNew {cap : Nat} (e : LeanIn.Runtime.Executor cap)
    (controls : IO TransportLeanin.Controls) : IO TransportLeanin.Client.OriginPool :=
  TransportLeanin.Client.OriginPool.new e controls

def ae1OriginPoolClose (pool : TransportLeanin.Client.OriginPool) : IO Unit :=
  TransportLeanin.Client.OriginPool.close pool

def ae1PoolKey (config : TransportLeanin.Client.ConnectionConfig)
    (origin : Http.Client.Origin) : TransportLeanin.Client.PoolKey :=
  TransportLeanin.Client.ConnectionConfig.poolKey config origin

def ae1PooledCarrier : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    Http.Session.Pool.Carrier TransportLeanin.Connection TransportLeanin.Error :=
  @TransportLeanin.pooledCarrier

def ae1PooledPool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error) :=
  @TransportLeanin.pooledPool

def ae1SharedPooledPool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.Connection TransportLeanin.Error) :=
  @TransportLeanin.sharedPooledPool

def ae1ConnectionType : Type := TransportLeanin.Connection
def ae1StreamType : Type := TransportLeanin.Stream
def ae1TakeoverType : Type := TransportLeanin.Takeover
def ae1ExchangeType : Type := TransportLeanin.Exchange

-- H2 preservation.

def ae1H2CarrierConnection : Type := TransportLeanin.H2.Connection

def ae1H2CarrierConnect : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    (request : Http.Request) →
    IO (Except TransportLeanin.Error TransportLeanin.H2.Connection) :=
  @TransportLeanin.H2.connect

def ae1H2PoolH2Carrier : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    Http.Session.Pool.Carrier TransportLeanin.H2.Connection TransportLeanin.Error :=
  @TransportLeanin.H2.h2Carrier

def ae1H2PoolH2Pool : {cap : Nat} →
    (poolConfig : Http.Session.Pool.Config TransportLeanin.Error) →
    (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    IO (Http.Session.Pool TransportLeanin.H2.Connection TransportLeanin.Error) :=
  @TransportLeanin.H2.h2Pool

def ae1H2OutboundSession : Type := TransportLeanin.H2.Outbound.Session

def ae1H2OutboundConnect : {cap : Nat} → (config : TransportLeanin.Config) →
    (executor : LeanIn.Runtime.Executor cap) →
    (lp : LeanIn.Runtime.Io.CarrierLoop) →
    (controls : IO TransportLeanin.Controls) →
    (addr : Std.Net.SocketAddress) →
    IO (Except TransportLeanin.Error TransportLeanin.H2.Outbound.Session) :=
  @TransportLeanin.H2.Outbound.connect

-- Negotiation capability entries preserved.

def ae1Capabilities : Http.Protocol.Capabilities :=
  TransportLeanin.Negotiation.capabilities

def ae1Http1Capabilities : Http.Protocol.Capabilities :=
  TransportLeanin.Negotiation.http1Capabilities

def ae1H2cCapabilities : Http.Protocol.Capabilities :=
  TransportLeanin.Negotiation.h2cCapabilities

def ae1Plan (config : TransportLeanin.Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  TransportLeanin.Negotiation.plan config request

def ae1PlanHttp1 (config : TransportLeanin.Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  TransportLeanin.Negotiation.planHttp1 config request

def ae1PlanH2c (config : TransportLeanin.Config) (request : Request) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  TransportLeanin.Negotiation.planH2c config request

def ae1Configure (config : TransportLeanin.Config) (plan : Http.Protocol.Plan) :
    TransportLeanin.Config :=
  TransportLeanin.Negotiation.configure config plan

def ae1Prepare (config : TransportLeanin.Config) (request : Request) :
    Except Http.Protocol.Refusal (Http.Protocol.Plan × TransportLeanin.Config) :=
  TransportLeanin.Negotiation.prepare config request

def ae1Decide (preference : Http.Protocol.Preference) (security : Http.Protocol.Security)
    (caps : Http.Protocol.Capabilities) :
    Except Http.Protocol.Refusal Http.Protocol.Plan :=
  Http.Protocol.decide preference security caps

/-! ## Reporting and assertion helpers -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  let result ← match failures with
    | [] => do
        IO.println s!"PASS {label}"
        pure true
    | _ => do
        IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
        pure false
  (← IO.getStdout).flush
  pure result

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def optText {α : Type} (render : α → String) : Option α → String
  | some value => render value
  | none => "none"

def headerOf? (headers : Array Header) (name : String) : Option String :=
  headers.findSome? fun header =>
    if header.nameEq name then some header.value else none

/-- The deterministic 4 KiB page body: `tag`'s UTF-8 bytes repeated to `length` octets. -/
def repeatTag (tag : String) (length : Nat) : ByteArray :=
  let bytes := tag.toUTF8
  Id.run do
    let mut out : ByteArray := ByteArray.empty
    if bytes.size == 0 then
      for _ in [0:length] do
        out := out.push (0 : UInt8)
    else
      for i in [0:length] do
        out := out.push (bytes.get! (i % bytes.size))
    return out

def responseFailuresH2 (label : String) (expectedTag : String) (response : Response) :
    List String :=
  (if response.status.code != 200 then
    [s!"{label}: expected status 200, got {response.status.code}"]
   else [])
  ++ (if response.version.major != 2 then
    [s!"{label}: expected HTTP version major 2, got {response.version.major}"]
   else [])
  ++ (if response.body != repeatTag expectedTag 4096 then
    [s!"{label}: expected 4 KiB body of repeated {reprStr expectedTag}, got {describeBytes response.body}"]
   else [])
  ++ (match headerOf? response.headers "x-peer-tag" with
      | some value =>
          if value == expectedTag then []
          else [s!"{label}: expected x-peer-tag {reprStr expectedTag}, got {reprStr value}"]
      | none => [s!"{label}: expected x-peer-tag {reprStr expectedTag}, got no header"])

def expectRunOkH2 (label : String) (expectedTag : String)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responseFailuresH2 label expectedTag response
  | .error failure =>
      [s!"{label}: expected HTTP/2 200/{expectedTag}, got error {reprStr failure}"]

def expectStreamOkH2 (label : String) (expectedTag : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responseFailuresH2 label expectedTag response
  | .error failure =>
      [s!"{label}: expected HTTP/2 200/{expectedTag}, got error {reprStr failure}"]

def isBusyFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.busy detail) => detail.contains "placement"
  | _ => false

def isClosedFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closed => true
  | _ => false

def isWrongWorkerFailure (expected actual : Http.Session.OwnerToken) :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.wrongWorker e a) => e == expected && a == actual
  | _ => false

def isWrongWorkerError (expected actual : Http.Session.OwnerToken) :
    TransportLeanin.Client.Error → Bool
  | .wrongWorker e a => e == expected && a == actual
  | _ => false

def isStreamBusy : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.busy detail)) => detail.contains "placement"
  | _ => false

def isStreamClosed : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .closed) => true
  | _ => false

def isStreamWrongWorker : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal .wrongWorker => true
  | _ => false

def isStreamUnbound : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal .unboundContext => true
  | _ => false

def isStreamCancelled : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .cancelled => true
  | _ => false

def isStreamDeadline : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream .deadline => true
  | _ => false

def expectRunFailure (label : String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok response =>
      [s!"{label}: expected {detail}, got response status {response.status.code}"]

def expectStreamFailure {α : Type} (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) :
    List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :
    List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {reprStr failure}"]

def streamIdNat?
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32)) : Option Nat :=
  match outcome with
  | .ok (some id) => some id.toNat
  | _ => none

def isPositiveOdd (n : Nat) : Bool :=
  n > 0 && n % 2 == 1

def expectStreamIdSomeOdd (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32)) : List String :=
  match outcome with
  | .ok (some id) =>
      if isPositiveOdd id.toNat then []
      else [s!"{label}: expected a positive odd stream id, got {id}"]
  | .ok none => [s!"{label}: expected some positive odd stream id, got none"]
  | .error failure => [s!"{label}: expected some positive odd stream id, got error {reprStr failure}"]

def expectCloseOnOkNone (label : String)
    (outcome : Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :
    List String :=
  match outcome with
  | .ok none => []
  | .ok (some err) => [s!"{label}: expected .ok none, got .ok (some {reprStr err})"]
  | .error err => [s!"{label}: expected .ok none, got error {reprStr err}"]

def expectCloseOnError (label : String) (pred : TransportLeanin.Client.Error → Bool)
    (detail : String)
    (outcome : Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) :
    List String :=
  match outcome with
  | .error err => if pred err then [] else [s!"{label}: expected error {detail}, got error {reprStr err}"]
  | .ok note? => [s!"{label}: expected error {detail}, got ok {optText reprStr note?}"]

def describeStreamEvent : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({fields.size} fields)"
  | some .end => "end"
  | some (.piece _) => "piece"
  | some (.message bytes) => s!"message({bytes.size} octets)"

def expectHeadEvent (label : String) (expectedTag : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != 200 then
        [s!"{label}: expected head status 200, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 2 then
        [s!"{label}: expected head version major 2, got {response.version.major}"]
       else [])
      ++ (match headerOf? response.headers "x-peer-tag" with
          | some value =>
              if value == expectedTag then []
              else [s!"{label}: expected x-peer-tag {reprStr expectedTag}, got {reprStr value}"]
          | none => [s!"{label}: expected x-peer-tag {reprStr expectedTag}, got no header"])
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected head event, got error {reprStr failure}"]

/-! ## Loopback peer process driver -/

structure Peer where
  port : Nat
  sendLine : String → IO Bool
  acceptCountNow : IO (Option Nat)
  release : String → IO Bool
  waitForExactLine : String → IO Bool
  waitForPrefix : String → IO Bool
  lines : IO (List String)
  finish : IO (UInt32 × List String)
  stop : IO Unit

def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

def startPeer (executable : String) (args : Array String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let killAndWait : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let portLine ← readLineFrom child.stdout 128
    let portText := portLine.trimAscii.toString
    let port? : Option Nat :=
      if portText.startsWith "PORT " then
        (portText.drop 5).toString.toNat?
      else
        none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          killAndWait
          throw (IO.userError
            s!"the loopback peer reported port {port}, not a nonzero port in 1..65535")
        else do
          let readyLine ← readLineFrom child.stdout 128
          let readyText := readyLine.trimAscii.toString
          if readyText != "LISTENING" then do
            killAndWait
            throw (IO.userError
              s!"the loopback peer printed {reprStr readyText} instead of LISTENING")
          let pending ← IO.mkRef ([] : List String)
          let resultRef ← IO.mkRef (none : Option (UInt32 × List String))
          let sendLine (text : String) : IO Bool := do
            try
              child.stdin.putStr (text ++ "\n")
              child.stdin.flush
              pure true
            catch _ => pure false
          let readLine? : IO (Option String) := do
            let line ← readLineFrom child.stdout 4096
            if line == "" then pure none else pure (some line)
          let collect : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let mut remaining : List String := []
                let mut go := true
                while go do
                  match ← readLine? with
                  | some line => remaining := line :: remaining
                  | none => go := false
                let code ← child.wait
                let buffered ← pending.get
                let lines := buffered ++ remaining.reverse
                resultRef.set (some (code, lines))
                pure (code, lines)
          let finish : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let _ ← sendLine "STOP"
                collect
          let stop : IO Unit := do
            match ← resultRef.get with
            | some _ => pure ()
            | none => do
                killAndWait
                let _ ← collect
                pure ()
          let acceptCountNow : IO (Option Nat) := do
            match ← resultRef.get with
            | some _ => pure none
            | none => do
                if !(← sendLine "COUNT") then pure none
                else do
                  let mut answer : Option Nat := none
                  let mut fuel := 4096
                  while fuel > 0 && answer.isNone do
                    fuel := fuel - 1
                    match ← readLine? with
                    | none => fuel := 0
                    | some line =>
                        if line.startsWith "ACCEPT_COUNT " then
                          answer := (line.dropPrefix? "ACCEPT_COUNT ").bind fun text =>
                            text.toString.trimAscii.toString.toNat?
                        else do
                          let current ← pending.get
                          pending.set (current ++ [line])
                  pure answer
          let waitForMatching (test : String → Bool) : IO Bool := do
            let buffered ← pending.get
            if buffered.any test then
              pure true
            else do
              let mut found := false
              let mut eof := false
              while !found && !eof do
                match ← readLine? with
                | some line => do
                    let current ← pending.get
                    pending.set (current ++ [line])
                    if test line then
                      found := true
                | none => eof := true
              pure found
          let waitForExactLine (target : String) : IO Bool :=
            waitForMatching (fun line => line == target)
          let waitForPrefix (target : String) : IO Bool :=
            waitForMatching (fun line => line.startsWith target)
          let release (name : String) : IO Bool :=
            sendLine s!"RELEASE {name}"
          pure { port := port, sendLine := sendLine, acceptCountNow := acceptCountNow,
                 release := release, waitForExactLine := waitForExactLine,
                 waitForPrefix := waitForPrefix, lines := pending.get,
                 finish := finish, stop := stop }
    | none =>
        killAndWait
        throw (IO.userError
          s!"the loopback peer printed {reprStr portText} instead of a `PORT <n>` readiness line")
  catch error =>
    killAndWait
    throw error

def withPeer (label : String) (executable : String) (args : Array String)
    (body : Peer → IO (List String)) : IO (List String) := do
  let peer? ←
    try pure (some (← startPeer executable args))
    catch error => do
      IO.println s!"FAIL {label}: starting the loopback peer failed: {error}"
      pure none
  match peer? with
  | none => pure [s!"{label}: the loopback peer failed to start"]
  | some peer => do
      let bodyFailures ←
        try body peer
        catch error => do
          IO.println s!"FAIL {label}: the scenario threw: {error}"
          pure [s!"the scenario threw: {error}"]
      let finished ←
        try pure (some (← peer.finish))
        catch _ => do
          peer.stop
          pure none
      match finished with
      | none => pure (bodyFailures ++ ["the peer did not finish cleanly"])
      | some (code, lines) =>
          let exitFailures :=
            if code != 0 then
              [s!"the peer exited {code}: {String.intercalate " | " (lines.take 8)}"]
            else if !(lines.contains "DONE") then
              ["the peer exited 0 without a DONE line"]
            else []
          pure (bodyFailures ++ exitFailures)

/-! ## Peer observation parsing -/

def parseRequestLine (line : String) : Option (Nat × Nat × String) :=
  match line.splitOn " " with
  | ["REQUEST", connText, streamText, path] =>
      match connText.toNat?, streamText.toNat? with
      | some conn, some stream => some (conn, stream, path)
      | _, _ => none
  | _ => none

def peerRequests (lines : List String) : List (Nat × Nat × String) :=
  lines.filterMap parseRequestLine

def peerPaths (lines : List String) : List String :=
  (peerRequests lines).map fun entry => entry.2.2

def peerValues (start : String) (lines : List String) : List String :=
  lines.filterMap fun line =>
    match line.dropPrefix? start with
    | some value => some value.toString.trimAscii.toString
    | none => none

def peerHasExact (line : String) (lines : List String) : Bool :=
  lines.contains line

def peerHasPrefix (target : String) (lines : List String) : Bool :=
  lines.any (fun line => line.startsWith target)

def peerAcceptLines (lines : List String) : List String :=
  lines.filter fun line => line.startsWith "ACCEPT "

def peerAlpnSelected (lines : List String) : List String :=
  peerValues "ALPN SELECTED " lines

def peerAlpnOffered (lines : List String) : List String :=
  peerValues "ALPN OFFERED " lines

def peerCloseLines (lines : List String) : List String :=
  lines.filter fun line => line.startsWith "CLOSE "

/-! ## Certificate generation and configuration helpers -/

structure CertPaths where
  certsDir : String
  ca : String
  serverCert : String
  serverKey : String

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateCertificates (certsDir : String) : IO CertPaths := do
  let caCert := certsDir ++ "/ca.crt"
  let caKey := certsDir ++ "/ca.key"
  let serverCert := certsDir ++ "/server.crt"
  let serverKey := certsDir ++ "/server.key"
  let leafCsr := certsDir ++ "/leaf.csr"
  let leafExt := certsDir ++ "/leaf.ext"
  runOpenSsl "ca root" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey, "-out", caCert, "-days", "2",
    "-subj", "/CN=transport-leanin async-embed check CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "leaf key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", leafCsr, "-subj", "/CN=localhost"]
  IO.FS.writeFile leafExt
    ("subjectAltName=DNS:localhost\n"
      ++ "basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n")
  runOpenSsl "leaf certificate signing" #[
    "x509", "-req", "-in", leafCsr, "-CA", caCert, "-CAkey", caKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256",
    "-extfile", leafExt]
  pure { certsDir := certsDir, ca := caCert, serverCert := serverCert, serverKey := serverKey }

def peerArgsTls (certs : CertPaths) (mode : String) : Array String :=
  #[mode, "--cert", certs.serverCert, "--key", certs.serverKey]

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def makeClientConfig (caFile : String) : TransportLeanin.Client.Config :=
  { connection := {
      protocol := .http2
      tls := { verification := { caFile := some caFile } }
      recvChunkSize := 65536 }
    retry := { maxAttempts := 1 }
    maxBodyBytes := 8192
    maxConnections := 1
    pendingLimit := 64
    drainDeadlineMs := 5000 }

def makeStandaloneConfig (caFile : String) (port : Nat) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "https", host := "localhost", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError s!"https://localhost:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := .http2
          tls := { verification := { caFile := some caFile } }
          retry := { maxAttempts := 1 }
          maxBodyBytes := 8192 }
        recvChunkSize := 65536
        maxConnections := 1
        pendingLimit := 64
        drainDeadlineMs := 5000 }

def requestFor (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "https", host := "localhost", port := some port, path := path } }

/-- A task on `worker`'s pinned lane awaited cooperatively from the caller's lane. -/
def callOnWorker {cap : Nat} {α : Type} (e : LeanIn.Runtime.Executor cap) (worker : Nat)
    (body : LeanIn.Runtime.Pinned α) : LeanIn.Task.Async (Except String α) := do
  match ← LeanIn.Runtime.Pinned.startOn e worker body with
  | .error refusal =>
      pure (.error s!"Pinned.startOn {worker} refused: {reprStr refusal}")
  | .ok entry =>
      match ← LeanIn.Runtime.PinnedEntry.await entry with
      | .completed value => pure (.ok value)
      | .failed cause => pure (.error s!"the pinned entry failed: {cause}")
      | .cancelled cause => pure (.error s!"the pinned entry was cancelled: {cause}")
      | .laneStopped => pure (.error "the pinned entry settled laneStopped")

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

def pinnedPushTo {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← LeanIn.Sched.Executor.tryPushPinnedRaw e worker
      (LeanIn.Task.Item.sendable item).val
    pure ()

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

/-- Run one `Async` action on `target`'s shared worker-0 queue from any lane/executor and await
its result through a join cell pushed back to the driver's own lane. -/
def runOnForeignExecutor {cap : Nat} {α : Type}
    (target : LeanIn.Runtime.Executor cap) (driverPush : LeanIn.Task.Item → BaseIO Unit)
    (action : LeanIn.Task.Async α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let worker : LeanIn.Task.Async Unit := do
    let value ← action
    LeanIn.Task.Async.ofIO (LeanIn.Task.Join.resolveFirst cell driverPush value)
  let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.Spawn.spawn target .normal worker)
  awaitJoinCell cell

def finishCarriers {cap : Nat} (carriers : LeanIn.Runtime.Carriers cap) : IO Unit := do
  try LeanIn.Runtime.Carriers.stop carriers catch _ => pure ()
  try LeanIn.Runtime.Carriers.join carriers catch _ => pure ()

def startUnboundCtx {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO LeanIn.Task.Ctx := do
  let cancel ← LeanIn.Task.Cancel.new
  pure (LeanIn.Task.Ctx.unbound cancel (LeanIn.Runtime.sharedPush e))

def runStepCapture {α : Type} (action : LeanIn.Task.Async α) (ctx : LeanIn.Task.Ctx) :
    IO (Option α) := do
  let cell ← Std.Mutex.new (none : Option α)
  action.step (fun value _ => cell.atomically do set (some value)) ctx
  cell.atomically do pure (← get)

def laneTokenAt {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat) :
    Http.Session.OwnerToken :=
  Http.Session.OwnerToken.ofWorker (LeanIn.Sched.Executor.ownerInstanceId e) worker

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit := do
  LeanIn.Task.Async.ofIO do
    if !failures.isEmpty then
      ref.atomically do
        let current ← get
        set (current ++ failures)

def checkCall {α : Type} (ref : Std.Mutex (List String)) (label : String)
    (call : Except String α) (check : α → List String) : LeanIn.Task.Async Unit := do
  match call with
  | .error detail => noteFailures ref [s!"{label}: {detail}"]
  | .ok value => noteFailures ref (check value)

def checkStep {α : Type} (ref : Std.Mutex (List String)) (label : String)
    (outcome : Option α) (check : α → List String) : LeanIn.Task.Async Unit := do
  match outcome with
  | none => noteFailures ref [s!"{label}: the step did not complete inline"]
  | some value => noteFailures ref (check value)

def checkAcceptCountNow (label : String) (peer : Peer) (expected : Nat) :
    LeanIn.Task.Async (List String) := do
  match ← LeanIn.Task.Async.ofIO peer.acceptCountNow with
  | some actual =>
      if actual == expected then pure []
      else pure [s!"{label}: expected {expected} accepted connections, got {actual}"]
  | none => pure [s!"{label}: the peer did not answer the accepted-connection count"]

def acceptCountFailures (label : String) (expected : Nat) (lines : List String) : List String :=
  let actual := (peerAcceptLines lines).length
  if actual == expected then []
  else [s!"{label}: expected {expected} accepted connections, got {actual}"]

def alpnH2Failures (label : String) (expectedConnections : Nat) (lines : List String) :
    List String :=
  let selected := peerAlpnSelected lines
  if selected.length == expectedConnections && selected.all (fun value => value == "h2") then []
  else [s!"{label}: expected ALPN h2 on {expectedConnections} connections, got {reprStr selected}"]

def closeIdFailures (label : String) (expected : List Nat) (lines : List String) :
    List String :=
  let closed := peerValues "CLOSE " lines
  expected.filterMap fun id =>
    if closed.contains (toString id) then none
    else some s!"{label}: expected CLOSE {id} line, got {reprStr closed}"

/-! ## Row AE1 - async placement API -/

def runAE1 (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE1 async-embed-placement-api"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let controls ← freshControlsIO e
    let config := makeClientConfig certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let driver : LeanIn.Task.Async (List String) := do
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"AE1 Client.new returned error {reprStr err}"]
      | .ok client => do
          let _ ← noteFailures failRef (← checkAcceptCountNow "AE1 after Client.new" peer 0)
          let r1 ← TransportLeanin.Client.Client.runOn client 1
            (requestFor peer.port "/page/alpha")
          let _ ← noteFailures failRef (expectRunOkH2 "AE1 runOn worker1 from worker0" "alpha" r1)
          let r2Via ← callOnWorker e 1 (pinnedAsync
            (TransportLeanin.Client.Client.runOn client 0
              (requestFor peer.port "/page/beta")))
          let _ ← checkCall failRef "AE1 runOn worker0 from worker1" r2Via
            (fun outcome => expectRunOkH2 "AE1 runOn worker0 from worker1" "beta" outcome)
          let openGamma ← TransportLeanin.Client.Client.openStreamOn client 1
            (requestFor peer.port "/page/gamma") .awaitOnly
          match openGamma with
          | .error failure =>
              let _ ← noteFailures failRef
                [s!"AE1 openStreamOn /page/gamma returned error {reprStr failure}"]
          | .ok handle => do
              let aw ← TransportLeanin.Client.StreamHandle.awaitOn handle
              let _ ← noteFailures failRef
                (expectStreamOkH2 "AE1 openStreamOn/awaitOn /page/gamma" "gamma" aw)
          let oobRun ← TransportLeanin.Client.Client.runOn client 7
            (requestFor peer.port "/page/out-of-range")
          let _ ← noteFailures failRef
            (expectRunFailure "AE1 out-of-range runOn" isBusyFailure
              "Failure.transport (.busy placement)" oobRun)
          let oobOpen ← TransportLeanin.Client.Client.openStreamOn client 7
            (requestFor peer.port "/page/out-of-range")
          let _ ← noteFailures failRef
            (expectStreamFailure "AE1 out-of-range openStreamOn" isStreamBusy
              ".stream (.transport (.busy placement))" oobOpen)
          let eStop ← LeanIn.Task.Async.ofIO
            (LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2)
          let controlsStop ← LeanIn.Task.Async.ofIO (freshControlsIO eStop)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new eStop config controlsStop) with
          | .error err =>
              let _ ← noteFailures failRef
                [s!"AE1 stopped-executor Client.new returned error {reprStr err}"]
          | .ok clientStop => do
              LeanIn.Task.Async.ofIO (LeanIn.Sched.Executor.stop eStop)
              let stoppedRun ← TransportLeanin.Client.Client.runOn clientStop 0
                (requestFor peer.port "/page/stopped")
              let _ ← noteFailures failRef
                (expectRunFailure "AE1 stopped-executor runOn" isClosedFailure
                  "Failure.transport .closed" stoppedRun)
              let stoppedOpen ← TransportLeanin.Client.Client.openStreamOn clientStop 0
                (requestFor peer.port "/page/stopped")
              let _ ← noteFailures failRef
                (expectStreamFailure "AE1 stopped-executor openStreamOn" isStreamClosed
                  ".stream (.transport .closed)" stoppedOpen)
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef
            (match closeOut with
             | none => []
             | some err => [s!"AE1 closeAsync expected none, got some {reprStr err}"])
          let _ ← LeanIn.Task.Async.ofIO (peer.waitForExactLine "CLOSE 0")
          let _ ← LeanIn.Task.Async.ofIO (peer.waitForExactLine "CLOSE 1")
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let paths := peerPaths lines
          let expectedPaths := ["/page/alpha", "/page/beta", "/page/gamma"]
          let _ ← noteFailures failRef
            (acceptCountFailures "AE1" 2 lines
              ++ alpnH2Failures "AE1" 2 lines
              ++ closeIdFailures "AE1" [0, 1] lines
              ++ (if paths == expectedPaths then []
                  else [s!"AE1 expected request paths {reprStr expectedPaths}, got {reprStr paths}"])
              ++ (if !(paths.contains "/page/out-of-range") && !(paths.contains "/page/stopped") then []
                  else [s!"AE1 refused placements wrote peer requests: {reprStr paths}"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let failures ←
      try LeanIn.Runtime.runFresh e driver
      catch error => pure [s!"AE1 driver threw: {error}"]
    finishCarriers worker1Carriers
    pure failures

/-! ## Row AE2 - standalone newOn/runOn/openStreamOn/closeOn -/

def runAE2 (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE2 async-embed-standalone-on"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig certs.ca peer.port
    let token0 := laneTokenAt e 0
    let token1 := laneTokenAt e 1
    let failRef ← Std.Mutex.new ([] : List String)
    let driverPush := pinnedPushTo e 0
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async (List String) := do
      match ← TransportLeanin.Client.Standalone.newOn e 1 config controls with
      | .error err =>
          let _ ← noteFailures failRef [s!"AE2 newOn returned error {reprStr err}"]
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow "AE2 after newOn" peer 0)
          let runFromE2 ← runOnForeignExecutor e2 driverPush
            (TransportLeanin.Client.Standalone.runOn standalone 1
              (requestFor peer.port "/page/one"))
          let _ ← noteFailures failRef
            (expectRunOkH2 "AE2 runOn from foreign executor" "one" runFromE2)
          let runOwner ← TransportLeanin.Client.Standalone.runOn standalone 1
            (requestFor peer.port "/page/two")
          let _ ← noteFailures failRef
            (expectRunOkH2 "AE2 runOn /page/two" "two" runOwner)
          let openOut ← TransportLeanin.Client.Standalone.openStreamOn standalone 1
            (requestFor peer.port "/page/three") .awaitOnly
          match openOut with
          | .error failure =>
              let _ ← noteFailures failRef
                [s!"AE2 openStreamOn /page/three returned error {reprStr failure}"]
          | .ok handle => do
              let aw ← TransportLeanin.Client.StreamHandle.awaitOn handle
              let _ ← noteFailures failRef
                (expectStreamOkH2 "AE2 openStreamOn/awaitOn /page/three" "three" aw)
          let wrongRun ← TransportLeanin.Client.Standalone.runOn standalone 0
            (requestFor peer.port "/page/wrong-run")
          let _ ← noteFailures failRef
            (expectRunFailure "AE2 runOn wrong worker" (isWrongWorkerFailure token1 token0)
              "Failure.transport (Error.wrongWorker token1 token0)" wrongRun)
          let wrongOpen ← TransportLeanin.Client.Standalone.openStreamOn standalone 0
            (requestFor peer.port "/page/wrong-open")
          let _ ← noteFailures failRef
            (expectStreamFailure "AE2 openStreamOn wrong worker" isStreamWrongWorker
              ".refusal .wrongWorker" wrongOpen)
          let wrongClose ← TransportLeanin.Client.Standalone.closeOn standalone 0
          let _ ← noteFailures failRef
            (expectCloseOnError "AE2 closeOn wrong worker" (isWrongWorkerError token1 token0)
              ".wrongWorker token1 token0" wrongClose)
          let directWrongVia ← callOnWorker e 0 (pinnedAsync
            (TransportLeanin.Client.Standalone.run standalone
              (requestFor peer.port "/page/direct-wrong")))
          let _ ← checkCall failRef "AE2 direct run from foreign lane" directWrongVia
            (fun outcome => expectRunFailure "AE2 direct run from foreign lane"
              (isWrongWorkerFailure token1 token0)
              "Failure.transport (Error.wrongWorker token1 token0)" outcome)
          let close1 ← TransportLeanin.Client.Standalone.closeOn standalone 1
          let _ ← noteFailures failRef (expectCloseOnOkNone "AE2 closeOn owner" close1)
          let close2 ← TransportLeanin.Client.Standalone.closeOn standalone 1
          let _ ← noteFailures failRef (expectCloseOnOkNone "AE2 closeOn owner second" close2)
          let postRun ← TransportLeanin.Client.Standalone.runOn standalone 1
            (requestFor peer.port "/page/after-close")
          let _ ← noteFailures failRef
            (expectRunFailure "AE2 post-close runOn" isClosedFailure
              "Failure.transport .closed" postRun)
          let postOpen ← TransportLeanin.Client.Standalone.openStreamOn standalone 1
            (requestFor peer.port "/page/after-close")
          let _ ← noteFailures failRef
            (expectStreamFailure "AE2 post-close openStreamOn" isStreamClosed
              ".stream (.transport .closed)" postOpen)
          let _ ← LeanIn.Task.Async.ofIO (peer.waitForExactLine "CLOSE 0")
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let paths := peerPaths lines
          let expectedPaths := ["/page/one", "/page/two", "/page/three"]
          let _ ← noteFailures failRef
            (acceptCountFailures "AE2" 1 lines
              ++ alpnH2Failures "AE2" 1 lines
              ++ closeIdFailures "AE2" [0] lines
              ++ (if paths == expectedPaths then []
                  else [s!"AE2 expected request paths {reprStr expectedPaths}, got {reprStr paths}"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let failures ←
      try LeanIn.Runtime.runFresh e driver
      catch error => pure [s!"AE2 driver threw: {error}"]
    finishCarriers e2Carriers
    finishCarriers worker1Carriers
    pure failures

/-! ## Row AE3 - stream owner lane and *On helpers -/

def checkDirectStreamRefusals (ref : Std.Mutex (List String)) (label : String)
    (handle : TransportLeanin.Client.StreamHandle) (unboundCtx : LeanIn.Task.Ctx)
    (e : LeanIn.Runtime.Executor 256) (e2 : LeanIn.Runtime.Executor 256)
    (driverPush : LeanIn.Task.Item → BaseIO Unit)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : LeanIn.Task.Async Unit := do
  let s1 ← callOnWorker e 0 (pinnedAsync
    (TransportLeanin.Client.StreamHandle.streamId? handle))
  let _ ← checkCall ref s!"{label} streamId?" s1
    (fun outcome => expectStreamFailure s!"{label} streamId?" pred detail outcome)
  let s2 ← callOnWorker e 0 (pinnedAsync
    (TransportLeanin.Client.StreamHandle.next? handle))
  let _ ← checkCall ref s!"{label} next?" s2
    (fun outcome => expectStreamFailure s!"{label} next?" pred detail outcome)
  let s3 ← callOnWorker e 0 (pinnedAsync
    (TransportLeanin.Client.StreamHandle.await handle))
  let _ ← checkCall ref s!"{label} await" s3
    (fun outcome => expectStreamFailure s!"{label} await" pred detail outcome)
  let s4 ← callOnWorker e 0 (pinnedAsync
    (TransportLeanin.Client.StreamHandle.complete handle))
  let _ ← checkCall ref s!"{label} complete" s4
    (fun outcome => expectStreamFailure s!"{label} complete" pred detail outcome)
  let s5 ← callOnWorker e 0 (pinnedAsync
    (TransportLeanin.Client.StreamHandle.cancel handle))
  let _ ← checkCall ref s!"{label} cancel" s5
    (fun outcome => expectStreamFailure s!"{label} cancel" pred detail outcome)
  let s6 ← callOnWorker e 0 (pinnedAsync
    (TransportLeanin.Client.StreamHandle.deadline handle))
  let _ ← checkCall ref s!"{label} deadline" s6
    (fun outcome => expectStreamFailure s!"{label} deadline" pred detail outcome)
  let u1 ← LeanIn.Task.Async.ofIO
    (runStepCapture (TransportLeanin.Client.StreamHandle.streamId? handle) unboundCtx)
  let _ ← checkStep ref s!"{label} unbound streamId?" u1
    (fun outcome => expectStreamFailure s!"{label} unbound streamId?" isStreamUnbound
      ".refusal .unboundContext" outcome)
  let u2 ← LeanIn.Task.Async.ofIO
    (runStepCapture (TransportLeanin.Client.StreamHandle.next? handle) unboundCtx)
  let _ ← checkStep ref s!"{label} unbound next?" u2
    (fun outcome => expectStreamFailure s!"{label} unbound next?" isStreamUnbound
      ".refusal .unboundContext" outcome)
  let u3 ← LeanIn.Task.Async.ofIO
    (runStepCapture (TransportLeanin.Client.StreamHandle.await handle) unboundCtx)
  let _ ← checkStep ref s!"{label} unbound await" u3
    (fun outcome => expectStreamFailure s!"{label} unbound await" isStreamUnbound
      ".refusal .unboundContext" outcome)
  let u4 ← LeanIn.Task.Async.ofIO
    (runStepCapture (TransportLeanin.Client.StreamHandle.complete handle) unboundCtx)
  let _ ← checkStep ref s!"{label} unbound complete" u4
    (fun outcome => expectStreamFailure s!"{label} unbound complete" isStreamUnbound
      ".refusal .unboundContext" outcome)
  let u5 ← LeanIn.Task.Async.ofIO
    (runStepCapture (TransportLeanin.Client.StreamHandle.cancel handle) unboundCtx)
  let _ ← checkStep ref s!"{label} unbound cancel" u5
    (fun outcome => expectStreamFailure s!"{label} unbound cancel" isStreamUnbound
      ".refusal .unboundContext" outcome)
  let u6 ← LeanIn.Task.Async.ofIO
    (runStepCapture (TransportLeanin.Client.StreamHandle.deadline handle) unboundCtx)
  let _ ← checkStep ref s!"{label} unbound deadline" u6
    (fun outcome => expectStreamFailure s!"{label} unbound deadline" isStreamUnbound
      ".refusal .unboundContext" outcome)
  let f1 ← runOnForeignExecutor e2 driverPush
    (TransportLeanin.Client.StreamHandle.streamId? handle)
  let _ ← noteFailures ref
    (expectStreamFailure s!"{label} foreign-executor streamId?" pred detail f1)
  let f2 ← runOnForeignExecutor e2 driverPush
    (TransportLeanin.Client.StreamHandle.next? handle)
  let _ ← noteFailures ref
    (expectStreamFailure s!"{label} foreign-executor next?" pred detail f2)
  let f3 ← runOnForeignExecutor e2 driverPush
    (TransportLeanin.Client.StreamHandle.await handle)
  let _ ← noteFailures ref
    (expectStreamFailure s!"{label} foreign-executor await" pred detail f3)
  let f4 ← runOnForeignExecutor e2 driverPush
    (TransportLeanin.Client.StreamHandle.complete handle)
  let _ ← noteFailures ref
    (expectStreamFailure s!"{label} foreign-executor complete" pred detail f4)
  let f5 ← runOnForeignExecutor e2 driverPush
    (TransportLeanin.Client.StreamHandle.cancel handle)
  let _ ← noteFailures ref
    (expectStreamFailure s!"{label} foreign-executor cancel" pred detail f5)
  let f6 ← runOnForeignExecutor e2 driverPush
    (TransportLeanin.Client.StreamHandle.deadline handle)
  let _ ← noteFailures ref
    (expectStreamFailure s!"{label} foreign-executor deadline" pred detail f6)

def runAE3 (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE3 async-embed-stream-owner-lane"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let e2 ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config := makeClientConfig certs.ca
    let failRef ← Std.Mutex.new ([] : List String)
    let handleRef ← IO.mkRef (none : Option TransportLeanin.Client.StreamHandle)
    let driverPush := pinnedPushTo e 0
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let e2Carriers ← LeanIn.Runtime.startCarriers e2 1
    let driver : LeanIn.Task.Async (List String) := do
      let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"AE3 Client.new returned error {reprStr err}"]
      | .ok client => do
          -- Handle A gated on worker 1; sibling B completes while A is held.
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/gate/gA/heldA") .awaitOnly with
          | .error failure =>
              let _ ← noteFailures failRef
                [s!"AE3 openStreamOn /gate/gA/heldA returned error {reprStr failure}"]
          | .ok handleA => do
              let _ ← LeanIn.Task.Async.ofIO (peer.waitForPrefix "HELD gA ")
              let idAOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handleA
              let _ ← noteFailures failRef
                (expectStreamIdSomeOdd "AE3 streamIdOn? handle A" idAOut)
              let idA? := streamIdNat? idAOut
              match ← TransportLeanin.Client.Client.openStreamOn client 1
                  (requestFor peer.port "/page/sib") .awaitOnly with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"AE3 openStreamOn /page/sib returned error {reprStr failure}"]
              | .ok handleB => do
                  LeanIn.Task.Async.ofIO (handleRef.set (some handleB))
                  let awB ← TransportLeanin.Client.StreamHandle.awaitOn handleB
                  let _ ← noteFailures failRef
                    (expectStreamOkH2 "AE3 sibling awaitOn /page/sib" "sib" awB)
                  let idBOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handleB
                  let _ ← noteFailures failRef
                    (expectStreamIdSomeOdd "AE3 streamIdOn? handle B" idBOut)
                  let idB? := streamIdNat? idBOut
                  let _ ← noteFailures failRef
                    (match idA?, idB? with
                     | some a, some b =>
                         if a != b then []
                         else [s!"AE3 sibling stream id {b} equals gated stream id {a}"]
                     | _, _ => ["AE3 missing stream id for gated or sibling handle"])
                  let _ ← LeanIn.Task.Async.ofIO
                    (match idB? with
                     | some idB =>
                         peer.waitForExactLine s!"RESPONSE 0 {idB} /page/sib 4096"
                     | none => pure false)
                  -- Direct operations refuse typed at every foreign/unbound lane with no peer effect.
                  checkDirectStreamRefusals failRef "AE3 worker-1-on-worker-0" handleA unboundCtx
                    e e2 driverPush isStreamWrongWorker ".refusal .wrongWorker"
                  -- Unbound and foreign-executor contexts expect unboundContext / wrongWorker.
                  let uStreamId ← LeanIn.Task.Async.ofIO
                    (runStepCapture (TransportLeanin.Client.StreamHandle.streamId? handleA) unboundCtx)
                  let _ ← checkStep failRef "AE3 unbound-only control streamId?" uStreamId
                    (fun outcome => expectStreamFailure "AE3 unbound-only control streamId?"
                      isStreamUnbound ".refusal .unboundContext" outcome)
                  let linesRefused ← LeanIn.Task.Async.ofIO peer.lines
                  let pathsRefused := peerPaths linesRefused
                  let _ ← noteFailures failRef
                    (if pathsRefused == ["/gate/gA/heldA", "/page/sib"] then []
                     else [s!"AE3 refused direct calls changed peer paths: {reprStr pathsRefused}"])
                  let _ ← noteFailures failRef
                    ((if peerHasPrefix "CLIENT_RST " linesRefused then
                        ["AE3 refused direct calls emitted a client RST_STREAM"]
                      else [])
                     ++ (if peerHasPrefix "CLOSE " linesRefused then
                         ["AE3 refused direct calls closed the connection"]
                       else []))
                  -- completeOn from a foreign lane is a benign no-op for this await-only handle.
                  let completeA ← TransportLeanin.Client.StreamHandle.completeOn handleA
                  let _ ← noteFailures failRef
                    (expectStreamOkUnit "AE3 completeOn handle A" completeA)
                  -- cancelOn from a foreign lane resets only stream A.
                  let cancelA ← TransportLeanin.Client.StreamHandle.cancelOn handleA
                  let _ ← noteFailures failRef
                    (expectStreamOkUnit "AE3 cancelOn handle A" cancelA)
                  let _ ← LeanIn.Task.Async.ofIO
                    (match idA? with
                     | some idA =>
                         peer.waitForExactLine s!"CLIENT_RST {idA} 8"
                     | none => pure false)
                  let awACancelled ← TransportLeanin.Client.StreamHandle.awaitOn handleA
                  let _ ← noteFailures failRef
                    (expectStreamFailure "AE3 awaitOn cancelled handle A" isStreamCancelled
                      ".stream .cancelled" awACancelled)
                  -- Handle C gated and deadlineOn from a foreign lane resets only stream C.
                  let idCRef ← LeanIn.Task.Async.ofIO (IO.mkRef (none : Option Nat))
                  match ← TransportLeanin.Client.Client.openStreamOn client 1
                      (requestFor peer.port "/gate/gC/heldC") .awaitOnly with
                  | .error failure =>
                      let _ ← noteFailures failRef
                        [s!"AE3 openStreamOn /gate/gC/heldC returned error {reprStr failure}"]
                  | .ok handleC => do
                      let _ ← LeanIn.Task.Async.ofIO (peer.waitForPrefix "HELD gC ")
                      let idCOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handleC
                      let _ ← noteFailures failRef
                        (expectStreamIdSomeOdd "AE3 streamIdOn? handle C" idCOut)
                      let idC? := streamIdNat? idCOut
                      LeanIn.Task.Async.ofIO (idCRef.set idC?)
                      let deadlineC ← TransportLeanin.Client.StreamHandle.deadlineOn handleC
                      let _ ← noteFailures failRef
                        (expectStreamOkUnit "AE3 deadlineOn handle C" deadlineC)
                      let _ ← LeanIn.Task.Async.ofIO
                        (match idC? with
                         | some idC =>
                             peer.waitForExactLine s!"CLIENT_RST {idC} 8"
                         | none => pure false)
                      let awCDeadline ← TransportLeanin.Client.StreamHandle.awaitOn handleC
                      let _ ← noteFailures failRef
                        (expectStreamFailure "AE3 awaitOn deadline handle C" isStreamDeadline
                          ".stream .deadline" awCDeadline)
                  -- Handle D streaming: nextOn? yields its head event, awaitOn its exact response.
                  match ← TransportLeanin.Client.Client.openStreamOn client 1
                      (requestFor peer.port "/page/events") .streaming with
                  | .error failure =>
                      let _ ← noteFailures failRef
                        [s!"AE3 openStreamOn /page/events returned error {reprStr failure}"]
                  | .ok handleD => do
                      let headEvent ← TransportLeanin.Client.StreamHandle.nextOn? handleD
                      let _ ← noteFailures failRef
                        (expectHeadEvent "AE3 nextOn? handle D head" "events" headEvent)
                      let awD ← TransportLeanin.Client.StreamHandle.awaitOn handleD
                      let _ ← noteFailures failRef
                        (expectStreamOkH2 "AE3 awaitOn handle D" "events" awD)
                  let closeOut ← TransportLeanin.Client.Client.closeAsync client
                  let _ ← noteFailures failRef
                    (match closeOut with
                     | none => []
                     | some err => [s!"AE3 closeAsync expected none, got some {reprStr err}"])
                  let _ ← LeanIn.Task.Async.ofIO (peer.waitForExactLine "CLOSE 0")
                  let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
                  let paths := peerPaths lines
                  let expectedPaths :=
                    ["/gate/gA/heldA", "/page/sib", "/gate/gC/heldC", "/page/events"]
                  let rstLines := lines.filter fun line => line.startsWith "CLIENT_RST "
                  let idC? ← LeanIn.Task.Async.ofIO idCRef.get
                  let expectedRsts :=
                    (match idA? with | some id => [s!"CLIENT_RST {id} 8"] | none => [])
                    ++ (match idC? with | some id => [s!"CLIENT_RST {id} 8"] | none => [])
                  let _ ← noteFailures failRef
                    (acceptCountFailures "AE3" 1 lines
                      ++ alpnH2Failures "AE3" 1 lines
                      ++ closeIdFailures "AE3" [0] lines
                      ++ (if paths == expectedPaths then []
                          else [s!"AE3 expected request paths {reprStr expectedPaths}, got {reprStr paths}"])
                      ++ (if peerHasPrefix "HELD gA " lines && peerHasPrefix "HELD gC " lines then []
                          else ["AE3 peer did not log both HELD gate lines"])
                      ++ (if peerHasPrefix "GATE_OPEN " lines then
                            ["AE3 logged GATE_OPEN without a release"]
                          else [])
                      ++ (if rstLines == expectedRsts then []
                          else [s!"AE3 expected client RST lines {reprStr expectedRsts}, got {reprStr rstLines}"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let failures ←
      try LeanIn.Runtime.runFresh e driver
      catch error => pure [s!"AE3 driver threw: {error}"]
    finishCarriers e2Carriers
    finishCarriers worker1Carriers
    let stoppedFailures ← match ← handleRef.get with
      | none => pure ["AE3 sibling handle B was not captured for stopped-lane placement"]
      | some handleB => do
          LeanIn.Sched.Executor.stop e
          let stoppedOut ← LeanIn.Runtime.runFresh e2
            (TransportLeanin.Client.StreamHandle.awaitOn handleB)
          pure (expectStreamFailure "AE3 stopped-lane awaitOn" isStreamClosed
            ".stream (.transport .closed)" stoppedOut)
    pure (failures ++ stoppedFailures)

/-! ## Shared helpers for rows AE4-AE10 -/

def makeEmbedClientConfig (caFile : String)
    (protocol : Http.Protocol.Preference := .negotiate)
    (maxConnections : Nat := 1) (pendingLimit : Nat := 64)
    (drainDeadlineMs : Nat := 5000) (maxBodyBytes : Nat := 8192)
    (pool : Option TransportLeanin.Client.OriginPool := none)
    (recvChunkSize : UInt64 := 65536) :
    TransportLeanin.Client.Config :=
  { connection := {
      protocol := protocol
      tls := { verification := { caFile := some caFile } }
      recvChunkSize := recvChunkSize }
    retry := { maxAttempts := 1 }
    maxBodyBytes := maxBodyBytes
    maxConnections := maxConnections
    pendingLimit := pendingLimit
    drainDeadlineMs := drainDeadlineMs
    pool := pool }

/-- Whether `bytes` equals the repeated `tag` pattern continuing from `offset`. -/
def patternMatches (tag : String) (offset : Nat) (bytes : ByteArray) : Bool :=
  let pattern := tag.toUTF8
  if pattern.size == 0 then false
  else Id.run do
    let mut i := 0
    let mut ok := true
    while ok && i < bytes.size do
      if bytes.get! i != pattern.get! ((offset + i) % pattern.size) then
        ok := false
      i := i + 1
    return ok

def responsePatternFailures (label : String) (expectedMajor : Nat) (tag : String)
    (length : Nat) (response : Response) : List String :=
  (if response.status.code != 200 then
    [s!"{label}: expected status 200, got {response.status.code}"]
   else [])
  ++ (if response.version.major != expectedMajor then
    [s!"{label}: expected HTTP version major {expectedMajor}, got {response.version.major}"]
   else [])
  ++ (match headerOf? response.headers "x-peer-tag" with
      | some value =>
          if value == tag then []
          else [s!"{label}: expected x-peer-tag {reprStr tag}, got {reprStr value}"]
      | none => [s!"{label}: expected x-peer-tag {reprStr tag}, got no header"])
  ++ (if response.body.size != length then
      [s!"{label}: expected {length} body octets, got {response.body.size}"]
     else if length == 0 || patternMatches tag 0 response.body then []
     else [s!"{label}: body bytes do not match repeated {reprStr tag}"])

def expectRunOkPattern (label : String) (expectedMajor : Nat) (tag : String)
    (length : Nat)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responsePatternFailures label expectedMajor tag length response
  | .error failure =>
      [s!"{label}: expected HTTP/{expectedMajor} 200/{tag}, got error {reprStr failure}"]

def expectStreamOkPattern (label : String) (expectedMajor : Nat) (tag : String)
    (length : Nat)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response => responsePatternFailures label expectedMajor tag length response
  | .error failure =>
      [s!"{label}: expected HTTP/{expectedMajor} 200/{tag}, got error {reprStr failure}"]

def isPendingBusyFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.busy _) => true
  | _ => false

def isBusyError : TransportLeanin.Client.Error → Bool
  | .busy _ => true
  | _ => false

def isClosingFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closing => true
  | _ => false

def isStreamClosing : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .closing) => true
  | _ => false

def isStreamClosedFailure : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .closed) => true
  | _ => false

def isTlsHandshakeFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.tlsFailed .handshake)) => true
  | _ => false

def isProtocolRefusedFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.protocolRefused _) => true
  | _ => false

def isGoAwayUnprocessedStream (lastStreamId : UInt32) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.goAwayUnprocessed id)) => id == lastStreamId
  | _ => false

def isResetStream (code : UInt32) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.transport (.receiveFailed detail))) =>
      detail == s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset code)}"
  | _ => false

def isDrainDeadlineStream :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .drainDeadline) => true
  | _ => false

def isDrainDeadlineFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .drainDeadline => true
  | _ => false

def pathsMatchSet (expected actual : List String) : Bool :=
  expected.length == actual.length
    && expected.all (fun path => actual.contains path)
    && actual.all (fun path => expected.contains path)

def expectCloseNone (label : String) (outcome : Option TransportLeanin.Client.Error) :
    List String :=
  match outcome with
  | none => []
  | some err => [s!"{label}: expected close none, got some {reprStr err}"]

def yieldOneRound : LeanIn.Task.Async Unit := do
  let task ← LeanIn.Task.Async.spawn (pure () : LeanIn.Task.Async Unit)
  LeanIn.Task.Async.await task

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def controlsWithClock {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls × LeanIn.Runtime.HarnessClock) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc
    (LeanIn.Runtime.sharedPush e)
  let controls : IO TransportLeanin.Controls :=
    TransportLeanin.Controls.withoutStop hooks clock
  pure (controls, hc)

partial def advanceHarnessPending (hc : LeanIn.Runtime.HarnessClock)
    (advances quiet : Nat) : LeanIn.Task.Async Unit := do
  if advances == 0 then
    pure ()
  else do
    yieldOneRound
    let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
    if pending > 0 then do
      let _ ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.advance hc)
      advanceHarnessPending hc (advances - 1) 16
    else if quiet > 0 then
      advanceHarnessPending hc advances (quiet - 1)
    else
      pure ()

partial def awaitHarnessPending (hc : LeanIn.Runtime.HarnessClock) (fuel : Nat) :
    LeanIn.Task.Async Unit := do
  if fuel == 0 then pure ()
  else
    let pending ← LeanIn.Task.Async.ofIO (LeanIn.Runtime.HarnessClock.pending hc)
    if pending > 0 then pure ()
    else do
      yieldOneRound
      awaitHarnessPending hc (fuel - 1)

/-- Consume one `.streaming` handle through `nextOn?`/`awaitOn` and verify exact events,
streamed count, pattern and await metadata. Returns failures and the streamed octet count. -/
def consumeStreaming (label : String) (expectedMajor : Nat) (tag : String)
    (expectedLength : Nat) (retainBody : Bool)
    (handle : TransportLeanin.Client.StreamHandle) :
    LeanIn.Task.Async (List String × Nat) := do
  let mut failures : List String := []
  let mut offset := 0
  let mut headSeen := false
  let mut ended := false
  let mut guard := 0
  while !ended && guard < 200000 do
    guard := guard + 1
    let ev ← TransportLeanin.Client.StreamHandle.nextOn? handle
    match ev with
    | .error failure =>
        failures := failures ++ [s!"{label}: nextOn? error {reprStr failure}"]
        ended := true
    | .ok none =>
        failures := failures ++ [s!"{label}: nextOn? none before end"]
        ended := true
    | .ok (some (.head response)) =>
        headSeen := true
        failures := failures
          ++ (if response.status.code != 200 then
                [s!"{label}: expected head status 200, got {response.status.code}"]
              else [])
          ++ (if response.version.major != expectedMajor then
                [s!"{label}: expected head version major {expectedMajor}, got {response.version.major}"]
              else [])
          ++ (match headerOf? response.headers "x-peer-tag" with
              | some value =>
                  if value == tag then []
                  else [s!"{label}: expected head x-peer-tag {reprStr tag}, got {reprStr value}"]
              | none => [s!"{label}: expected head x-peer-tag {reprStr tag}, got no header"])
    | .ok (some (.data bytes)) =>
        if bytes.size == 0 then
          failures := failures ++ [s!"{label}: empty data event"]
        else if !patternMatches tag offset bytes then
          failures := failures ++
            [s!"{label}: data at offset {offset} ({bytes.size} octets) did not match repeated {reprStr tag}"]
        offset := offset + bytes.size
    | .ok (some (.trailers fields)) =>
        if !fields.isEmpty then
          failures := failures ++ [s!"{label}: unexpected non-empty trailers"]
    | .ok (some .end) => ended := true
    | .ok (some (.piece _)) =>
        failures := failures ++ [s!"{label}: unexpected piece event"]
        ended := true
    | .ok (some (.message bytes)) =>
        failures := failures ++ [s!"{label}: unexpected message event ({bytes.size} octets)"]
        ended := true
  if !ended then
    failures := failures ++ [s!"{label}: event stream did not reach end in {guard} events"]
  if !headSeen then
    failures := failures ++ [s!"{label}: no head event"]
  if offset != expectedLength then
    failures := failures ++
      [s!"{label}: expected {expectedLength} streamed octets, got {offset}"]
  let noneOut ← TransportLeanin.Client.StreamHandle.nextOn? handle
  failures := failures ++
    (match noneOut with
     | .ok none => []
     | .ok (some event) =>
         [s!"{label}: expected nextOn? none after end, got {describeStreamEvent (some event)}"]
     | .error failure =>
         [s!"{label}: expected nextOn? none after end, got error {reprStr failure}"])
  let awaitOut ← TransportLeanin.Client.StreamHandle.awaitOn handle
  match awaitOut with
  | .error failure =>
      failures := failures ++ [s!"{label}: awaitOn error {reprStr failure}"]
  | .ok response =>
      failures := failures
        ++ (if response.status.code != 200 then
              [s!"{label}: expected await status 200, got {response.status.code}"]
            else [])
        ++ (if response.version.major != expectedMajor then
              [s!"{label}: expected await version major {expectedMajor}, got {response.version.major}"]
            else [])
        ++ (match headerOf? response.headers "x-peer-tag" with
            | some value =>
                if value == tag then []
                else [s!"{label}: expected await x-peer-tag {reprStr tag}, got {reprStr value}"]
            | none => [s!"{label}: expected await x-peer-tag {reprStr tag}, got no header"])
        ++ (if retainBody then
              if response.body.size != expectedLength then
                [s!"{label}: expected retained await body {expectedLength} octets, got {response.body.size}"]
              else if expectedLength == 0 || patternMatches tag 0 response.body then []
              else [s!"{label}: retained await body did not match repeated {reprStr tag}"]
            else
              if response.body.size != 0 then
                [s!"{label}: expected empty non-retaining await body, got {response.body.size} octets"]
              else [])
        ++ (if !response.trailers.isEmpty then
              [s!"{label}: expected empty await trailers"]
            else [])
  pure (failures, offset)

/-! ## Row AE4 - H1 pool sizing, pending queue and large non-retaining streams -/

def runAE4SmallCell {cap : Nat} (e : LeanIn.Runtime.Executor cap) (exe : String)
    (certs : CertPaths) (m c : Nat) : IO (List String) := do
  let label := s!"AE4 h1 maxConnections={m} concurrency={c}"
  withPeer label exe (peerArgsTls certs "h1") fun peer => do
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate m 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let mut tasks : List
              (String × LeanIn.Task.Task
                (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) := []
          for i in [0:c] do
            let tag := s!"sm{m}-{c}-{i}"
            let task ← LeanIn.Task.Async.spawn
              (TransportLeanin.Client.Client.runOn client 1
                (requestFor peer.port s!"/small/{tag}"))
            tasks := tasks ++ [(tag, task)]
          for (tag, task) in tasks do
            let out ← LeanIn.Task.Async.await task
            let _ ← noteFailures failRef
              (expectRunOkPattern s!"{label} /small/{tag}" 1 tag 4096 out)
          for j in [0:4] do
            let tag := s!"sq{m}-{c}-{j}"
            let out ← TransportLeanin.Client.Client.runOn client 1
              (requestFor peer.port s!"/page/{tag}")
            let _ ← noteFailures failRef
              (expectRunOkPattern s!"{label} reuse /page/{tag}" 1 tag 4096 out)
          let redoTag := s!"redo-{m}-{c}"
          let redoOut ← TransportLeanin.Client.Client.runOn client 1
            (requestFor peer.port s!"/small/{redoTag}")
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} /small/{redoTag}" 1 redoTag 4096 redoOut)
          let accepted? ← LeanIn.Task.Async.ofIO peer.acceptCountNow
          let accepted := accepted?.getD 0
          let _ ← noteFailures failRef
            (match accepted? with
             | some count =>
                 (if count >= 1 then []
                  else [s!"{label}: expected at least one accepted connection, got {count}"])
                 ++ (if count <= m then []
                     else [s!"{label}: expected accepted connections <= {m}, got {count}"])
                 ++ (if count < c + 5 then []
                     else [s!"{label}: expected connection reuse over {c + 5} requests, got {count} connections"])
             | none => [s!"{label}: peer did not answer the accepted-connection count"])
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          for id in [0:m.min accepted] do
            let ok ← LeanIn.Task.Async.ofIO (peer.waitForExactLine s!"CLOSE {id}")
            let _ ← noteFailures failRef
              (if ok then [] else [s!"{label}: missing CLOSE {id} line"])
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let paths := peerPaths lines
          let expectedPaths :=
            (List.range c).map (fun i => s!"/small/sm{m}-{c}-{i}")
            ++ (List.range 4).map (fun j => s!"/page/sq{m}-{c}-{j}")
            ++ [s!"/small/{redoTag}"]
          let _ ← noteFailures failRef
            ((if pathsMatchSet expectedPaths paths then []
              else [s!"{label}: expected request paths {reprStr expectedPaths}, got {reprStr paths}"])
             ++ (if (peerAlpnSelected lines).all (fun v => v == "http/1.1")
                    && (peerAlpnSelected lines).length == (peerAcceptLines lines).length then []
                 else [s!"{label}: expected ALPN http/1.1 on every connection, got {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasPrefix "PREFACE" lines then
                   [s!"{label}: unexpected HTTP/2 PREFACE"]
                 else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    try LeanIn.Runtime.runFresh e driver
    catch error => pure [s!"{label} driver threw: {error}"]

def runAE4Large {cap : Nat} (e : LeanIn.Runtime.Executor cap) (exe : String)
    (certs : CertPaths) : IO (List String) := do
  let label := "AE4 h1 large non-retaining"
  withPeer label exe (peerArgsTls certs "h1") fun peer => do
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 4 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          for (mib, tag) in [(16, "big16"), (64, "big64")] do
            let length := mib * 1048576
            let path := s!"/large/{mib}/{tag}"
            match ← TransportLeanin.Client.Client.openStreamOn client 1
                (requestFor peer.port path) .streaming
                (options := { retainBody := false,
                              maxBodyBytes := some (length + 4096) }) with
            | .error failure =>
                let _ ← noteFailures failRef
                  [s!"{label} openStreamOn {path} error {reprStr failure}"]
            | .ok handle => do
                let (failures, streamed) ← consumeStreaming
                  s!"{label} {path}" 1 tag length false handle
                let _ ← noteFailures failRef
                  (failures ++ (if streamed == length then []
                    else [s!"{label} {path}: expected {length} streamed octets, got {streamed}"]))
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          let _ ← LeanIn.Task.Async.ofIO (peer.waitForExactLine "CLOSE 0")
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let paths := peerPaths lines
          let expectedPaths := ["/large/16/big16", "/large/64/big64"]
          let _ ← noteFailures failRef
            ((if pathsMatchSet expectedPaths paths then []
              else [s!"{label}: expected paths {reprStr expectedPaths}, got {reprStr paths}"])
             ++ acceptCountFailures label 1 lines
             ++ (if peerAlpnSelected lines == ["http/1.1"] then []
                 else [s!"{label}: expected ALPN http/1.1, got {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasPrefix "PREFACE" lines then [s!"{label}: unexpected PREFACE"] else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    try LeanIn.Runtime.runFresh e driver
    catch error => pure [s!"{label} driver threw: {error}"]

def runAE4Pending {cap : Nat} (e : LeanIn.Runtime.Executor cap) (exe : String)
    (certs : CertPaths) : IO (List String) := do
  let label := "AE4 h1 pendingLimit busy"
  withPeer label exe (peerArgsTls certs "h1") fun peer => do
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 1 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let gatedTask ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Client.runOn client 1
              (requestFor peer.port "/gate/q/tagQ"))
          let driverPush := pinnedPushTo e 0
          let held ← runUnpinnedIO driverPush (peer.waitForExactLine "HELD q 0")
          if !held then
            let _ ← noteFailures failRef [s!"{label}: peer did not report HELD q 0"]
          let t0 ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Client.runOn client 1 (requestFor peer.port "/page/qz0"))
          let t1 ← LeanIn.Task.Async.spawn
            (TransportLeanin.Client.Client.runOn client 1 (requestFor peer.port "/page/qz1"))
          let (idx, firstOutcome) ← LeanIn.Task.select t0 [t1]
          let busyPath := if idx == 0 then "/page/qz0" else "/page/qz1"
          let queuedPath := if idx == 0 then "/page/qz1" else "/page/qz0"
          let queuedTag := if idx == 0 then "qz1" else "qz0"
          let queuedTask := if idx == 0 then t1 else t0
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} overflow {busyPath}" isPendingBusyFailure
              "Failure.transport (.busy detail)" firstOutcome)
          let buffered ← LeanIn.Task.Async.ofIO peer.lines
          let pathsHeld := peerPaths buffered
          let _ ← noteFailures failRef
            (if pathsHeld.contains busyPath || pathsHeld.contains queuedPath then
               [s!"{label}: overflow/queued request was written before release: {reprStr pathsHeld}"]
             else [])
          let _ ← LeanIn.Task.Async.ofIO (peer.release "q")
          let gatedOut ← LeanIn.Task.Async.await gatedTask
          let queuedOut ← LeanIn.Task.Async.await queuedTask
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} gated /gate/q/tagQ" 1 "tagQ" 4096 gatedOut
             ++ expectRunOkPattern s!"{label} queued {queuedPath}" 1 queuedTag 4096 queuedOut)
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          let _ ← LeanIn.Task.Async.ofIO (peer.waitForExactLine "CLOSE 0")
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let paths := peerPaths lines
          let _ ← noteFailures failRef
            ((if paths.length == 2 && paths.contains "/gate/q/tagQ" && paths.contains queuedPath then []
              else [s!"{label}: expected only gated and queued paths, got {reprStr paths}"])
             ++ (if paths.contains busyPath then
                   [s!"{label}: refused busy path {busyPath} appeared on the wire"]
                 else [])
             ++ acceptCountFailures label 1 lines)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    try LeanIn.Runtime.runFresh e driver
    catch error => pure [s!"{label} driver threw: {error}"]

def runAE4 (exe : String) (certs : CertPaths) : IO (List String) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 4
  let carriers ← LeanIn.Runtime.startCarriersFrom e 1 3
  try
    let mut failures : List String := []
    for m in [1, 2, 4, 8] do
      for c in [8, 16, 32] do
        failures := failures ++ (← runAE4SmallCell e exe certs m c)
    failures := failures ++ (← runAE4Large e exe certs)
    failures := failures ++ (← runAE4Pending e exe certs)
    pure failures
  finally
    finishCarriers carriers


structure OpenedStream where
  tag : String
  path : String
  conn : Nat
  handle : TransportLeanin.Client.StreamHandle
  id? : Option Nat

def requestConnStreamForPath? (requests : List (Nat × Nat × String)) (path : String) :
    Option (Nat × Nat) :=
  requests.findSome? fun entry =>
    if entry.2.2 == path then some (entry.1, entry.2.1) else none

/-! ## Row AE5 - H2 multiplex reuse and stream ids -/

def runAE5Cell {cap : Nat} (e : LeanIn.Runtime.Executor cap) (exe : String)
    (certs : CertPaths) : IO (List String) := do
  let label := "AE5 h2 multiplex"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let mut opened : List OpenedStream := []
          let mut expectedPaths : List String := []
          -- Worker 0: gated concurrent batches at concurrency 2, 4 and 8 on one connection.
          for c in [2, 4, 8] do
            for i in [0:c] do
              let tag := s!"w0c{c}-{i}"
              let gate := s!"g{c}-{i}"
              let path := s!"/gate/{gate}/{tag}"
              expectedPaths := expectedPaths ++ [path]
              match ← TransportLeanin.Client.Client.openStreamOn client 0
                  (requestFor peer.port path) .awaitOnly with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label} openStreamOn {path} error {reprStr failure}"]
              | .ok handle => do
                  let idOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handle
                  let _ ← noteFailures failRef
                    (expectStreamIdSomeOdd s!"{label} streamIdOn? {path}" idOut)
                  opened := opened ++ [{
                    tag := tag, path := path, conn := 0, handle := handle
                    id? := streamIdNat? idOut }]
            for i in [0:c] do
              let gate := s!"g{c}-{i}"
              let held ← runUnpinnedIO driverPush
                (peer.waitForPrefix s!"HELD {gate} ")
              if !held then
                let _ ← noteFailures failRef [s!"{label}: peer did not log HELD {gate}"]
            let batchIds := (opened.filter fun entry => entry.path.contains s!"/gate/g{c}-").filterMap (·.id?)
            let _ ← noteFailures failRef
              (if batchIds.length == c && batchIds.all isPositiveOdd
                    && batchIds.eraseDups.length == batchIds.length then []
               else [s!"{label}: batch {c} expected {c} distinct positive odd stream ids, got {reprStr batchIds}"])
            for i in [0:c] do
              let _ ← LeanIn.Task.Async.ofIO (peer.release s!"g{c}-{i}")
          -- Release already happened per batch; await all gated handles and verify exact responses.
          for entry in opened do
            let aw ← TransportLeanin.Client.StreamHandle.awaitOn entry.handle
            let _ ← noteFailures failRef
              (expectStreamOkPattern s!"{label} await {entry.path}" 2 entry.tag 4096 aw)
          let run0Tag := "run0"
          let run0Path := "/page/run0"
          expectedPaths := expectedPaths ++ [run0Path]
          let run0Out ← TransportLeanin.Client.Client.runOn client 0
            (requestFor peer.port run0Path)
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} runOn worker0 {run0Path}" 2 run0Tag 4096 run0Out)
          -- Worker 1: independent connection, concurrency 2 concurrent streams plus runOn.
          let mut w1Opened : List OpenedStream := []
          for i in [0:2] do
            let tag := s!"w1-{i}"
            let path := s!"/page/{tag}"
            expectedPaths := expectedPaths ++ [path]
            match ← TransportLeanin.Client.Client.openStreamOn client 1
                (requestFor peer.port path) .awaitOnly with
            | .error failure =>
                let _ ← noteFailures failRef
                  [s!"{label} openStreamOn {path} error {reprStr failure}"]
            | .ok handle => do
                let idOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handle
                let _ ← noteFailures failRef
                  (expectStreamIdSomeOdd s!"{label} streamIdOn? {path}" idOut)
                w1Opened := w1Opened ++ [{
                  tag := tag, path := path, conn := 1, handle := handle
                  id? := streamIdNat? idOut }]
          for entry in w1Opened do
            let aw ← TransportLeanin.Client.StreamHandle.awaitOn entry.handle
            let _ ← noteFailures failRef
              (expectStreamOkPattern s!"{label} await {entry.path}" 2 entry.tag 4096 aw)
          let run1Tag := "run1"
          let run1Path := "/page/run1"
          expectedPaths := expectedPaths ++ [run1Path]
          let run1Out ← TransportLeanin.Client.Client.runOn client 1
            (requestFor peer.port run1Path)
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} runOn worker1 {run1Path}" 2 run1Tag 4096 run1Out)
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          let close0 ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
          let close1 ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 1")
          let _ ← noteFailures failRef
            ((if close0 then [] else [s!"{label}: missing CLOSE 0"])
             ++ (if close1 then [] else [s!"{label}: missing CLOSE 1"]))
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let allOpened := opened ++ w1Opened
          let mut bindingFailures : List String := []
          for entry in allOpened do
            match entry.id?, requestConnStreamForPath? requests entry.path with
            | some id, some (conn, stream) =>
                if !(conn == entry.conn && stream == id) then
                  bindingFailures := bindingFailures
                    ++ [s!"{label} {entry.path}: expected conn {entry.conn} stream {id}, peer saw conn {conn} stream {stream}"]
            | none, _ => bindingFailures := bindingFailures
                ++ [s!"{label} {entry.path}: no stream id recorded"]
            | _, none => bindingFailures := bindingFailures
                ++ [s!"{label} {entry.path}: peer did not log the request"]
          let _ ← noteFailures failRef bindingFailures
          let expectedAll := expectedPaths
          let _ ← noteFailures failRef
            ((if pathsMatchSet expectedAll (peerPaths lines) then []
              else [s!"{label}: expected paths {reprStr expectedAll}, got {reprStr (peerPaths lines)}"])
             ++ acceptCountFailures label 2 lines
             ++ (if peerAlpnSelected lines == ["h2", "h2"] then []
                 else [s!"{label}: expected ALPN h2 on two connections, got {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasExact "PREFACE" lines then []
                 else [s!"{label}: expected PREFACE"])
             ++ (if peerHasPrefix "H1_FIRST_LINE " lines then
                   [s!"{label}: unexpected HTTP/1.1 application bytes"]
                 else [])
             ++ (if requests.any (fun entry => entry.2.2 == "/page/run0" && entry.1 != 0) then
                   [s!"{label}: runOn worker0 was not on connection 0"]
                 else [])
             ++ (if requests.any (fun entry => entry.2.2 == "/page/run1" && entry.1 != 1) then
                   [s!"{label}: runOn worker1 was not on connection 1"]
                 else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE5 (exe : String) (certs : CertPaths) : IO (List String) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  runAE5Cell e exe certs


/-! ## Row AE6 - stream signals, peer reset and GOAWAY replacement -/

def runAE6Signals {cap : Nat} (e : LeanIn.Runtime.Executor cap) (exe : String)
    (certs : CertPaths) : IO (List String) := do
  let label := "AE6 h2 signals-reset"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let mut opened : List OpenedStream := []
          let mut failures : List String := []
          -- Cancel phase: gate A, open streaming sibling B, cancel A, sibling B completes.
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/gate/canA/tagA") .awaitOnly with
          | .error failure =>
              failures := failures ++ [s!"{label} open /gate/canA/tagA error {reprStr failure}"]
          | .ok handleA => do
              let held ← runUnpinnedIO driverPush (peer.waitForPrefix "HELD canA ")
              if !held then failures := failures ++ [s!"{label}: peer did not log HELD canA"]
              let idOutA ← TransportLeanin.Client.StreamHandle.streamIdOn? handleA
              let _ ← noteFailures failRef
                (expectStreamIdSomeOdd s!"{label} streamIdOn? A" idOutA)
              opened := opened ++ [OpenedStream.mk "tagA" "/gate/canA/tagA" 0 handleA (streamIdNat? idOutA)]
              match ← TransportLeanin.Client.Client.openStreamOn client 1
                  (requestFor peer.port "/page/sibCan") .streaming with
              | .error failure =>
                  failures := failures ++ [s!"{label} open /page/sibCan error {reprStr failure}"]
              | .ok handleB => do
                  let idOutB ← TransportLeanin.Client.StreamHandle.streamIdOn? handleB
                  let _ ← noteFailures failRef
                    (expectStreamIdSomeOdd s!"{label} streamIdOn? B" idOutB)
                  opened := opened ++ [OpenedStream.mk "sibCan" "/page/sibCan" 0 handleB (streamIdNat? idOutB)]
                  let (sibFailures, _) ← consumeStreaming
                    s!"{label} sibling streaming /page/sibCan" 2 "sibCan" 4096 true handleB
                  failures := failures ++ sibFailures
              let cancelOut ← TransportLeanin.Client.StreamHandle.cancelOn handleA
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} cancelOn A" cancelOut)
              match streamIdNat? idOutA with
              | some idA =>
                  let rstSeen ← runUnpinnedIO driverPush (peer.waitForExactLine s!"CLIENT_RST {idA} 8")
                  if !rstSeen then
                    failures := failures ++ [s!"{label}: peer did not log CLIENT_RST {idA} 8"]
              | none => failures := failures ++ [s!"{label}: no id for A"]
              let awA ← TransportLeanin.Client.StreamHandle.awaitOn handleA
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} awaitOn cancelled A" isStreamCancelled
                  ".stream (.cancelled)" awA)
          -- Deadline phase: gate C, open sibling D, deadline C, sibling D completes.
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/gate/dedC/tagC") .awaitOnly with
          | .error failure =>
              failures := failures ++ [s!"{label} open /gate/dedC/tagC error {reprStr failure}"]
          | .ok handleC => do
              let held ← runUnpinnedIO driverPush (peer.waitForPrefix "HELD dedC ")
              if !held then failures := failures ++ [s!"{label}: peer did not log HELD dedC"]
              let idOutC ← TransportLeanin.Client.StreamHandle.streamIdOn? handleC
              let _ ← noteFailures failRef
                (expectStreamIdSomeOdd s!"{label} streamIdOn? C" idOutC)
              opened := opened ++ [OpenedStream.mk "tagC" "/gate/dedC/tagC" 0 handleC (streamIdNat? idOutC)]
              let deadlineOut ← TransportLeanin.Client.StreamHandle.deadlineOn handleC
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} deadlineOn C" deadlineOut)
              match streamIdNat? idOutC with
              | some idC =>
                  let rstSeen ← runUnpinnedIO driverPush (peer.waitForExactLine s!"CLIENT_RST {idC} 8")
                  if !rstSeen then
                    failures := failures ++ [s!"{label}: peer did not log CLIENT_RST {idC} 8"]
              | none => failures := failures ++ [s!"{label}: no id for C"]
              let awC ← TransportLeanin.Client.StreamHandle.awaitOn handleC
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} awaitOn deadline C" isStreamDeadline
                  ".stream (.deadline)" awC)
              match ← TransportLeanin.Client.Client.openStreamOn client 1
                  (requestFor peer.port "/page/sibDed") .awaitOnly with
              | .error failure =>
                  failures := failures ++ [s!"{label} open /page/sibDed error {reprStr failure}"]
              | .ok handleD => do
                  let idOutD ← TransportLeanin.Client.StreamHandle.streamIdOn? handleD
                  let _ ← noteFailures failRef
                    (expectStreamIdSomeOdd s!"{label} streamIdOn? D" idOutD)
                  opened := opened ++ [OpenedStream.mk "sibDed" "/page/sibDed" 0 handleD (streamIdNat? idOutD)]
                  let awD ← TransportLeanin.Client.StreamHandle.awaitOn handleD
                  let _ ← noteFailures failRef
                    (expectStreamOkPattern s!"{label} sibling awaitOn /page/sibDed" 2 "sibDed" 4096 awD)
          -- Peer reset phase: reset scopes to its stream, sibling completes, later request reuses.
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/reset/rstA") .awaitOnly with
          | .error failure =>
              failures := failures ++ [s!"{label} open /reset/rstA error {reprStr failure}"]
          | .ok handleR => do
              let idOutR ← TransportLeanin.Client.StreamHandle.streamIdOn? handleR
              let _ ← noteFailures failRef
                (expectStreamIdSomeOdd s!"{label} streamIdOn? reset" idOutR)
              opened := opened ++ [OpenedStream.mk "rstA" "/reset/rstA" 0 handleR (streamIdNat? idOutR)]
              match ← TransportLeanin.Client.Client.openStreamOn client 1
                  (requestFor peer.port "/page/sibReset") .awaitOnly with
              | .error failure =>
                  failures := failures ++ [s!"{label} open /page/sibReset error {reprStr failure}"]
              | .ok handleS => do
                  let idOutS ← TransportLeanin.Client.StreamHandle.streamIdOn? handleS
                  let _ ← noteFailures failRef
                    (expectStreamIdSomeOdd s!"{label} streamIdOn? reset sibling" idOutS)
                  opened := opened ++ [OpenedStream.mk "sibReset" "/page/sibReset" 0 handleS (streamIdNat? idOutS)]
                  let awR ← TransportLeanin.Client.StreamHandle.awaitOn handleR
                  let _ ← noteFailures failRef
                    (expectStreamFailure s!"{label} awaitOn peer reset" (isResetStream 7)
                      "StreamPolicyFailure .stream (.transport (.transport (.receiveFailed reset 7)))" awR)
                  let awS ← TransportLeanin.Client.StreamHandle.awaitOn handleS
                  let _ ← noteFailures failRef
                    (expectStreamOkPattern s!"{label} sibling awaitOn /page/sibReset" 2 "sibReset" 4096 awS)
          let reuseOut ← TransportLeanin.Client.Client.runOn client 1
            (requestFor peer.port "/page/reuseReset")
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} later reuse /page/reuseReset" 2 "reuseReset" 4096 reuseOut)
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          let closed ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
          let _ ← noteFailures failRef (if closed then [] else [s!"{label}: missing CLOSE 0"])
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let expectedPaths := ["/gate/canA/tagA", "/page/sibCan", "/gate/dedC/tagC",
            "/page/sibDed", "/reset/rstA", "/page/sibReset", "/page/reuseReset"]
          let mut bindingFailures : List String := []
          let mut idsSeen : List Nat := []
          for entry in opened do
            match entry.id? with
            | some id =>
                idsSeen := idsSeen ++ [id]
                match requestConnStreamForPath? requests entry.path with
                | some (conn, stream) =>
                    if conn != 0 || stream != id then
                      bindingFailures := bindingFailures
                        ++ [s!"{label} {entry.path}: expected conn 0 stream {id}, peer saw conn {conn} stream {stream}"]
                | none => bindingFailures := bindingFailures
                    ++ [s!"{label} {entry.path}: peer did not log the request"]
            | none => bindingFailures := bindingFailures
                ++ [s!"{label} {entry.path}: missing stream id"]
          let rstLines := lines.filter fun line => line.startsWith "CLIENT_RST "
          let idA? := (opened.find? fun entry => entry.path == "/gate/canA/tagA").bind (·.id?)
          let idC? := (opened.find? fun entry => entry.path == "/gate/dedC/tagC").bind (·.id?)
          let expectedRsts :=
            (match idA? with | some id => [s!"CLIENT_RST {id} 8"] | none => [])
            ++ (match idC? with | some id => [s!"CLIENT_RST {id} 8"] | none => [])
          let resetId? := (opened.find? fun entry => entry.path == "/reset/rstA").bind (·.id?)
          let _ ← noteFailures failRef
            ((if pathsMatchSet expectedPaths (peerPaths lines) then []
              else [s!"{label}: expected paths {reprStr expectedPaths}, got {reprStr (peerPaths lines)}"])
             ++ acceptCountFailures label 1 lines
             ++ (if peerAlpnSelected lines == ["h2"] then []
                 else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasExact "PREFACE" lines then [] else [s!"{label}: expected PREFACE"])
             ++ (if peerHasPrefix "H1_FIRST_LINE " lines then
                   [s!"{label}: unexpected HTTP/1.1 application bytes"]
                 else [])
             ++ (if rstLines.length == 2 && expectedRsts.all (fun line => rstLines.contains line) then []
                 else [s!"{label}: expected exactly two scoped client RST lines {reprStr expectedRsts}, got {reprStr rstLines}"])
             ++ (if (requests.filter fun entry => entry.2.2 == "/reset/rstA").length == 1 then []
                 else [s!"{label}: expected one reset request"])
             ++ (match resetId? with
                 | some id =>
                     if peerValues "RST_SENT " lines == [s!"{id} 7"] then []
                     else [s!"{label}: expected RST_SENT [{id} 7], got {reprStr (peerValues "RST_SENT " lines)}"]
                 | none => [s!"{label}: no reset stream id"])
             ++ (if idsSeen.all isPositiveOdd && idsSeen.eraseDups.length == idsSeen.length then []
                 else [s!"{label}: expected distinct positive odd stream ids, got {reprStr idsSeen}"])
             ++ (if requests.all (fun entry => entry.1 == 0) then []
                 else [s!"{label}: expected all requests on connection 0"]))
          if !failures.isEmpty || !bindingFailures.isEmpty then
            let _ ← noteFailures failRef (failures ++ bindingFailures)
            pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE6GoAway {cap : Nat} (e : LeanIn.Runtime.Executor cap) (exe : String)
    (certs : CertPaths) : IO (List String) := do
  let label := "AE6 h2 goaway"
  withPeer label exe (peerArgsTls certs "h2-goaway") fun peer => do
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let mut belowId? : Option Nat := none
          let mut aboveId? : Option Nat := none
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/page/below") .awaitOnly with
          | .error failure =>
              let _ ← noteFailures failRef [s!"{label} open /page/below error {reprStr failure}"]
          | .ok below => do
              let idOut ← TransportLeanin.Client.StreamHandle.streamIdOn? below
              let _ ← noteFailures failRef
                (expectStreamIdSomeOdd s!"{label} streamIdOn? below" idOut)
              belowId? := streamIdNat? idOut
              match ← TransportLeanin.Client.Client.openStreamOn client 1
                  (requestFor peer.port "/page/above") .awaitOnly with
              | .error failure =>
                  let _ ← noteFailures failRef [s!"{label} open /page/above error {reprStr failure}"]
              | .ok above => do
                  let idOut2 ← TransportLeanin.Client.StreamHandle.streamIdOn? above
                  let _ ← noteFailures failRef
                    (expectStreamIdSomeOdd s!"{label} streamIdOn? above" idOut2)
                  aboveId? := streamIdNat? idOut2
                  let awBelow ← TransportLeanin.Client.StreamHandle.awaitOn below
                  let _ ← noteFailures failRef
                    (expectStreamOkPattern s!"{label} below drains" 2 "below" 4096 awBelow)
                  let awAbove ← TransportLeanin.Client.StreamHandle.awaitOn above
                  let _ ← noteFailures failRef
                    (expectStreamFailure s!"{label} above goAwayUnprocessed"
                      (isGoAwayUnprocessedStream 1)
                      "StreamPolicyFailure .stream (.transport (.goAwayUnprocessed 1))" awAbove)
                  let freshOut ← TransportLeanin.Client.Client.runOn client 1
                    (requestFor peer.port "/page/fresh")
                  let _ ← noteFailures failRef
                    (expectRunOkPattern s!"{label} replacement /page/fresh" 2 "fresh" 4096 freshOut)
                  let closeOut ← TransportLeanin.Client.Client.closeAsync client
                  let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
                  let close0 ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
                  let close1 ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 1")
                  let _ ← noteFailures failRef
                    ((if close0 then [] else [s!"{label}: missing CLOSE 0"])
                     ++ (if close1 then [] else [s!"{label}: missing CLOSE 1"]))
                  let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
                  let requests := peerRequests lines
                  let paths := requests.map fun entry => entry.2.2
                  let aboveEntries := requests.filter fun entry => entry.2.2 == "/page/above"
                  let freshEntries := requests.filter fun entry => entry.2.2 == "/page/fresh"
                  let orderOk :=
                    match (lines.findIdx? (· == "CLOSE 0")), (lines.findIdx? (· == "ACCEPT 1")) with
                    | some close0, some accept1 => decide (close0 < accept1)
                    | _, _ => false
                  let _ ← noteFailures failRef
                    ((if pathsMatchSet ["/page/below", "/page/above", "/page/fresh"] paths then []
                      else [s!"{label}: expected paths [/page/below, /page/above, /page/fresh], got {reprStr paths}"])
                     ++ acceptCountFailures label 2 lines
                     ++ (if peerAlpnSelected lines == ["h2", "h2"] then []
                         else [s!"{label}: expected ALPN h2 twice, got {reprStr (peerAlpnSelected lines)}"])
                     ++ (if (lines.filter (· == "PREFACE")).length == 2 then []
                         else [s!"{label}: expected two PREFACEs, got {(lines.filter (· == "PREFACE")).length}"])
                     ++ (if peerHasPrefix "H1_FIRST_LINE " lines then
                           [s!"{label}: unexpected HTTP/1.1 application bytes"]
                         else [])
                     ++ (if belowId?.map (· == 1) == some true then []
                         else [s!"{label}: expected below stream id 1, got {reprStr belowId?}"])
                     ++ (if aboveId?.map (· == 3) == some true then []
                         else [s!"{label}: expected above stream id 3, got {reprStr aboveId?}"])
                     ++ (if peerHasExact "GOAWAY_SENT 1 11" lines then []
                         else [s!"{label}: peer did not report GOAWAY_SENT 1 11"])
                     ++ (if peerHasExact "UNPROCESSED 3" lines then []
                         else [s!"{label}: peer did not report UNPROCESSED 3"])
                     ++ (if lines.any (fun line => line.startsWith "UNEXPECTED_HEADERS") then
                           [s!"{label}: client replayed on the draining connection"]
                         else [])
                     ++ (if aboveEntries.length == 1 && aboveEntries.head?.map (fun e => e.1) == some 0 then []
                         else [s!"{label}: expected exactly one /page/above on connection 0, got {reprStr aboveEntries}"])
                     ++ (if freshEntries.length == 1 && freshEntries.head?.map (fun e => e.1) == some 1 then []
                         else [s!"{label}: expected /page/fresh only on connection 1, got {reprStr freshEntries}"])
                     ++ (if orderOk then ([] : List String) else [s!"{label}: expected CLOSE 0 before ACCEPT 1"])
                     ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                         else [s!"{label}: expected both connection closes"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE6 (exe : String) (certs : CertPaths) : IO (List String) := do
  let eSignals ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let signals ← runAE6Signals eSignals exe certs
  let eGoAway ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
  let goaway ← runAE6GoAway eGoAway exe certs
  pure (signals ++ goaway)


/-! ## Row AE7 - mixed non-blocking shared-executor work -/

structure MixedObservation where
  acceptedH1 : Nat := 0
  acceptedH2 : Nat := 0
  completed : Nat := 0
  streamedBytes : Nat := 0
  streamIds : List Nat := []

def runAE7Cell (exe : String) (certs : CertPaths) (workerCount : Nat) :
    IO (List String × MixedObservation) := do
  let label := s!"AE7 mixed workers={workerCount}"
  let obsRef ← IO.mkRef ({} : MixedObservation)
  let failures ← withPeer label exe (peerArgsTls certs "h2") fun peerH2 =>
  withPeer label exe (peerArgsTls certs "h1") fun peerH1 => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 workerCount
    let failRef ← Std.Mutex.new ([] : List String)
    let refs ← (List.range workerCount).mapM fun w => do
      let ref ← IO.mkRef (0 : Nat)
      pure (w, ref)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 4 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let gateWorker := if workerCount == 1 then 0 else 1
          let ownerWorker := gateWorker
          -- Gated H2 response held while siblings and FUSE-like lane tasks progress.
          let gateHandle? ← match ← TransportLeanin.Client.Client.openStreamOn client gateWorker
              (requestFor peerH2.port "/gate/mix/tagMix") .awaitOnly with
            | .error failure =>
                let _ ← noteFailures failRef
                  [s!"{label}: openStreamOn /gate/mix/tagMix error {reprStr failure}"]
                pure none
            | .ok handle => pure (some handle)
          match gateHandle? with
          | none => pure ()
          | some gateHandle => do
              let held ← runUnpinnedIO driverPush (peerH2.waitForPrefix "HELD mix ")
              if !held then
                let _ ← noteFailures failRef [s!"{label}: peer did not log HELD mix"]
              let gateIdOut ← TransportLeanin.Client.StreamHandle.streamIdOn? gateHandle
              let _ ← noteFailures failRef
                (expectStreamIdSomeOdd s!"{label} streamIdOn? gate" gateIdOut)
              -- FUSE-like tasks on every worker lane.
              let mut fuseEntries : List (Nat × LeanIn.Runtime.PinnedEntry Unit × IO.Ref Nat) := []
              for (w, ref) in refs do
                let fuseBody : LeanIn.Runtime.Pinned Unit := pinnedAsync (do
                  for _ in [0:8] do
                    LeanIn.Task.Async.ofIO (ref.modify (· + 1)))
                match ← LeanIn.Runtime.Pinned.startOn e w fuseBody with
                | .error refusal =>
                    let _ ← noteFailures failRef
                      [s!"{label}: FUSE Pinned.startOn {w} refused {reprStr refusal}"]
                | .ok entry => fuseEntries := fuseEntries ++ [(w, entry, ref)]
              -- 16 small page GETs on the H1 endpoint distributed across workers.
              let mut smallTasks : List
                  (String × LeanIn.Task.Task
                    (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) := []
              for i in [0:16] do
                let tag := s!"mixsm{i}"
                let worker := i % workerCount
                let task ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Client.runOn client worker
                    (requestFor peerH1.port s!"/page/{tag}"))
                smallTasks := smallTasks ++ [(tag, task)]
              -- Four small H2 queries multiplexed on the gated worker's connection.
              let mut h2Tasks : List
                  (String × LeanIn.Task.Task
                    (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) := []
              for i in [0:4] do
                let tag := s!"mixh2-{i}"
                let task ← LeanIn.Task.Async.spawn
                  (TransportLeanin.Client.Client.runOn client gateWorker
                    (requestFor peerH2.port s!"/page/{tag}"))
                h2Tasks := h2Tasks ++ [(tag, task)]
              -- Two large non-retaining streams, one per endpoint.
              let bigLength := 4 * 1048576
              let bigH1Task ← LeanIn.Task.Async.spawn (do
                let path := "/large/4/mixbigH1"
                match ← TransportLeanin.Client.Client.openStreamOn client 0
                    (requestFor peerH1.port path) .streaming
                    (options := { retainBody := false,
                                  maxBodyBytes := some (bigLength + 4096) }) with
                | .error failure =>
                    pure ([s!"{label} openStreamOn {path} error {reprStr failure}"], 0)
                | .ok handle => do
                    let out ← consumeStreaming s!"{label} {path}" 1 "mixbigH1" bigLength false handle
                    pure out)
              let bigH2Task ← LeanIn.Task.Async.spawn (do
                let path := "/large/4/mixbigH2"
                match ← TransportLeanin.Client.Client.openStreamOn client gateWorker
                    (requestFor peerH2.port path) .streaming
                    (options := { retainBody := false,
                                  maxBodyBytes := some (bigLength + 4096) }) with
                | .error failure =>
                    pure ([s!"{label} openStreamOn {path} error {reprStr failure}"], 0)
                | .ok handle => do
                    let out ← consumeStreaming s!"{label} {path}" 2 "mixbigH2" bigLength false handle
                    pure out)
              -- Owner-lane operations and typed foreign/unbound refusals.
              match ← TransportLeanin.Client.Client.openStreamOn client ownerWorker
                  (requestFor peerH2.port "/page/ownA") .streaming with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label}: openStreamOn /page/ownA error {reprStr failure}"]
              | .ok ownA => do
                  let (ownFailures, _) ← consumeStreaming
                    s!"{label} owner-lane /page/ownA" 2 "ownA" 4096 true ownA
                  let _ ← noteFailures failRef ownFailures
              match ← TransportLeanin.Client.Client.openStreamOn client ownerWorker
                  (requestFor peerH2.port "/page/ownB") .awaitOnly with
              | .error failure =>
                  let _ ← noteFailures failRef
                    [s!"{label}: openStreamOn /page/ownB error {reprStr failure}"]
              | .ok ownB => do
                  if workerCount >= 2 then
                    let foreignWorker := if ownerWorker == 0 then 1 else 0
                    let foreignOut ← callOnWorker e foreignWorker (pinnedAsync
                      (TransportLeanin.Client.StreamHandle.await ownB))
                    let _ ← checkCall failRef
                      s!"{label} foreign direct await /page/ownB" foreignOut
                      (fun outcome => expectStreamFailure
                        s!"{label} foreign direct await /page/ownB"
                        isStreamWrongWorker ".refusal .wrongWorker" outcome)
                  else
                    let unboundCtx ← LeanIn.Task.Async.ofIO (startUnboundCtx e)
                    let unboundOut ← LeanIn.Task.Async.ofIO
                      (runStepCapture (TransportLeanin.Client.StreamHandle.await ownB) unboundCtx)
                    let _ ← checkStep failRef
                      s!"{label} unbound direct await /page/ownB" unboundOut
                      (fun outcome => expectStreamFailure
                        s!"{label} unbound direct await /page/ownB"
                        isStreamUnbound ".refusal .unboundContext" outcome)
                  let awOwnB ← TransportLeanin.Client.StreamHandle.awaitOn ownB
                  let _ ← noteFailures failRef
                    (expectStreamOkPattern s!"{label} awaitOn /page/ownB" 2 "ownB" 4096 awOwnB)
              -- Wait for sibling tasks and large streams while the gate stays held.
              for (tag, task) in smallTasks do
                let out ← LeanIn.Task.Async.await task
                let _ ← noteFailures failRef
                  (expectRunOkPattern s!"{label} h1 {tag}" 1 tag 4096 out)
              for (tag, task) in h2Tasks do
                let out ← LeanIn.Task.Async.await task
                let _ ← noteFailures failRef
                  (expectRunOkPattern s!"{label} h2 {tag}" 2 tag 4096 out)
              let (bigH1Failures, bigH1Bytes) ← LeanIn.Task.Async.await bigH1Task
              let _ ← noteFailures failRef
                (bigH1Failures ++ (if bigH1Bytes == bigLength then []
                  else [s!"{label}: H1 large expected {bigLength} bytes, got {bigH1Bytes}"]))
              let (bigH2Failures, bigH2Bytes) ← LeanIn.Task.Async.await bigH2Task
              let _ ← noteFailures failRef
                (bigH2Failures ++ (if bigH2Bytes == bigLength then []
                  else [s!"{label}: H2 large expected {bigLength} bytes, got {bigH2Bytes}"]))
              -- FUSE-like join entries settle and recorded deterministic progress.
              for (w, entry, ref) in fuseEntries do
                let settle ← LeanIn.Runtime.PinnedEntry.await entry
                match settle with
                | .completed () => pure ()
                | .failed cause =>
                    let _ ← noteFailures failRef
                      [s!"{label}: FUSE worker {w} failed: {cause}"]
                | .cancelled cause =>
                    let _ ← noteFailures failRef
                      [s!"{label}: FUSE worker {w} cancelled: {cause}"]
                | .laneStopped =>
                    let _ ← noteFailures failRef
                      [s!"{label}: FUSE worker {w} settled laneStopped"]
                let progress ← LeanIn.Task.Async.ofIO ref.get
                if progress != 8 then
                  let _ ← noteFailures failRef
                    [s!"{label}: FUSE worker {w} progress expected 8, got {progress}"]
              let heldLines ← LeanIn.Task.Async.ofIO peerH2.lines
              let _ ← noteFailures failRef
                ((if peerHasPrefix "HELD mix " heldLines then []
                  else [s!"{label}: peer did not record HELD mix while gate held"])
                 ++ (if peerHasPrefix "GATE_OPEN mix " heldLines then
                       [s!"{label}: gate opened before RELEASE"]
                     else []))
              -- Release the gate and await its exact response.
              let _ ← LeanIn.Task.Async.ofIO (peerH2.release "mix")
              let gateAw ← TransportLeanin.Client.StreamHandle.awaitOn gateHandle
              let _ ← noteFailures failRef
                (expectStreamOkPattern s!"{label} gate await" 2 "tagMix" 4096 gateAw)
              -- Close from a shared-executor lane, idempotent and typed after close.
              let closeOut ← TransportLeanin.Client.Client.closeAsync client
              let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
              let closeAgain ← TransportLeanin.Client.Client.closeAsync client
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} closeAsync second" closeAgain)
              let postRun ← TransportLeanin.Client.Client.runOn client 0
                (requestFor peerH2.port "/page/postClose")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} post-close runOn" isClosedFailure
                  "Failure.transport .closed" postRun)
              let postOpen ← TransportLeanin.Client.Client.openStreamOn client 0
                (requestFor peerH2.port "/page/postClose")
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} post-close openStreamOn" isStreamClosedFailure
                  ".stream (.transport .closed)" postOpen)
              let acceptedH2? ← runUnpinnedIO driverPush peerH2.acceptCountNow
              let acceptedH1? ← runUnpinnedIO driverPush peerH1.acceptCountNow
              let acceptedH2 := acceptedH2?.getD 0
              let acceptedH1 := acceptedH1?.getD 0
              for id in [0:acceptedH2] do
                let _ ← runUnpinnedIO driverPush (peerH2.waitForExactLine s!"CLOSE {id}")
                pure ()
              for id in [0:acceptedH1] do
                let _ ← runUnpinnedIO driverPush (peerH1.waitForExactLine s!"CLOSE {id}")
                pure ()
              let (_, linesH2) ← LeanIn.Task.Async.ofIO peerH2.finish
              let (_, linesH1) ← LeanIn.Task.Async.ofIO peerH1.finish
              let obs : MixedObservation := {
                acceptedH1 := acceptedH1
                acceptedH2 := acceptedH2
                completed := (peerPaths linesH1).length + (peerPaths linesH2).length
                streamedBytes := bigH1Bytes + bigH2Bytes
                streamIds := match streamIdNat? gateIdOut with
                  | some id => [id]
                  | none => [] }
              LeanIn.Task.Async.ofIO (obsRef.set obs)
              let expectedH1 := (List.range 16).map (fun i => s!"/page/mixsm{i}")
                ++ ["/large/4/mixbigH1"]
              let expectedH2 := (List.range 4).map (fun i => s!"/page/mixh2-{i}")
                ++ ["/gate/mix/tagMix", "/large/4/mixbigH2", "/page/ownA", "/page/ownB"]
              let _ ← noteFailures failRef
                ((if acceptedH1? == none then [s!"{label}: H1 peer did not answer accepted count"] else [])
                 ++ (if acceptedH1 >= 1 && acceptedH1 <= 4 * workerCount then []
                     else [s!"{label}: expected H1 accepted 1..{4 * workerCount}, got {acceptedH1}"])
                 ++ (if pathsMatchSet expectedH1 (peerPaths linesH1) then []
                     else [s!"{label}: H1 paths mismatch: expected {reprStr expectedH1}, got {reprStr (peerPaths linesH1)}"])
                 ++ (if (peerAlpnSelected linesH1).all (fun v => v == "http/1.1")
                        && (peerAlpnSelected linesH1).length == (peerAcceptLines linesH1).length then []
                     else [s!"{label}: H1 expected ALPN http/1.1, got {reprStr (peerAlpnSelected linesH1)}"])
                 ++ (if peerHasPrefix "PREFACE" linesH1 then
                       [s!"{label}: unexpected PREFACE on H1 endpoint"] else [])
                 ++ (if acceptedH2 == 1 then []
                     else [s!"{label}: expected one H2 connection for the gated worker, got {acceptedH2}"])
                 ++ (if pathsMatchSet expectedH2 (peerPaths linesH2) then []
                     else [s!"{label}: H2 paths mismatch: expected {reprStr expectedH2}, got {reprStr (peerPaths linesH2)}"])
                 ++ (if peerAlpnSelected linesH2 == ["h2"] then []
                     else [s!"{label}: H2 expected ALPN h2, got {reprStr (peerAlpnSelected linesH2)}"])
                 ++ (if peerHasExact "PREFACE" linesH2 then [] else [s!"{label}: H2 expected PREFACE"])
                 ++ (if peerHasPrefix "H1_FIRST_LINE " linesH2 then
                       [s!"{label}: unexpected HTTP/1.1 bytes on H2 endpoint"] else [])
                 ++ (if (peerPaths linesH2).contains "/page/postClose"
                        || (peerPaths linesH1).contains "/page/postClose" then
                       [s!"{label}: post-close request reached a peer"] else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e workerCount driver
    pure failures
  pure (failures, ← obsRef.get)

def runAE7 (exe : String) (certs : CertPaths) : IO (List String) := do
  let mut failures : List String := []
  for wc in [1, 2, 4, 8] do
    let (cellFailures, _) ← runAE7Cell exe certs wc
    failures := failures ++ cellFailures
  pure failures


/-! ## Row AE8 - per-endpoint negotiation and explicit protocol refusal -/

def runAE8 (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE8 negotiate-per-endpoint"
  withPeer label exe (peerArgsTls certs "h2") fun peerH2 =>
  withPeer label exe (peerArgsTls certs "h1-only") fun peerH1 => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let newClient (protocol : Http.Protocol.Preference) : LeanIn.Task.Async
          (Except TransportLeanin.Client.Error TransportLeanin.Client.Client) := do
        let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
        LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca protocol 1 64 5000 8192) controls)
      match ← newClient .negotiate with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: negotiate Client.new error {reprStr err}"]
      | .ok clientNeg => do
          let h2Out ← TransportLeanin.Client.Client.runOn clientNeg 0
            (requestFor peerH2.port "/page/h2neg")
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} negotiate h2 endpoint" 2 "h2neg" 4096 h2Out)
          let h1Out ← TransportLeanin.Client.Client.runOn clientNeg 0
            (requestFor peerH1.port "/page/h1neg")
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} negotiate h1-only endpoint" 1 "h1neg" 4096 h1Out)
          match ← newClient .http2 with
          | .error err =>
              let _ ← noteFailures failRef [s!"{label}: http2 Client.new error {reprStr err}"]
          | .ok clientHttp2 => do
              let noFallback ← TransportLeanin.Client.Client.runOn clientHttp2 0
                (requestFor peerH1.port "/page/noFallback")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} explicit .http2 against h1-only" isTlsHandshakeFailure
                  "Failure.transport (.transport (.tlsFailed .handshake))" noFallback)
              match ← newClient .http1 with
              | .error err =>
                  let _ ← noteFailures failRef
                    [s!"{label}: http1 Client.new error {reprStr err}"]
              | .ok clientHttp1 => do
                  let h1Ctrl ← TransportLeanin.Client.Client.runOn clientHttp1 0
                    (requestFor peerH1.port "/page/h1ctrl")
                  let _ ← noteFailures failRef
                    (expectRunOkPattern s!"{label} explicit .http1 control" 1 "h1ctrl" 4096 h1Ctrl)
                  let countBefore ← runUnpinnedIO driverPush peerH1.acceptCountNow
                  let _ ← noteFailures failRef
                    (match countBefore with
                     | some count =>
                         if count == 3 then []
                         else [s!"{label}: expected 3 h1-only accepts before .http3, got {count}"]
                     | none => [s!"{label}: h1-only peer did not answer accept count before .http3"])
                  match ← newClient .http3 with
                  | .error err =>
                      let _ ← noteFailures failRef
                        [s!"{label}: http3 Client.new error {reprStr err}"]
                  | .ok clientHttp3 => do
                      let h3Out ← TransportLeanin.Client.Client.runOn clientHttp3 0
                        (requestFor peerH1.port "/page/h3")
                      let _ ← noteFailures failRef
                        (expectRunFailure s!"{label} explicit .http3" isProtocolRefusedFailure
                          "Failure.transport (.protocolRefused _)" h3Out)
                      let countAfter ← runUnpinnedIO driverPush peerH1.acceptCountNow
                      let _ ← noteFailures failRef
                        (match countAfter with
                         | some count =>
                             if count == 3 then []
                             else [s!"{label}: .http3 opened a socket: accepts {count} after, 3 before"]
                         | none => [s!"{label}: h1-only peer did not answer accept count after .http3"])
                      let closeNeg ← TransportLeanin.Client.Client.closeAsync clientNeg
                      let closeH2 ← TransportLeanin.Client.Client.closeAsync clientHttp2
                      let closeH1 ← TransportLeanin.Client.Client.closeAsync clientHttp1
                      let closeH3 ← TransportLeanin.Client.Client.closeAsync clientHttp3
                      let _ ← noteFailures failRef
                        (expectCloseNone s!"{label} close negotiate" closeNeg
                         ++ expectCloseNone s!"{label} close explicit http2" closeH2
                         ++ expectCloseNone s!"{label} close explicit http1" closeH1
                         ++ expectCloseNone s!"{label} close explicit http3" closeH3)
                      let closeH2Peer ← runUnpinnedIO driverPush
                        (peerH2.waitForExactLine "CLOSE 0")
                      let _ ← noteFailures failRef
                        (if closeH2Peer then [] else [s!"{label}: missing H2 peer CLOSE 0"])
                      for id in [0:3] do
                        let ok ← runUnpinnedIO driverPush
                          (peerH1.waitForExactLine s!"CLOSE {id}")
                        if !ok then
                          let _ ← noteFailures failRef
                            [s!"{label}: missing h1-only peer CLOSE {id}"]
                      let (_, linesH2) ← LeanIn.Task.Async.ofIO peerH2.finish
                      let (_, linesH1) ← LeanIn.Task.Async.ofIO peerH1.finish
                      let h1Paths := peerPaths linesH1
                      let _ ← noteFailures failRef
                        ((if pathsMatchSet ["/page/h2neg"] (peerPaths linesH2) then []
                          else [s!"{label}: H2 endpoint paths mismatch: {reprStr (peerPaths linesH2)}"])
                         ++ acceptCountFailures s!"{label} H2 endpoint" 1 linesH2
                         ++ (if peerAlpnOffered linesH2 == ["h2,http/1.1"]
                                && peerAlpnSelected linesH2 == ["h2"] then []
                             else [s!"{label}: H2 endpoint ALPN mismatch: offered {reprStr (peerAlpnOffered linesH2)} selected {reprStr (peerAlpnSelected linesH2)}"])
                         ++ (if peerHasPrefix "H1_FIRST_LINE " linesH2 then
                               [s!"{label}: H2 endpoint saw HTTP/1.1 application bytes"] else [])
                         ++ (if pathsMatchSet ["/page/h1neg", "/page/h1ctrl"] h1Paths then []
                             else [s!"{label}: h1-only endpoint paths mismatch: {reprStr h1Paths}"])
                         ++ acceptCountFailures s!"{label} h1-only endpoint" 3 linesH1
                         ++ (if peerAlpnOffered linesH1 == ["h2,http/1.1", "h2", "http/1.1"] then []
                             else [s!"{label}: h1-only ALPN offered mismatch: {reprStr (peerAlpnOffered linesH1)}"])
                         ++ (if peerAlpnSelected linesH1 == ["http/1.1", "none", "http/1.1"] then []
                             else [s!"{label}: h1-only ALPN selected mismatch: {reprStr (peerAlpnSelected linesH1)}"])
                         ++ (match peerValues "HANDSHAKE " linesH1 with
                             | ["ok", "failed", "ok"] => []
                             | other => [s!"{label}: h1-only handshake mismatch: {reprStr other}"])
                         ++ (if peerHasExact "APPBYTES 0" linesH1
                                && (linesH1.filter (· == "NO_REQUEST")).length == 1
                                && (linesH1.filter (· == "NO_PREFACE")).length == 1 then []
                             else [s!"{label}: failed-handshake zero-application-bytes logs missing"])
                         ++ (if h1Paths.contains "/page/noFallback" || h1Paths.contains "/page/h3" then
                               [s!"{label}: refused request reached the h1-only peer"]
                             else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures


/-! ## Row AE9 - async close, drain deadline, pooled refcount and controls -/

def runAE9Clean (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE9 clean close"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 16 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          -- Worker-lane IO Client.close returns typed .busy and leaves the client usable.
          let busyOut ← callOnWorker e 1 (pinnedAsync
            (LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.close client)))
          let _ ← checkCall failRef s!"{label} worker-lane IO close" busyOut
            (fun outcome => match outcome with
              | some err => if isBusyError err then []
                  else [s!"{label}: expected .busy error, got {reprStr err}"]
              | none => [s!"{label}: worker-lane IO close returned none"])
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/gate/active/tagActive") .awaitOnly with
          | .error failure =>
              let _ ← noteFailures failRef
                [s!"{label}: openStreamOn /gate/active/tagActive error {reprStr failure}"]
          | .ok handle => do
              let held ← runUnpinnedIO driverPush (peer.waitForPrefix "HELD active ")
              if !held then
                let _ ← noteFailures failRef [s!"{label}: peer did not log HELD active"]
              let activeTask ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.StreamHandle.awaitOn handle)
              let close1Task ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.Client.closeAsync client)
              let close2Task ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.Client.closeAsync client)
              let _ ← yieldOneRound
              let _ ← yieldOneRound
              let duringRun ← TransportLeanin.Client.Client.runOn client 1
                (requestFor peer.port "/page/duringClosing")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} new run while closing" isClosingFailure
                  "Failure.transport .closing" duringRun)
              let duringOpen ← TransportLeanin.Client.Client.openStreamOn client 1
                (requestFor peer.port "/page/duringClosing") .awaitOnly
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} new open while closing" isStreamClosing
                  ".stream (.transport .closing)" duringOpen)
              let buffered ← LeanIn.Task.Async.ofIO peer.lines
              let _ ← noteFailures failRef
                (if (peerPaths buffered).contains "/page/duringClosing" then
                   [s!"{label}: closing/new calls wrote to the peer"]
                 else [])
              let _ ← LeanIn.Task.Async.ofIO (peer.release "active")
              let awActive ← LeanIn.Task.Async.await activeTask
              let _ ← noteFailures failRef
                (expectStreamOkPattern s!"{label} active drains" 2 "tagActive" 4096 awActive)
              let close1 ← LeanIn.Task.Async.await close1Task
              let close2 ← LeanIn.Task.Async.await close2Task
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} concurrent closeAsync 1" close1
                 ++ expectCloseNone s!"{label} concurrent closeAsync 2" close2)
              let closed ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
              let _ ← noteFailures failRef
                (if closed then [] else [s!"{label}: missing CLOSE 0"])
              let again ← TransportLeanin.Client.Client.closeAsync client
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} second closeAsync" again)
              let postRun ← TransportLeanin.Client.Client.runOn client 1
                (requestFor peer.port "/page/postClose")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} post-close runOn" isClosedFailure
                  "Failure.transport .closed" postRun)
              let postOpen ← TransportLeanin.Client.Client.openStreamOn client 1
                (requestFor peer.port "/page/postClose")
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} post-close openStreamOn" isStreamClosedFailure
                  ".stream (.transport .closed)" postOpen)
          -- Unpinned IO Client.close returns none; second close none; post-close closed.
          match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
              (makeEmbedClientConfig certs.ca .negotiate 1 16 5000 8192) controls) with
          | .error err =>
              let _ ← noteFailures failRef [s!"{label}: Client2.new error {reprStr err}"]
          | .ok client2 => do
              let runOut ← TransportLeanin.Client.Client.runOn client2 0
                (requestFor peer.port "/page/unpinnedClose")
              let _ ← noteFailures failRef
                (expectRunOkPattern s!"{label} client2 run" 2 "unpinnedClose" 4096 runOut)
              let unpinned ← runUnpinnedIO driverPush
                (TransportLeanin.Client.Client.close client2)
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} unpinned IO close" unpinned)
              let unpinnedAgain ← runUnpinnedIO driverPush
                (TransportLeanin.Client.Client.close client2)
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} unpinned IO close second" unpinnedAgain)
              let closed2 ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 1")
              let _ ← noteFailures failRef
                (if closed2 then [] else [s!"{label}: missing CLOSE 1"])
              let post2 ← TransportLeanin.Client.Client.runOn client2 1
                (requestFor peer.port "/page/postClose")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} post-close client2" isClosedFailure
                  "Failure.transport .closed" post2)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            ((if pathsMatchSet ["/gate/active/tagActive", "/page/unpinnedClose"] (peerPaths lines) then []
              else [s!"{label}: expected paths [gate active, unpinnedClose], got {reprStr (peerPaths lines)}"])
             ++ acceptCountFailures label 2 lines
             ++ (if peerAlpnSelected lines == ["h2", "h2"] then []
                 else [s!"{label}: expected ALPN h2 twice, got {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasPrefix "H1_FIRST_LINE " lines then
                   [s!"{label}: unexpected HTTP/1.1 application bytes"] else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE9Drain (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE9 drain deadline"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let (controls, hc) ← LeanIn.Task.Async.ofIO (controlsWithClock e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 16 30 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          match ← TransportLeanin.Client.Client.openStreamOn client 1
              (requestFor peer.port "/gate/drain/tagDrain") .awaitOnly with
          | .error failure =>
              let _ ← noteFailures failRef
                [s!"{label}: openStreamOn /gate/drain/tagDrain error {reprStr failure}"]
          | .ok handle => do
              let held ← runUnpinnedIO driverPush (peer.waitForPrefix "HELD drain ")
              if !held then
                let _ ← noteFailures failRef [s!"{label}: peer did not log HELD drain"]
              let activeTask ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.StreamHandle.awaitOn handle)
              let closeTask ← LeanIn.Task.Async.spawn
                (TransportLeanin.Client.Client.closeAsync client)
              let _ ← yieldOneRound
              let _ ← yieldOneRound
              let _ ← yieldOneRound
              awaitHarnessPending hc 1000
              advanceHarnessPending hc 8 32
              let aw ← LeanIn.Task.Async.await activeTask
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} active drain deadline" isDrainDeadlineStream
                  ".stream (.transport .drainDeadline)" aw)
              let closeOut ← LeanIn.Task.Async.await closeTask
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} closeAsync after deadline" closeOut)
              let closed ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
              let _ ← noteFailures failRef
                (if closed then [] else [s!"{label}: missing CLOSE 0"])
              let again ← TransportLeanin.Client.Client.closeAsync client
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} second closeAsync" again)
              let post ← TransportLeanin.Client.Client.runOn client 1
                (requestFor peer.port "/page/postClose")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} post-close" isClosedFailure
                  "Failure.transport .closed" post)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            ((if pathsMatchSet ["/gate/drain/tagDrain"] (peerPaths lines) then []
              else [s!"{label}: expected only the gated path, got {reprStr (peerPaths lines)}"])
             ++ acceptCountFailures label 1 lines
             ++ (if peerAlpnSelected lines == ["h2"] then []
                 else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE9Pooled (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE9 pooled refcount"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      let pool ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.new e controls)
      let config := makeEmbedClientConfig certs.ca .negotiate 1 16 5000 8192 (pool := some pool)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client A new error {reprStr err}"]
      | .ok clientA =>
          match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e config controls) with
          | .error err =>
              let _ ← noteFailures failRef [s!"{label}: Client B new error {reprStr err}"]
          | .ok clientB => do
              let aOut ← TransportLeanin.Client.Client.runOn clientA 1
                (requestFor peer.port "/page/poolA")
              let _ ← noteFailures failRef
                (expectRunOkPattern s!"{label} poolA" 2 "poolA" 4096 aOut)
              let bOut ← TransportLeanin.Client.Client.runOn clientB 1
                (requestFor peer.port "/page/poolB")
              let _ ← noteFailures failRef
                (expectRunOkPattern s!"{label} poolB" 2 "poolB" 4096 bOut)
              let count1 ← runUnpinnedIO driverPush peer.acceptCountNow
              let _ ← noteFailures failRef
                (match count1 with
                 | some count => if count == 1 then []
                     else [s!"{label}: expected one shared connection, got {count}"]
                 | none => [s!"{label}: peer did not answer accept count"])
              let closeA ← TransportLeanin.Client.Client.closeAsync clientA
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} close client A" closeA)
              let cOut ← TransportLeanin.Client.Client.runOn clientB 1
                (requestFor peer.port "/page/poolC")
              let _ ← noteFailures failRef
                (expectRunOkPattern s!"{label} poolC after A close" 2 "poolC" 4096 cOut)
              let count2 ← runUnpinnedIO driverPush peer.acceptCountNow
              let _ ← noteFailures failRef
                (match count2 with
                 | some count => if count == 1 then []
                     else [s!"{label}: A close closed shared connection or reopened, got {count} accepts"]
                 | none => [s!"{label}: peer did not answer accept count after A close"])
              let closeB ← TransportLeanin.Client.Client.closeAsync clientB
              let _ ← noteFailures failRef
                (expectCloseNone s!"{label} close client B" closeB)
              let closed ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
              let _ ← noteFailures failRef
                (if closed then [] else [s!"{label}: pooled connection did not close after last ref"])
              let _ ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.OriginPool.close pool)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef
                ((if pathsMatchSet ["/page/poolA", "/page/poolB", "/page/poolC"] (peerPaths lines) then []
                  else [s!"{label}: pooled paths mismatch: {reprStr (peerPaths lines)}"])
                 ++ acceptCountFailures label 1 lines)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE9StandaloneAndStopped (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE9 standalone closeOn"
  let standaloneFailures ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      let config ← LeanIn.Task.Async.ofIO (makeStandaloneConfig certs.ca peer.port)
      match ← TransportLeanin.Client.Standalone.newOn e 1 config controls with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: newOn error {reprStr err}"]
      | .ok standalone => do
          let runOut ← TransportLeanin.Client.Standalone.runOn standalone 1
            (requestFor peer.port "/page/stOwn")
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} runOn owner" 2 "stOwn" 4096 runOut)
          let close1 ← TransportLeanin.Client.Standalone.closeOn standalone 1
          let _ ← noteFailures failRef
            (expectCloseOnOkNone s!"{label} closeOn owner" close1)
          let close2 ← TransportLeanin.Client.Standalone.closeOn standalone 1
          let _ ← noteFailures failRef
            (expectCloseOnOkNone s!"{label} closeOn owner second" close2)
          let postRun ← TransportLeanin.Client.Standalone.runOn standalone 1
            (requestFor peer.port "/page/postClose")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} post-close runOn" isClosedFailure
              "Failure.transport .closed" postRun)
          let closed ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
          let _ ← noteFailures failRef
            (if closed then [] else [s!"{label}: missing CLOSE 0"])
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            ((if pathsMatchSet ["/page/stOwn"] (peerPaths lines) then []
              else [s!"{label}: expected only /page/stOwn, got {reprStr (peerPaths lines)}"])
             ++ acceptCountFailures label 1 lines)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures
  -- Already-stopped executor: closeAsync and IO close return none.
  let stopLabel := "AE9 stopped executor close"
  let stopFailures ← do
    let eStop ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let eRunner ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controlsStop ← freshControlsIO eStop
    let configStop := makeEmbedClientConfig certs.ca .negotiate 1 16 5000 8192
    let clientStopOut ← TransportLeanin.Client.Client.new eStop configStop controlsStop
    let clientStopIOut ← TransportLeanin.Client.Client.new eStop configStop controlsStop
    match clientStopOut, clientStopIOut with
    | .error err, _ => pure [s!"{stopLabel}: Client.new error {reprStr err}"]
    | _, .error err => pure [s!"{stopLabel}: Client2.new error {reprStr err}"]
    | .ok clientStop, .ok clientStopI => do
        LeanIn.Sched.Executor.stop eStop
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async (List String) := do
          let out ← TransportLeanin.Client.Client.closeAsync clientStop
          let _ ← noteFailures failRef (expectCloseNone s!"{stopLabel} closeAsync" out)
          let ioOut ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.close clientStopI)
          let _ ← noteFailures failRef (expectCloseNone s!"{stopLabel} IO close" ioOut)
          LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
        try LeanIn.Runtime.runFresh eRunner driver
        catch error => pure [s!"{stopLabel}: driver threw: {error}"]
  pure (standaloneFailures ++ stopFailures)

def runAE9CloseFailure (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "AE9 close failure"
  withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 16 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let runOut ← TransportLeanin.Client.Client.runOn client 1
            (requestFor peer.port "/page/beforeFailure")
          let _ ← noteFailures failRef
            (expectRunOkPattern s!"{label} initial request" 2 "beforeFailure" 4096 runOut)
          let _ ← LeanIn.Task.Async.ofIO (peer.sendLine "STOP")
          let _ ← LeanIn.Task.Async.ofIO peer.finish
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef
            (match closeOut with
             | some _ => []
             | none => [s!"{label}: expected a typed close failure after peer loss, got none"])
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 2 driver
    pure failures

def runAE9 (exe : String) (certs : CertPaths) : IO (List String) := do
  let clean ← runAE9Clean exe certs
  let drain ← runAE9Drain exe certs
  let pooled ← runAE9Pooled exe certs
  let standalone ← runAE9StandaloneAndStopped exe certs
  let failure ← runAE9CloseFailure exe certs
  pure (clean ++ drain ++ pooled ++ standalone ++ failure)


/-! ## Row AE10 - shared-executor matrix diagnostic -/

def observeLine (workerCount maxConnections concurrency : Nat) (endpointMode : String)
    (accepted completed streamedBytes elapsedMs : Nat) (streamIds : List Nat) : IO Unit := do
  let idsText := if streamIds.isEmpty then "none"
    else String.intercalate "," (streamIds.map toString)
  IO.println s!"OBSERVE worker_count={workerCount} max_connections={maxConnections} concurrency={concurrency} endpoint_mode={endpointMode} accepted_connections={accepted} completed_requests={completed} streamed_bytes={streamedBytes} elapsed_ms={elapsedMs} stream_ids={idsText}"
  (← IO.getStdout).flush

def runMatrixH1Cell (exe : String) (certs : CertPaths)
    (workerCount maxConnections concurrency : Nat) : IO (List String) := do
  let label := s!"AE10 h1 workers={workerCount} max={maxConnections} conc={concurrency}"
  let startNs ← IO.monoNanosNow
  let accRef ← IO.mkRef (0 : Nat)
  let failures ← withPeer label exe (peerArgsTls certs "h1") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 workerCount
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate maxConnections 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let mut tasks : List
              (String × LeanIn.Task.Task
                (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) := []
          for i in [0:concurrency] do
            let tag := s!"mx{workerCount}-{maxConnections}-{concurrency}-{i}"
            let worker := i % workerCount
            let task ← LeanIn.Task.Async.spawn
              (TransportLeanin.Client.Client.runOn client worker
                (requestFor peer.port s!"/small/{tag}"))
            tasks := tasks ++ [(tag, task)]
          for (tag, task) in tasks do
            let out ← LeanIn.Task.Async.await task
            let _ ← noteFailures failRef
              (expectRunOkPattern s!"{label} /small/{tag}" 1 tag 4096 out)
          for w in [0:workerCount] do
            let tag := s!"mxr{workerCount}-{maxConnections}-{concurrency}-{w}"
            let out ← TransportLeanin.Client.Client.runOn client w
              (requestFor peer.port s!"/page/{tag}")
            let _ ← noteFailures failRef
              (expectRunOkPattern s!"{label} reuse /page/{tag}" 1 tag 4096 out)
          let accepted? ← runUnpinnedIO driverPush peer.acceptCountNow
          let accepted := accepted?.getD 0
          LeanIn.Task.Async.ofIO (accRef.set accepted)
          let _ ← noteFailures failRef
            (match accepted? with
             | some count =>
                 (if count == 0 then [s!"{label}: expected >= 1 accepted connection"]
                  else [])
                 ++ (if count <= maxConnections * workerCount then []
                     else [s!"{label}: accepted {count} exceeds bound {maxConnections * workerCount}"])
             | none => [s!"{label}: peer did not answer accept count"])
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          for id in [0:accepted] do
            let _ ← runUnpinnedIO driverPush (peer.waitForExactLine s!"CLOSE {id}")
            pure ()
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let expected :=
            (List.range concurrency).map (fun i => s!"/small/mx{workerCount}-{maxConnections}-{concurrency}-{i}")
            ++ (List.range workerCount).map (fun w => s!"/page/mxr{workerCount}-{maxConnections}-{concurrency}-{w}")
          let _ ← noteFailures failRef
            ((if pathsMatchSet expected (peerPaths lines) then []
              else [s!"{label}: paths mismatch: got {reprStr (peerPaths lines)}"])
             ++ (if (peerAlpnSelected lines).all (fun v => v == "http/1.1")
                    && (peerAlpnSelected lines).length == (peerAcceptLines lines).length then []
                 else [s!"{label}: ALPN mismatch {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasPrefix "PREFACE" lines then [s!"{label}: unexpected PREFACE"] else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, cellFailures) ← LeanIn.Runtime.runCarriers e workerCount driver
    pure cellFailures
  let accepted ← accRef.get
  let stopNs ← IO.monoNanosNow
  let elapsedMs := ((stopNs - startNs) / 1000000)
  observeLine workerCount maxConnections concurrency "h1" accepted
    (concurrency + workerCount) 0 elapsedMs []
  pure failures

def runMatrixH2Cell (exe : String) (certs : CertPaths)
    (workerCount concurrency : Nat) : IO (List String) := do
  let label := s!"AE10 h2 workers={workerCount} conc={concurrency}"
  let startNs ← IO.monoNanosNow
  let accRef ← IO.mkRef (0 : Nat)
  let idsRef ← IO.mkRef ([] : List Nat)
  let failures ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 workerCount
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 1 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let mut opened : List (OpenedStream × Nat) := []
          let mut expectedPaths : List String := []
          for i in [0:concurrency] do
            let tag := s!"mh{workerCount}-{concurrency}-{i}"
            let path := s!"/page/{tag}"
            let worker := i % workerCount
            expectedPaths := expectedPaths ++ [path]
            match ← TransportLeanin.Client.Client.openStreamOn client worker
                (requestFor peer.port path) .awaitOnly with
            | .error failure =>
                let _ ← noteFailures failRef
                  [s!"{label} openStreamOn {path} error {reprStr failure}"]
            | .ok handle => do
                let idOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handle
                let _ ← noteFailures failRef
                  (expectStreamIdSomeOdd s!"{label} streamIdOn? {path}" idOut)
                opened := opened ++ [(OpenedStream.mk tag path 0 handle
                  (streamIdNat? idOut), worker)]
          for (entry, _) in opened do
            let aw ← TransportLeanin.Client.StreamHandle.awaitOn entry.handle
            let _ ← noteFailures failRef
              (expectStreamOkPattern s!"{label} await {entry.path}" 2 entry.tag 4096 aw)
          let accepted? ← runUnpinnedIO driverPush peer.acceptCountNow
          let accepted := accepted?.getD 0
          LeanIn.Task.Async.ofIO (accRef.set accepted)
          let expectedAccepted := min concurrency workerCount
          let _ ← noteFailures failRef
            (match accepted? with
             | some count =>
                 if count == expectedAccepted then []
                 else [s!"{label}: expected {expectedAccepted} accepted connections, got {count}"]
             | none => [s!"{label}: peer did not answer accept count"])
          let ids := opened.filterMap fun pair => pair.1.id?
          LeanIn.Task.Async.ofIO (idsRef.set ids)
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          for id in [0:accepted] do
            let _ ← runUnpinnedIO driverPush (peer.waitForExactLine s!"CLOSE {id}")
            pure ()
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let mut bindingFailures : List String := []
          let mut workerConns : List (Nat × Nat) := []
          for (entry, worker) in opened do
            match entry.id?, requestConnStreamForPath? requests entry.path with
            | some id, some (conn, stream) =>
                if stream != id then
                  bindingFailures := bindingFailures
                    ++ [s!"{label} {entry.path}: handle id {id} != peer stream {stream}"]
                match workerConns.find? (fun pair => pair.1 == worker) with
                | some (_, knownConn) =>
                    if knownConn != conn then
                      bindingFailures := bindingFailures
                        ++ [s!"{label} worker {worker}: requests on connections {knownConn} and {conn}"]
                | none => workerConns := workerConns ++ [(worker, conn)]
            | none, _ => bindingFailures := bindingFailures
                ++ [s!"{label} {entry.path}: missing stream id"]
            | _, none => bindingFailures := bindingFailures
                ++ [s!"{label} {entry.path}: peer did not log request"]
          let _ ← noteFailures failRef
            (bindingFailures
             ++ (if pathsMatchSet expectedPaths (peerPaths lines) then []
                 else [s!"{label}: paths mismatch: got {reprStr (peerPaths lines)}"])
             ++ (if workerConns.length == expectedAccepted then []
                 else [s!"{label}: expected {expectedAccepted} worker connections, saw {workerConns.length}"])
             ++ (if (peerAlpnSelected lines).all (fun v => v == "h2")
                    && (peerAlpnSelected lines).length == accepted then []
                 else [s!"{label}: ALPN mismatch {reprStr (peerAlpnSelected lines)}"])
             ++ (if peerHasExact "PREFACE" lines then [] else [s!"{label}: missing PREFACE"])
             ++ (if peerHasPrefix "H1_FIRST_LINE " lines then
                   [s!"{label}: unexpected HTTP/1.1 bytes"] else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, cellFailures) ← LeanIn.Runtime.runCarriers e workerCount driver
    pure cellFailures
  let accepted ← accRef.get
  let ids ← idsRef.get
  let stopNs ← IO.monoNanosNow
  let elapsedMs := ((stopNs - startNs) / 1000000)
  observeLine workerCount 1 concurrency "h2" accepted concurrency 0 elapsedMs ids
  pure failures

def runMatrixLarge (exe : String) (certs : CertPaths)
    (endpointMode : String) (mib : Nat) : IO (List String) := do
  let label := s!"AE10 large {endpointMode} {mib}MiB"
  let startNs ← IO.monoNanosNow
  let bytesRef ← IO.mkRef (0 : Nat)
  let idRef ← IO.mkRef ([] : List Nat)
  let failures ← withPeer label exe (peerArgsTls certs endpointMode) fun peer => do
    let expectedMajor := if endpointMode == "h1" then 1 else 2
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let driverPush := pinnedPushTo e 0
      let controls ← LeanIn.Task.Async.ofIO (freshControlsIO e)
      match ← LeanIn.Task.Async.ofIO (TransportLeanin.Client.Client.new e
          (makeEmbedClientConfig certs.ca .negotiate 4 64 5000 8192) controls) with
      | .error err =>
          let _ ← noteFailures failRef [s!"{label}: Client.new error {reprStr err}"]
      | .ok client => do
          let length := mib * 1048576
          let tag := s!"mxbig{mib}"
          let path := s!"/large/{mib}/{tag}"
          match ← TransportLeanin.Client.Client.openStreamOn client 0
              (requestFor peer.port path) .streaming
              (options := { retainBody := false, maxBodyBytes := some (length + 4096) }) with
          | .error failure =>
              let _ ← noteFailures failRef [s!"{label}: openStreamOn error {reprStr failure}"]
          | .ok handle => do
              let idOut ← TransportLeanin.Client.StreamHandle.streamIdOn? handle
              LeanIn.Task.Async.ofIO (idRef.set (match streamIdNat? idOut with
                | some id => [id] | none => []))
              let (streamFailures, streamed) ← consumeStreaming
                s!"{label} {path}" expectedMajor tag length false handle
              LeanIn.Task.Async.ofIO (bytesRef.set streamed)
              let _ ← noteFailures failRef
                (streamFailures ++ (if streamed == length then []
                  else [s!"{label}: expected {length} streamed bytes, got {streamed}"]))
          let closeOut ← TransportLeanin.Client.Client.closeAsync client
          let _ ← noteFailures failRef (expectCloseNone s!"{label} closeAsync" closeOut)
          let closed ← runUnpinnedIO driverPush (peer.waitForExactLine "CLOSE 0")
          let _ ← noteFailures failRef (if closed then [] else [s!"{label}: missing CLOSE 0"])
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            ((if pathsMatchSet [s!"/large/{mib}/{tag}"] (peerPaths lines) then []
              else [s!"{label}: paths mismatch {reprStr (peerPaths lines)}"])
             ++ acceptCountFailures label 1 lines
             ++ (if peerAlpnSelected lines == [if endpointMode == "h1" then "http/1.1" else "h2"] then []
                 else [s!"{label}: ALPN mismatch {reprStr (peerAlpnSelected lines)}"])
             ++ (if endpointMode == "h2" && !peerHasExact "PREFACE" lines then
                   [s!"{label}: missing PREFACE"] else [])
             ++ (if endpointMode == "h1" && peerHasPrefix "PREFACE" lines then
                   [s!"{label}: unexpected PREFACE"] else []))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, cellFailures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure cellFailures
  let bytes ← bytesRef.get
  let ids ← idRef.get
  let stopNs ← IO.monoNanosNow
  let elapsedMs := ((stopNs - startNs) / 1000000)
  observeLine 1 (if endpointMode == "h1" then 4 else 1) 1 endpointMode 1 1 bytes elapsedMs ids
  pure failures

def runAE10 (exe : String) (certs : CertPaths) : IO (List String) := do
  let mut failures : List String := []
  -- Worker-count coverage on H1 and H2 endpoints.
  for wc in [1, 2, 4, 8] do
    failures := failures ++ (← runMatrixH1Cell exe certs wc 4 8)
  for wc in [1, 2, 8] do
    failures := failures ++ (← runMatrixH2Cell exe certs wc 2)
  -- Full H1 maxConnections x concurrency cross product on 4 workers.
  for m in [1, 2, 4, 8] do
    for c in [8, 16, 32] do
      failures := failures ++ (← runMatrixH1Cell exe certs 4 m c)
  -- H2 multiplex concurrency 2/4/8 on 4 workers.
  for c in [2, 4, 8] do
    failures := failures ++ (← runMatrixH2Cell exe certs 4 c)
  -- Representative large non-retaining cells: 16 MiB on H1, 64 MiB on H2.
  failures := failures ++ (← runMatrixLarge exe certs "h1" 16)
  failures := failures ++ (← runMatrixLarge exe certs "h2" 64)
  -- Mixed run diagnostic.
  let mixedStart ← IO.monoNanosNow
  let (mixedFailures, obs) ← runAE7Cell exe certs 4
  failures := failures ++ mixedFailures
  let mixedStop ← IO.monoNanosNow
  let mixedMs := ((mixedStop - mixedStart) / 1000000)
  observeLine 4 4 16 "mixed" (obs.acceptedH1 + obs.acceptedH2) obs.completed
    obs.streamedBytes mixedMs obs.streamIds
  pure failures

/-! ## Entrypoint -/

def absolutePath (path : String) : Bool :=
  path.startsWith "/"

def run (_args : List String) : IO UInt32 := do
  let setupFailure (detail : String) : IO UInt32 := do
    IO.println s!"FAIL setup: {detail}"
    pure 1
  let peerEnv? ← IO.getEnv "TRANSPORT_LEANIN_ASYNC_PEER"
  match peerEnv? with
  | none =>
      setupFailure "TRANSPORT_LEANIN_ASYNC_PEER must name the compiled loopback peer executable"
  | some exe =>
      if !absolutePath exe then
        setupFailure s!"TRANSPORT_LEANIN_ASYNC_PEER must be an absolute path, got {reprStr exe}"
      else if !(← System.FilePath.pathExists exe) then
        setupFailure s!"the loopback peer executable is missing at {exe}"
      else do
        let certsEnv? ← IO.getEnv "TRANSPORT_LEANIN_ASYNC_CERTS"
        match certsEnv? with
        | none =>
            setupFailure
              "TRANSPORT_LEANIN_ASYNC_CERTS must name a writable certificate directory outside the repository"
        | some certsDir =>
            if !absolutePath certsDir then
              setupFailure s!"TRANSPORT_LEANIN_ASYNC_CERTS must be an absolute path, got {reprStr certsDir}"
            else if !(← System.FilePath.pathExists certsDir) then
              setupFailure s!"the certificate directory is missing at {certsDir}"
            else do
              let certs? ←
                try
                  pure (some (← generateCertificates certsDir))
                catch error => do
                  IO.println s!"FAIL setup: certificate generation failed: {error}"
                  pure none
              match certs? with
              | none => pure 1
              | some certs => do
                  let rows : List (String × IO (List String)) := [
                    ("AE1 async-embed-placement-api", runAE1 exe certs),
                    ("AE2 async-embed-standalone-on", runAE2 exe certs),
                    ("AE3 async-embed-stream-owner-lane", runAE3 exe certs),
                    ("AE4 async-embed-h1-pool-sizing", runAE4 exe certs),
                    ("AE5 async-embed-h2-multiplex", runAE5 exe certs),
                    ("AE6 async-embed-stream-signals-reset-goaway", runAE6 exe certs),
                    ("AE7 async-embed-mixed-nonblocking", runAE7 exe certs),
                    ("AE8 async-embed-negotiate-per-endpoint", runAE8 exe certs),
                    ("AE9 async-embed-close-async", runAE9 exe certs),
                    ("AE10 async-embed-shared-matrix-diagnostic", runAE10 exe certs)]
                  let mut allPassed := true
                  for (id, action) in rows do
                    let failures ←
                      try action
                      catch error => pure [s!"the row threw: {error}"]
                    let passed ← finishRow id failures
                    if !passed then allPassed := false
                  if allPassed then
                    IO.println "async-embed contract: all rows passed"
                    pure 0
                  else
                    IO.println "async-embed contract: one or more rows failed"
                    pure 1

end TransportLeaninAsyncEmbedContract

open TransportLeaninAsyncEmbedContract

def main (args : List String) : IO UInt32 :=
  TransportLeaninAsyncEmbedContract.run args
