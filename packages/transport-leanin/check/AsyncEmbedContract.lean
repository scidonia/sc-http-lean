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

  Run from the package directory after compiling the peer outside the repository:
    cc -O2 -std=c11 -Wall -Wextra -pthread -o <tmp>/async-embed-peer check/AsyncEmbedPeer.c \
      -lssl -lcrypto
    TRANSPORT_LEANIN_ASYNC_PEER=<tmp>/async-embed-peer \
    TRANSPORT_LEANIN_ASYNC_CERTS=<tmp>/certificates \
      lake exe transport-leanin-async-embed-contract
-/
import Http.Client.Config
import Http.Client.Profile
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
                  let mut fuel := 128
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
                    ("AE3 async-embed-stream-owner-lane", runAE3 exe certs)]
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
