/-
  Loopback behavior contract for verified-TLS HTTP/2 on the public `TransportLeanin.Client`
  facade and the pure `TransportLeanin.Negotiation` seam.

  Actor: Lean caller tasks on a one- or two-worker `LeanIn.Runtime.Executor` with carriers,
  driving the public `Standalone`, `Client`, `OriginPool`, `StreamHandle` and `Negotiation`
  values; the wire actor is the check-owned `TlsH2Peer` process compiled from `TlsH2Peer.c`.

  Boundary: public facade calls and typed returns (`Http.Session.Failure`,
  `StreamPolicyFailure`, `TransportLeanin.Client.Error`, `TransportLeanin.Error`, `Tls.Error`), the pure plan
  values, and the peer's accepted-connection/close records, ALPN selection, decrypted HTTP/1.1 or
  HTTP/2 request observations, and exit status. No connection state, lane, mutex, latch, queue,
  TLS setup field or backend constructor is named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `tls-h2-standalone-multiplex-reuse`: one `Standalone` multiplexes three concurrent and one
    sequential request over one verified TLS HTTP/2 connection.
  * `tls-h2-standalone-independence`: two `Standalone`s keep independent connections; closing
    one does not disturb the other.
  * `tls-h2-client-multiplex-reuse`: one two-worker `Client` opens one connection per worker,
    multiplexes the worker's requests, closes both connections, and refuses post-close work.
  * `tls-h2-originpool-shared-refcount-key`: two pooled `Client`s share one connection, closing
    one keeps it open for the other, the last close closes it, a distinct CA path opens a
    second connection, and a closed pool refuses new clients.
  * `tls-h2-alpn-refusal-no-fallback`: unoffered `http/1.1`/`h3` selections fail the handshake
    and an absent selection reports `unsupportedAlpn "none"`, with zero application bytes and a
    live `serve-h2` control in the same run.
  * `tls-h2-certificate-refusals`: trusted control succeeds; untrusted CA, hostname mismatch and
    zero read geometry refuse with their exact classes and no application bytes.
  * `tls-h2-reset-goaway-scoping-reuse`: a peer reset scopes to its stream while the sibling and
    a later request complete on the same connection; a GOAWAY marks its above-last stream
    unprocessed and a fresh request opens a replacement connection after the first closes.
  * `tls-h2-flow-control-zero-window`: a 3072-octet source upload waits for peer credit and
    completes byte-equal under a zero initial stream window.
  * `tls-h2-cancel-deadline-scoping`: handle cancel and deadline each reset only their own stream
    with CANCEL while the sibling completes.
  * `tls-h2-truncation-connection-loss`: a peer end without close_notify is connection loss on
    both stream and buffered routes, beside a clean close_notify control.
  * `tls-negotiation-capabilities-plan`: the pure negotiation capabilities, plans, configure and
    prepare values, including preserved cleartext/H1 refusals.
  * `tls-h1-preserved-http1`: explicit HTTPS `.http1` keeps the HTTP/1.1 TLS route, ALPN
    `["http/1.1"]` and its untrusted-CA refusal.
  * `h2c-cleartext-preserved`: cleartext `.negotiate` and `.http2` keep the h2c route.
  * `tls-h2-non-retaining-streaming`: verified TLS ALPN `h2` non-retaining `.streaming`
    (`options := { retainBody := false }`) over `/nr-events`, `/nr-reuse` and the default
    retaining `/nr-retain` control on one connection, plus non-retaining cancel, deadline and
    peer-reset scoping with a sibling and a later reuse request; empty-body metadata awaits,
    exact event order, no client RST for a reset stream and no HTTP/1.1 fallback.
  * `adaptive-negotiate-h2-selected`: HTTPS `.negotiate` performs one verified TLS handshake
    offering ALPN `["h2","http/1.1"]`, the peer selects `h2`, and three concurrent plus one
    sequential request are multiplexed on connection 0 with version major 2 and no HTTP/1.1
    first line.
  * `adaptive-negotiate-h1-selected`: HTTPS `.negotiate` offers `["h2","http/1.1"]`, the peer
    prefers `http/1.1`, and two sequential requests reuse the single seeded HTTP/1.1 connection.
  * `adaptive-negotiate-no-alpn-h1`: HTTPS `.negotiate` offers `["h2","http/1.1"]`, the peer
    selects no ALPN, and the request is served as HTTP/1.1 over one connection.
  * `adaptive-negotiate-alpn-unsupported`: an unoffered server ALPN selection fails the
    adaptive handshake typed, explicit `.http2` keeps `unsupportedAlpn "none"` for an absent
    selection and the handshake failure for an unoffered selection, all with zero application
    bytes.
  * `adaptive-explicit-preserved`: explicit HTTPS `.http2`, explicit HTTPS `.http1` and cleartext
    `.negotiate` h2c keep their routes and peer ALPN/request observations.
  * `adaptive-cert-refusal-preserved`: untrusted-CA and hostname-mismatch refusals keep their
    typed classes and zero application bytes on adaptive `.negotiate` and explicit `.http1`.
  * `adaptive-client-worker-cache`: a two-worker `Client` caches the adaptive selection per
    worker, worker 0 multiplexes H2 while worker 1 reuses HTTP/1.1, and close refuses post-close
    work.
  * `adaptive-originpool-shared-decision`: two pooled `Client`s share one adaptive selection on
    one connection, a distinct pool key opens a second connection, and close/refcount/pool close
    stay intact.
  * `adaptive-h2-sse-multiplex`: a non-retaining SSE stream delivers 1100 ordered data events,
    trailers and end while a sibling request and a later request share the same H2 connection.
  * `adaptive-h2-goaway-loss-replacement`: a GOAWAY marks a stream above last-stream-id
    unprocessed and a fresh request opens an H2-only replacement; connection loss without
    close_notify is typed and a later request opens an H2-only replacement that is reused.
  * `adaptive-h2-reset-cancel-deadline`: peer reset, handle cancel and deadline each scope to
    their own stream while the sibling completes on the same adaptive H2 connection.
  * `adaptive-h1-pool-sizing`: an adaptive H1 selection grows to its `maxConnections` bound,
    serves a gated request beside a second connection, refuses `.duplex`/`.subscription` typed,
    and bounds its FIFO pending queue with typed `busy`.
  * `adaptive-h1-streaming-abandon`: adaptive H1 streaming retains or drops a chunked body by
    `retainBody`, and a cancelled partial response closes its carrier and opens a new connection.
  * `adaptive-close-idempotent-drain`: close during negotiation settles the waiter and is
    idempotent, and close with a zero drain deadline fails a held stream typed without hanging.
  * `adaptive-tls-refusals`: adaptive certificate/hostname refusals, zero read geometry, a
    truncated H2 response and a clean close keep their typed outcomes and ALPN observations.

  Run from the package directory with the peer executable and a writable certificate directory
  passed through the environment:
    lake build transport-leanin-tls-h2-client-contract &&
    TRANSPORT_LEANIN_TLS_PEER=<peer> TRANSPORT_LEANIN_CERTS=<dir> \
      lake exe transport-leanin-tls-h2-client-contract
-/
import TransportLeanin
import TransportLeanin.Client
import TransportLeanin.Negotiation
import Http.Client.Config
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace TlsH2ClientContract

/-! ## Reporting and response assertions -/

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

def responseFailures (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray) (response : Response) : List String :=
  (if response.status.code != expectedStatus then
    [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
   else [])
  ++ (if response.version.major != expectedMajor then
    [s!"{label}: expected HTTP version major {expectedMajor}, got {response.version.major}"]
   else [])
  ++ (if response.body != expectedBody then
    [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
   else [])

def expectRunOk (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) : List String :=
  match outcome with
  | .ok response => responseFailures label expectedStatus expectedMajor expectedBody response
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} major {expectedMajor} body {describeBytes expectedBody}, got error {reprStr failure}"]

def expectStreamOk (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) : List String :=
  match outcome with
  | .ok response => responseFailures label expectedStatus expectedMajor expectedBody response
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} major {expectedMajor} body {describeBytes expectedBody}, got error {reprStr failure}"]

def expectRunFailure (label : String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String)
    (outcome : Except (Http.Session.Failure TransportLeanin.Client.Error) Response) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok response =>
      [s!"{label}: expected {detail}, got response status {response.status.code} body {describeBytes response.body}"]

def expectStreamFailure {α : Type} (label : String)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool) (detail : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) α) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) : List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {reprStr failure}"]

def tlsHeaderPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def tlsHeadersEqual (expected : List (String × String)) (headers : Array Header) : Bool :=
  tlsHeaderPairs headers == expected

def tlsBytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def describeTlsStreamEvent : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major}, headers={reprStr (tlsHeaderPairs response.headers)})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (tlsHeaderPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) =>
      s!"piece.trailers({reprStr (tlsHeaderPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def expectTlsHeadEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 2 then
          [s!"{label}: expected head version major 2, got {response.version.major}"]
         else [])
      ++ (if !tlsHeadersEqual expectedHeaders response.headers then
          [s!"{label}: expected head headers {reprStr expectedHeaders}, got {reprStr (tlsHeaderPairs response.headers)}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeTlsStreamEvent event}"]
  | .error failure => [s!"{label}: expected head event, got error {reprStr failure}"]

def expectTlsDataEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if tlsBytesEqual expected bytes then []
      else [s!"{label}: expected data {describeBytes expected}, got {describeBytes bytes}"]
  | .ok event => [s!"{label}: expected data event, got {describeTlsStreamEvent event}"]
  | .error failure => [s!"{label}: expected data event, got error {reprStr failure}"]

def expectTlsTrailersEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.trailers fields)) =>
      if tlsHeadersEqual expected fields then []
      else [s!"{label}: expected trailers {reprStr expected}, got {reprStr (tlsHeaderPairs fields)}"]
  | .ok event => [s!"{label}: expected trailers event, got {describeTlsStreamEvent event}"]
  | .error failure => [s!"{label}: expected trailers event, got error {reprStr failure}"]

def expectTlsEndEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some .end) => []
  | .ok event => [s!"{label}: expected end event, got {describeTlsStreamEvent event}"]
  | .error failure => [s!"{label}: expected end event, got error {reprStr failure}"]

def expectTlsNextNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok event => [s!"{label}: expected .ok none, got {describeTlsStreamEvent event}"]
  | .error failure => [s!"{label}: expected .ok none, got error {reprStr failure}"]

def expectTlsAwaitEmptyBody (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 2 then
        [s!"{label}: expected response version major 2, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !tlsHeadersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (tlsHeaderPairs response.headers)}"]
         else [])
      ++ (if !tlsHeadersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (tlsHeaderPairs response.trailers)}"]
         else [])
      ++ (if response.body.size != 0 then
          [s!"{label}: expected an empty body, got {describeBytes response.body}"]
         else [])
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} with an empty body, got error {reprStr failure}"]

def expectTlsAwaitCached (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (first second : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  expectTlsAwaitEmptyBody s!"{label} first" expectedStatus expectedHeaders expectedTrailers first
    ++ expectTlsAwaitEmptyBody s!"{label} repeated" expectedStatus expectedHeaders
         expectedTrailers second

def expectTlsAwaitRetained (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 2 then
        [s!"{label}: expected response version major 2, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !tlsHeadersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (tlsHeaderPairs response.headers)}"]
         else [])
      ++ (if !tlsBytesEqual expectedBody response.body then
          [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
         else [])
      ++ (if !tlsHeadersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (tlsHeaderPairs response.trailers)}"]
         else [])
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {reprStr failure}"]
def expectStandaloneCloseNone (label : String)
    (outcome : Except TransportLeanin.Client.Error (Option TransportLeanin.Client.Error)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some error) => [s!"{label}: expected .ok none, got .ok (some {reprStr error})"]
  | .error error => [s!"{label}: expected .ok none, got .error {reprStr error}"]

def expectClientCloseNone (label : String) (outcome : Option TransportLeanin.Client.Error) : List String :=
  match outcome with
  | none => []
  | some error => [s!"{label}: expected none, got some {reprStr error}"]

def isClosedFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closed => true
  | _ => false

def isTlsHandshakeFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.tlsFailed .handshake)) => true
  | _ => false

def isUnsupportedAlpnNone : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.unsupportedAlpn "none")) => true
  | _ => false

def isUntrustedCaFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.tlsFailed .untrustedCa)) => true
  | _ => false

def isHostnameMismatchFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport (.tlsFailed .hostnameMismatch)) => true
  | _ => false

def isInvalidRecvChunkFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.transport .invalidRecvChunkSize) => true
  | _ => false

def isConnectionLostFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.connectionLost detail) => !detail.isEmpty
  | _ => false

def isConnectionLostStream :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport (.connectionLost detail)) => !detail.isEmpty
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

def isCancelledStream : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.cancelled) => true
  | _ => false

def isDeadlineStream : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.deadline) => true
  | _ => false

def expectH1HeadEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 1 then
          [s!"{label}: expected head version major 1, got {response.version.major}"]
         else [])
      ++ (if !tlsHeadersEqual expectedHeaders response.headers then
          [s!"{label}: expected head headers {reprStr expectedHeaders}, got {reprStr (tlsHeaderPairs response.headers)}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeTlsStreamEvent event}"]
  | .error failure => [s!"{label}: expected head event, got error {reprStr failure}"]

def expectH1DataEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  expectTlsDataEvent label outcome expected

def readH1ChunkedData (label : String) (handle : StreamHandle) :
    LeanIn.Task.Async
      (List String × Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option Http.Session.StreamEvent)) := do
  let mut acc : List UInt8 := []
  let mut failures : List String := []
  let mut stopOut :
      Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
        (Option Http.Session.StreamEvent) := .ok none
  let mut stopped := false
  let mut count := 0
  while !stopped && count < 8 do
    let ev ← StreamHandle.next? handle
    match ev with
    | .ok (some (.data bytes)) =>
        if bytes.size == 0 then
          failures := failures ++ [s!"{label}: empty data event"]
          stopOut := ev
          stopped := true
        else
          acc := acc ++ bytes.toList
          count := count + 1
    | _ =>
        stopOut := ev
        stopped := true
  if !stopped then
    failures := failures ++ [s!"{label}: did not reach a non-data event within 8 data events"]
  if acc.isEmpty then
    failures := failures ++ [s!"{label}: no data bytes before stopping event"]
  else if acc != "alphabeta".toUTF8.toList then
    failures := failures ++
      [s!"{label}: expected data {describeBytes "alphabeta".toUTF8}, got {describeBytes (ByteArray.mk acc.toArray)}"]
  pure (failures, stopOut)

def expectH1TrailersEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent))
    (expected : List (String × String)) : List String :=
  expectTlsTrailersEvent label outcome expected

def expectH1EndEvent (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  expectTlsEndEvent label outcome

def expectH1NextNone (label : String)
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option Http.Session.StreamEvent)) : List String :=
  expectTlsNextNone label outcome

def expectH1AwaitEmpty (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedTrailers : List (String × String))
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 1 then
        [s!"{label}: expected response version major 1, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !tlsHeadersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (tlsHeaderPairs response.headers)}"]
         else [])
      ++ (if !tlsHeadersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (tlsHeaderPairs response.trailers)}"]
         else [])
      ++ (if response.body.size != 0 then
          [s!"{label}: expected an empty body, got {describeBytes response.body}"]
         else [])
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} with an empty body, got error {reprStr failure}"]

def expectH1AwaitRetained (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Response) :
    List String :=
  match outcome with
  | .ok response =>
      (if response.version.major != 1 then
        [s!"{label}: expected response version major 1, got {response.version.major}"]
       else [])
      ++ (if response.status.code != expectedStatus then
          [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
         else [])
      ++ (if !tlsHeadersEqual expectedHeaders response.headers then
          [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (tlsHeaderPairs response.headers)}"]
         else [])
      ++ (if !tlsBytesEqual expectedBody response.body then
          [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
         else [])
      ++ (if !tlsHeadersEqual expectedTrailers response.trailers then
          [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (tlsHeaderPairs response.trailers)}"]
         else [])
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {reprStr failure}"]

def isBusyFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport (.busy _) => true
  | _ => false

def isClosingFailure : Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closing => true
  | _ => false

def isDrainDeadlineStream :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .stream (.transport .drainDeadline) => true
  | _ => false

def isUnsupportedKindRefusal (kind : Http.Session.StreamKind) :
    Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool
  | .refusal (.unsupportedKind k) => k == kind
  | _ => false

def isCloseDuringNegotiationFailure :
    Http.Session.Failure TransportLeanin.Client.Error → Bool
  | .transport .closed => true
  | .transport .closing => true
  | .transport (.connectionLost detail) => !detail.isEmpty
  | _ => false

/-! ## Peer process driver -/

structure Peer where
  port : Nat
  /-- Ask the peer for its current accepted-connection count and return the number, or `none`
  when the peer did not answer. Lines printed before the answer stay buffered for `finish`. -/
  acceptCountNow : IO (Option Nat)
  /-- Write one control line to the peer's stdin and flush; return `false` if the pipe is closed. -/
  sendLine : String → IO Bool
  /-- Consume buffered lines and then peer stdout lines until the exact line arrives, preserving
  every other line in order for `finish`; return `false` on end of file. -/
  waitForExactLine : String → IO Bool
  /-- Stop accepting, let the peer exit, and return its exit code with every observation line in
  order. Idempotent. -/
  finish : IO (UInt32 × List String)
  /-- Kill the peer if it is still running and reap it. -/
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
                  let bufferedRef ← IO.mkRef ([] : List String)
                  let mut answer : Option Nat := none
                  let mut fuel := 64
                  while fuel > 0 && answer.isNone do
                    fuel := fuel - 1
                    match ← readLine? with
                    | none => fuel := 0
                    | some line =>
                        if line.startsWith "ACCEPT_COUNT " then
                          answer := (line.dropPrefix? "ACCEPT_COUNT ").bind fun text =>
                            text.toString.trimAscii.toString.toNat?
                        else do
                          let current ← bufferedRef.get
                          bufferedRef.set (line :: current)
                  let buffered ← bufferedRef.get
                  let previous ← pending.get
                  pending.set (previous ++ buffered.reverse)
                  pure answer
          let waitForExactLine (target : String) : IO Bool := do
            let buffered ← pending.get
            if buffered.contains target then
              pure true
            else do
              let mut found := false
              let mut eof := false
              while !found && !eof do
                match ← readLine? with
                | some line => do
                    let current ← pending.get
                    pending.set (current ++ [line])
                    if line == target then
                      found := true
                | none => eof := true
              pure found
          pure { port := port, acceptCountNow := acceptCountNow, sendLine := sendLine,
                 waitForExactLine := waitForExactLine, finish := finish, stop := stop }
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
      let collected? ← if bodyFailures.isEmpty then pure (some (← peer.finish)) else pure none
      match collected? with
      | none =>
          peer.stop
          pure bodyFailures
      | some (code, lines) =>
          let exitFailures :=
            (if code != 0 then
              [s!"the peer exited {code}: {String.intercalate " | " (lines.take 8)}"]
             else [])
            ++ (if code == 0 && !(lines.contains "DONE") then
                  ["the peer exited 0 without a DONE line"]
                else [])
          pure (bodyFailures ++ exitFailures)

/-! ## Peer observation parsing -/

def peerValues (start : String) (lines : List String) : List String :=
  lines.filterMap fun line =>
    match line.dropPrefix? start with
    | some value => some value.toString.trimAscii.toString
    | none => none

def peerHasExact (line : String) (lines : List String) : Bool :=
  lines.contains line

def peerAcceptLines (lines : List String) : List String :=
  lines.filter fun line => line.startsWith "ACCEPT "

def peerAlpnOffered (lines : List String) : List String :=
  peerValues "ALPN OFFERED " lines

def peerAlpnSelected (lines : List String) : List String :=
  peerValues "ALPN SELECTED " lines

def peerHandshake (lines : List String) : List String :=
  peerValues "HANDSHAKE " lines

def peerAppBytes (lines : List String) : List Nat :=
  (peerValues "APPBYTES " lines).filterMap String.toNat?

def peerHasPositiveAppBytes (lines : List String) : Bool :=
  (peerAppBytes lines).any fun count => count > 0

def peerAppBytesAllZero (lines : List String) : Bool :=
  let counts := peerAppBytes lines
  !counts.isEmpty && counts.all (fun count => count == 0)

def parseRequestLine (line : String) : Option (Nat × Nat × String) :=
  match line.splitOn " " with
  | ["REQUEST", connText, streamText, path] =>
      match connText.toNat?, streamText.toNat? with
      | some conn, some stream => some (conn, stream, path)
      | _, _ => none
  | _ => none

def peerRequests (lines : List String) : List (Nat × Nat × String) :=
  lines.filterMap parseRequestLine

def requestForPath? (requests : List (Nat × Nat × String)) (path : String) :
    Option (Nat × Nat × String) :=
  requests.find? fun entry => entry.2.2 == path

def requestStreamForPath? (requests : List (Nat × Nat × String)) (path : String) :
    Option Nat :=
  match requestForPath? requests path with
  | some (_, stream, _) => some stream
  | none => none

def requestConnForPath? (requests : List (Nat × Nat × String)) (path : String) :
    Option Nat :=
  match requestForPath? requests path with
  | some (conn, _, _) => some conn
  | none => none

def requestsForPath (requests : List (Nat × Nat × String)) (path : String) :
    List (Nat × Nat × String) :=
  requests.filter fun entry => entry.2.2 == path

def isPositiveOdd (id : Nat) : Bool :=
  id > 0 && id % 2 == 1

def streamIdNat?
    (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32)) : Option Nat :=
  match outcome with
  | .ok (some id) => some id.toNat
  | _ => none

def pathBindingFailures (label : String) (requests : List (Nat × Nat × String))
    (bindings : List (String × Option Nat)) : List String :=
  bindings.flatMap fun (path, id) =>
    match id, requestStreamForPath? requests path with
    | some localId, some remote =>
        if localId == remote then []
        else [s!"{label}: handle stream id {localId} for {path} differs from peer HEADERS id {remote}"]
    | _, _ => [s!"{label}: missing stream id binding for {path}"]

def streamIdPairFailures (label : String)
    (aId? bId? : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
      (Option UInt32))
    (streamA streamB streamAfter : Option Nat) : List String :=
  match streamIdNat? aId?, streamIdNat? bId? with
  | some an, some bn =>
      (if streamA == some an && streamB == some bn then []
       else [s!"{label}: handle ids {an}/{bn} differ from peer HEADERS ids {reprStr (streamA, streamB)}"])
      ++ (if isPositiveOdd an && isPositiveOdd bn && an != bn then []
          else [s!"{label}: concurrent stream ids {an}/{bn} are not distinct positive odd"])
      ++ (if streamAfter.isSome && streamAfter != some an && streamAfter != some bn &&
             (streamAfter.map isPositiveOdd).getD false then []
          else [s!"{label}: /after stream id {reprStr streamAfter} is not a fresh positive odd id"])
  | _, _ => [s!"{label}: streamId? did not report both handles"]

def lineIndex? (line : String) (lines : List String) : Option Nat :=
  let rec go (index : Nat) : List String → Option Nat
    | [] => none
    | head :: tail => if head == line then some index else go (index + 1) tail
  go 0 lines

/-! ## Certificate material (runtime, outside the repository) -/

structure CertPaths where
  certsDir : String
  ca : String
  ca2 : String
  caPlus : String
  serverCert : String
  serverKey : String

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateCertificates (certsDir : String) : IO CertPaths := do
  let ca1Cert := certsDir ++ "/ca1.crt"
  let ca1Key := certsDir ++ "/ca1.key"
  let ca := certsDir ++ "/ca.crt"
  let ca2Cert := certsDir ++ "/ca2.crt"
  let ca2Key := certsDir ++ "/ca2.key"
  let caPlus := certsDir ++ "/ca-plus.crt"
  let serverCert := certsDir ++ "/server.crt"
  let serverKey := certsDir ++ "/server.key"
  let leafCsr := certsDir ++ "/leaf.csr"
  let leafExt := certsDir ++ "/leaf.ext"
  runOpenSsl "ca1 root" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", ca1Key, "-out", ca1Cert, "-days", "2",
    "-subj", "/CN=transport-leanin check CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "ca2 root" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", ca2Key, "-out", ca2Cert, "-days", "2",
    "-subj", "/CN=transport-leanin check second CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile ca (← IO.FS.readFile ca1Cert)
  IO.FS.writeFile caPlus ((← IO.FS.readFile ca1Cert) ++ (← IO.FS.readFile ca2Cert))
  runOpenSsl "leaf key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", leafCsr, "-subj", "/CN=localhost"]
  IO.FS.writeFile leafExt
    ("subjectAltName=DNS:localhost\n"
      ++ "basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n")
  runOpenSsl "leaf certificate signing" #[
    "x509", "-req", "-in", leafCsr, "-CA", ca1Cert, "-CAkey", ca1Key,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256",
    "-extfile", leafExt]
  pure { certsDir, ca, ca2 := ca2Cert, caPlus, serverCert, serverKey }

/-! ## Executor, controls and client-config helpers -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

structure Signal where
  cell : LeanIn.Task.Join Unit

def Signal.new : IO Signal := do
  pure ⟨← LeanIn.Task.Join.new (α := Unit)⟩

def Signal.resolve (signal : Signal) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  LeanIn.Task.Join.resolveFirst signal.cell push ()

def Signal.await (signal : Signal) : LeanIn.Task.Async Unit :=
  awaitJoinCell signal.cell

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync action))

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

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit := do
  LeanIn.Task.Async.ofIO do
    ref.atomically do set ((← get) ++ failures)

def makeStandaloneConfig (scheme host : String) (port : Nat)
    (protocol : Http.Protocol.Preference)
    (caFile : Option String := none)
    (recvChunkSize : UInt64 := 65536)
    (maxBodyBytes : Nat := 4096)
    (maxConnections : Nat := 1)
    (pendingLimit : Nat := 64)
    (drainDeadlineMs : Nat := 5000) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := scheme, host := host, port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none =>
      throw (IO.userError s!"{scheme}://{host}:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          tls := { verification := { caFile := caFile } }
          retry := { maxAttempts := 1 }
          maxBodyBytes := maxBodyBytes }
        recvChunkSize := recvChunkSize
        maxConnections := maxConnections
        pendingLimit := pendingLimit
        drainDeadlineMs := drainDeadlineMs }

def makeClientConfig (protocol : Http.Protocol.Preference) (caFile : Option String := none)
    (pool : Option TransportLeanin.Client.OriginPool := none)
    (recvChunkSize : UInt64 := 65536) :
    TransportLeanin.Client.Config :=
  { connection := {
      protocol := protocol
      tls := { verification := { caFile := caFile } }
      recvChunkSize := recvChunkSize }
    retry := { maxAttempts := 1 }
    maxBodyBytes := 4096
    pool := pool }

def urlFor (scheme host : String) (port : Nat) (path : String) : Url :=
  { scheme := scheme, host := host, port := some port, path := path }

def boundBody (path : String) : ByteArray :=
  (path.drop 1).toString.toUTF8

def requestFor (scheme host : String) (port : Nat) (path : String) : Request :=
  { method := .get, url := urlFor scheme host port path }

def peerArgsTls (certs : CertPaths) (mode : String) : Array String :=
  #[mode, "--cert", certs.serverCert, "--key", certs.serverKey]

def peerArgsPlain : Array String := #["--plaintext", "h2c"]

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

/-! ## Row 1 - verified TLS Standalone multiplex and reuse -/

def runRow1 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-standalone-multiplex-reuse"
  let failures ← withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let oneOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/one") .awaitOnly
          let twoOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/two") .awaitOnly
          let threeOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/three") .awaitOnly
          match oneOut, twoOut, threeOut with
          | .ok hOne, .ok hTwo, .ok hThree => do
              let rOne ← StreamHandle.await hOne
              let rTwo ← StreamHandle.await hTwo
              let rThree ← StreamHandle.await hThree
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} /one" 200 2 "one".toUTF8 rOne
                 ++ expectStreamOk s!"{label} /two" 200 2 "two".toUTF8 rTwo
                 ++ expectStreamOk s!"{label} /three" 200 2 "three".toUTF8 rThree)
              let idOne? ← StreamHandle.streamId? hOne
              let idTwo? ← StreamHandle.streamId? hTwo
              let idThree? ← StreamHandle.streamId? hThree
              let readId (tag : String) (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) (Option UInt32)) :
                  Option Nat × List String :=
                match outcome with
                | .ok (some id) =>
                    let n := id.toNat
                    (some n, if isPositiveOdd n then []
                              else [s!"{label} {tag}: stream id {n} is not positive odd"])
                | .ok none => (none, [s!"{label} {tag}: streamId? returned none"])
                | .error failure => (none, [s!"{label} {tag}: streamId? failed: {reprStr failure}"])
              let (idOne, fOne) := readId "/one" idOne?
              let (idTwo, fTwo) := readId "/two" idTwo?
              let (idThree, fThree) := readId "/three" idThree?
              let ids := [idOne, idTwo, idThree].filterMap id
              let distinct := ids.length == 3 && ids.all fun id => (ids.filter (· == id)).length == 1
              let _ ← noteFailures failRef
                (fOne ++ fTwo ++ fThree
                  ++ (if distinct then [] else [s!"{label}: concurrent stream ids are not distinct: {reprStr ids}"]))
              let seqOut ← Standalone.openStream standalone
                (requestFor "https" "localhost" peer.port "/seq") .awaitOnly
              let idSeq ← match seqOut with
                | .ok hSeq => do
                    let rSeq ← StreamHandle.await hSeq
                    let _ ← noteFailures failRef
                      (expectStreamOk s!"{label} /seq" 200 2 "seq".toUTF8 rSeq)
                    let seqIdOut ← StreamHandle.streamId? hSeq
                    let (idSeq, fSeq) := readId "/seq" seqIdOut
                    let _ ← noteFailures failRef
                      (fSeq
                        ++ (match idSeq with
                            | some id =>
                                if ids.all (· != id) then []
                                else [s!"{label}: /seq stream id {id} is not distinct from concurrent ids {reprStr ids}"]
                            | none => []))
                    pure idSeq
                | .error failure => do
                    let _ ← noteFailures failRef
                      [s!"{label}: openStream /seq failed: {reprStr failure}"]
                    pure (none : Option Nat)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let conns := requests.map fun entry => entry.1
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnOffered lines == ["h2"] then []
                      else [s!"{label}: expected offered ALPN [h2], got {reprStr (peerAlpnOffered lines)}"])
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected selected ALPN [h2], got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHasExact "PREFACE" lines then []
                      else [s!"{label}: peer did not observe the HTTP/2 preface"])
                  ++ (if peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: peer did not observe the client SETTINGS frame"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe the connection close"])
                  ++ (if paths == ["/one", "/two", "/three", "/seq"] then []
                      else [s!"{label}: expected request paths [/one, /two, /three, /seq], got {reprStr paths}"])
                  ++ (if conns.all (· == 0) then []
                      else [s!"{label}: expected all requests on connection 0, got {reprStr conns}"])
                  ++ pathBindingFailures label requests
                      [("/one", idOne), ("/two", idTwo), ("/three", idThree), ("/seq", idSeq)])
          | _, _, _ => do
              let openFailures :=
                (match oneOut with | .error f => [s!"{label}: openStream /one failed: {reprStr f}"] | _ => [])
                ++ (match twoOut with | .error f => [s!"{label}: openStream /two failed: {reprStr f}"] | _ => [])
                ++ (match threeOut with | .error f => [s!"{label}: openStream /three failed: {reprStr f}"] | _ => [])
              noteFailures failRef openFailures
              let closeOut ← Standalone.close standalone
              noteFailures failRef (expectStandaloneCloseNone s!"{label} close after open failure" closeOut)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 2 - Standalone independence -/

def runRow2 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-standalone-independence"
  let failures ← withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: first Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok a => do
          let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} A" peer 0)
          match ← Standalone.new e config controls with
          | .error err => do
              let _ ← Standalone.close a
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              noteFailures failRef
                ([s!"{label}: second Standalone.new returned error {reprStr err}"]
                  ++ acceptCountFailures label 0 lines)
          | .ok b => do
              let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} B" peer 0)
              let aOut ← Standalone.run a (requestFor "https" "localhost" peer.port "/a")
              let bOut ← Standalone.run b (requestFor "https" "localhost" peer.port "/b")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} A /a" 200 2 "a".toUTF8 aOut
                  ++ expectRunOk s!"{label} B /b" 200 2 "b".toUTF8 bOut)
              let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} after first requests" peer 2)
              let closeA ← Standalone.close a
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close A" closeA)
              let b2Out ← Standalone.run b (requestFor "https" "localhost" peer.port "/b2")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} B /b2 after A close" 200 2 "b2".toUTF8 b2Out)
              let _ ← noteFailures failRef
                (← checkAcceptCountNow s!"{label} after A close and B reuse" peer 2)
              let closeB ← Standalone.close b
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close B" closeB)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let connA := requestConnForPath? requests "/a"
              let connB := requestConnForPath? requests "/b"
              let connB2 := requestConnForPath? requests "/b2"
              let streamB := requestStreamForPath? requests "/b"
              let streamB2 := requestStreamForPath? requests "/b2"
              let selectedAlpn := peerAlpnSelected lines
              let _ ← noteFailures failRef
                (acceptCountFailures label 2 lines
                  ++ (if selectedAlpn.length == 2 && selectedAlpn.all (· == "h2") then []
                      else [s!"{label}: expected ALPN h2 on both connections, got {reprStr selectedAlpn}"])
                  ++ (if peerHasExact "PREFACE" lines then []
                      else [s!"{label}: peer did not observe the HTTP/2 preface"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                      else [s!"{label}: expected peer to observe both connection closes, got {reprStr (peerValues "CLOSE " lines)}"])
                  ++ (if paths.length == 3 && ["/a", "/b", "/b2"].all (fun p => paths.contains p) then []
                      else [s!"{label}: expected request paths [/a, /b, /b2], got {reprStr paths}"])
                  ++ (match connA, connB, connB2 with
                      | some aConn, some bConn, some b2Conn =>
                          (if aConn != bConn then []
                           else [s!"{label}: A and B shared connection {aConn}"])
                          ++ (if b2Conn == bConn then []
                              else [s!"{label}: B /b2 used connection {b2Conn} instead of {bConn} after A close"])
                      | _, _, _ => [s!"{label}: missing connection binding for /a, /b or /b2"])
                  ++ (match streamB, streamB2 with
                      | some first, some second =>
                          (if isPositiveOdd first && isPositiveOdd second then []
                           else [s!"{label}: B stream ids {first}/{second} are not positive odd"])
                          ++ (if first != second then []
                              else [s!"{label}: B /b2 reused stream id {first}"])
                      | _, _ => [s!"{label}: missing stream id for /b or /b2"]))
            pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 3 - multi-worker Client multiplex and reuse -/

def runRow3 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-client-multiplex-reuse"
  let failures ← withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let cfg := makeClientConfig .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let driver : LeanIn.Task.Async (List String) := do
      match ← LeanIn.Task.Async.ofIO (Client.new e cfg controls) with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Client.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok client => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let body (path : String) : LeanIn.Runtime.Pinned
              (Except String (Except (Http.Session.Failure TransportLeanin.Client.Error) Response)) :=
            pinnedAsync (do
              let out ← Client.run client (requestFor "https" "localhost" peer.port path)
              pure (.ok out))
          let start w p := LeanIn.Runtime.Pinned.startOn e w (body p)
          let s0a ← start 0 "/w0-a"
          let s0b ← start 0 "/w0-b"
          let s1a ← start 1 "/w1-a"
          let s1b ← start 1 "/w1-b"
          match s0a, s0b, s1a, s1b with
          | .ok e0a, .ok e0b, .ok e1a, .ok e1b => do
              let r0a ← LeanIn.Runtime.PinnedEntry.await e0a
              let r0b ← LeanIn.Runtime.PinnedEntry.await e0b
              let r1a ← LeanIn.Runtime.PinnedEntry.await e1a
              let r1b ← LeanIn.Runtime.PinnedEntry.await e1b
              let check (tag path : String)
                  (settle : LeanIn.Runtime.PinnedEntrySettlement
                    (Except String (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))) :
                  List String :=
                match settle with
                | .completed (.ok outcome) =>
                    expectRunOk tag 200 2 (boundBody path) outcome
                | .completed (.error message) => [s!"{tag}: {message}"]
                | _ => [s!"{tag}: the pinned entry did not complete"]
              let _ ← noteFailures failRef
                (check s!"{label} /w0-a" "/w0-a" r0a
                  ++ check s!"{label} /w0-b" "/w0-b" r0b
                  ++ check s!"{label} /w1-a" "/w1-a" r1a
                  ++ check s!"{label} /w1-b" "/w1-b" r1b)
              let seq0 ← callOnWorker e 0 (pinnedAsync
                (Client.run client (requestFor "https" "localhost" peer.port "/w0-seq")))
              let seq1 ← callOnWorker e 1 (pinnedAsync
                (Client.run client (requestFor "https" "localhost" peer.port "/w1-seq")))
              let _ ← noteFailures failRef
                (match seq0 with
                 | .ok out => expectRunOk s!"{label} /w0-seq" 200 2 "w0-seq".toUTF8 out
                 | .error message => [s!"{label} /w0-seq: {message}"])
              let _ ← noteFailures failRef
                (match seq1 with
                 | .ok out => expectRunOk s!"{label} /w1-seq" 200 2 "w1-seq".toUTF8 out
                 | .error message => [s!"{label} /w1-seq: {message}"])
              let closeOut ← runUnpinnedIO push (Client.close client)
              let _ ← noteFailures failRef (expectClientCloseNone s!"{label} Client.close" closeOut)
              let afterClose ← callOnWorker e 0 (pinnedAsync
                (Client.run client (requestFor "https" "localhost" peer.port "/after-close")))
              let _ ← noteFailures failRef
                (match afterClose with
                 | .ok out => expectRunFailure s!"{label} post-close run" isClosedFailure
                     "Failure.transport .closed" out
                 | .error message => [s!"{label} post-close run: {message}"])
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let expectedPaths :=
                ["/w0-a", "/w0-b", "/w0-seq", "/w1-a", "/w1-b", "/w1-seq"]
              let connFor p := requestConnForPath? requests p
              let w0Conns := ["/w0-a", "/w0-b", "/w0-seq"].filterMap connFor
              let w1Conns := ["/w1-a", "/w1-b", "/w1-seq"].filterMap connFor
              let w0Single := w0Conns.length == 3 && w0Conns.all (· == w0Conns.headD 999)
              let w1Single := w1Conns.length == 3 && w1Conns.all (· == w1Conns.headD 999)
              let distinctWorkers :=
                match w0Conns.head?, w1Conns.head? with
                | some a, some b => a != b
                | _, _ => false
              let perConnDistinct :=
                [0, 1].all fun conn =>
                  let ids := (requests.filter (fun entry => entry.1 == conn)).map fun entry => entry.2.1
                  ids.length > 0 && ids.all isPositiveOdd && ids.all fun id =>
                    (ids.filter (· == id)).length == 1
              let _ ← noteFailures failRef
                (acceptCountFailures label 2 lines
                  ++ (if (peerAlpnSelected lines).length == 2 && (peerAlpnSelected lines).all (· == "h2") then []
                      else [s!"{label}: expected ALPN h2 on both connections, got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHasExact "PREFACE" lines then []
                      else [s!"{label}: peer did not observe the HTTP/2 preface"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                      else [s!"{label}: expected both connections to close, got {reprStr (peerValues "CLOSE " lines)}"])
                  ++ (if paths.length == expectedPaths.length && expectedPaths.all (fun p => paths.contains p) then []
                      else [s!"{label}: expected request paths {reprStr expectedPaths}, got {reprStr paths}"])
                  ++ (if w0Single then [] else [s!"{label}: worker 0 paths did not share one connection: {reprStr (w0Conns, paths)}"])
                  ++ (if w1Single then [] else [s!"{label}: worker 1 paths did not share one connection: {reprStr w1Conns}"])
                  ++ (if distinctWorkers then [] else [s!"{label}: workers did not use different connections"])
                  ++ (if perConnDistinct then [] else [s!"{label}: per-connection stream ids are not distinct positive odd"]))
          | _, _, _, _ => noteFailures failRef [s!"{label}: Pinned.startOn refused a concurrent worker request"]
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let result? ←
      try do
        let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
        pure (some failures)
      catch error => do
        IO.println s!"FAIL {label}: driver threw: {error}"
        pure none
    try LeanIn.Runtime.Carriers.stop worker1Carriers catch _ => pure ()
    try LeanIn.Runtime.Carriers.join worker1Carriers catch _ => pure ()
    match result? with
    | some failures => pure failures
    | none => pure [s!"{label}: the carrier driver threw"]
  finishRow label failures

/-! ## Row 4 - OriginPool shared refcount and key -/

def runRow4 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-originpool-shared-refcount-key"
  let failures ← withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let pool ← OriginPool.new e controls
    let cfgAB := makeClientConfig .http2 (some certs.ca) (some pool)
    let cfgC := makeClientConfig .http2 (some certs.caPlus) (some pool)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let newA ← LeanIn.Task.Async.ofIO (Client.new e cfgAB controls)
      let newB ← LeanIn.Task.Async.ofIO (Client.new e cfgAB controls)
      match newA, newB with
      | .ok clientA, .ok clientB => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let startA path := LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Client.run clientA (requestFor "https" "localhost" peer.port path)
              pure (.ok out)))
          let startB path := LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Client.run clientB (requestFor "https" "localhost" peer.port path)
              pure (.ok out)))
          let sA1 ← startA "/a-one"
          let sB1 ← startB "/b-one"
          let sA2 ← startA "/a-two"
          let sB2 ← startB "/b-two"
          let checkSettle (tag path : String)
              (settle : LeanIn.Runtime.PinnedEntrySettlement
                (Except String (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))) :
              List String :=
            match settle with
            | .completed (.ok outcome) => expectRunOk tag 200 2 (boundBody path) outcome
            | .completed (.error message) => [s!"{tag}: {message}"]
            | _ => [s!"{tag}: the pinned entry did not complete"]
          match sA1, sB1, sA2, sB2 with
          | .ok eA1, .ok eB1, .ok eA2, .ok eB2 => do
              let rA1 ← LeanIn.Runtime.PinnedEntry.await eA1
              let rB1 ← LeanIn.Runtime.PinnedEntry.await eB1
              let rA2 ← LeanIn.Runtime.PinnedEntry.await eA2
              let rB2 ← LeanIn.Runtime.PinnedEntry.await eB2
              let _ ← noteFailures failRef
                (checkSettle s!"{label} /a-one" "/a-one" rA1
                  ++ checkSettle s!"{label} /b-one" "/b-one" rB1
                  ++ checkSettle s!"{label} /a-two" "/a-two" rA2
                  ++ checkSettle s!"{label} /b-two" "/b-two" rB2)
          | _, _, _, _ =>
              let _ ← noteFailures failRef [s!"{label}: Pinned.startOn refused a concurrent pooled request"]
              pure ()
          let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} shared four requests" peer 1)
          let seqA ← callOnWorker e 0 (pinnedAsync
            (Client.run clientA (requestFor "https" "localhost" peer.port "/a-seq")))
          let _ ← noteFailures failRef
            (match seqA with
             | .ok out => expectRunOk s!"{label} /a-seq" 200 2 "a-seq".toUTF8 out
             | .error message => [s!"{label} /a-seq: {message}"])
          let seqB ← callOnWorker e 0 (pinnedAsync
            (Client.run clientB (requestFor "https" "localhost" peer.port "/b-seq")))
          let _ ← noteFailures failRef
            (match seqB with
             | .ok out => expectRunOk s!"{label} /b-seq" 200 2 "b-seq".toUTF8 out
             | .error message => [s!"{label} /b-seq: {message}"])
          let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} sequential pooled requests" peer 1)
          let closeA ← runUnpinnedIO push (Client.close clientA)
          let _ ← noteFailures failRef (expectClientCloseNone s!"{label} Client.close A" closeA)
          let bAfter ← callOnWorker e 0 (pinnedAsync
            (Client.run clientB (requestFor "https" "localhost" peer.port "/b-after")))
          let _ ← noteFailures failRef
            (match bAfter with
             | .ok out => expectRunOk s!"{label} /b-after" 200 2 "b-after".toUTF8 out
             | .error message => [s!"{label} /b-after: {message}"])
          let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} B after A close" peer 1)
          let closeB ← runUnpinnedIO push (Client.close clientB)
          let _ ← noteFailures failRef (expectClientCloseNone s!"{label} Client.close B" closeB)
          let newC ← LeanIn.Task.Async.ofIO (Client.new e cfgC controls)
          match newC with
          | .error err => noteFailures failRef [s!"{label}: Client.new C returned error {reprStr err}"]
          | .ok clientC => do
              let cOut ← callOnWorker e 0 (pinnedAsync
                (Client.run clientC (requestFor "https" "localhost" peer.port "/c-one")))
              let _ ← noteFailures failRef
                (match cOut with
                 | .ok out => expectRunOk s!"{label} /c-one" 200 2 "c-one".toUTF8 out
                 | .error message => [s!"{label} /c-one: {message}"])
              let _ ← noteFailures failRef
                (← checkAcceptCountNow s!"{label} C distinct CA path" peer 2)
              let closeC ← runUnpinnedIO push (Client.close clientC)
              let _ ← noteFailures failRef (expectClientCloseNone s!"{label} Client.close C" closeC)
          let _ ← runUnpinnedIO push (OriginPool.close pool)
          let _ ← runUnpinnedIO push (OriginPool.close pool)
          let closedNew ← LeanIn.Task.Async.ofIO (Client.new e cfgAB controls)
          let _ ← noteFailures failRef
            (match closedNew with
             | .error .closed => []
             | .error err => [s!"{label}: Client.new on closed pool expected .closed, got {reprStr err}"]
             | .ok _ => [s!"{label}: Client.new on closed pool succeeded"])
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let expectedPaths :=
            ["/a-one", "/b-one", "/a-two", "/b-two", "/a-seq", "/b-seq", "/b-after", "/c-one"]
          let connFor p := requestConnForPath? requests p
          let sharedPaths := ["/a-one", "/b-one", "/a-two", "/b-two", "/a-seq", "/b-seq", "/b-after"]
          let sharedConns := sharedPaths.filterMap connFor
          let sharedOne := sharedConns.length == sharedPaths.length &&
            sharedConns.all (· == sharedConns.headD 999)
          let sharedIds := (requests.filter fun entry =>
            entry.1 == sharedConns.headD 999).map fun entry => entry.2.1
          let sharedIdsOk := sharedIds.all isPositiveOdd &&
            sharedIds.all (fun id => (sharedIds.filter (· == id)).length == 1)
          let _ ← noteFailures failRef
            (acceptCountFailures label 2 lines
              ++ (if (peerAlpnSelected lines).length == 2 && (peerAlpnSelected lines).all (· == "h2") then []
                  else [s!"{label}: expected ALPN h2 on both connections, got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHasExact "PREFACE" lines then []
                  else [s!"{label}: peer did not observe the HTTP/2 preface"])
              ++ (if peerHasPositiveAppBytes lines then []
                  else [s!"{label}: peer did not observe positive decrypted application bytes"])
              ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                  else [s!"{label}: expected both connections to close, got {reprStr (peerValues "CLOSE " lines)}"])
              ++ (if requests.length == expectedPaths.length &&
                 expectedPaths.all (fun p => requests.any fun entry => entry.2.2 == p) then []
              else [s!"{label}: unexpected request paths {reprStr (requests.map fun entry => entry.2.2)}"])
              ++ (if sharedOne then []
                  else [s!"{label}: shared paths did not stay on one connection: {reprStr sharedConns}"])
              ++ (match connFor "/c-one" with
                  | some conn =>
                      (if sharedConns.headD 999 != conn then []
                       else [s!"{label}: distinct CA path shared connection {conn}"])
                  | none => [s!"{label}: missing connection binding for /c-one"])
              ++ (if sharedIdsOk then []
                  else [s!"{label}: shared connection stream ids are not distinct positive odd: {reprStr sharedIds}"]))
      | _, _ =>
          noteFailures failRef
            ((match newA with | .error err => [s!"{label}: Client.new A returned error {reprStr err}"] | _ => [])
             ++ (match newB with | .error err => [s!"{label}: Client.new B returned error {reprStr err}"] | _ => []))
          let _ ← LeanIn.Task.Async.ofIO peer.finish
          pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 5 - ALPN refusals and same-run control -/

def runAlpnRefusalPhase (exe : String) (certs : CertPaths) (phase : String)
    (mode : String) (expectedSelected : String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String) : IO (List String) := do
  let label := s!"tls-h2-alpn-refusal-no-fallback {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/refused")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /refused" pred detail out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnOffered lines == ["h2"] then []
                  else [s!"{label}: expected offered ALPN [h2], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == [expectedSelected] then []
                  else [s!"{label}: expected selected ALPN {expectedSelected}, got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHasExact "NO_PREFACE" lines && peerHasExact "NO_REQUEST" lines then []
                  else [s!"{label}: expected NO_PREFACE and NO_REQUEST, peer lines {reprStr lines}"])
              ++ (if peerAppBytesAllZero lines then []
                  else [s!"{label}: expected zero decrypted application bytes, got {reprStr (peerAppBytes lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed request bytes: {reprStr (peerRequests lines)}"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAlpnControlPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-alpn-refusal-no-fallback control"
  withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/control")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /control" 200 2 "control".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnSelected lines == ["h2"] then []
                  else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if requestForPath? (peerRequests lines) "/control" |>.isSome then []
                  else [s!"{label}: peer did not observe /control"])
              ++ (if peerHasPositiveAppBytes lines then []
                  else [s!"{label}: peer did not observe positive application bytes"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow5 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-alpn-refusal-no-fallback"
  let fA ← runAlpnRefusalPhase exe certs "a-alpn-http11" "alpn-http11-unoffered" "http/1.1"
    isTlsHandshakeFailure "Failure.transport (.transport (.tlsFailed .handshake))"
  let fB ← runAlpnRefusalPhase exe certs "b-alpn-h3" "alpn-h3-unoffered" "h3"
    isTlsHandshakeFailure "Failure.transport (.transport (.tlsFailed .handshake))"
  let fC ← runAlpnRefusalPhase exe certs "c-alpn-none" "alpn-none" "none"
    isUnsupportedAlpnNone "Failure.transport (.transport (.unsupportedAlpn \"none\"))"
  let fD ← runAlpnControlPhase exe certs
  finishRow label (fA ++ fB ++ fC ++ fD)

/-! ## Row 6 - certificate, hostname and geometry refusals -/

def runCertControlPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-certificate-refusals a-trusted-control"
  withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/trusted")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /trusted" 200 2 "trusted".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnSelected lines == ["h2"] then []
                  else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if requestForPath? (peerRequests lines) "/trusted" |>.isSome then []
                  else [s!"{label}: peer did not observe /trusted"])
              ++ (if peerHasPositiveAppBytes lines then []
                  else [s!"{label}: peer did not observe positive application bytes"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runCertRefusalPhase (exe : String) (certs : CertPaths) (phase host : String)
    (caFile : String) (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String) :
    IO (List String) := do
  let label := s!"tls-h2-certificate-refusals {phase}"
  withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" host peer.port .http2 (some caFile)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" host peer.port "/refused")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /refused" pred detail out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerHandshake lines == ["failed"] then []
                  else [s!"{label}: expected peer handshake failed, got {reprStr (peerHandshake lines)}"])
              ++ (if peerHasExact "NO_PREFACE" lines && peerHasExact "NO_REQUEST" lines then []
                  else [s!"{label}: expected NO_PREFACE and NO_REQUEST"])
              ++ (if peerAppBytesAllZero lines then []
                  else [s!"{label}: expected zero decrypted application bytes, got {reprStr (peerAppBytes lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed request bytes"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runZeroChunkPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-certificate-refusals d-zero-chunk"
  withPeer label exe (peerArgsTls certs "serve-h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
      (recvChunkSize := 0)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      let newOut ← Standalone.new e config controls
      let _ ← noteFailures failRef
        (match newOut with
         | .error (.transport .invalidRecvChunkSize) => []
         | .error err =>
             [s!"{label}: Standalone.new expected .error (.transport .invalidRecvChunkSize), got .error {reprStr err}"]
         | .ok _ =>
             [s!"{label}: Standalone.new expected .error (.transport .invalidRecvChunkSize), got .ok"])
      let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
      let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
      let _ ← noteFailures failRef (acceptCountFailures label 0 lines)
      pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow6 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-certificate-refusals"
  let fA ← runCertControlPhase exe certs
  let fB ← runCertRefusalPhase exe certs "b-untrusted-ca" "localhost" certs.ca2
    isUntrustedCaFailure "Failure.transport (.transport (.tlsFailed .untrustedCa))"
  let fC ← runCertRefusalPhase exe certs "c-hostname-mismatch" "127.0.0.1" certs.ca
    isHostnameMismatchFailure "Failure.transport (.transport (.tlsFailed .hostnameMismatch))"
  let fD ← runZeroChunkPhase exe certs
  finishRow label (fA ++ fB ++ fC ++ fD)

/-! ## Row 7 - reset and GOAWAY scoping and reuse -/

def runRow7ResetPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-reset-goaway-scoping-reuse reset"
  withPeer label exe (peerArgsTls certs "h2-reset") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/reset-a") .awaitOnly
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/reset-b") .awaitOnly
          match aOut, bOut with
          | .ok a, .ok b => do
              let aResult ← StreamHandle.await a
              let bResult ← StreamHandle.await b
              let aId? ← StreamHandle.streamId? a
              let bId? ← StreamHandle.streamId? b
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} A await" (isResetStream 7)
                    s!"StreamPolicyFailure .stream (.transport (.transport (.receiveFailed \"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 7)}\")))"
                    aResult
                  ++ expectStreamOk s!"{label} B await" 200 2 "reset-b".toUTF8 bResult)
              let afterOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/after")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} /after" 200 2 "after".toUTF8 afterOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let pathAConn := requestConnForPath? requests "/reset-a"
              let pathBConn := requestConnForPath? requests "/reset-b"
              let pathAfterConn := requestConnForPath? requests "/after"
              let streamA := requestStreamForPath? requests "/reset-a"
              let streamB := requestStreamForPath? requests "/reset-b"
              let streamAfter := requestStreamForPath? requests "/after"
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
                  ++ (if (peerRequests lines).map (fun entry => entry.2.2) ==
                        ["/reset-a", "/reset-b", "/after"] then []
                      else [s!"{label}: expected paths [/reset-a, /reset-b, /after], got {reprStr ((peerRequests lines).map fun entry => entry.2.2)}"])
                  ++ (if pathAConn == some 0 && pathBConn == some 0 && pathAfterConn == some 0 then []
                      else [s!"{label}: expected all three requests on connection 0, got {reprStr (pathAConn, pathBConn, pathAfterConn)}"])
                  ++ (match streamA with
                      | some id =>
                          if peerValues "RST_SENT " lines == [s!"{id} 7"] then []
                          else [s!"{label}: expected RST_SENT [{id} 7], got {reprStr (peerValues "RST_SENT " lines)}"]
                      | none => [s!"{label}: missing stream id for /reset-a"])
                  ++ (if peerHasExact "CLIENT_RST none" lines &&
                         peerValues "CLIENT_RST " lines == ["none"] then []
                      else [s!"{label}: expected no client RST_STREAM, got {reprStr (peerValues "CLIENT_RST " lines)}"])
                  ++ streamIdPairFailures label aId? bId? streamA streamB streamAfter)
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /reset-a failed: {reprStr f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /reset-b failed: {reprStr f}"] | _ => []))
              let _ ← Standalone.close standalone
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow7GoAwayPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-reset-goaway-scoping-reuse goaway"
  withPeer label exe (peerArgsTls certs "h2-goaway") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let cOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/below") .awaitOnly
          let dOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/above") .awaitOnly
          match cOut, dOut with
          | .ok c, .ok d => do
              let cResult ← StreamHandle.await c
              let dResult ← StreamHandle.await d
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} C await" 200 2 "below".toUTF8 cResult
                  ++ expectStreamFailure s!"{label} D await" (isGoAwayUnprocessedStream 1)
                      "StreamPolicyFailure .stream (.transport (.goAwayUnprocessed 1))" dResult)
              let freshOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/fresh")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} /fresh" 200 2 "fresh".toUTF8 freshOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let below := requestForPath? requests "/below"
              let aboveEntries := requestsForPath requests "/above"
              let freshEntries := requestsForPath requests "/fresh"
              let orderOk :=
                match lineIndex? "CLOSE 0" lines, lineIndex? "ACCEPT 1" lines with
                | some close0, some accept1 => decide (close0 < accept1)
                | _, _ => false
              let _ ← noteFailures failRef
                (acceptCountFailures label 2 lines
                  ++ (if paths == ["/below", "/above", "/fresh"] then []
                      else [s!"{label}: expected paths [/below, /above, /fresh], got {reprStr paths}"])
                  ++ (if orderOk then []
                      else [s!"{label}: expected CLOSE 0 before ACCEPT 1, got lines {reprStr lines}"])
                  ++ (if aboveEntries.length == 1 && aboveEntries.head?.map (fun e => e.1) == some 0 then []
                      else [s!"{label}: expected exactly one /above on connection 0, got {reprStr aboveEntries}"])
                  ++ (if freshEntries.length == 1 && freshEntries.head?.map (fun e => e.1) == some 1 then []
                      else [s!"{label}: expected /fresh only on connection 1, got {reprStr freshEntries}"])
                  ++ (if below.map (fun e => (e.1, e.2.1)) == some (0, 1) then []
                      else [s!"{label}: expected /below on connection 0 stream 1, got {reprStr below}"])
                  ++ (if aboveEntries.head?.map (fun e => e.2.1) == some 3 then []
                      else [s!"{label}: expected /above on stream 3, got {reprStr aboveEntries}"])
                  ++ (if peerHasExact "GOAWAY_SENT 1 11" lines then []
                      else [s!"{label}: peer did not report GOAWAY last 1 code 11"])
                  ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                      else [s!"{label}: expected both connection closes"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match cOut with | .error f => [s!"{label}: openStream /below failed: {reprStr f}"] | _ => [])
                 ++ (match dOut with | .error f => [s!"{label}: openStream /above failed: {reprStr f}"] | _ => []))
              let _ ← Standalone.close standalone
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow7 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-reset-goaway-scoping-reuse"
  let fReset ← runRow7ResetPhase exe certs
  let fGoAway ← runRow7GoAwayPhase exe certs
  finishRow label (fReset ++ fGoAway)

/-! ## Row 8 - zero-window upload credit -/

def runRow8 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-flow-control-zero-window"
  let failures ← withPeer label exe (peerArgsTls certs "h2-zero-window") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let pieces : Array ByteArray :=
            #[ByteArray.mk (Array.mk (List.replicate 1024 (UInt8.ofNat 65))),
              ByteArray.mk (Array.mk (List.replicate 1024 (UInt8.ofNat 66))),
              ByteArray.mk (Array.mk (List.replicate 1024 (UInt8.ofNat 67)))]
          let opens ← IO.mkRef (0 : Nat)
          let pieceIndex ← IO.mkRef (0 : Nat)
          let pulledSize ← IO.mkRef (0 : Nat)
          let source : BodySource := {
            length := some 3072
            openReader := do
              let opened ← opens.get
              opens.set (opened + 1)
              let cursor ← IO.mkRef (0 : Nat)
              pure { next := do
                let index ← cursor.get
                cursor.set (index + 1)
                match pieces[index]? with
                | some piece =>
                    let count ← pieceIndex.get
                    pieceIndex.set (count + 1)
                    let size ← pulledSize.get
                    pulledSize.set (size + piece.size)
                    pure (.piece piece)
                | none => pure .end } }
          let request : Request :=
            { method := .post
              url := urlFor "https" "localhost" peer.port "/upload"
              bodySource := some source }
          let out ← Standalone.run standalone request
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /upload" 200 2 "credit-ok".toUTF8 out)
          let opened ← LeanIn.Task.Async.ofIO opens.get
          let pulled ← LeanIn.Task.Async.ofIO pieceIndex.get
          let totalPulled ← LeanIn.Task.Async.ofIO pulledSize.get
          let _ ← noteFailures failRef
            ((if opened == 1 then [] else [s!"{label}: expected one body source open, got {opened}"])
             ++ (if pulled == 3 then [] else [s!"{label}: expected three pieces pulled once, got {pulled}"])
             ++ (if totalPulled == 3072 then [] else [s!"{label}: expected 3072 bytes pulled, got {totalPulled}"]))
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let con0 := requestForPath? (peerRequests lines) "/upload"
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnSelected lines == ["h2"] then []
                  else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if con0.map (fun entry => entry.1) == some 0 then []
                  else [s!"{label}: expected /upload on connection 0, got {reprStr con0}"])
              ++ (if peerHasExact "PING_ACK" lines then []
                  else [s!"{label}: peer did not observe the PING ACK"])
              ++ (if peerValues "CREDIT " lines == ["1024", "2048"] then []
                  else [s!"{label}: expected credit grants [1024, 2048], got {reprStr (peerValues "CREDIT " lines)}"])
              ++ (if peerHasExact "BODY_OK 3072" lines then []
                  else [s!"{label}: peer did not validate the byte-equal 3072-octet body"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 9 - cancel and deadline scoping -/

def runSignalPhase (exe : String) (certs : CertPaths) (phase : String) (mode : String)
    (useDeadline : Bool) (failurePred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : IO (List String) := do
  let label := s!"tls-h2-cancel-deadline-scoping {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let signal (handle : StreamHandle) :
        LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
      if useDeadline then StreamHandle.deadline handle else StreamHandle.cancel handle
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/cancel-a") .awaitOnly
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/cancel-b") .awaitOnly
          match aOut, bOut with
          | .ok a, .ok b => do
              let signalOut ← signal a
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} first signal on A" signalOut)
              let aResult ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} A await" failurePred detail aResult)
              let repeatOut ← signal a
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} repeated signal on settled A" repeatOut)
              let bResult ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} B await" 200 2 "sibling".toUTF8 bResult)
              let aId? ← StreamHandle.streamId? a
              let bId? ← StreamHandle.streamId? b
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let streamA := requestStreamForPath? requests "/cancel-a"
              let streamB := requestStreamForPath? requests "/cancel-b"
              let rstLines := peerValues "RST_CLIENT " lines
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
                  ++ (if (requests.map fun entry => entry.2.2) == ["/cancel-a", "/cancel-b"] then []
                      else [s!"{label}: expected paths [/cancel-a, /cancel-b], got {reprStr (requests.map fun entry => entry.2.2)}"])
                  ++ (if requests.all (fun entry => entry.1 == 0) then []
                      else [s!"{label}: expected both requests on connection 0"])
                  ++ (match streamA with
                      | some id =>
                          if rstLines == [s!"{id} 8"] then []
                          else [s!"{label}: expected one client RST_STREAM {id} 8, got {reprStr rstLines}"]
                      | none => [s!"{label}: missing stream id for /cancel-a"])
                  ++ (if peerValues "RST_VALIDATED " lines == [toString (streamA.getD 0)] then []
                      else [s!"{label}: peer did not validate the signaled stream {reprStr streamA}, got {reprStr (peerValues "RST_VALIDATED " lines)}"])
                  ++ (match streamA, streamB with
                      | some aStream, some bStream =>
                          (if isPositiveOdd aStream && isPositiveOdd bStream && aStream != bStream then []
                           else [s!"{label}: stream ids {aStream}/{bStream} are not distinct positive odd"])
                      | _, _ => [s!"{label}: missing stream ids for both requests"])
                  ++ (match streamIdNat? aId?, streamIdNat? bId? with
                      | some an, some bn =>
                          if streamA == some an && streamB == some bn then []
                          else [s!"{label}: handle ids {an}/{bn} differ from peer HEADERS ids {reprStr (streamA, streamB)}"]
                      | _, _ => [s!"{label}: streamId? did not report both handles"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe the connection close"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /cancel-a failed: {reprStr f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /cancel-b failed: {reprStr f}"] | _ => []))
              let _ ← Standalone.close standalone
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow9 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-cancel-deadline-scoping"
  let fCancel ← runSignalPhase exe certs "cancel" "h2-signal-cancel" false
    isCancelledStream ".stream (.cancelled)"
  let fDeadline ← runSignalPhase exe certs "deadline" "h2-signal-deadline" true
    isDeadlineStream ".stream (.deadline)"
  finishRow label (fCancel ++ fDeadline)

/-! ## Row 10 - truncation and clean close -/

def runTruncateStreamPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-truncation-connection-loss truncate"
  withPeer label exe (peerArgsTls certs "h2-truncate") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let openOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/trunc") .awaitOnly
          match openOut with
          | .error failure => noteFailures failRef [s!"{label}: openStream failed: {reprStr failure}"]
          | .ok handle => do
              let result ← StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} A await" isConnectionLostStream
                    "StreamPolicyFailure .stream (.transport (.connectionLost detail)) with nonempty detail"
                    result)
              pure ()
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if (requestsForPath (peerRequests lines) "/trunc").length == 1 then []
                  else [s!"{label}: expected exactly one /trunc request, got {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "RESPONSE 200 part NO_END_STREAM" lines then []
                  else [s!"{label}: peer did not record the partial response"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runTruncateBeforeBodyPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-truncation-connection-loss truncate-before-body"
  withPeer label exe (peerArgsTls certs "h2-truncate-before-body") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/trunc2")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /trunc2" isConnectionLostFailure
                "Failure.transport (.connectionLost detail) with nonempty detail" out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if (requestsForPath (peerRequests lines) "/trunc2").length == 1 then []
                  else [s!"{label}: expected exactly one /trunc2 request, got {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "TRUNCATE_BEFORE_BODY" lines then []
                  else [s!"{label}: peer did not record the pre-body truncation"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runCleanClosePhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-truncation-connection-loss clean-close"
  withPeer label exe (peerArgsTls certs "h2-clean-close") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/clean")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /clean" 200 2 "part".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerHasExact "RESPONSE 200 part END_STREAM" lines then []
                  else [s!"{label}: peer did not record the END_STREAM response"])
              ++ (if peerHasExact "CLOSE_NOTIFY_SENT" lines then []
                  else [s!"{label}: peer did not send close_notify"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow10 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-truncation-connection-loss"
  let fTrunc ← runTruncateStreamPhase exe certs
  let fBefore ← runTruncateBeforeBodyPhase exe certs
  let fClean ← runCleanClosePhase exe certs
  finishRow label (fTrunc ++ fBefore ++ fClean)

/-! ## Row 11 - pure negotiation capabilities, plans and prepare -/

def row11Failures : List String :=
  let httpsReq : Request :=
    { method := .get, url := { scheme := "https", host := "localhost", port := some 443, path := "/" } }
  let cleartextReq : Request :=
    { method := .get, url := { scheme := "http", host := "localhost", port := some 80, path := "/" } }
  let ftpReq : Request :=
    { method := .get, url := { scheme := "ftp", host := "example.test", port := some 21, path := "/" } }
  let configFor (pref : Http.Protocol.Preference) : TransportLeanin.Config :=
    { protocol := pref
      tlsAlpn := #["original"]
      caFile := some "/nonexistent/check-ca.pem"
      recvChunkSize := 1234 }
  let checkCap (label : String) (expected actual : Http.Protocol.Capabilities) : List String :=
    if expected == actual then [] else [s!"{label}: expected {reprStr expected}, got {reprStr actual}"]
  let planEqual (a b : Except Http.Protocol.Refusal Http.Protocol.Plan) : Bool :=
    match a, b with
    | .error first, .error second => first == second
    | .ok first, .ok second => first == second
    | _, _ => false
  let checkPlan (label : String) (expected actual : Except Http.Protocol.Refusal Http.Protocol.Plan) :
      List String :=
    if planEqual expected actual then [] else [s!"{label}: expected {reprStr expected}, got {reprStr actual}"]
  let configuredOk (cfg : TransportLeanin.Config) (plan : Http.Protocol.Plan)
      (result : TransportLeanin.Config) : List String :=
    (if result.tlsAlpn == plan.alpn then []
     else [s!"configure: expected tlsAlpn {reprStr plan.alpn}, got {reprStr result.tlsAlpn}"])
    ++ (if result.protocol == cfg.protocol && result.caFile == cfg.caFile &&
           result.recvChunkSize == cfg.recvChunkSize && result.limits == cfg.limits &&
           result.connectTimeout == cfg.connectTimeout && result.clientKind == cfg.clientKind &&
           result.tlsClientCertFile == cfg.tlsClientCertFile &&
           result.tlsClientKeyFile == cfg.tlsClientKeyFile then []
        else ["configure: changed a field other than tlsAlpn"])
  let h2TlsPlan : Http.Protocol.Plan :=
    { selected := .http2, security := .tls, alpn := #["h2"] }
  let negotiateTlsPlan : Http.Protocol.Plan :=
    { selected := .http2, security := .tls, alpn := #["h2", "http/1.1"], fallback := some .http1 }
  let h2cPlan : Http.Protocol.Plan :=
    { selected := .http2, security := .cleartext, cleartextH2 := some .priorKnowledge }
  let http1TlsPlan : Http.Protocol.Plan :=
    { selected := .http1, security := .tls, alpn := #["http/1.1"] }
  let http1CleartextPlan : Http.Protocol.Plan :=
    { selected := .http1, security := .cleartext }
  let configureCfg := configFor .http2
  let configured := TransportLeanin.Negotiation.configure configureCfg h2TlsPlan
  let configureCheck := configuredOk configureCfg h2TlsPlan configured
  checkCap "capabilities" {
      http1 := true, h2OverTls := true, h2cUpgrade := false, h2cPriorKnowledge := true }
      TransportLeanin.Negotiation.capabilities
  ++ checkCap "http1Capabilities (control)" {
      http1 := true, h2OverTls := false, h2cUpgrade := false, h2cPriorKnowledge := false }
      TransportLeanin.Negotiation.http1Capabilities
  ++ checkCap "h2cCapabilities (control)" {
      http1 := false, h2OverTls := false, h2cUpgrade := false, h2cPriorKnowledge := true }
      TransportLeanin.Negotiation.h2cCapabilities
  ++ checkPlan "plan https .http2" (.ok h2TlsPlan)
      (TransportLeanin.Negotiation.plan (configFor .http2) httpsReq)
  ++ checkPlan "plan https .negotiate" (.ok negotiateTlsPlan)
      (TransportLeanin.Negotiation.plan (configFor .negotiate) httpsReq)
  ++ configureCheck
  ++ (match TransportLeanin.Negotiation.prepare (configFor .http2) httpsReq with
      | .error refusal => [s!"prepare https .http2: expected .ok, got .error {reprStr refusal}"]
      | .ok (plan, configured) =>
          (if plan == h2TlsPlan then []
           else [s!"prepare https .http2: expected plan {reprStr h2TlsPlan}, got {reprStr plan}"])
          ++ configuredOk (configFor .http2) plan configured)
  -- Base-green preservation controls.
  ++ checkPlan "plan cleartext .negotiate h2c" (.ok h2cPlan)
      (TransportLeanin.Negotiation.plan (configFor .negotiate) cleartextReq)
  ++ checkPlan "plan cleartext .http2 h2c" (.ok h2cPlan)
      (TransportLeanin.Negotiation.plan (configFor .http2) cleartextReq)
  ++ checkPlan "plan cleartext .http1" (.ok http1CleartextPlan)
      (TransportLeanin.Negotiation.plan (configFor .http1) cleartextReq)
  ++ checkPlan "planHttp1 https .negotiate" (.ok http1TlsPlan)
      (TransportLeanin.Negotiation.planHttp1 (configFor .negotiate) httpsReq)
  ++ checkPlan "planHttp1 https .http1" (.ok http1TlsPlan)
      (TransportLeanin.Negotiation.planHttp1 (configFor .http1) httpsReq)
  ++ checkPlan "planHttp1 https .http2 refusal"
      (.error (.unsupported .http2 .tls))
      (TransportLeanin.Negotiation.planHttp1 (configFor .http2) httpsReq)
  ++ checkPlan "planH2c cleartext .negotiate" (.ok h2cPlan)
      (TransportLeanin.Negotiation.planH2c (configFor .negotiate) cleartextReq)
  ++ checkPlan "planH2c cleartext .http2" (.ok h2cPlan)
      (TransportLeanin.Negotiation.planH2c (configFor .http2) cleartextReq)
  ++ checkPlan "planH2c https .http2 refusal"
      (.error (.unsupported .http2 .tls))
      (TransportLeanin.Negotiation.planH2c (configFor .http2) httpsReq)
  ++ checkPlan "plan .http3 reserved" (.error (.reserved .http3))
      (TransportLeanin.Negotiation.plan (configFor .http3) httpsReq)
  ++ checkPlan "plan ftp unsupported scheme" (.error (.unsupportedScheme "ftp"))
      (TransportLeanin.Negotiation.plan (configFor .negotiate) ftpReq)

def runRow11 : IO Bool := do
  finishRow "tls-negotiation-capabilities-plan" row11Failures

/-! ## Row 12 - preserved H1 TLS route -/

def runH1SuccessPhase (exe : String) (certs : CertPaths) (phase : String)
    (mode : String) (protocol : Http.Protocol.Preference) : IO (List String) := do
  let label := s!"tls-h1-preserved-http1 {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port protocol (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/h1")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /h1" 200 1 "h1".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnOffered lines == ["http/1.1"] then []
                  else [s!"{label}: expected offered ALPN [http/1.1], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == ["http/1.1"] then []
                  else [s!"{label}: expected selected ALPN [http/1.1], got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHandshake lines == ["ok"] then []
                  else [s!"{label}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if peerHasExact "H2_FRAMES 0" lines then []
                  else [s!"{label}: expected H2_FRAMES 0"])
              ++ (if peerValues "H1_FIRST_LINE " lines == ["GET /h1 HTTP/1.1"] then []
                  else [s!"{label}: expected first line `GET /h1 HTTP/1.1`, got {reprStr (peerValues "H1_FIRST_LINE " lines)}"])
              ++ (if peerValues "H1_HOST " lines == [s!"localhost:{peer.port}"] then []
                  else [s!"{label}: expected Host localhost:{peer.port}, got {reprStr (peerValues "H1_HOST " lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runH1RefusalPhase (exe : String) (certs : CertPaths) (phase : String)
    (mode : String) (protocol : Http.Protocol.Preference) : IO (List String) := do
  let label := s!"tls-h1-preserved-http1 {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port protocol (some certs.ca2)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/h1")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /h1" isUntrustedCaFailure
                "Failure.transport (.transport (.tlsFailed .untrustedCa))" out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerHandshake lines == ["failed"] then []
                  else [s!"{label}: expected peer handshake failed, got {reprStr (peerHandshake lines)}"])
              ++ (if peerHasExact "NO_PREFACE" lines && peerHasExact "NO_REQUEST" lines then []
                  else [s!"{label}: expected NO_PREFACE and NO_REQUEST"])
              ++ (if peerAppBytesAllZero lines then []
                  else [s!"{label}: expected zero decrypted application bytes"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow12 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h1-preserved-http1"
  let fH1 ← runH1SuccessPhase exe certs "http1-h1-only" "h1-only" .http1
  let fH1Ref ← runH1RefusalPhase exe certs "http1-untrusted-ca" "h1-only" .http1
  finishRow label (fH1 ++ fH1Ref)

/-! ## Row 13 - preserved cleartext h2c route -/

def runH2cPhase (exe : String) (phase : String)
    (protocol : Http.Protocol.Preference)
    (firstPath secondPath : String) : IO (List String) := do
  let label := s!"h2c-cleartext-preserved {phase}"
  withPeer label exe peerArgsPlain fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "http" "127.0.0.1" peer.port protocol
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let firstBody := (firstPath.drop 1).toString
          let secondBody := (secondPath.drop 1).toString
          let firstOut ← Standalone.run standalone
            (requestFor "http" "127.0.0.1" peer.port firstPath)
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} {firstPath}" 200 2 firstBody.toUTF8 firstOut)
          let secondOut ← Standalone.run standalone
            (requestFor "http" "127.0.0.1" peer.port secondPath)
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} {secondPath}" 200 2 secondBody.toUTF8 secondOut)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let paths := requests.map fun entry => entry.2.2
          let streamFirst := requestStreamForPath? requests firstPath
          let streamSecond := requestStreamForPath? requests secondPath
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if peerHasExact "TLS_RECORD_BYTES 0" lines then []
                  else [s!"{label}: peer did not report zero TLS record bytes"])
              ++ (if paths == [firstPath, secondPath] then []
                  else [s!"{label}: expected paths {reprStr [firstPath, secondPath]}, got {reprStr paths}"])
              ++ (if requests.all (fun entry => entry.1 == 0) then []
                  else [s!"{label}: expected both requests on connection 0"])
              ++ (match streamFirst, streamSecond with
                  | some a, some b =>
                      (if isPositiveOdd a && isPositiveOdd b then []
                       else [s!"{label}: stream ids {a}/{b} are not positive odd"])
                      ++ (if a != b then [] else [s!"{label}: reuse request reused stream id {a}"])
                  | _, _ => [s!"{label}: missing stream ids for both requests"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow13 (exe : String) : IO Bool := do
  let label := "h2c-cleartext-preserved"
  let fNeg ← runH2cPhase exe "negotiate" .negotiate "/neg-one" "/neg-two"
  let fH2 ← runH2cPhase exe "http2" .http2 "/h2-one" "/h2-two"
  finishRow label (fNeg ++ fH2)

/-! ## Row 14 - non-retaining TLS HTTP/2 streaming, scoping and reuse -/

def runNonRetainingH2NonretainingPhase (exe : String) (certs : CertPaths) :
    IO (List String) := do
  let label := "tls-h2-non-retaining-streaming h2-nonretaining"
  let headersEvents : List (String × String) :=
    [("content-type", "text/event-stream"), ("x-stream-id", "nr-events")]
  let trailersEvents : List (String × String) :=
    [("x-checksum", "nr-sum"), ("x-tail", "done")]
  let headersReuse : List (String × String) :=
    [("content-type", "text/plain"), ("x-stream-id", "nr-reuse")]
  let headersRetain : List (String × String) :=
    [("content-type", "text/plain"), ("x-stream-id", "nr-retain")]
  let trailersRetain : List (String × String) :=
    [("x-tail", "retained")]
  withPeer label exe (peerArgsTls certs "h2-nonretaining") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/nr-events") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef [s!"{label}: openStream /nr-events failed: {reprStr failure}"]
          | .ok hEvents => do
              let head ← StreamHandle.next? hEvents
              let d1 ← StreamHandle.next? hEvents
              let d2 ← StreamHandle.next? hEvents
              let trails ← StreamHandle.next? hEvents
              let endOut ← StreamHandle.next? hEvents
              let noneOut ← StreamHandle.next? hEvents
              let await1 ← StreamHandle.await hEvents
              let await2 ← StreamHandle.await hEvents
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} /nr-events head" head 200 headersEvents
                  ++ expectTlsDataEvent s!"{label} /nr-events data alpha" d1 "alpha".toUTF8
                  ++ expectTlsDataEvent s!"{label} /nr-events data beta" d2 "beta".toUTF8
                  ++ expectTlsTrailersEvent s!"{label} /nr-events trailers" trails trailersEvents
                  ++ expectTlsEndEvent s!"{label} /nr-events end" endOut
                  ++ expectTlsNextNone s!"{label} /nr-events after end" noneOut
                  ++ expectTlsAwaitEmptyBody s!"{label} /nr-events await" 200 headersEvents
                       trailersEvents await1
                  ++ expectTlsAwaitCached s!"{label} /nr-events await" 200 headersEvents
                       trailersEvents await1 await2)
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/nr-reuse") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef [s!"{label}: openStream /nr-reuse failed: {reprStr failure}"]
          | .ok hReuse => do
              let head ← StreamHandle.next? hReuse
              let dataOut ← StreamHandle.next? hReuse
              let endOut ← StreamHandle.next? hReuse
              let noneOut ← StreamHandle.next? hReuse
              let awaitOut ← StreamHandle.await hReuse
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} /nr-reuse head" head 200 headersReuse
                  ++ expectTlsDataEvent s!"{label} /nr-reuse data" dataOut "reuse-body".toUTF8
                  ++ expectTlsEndEvent s!"{label} /nr-reuse end" endOut
                  ++ expectTlsNextNone s!"{label} /nr-reuse after end" noneOut
                  ++ expectTlsAwaitEmptyBody s!"{label} /nr-reuse await" 200 headersReuse
                       [] awaitOut)
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/nr-retain") .streaming
              (options := {}) with
          | .error failure =>
              noteFailures failRef [s!"{label}: openStream /nr-retain failed: {reprStr failure}"]
          | .ok hRetain => do
              let head ← StreamHandle.next? hRetain
              let d1 ← StreamHandle.next? hRetain
              let d2 ← StreamHandle.next? hRetain
              let trails ← StreamHandle.next? hRetain
              let endOut ← StreamHandle.next? hRetain
              let noneOut ← StreamHandle.next? hRetain
              let awaitOut ← StreamHandle.await hRetain
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} /nr-retain head" head 200 headersRetain
                  ++ expectTlsDataEvent s!"{label} /nr-retain data ret-" d1 "ret-".toUTF8
                  ++ expectTlsDataEvent s!"{label} /nr-retain data ain" d2 "ain".toUTF8
                  ++ expectTlsTrailersEvent s!"{label} /nr-retain trailers" trails trailersRetain
                  ++ expectTlsEndEvent s!"{label} /nr-retain end" endOut
                  ++ expectTlsNextNone s!"{label} /nr-retain after end" noneOut
                  ++ expectTlsAwaitRetained s!"{label} /nr-retain await" 200 headersRetain
                       "ret-ain".toUTF8 trailersRetain awaitOut)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let paths := requests.map fun entry => entry.2.2
          let conns := requests.map fun entry => entry.1
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnOffered lines == ["h2"] then []
                  else [s!"{label}: expected offered ALPN [h2], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == ["h2"] then []
                  else [s!"{label}: expected selected ALPN [h2], got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if peerHasPositiveAppBytes lines then []
                  else [s!"{label}: peer did not observe positive decrypted application bytes"])
              ++ (if paths == ["/nr-events", "/nr-reuse", "/nr-retain"] then []
                  else [s!"{label}: expected paths [/nr-events, /nr-reuse, /nr-retain], got {reprStr paths}"])
              ++ (if conns.all (· == 0) && conns.length == 3 then []
                  else [s!"{label}: expected all three requests on connection 0, got {reprStr conns}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runNonRetainingSignalPhase (exe : String) (certs : CertPaths) (phase mode pathA pathB : String)
    (useDeadline : Bool)
    (pred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : IO (List String) := do
  let label := s!"tls-h2-non-retaining-streaming {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let signal (handle : StreamHandle) :
        LeanIn.Task.Async (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
          Unit) :=
      if useDeadline then StreamHandle.deadline handle else StreamHandle.cancel handle
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port pathA) .streaming
            (options := { retainBody := false })
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port pathB) .streaming
            (options := { retainBody := false })
          match aOut, bOut with
          | .ok a, .ok b => do
              let signalOut ← signal a
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} first signal on A" signalOut)
              let aNext ← StreamHandle.next? a
              let aNext2 ← StreamHandle.next? a
              let aAwait ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} A next?" pred detail aNext
                  ++ expectStreamFailure s!"{label} A sticky next?" pred detail aNext2
                  ++ expectStreamFailure s!"{label} A await" pred detail aAwait)
              let bHead ← StreamHandle.next? b
              let bData ← StreamHandle.next? b
              let bEnd ← StreamHandle.next? b
              let bNone ← StreamHandle.next? b
              let bAwait ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} sibling head" bHead 200 []
                  ++ expectTlsDataEvent s!"{label} sibling data" bData "sibling".toUTF8
                  ++ expectTlsEndEvent s!"{label} sibling end" bEnd
                  ++ expectTlsNextNone s!"{label} sibling after end" bNone
                  ++ expectTlsAwaitEmptyBody s!"{label} sibling await" 200 [] [] bAwait)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let streamA := requestStreamForPath? requests pathA
              let rstLines := peerValues "RST_CLIENT " lines
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
                  ++ (if (requests.map fun entry => entry.2.2) == [pathA, pathB] then []
                      else [s!"{label}: expected paths {reprStr [pathA, pathB]}, got {reprStr (requests.map fun entry => entry.2.2)}"])
                  ++ (if requests.all (fun entry => entry.1 == 0) then []
                      else [s!"{label}: expected both requests on connection 0"])
                  ++ (match streamA with
                      | some id =>
                          (if rstLines == [s!"{id} 8"] then []
                           else [s!"{label}: expected one client RST_STREAM {id} 8, got {reprStr rstLines}"])
                          ++ (if peerValues "RST_VALIDATED " lines == [toString id] then []
                              else [s!"{label}: peer did not validate the signaled stream {id}, got {reprStr (peerValues "RST_VALIDATED " lines)}"])
                      | none => [s!"{label}: missing stream id for {pathA}"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe the connection close"])
                  ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                      else [s!"{label}: peer observed an HTTP/1.1 request head"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream {pathA} failed: {reprStr f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream {pathB} failed: {reprStr f}"] | _ => []))
              let _ ← Standalone.close standalone
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runNonRetainingResetPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "tls-h2-non-retaining-streaming h2-reset"
  withPeer label exe (peerArgsTls certs "h2-reset") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/nr-reset-a") .streaming
            (options := { retainBody := false })
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/nr-reset-b") .streaming
            (options := { retainBody := false })
          match aOut, bOut with
          | .ok a, .ok b => do
              let aNext ← StreamHandle.next? a
              let aNext2 ← StreamHandle.next? a
              let aAwait ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} /nr-reset-a next?" (isResetStream 7)
                    "StreamPolicyFailure .stream (.transport (.transport (.receiveFailed \"HTTP/2 protocol refusal: ProtocolError.reset 7\")))"
                    aNext
                  ++ expectStreamFailure s!"{label} /nr-reset-a sticky next?" (isResetStream 7)
                    "StreamPolicyFailure .stream (.transport (.transport (.receiveFailed \"HTTP/2 protocol refusal: ProtocolError.reset 7\")))"
                    aNext2
                  ++ expectStreamFailure s!"{label} /nr-reset-a await" (isResetStream 7)
                    "StreamPolicyFailure .stream (.transport (.transport (.receiveFailed \"HTTP/2 protocol refusal: ProtocolError.reset 7\")))"
                    aAwait)
              let bHead ← StreamHandle.next? b
              let bData ← StreamHandle.next? b
              let bEnd ← StreamHandle.next? b
              let bNone ← StreamHandle.next? b
              let bAwait ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} /nr-reset-b head" bHead 200 []
                  ++ expectTlsDataEvent s!"{label} /nr-reset-b data" bData "nr-reset-b".toUTF8
                  ++ expectTlsEndEvent s!"{label} /nr-reset-b end" bEnd
                  ++ expectTlsNextNone s!"{label} /nr-reset-b after end" bNone
                  ++ expectTlsAwaitEmptyBody s!"{label} /nr-reset-b await" 200 [] [] bAwait)
              match ← Standalone.openStream standalone
                  (requestFor "https" "localhost" peer.port "/nr-after") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label}: openStream /nr-after failed: {reprStr failure}"]
              | .ok after => do
                  let head ← StreamHandle.next? after
                  let dataOut ← StreamHandle.next? after
                  let endOut ← StreamHandle.next? after
                  let noneOut ← StreamHandle.next? after
                  let awaitOut ← StreamHandle.await after
                  let _ ← noteFailures failRef
                    (expectTlsHeadEvent s!"{label} /nr-after head" head 200 []
                      ++ expectTlsDataEvent s!"{label} /nr-after data" dataOut "nr-after".toUTF8
                      ++ expectTlsEndEvent s!"{label} /nr-after end" endOut
                      ++ expectTlsNextNone s!"{label} /nr-after after end" noneOut
                      ++ expectTlsAwaitEmptyBody s!"{label} /nr-after await" 200 [] [] awaitOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let conns := requests.map fun entry => entry.1
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if paths == ["/nr-reset-a", "/nr-reset-b", "/nr-after"] then []
                      else [s!"{label}: expected paths [/nr-reset-a, /nr-reset-b, /nr-after], got {reprStr paths}"])
                  ++ (if conns.all (· == 0) && conns.length == 3 then []
                      else [s!"{label}: expected all three requests on connection 0, got {reprStr conns}"])
                  ++ (match requestStreamForPath? requests "/nr-reset-a" with
                      | some id =>
                          if peerValues "RST_SENT " lines == [s!"{id} 7"] then []
                          else [s!"{label}: expected RST_SENT [{id} 7], got {reprStr (peerValues "RST_SENT " lines)}"]
                      | none => [s!"{label}: missing stream id for /nr-reset-a"])
                  ++ (if peerHasExact "CLIENT_RST none" lines &&
                         peerValues "CLIENT_RST " lines == ["none"] then []
                      else [s!"{label}: expected no client RST_STREAM, got {reprStr (peerValues "CLIENT_RST " lines)}"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe the connection close"])
                  ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                      else [s!"{label}: peer observed an HTTP/1.1 request head"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /nr-reset-a failed: {reprStr f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /nr-reset-b failed: {reprStr f}"] | _ => []))
              let _ ← Standalone.close standalone
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow14 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "tls-h2-non-retaining-streaming"
  let fEvents ← runNonRetainingH2NonretainingPhase exe certs
  let fCancel ← runNonRetainingSignalPhase exe certs "cancel" "h2-signal-cancel"
    "/nr-cancel-a" "/nr-cancel-b" false isCancelledStream ".stream (.cancelled)"
  let fDeadline ← runNonRetainingSignalPhase exe certs "deadline" "h2-signal-deadline"
    "/nr-deadline-a" "/nr-deadline-b" true isDeadlineStream ".stream (.deadline)"
  let fReset ← runNonRetainingResetPhase exe certs
  finishRow label (fEvents ++ fCancel ++ fDeadline ++ fReset)

/-! ## Row 15 - adaptive HTTPS negotiate selects H2 -/

def runRow15 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-negotiate-h2-selected"
  let failures ← withPeer label exe (peerArgsTls certs "serve-adaptive") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (maxConnections := 8)
    let failRef ← Std.Mutex.new ([] : List String)
    let readId (tag : String)
        (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
          (Option UInt32)) : Option Nat × List String :=
      match outcome with
      | .ok (some id) =>
          let n := id.toNat
          (some n, if isPositiveOdd n then []
                    else [s!"{label} {tag}: stream id {n} is not positive odd"])
      | .ok none => (none, [s!"{label} {tag}: streamId? returned none"])
      | .error failure => (none, [s!"{label} {tag}: streamId? failed: {reprStr failure}"])
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/adaptive-a") .awaitOnly
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/adaptive-b") .awaitOnly
          let cOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/adaptive-c") .awaitOnly
          match aOut, bOut, cOut with
          | .ok hA, .ok hB, .ok hC => do
              let rA ← StreamHandle.await hA
              let rB ← StreamHandle.await hB
              let rC ← StreamHandle.await hC
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} /adaptive-a" 200 2 "adaptive-a".toUTF8 rA
                  ++ expectStreamOk s!"{label} /adaptive-b" 200 2 "adaptive-b".toUTF8 rB
                  ++ expectStreamOk s!"{label} /adaptive-c" 200 2 "adaptive-c".toUTF8 rC)
              let idAOut ← StreamHandle.streamId? hA
              let idBOut ← StreamHandle.streamId? hB
              let idCOut ← StreamHandle.streamId? hC
              let (idA, fA) := readId "/adaptive-a" idAOut
              let (idB, fB) := readId "/adaptive-b" idBOut
              let (idC, fC) := readId "/adaptive-c" idCOut
              let ids := [idA, idB, idC].filterMap id
              let distinct :=
                ids.length == 3 && ids.all fun id => (ids.filter (· == id)).length == 1
              let _ ← noteFailures failRef
                (fA ++ fB ++ fC
                  ++ (if distinct then []
                      else [s!"{label}: concurrent stream ids are not distinct: {reprStr ids}"]))
              let seqOut ← Standalone.openStream standalone
                (requestFor "https" "localhost" peer.port "/adaptive-seq") .awaitOnly
              let idSeq ← match seqOut with
                | .ok hSeq => do
                    let rSeq ← StreamHandle.await hSeq
                    let _ ← noteFailures failRef
                      (expectStreamOk s!"{label} /adaptive-seq" 200 2
                        "adaptive-seq".toUTF8 rSeq)
                    let seqIdOut ← StreamHandle.streamId? hSeq
                    let (idSeq, fSeq) := readId "/adaptive-seq" seqIdOut
                    let _ ← noteFailures failRef
                      (fSeq
                        ++ (match idSeq with
                            | some id =>
                                if ids.all (· != id) then []
                                else [s!"{label}: /adaptive-seq stream id {id} is not distinct from concurrent ids {reprStr ids}"]
                            | none => []))
                    pure idSeq
                | .error failure => do
                    let _ ← noteFailures failRef
                      [s!"{label}: openStream /adaptive-seq failed: {reprStr failure}"]
                    pure (none : Option Nat)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let conns := requests.map fun entry => entry.1
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnOffered lines == ["h2,http/1.1"] then []
                      else [s!"{label}: expected offered ALPN [h2,http/1.1], got {reprStr (peerAlpnOffered lines)}"])
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected selected ALPN [h2], got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHandshake lines == ["ok"] then []
                      else [s!"{label}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
                  ++ (if peerHasExact "PREFACE" lines then []
                      else [s!"{label}: peer did not observe the HTTP/2 preface"])
                  ++ (if peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: peer did not observe the client SETTINGS frame"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if paths == ["/adaptive-a", "/adaptive-b", "/adaptive-c", "/adaptive-seq"] then []
                      else [s!"{label}: expected request paths [/adaptive-a, /adaptive-b, /adaptive-c, /adaptive-seq], got {reprStr paths}"])
                  ++ (if conns.all (· == 0) then []
                      else [s!"{label}: expected all requests on connection 0, got {reprStr conns}"])
                  ++ pathBindingFailures label requests
                      [("/adaptive-a", idA), ("/adaptive-b", idB), ("/adaptive-c", idC),
                       ("/adaptive-seq", idSeq)]
                  ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                      else [s!"{label}: peer observed an HTTP/1.1 request head"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe the connection close"]))
          | _, _, _ => do
              noteFailures failRef
                ((match aOut with | .error f => [s!"{label}: openStream /adaptive-a failed: {reprStr f}"] | _ => [])
                 ++ (match bOut with | .error f => [s!"{label}: openStream /adaptive-b failed: {reprStr f}"] | _ => [])
                 ++ (match cOut with | .error f => [s!"{label}: openStream /adaptive-c failed: {reprStr f}"] | _ => []))
              let closeOut ← Standalone.close standalone
              noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close after open failure" closeOut)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 16 - adaptive HTTPS negotiate selects H1 -/

def runRow16 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-negotiate-h1-selected"
  let failures ← withPeer label exe (peerArgsTls certs "serve-adaptive-h1") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let one ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/adaptive-h1-one")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /adaptive-h1-one" 200 1 "adaptive-h1-one".toUTF8 one)
          let two ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/adaptive-h1-two")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /adaptive-h1-two" 200 1 "adaptive-h1-two".toUTF8 two)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let expectedFirstLines :=
            ["GET /adaptive-h1-one HTTP/1.1", "GET /adaptive-h1-two HTTP/1.1"]
          let expectedHosts := [s!"localhost:{peer.port}", s!"localhost:{peer.port}"]
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnOffered lines == ["h2,http/1.1"] then []
                  else [s!"{label}: expected offered ALPN [h2,http/1.1], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == ["http/1.1"] then []
                  else [s!"{label}: expected selected ALPN [http/1.1], got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHandshake lines == ["ok"] then []
                  else [s!"{label}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
              ++ (if peerValues "H1_FIRST_LINE " lines == expectedFirstLines then []
                  else [s!"{label}: expected first lines {reprStr expectedFirstLines}, got {reprStr (peerValues "H1_FIRST_LINE " lines)}"])
              ++ (if peerValues "H1_HOST " lines == expectedHosts then []
                  else [s!"{label}: expected Host {reprStr expectedHosts}, got {reprStr (peerValues "H1_HOST " lines)}"])
              ++ (if peerHasExact "H2_FRAMES 0" lines then []
                  else [s!"{label}: expected H2_FRAMES 0"])
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if (peerValues "REQUEST " lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerValues "REQUEST " lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 17 - adaptive HTTPS negotiate with no ALPN selects H1 -/

def runRow17 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-negotiate-no-alpn-h1"
  let failures ← withPeer label exe (peerArgsTls certs "serve-h1-no-alpn") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/adaptive-noalpn")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /adaptive-noalpn" 200 1
              "adaptive-noalpn".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnOffered lines == ["h2,http/1.1"] then []
                  else [s!"{label}: expected offered ALPN [h2,http/1.1], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == ["none"] then []
                  else [s!"{label}: expected selected ALPN [none], got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHandshake lines == ["ok"] then []
                  else [s!"{label}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
              ++ (if peerValues "H1_FIRST_LINE " lines == ["GET /adaptive-noalpn HTTP/1.1"] then []
                  else [s!"{label}: expected first line `GET /adaptive-noalpn HTTP/1.1`, got {reprStr (peerValues "H1_FIRST_LINE " lines)}"])
              ++ (if peerValues "H1_HOST " lines == [s!"localhost:{peer.port}"] then []
                  else [s!"{label}: expected Host localhost:{peer.port}, got {reprStr (peerValues "H1_HOST " lines)}"])
              ++ (if peerHasExact "H2_FRAMES 0" lines then []
                  else [s!"{label}: expected H2_FRAMES 0"])
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if (peerValues "REQUEST " lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerValues "REQUEST " lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 18 - adaptive ALPN refusal taxonomy -/

def runAdaptiveAlpnRefusalPhase (exe : String) (certs : CertPaths) (phase mode : String)
    (protocol : Http.Protocol.Preference)
    (expectedOffered expectedSelected expectedHandshake : List String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String) :
    IO (List String) := do
  let label := s!"adaptive-negotiate-alpn-unsupported {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port protocol (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/refused")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /refused" pred detail out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerAlpnOffered lines == expectedOffered then []
                  else [s!"{label}: expected offered ALPN {reprStr expectedOffered}, got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == expectedSelected then []
                  else [s!"{label}: expected selected ALPN {reprStr expectedSelected}, got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHandshake lines == expectedHandshake then []
                  else [s!"{label}: expected handshake {reprStr expectedHandshake}, got {reprStr (peerHandshake lines)}"])
              ++ (if peerHasExact "NO_PREFACE" lines && peerHasExact "NO_REQUEST" lines then []
                  else [s!"{label}: expected NO_PREFACE and NO_REQUEST"])
              ++ (if peerAppBytesAllZero lines then []
                  else [s!"{label}: expected zero decrypted application bytes, got {reprStr (peerAppBytes lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed request bytes: {reprStr (peerRequests lines)}"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow18 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-negotiate-alpn-unsupported"
  let fAdaptive ← runAdaptiveAlpnRefusalPhase exe certs "adaptive-h3-unoffered"
    "alpn-h3-unoffered" .negotiate
    ["h2,http/1.1"] ["h3"] ["failed"]
    isTlsHandshakeFailure "Failure.transport (.transport (.tlsFailed .handshake))"
  let fH2None ← runAdaptiveAlpnRefusalPhase exe certs "explicit-http2-none"
    "alpn-none" .http2
    ["h2"] ["none"] ["ok"]
    isUnsupportedAlpnNone "Failure.transport (.transport (.unsupportedAlpn \"none\"))"
  let fH2H1 ← runAdaptiveAlpnRefusalPhase exe certs "explicit-http2-h1-unoffered"
    "alpn-http11-unoffered" .http2
    ["h2"] ["http/1.1"] ["failed"]
    isTlsHandshakeFailure "Failure.transport (.transport (.tlsFailed .handshake))"
  finishRow label (fAdaptive ++ fH2None ++ fH2H1)

/-! ## Row 19 - explicit and cleartext routes preserved -/

def runRow19 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-explicit-preserved"
  let fH2 ← withPeer s!"{label} http2-serve-h2" exe (peerArgsTls certs "serve-h2")
    fun peer => do
      let phase := s!"{label} http2-serve-h2"
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let config ← makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async (List String) := do
        match ← Standalone.new e config controls with
        | .error err => do
            let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
            noteFailures failRef
              ([s!"{phase}: Standalone.new returned error {reprStr err}"]
                ++ acceptCountFailures phase 0 lines)
        | .ok standalone => do
            let _ ← noteFailures failRef (← checkAcceptCountNow phase peer 0)
            let out ← Standalone.run standalone
              (requestFor "https" "localhost" peer.port "/preserve-h2")
            let _ ← noteFailures failRef
              (expectRunOk s!"{phase} /preserve-h2" 200 2 "preserve-h2".toUTF8 out)
            let closeOut ← Standalone.close standalone
            let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{phase} close" closeOut)
            let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
            let requests := peerRequests lines
            let paths := requests.map fun entry => entry.2.2
            let conns := requests.map fun entry => entry.1
            let _ ← noteFailures failRef
              (acceptCountFailures phase 1 lines
                ++ (if peerAlpnOffered lines == ["h2"] then []
                    else [s!"{phase}: expected offered ALPN [h2], got {reprStr (peerAlpnOffered lines)}"])
                ++ (if peerAlpnSelected lines == ["h2"] then []
                    else [s!"{phase}: expected selected ALPN [h2], got {reprStr (peerAlpnSelected lines)}"])
                ++ (if peerHandshake lines == ["ok"] then []
                    else [s!"{phase}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
                ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                    else [s!"{phase}: expected PREFACE and CLIENT_SETTINGS"])
                ++ (if peerHasPositiveAppBytes lines then []
                    else [s!"{phase}: peer did not observe positive decrypted application bytes"])
                ++ (if paths == ["/preserve-h2"] then []
                    else [s!"{phase}: expected request path [/preserve-h2], got {reprStr paths}"])
                ++ (if conns.all (· == 0) then []
                    else [s!"{phase}: expected request on connection 0, got {reprStr conns}"])
                ++ (match requestStreamForPath? requests "/preserve-h2" with
                    | some id =>
                        if isPositiveOdd id then []
                        else [s!"{phase}: /preserve-h2 stream id {id} is not positive odd"]
                    | none => [s!"{phase}: missing stream id for /preserve-h2"])
                ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                    else [s!"{phase}: peer observed an HTTP/1.1 request head"])
                ++ (if peerHasExact "CLOSE 0" lines then []
                    else [s!"{phase}: peer did not observe the connection close"]))
        LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
      let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
      pure failures
  let fH1 ← withPeer s!"{label} http1-h1-only" exe (peerArgsTls certs "h1-only")
    fun peer => do
      let phase := s!"{label} http1-h1-only"
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let config ← makeStandaloneConfig "https" "localhost" peer.port .http1 (some certs.ca)
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async (List String) := do
        match ← Standalone.new e config controls with
        | .error err => do
            let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
            noteFailures failRef
              ([s!"{phase}: Standalone.new returned error {reprStr err}"]
                ++ acceptCountFailures phase 0 lines)
        | .ok standalone => do
            let _ ← noteFailures failRef (← checkAcceptCountNow phase peer 0)
            let out ← Standalone.run standalone
              (requestFor "https" "localhost" peer.port "/preserve-h1")
            let _ ← noteFailures failRef
              (expectRunOk s!"{phase} /preserve-h1" 200 1 "preserve-h1".toUTF8 out)
            let closeOut ← Standalone.close standalone
            let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{phase} close" closeOut)
            let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
            let _ ← noteFailures failRef
              (acceptCountFailures phase 1 lines
                ++ (if peerAlpnOffered lines == ["http/1.1"] then []
                    else [s!"{phase}: expected offered ALPN [http/1.1], got {reprStr (peerAlpnOffered lines)}"])
                ++ (if peerAlpnSelected lines == ["http/1.1"] then []
                    else [s!"{phase}: expected selected ALPN [http/1.1], got {reprStr (peerAlpnSelected lines)}"])
                ++ (if peerHandshake lines == ["ok"] then []
                    else [s!"{phase}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
                ++ (if peerValues "H1_FIRST_LINE " lines == ["GET /preserve-h1 HTTP/1.1"] then []
                    else [s!"{phase}: expected first line `GET /preserve-h1 HTTP/1.1`, got {reprStr (peerValues "H1_FIRST_LINE " lines)}"])
                ++ (if peerValues "H1_HOST " lines == [s!"localhost:{peer.port}"] then []
                    else [s!"{phase}: expected Host localhost:{peer.port}, got {reprStr (peerValues "H1_HOST " lines)}"])
                ++ (if peerHasExact "H2_FRAMES 0" lines then []
                    else [s!"{phase}: expected H2_FRAMES 0"])
                ++ (if !(peerHasExact "PREFACE" lines) then []
                    else [s!"{phase}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
                ++ (if (peerValues "REQUEST " lines).isEmpty then []
                    else [s!"{phase}: peer observed HTTP/2 requests: {reprStr (peerValues "REQUEST " lines)}"])
                ++ (if peerHasExact "CLOSE 0" lines then []
                    else [s!"{phase}: peer did not observe the connection close"]))
        LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
      let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
      pure failures
  let fH2c ← withPeer s!"{label} cleartext-negotiate-h2c" exe peerArgsPlain
    fun peer => do
      let phase := s!"{label} cleartext-negotiate-h2c"
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let config ← makeStandaloneConfig "http" "127.0.0.1" peer.port .negotiate
      let failRef ← Std.Mutex.new ([] : List String)
      let driver : LeanIn.Task.Async (List String) := do
        match ← Standalone.new e config controls with
        | .error err => do
            let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
            noteFailures failRef
              ([s!"{phase}: Standalone.new returned error {reprStr err}"]
                ++ acceptCountFailures phase 0 lines)
        | .ok standalone => do
            let _ ← noteFailures failRef (← checkAcceptCountNow phase peer 0)
            let out ← Standalone.run standalone
              (requestFor "http" "127.0.0.1" peer.port "/preserve-h2c")
            let _ ← noteFailures failRef
              (expectRunOk s!"{phase} /preserve-h2c" 200 2 "preserve-h2c".toUTF8 out)
            let closeOut ← Standalone.close standalone
            let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{phase} close" closeOut)
            let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
            let requests := peerRequests lines
            let paths := requests.map fun entry => entry.2.2
            let conns := requests.map fun entry => entry.1
            let _ ← noteFailures failRef
              (acceptCountFailures phase 1 lines
                ++ (if peerHasExact "TLS none" lines then []
                    else [s!"{phase}: peer did not observe TLS none"])
                ++ (if peerAlpnOffered lines == ["-"] then []
                    else [s!"{phase}: expected offered ALPN [-], got {reprStr (peerAlpnOffered lines)}"])
                ++ (if peerAlpnSelected lines == ["none"] then []
                    else [s!"{phase}: expected selected ALPN [none], got {reprStr (peerAlpnSelected lines)}"])
                ++ (if peerHandshake lines == ["ok"] then []
                    else [s!"{phase}: expected handshake ok, got {reprStr (peerHandshake lines)}"])
                ++ (if peerHasExact "TLS_RECORD_BYTES 0" lines then []
                    else [s!"{phase}: peer did not report zero TLS record bytes"])
                ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                    else [s!"{phase}: expected PREFACE and CLIENT_SETTINGS"])
                ++ (if peerHasPositiveAppBytes lines then []
                    else [s!"{phase}: peer did not observe positive decrypted application bytes"])
                ++ (if paths == ["/preserve-h2c"] then []
                    else [s!"{phase}: expected request path [/preserve-h2c], got {reprStr paths}"])
                ++ (if conns.all (· == 0) then []
                    else [s!"{phase}: expected request on connection 0, got {reprStr conns}"])
                ++ (match requestStreamForPath? requests "/preserve-h2c" with
                    | some id =>
                        if isPositiveOdd id then []
                        else [s!"{phase}: /preserve-h2c stream id {id} is not positive odd"]
                    | none => [s!"{phase}: missing stream id for /preserve-h2c"])
                ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                    else [s!"{phase}: peer observed an HTTP/1.1 request head"])
                ++ (if peerHasExact "CLOSE 0" lines then []
                    else [s!"{phase}: peer did not observe the connection close"]))
        LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
      let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
      pure failures
  finishRow label (fH2 ++ fH1 ++ fH2c)

/-! ## Row 20 - certificate refusal controls preserved -/

def runAdaptiveCertRefusalPhase (exe : String) (certs : CertPaths) (phase mode host caFile : String)
    (protocol : Http.Protocol.Preference)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String) :
    IO (List String) := do
  let label := s!"adaptive-cert-refusal-preserved {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" host peer.port protocol (some caFile)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" host peer.port "/refused")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /refused" pred detail out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ (if peerHandshake lines == ["failed"] then []
                  else [s!"{label}: expected peer handshake failed, got {reprStr (peerHandshake lines)}"])
              ++ (if peerHasExact "NO_PREFACE" lines && peerHasExact "NO_REQUEST" lines then []
                  else [s!"{label}: expected NO_PREFACE and NO_REQUEST"])
              ++ (if peerAppBytesAllZero lines then []
                  else [s!"{label}: expected zero decrypted application bytes, got {reprStr (peerAppBytes lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed request bytes: {reprStr (peerRequests lines)}"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow20 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-cert-refusal-preserved"
  let fAdaptiveCa ← runAdaptiveCertRefusalPhase exe certs "adaptive-untrusted-ca"
    "serve-adaptive" "localhost" certs.ca2 .negotiate
    isUntrustedCaFailure "Failure.transport (.transport (.tlsFailed .untrustedCa))"
  let fAdaptiveHost ← runAdaptiveCertRefusalPhase exe certs "adaptive-hostname-mismatch"
    "serve-adaptive" "127.0.0.1" certs.ca .negotiate
    isHostnameMismatchFailure "Failure.transport (.transport (.tlsFailed .hostnameMismatch))"
  let fH1Ca ← runAdaptiveCertRefusalPhase exe certs "explicit-http1-untrusted-ca"
    "h1-only" "localhost" certs.ca2 .http1
    isUntrustedCaFailure "Failure.transport (.transport (.tlsFailed .untrustedCa))"
  let fH1Host ← runAdaptiveCertRefusalPhase exe certs "explicit-http1-hostname-mismatch"
    "h1-only" "127.0.0.1" certs.ca .http1
    isHostnameMismatchFailure "Failure.transport (.transport (.tlsFailed .hostnameMismatch))"
  finishRow label (fAdaptiveCa ++ fAdaptiveHost ++ fH1Ca ++ fH1Host)

/-! ## Row 21 - adaptive Client per-worker selection cache -/

def runRow21 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-client-worker-cache"
  let failures ← withPeer label exe (peerArgsTls certs "serve-alternating") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let cfg := makeClientConfig .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
    let checkSettle (tag path : String) (expectedMajor : Nat)
        (settle : LeanIn.Runtime.PinnedEntrySettlement
          (Except String (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))) :
        List String :=
      match settle with
      | .completed (.ok outcome) =>
          expectRunOk tag 200 expectedMajor (boundBody path) outcome
      | .completed (.error message) => [s!"{tag}: {message}"]
      | _ => [s!"{tag}: the pinned entry did not complete"]
    let driver : LeanIn.Task.Async (List String) := do
      match ← LeanIn.Task.Async.ofIO (Client.new e cfg controls) with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Client.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok client => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let startWorker0 (path : String) (expectedMajor : Nat) :
              LeanIn.Task.Async Unit := do
            let start := LeanIn.Runtime.Pinned.startOn e 0
              (pinnedAsync (do
                let out ← Client.run client
                  (requestFor "https" "localhost" peer.port path)
                pure (Except.ok out :
                  Except String
                    (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))))
            match ← start with
            | .error refusal =>
                noteFailures failRef
                  [s!"{label} {path}: Pinned.startOn refused {reprStr refusal}"]
            | .ok entry => do
                let settle ← LeanIn.Runtime.PinnedEntry.await entry
                noteFailures failRef
                  (checkSettle s!"{label} {path}" path expectedMajor settle)
          let startWorker1 (path : String) : LeanIn.Task.Async Unit := do
            let start := LeanIn.Runtime.Pinned.startOn e 1
              (pinnedAsync (do
                let out ← Client.run client
                  (requestFor "https" "localhost" peer.port path)
                pure (Except.ok out :
                  Except String
                    (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))))
            match ← start with
            | .error refusal =>
                noteFailures failRef
                  [s!"{label} {path}: Pinned.startOn refused {reprStr refusal}"]
            | .ok entry => do
                let settle ← LeanIn.Runtime.PinnedEntry.await entry
                let _ ← noteFailures failRef
                  (match settle with
                   | .completed (.ok outcome) =>
                       expectRunOk s!"{label} {path}" 200 1 (boundBody path) outcome
                   | .completed (.error message) => [s!"{label} {path}: {message}"]
                   | .failed cause => [s!"{label} {path}: worker 1 task failed: {cause}"]
                   | .cancelled cause => [s!"{label} {path}: worker 1 task cancelled: {cause}"]
                   | .laneStopped => [s!"{label} {path}: worker 1 lane stopped"])
          let _ ← startWorker0 "/w0-a" 2
          let _ ← startWorker1 "/w1-a"
          let _ ← startWorker0 "/w0-b" 2
          let _ ← startWorker1 "/w1-b"
          let _ ← noteFailures failRef
            (← checkAcceptCountNow s!"{label} after repeats" peer 2)
          let closeOut ← runUnpinnedIO push (Client.close client)
          let _ ← noteFailures failRef
            (expectClientCloseNone s!"{label} Client.close" closeOut)
          let afterClose ← callOnWorker e 0 (pinnedAsync
            (Client.run client (requestFor "https" "localhost" peer.port "/after-close")))
          let _ ← noteFailures failRef
            (match afterClose with
             | .ok out => expectRunFailure s!"{label} post-close run" isClosedFailure
                 "Failure.transport .closed" out
             | .error message => [s!"{label} post-close run: {message}"])
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let paths := requests.map fun entry => entry.2.2
          let conns := requests.map fun entry => entry.1
          let ids := requests.map fun entry => entry.2.1
          let host := s!"localhost:{peer.port}"
          let idsOk :=
            ids.length == 2 && ids.all isPositiveOdd &&
              ids.all fun id => (ids.filter (· == id)).length == 1
          let _ ← noteFailures failRef
            (acceptCountFailures label 2 lines
              ++ (if peerAlpnOffered lines == ["h2,http/1.1", "h2,http/1.1"] then []
                  else [s!"{label}: expected offered ALPN [h2,http/1.1, h2,http/1.1], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == ["h2", "http/1.1"] then []
                  else [s!"{label}: expected selected ALPN [h2, http/1.1], got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHandshake lines == ["ok", "ok"] then []
                  else [s!"{label}: expected two handshakes ok, got {reprStr (peerHandshake lines)}"])
              ++ (if paths == ["/w0-a", "/w0-b"] then []
                  else [s!"{label}: expected H2 paths [/w0-a, /w0-b], got {reprStr paths}"])
              ++ (if conns.length == 2 && conns.all (· == 0) then []
                  else [s!"{label}: expected both H2 requests on connection 0, got {reprStr conns}"])
              ++ (if idsOk then []
                  else [s!"{label}: H2 stream ids {reprStr ids} are not distinct positive odd"])
              ++ (if peerValues "H1_FIRST_LINE " lines ==
                    ["GET /w1-a HTTP/1.1", "GET /w1-b HTTP/1.1"] then []
                  else [s!"{label}: expected worker 1 first lines [/w1-a, /w1-b], got {reprStr (peerValues "H1_FIRST_LINE " lines)}"])
              ++ (if peerValues "H1_HOST " lines == [host, host] then []
                  else [s!"{label}: expected two Host {host} entries, got {reprStr (peerValues "H1_HOST " lines)}"])
              ++ (if !(paths.any fun path => path.startsWith "/w1-") &&
                     !(peerValues "H1_FIRST_LINE " lines).any fun line => line.contains "/w0-" then []
                  else [s!"{label}: worker requests crossed connections"])
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if peerHasPositiveAppBytes lines then []
                  else [s!"{label}: peer did not observe positive decrypted application bytes"])
              ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                  else [s!"{label}: expected both connections to close, got {reprStr (peerValues "CLOSE " lines)}"])
              ++ (if peerHasExact "H2_FRAMES 0" lines then []
                  else [s!"{label}: expected H2_FRAMES 0 on the HTTP/1.1 connection"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let result? ←
      try do
        let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
        pure (some failures)
      catch error => do
        IO.println s!"FAIL {label}: driver threw: {error}"
        pure none
    try LeanIn.Runtime.Carriers.stop worker1Carriers catch _ => pure ()
    try LeanIn.Runtime.Carriers.join worker1Carriers catch _ => pure ()
    match result? with
    | some failures => pure failures
    | none => pure [s!"{label}: the carrier driver threw"]
  finishRow label failures

/-! ## Row 22 - adaptive OriginPool shared decision -/

def runRow22 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-originpool-shared-decision"
  let failures ← withPeer label exe (peerArgsTls certs "serve-adaptive") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let pool ← OriginPool.new e controls
    let cfgAB := makeClientConfig .negotiate (some certs.ca) (some pool)
    let cfgC := makeClientConfig .negotiate (some certs.caPlus) (some pool)
    let failRef ← Std.Mutex.new ([] : List String)
    let checkSettle (tag path : String)
        (settle : LeanIn.Runtime.PinnedEntrySettlement
          (Except String (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))) :
        List String :=
      match settle with
      | .completed (.ok outcome) =>
          expectRunOk tag 200 2 (boundBody path) outcome
      | .completed (.error message) => [s!"{tag}: {message}"]
      | _ => [s!"{tag}: the pinned entry did not complete"]
    let driver : LeanIn.Task.Async (List String) := do
      let newA ← LeanIn.Task.Async.ofIO (Client.new e cfgAB controls)
      let newB ← LeanIn.Task.Async.ofIO (Client.new e cfgAB controls)
      match newA, newB with
      | .ok clientA, .ok clientB => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let startA (path : String) := LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Client.run clientA (requestFor "https" "localhost" peer.port path)
              pure (.ok out)))
          let startB (path : String) := LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Client.run clientB (requestFor "https" "localhost" peer.port path)
              pure (.ok out)))
          let sA ← startA "/shared-a"
          let sB ← startB "/shared-b"
          match sA, sB with
          | .ok eA, .ok eB => do
              let rA ← LeanIn.Runtime.PinnedEntry.await eA
              let rB ← LeanIn.Runtime.PinnedEntry.await eB
              let _ ← noteFailures failRef
                (checkSettle s!"{label} /shared-a" "/shared-a" rA
                  ++ checkSettle s!"{label} /shared-b" "/shared-b" rB)
              let _ ← noteFailures failRef
                (← checkAcceptCountNow s!"{label} concurrent shared requests" peer 1)
              let closeA ← runUnpinnedIO push (Client.close clientA)
              let _ ← noteFailures failRef
                (expectClientCloseNone s!"{label} Client.close A" closeA)
              let bAfter ← callOnWorker e 0 (pinnedAsync
                (Client.run clientB (requestFor "https" "localhost" peer.port "/shared-after")))
              let _ ← noteFailures failRef
                (match bAfter with
                 | .ok out => expectRunOk s!"{label} /shared-after" 200 2
                     "shared-after".toUTF8 out
                 | .error message => [s!"{label} /shared-after: {message}"])
              let _ ← noteFailures failRef
                (← checkAcceptCountNow s!"{label} after A close" peer 1)
              let newC ← LeanIn.Task.Async.ofIO (Client.new e cfgC controls)
              match newC with
              | .error err =>
                  noteFailures failRef
                    [s!"{label}: Client.new C returned error {reprStr err}"]
              | .ok clientC => do
                  let cOut ← callOnWorker e 0 (pinnedAsync
                    (Client.run clientC (requestFor "https" "localhost" peer.port "/distinct-c")))
                  let _ ← noteFailures failRef
                    (match cOut with
                     | .ok out => expectRunOk s!"{label} /distinct-c" 200 2
                         "distinct-c".toUTF8 out
                     | .error message => [s!"{label} /distinct-c: {message}"])
                  let _ ← noteFailures failRef
                    (← checkAcceptCountNow s!"{label} distinct CA path" peer 2)
                  let closeC ← runUnpinnedIO push (Client.close clientC)
                  let _ ← noteFailures failRef
                    (expectClientCloseNone s!"{label} Client.close C" closeC)
                  let _ ← noteFailures failRef
                    (← checkAcceptCountNow s!"{label} after C close" peer 2)
              let closeB ← runUnpinnedIO push (Client.close clientB)
              let _ ← noteFailures failRef
                (expectClientCloseNone s!"{label} Client.close B" closeB)
              let _ ← runUnpinnedIO push (OriginPool.close pool)
              let _ ← runUnpinnedIO push (OriginPool.close pool)
              let closedNew ← LeanIn.Task.Async.ofIO (Client.new e cfgAB controls)
              let _ ← noteFailures failRef
                (match closedNew with
                 | .error .closed => []
                 | .error err =>
                     [s!"{label}: Client.new on closed pool expected .closed, got {reprStr err}"]
                 | .ok _ => [s!"{label}: Client.new on closed pool succeeded"])
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let expectedPaths :=
                ["/shared-a", "/shared-b", "/shared-after", "/distinct-c"]
              let eachOnce :=
                requests.length == expectedPaths.length &&
                  expectedPaths.all fun p =>
                    (requests.filter fun entry => entry.2.2 == p).length == 1
              let sharedPaths := ["/shared-a", "/shared-b", "/shared-after"]
              let sharedEntries :=
                requests.filter fun entry => sharedPaths.contains entry.2.2
              let sharedConns := sharedEntries.map fun entry => entry.1
              let sharedOne :=
                sharedConns.length == sharedPaths.length &&
                  sharedConns.all (· == sharedConns.headD 999)
              let sharedIds := sharedEntries.map fun entry => entry.2.1
              let sharedIdsOk :=
                sharedIds.length == sharedPaths.length &&
                  sharedIds.all isPositiveOdd &&
                  sharedIds.all fun id => (sharedIds.filter (· == id)).length == 1
              let distinctConn := requestConnForPath? requests "/distinct-c"
              let _ ← noteFailures failRef
                (acceptCountFailures label 2 lines
                  ++ (if peerAlpnOffered lines == ["h2,http/1.1", "h2,http/1.1"] then []
                      else [s!"{label}: expected offered ALPN [h2,http/1.1, h2,http/1.1], got {reprStr (peerAlpnOffered lines)}"])
                  ++ (if peerAlpnSelected lines == ["h2", "h2"] then []
                      else [s!"{label}: expected selected ALPN [h2, h2], got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHandshake lines == ["ok", "ok"] then []
                      else [s!"{label}: expected two handshakes ok, got {reprStr (peerHandshake lines)}"])
                  ++ (if eachOnce then []
                      else [s!"{label}: expected each of {reprStr expectedPaths} once, got {reprStr (requests.map fun entry => entry.2.2)}"])
                  ++ (if sharedOne then []
                      else [s!"{label}: shared paths did not stay on one connection: {reprStr sharedConns}"])
                  ++ (if sharedIdsOk then []
                      else [s!"{label}: shared stream ids {reprStr sharedIds} are not distinct positive odd"])
                  ++ (match distinctConn, sharedConns.head? with
                      | some conn, some shared =>
                          (if conn != shared then []
                           else [s!"{label}: /distinct-c shared connection {conn}"])
                      | _, _ => [s!"{label}: missing connection binding for /distinct-c or shared paths"])
                  ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                      else [s!"{label}: expected both connections to close, got {reprStr (peerValues "CLOSE " lines)}"])
                  ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                      else [s!"{label}: peer observed an HTTP/1.1 request head"]))
          | _, _ =>
              noteFailures failRef
                [s!"{label}: Pinned.startOn refused a concurrent shared request"]
              let _ ← runUnpinnedIO push (Client.close clientA)
              let _ ← runUnpinnedIO push (Client.close clientB)
              let _ ← runUnpinnedIO push (OriginPool.close pool)
              let _ ← LeanIn.Task.Async.ofIO peer.finish
              pure ()
      | _, _ =>
          noteFailures failRef
            ((match newA with
              | .error err => [s!"{label}: Client.new A returned error {reprStr err}"]
              | _ => [])
             ++ (match newB with
                 | .error err => [s!"{label}: Client.new B returned error {reprStr err}"]
                 | _ => []))
          let _ ← runUnpinnedIO push (OriginPool.close pool)
          let _ ← LeanIn.Task.Async.ofIO peer.finish
          pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 23 - adaptive H2 SSE multiplex -/

def runRow23 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-h2-sse-multiplex"
  let sseHeaders : List (String × String) :=
    [("content-type", "text/event-stream"), ("x-stream-id", "sse")]
  let sseTrailers : List (String × String) :=
    [("usage", "12345"), ("done", "DONE")]
  let failures ← withPeer label exe (peerArgsTls certs "serve-h2-sse") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (maxBodyBytes := 65536)
    let failRef ← Std.Mutex.new ([] : List String)
    let readId (tag : String)
        (outcome : Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error)
          (Option UInt32)) : Option Nat × List String :=
      match outcome with
      | .ok (some id) =>
          let n := id.toNat
          (some n, if isPositiveOdd n then []
                    else [s!"{label} {tag}: stream id {n} is not positive odd"])
      | .ok none => (none, [s!"{label} {tag}: streamId? returned none"])
      | .error failure => (none, [s!"{label} {tag}: streamId? failed: {reprStr failure}"])
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let openOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/sse") .streaming
            (options := { retainBody := false })
          match openOut with
          | .error failure =>
              noteFailures failRef
                [s!"{label}: openStream /sse failed: {reprStr failure}"]
          | .ok hSse => do
              let head ← StreamHandle.next? hSse
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} /sse head" head 200 sseHeaders)
              let idOut ← StreamHandle.streamId? hSse
              let (sseId, idFailure) := readId "/sse" idOut
              let _ ← noteFailures failRef idFailure
              let mut dataFailures : List String := []
              let mut recorded := false
              for i in [0:64] do
                let ev ← StreamHandle.next? hSse
                let fs := expectTlsDataEvent s!"{label} /sse data {i}" ev
                  (s!"data: item-{i}\n\n".toUTF8)
                if !fs.isEmpty && !recorded then
                  dataFailures := dataFailures ++ fs
                  recorded := true
              let _ ← noteFailures failRef dataFailures
              let sibOut ← Standalone.openStream standalone
                (requestFor "https" "localhost" peer.port "/sse-sibling") .awaitOnly
              let (sibId, sibFailures) ←
                match sibOut with
                | .error failure =>
                    let _ ← noteFailures failRef
                      [s!"{label}: openStream /sse-sibling failed: {reprStr failure}"]
                    pure (none, [])
                | .ok hSib => do
                    let rSib ← StreamHandle.await hSib
                    let fs :=
                      match rSib with
                      | .ok response =>
                          responseFailures s!"{label} /sse-sibling await" 200 2
                              "sse-sibling".toUTF8 response
                            ++ (if response.headers.isEmpty then []
                                else [s!"{label} /sse-sibling: expected empty headers, got {reprStr (tlsHeaderPairs response.headers)}"])
                            ++ (if response.trailers.isEmpty then []
                                else [s!"{label} /sse-sibling: expected empty trailers, got {reprStr (tlsHeaderPairs response.trailers)}"])
                      | .error failure =>
                          [s!"{label}: /sse-sibling await expected status 200 major 2 body \"sse-sibling\", got error {reprStr failure}"]
                    let _ ← noteFailures failRef fs
                    let sibIdOut ← StreamHandle.streamId? hSib
                    let (id, idfs) := readId "/sse-sibling" sibIdOut
                    let _ ← noteFailures failRef idfs
                    pure (id, idfs)
              let mut restFailures : List String := []
              let mut restRecorded := false
              for i in [64:1100] do
                let ev ← StreamHandle.next? hSse
                let fs := expectTlsDataEvent s!"{label} /sse data {i}" ev
                  (s!"data: item-{i}\n\n".toUTF8)
                if !fs.isEmpty && !restRecorded then
                  restFailures := restFailures ++ fs
                  restRecorded := true
              let trailersOut ← StreamHandle.next? hSse
              let endOut ← StreamHandle.next? hSse
              let noneOut ← StreamHandle.next? hSse
              let awaitOut ← StreamHandle.await hSse
              let _ ← noteFailures failRef
                (restFailures
                  ++ expectTlsTrailersEvent s!"{label} /sse trailers" trailersOut sseTrailers
                  ++ expectTlsEndEvent s!"{label} /sse end" endOut
                  ++ expectTlsNextNone s!"{label} /sse after end" noneOut
                  ++ expectTlsAwaitEmptyBody s!"{label} /sse await" 200 sseHeaders
                       sseTrailers awaitOut)
              let afterOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/sse-after")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} /sse-after" 200 2 "sse-after".toUTF8 afterOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let paths := requests.map fun entry => entry.2.2
              let conns := requests.map fun entry => entry.1
              let sseStream := requestStreamForPath? requests "/sse"
              let sibStream := requestStreamForPath? requests "/sse-sibling"
              let afterStream := requestStreamForPath? requests "/sse-after"
              let allIds := [sseStream, sibStream, afterStream].filterMap id
              let idsPositiveOdd := allIds.length == 3 && allIds.all isPositiveOdd
              let firstTwoDistinct :=
                match sseStream, sibStream with
                | some a, some b => a != b
                | _, _ => false
              let _ ← noteFailures failRef
                (acceptCountFailures label 1 lines
                  ++ (if peerAlpnOffered lines == ["h2,http/1.1"] then []
                      else [s!"{label}: expected offered ALPN [h2,http/1.1], got {reprStr (peerAlpnOffered lines)}"])
                  ++ (if peerAlpnSelected lines == ["h2"] then []
                      else [s!"{label}: expected selected ALPN [h2], got {reprStr (peerAlpnSelected lines)}"])
                  ++ (if peerHandshake lines == ["ok"] then []
                      else [s!"{label}: expected peer handshake ok, got {reprStr (peerHandshake lines)}"])
                  ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                      else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
                  ++ (if paths == ["/sse", "/sse-sibling", "/sse-after"] then []
                      else [s!"{label}: expected paths [/sse, /sse-sibling, /sse-after], got {reprStr paths}"])
                  ++ (if conns.length == 3 && conns.all (· == 0) then []
                      else [s!"{label}: expected all three requests on connection 0, got {reprStr conns}"])
                  ++ (if idsPositiveOdd then []
                      else [s!"{label}: request stream ids {reprStr allIds} are not three positive odd ids"])
                  ++ (if firstTwoDistinct then []
                      else [s!"{label}: SSE and sibling stream ids are not distinct: {reprStr (sseStream, sibStream)}"])
                  ++ pathBindingFailures label requests
                      [("/sse", sseId), ("/sse-sibling", sibId)]
                  ++ (if peerHasExact "SSE_FRAMES 1100" lines then []
                      else [s!"{label}: peer did not report SSE_FRAMES 1100"])
                  ++ (if peerHasPositiveAppBytes lines then []
                      else [s!"{label}: peer did not observe positive decrypted application bytes"])
                  ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                      else [s!"{label}: peer observed an HTTP/1.1 request head"])
                  ++ (if peerHasExact "CLOSE 0" lines then []
                      else [s!"{label}: peer did not observe the connection close"]))
          let _ ← match openOut with
            | .ok _ => pure ()
            | .error _ => do
                let closeOut ← Standalone.close standalone
                let _ ← noteFailures failRef
                  (expectStandaloneCloseNone s!"{label} close" closeOut)
                let _ ← LeanIn.Task.Async.ofIO peer.finish
                pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures
  finishRow label failures

/-! ## Row 24 - adaptive H2 GOAWAY and loss replacement -/

def runRow24GoAwayPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h2-goaway-loss-replacement goaway"
  withPeer label exe (peerArgsTls certs "h2-goaway") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let peerFailures (lines : List String) : List String :=
      let requests := peerRequests lines
      let paths := requests.map fun entry => entry.2.2
      let below := requestForPath? requests "/below"
      let aboveEntries := requestsForPath requests "/above"
      let freshEntries := requestsForPath requests "/fresh"
      let orderOk :=
        match lineIndex? "CLOSE 0" lines, lineIndex? "ACCEPT 1" lines with
        | some close0, some accept1 => decide (close0 < accept1)
        | _, _ => false
      acceptCountFailures label 2 lines
        ++ (if peerAlpnOffered lines == ["h2,http/1.1", "h2"] then []
            else [s!"{label}: expected offered ALPN [h2,http/1.1, h2], got {reprStr (peerAlpnOffered lines)}"])
        ++ (if peerAlpnSelected lines == ["h2", "h2"] then []
            else [s!"{label}: expected selected ALPN [h2, h2], got {reprStr (peerAlpnSelected lines)}"])
        ++ (if peerHandshake lines == ["ok", "ok"] then []
            else [s!"{label}: expected two handshakes ok, got {reprStr (peerHandshake lines)}"])
        ++ (if peerHasExact "GOAWAY_SENT 1 11" lines then []
            else [s!"{label}: peer did not report GOAWAY last 1 code 11"])
        ++ (if paths == ["/below", "/above", "/fresh"] then []
            else [s!"{label}: expected paths [/below, /above, /fresh], got {reprStr paths}"])
        ++ (if below.map (fun entry => (entry.1, entry.2.1)) == some (0, 1) then []
            else [s!"{label}: expected /below on connection 0 stream 1, got {reprStr below}"])
        ++ (if aboveEntries.length == 1 &&
               aboveEntries.head?.map (fun entry => (entry.1, entry.2.1)) == some (0, 3) then []
            else [s!"{label}: expected exactly one /above on connection 0 stream 3, got {reprStr aboveEntries}"])
        ++ (if freshEntries.length == 1 &&
               freshEntries.head?.map (fun entry => entry.1) == some 1 then []
            else [s!"{label}: expected exactly one /fresh on connection 1, got {reprStr freshEntries}"])
        ++ (if orderOk then []
            else [s!"{label}: expected CLOSE 0 before ACCEPT 1, got lines {reprStr lines}"])
        ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
            else [s!"{label}: expected both connection closes"])
        ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
            else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
        ++ (if peerHasPositiveAppBytes lines then []
            else [s!"{label}: peer did not observe positive decrypted application bytes"])
        ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
            else [s!"{label}: peer observed an HTTP/1.1 request head"])
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let cOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/below") .awaitOnly
          let dOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/above") .awaitOnly
          match cOut, dOut with
          | .ok c, .ok d => do
              let cResult ← StreamHandle.await c
              let dResult ← StreamHandle.await d
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} /below await" 200 2 "below".toUTF8 cResult
                  ++ expectStreamFailure s!"{label} /above await"
                      (isGoAwayUnprocessedStream 1)
                      "StreamPolicyFailure .stream (.transport (.goAwayUnprocessed 1))" dResult)
              let freshOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/fresh")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} /fresh" 200 2 "fresh".toUTF8 freshOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef (peerFailures lines)
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match cOut with
                  | .error f => [s!"{label}: openStream /below failed: {reprStr f}"]
                  | _ => [])
                 ++ (match dOut with
                     | .error f => [s!"{label}: openStream /above failed: {reprStr f}"]
                     | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef (peerFailures lines)
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow24LossPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h2-goaway-loss-replacement loss-replacement"
  withPeer label exe (peerArgsTls certs "h2-loss-replacement") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/loss-a")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /loss-a" isConnectionLostFailure
                "Failure.transport (.connectionLost detail) with nonempty detail" aOut)
          let bOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/loss-b")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /loss-b" 200 2 "loss-b".toUTF8 bOut)
          let cOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/loss-c")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /loss-c" 200 2 "loss-c".toUTF8 cOut)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let requests := peerRequests lines
          let paths := requests.map fun entry => entry.2.2
          let lossA := requestForPath? requests "/loss-a"
          let lossBEntries := requestsForPath requests "/loss-b"
          let lossCEntries := requestsForPath requests "/loss-c"
          let orderOk :=
            match lineIndex? "CLOSE 0" lines, lineIndex? "ACCEPT 1" lines with
            | some close0, some accept1 => decide (close0 < accept1)
            | _, _ => false
          let replacementIdsOk :=
            match lossBEntries, lossCEntries with
            | [b], [c] =>
                let bid := b.2.1
                let cid := c.2.1
                b.1 == 1 && c.1 == 1 && isPositiveOdd bid && isPositiveOdd cid && bid != cid
            | _, _ => false
          let _ ← noteFailures failRef
            (acceptCountFailures label 2 lines
              ++ (if peerAlpnOffered lines == ["h2,http/1.1", "h2"] then []
                  else [s!"{label}: expected offered ALPN [h2,http/1.1, h2], got {reprStr (peerAlpnOffered lines)}"])
              ++ (if peerAlpnSelected lines == ["h2", "h2"] then []
                  else [s!"{label}: expected selected ALPN [h2, h2], got {reprStr (peerAlpnSelected lines)}"])
              ++ (if peerHandshake lines == ["ok", "ok"] then []
                  else [s!"{label}: expected two handshakes ok, got {reprStr (peerHandshake lines)}"])
              ++ (if peerHasExact "RESPONSE 200 part NO_END_STREAM" lines then []
                  else [s!"{label}: peer did not report the partial no-END_STREAM response"])
              ++ (if paths == ["/loss-a", "/loss-b", "/loss-c"] then []
                  else [s!"{label}: expected paths [/loss-a, /loss-b, /loss-c], got {reprStr paths}"])
              ++ (if lossA.map (fun entry => entry.1) == some 0 then []
                  else [s!"{label}: expected /loss-a on connection 0, got {reprStr lossA}"])
              ++ (if replacementIdsOk then []
                  else [s!"{label}: expected /loss-b and /loss-c on connection 1 with distinct positive odd stream ids, got {reprStr (lossBEntries, lossCEntries)}"])
              ++ (if orderOk then []
                  else [s!"{label}: expected CLOSE 0 before ACCEPT 1, got lines {reprStr lines}"])
              ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                  else [s!"{label}: expected both connection closes"])
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if peerHasPositiveAppBytes lines then []
                  else [s!"{label}: peer did not observe positive decrypted application bytes"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow24 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-h2-goaway-loss-replacement"
  let fGoAway ← runRow24GoAwayPhase exe certs
  let fLoss ← runRow24LossPhase exe certs
  finishRow label (fGoAway ++ fLoss)

/-! ## Row 25 - adaptive H2 reset, cancel and deadline scoping -/

def expectExactList (label what : String) (expected actual : List String) : List String :=
  if expected == actual then []
  else [s!"{label}: expected {what} {reprStr expected}, got {reprStr actual}"]

def adaptiveH2PhasePeerFailures (label : String) (lines : List String) : List String :=
  acceptCountFailures label 1 lines
    ++ expectExactList label "offered ALPN" ["h2,http/1.1"] (peerAlpnOffered lines)
    ++ expectExactList label "selected ALPN" ["h2"] (peerAlpnSelected lines)
    ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
    ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
        else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
    ++ (if peerHasPositiveAppBytes lines then []
        else [s!"{label}: peer did not observe positive decrypted application bytes"])
    ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
        else [s!"{label}: peer observed an HTTP/1.1 request head"])
    ++ (if peerHasExact "CLOSE 0" lines then []
        else [s!"{label}: peer did not observe the connection close"])

def runAdaptiveResetPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h2-reset-cancel-deadline reset"
  withPeer label exe (peerArgsTls certs "h2-reset") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/reset-a") .awaitOnly
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/reset-b") .awaitOnly
          match aOut, bOut with
          | .ok a, .ok b => do
              let aResult ← StreamHandle.await a
              let bResult ← StreamHandle.await b
              let aId? ← StreamHandle.streamId? a
              let bId? ← StreamHandle.streamId? b
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} A await" (isResetStream 7)
                    s!"StreamPolicyFailure .stream (.transport (.transport (.receiveFailed \"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset 7)}\")))"
                    aResult
                  ++ expectStreamOk s!"{label} B await" 200 2 "reset-b".toUTF8 bResult)
              let afterOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/after")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} /after" 200 2 "after".toUTF8 afterOut)
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let streamA := requestStreamForPath? requests "/reset-a"
              let streamB := requestStreamForPath? requests "/reset-b"
              let streamAfter := requestStreamForPath? requests "/after"
              let paths := requests.map fun entry => entry.2.2
              let conns := requests.map fun entry => entry.1
              let _ ← noteFailures failRef
                (adaptiveH2PhasePeerFailures label lines
                  ++ expectExactList label "reset paths"
                       ["/reset-a", "/reset-b", "/after"] paths
                  ++ (if conns.length == 3 && conns.all (· == 0) then []
                      else [s!"{label}: expected all three requests on connection 0, got {reprStr conns}"])
                  ++ (match streamA with
                      | some id =>
                          if peerValues "RST_SENT " lines == [s!"{id} 7"] then []
                          else [s!"{label}: expected RST_SENT [{id} 7], got {reprStr (peerValues "RST_SENT " lines)}"]
                      | none => [s!"{label}: missing stream id for /reset-a"])
                  ++ (if peerHasExact "CLIENT_RST none" lines &&
                         peerValues "CLIENT_RST " lines == ["none"] then []
                      else [s!"{label}: expected no client RST_STREAM, got {reprStr (peerValues "CLIENT_RST " lines)}"])
                  ++ streamIdPairFailures label aId? bId? streamA streamB streamAfter)
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with
                  | .error f => [s!"{label}: openStream /reset-a failed: {reprStr f}"]
                  | _ => [])
                 ++ (match bOut with
                     | .error f => [s!"{label}: openStream /reset-b failed: {reprStr f}"]
                     | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef
                (adaptiveH2PhasePeerFailures label lines)
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveSignalPhase (exe : String) (certs : CertPaths) (phase mode pathA pathB : String)
    (useDeadline : Bool)
    (failurePred : Http.Session.StreamPolicyFailure TransportLeanin.Client.Error → Bool)
    (detail : String) : IO (List String) := do
  let label := s!"adaptive-h2-reset-cancel-deadline {phase}"
  withPeer label exe (peerArgsTls certs mode) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let signal (handle : StreamHandle) :
        LeanIn.Task.Async
          (Except (Http.Session.StreamPolicyFailure TransportLeanin.Client.Error) Unit) :=
      if useDeadline then StreamHandle.deadline handle else StreamHandle.cancel handle
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let aOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port pathA) .awaitOnly
          let bOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port pathB) .awaitOnly
          match aOut, bOut with
          | .ok a, .ok b => do
              let signalOut ← signal a
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} first signal on A" signalOut)
              let aResult ← StreamHandle.await a
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} A await" failurePred detail aResult)
              let repeatOut ← signal a
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} repeated signal on settled A" repeatOut)
              let bResult ← StreamHandle.await b
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} B await" 200 2 "sibling".toUTF8 bResult)
              let aId? ← StreamHandle.streamId? a
              let bId? ← StreamHandle.streamId? b
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let requests := peerRequests lines
              let streamA := requestStreamForPath? requests pathA
              let streamB := requestStreamForPath? requests pathB
              let paths := requests.map fun entry => entry.2.2
              let conns := requests.map fun entry => entry.1
              let rstLines := peerValues "RST_CLIENT " lines
              let _ ← noteFailures failRef
                (adaptiveH2PhasePeerFailures label lines
                  ++ expectExactList label "signal paths" [pathA, pathB] paths
                  ++ (if conns.length == 2 && conns.all (· == 0) then []
                      else [s!"{label}: expected both requests on connection 0, got {reprStr conns}"])
                  ++ (match streamA with
                      | some id =>
                          (if rstLines == [s!"{id} 8"] then []
                           else [s!"{label}: expected one client RST_STREAM {id} 8, got {reprStr rstLines}"])
                          ++ (if peerValues "RST_VALIDATED " lines == [toString id] then []
                              else [s!"{label}: peer did not validate signaled stream {reprStr streamA}, got {reprStr (peerValues "RST_VALIDATED " lines)}"])
                      | none => [s!"{label}: missing stream id for {pathA}"])
                  ++ (match streamA, streamB with
                      | some aStream, some bStream =>
                          (if isPositiveOdd aStream && isPositiveOdd bStream && aStream != bStream then []
                           else [s!"{label}: stream ids {aStream}/{bStream} are not distinct positive odd"])
                      | _, _ => [s!"{label}: missing stream ids for both requests"])
                  ++ (match streamIdNat? aId?, streamIdNat? bId? with
                      | some an, some bn =>
                          if streamA == some an && streamB == some bn then []
                          else [s!"{label}: handle ids {an}/{bn} differ from peer HEADERS ids {reprStr (streamA, streamB)}"]
                      | _, _ => [s!"{label}: streamId? did not report both handles"]))
              pure ()
          | _, _ => do
              noteFailures failRef
                ((match aOut with
                  | .error f => [s!"{label}: openStream {pathA} failed: {reprStr f}"]
                  | _ => [])
                 ++ (match bOut with
                     | .error f => [s!"{label}: openStream {pathB} failed: {reprStr f}"]
                     | _ => []))
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef
                (adaptiveH2PhasePeerFailures label lines)
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow25 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-h2-reset-cancel-deadline"
  let fReset ← runAdaptiveResetPhase exe certs
  let fCancel ← runAdaptiveSignalPhase exe certs "cancel" "h2-signal-cancel"
    "/cancel-a" "/cancel-b" false isCancelledStream ".stream (.cancelled)"
  let fDeadline ← runAdaptiveSignalPhase exe certs "deadline" "h2-signal-deadline"
    "/deadline-a" "/deadline-b" true isDeadlineStream ".stream (.deadline)"
  finishRow label (fReset ++ fCancel ++ fDeadline)

/-! ## Row 26 - adaptive H1 pool sizing, refusals and FIFO busy -/

def runAdaptiveH1GrowthPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h1-pool-sizing growth-refusals"
  withPeer label exe (peerArgsTls certs "serve-h1-multi") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (maxConnections := 2) (pendingLimit := 2)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let seedOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/seed-one")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /seed-one" 200 1 "seed-one".toUTF8 seedOut)
          let startRun (path : String) := LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port path)
              pure (Except.ok out :
                Except String
                  (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))))
          let gateStart ← startRun "/gate/grow"
          let held ← runUnpinnedIO push (peer.waitForExactLine "HELD 0 grow")
          if !held then
            noteFailures failRef [s!"{label}: peer did not report HELD 0 grow"]
          let bOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/grow-b")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /grow-b" 200 1 "grow-b".toUTF8 bOut)
          let released ← LeanIn.Task.Async.ofIO (peer.sendLine "RELEASE grow")
          if !released then
            noteFailures failRef [s!"{label}: peer stdin closed before RELEASE grow"]
          match gateStart with
          | .error refusal =>
              noteFailures failRef
                [s!"{label} /gate/grow: Pinned.startOn refused {reprStr refusal}"]
          | .ok entry => do
              let settle ← LeanIn.Runtime.PinnedEntry.await entry
              let _ ← noteFailures failRef
                (match settle with
                 | .completed (.ok outcome) =>
                     expectRunOk s!"{label} /gate/grow" 200 1 "gate/grow".toUTF8 outcome
                 | .completed (.error message) => [s!"{label} /gate/grow: {message}"]
                 | _ => [s!"{label} /gate/grow: the pinned entry did not complete"])
          let afterOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/after-grow")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /after-grow" 200 1 "after-grow".toUTF8 afterOut)
          let _ ← noteFailures failRef
            (← checkAcceptCountNow s!"{label} after growth" peer 2)
          let duplexOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/refuse") .duplex
          let _ ← noteFailures failRef
            (expectStreamFailure s!"{label} /refuse duplex" (isUnsupportedKindRefusal .duplex)
              ".refusal (.unsupportedKind .duplex)" duplexOut)
          let subOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/refuse") .subscription
          let _ ← noteFailures failRef
            (expectStreamFailure s!"{label} /refuse subscription"
              (isUnsupportedKindRefusal .subscription)
              ".refusal (.unsupportedKind .subscription)" subOut)
          let _ ← noteFailures failRef
            (← checkAcceptCountNow s!"{label} after refusals" peer 2)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let host := s!"localhost:{peer.port}"
          let expectedFirstLines :=
            ["GET /seed-one HTTP/1.1", "GET /gate/grow HTTP/1.1",
             "GET /grow-b HTTP/1.1", "GET /after-grow HTTP/1.1"]
          let _ ← noteFailures failRef
            (acceptCountFailures label 2 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1", "http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["http/1.1", "http/1.1"]
                   (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok", "ok"] (peerHandshake lines)
              ++ expectExactList label "H1 first lines" expectedFirstLines
                   (peerValues "H1_FIRST_LINE " lines)
              ++ expectExactList label "H1 hosts" [host, host, host, host]
                   (peerValues "H1_HOST " lines)
              ++ expectExactList label "H2 frames" ["0", "0"] (peerValues "H2_FRAMES " lines)
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "HELD 0 grow" lines && peerHasExact "GATE_OPEN 0 grow" lines then []
                  else [s!"{label}: expected HELD 0 grow and GATE_OPEN 0 grow"])
              ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                  else [s!"{label}: expected both connections to close, got {reprStr (peerValues "CLOSE " lines)}"])
              ++ (if !(peerValues "H1_FIRST_LINE " lines).any (fun line => line.contains "/refuse") then []
                  else [s!"{label}: peer observed a refused /refuse request"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveH1FifoPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h1-pool-sizing fifo-busy"
  withPeer label exe (peerArgsTls certs "serve-h1-multi") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (maxConnections := 1) (pendingLimit := 2)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let gateStart ← LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/gate/q")
              pure (Except.ok out :
                Except String
                  (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))))
          let held ← runUnpinnedIO push (peer.waitForExactLine "HELD 0 q")
          if !held then
            noteFailures failRef [s!"{label}: peer did not report HELD 0 q"]
          let startedB ← LeanIn.Task.Async.ofIO Signal.new
          let taskB ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedB push)
            Standalone.run standalone (requestFor "https" "localhost" peer.port "/queue-b"))
          let _ ← Signal.await startedB
          let startedC ← LeanIn.Task.Async.ofIO Signal.new
          let taskC ← LeanIn.Task.Async.spawn (do
            let _ ← LeanIn.Task.Async.ofIO (Signal.resolve startedC push)
            Standalone.run standalone (requestFor "https" "localhost" peer.port "/queue-c"))
          let _ ← Signal.await startedC
          let dOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/queue-d")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /queue-d" isBusyFailure
              "Failure.transport (.busy detail)" dOut)
          let released ← LeanIn.Task.Async.ofIO (peer.sendLine "RELEASE q")
          if !released then
            noteFailures failRef [s!"{label}: peer stdin closed before RELEASE q"]
          match gateStart with
          | .error refusal =>
              noteFailures failRef
                [s!"{label} /gate/q: Pinned.startOn refused {reprStr refusal}"]
          | .ok entry => do
              let settle ← LeanIn.Runtime.PinnedEntry.await entry
              let _ ← noteFailures failRef
                (match settle with
                 | .completed (.ok outcome) =>
                     expectRunOk s!"{label} /gate/q" 200 1 "gate/q".toUTF8 outcome
                 | .completed (.error message) => [s!"{label} /gate/q: {message}"]
                 | _ => [s!"{label} /gate/q: the pinned entry did not complete"])
          let bOut ← LeanIn.Task.Async.await taskB
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /queue-b" 200 1 "queue-b".toUTF8 bOut)
          let cOut ← LeanIn.Task.Async.await taskC
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /queue-c" 200 1 "queue-c".toUTF8 cOut)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let expectedFirstLines :=
            ["GET /gate/q HTTP/1.1", "GET /queue-b HTTP/1.1", "GET /queue-c HTTP/1.1"]
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["http/1.1"]
                   (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
              ++ expectExactList label "H1 first lines" expectedFirstLines
                   (peerValues "H1_FIRST_LINE " lines)
              ++ (if !(peerValues "H1_FIRST_LINE " lines).any
                     (fun line => line.contains "/queue-d") then []
                  else [s!"{label}: peer observed the refused /queue-d request"])
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "H2_FRAMES 0" lines then []
                  else [s!"{label}: expected H2_FRAMES 0"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"])
              ++ (if peerHasExact "HELD 0 q" lines && peerHasExact "GATE_OPEN 0 q" lines then []
                  else [s!"{label}: expected HELD 0 q and GATE_OPEN 0 q"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow26 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-h1-pool-sizing"
  let fGrowth ← runAdaptiveH1GrowthPhase exe certs
  let fFifo ← runAdaptiveH1FifoPhase exe certs
  finishRow label (fGrowth ++ fFifo)

/-! ## Row 27 - adaptive H1 streaming retain and abandon -/

def runAdaptiveH1ChunkedPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h1-streaming-abandon chunked-retain-nonretain"
  let chunkedHeaders : List (String × String) :=
    [("Content-Type", "text/plain"), ("Transfer-Encoding", "chunked"),
     ("Trailer", "x-tail")]
  let chunkedTrailers : List (String × String) := [("x-tail", "done")]
  withPeer label exe (peerArgsTls certs "serve-h1-multi") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (maxConnections := 1)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/chunked/ret") .streaming with
          | .error failure =>
              noteFailures failRef
                [s!"{label}: openStream /chunked/ret failed: {reprStr failure}"]
          | .ok hRet => do
              let head ← StreamHandle.next? hRet
              let (dataFailures, trails) ←
                readH1ChunkedData s!"{label} /chunked/ret data" hRet
              let endOut ← StreamHandle.next? hRet
              let noneOut ← StreamHandle.next? hRet
              let awaitOut ← StreamHandle.await hRet
              let _ ← noteFailures failRef
                (expectH1HeadEvent s!"{label} /chunked/ret head" head 200 chunkedHeaders
                  ++ dataFailures
                  ++ expectH1TrailersEvent s!"{label} /chunked/ret trailers" trails chunkedTrailers
                  ++ expectH1EndEvent s!"{label} /chunked/ret end" endOut
                  ++ expectH1NextNone s!"{label} /chunked/ret after end" noneOut
                  ++ expectH1AwaitRetained s!"{label} /chunked/ret await" 200 chunkedHeaders
                       "alphabeta".toUTF8 chunkedTrailers awaitOut)
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/chunked/nr") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef
                [s!"{label}: openStream /chunked/nr failed: {reprStr failure}"]
          | .ok hNr => do
              let head ← StreamHandle.next? hNr
              let (dataFailures, trails) ←
                readH1ChunkedData s!"{label} /chunked/nr data" hNr
              let endOut ← StreamHandle.next? hNr
              let noneOut ← StreamHandle.next? hNr
              let awaitOut ← StreamHandle.await hNr
              let _ ← noteFailures failRef
                (expectH1HeadEvent s!"{label} /chunked/nr head" head 200 chunkedHeaders
                  ++ dataFailures
                  ++ expectH1TrailersEvent s!"{label} /chunked/nr trailers" trails chunkedTrailers
                  ++ expectH1EndEvent s!"{label} /chunked/nr end" endOut
                  ++ expectH1NextNone s!"{label} /chunked/nr after end" noneOut
                  ++ expectH1AwaitEmpty s!"{label} /chunked/nr await" 200 chunkedHeaders
                       chunkedTrailers awaitOut)
          let afterOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/after-chunked")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /after-chunked" 200 1 "after-chunked".toUTF8 afterOut)
          let _ ← noteFailures failRef
            (← checkAcceptCountNow s!"{label} after chunked requests" peer 1)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let host := s!"localhost:{peer.port}"
          let expectedFirstLines :=
            ["GET /chunked/ret HTTP/1.1", "GET /chunked/nr HTTP/1.1",
             "GET /after-chunked HTTP/1.1"]
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1"] (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["http/1.1"] (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
              ++ expectExactList label "H1 first lines" expectedFirstLines
                   (peerValues "H1_FIRST_LINE " lines)
              ++ expectExactList label "H1 hosts" [host, host, host]
                   (peerValues "H1_HOST " lines)
              ++ (if peerHasExact "H2_FRAMES 0" lines then []
                  else [s!"{label}: expected H2_FRAMES 0"])
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveH1PartialPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-h1-streaming-abandon partial-abandon"
  let partialHeaders : List (String × String) :=
    [("Content-Type", "text/plain"), ("Content-Length", "100")]
  withPeer label exe (peerArgsTls certs "serve-h1-multi") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (maxConnections := 1)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/partial/p") .streaming with
          | .error failure =>
              noteFailures failRef
                [s!"{label}: openStream /partial/p failed: {reprStr failure}"]
          | .ok handle => do
              let head ← StreamHandle.next? handle
              let dataOut ← StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectH1HeadEvent s!"{label} /partial/p head" head 200 partialHeaders
                  ++ expectH1DataEvent s!"{label} /partial/p data" dataOut "partial-".toUTF8)
              let cancelOut ← StreamHandle.cancel handle
              let _ ← noteFailures failRef
                (expectStreamOkUnit s!"{label} cancel /partial/p" cancelOut)
          let afterOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/after-abandon")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /after-abandon" 200 1 "after-abandon".toUTF8 afterOut)
          let _ ← noteFailures failRef
            (← checkAcceptCountNow s!"{label} after abandon" peer 2)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let expectedFirstLines :=
            ["GET /partial/p HTTP/1.1", "GET /after-abandon HTTP/1.1"]
          let _ ← noteFailures failRef
            (acceptCountFailures label 2 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1", "http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["http/1.1", "http/1.1"]
                   (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok", "ok"] (peerHandshake lines)
              ++ expectExactList label "H1 first lines" expectedFirstLines
                   (peerValues "H1_FIRST_LINE " lines)
              ++ expectExactList label "H2 frames" ["0", "0"] (peerValues "H2_FRAMES " lines)
              ++ (if !(peerHasExact "PREFACE" lines) then []
                  else [s!"{label}: HTTP/2 PREFACE appeared on the HTTP/1.1 channel"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed HTTP/2 requests: {reprStr (peerRequests lines)}"])
              ++ (if peerHasExact "CLOSE 0" lines && peerHasExact "CLOSE 1" lines then []
                  else [s!"{label}: expected both connections to close, got {reprStr (peerValues "CLOSE " lines)}"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow27 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-h1-streaming-abandon"
  let fChunked ← runAdaptiveH1ChunkedPhase exe certs
  let fPartial ← runAdaptiveH1PartialPhase exe certs
  finishRow label (fChunked ++ fPartial)

/-! ## Row 28 - adaptive close idempotence and drain deadline -/

def runAdaptiveCloseDuringPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-close-idempotent-drain close-during-negotiation"
  withPeer label exe (peerArgsTls certs "serve-hold-handshake") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let aStart ← LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (do
              let out ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/during")
              pure (Except.ok out :
                Except String
                  (Except (Http.Session.Failure TransportLeanin.Client.Error) Response))))
          let held ← runUnpinnedIO push (peer.waitForExactLine "HELD_HANDSHAKE 0")
          if !held then
            noteFailures failRef [s!"{label}: peer did not report HELD_HANDSHAKE 0"]
          let cStart ← LeanIn.Runtime.Pinned.startOn e 0
            (pinnedAsync (Standalone.close standalone))
          let released ← LeanIn.Task.Async.ofIO (peer.sendLine "RELEASE handshake")
          if !released then
            noteFailures failRef [s!"{label}: peer stdin closed before RELEASE handshake"]
          let opened ← runUnpinnedIO push
            (peer.waitForExactLine "GATE_OPEN 0 handshake")
          if !opened then
            noteFailures failRef [s!"{label}: peer did not report GATE_OPEN 0 handshake"]
          match cStart with
          | .error refusal =>
              noteFailures failRef
                [s!"{label}: close Pinned.startOn refused {reprStr refusal}"]
          | .ok cEntry => do
              let cSettle ← LeanIn.Runtime.PinnedEntry.await cEntry
              let _ ← noteFailures failRef
                (match cSettle with
                 | .completed closeOut =>
                     expectStandaloneCloseNone s!"{label} close" closeOut
                 | .failed cause => [s!"{label} close failed: {cause}"]
                 | .cancelled cause => [s!"{label} close was cancelled: {cause}"]
                 | .laneStopped => [s!"{label} close: the pinned entry stopped its lane"])
          match aStart with
          | .error refusal =>
              noteFailures failRef
                [s!"{label} /during: Pinned.startOn refused {reprStr refusal}"]
          | .ok aEntry => do
              let aSettle ← LeanIn.Runtime.PinnedEntry.await aEntry
              let _ ← noteFailures failRef
                (match aSettle with
                 | .completed (.ok outcome) =>
                     (match outcome with
                      | .ok response =>
                          responseFailures s!"{label} /during" 200 2 "during".toUTF8 response
                      | .error failure =>
                          if isCloseDuringNegotiationFailure failure then []
                          else [s!"{label} /during: expected HTTP/2 200 major 2 body \"during\" or close-during-negotiation typed failure, got error {reprStr failure}"])
                 | .completed (.error message) => [s!"{label} /during: {message}"]
                 | _ => [s!"{label} /during: the pinned entry did not complete"])
          let close2 ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} repeated close" close2)
          let postOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/post-close")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /post-close" isClosedFailure
              "Failure.transport .closed" postOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["h2"] (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
              ++ (if peerHasExact "HELD_HANDSHAKE 0" lines &&
                     peerHasExact "GATE_OPEN 0 handshake" lines then []
                  else [s!"{label}: expected HELD_HANDSHAKE 0 and GATE_OPEN 0 handshake"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveDrainDeadlinePhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-close-idempotent-drain drain-deadline-zero"
  withPeer label exe (peerArgsTls certs "h2-hold") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (drainDeadlineMs := 0)
    let failRef ← Std.Mutex.new ([] : List String)
    let peerFailures (lines : List String) : List String :=
      let requests := peerRequests lines
      let paths := requests.map fun entry => entry.2.2
      let singleOk :=
        match requests with
        | [(0, id, path)] => path == "/hold-a" && isPositiveOdd id
        | _ => false
      acceptCountFailures label 1 lines
        ++ expectExactList label "offered ALPN" ["h2,http/1.1"] (peerAlpnOffered lines)
        ++ expectExactList label "selected ALPN" ["h2"] (peerAlpnSelected lines)
        ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
        ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
            else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
        ++ (if singleOk then []
            else [s!"{label}: expected one /hold-a request on connection 0 with a positive odd id, got {reprStr requests} (paths {reprStr paths})"])
        ++ (if peerHasPositiveAppBytes lines then []
            else [s!"{label}: peer did not observe positive decrypted application bytes"])
        ++ (if (peerValues "CLIENT_RST " lines).isEmpty then []
            else [s!"{label}: peer observed client RST_STREAM: {reprStr (peerValues "CLIENT_RST " lines)}"])
        ++ (if peerHasExact "CLOSE 0" lines then []
            else [s!"{label}: peer did not observe the connection close"])
        ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
            else [s!"{label}: peer observed an HTTP/1.1 request head"])
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let openOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/hold-a") .streaming
          match openOut with
          | .error failure => do
              noteFailures failRef
                [s!"{label}: openStream /hold-a failed: {reprStr failure}"]
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef (peerFailures lines)
              pure ()
          | .ok handle => do
              let head ← StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectTlsHeadEvent s!"{label} /hold-a head" head 200 [])
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
              let nextOut ← StreamHandle.next? handle
              let awaitOut ← StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} held next? after close" isDrainDeadlineStream
                    ".stream (.transport .drainDeadline)" nextOut
                  ++ expectStreamFailure s!"{label} held await after close" isDrainDeadlineStream
                    ".stream (.transport .drainDeadline)" awaitOut)
              let close2 ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} repeated close" close2)
              let postOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/post-close")
              let _ ← noteFailures failRef
                (expectRunFailure s!"{label} /post-close" isClosedFailure
                  "Failure.transport .closed" postOut)
              let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
              let _ ← noteFailures failRef (peerFailures lines)
              pure ()
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow28 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-close-idempotent-drain"
  let fClose ← runAdaptiveCloseDuringPhase exe certs
  let fDrain ← runAdaptiveDrainDeadlinePhase exe certs
  finishRow label (fClose ++ fDrain)

/-! ## Row 29 - adaptive TLS refusals, zero geometry and truncation -/

def runAdaptiveCertOfferedPhase (exe : String) (certs : CertPaths) (phase host caFile : String)
    (pred : Http.Session.Failure TransportLeanin.Client.Error → Bool) (detail : String) :
    IO (List String) := do
  let label := s!"adaptive-tls-refusals {phase}"
  withPeer label exe (peerArgsTls certs "serve-adaptive") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" host peer.port .negotiate (some caFile)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" host peer.port "/refused")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /refused" pred detail out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "handshake" ["failed"] (peerHandshake lines)
              ++ (if peerHasExact "NO_PREFACE" lines && peerHasExact "NO_REQUEST" lines then []
                  else [s!"{label}: expected NO_PREFACE and NO_REQUEST"])
              ++ (if peerAppBytesAllZero lines then []
                  else [s!"{label}: expected zero decrypted application bytes, got {reprStr (peerAppBytes lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed request bytes: {reprStr (peerRequests lines)}"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveZeroChunkPhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-tls-refusals zero-chunk"
  withPeer label exe (peerArgsTls certs "serve-adaptive") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
      (recvChunkSize := 0)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/zero-chunk")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} /zero-chunk" isInvalidRecvChunkFailure
              "Failure.transport (.transport .invalidRecvChunkSize)" out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let _ ← noteFailures failRef
            (← checkAcceptCountNow s!"{label} after zero-chunk" peer 0)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 0 lines
              ++ (if (peerAlpnOffered lines).isEmpty then []
                  else [s!"{label}: peer observed ALPN offers: {reprStr (peerAlpnOffered lines)}"])
              ++ (if (peerRequests lines).isEmpty then []
                  else [s!"{label}: peer observed requests: {reprStr (peerRequests lines)}"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveTruncatePhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-tls-refusals truncate"
  withPeer label exe (peerArgsTls certs "h2-truncate") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/trunc") .awaitOnly with
          | .error failure =>
              noteFailures failRef
                [s!"{label}: openStream /trunc failed: {reprStr failure}"]
          | .ok handle => do
              let result ← StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} /trunc await" isConnectionLostStream
                  "StreamPolicyFailure .stream (.transport (.connectionLost detail)) with nonempty detail"
                  result)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["h2"] (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if peerHasExact "RESPONSE 200 part NO_END_STREAM" lines then []
                  else [s!"{label}: peer did not report the partial no-END_STREAM response"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runAdaptiveCleanClosePhase (exe : String) (certs : CertPaths) : IO (List String) := do
  let label := "adaptive-tls-refusals clean-close"
  withPeer label exe (peerArgsTls certs "h2-clean-close") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let config ← makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
    let failRef ← Std.Mutex.new ([] : List String)
    let driver : LeanIn.Task.Async (List String) := do
      match ← Standalone.new e config controls with
      | .error err => do
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          noteFailures failRef
            ([s!"{label}: Standalone.new returned error {reprStr err}"]
              ++ acceptCountFailures label 0 lines)
      | .ok standalone => do
          let _ ← noteFailures failRef (← checkAcceptCountNow label peer 0)
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/clean")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} /clean" 200 2 "part".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
          let (_, lines) ← LeanIn.Task.Async.ofIO peer.finish
          let _ ← noteFailures failRef
            (acceptCountFailures label 1 lines
              ++ expectExactList label "offered ALPN" ["h2,http/1.1"]
                   (peerAlpnOffered lines)
              ++ expectExactList label "selected ALPN" ["h2"] (peerAlpnSelected lines)
              ++ expectExactList label "handshake" ["ok"] (peerHandshake lines)
              ++ (if peerHasExact "PREFACE" lines && peerHasExact "CLIENT_SETTINGS" lines then []
                  else [s!"{label}: expected PREFACE and CLIENT_SETTINGS"])
              ++ (if peerHasExact "RESPONSE 200 part END_STREAM" lines then []
                  else [s!"{label}: peer did not report the END_STREAM response"])
              ++ (if peerHasExact "CLOSE_NOTIFY_SENT" lines then []
                  else [s!"{label}: peer did not send close_notify"])
              ++ (if peerHasExact "CLOSE 0" lines then []
                  else [s!"{label}: peer did not observe the connection close"])
              ++ (if (peerValues "H1_FIRST_LINE " lines).isEmpty then []
                  else [s!"{label}: peer observed an HTTP/1.1 request head"]))
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    pure failures

def runRow29 (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "adaptive-tls-refusals"
  let fCa ← runAdaptiveCertOfferedPhase exe certs "adaptive-untrusted-ca"
    "localhost" certs.ca2
    isUntrustedCaFailure "Failure.transport (.transport (.tlsFailed .untrustedCa))"
  let fHost ← runAdaptiveCertOfferedPhase exe certs "adaptive-hostname-mismatch"
    "127.0.0.1" certs.ca
    isHostnameMismatchFailure "Failure.transport (.transport (.tlsFailed .hostnameMismatch))"
  let fZero ← runAdaptiveZeroChunkPhase exe certs
  let fTrunc ← runAdaptiveTruncatePhase exe certs
  let fClean ← runAdaptiveCleanClosePhase exe certs
  finishRow label (fCa ++ fHost ++ fZero ++ fTrunc ++ fClean)

/-! ## Entrypoint -/

def absolutePath (path : String) : Bool :=
  path.startsWith "/"

def run (args : List String) : IO UInt32 := do
  let _ := args
  let setupFailure (detail : String) : IO UInt32 := do
    IO.println s!"FAIL setup: {detail}"
    pure 1
  let peerEnv? ← IO.getEnv "TRANSPORT_LEANIN_TLS_PEER"
  match peerEnv? with
  | none =>
      setupFailure
        "TRANSPORT_LEANIN_TLS_PEER must name the compiled loopback peer executable"
  | some exe =>
      if !absolutePath exe then
        setupFailure s!"TRANSPORT_LEANIN_TLS_PEER must be an absolute path, got {reprStr exe}"
      else if !(← System.FilePath.pathExists exe) then
        setupFailure s!"the loopback peer executable is missing at {exe}"
      else do
        let certsEnv? ← IO.getEnv "TRANSPORT_LEANIN_CERTS"
        match certsEnv? with
        | none =>
            setupFailure
              "TRANSPORT_LEANIN_CERTS must name a writable certificate directory outside the repository"
        | some certsDir =>
            if !absolutePath certsDir then
              setupFailure s!"TRANSPORT_LEANIN_CERTS must be an absolute path, got {reprStr certsDir}"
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
                  let rows : List (String × IO Bool) := [
                    ("tls-h2-standalone-multiplex-reuse", runRow1 exe certs),
                    ("tls-h2-standalone-independence", runRow2 exe certs),
                    ("tls-h2-client-multiplex-reuse", runRow3 exe certs),
                    ("tls-h2-originpool-shared-refcount-key", runRow4 exe certs),
                    ("tls-h2-alpn-refusal-no-fallback", runRow5 exe certs),
                    ("tls-h2-certificate-refusals", runRow6 exe certs),
                    ("tls-h2-reset-goaway-scoping-reuse", runRow7 exe certs),
                    ("tls-h2-flow-control-zero-window", runRow8 exe certs),
                    ("tls-h2-cancel-deadline-scoping", runRow9 exe certs),
                    ("tls-h2-truncation-connection-loss", runRow10 exe certs),
                    ("tls-negotiation-capabilities-plan", runRow11),
                    ("tls-h1-preserved-http1", runRow12 exe certs),
                    ("h2c-cleartext-preserved", runRow13 exe),
                    ("tls-h2-non-retaining-streaming", runRow14 exe certs),
                    ("adaptive-negotiate-h2-selected", runRow15 exe certs),
                    ("adaptive-negotiate-h1-selected", runRow16 exe certs),
                    ("adaptive-negotiate-no-alpn-h1", runRow17 exe certs),
                    ("adaptive-negotiate-alpn-unsupported", runRow18 exe certs),
                    ("adaptive-explicit-preserved", runRow19 exe certs),
                    ("adaptive-cert-refusal-preserved", runRow20 exe certs),
                    ("adaptive-client-worker-cache", runRow21 exe certs),
                    ("adaptive-originpool-shared-decision", runRow22 exe certs),
                    ("adaptive-h2-sse-multiplex", runRow23 exe certs),
                    ("adaptive-h2-goaway-loss-replacement", runRow24 exe certs),
                    ("adaptive-h2-reset-cancel-deadline", runRow25 exe certs),
                    ("adaptive-h1-pool-sizing", runRow26 exe certs),
                    ("adaptive-h1-streaming-abandon", runRow27 exe certs),
                    ("adaptive-close-idempotent-drain", runRow28 exe certs),
                    ("adaptive-tls-refusals", runRow29 exe certs)
                  ]
                  let mut ok := true
                  for (_id, action) in rows do
                    let passed ← action
                    if !passed then
                      ok := false
                  IO.println (if ok then
                    "PASS transport-leanin-tls-h2-client-contract: all cases passed"
                  else
                    "FAIL transport-leanin-tls-h2-client-contract: one or more cases failed")
                  pure (if ok then 0 else 1)

end TlsH2ClientContract

def main (args : List String) : IO UInt32 :=
  TlsH2ClientContract.run args
