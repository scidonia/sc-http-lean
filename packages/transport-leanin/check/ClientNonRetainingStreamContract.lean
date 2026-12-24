/-
  Behavior contract for the opt-in non-retaining HTTP/1.1 `.streaming` mode of the public
  `TransportLeanin.Client` facade.

  Actor: Lean caller tasks on one- or two-worker `LeanIn.Runtime.Executor` instances driving the
  public `TransportLeanin.Client` `Standalone`, `Client` and `OriginPool` `openStream` entries
  with `kind := .streaming` and `options := { retainBody := false }`, reading the owner-bound
  `StreamHandle` `next?`/`await`/`cancel`/`deadline` outcomes, plus the default `{}` retaining
  control; the peer is the check-owned in-process loopback HTTP/1.1 server on `127.0.0.1` at an
  ephemeral port.

  Boundary: public `Standalone.new`/`openStream`/`close`, `Client.new`/`openStream`/`close`,
  `OriginPool.new`/`close`, `StreamHandle` operations and typed outcomes, plus the peer's
  observable accepts, recorded request heads/paths and connection closes, and the process
  resident memory read from `/proc/self/status` `VmRSS` for the no-retention observation. No
  private handle, pool, lane, mutex or adapter state is named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `nr-default-retaining-control` (same-run default control): one HTTP/1.1 `.streaming` stream
    with `options := {}` over the scripted 8 MiB body (256 chunks of 32 KiB with a deterministic
    byte pattern and non-empty trailers); `next?` yields `.head`, exactly the 256 `.data` pieces
    in wire order, `.trailers`, `.end`, then `.ok none`; the concatenation equals the 8 MiB
    expected bytes; `await` returns exact status/headers, the full 8 MiB body and trailers; a
    second request reuses the same accepted connection. Its resident-memory delta is printed as
    evidence, not asserted against the non-retaining ceiling.
  * `nr-event-order-no-retention`: the same 8 MiB body and trailers with `retainBody := false`;
    `next?` yields `.head` (exact status/version/headers), exactly 256 non-empty `.data` pieces
    in wire order whose concatenation equals the expected bytes, `.trailers`, `.end`, then
    `.ok none`; terminal and repeated `await` return exact status/headers/trailers with an
    empty body. Two explicitly scripted empty DATA chunks with empty trailer blocks (each a
    terminal zero-size chunk followed by an empty trailer block; HTTP/1.1 has no mid-body
    zero-length chunk) are omitted from the event stream with the exact event sequence asserted.
    Process `VmRSS` sampled before `openStream` and after terminal `await` satisfies
    `rss_after_kib - rss_before_kib <= 8192`; an unreadable status is a failure.
  * `nr-await-semantics`: with `retainBody := false` (a) `await` directly after open on a
    5 x 8 KiB body drains without retaining and returns exact status/headers/trailers with an
    empty body; (b) `next?` head and the first two pieces then `await` drains the remaining
    three and returns metadata/trailers with an empty body; (c) consume to `.end`, then two
    `await` calls return identical cached metadata/trailers/empty body and `next?` returns
    `.ok none`; (d) `cancel` after head and one chunk makes later `next?`/`await` return
    `.stream (.cancelled)` and the peer observes the carrier close; (e) `deadline` after head
    and one chunk returns `.stream (.deadline)` and observes close; (f) a peer that closes
    mid-chunked-body before the terminator makes `next?` return a typed `.stream (.transport _)`
    failure and the carrier closes.
  * `nr-max-body-bytes`: scripted 16 x 8 KiB body with `retainBody := false` and
    `maxBodyBytes := some 65536`: (a) `next?` head and 8 chunks deliver exactly 65536 bytes; the
    next `next?` returns `.refusal (.bodyTooLarge 65536)`, a repeated `next?` returns the same
    sticky refusal, and the peer observes the carrier close and a following request opening a
    fresh connection; (b) a fresh handle reading 4 chunks then `await` counts the already
    delivered 32 KiB cumulatively, returns `.refusal (.bodyTooLarge 65536)` and closes the
    carrier; (c) the same body with `maxBodyBytes := some 131072` completes with all 16 chunks
    and metadata/trailers with an empty-body `await`, reusing the carrier.
  * `nr-reuse-close-on-abandon`: `maxConnections := 1` over the HTTP/1.1 peer: (a) a
    non-retaining request consumed to `.end` and a following request reuse the same accepted
    connection (accepts == 1, both on connection 0, peer close only at standalone close);
    (b) cancel after head, deadline after head, an over-limit refusal (`maxBodyBytes := some
    8192`) and a peer mid-body read failure each leave the carrier closed and removed, with the
    following request opening a fresh connection and completing exactly.
  * `nr-multiworker-client-originpool`: a two-worker executor with carriers, one `OriginPool`
    and two HTTP/1.1 `Client`s sharing it (`maxConnections := 1`): worker 0 and worker 1 each
    open a non-retaining large-body `.streaming` request and deliver exact chunks, metadata,
    trailers and empty-body `await`; the peer counts exactly two accepted connections shared by
    both clients on each worker, a second request per worker reuses that worker's connection,
    and closing both clients then the pool closes both peer connections.
  * `nr-refusals`: (a) cleartext h2c `Standalone` and `Client` configured `.http2` refuse
    `openStream .streaming { retainBody := false }` with
    `.refusal (.unsupportedKind .streaming)` and 0 accepts / 0 request bytes; (b) an HTTP/1.1
    `Standalone` with `{ retainBody := false }` refuses `.awaitOnly`, `.duplex` and
    `.subscription` each with `.refusal (.unsupportedKind kind)` and 0 accepts / 0 request
    bytes. The existing default HTTP/2 `.streaming` control remains the pinned
    `ClientStreamingContract` CS1 row.

  Run from `packages/transport-leanin`:
    lake build transport-leanin-client-non-retaining-stream-contract &&
    lake exe transport-leanin-client-non-retaining-stream-contract

  The check uses no wall-clock sleep, elapsed-time assertion, external process, C peer, TLS or
  public network; peer close waits and gates are driven by `LeanIn.Task.Join` cells.
-/
import TransportLeanin
import TransportLeanin.Client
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

namespace ClientNonRetainingStreamContract

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
abbrev CheckExecutor := LeanIn.Runtime.Executor 256

/-! ## Reporting and value helpers -/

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

def printEvidence (label detail : String) : IO Unit := do
  IO.println s!"EVIDENCE {label}: {detail}"
  (← IO.getStdout).flush

def describeBytes (bytes : ByteArray) : String :=
  if bytes.size <= 24 then
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"
  else
    s!"<{bytes.size} octets>"

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def headersEqual (expected : List (String × String))
    (actual : Array Header) : Bool :=
  headerPairs actual == expected

def bytesEqual (expected actual : ByteArray) : Bool :=
  expected.toList == actual.toList

def describeStreamEvent? : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head response) =>
      s!"head(status={response.status.code}, version={response.version.major}, headers={reprStr (headerPairs response.headers)})"
  | some (.data bytes) => s!"data({describeBytes bytes})"
  | some (.trailers fields) => s!"trailers({reprStr (headerPairs fields)})"
  | some .end => "end"
  | some (.piece (.data bytes)) => s!"piece.data({describeBytes bytes})"
  | some (.piece (.trailers fields)) =>
      s!"piece.trailers({reprStr (headerPairs fields)})"
  | some (.message bytes) => s!"message({describeBytes bytes})"

def describeResponse (response : Response) : String :=
  s!"status {response.status.code}, version {response.version.major}, headers {reprStr (headerPairs response.headers)}, body {describeBytes response.body}, trailers {reprStr (headerPairs response.trailers)}"

def describeFailure (failure : PolicyFailure) : String := reprStr failure

def isCancelledFailure : PolicyFailure → Bool
  | .stream .cancelled => true
  | _ => false

def isDeadlineFailure : PolicyFailure → Bool
  | .stream .deadline => true
  | _ => false

def isTransportFailure : PolicyFailure → Bool
  | .stream (.transport _) => true
  | _ => false

def isBodyTooLargeRefusal (limit : Nat) : PolicyFailure → Bool
  | .refusal (.bodyTooLarge n) => n == limit
  | _ => false

def isUnsupportedKindRefusal (kind : Http.Session.StreamKind) : PolicyFailure → Bool
  | .refusal (.unsupportedKind k) => k == kind
  | _ => false

def expectStreamFailure {α : Type} (label : String)
    (pred : PolicyFailure → Bool) (detail : String)
    (outcome : Except PolicyFailure α) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then []
      else [s!"{label}: expected {detail}, got error {describeFailure failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String) (outcome : Except PolicyFailure Unit) :
    List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {describeFailure failure}"]

def expectHeadEventH1 (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) (expectedHeaders : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 1 then
          [s!"{label}: expected head version major 1, got {response.version.major}"]
         else [])
      ++ (if !headersEqual expectedHeaders response.headers then
          [s!"{label}: expected head headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected head event, got error {describeFailure failure}"]

def expectDataEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expected : ByteArray) : List String :=
  match outcome with
  | .ok (some (.data bytes)) =>
      if bytesEqual expected bytes then []
      else [s!"{label}: expected data {describeBytes expected}, got {describeBytes bytes}"]
  | .ok event => [s!"{label}: expected data event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected data event, got error {describeFailure failure}"]

def expectTrailersEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expected : List (String × String)) : List String :=
  match outcome with
  | .ok (some (.trailers fields)) =>
      if headersEqual expected fields then []
      else [s!"{label}: expected trailers {reprStr expected}, got {reprStr (headerPairs fields)}"]
  | .ok event => [s!"{label}: expected trailers event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected trailers event, got error {describeFailure failure}"]

def expectEndEvent (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok (some .end) => []
  | .ok event => [s!"{label}: expected end event, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected end event, got error {describeFailure failure}"]

def expectNextNone (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok event => [s!"{label}: expected .ok none, got {describeStreamEvent? event}"]
  | .error failure => [s!"{label}: expected .ok none, got error {describeFailure failure}"]

def responseFailuresH1 (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String)) (response : Response) : List String :=
  (if response.version.major != 1 then
    [s!"{label}: expected response version major 1, got {response.version.major}"]
   else [])
  ++ (if response.status.code != expectedStatus then
      [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
     else [])
  ++ (if !headersEqual expectedHeaders response.headers then
      [s!"{label}: expected headers {reprStr expectedHeaders}, got {reprStr (headerPairs response.headers)}"]
     else [])
  ++ (if !bytesEqual expectedBody response.body then
      [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
     else [])
  ++ (if !headersEqual expectedTrailers response.trailers then
      [s!"{label}: expected trailers {reprStr expectedTrailers}, got {reprStr (headerPairs response.trailers)}"]
     else [])

def expectAwaitResponseH1 (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String)) (expectedBody : ByteArray)
    (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      responseFailuresH1 label expectedStatus expectedHeaders expectedBody
        expectedTrailers response
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {describeFailure failure}"]

def expectAwaitResponseH1EmptyBody (label : String) (expectedStatus : Nat)
    (expectedHeaders : List (String × String))
    (expectedTrailers : List (String × String))
    (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      responseFailuresH1 label expectedStatus expectedHeaders ByteArray.empty
        expectedTrailers response
  | .error failure =>
      [s!"{label}: expected response status {expectedStatus}, got error {describeFailure failure}"]

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit :=
  LeanIn.Task.Async.ofIO do
    if !failures.isEmpty then
      ref.atomically do
        let current ← get
        set (current ++ failures)

/-! ## Join cells, signals, readiness and close records -/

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

partial def makeSignalsFrom (count : Nat) (acc : Array Signal) : IO (Array Signal) := do
  if acc.size < count then do
    let signal ← Signal.new
    makeSignalsFrom count (acc.push signal)
  else
    pure acc

def makeSignals (count : Nat) : IO (Array Signal) := makeSignalsFrom count #[]

structure Gate where
  cell : LeanIn.Task.Join Unit
  released : Std.Mutex Bool

def Gate.new : IO Gate := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let released ← Std.Mutex.new (false : Bool)
  pure { cell := cell, released := released }

def Gate.resolve (gate : Gate) (push : LeanIn.Task.Item → BaseIO Unit) : IO Unit := do
  let first ← gate.released.atomically do
    let already ← get
    if already then
      pure false
    else do
      set true
      pure true
  if first then
    LeanIn.Task.Join.resolveFirst gate.cell push ()

def Gate.await (gate : Gate) : LeanIn.Task.Async Unit :=
  awaitJoinCell gate.cell

partial def makeGatesFrom (count : Nat) (acc : Array Gate) : IO (Array Gate) := do
  if acc.size < count then do
    let gate ← Gate.new
    makeGatesFrom count (acc.push gate)
  else
    pure acc

def makeGates (count : Nat) : IO (Array Gate) := makeGatesFrom count #[]

structure CloseState where
  closed : Array Nat := #[]
  waiters : Array (Nat × LeanIn.Task.Join Unit) := #[]

structure Ready where
  state : Std.Mutex (Option (Except String Nat))
  cv : Std.Condvar

def Ready.new : IO Ready := do
  pure { state := ← Std.Mutex.new (none : Option (Except String Nat)), cv := ← Std.Condvar.new }

def Ready.publish (ready : Ready) (value : Except String Nat) : IO Unit := do
  ready.state.atomically do
    if (← get).isNone then
      set (some value)
    ready.cv.notifyAll

def Ready.wait (ready : Ready) : IO (Except String Nat) :=
  ready.state.atomicallyOnce ready.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => return value
      | none => return .error "the peer published no startup state")

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

/-! ## Deterministic byte scripts -/

def patternBytes (size start : Nat) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun offset =>
    UInt8.ofNat ((start + offset) % 251))

def makeChunks (count size seed : Nat) : Array ByteArray :=
  (Array.range count).map fun index =>
    patternBytes size ((seed + index * 37) % 251)

def expectedPatternBody (count size seed : Nat) : ByteArray :=
  ByteArray.mk ((Array.range (count * size)).map fun index =>
    let chunkIndex := index / size
    let offset := index % size
    UInt8.ofNat ((seed + chunkIndex * 37 + offset) % 251))

def hexString (n : Nat) : String :=
  let rec go (n : Nat) (acc : String) : String :=
    if n < 16 then
      let digit := if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)
      String.ofList (digit :: acc.toList)
    else
      let r := n % 16
      let digit := if r < 10 then Char.ofNat (48 + r) else Char.ofNat (87 + r)
      go (n / 16) (String.ofList (digit :: acc.toList))
  if n == 0 then "0" else go n ""

def chunkedPieceBytes (bytes : ByteArray) : ByteArray :=
  (s!"{hexString bytes.size}\r\n").toUTF8 ++ bytes ++ ("\r\n").toUTF8

def chunkedTerminator (trailers : List (String × String)) : ByteArray :=
  let headerText := trailers.foldl (fun acc (name, value) =>
    acc ++ s!"{name}: {value}\r\n") ""
  (s!"0\r\n{headerText}\r\n").toUTF8

def h1ResponseHead (statusLine : String) (headers : List (String × String)) : ByteArray :=
  let headerText := headers.foldl (fun acc (name, value) =>
    acc ++ s!"{name}: {value}\r\n") ""
  (s!"HTTP/1.1 {statusLine}\r\n{headerText}\r\n").toUTF8

def chunkedHeaders (tag : String) : List (String × String) :=
  [("content-type", "application/octet-stream"),
   ("transfer-encoding", "chunked"),
   ("x-tag", tag),
   ("connection", "keep-alive")]

/-! ## Check-owned in-process loopback HTTP/1.1 peer -/

structure H1Request where
  connId : Nat
  method : String
  path : String
  head : ByteArray
  body : ByteArray

structure H1ConnCtx where
  connId : Nat
  conn : LeanIn.Runtime.Conn
  hooks : LeanIn.Runtime.Hooks
  ackPush : LeanIn.Task.Item → BaseIO Unit

def H1ConnCtx.sendBytesSafe (ctx : H1ConnCtx) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Bool := do
  if bytes.isEmpty then
    pure true
  else do
    try
      let _ ← LeanIn.Runtime.Conn.send ctx.conn ctx.hooks bytes
      pure true
    catch _ => pure false

structure H1PeerShared where
  onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool
  clientPush : LeanIn.Task.Item → BaseIO Unit
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array H1Request)
  closeState : Std.Mutex CloseState
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

def H1PeerShared.recordFailure (shared : H1PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    let current ← get
    if current.isNone then set (some detail)

def H1PeerShared.recordRequest (shared : H1PeerShared) (request : H1Request) : IO Unit := do
  shared.requests.atomically do
    set ((← get).push request)

def H1PeerShared.nextConnId (shared : H1PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def H1PeerShared.recordClose (shared : H1PeerShared) (connId : Nat) : IO Unit := do
  let ready ← shared.closeState.atomically do
    let state ← get
    if state.closed.contains connId then
      pure ([] : List (Nat × LeanIn.Task.Join Unit))
    else
      let closed := state.closed.push connId
      let pairs := state.waiters.toList.partition
        (fun (target, _) => closed.size >= target)
      set { state with closed := closed, waiters := pairs.2.toArray }
      pure pairs.1
  for (_, cell) in ready do
    LeanIn.Task.Join.resolveFirst cell shared.clientPush ()

def H1PeerShared.push (shared : H1PeerShared) :
    IO (LeanIn.Task.Item → BaseIO Unit) := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

structure H1ParsedHead where
  method : String
  path : String
  contentLength : Nat
  chunked : Bool

def h1FindHeadEnd (buf : ByteArray) : Option Nat :=
  let rec go (i : Nat) (fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        if i + 4 > buf.size then none
        else if buf.get! i == 13 && buf.get! (i + 1) == 10 &&
            buf.get! (i + 2) == 13 && buf.get! (i + 3) == 10 then
          some (i + 4)
        else go (i + 1) fuel
  go 0 buf.size

def h1FindSub? (hay needle : ByteArray) : Option Nat :=
  let rec go (i : Nat) (fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        if i + needle.size > hay.size then none
        else if (List.range needle.size).all
            (fun j => hay.get! (i + j) == needle.get! j) then
          some i
        else go (i + 1) fuel
  if needle.isEmpty then some 0 else go 0 (hay.size + 1)

def parseH1Head (head : ByteArray) : Option H1ParsedHead :=
  match String.fromUTF8? head with
  | none => none
  | some text =>
      let lines := text.splitOn "\r\n"
      match lines with
      | [] => none
      | first :: rest =>
          match first.splitOn " " with
          | method :: path :: _ =>
              let contentLength := rest.foldl (fun acc line =>
                let lower := line.toLower
                if lower.startsWith "content-length:" then
                  let value := (line.drop 15).toString.trimAscii.toString
                  value.toNat?.getD acc
                else acc) (0 : Nat)
              let chunked := rest.any fun line =>
                let lower := line.toLower
                lower.startsWith "transfer-encoding:" &&
                  (lower.splitOn "chunked").length > 1
              some ({ method := method, path := path, contentLength := contentLength, chunked := chunked } : H1ParsedHead)
          | _ => none

partial def h1ReadHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  match h1FindHeadEnd buf with
  | some endPos => pure (some (buf.extract 0 endPos, buf.extract endPos buf.size))
  | none =>
      let outcome : Option (Option ByteArray) ← try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (some got?)
        catch _ => pure (none : Option (Option ByteArray))
      match outcome with
      | none => pure none
      | some none => pure none
      | some (some chunk) =>
          if chunk.isEmpty then h1ReadHead conn hooks buf
          else h1ReadHead conn hooks (buf ++ chunk)

partial def h1ReadExact (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) (needed : Nat) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  if buf.size >= needed then
    pure (buf.extract 0 needed, buf.extract needed buf.size)
  else
    let outcome : Option (Option ByteArray) ← try
        let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
        pure (some got?)
      catch _ => pure (none : Option (Option ByteArray))
    match outcome with
    | none => throw (IO.userError "h1 peer: connection closed before request body completed")
    | some none => throw (IO.userError "h1 peer: connection closed before request body completed")
    | some (some chunk) =>
        if chunk.isEmpty then h1ReadExact conn hooks buf needed
        else h1ReadExact conn hooks (buf ++ chunk) needed

partial def h1ReadChunkedBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) := do
  let terminator := "0\r\n\r\n".toUTF8
  match h1FindSub? buf terminator with
  | some idx =>
      let stop := idx + terminator.size
      pure (buf.extract 0 stop, buf.extract stop buf.size)
  | none =>
      let outcome : Option (Option ByteArray) ← try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (some got?)
        catch _ => pure (none : Option (Option ByteArray))
      match outcome with
      | none =>
          throw (IO.userError "h1 peer: connection closed before chunked request body ended")
      | some none =>
          throw (IO.userError "h1 peer: connection closed before chunked request body ended")
      | some (some chunk) =>
          if chunk.isEmpty then h1ReadChunkedBody conn hooks buf
          else h1ReadChunkedBody conn hooks (buf ++ chunk)

def h1ReadRequestBody (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (head : H1ParsedHead) (rest : ByteArray) :
    LeanIn.Task.EAsync IO.Error (ByteArray × ByteArray) :=
  if head.chunked then h1ReadChunkedBody conn hooks rest
  else h1ReadExact conn hooks rest head.contentLength

partial def h1ServeConnection (shared : H1PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← h1ReadHead conn hooks buf with
  | none => ioAsync (shared.recordClose connId)
  | some (headBytes, rest) =>
      match parseH1Head headBytes with
      | none =>
          ioAsync (shared.recordFailure
            s!"h1 peer connection {connId}: could not parse request head")
          ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
          ioAsync (shared.recordClose connId)
      | some parsed =>
          let (body, extra) ← h1ReadRequestBody conn hooks parsed rest
          let request : H1Request :=
            { connId := connId, method := parsed.method, path := parsed.path,
              head := headBytes, body := body }
          ioAsync (shared.recordRequest request)
          let ctx : H1ConnCtx :=
            { connId := connId, conn := conn, hooks := hooks,
              ackPush := shared.clientPush }
          let keepGoing : Bool ←
            try
              shared.onRequest ctx request
            catch error => do
              ioAsync (shared.recordFailure
                s!"h1 peer connection {connId}: handler failed: {error}")
              pure false
          if keepGoing then
            h1ServeConnection shared connId conn hooks extra
          else do
            ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
            ioAsync (shared.recordClose connId)

partial def h1ConnectionMain (shared : H1PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) :
    LeanIn.Task.EAsync IO.Error Unit := do
  try
    h1ServeConnection shared connId conn hooks ByteArray.empty
  catch error => do
    ioAsync (shared.recordFailure s!"h1 peer connection {connId} failed: {error}")
    ioAsync (do try LeanIn.Runtime.Io.close conn catch _ => pure ())
    ioAsync (shared.recordClose connId)

partial def h1AcceptLoop (shared : H1PeerShared) (listener : LeanIn.Runtime.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ←
    try
      let conn ← LeanIn.Runtime.Listener.accept listener hooks
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnId)
      let _ ← LeanIn.Task.MonadAsync.spawn (h1ConnectionMain shared connId conn hooks)
      h1AcceptLoop shared listener hooks

def h1PeerProgram (shared : H1PeerShared) (stopCell : LeanIn.Task.Join Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← ioAsync (LeanIn.Runtime.Listener.bind (LeanIn.Runtime.loopback 0))
  let address ← ioAsync (LeanIn.Runtime.Listener.sockName listener)
  let port :=
    match address with
    | .v4 bound => bound.port.toNat
    | .v6 bound => bound.port.toNat
  ioAsync (shared.ready.publish (.ok port))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn (h1AcceptLoop shared listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  ioAsync (try LeanIn.Runtime.Listener.close listener catch _ => pure ())
  let _ ← try
    LeanIn.Task.MonadAwait.await acceptHandle
  catch _ => pure ()
  pure ()

def h1PeerThreadMain (ready : Ready) (shared : H1PeerShared)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor (h1PeerProgram shared stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error =>
          shared.recordFailure s!"h1 peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"h1 peer thread failed: {error}"

structure H1Peer where
  port : Nat
  shared : H1PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def startH1Peer (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool) :
    IO H1Peer := do
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array H1Request)
  let closeState ← Std.Mutex.new ({} : CloseState)
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let shared : H1PeerShared := {
    onRequest := onRequest
    clientPush := clientPush
    accepts := accepts
    requests := requests
    closeState := closeState
    failure := failure
    ready := ready
    pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (h1PeerThreadMain ready shared stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok port => do
      let stopped ← Std.Mutex.new (false : Bool)
      pure { port := port, shared := shared, stopCell := stopCell,
             thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned HTTP/1.1 peer failed to start: {detail}")

def H1Peer.acceptsCount (peer : H1Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def H1Peer.requestsSnapshot (peer : H1Peer) : IO (Array H1Request) :=
  peer.shared.requests.atomically do pure (← get)

def H1Peer.closesSnapshot (peer : H1Peer) : IO (Array Nat) :=
  peer.shared.closeState.atomically do pure (← get).closed

def H1Peer.failureText? (peer : H1Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def H1Peer.wantCloses (peer : H1Peer) (count : Nat) :
    IO (Option (LeanIn.Task.Join Unit)) := do
  let cell ← LeanIn.Task.Join.new (α := Unit)
  let needed ← peer.shared.closeState.atomically do
    let state ← get
    if state.closed.size >= count then pure false
    else do
      set { state with waiters := state.waiters.push (count, cell) }
      pure true
  if needed then pure (some cell) else pure none

def H1Peer.awaitCloses (peer : H1Peer) (count : Nat) : LeanIn.Task.Async Unit := do
  match ← LeanIn.Task.Async.ofIO (peer.wantCloses count) with
  | none => pure ()
  | some cell => awaitJoinCell cell

def H1Peer.release (peer : H1Peer) (gate : Gate) : IO Unit := do
  let push ← peer.shared.push
  Gate.resolve gate push

def releaseGatesFrom (peer : H1Peer) (gates : Array Gate) (start : Nat) : IO Unit := do
  for index in List.range gates.size do
    if index >= start then
      match gates[index]? with
      | some gate => peer.release gate
      | none => pure ()

def releaseGateAsync (peer : H1Peer) (gates : Array Gate) (index : Nat) :
    LeanIn.Task.Async Unit := do
  match gates[index]? with
  | some gate => LeanIn.Task.Async.ofIO (peer.release gate)
  | none => pure ()

def awaitSignalAsync (signals : Array Signal) (index : Nat) :
    LeanIn.Task.Async Unit := do
  match signals[index]? with
  | some signal => Signal.await signal
  | none => pure ()

def H1Peer.stop (peer : H1Peer) : IO (Except IO.Error Unit) := do
  let first ← peer.stopped.atomically do
    let already ← get
    if already then pure false
    else do
      set true
      pure true
  if first then
    let push ← peer.shared.push
    LeanIn.Task.Join.resolveFirst peer.stopCell push ()
  IO.wait peer.thread

def withH1PeerFailures (clientPush : LeanIn.Task.Item → BaseIO Unit)
    (onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool)
    (label : String)
    (body : H1Peer → IO (List String)) : IO (List String) := do
  let started : Except String H1Peer ←
    try pure (.ok (← startH1Peer clientPush onRequest))
    catch error => pure (.error (toString error))
  match started with
  | .error detail => pure [s!"{label}: starting the check-owned HTTP/1.1 peer failed: {detail}"]
  | .ok peer => do
      let failures ←
        try body peer
        catch error => pure [s!"{label}: the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      pure (failures
        ++ (match stopOutcome with
            | .error error => [s!"{label}: the HTTP/1.1 peer failed during teardown: {error}"]
            | .ok () => [])
        ++ (match peerFailure? with
            | some detail => [s!"{label}: the HTTP/1.1 peer recorded a failure: {detail}"]
            | none => []))

/-! ## Peer response send helpers -/

partial def sendWireList (ctx : H1ConnCtx) (wire : List ByteArray) :
    LeanIn.Task.EAsync IO.Error Bool := do
  match wire with
  | [] => pure true
  | piece :: rest => do
      let ok ← ctx.sendBytesSafe piece
      if ok then sendWireList ctx rest else pure false

def sendChunkedResponse (ctx : H1ConnCtx) (tag : String)
    (wire : List ByteArray) (trailers : List (String × String)) :
    LeanIn.Task.EAsync IO.Error Bool := do
  let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" (chunkedHeaders tag))
  if !ok then pure false else do
    let ok2 ← sendWireList ctx wire
    if !ok2 then pure false
    else ctx.sendBytesSafe (chunkedTerminator trailers)

def sendChunkedPrefix (ctx : H1ConnCtx) (tag : String)
    (wire : List ByteArray) : LeanIn.Task.EAsync IO.Error Bool := do
  let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" (chunkedHeaders tag))
  if !ok then pure false else sendWireList ctx wire

partial def sendGatedList (ctx : H1ConnCtx) (wire : List ByteArray)
    (gates : Array Gate) (acks : Array Signal) (index : Nat) :
    LeanIn.Task.EAsync IO.Error Bool := do
  match wire, gates[index]? with
  | [], _ => pure true
  | piece :: rest, some gate => do
      let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
      let ok ← ctx.sendBytesSafe piece
      (match acks[index]? with
       | some ack => ioAsync (Signal.resolve ack ctx.ackPush)
       | none => pure ())
      if ok then sendGatedList ctx rest gates acks (index + 1) else pure false
  | _ :: _, none => pure false

def sendGatedChunkedResponse (ctx : H1ConnCtx) (tag : String)
    (wire : List ByteArray) (gates : Array Gate) (acks : Array Signal)
    (trailers : List (String × String)) : LeanIn.Task.EAsync IO.Error Bool := do
  let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" (chunkedHeaders tag))
  if !ok then pure false else do
    let ok2 ← sendGatedList ctx wire gates acks 0
    if !ok2 then pure false
    else ctx.sendBytesSafe (chunkedTerminator trailers)

/-! ## Executor, controls and standalone helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def defaultBodyBound : Nat := 16 * 1024 * 1024

def makeStandaloneConfig (port : Nat)
    (protocol : Http.Protocol.Preference := .http1)
    (maxBodyBytes : Nat := defaultBodyBound)
    (maxConnections : Nat := 1)
    (pendingLimit : Nat := 64) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := "http", host := "127.0.0.1", port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError "the loopback URL has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          maxBodyBytes := maxBodyBytes }
        maxConnections := maxConnections
        pendingLimit := pendingLimit }

def makeClientConfig (protocol : Http.Protocol.Preference := .http1)
    (maxBodyBytes : Nat := defaultBodyBound)
    (pendingLimit : Nat := 64)
    (maxConnections : Nat := 1)
    (pool : Option TransportLeanin.Client.OriginPool := none) :
    TransportLeanin.Client.Config :=
  { connection := { protocol := protocol }
    maxBodyBytes := maxBodyBytes
    maxConnections := maxConnections
    pendingLimit := pendingLimit
    pool := pool }

def getRequest (port : Nat) (path : String) : Request :=
  { method := .get
    url := { scheme := "http", host := "127.0.0.1", port := some port, path := path } }

def pinnedAsync {α : Type} (action : LeanIn.Task.Async α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync (LeanIn.Task.EAsync.ofAsync action))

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

def pinnedPushTo {cap : Nat} (e : LeanIn.Runtime.Executor cap) (worker : Nat) :
    LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    let _ ← LeanIn.Sched.Executor.tryPushPinnedRaw e worker
      (LeanIn.Task.Item.sendable item).val
    pure ()

def finishCarriers {cap : Nat} (carriers : LeanIn.Runtime.Carriers cap) : IO Unit := do
  try LeanIn.Runtime.Carriers.stop carriers catch _ => pure ()
  try LeanIn.Runtime.Carriers.join carriers catch _ => pure ()

def runUnpinnedIO {α : Type} (push : LeanIn.Task.Item → BaseIO Unit)
    (action : IO α) : LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _ ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def readRssKbStrict : IO (Except String Nat) := do
  try
    let text ← IO.FS.readFile "/proc/self/status"
    match (text.splitOn "\n").find? (fun line => line.startsWith "VmRSS:") with
    | none => pure (.error "the VmRSS line is missing from /proc/self/status")
    | some line =>
        match line.splitOn ":" with
        | _ :: value :: _ =>
            match (value.trimAscii.toString.splitOn " ").filter
                (fun token => !token.isEmpty) with
            | token :: _ =>
                match token.toNat? with
                | some kb => pure (.ok kb)
                | none => pure (.error s!"the VmRSS value is not numeric: {reprStr line}")
            | [] => pure (.error s!"the VmRSS line has no value: {reprStr line}")
        | _ => pure (.error s!"the VmRSS line is malformed: {reprStr line}")
  catch error => pure (.error s!"could not read /proc/self/status: {error}")

def pathsOf (requests : Array H1Request) : List String :=
  requests.toList.map fun request => request.path

def connIdsOf (requests : Array H1Request) : List Nat :=
  requests.toList.map fun request => request.connId

def connIdForPath? (requests : Array H1Request) (path : String) : Option Nat :=
  match requests.find? (fun request => request.path == path) with
  | some request => some request.connId
  | none => none

def requestBytes (requests : Array H1Request) : Nat :=
  requests.toList.foldl (fun acc request => acc + request.head.size + request.body.size) 0

/-! ## Stream consumption helpers -/

partial def expectGatedChunkSequence (label : String) (handle : StreamHandle)
    (chunks : Array ByteArray) (gates : Array Gate) (acks : Array Signal)
    (peer : H1Peer) (index : Nat)
    (failRef : Std.Mutex (List String)) : LeanIn.Task.Async Bool := do
  if index < chunks.size then
    match chunks[index]?, gates[index]?, acks[index]? with
    | some expected, some gate, some ack => do
        LeanIn.Task.Async.ofIO (peer.release gate)
        let _ ← Signal.await ack
        let out ← StreamHandle.next? handle
        match out with
        | .ok (some (.data bytes)) =>
            if bytesEqual expected bytes then
              expectGatedChunkSequence label handle chunks gates acks peer (index + 1) failRef
            else do
              noteFailures failRef
                [s!"{label}: data chunk {index}: expected {describeBytes expected}, got {describeBytes bytes}"]
              pure false
        | .ok event => do
            noteFailures failRef
              [s!"{label}: data chunk {index}: expected .data, got {describeStreamEvent? event}"]
            pure false
        | .error failure => do
            noteFailures failRef
              [s!"{label}: data chunk {index}: expected .data, got error {describeFailure failure}"]
            pure false
    | _, _, _ => do
        noteFailures failRef [s!"{label}: data chunk {index}: missing gate or ack"]
        pure false
  else
    pure true

partial def expectChunkSequence (label : String) (handle : StreamHandle)
    (chunks : Array ByteArray) (index : Nat)
    (failRef : Std.Mutex (List String)) : LeanIn.Task.Async Bool := do
  if index < chunks.size then
    match chunks[index]? with
    | none => pure true
    | some expected => do
        let out ← StreamHandle.next? handle
        match out with
        | .ok (some (.data bytes)) =>
            if bytesEqual expected bytes then
              expectChunkSequence label handle chunks (index + 1) failRef
            else do
              noteFailures failRef
                [s!"{label}: data chunk {index}: expected {describeBytes expected}, got {describeBytes bytes}"]
              pure false
        | .ok event => do
            noteFailures failRef
              [s!"{label}: data chunk {index}: expected .data, got {describeStreamEvent? event}"]
            pure false
        | .error failure => do
            noteFailures failRef
              [s!"{label}: data chunk {index}: expected .data, got error {describeFailure failure}"]
            pure false
  else
    pure true

/-- Consume a non-retaining `.streaming` response whose body has the scripted chunks and
non-empty trailers, asserting the exact event order and an empty-body terminal `await`. -/
def consumeNonRetaining (label : String)
    (openAction : LeanIn.Task.Async
      (Except PolicyFailure StreamHandle))
    (status : Nat) (headers : List (String × String))
    (chunks : Array ByteArray) (trailers : List (String × String))
    (failRef : Std.Mutex (List String)) : LeanIn.Task.Async Unit := do
  match ← openAction with
  | .error failure =>
      noteFailures failRef [s!"{label}: openStream failed: {describeFailure failure}"]
  | .ok handle => do
      let headOut ← StreamHandle.next? handle
      noteFailures failRef (expectHeadEventH1 s!"{label} head" headOut status headers)
      let chunksDone ← expectChunkSequence label handle chunks 0 failRef
      if chunksDone then do
        let trailersOut ← StreamHandle.next? handle
        noteFailures failRef
          (expectTrailersEvent s!"{label} trailers" trailersOut trailers)
        let endOut ← StreamHandle.next? handle
        noteFailures failRef (expectEndEvent s!"{label} end" endOut)
        let noneOut ← StreamHandle.next? handle
        noteFailures failRef (expectNextNone s!"{label} after end" noneOut)
        let awaitOut ← StreamHandle.await handle
        noteFailures failRef
          (expectAwaitResponseH1EmptyBody s!"{label} await" status headers trailers awaitOut)
        pure ()

/-- Consume `.data` events until the trailers event, asserting that the concatenation of all
data pieces equals `expected` in order (allowing transport read-boundary segmentation), and that
the trailers event carries `expectedTrailers`. On success the end event still follows. -/
partial def consumeToTrailers (label : String) (handle : StreamHandle)
    (expected : ByteArray) (offset : Nat)
    (expectedTrailers : List (String × String))
    (failRef : Std.Mutex (List String)) : LeanIn.Task.Async Bool := do
  let out ← StreamHandle.next? handle
  match out with
  | .ok (some (.data bytes)) =>
      if offset + bytes.size <= expected.size
          && bytesEqual (expected.extract offset (offset + bytes.size)) bytes then
        consumeToTrailers label handle expected (offset + bytes.size)
          expectedTrailers failRef
      else do
        noteFailures failRef
          [s!"{label}: data at offset {offset} did not match expected bytes (size {bytes.size})"]
        pure false
  | .ok (some (.trailers fields)) =>
      if offset == expected.size && headersEqual expectedTrailers fields then
        pure true
      else do
        noteFailures failRef
          [s!"{label}: trailers/body mismatch: delivered {offset} of {expected.size} bytes, trailers {reprStr (headerPairs fields)}"]
        pure false
  | .ok event => do
      noteFailures failRef
        [s!"{label}: expected data or trailers while draining the body, got {describeStreamEvent? event}"]
      pure false
  | .error failure => do
      noteFailures failRef
        [s!"{label}: expected data or trailers while draining the body, got error {describeFailure failure}"]
      pure false

/-! ## Row nr-default-retaining-control -/

def bigChunkCount : Nat := 256
def bigChunkSize : Nat := 32768
def bigSeed : Nat := 11
def bigTrailers : List (String × String) :=
  [("x-checksum", "big-sum"), ("x-tail", "done")]

def runDefaultRetainingControl : IO Bool := do
  let label := "nr-default-retaining-control"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let chunks := makeChunks bigChunkCount bigChunkSize bigSeed
      let expectedBody := expectedPatternBody bigChunkCount bigChunkSize bigSeed
      let wireChunks := chunks.toList.map chunkedPieceBytes
      let gates ← makeGates bigChunkCount
      let acks ← makeSignals bigChunkCount
      let firstHeaders := chunkedHeaders "default"
      let secondHeaders := chunkedHeaders "reuse"
      let secondBody := "second-body".toUTF8
      let secondTrailers := [("x-tail", "second")]
      let wireSecond := [chunkedPieceBytes secondBody]
      let terminatorSecond := chunkedTerminator secondTrailers
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun ctx req => do
          match req.path with
          | "/default" =>
              sendGatedChunkedResponse ctx "default" wireChunks gates acks bigTrailers
          | "/reuse" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" secondHeaders) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendWireList ctx wireSecond
                  if !ok2 then pure false
                  else ctx.sendBytesSafe terminatorSecond
          | _ => pure true
      withH1PeerFailures clientPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err => noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openOut ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/default") .streaming
              match openOut with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} head" headOut 200 firstHeaders)
                  let chunksDone ← expectGatedChunkSequence label handle chunks gates acks peer 0 failRef
                  if chunksDone then do
                    let trailersOut ← StreamHandle.next? handle
                    noteFailures failRef
                      (expectTrailersEvent s!"{label} trailers" trailersOut bigTrailers)
                    let endOut ← StreamHandle.next? handle
                    noteFailures failRef (expectEndEvent s!"{label} end" endOut)
                    let noneOut ← StreamHandle.next? handle
                    noteFailures failRef (expectNextNone s!"{label} after end" noneOut)
                    let awaitOut ← StreamHandle.await handle
                    noteFailures failRef
                      (expectAwaitResponseH1 s!"{label} await" 200 firstHeaders
                        expectedBody bigTrailers awaitOut)
                  else do
                    LeanIn.Task.Async.ofIO (releaseGatesFrom peer gates 0)
                    let _ ← StreamHandle.cancel handle
                    pure ()
                  let openSecond ← TransportLeanin.Client.Standalone.openStream standalone
                    (getRequest port "/reuse") .streaming
                  match openSecond with
                  | .error failure =>
                      noteFailures failRef
                        [s!"{label} second openStream failed: {describeFailure failure}"]
                  | .ok secondHandle => do
                      let secondHead ← StreamHandle.next? secondHandle
                      let secondData ← StreamHandle.next? secondHandle
                      let secondTr ← StreamHandle.next? secondHandle
                      let secondEnd ← StreamHandle.next? secondHandle
                      let secondNone ← StreamHandle.next? secondHandle
                      let secondAwait ← StreamHandle.await secondHandle
                      noteFailures failRef
                        ((expectHeadEventH1 s!"{label} second head" secondHead 200 secondHeaders)
                         ++ (expectDataEvent s!"{label} second data" secondData secondBody)
                         ++ (expectTrailersEvent s!"{label} second trailers" secondTr secondTrailers)
                         ++ (expectEndEvent s!"{label} second end" secondEnd)
                         ++ (expectNextNone s!"{label} second after end" secondNone)
                         ++ (expectAwaitResponseH1 s!"{label} second await" 200 secondHeaders
                              secondBody secondTrailers secondAwait))
                  let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                  LeanIn.Task.Async.ofIO do
                    match before, after with
                    | .ok b, .ok a =>
                        printEvidence label s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b}"
                    | .error detail, _ =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                    | _, .error detail =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if pathsOf requests == ["/default", "/reuse"] then []
              else [s!"{label}: expected requests [/default, /reuse], got {reprStr (pathsOf requests)}"])
          ++ (if connIdsOf requests == [0, 0] then []
              else [s!"{label}: expected both requests on connection 0, got {reprStr (connIdsOf requests)}"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row nr-event-order-no-retention -/

def runEventOrderNoRetention : IO Bool := do
  let label := "nr-event-order-no-retention"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let chunks := makeChunks bigChunkCount bigChunkSize bigSeed
      let expectedBody := expectedPatternBody bigChunkCount bigChunkSize bigSeed
      let wireChunks := chunks.toList.map chunkedPieceBytes
      let gates ← makeGates bigChunkCount
      let acks ← makeSignals bigChunkCount
      let headers := chunkedHeaders "no-retain"
      let emptyHeaders1 := chunkedHeaders "empty-1"
      let emptyHeaders2 := chunkedHeaders "empty-2"
      let emptyTerminator := chunkedTerminator []
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun ctx req => do
          match req.path with
          | "/no-retain" =>
              sendGatedChunkedResponse ctx "no-retain" wireChunks gates acks bigTrailers
          | "/empty-1" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" emptyHeaders1) >>= fun ok =>
                if !ok then pure false else ctx.sendBytesSafe emptyTerminator
          | "/empty-2" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" emptyHeaders2) >>= fun ok =>
                if !ok then pure false else ctx.sendBytesSafe emptyTerminator
          | _ => pure true
      withH1PeerFailures clientPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err => noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              let before ← LeanIn.Task.Async.ofIO readRssKbStrict
              let openOut ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/no-retain") .streaming
                (options := { retainBody := false })
              match openOut with
              | .error failure =>
                  noteFailures failRef [s!"{label} openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} head" headOut 200 headers)
                  let chunksDone ← expectGatedChunkSequence label handle chunks gates acks peer 0 failRef
                  if chunksDone then do
                    let trailersOut ← StreamHandle.next? handle
                    noteFailures failRef
                      (expectTrailersEvent s!"{label} trailers" trailersOut bigTrailers)
                    let endOut ← StreamHandle.next? handle
                    noteFailures failRef (expectEndEvent s!"{label} end" endOut)
                    let noneOut ← StreamHandle.next? handle
                    noteFailures failRef (expectNextNone s!"{label} after end" noneOut)
                    let awaitOne ← StreamHandle.await handle
                    noteFailures failRef
                      (expectAwaitResponseH1EmptyBody s!"{label} await one" 200 headers
                        bigTrailers awaitOne)
                    let awaitTwo ← StreamHandle.await handle
                    noteFailures failRef
                      (expectAwaitResponseH1EmptyBody s!"{label} await two" 200 headers
                        bigTrailers awaitTwo)
                    let afterNone ← StreamHandle.next? handle
                    noteFailures failRef
                      (expectNextNone s!"{label} next? after await" afterNone)
                    -- Two scripted empty zero-size chunks with empty trailer blocks: exact
                    -- head/end/none sequence with no data or trailers events.
                    let checkEmpty (tagName : String) (path : String)
                        (expectedHeaders : List (String × String)) : LeanIn.Task.Async Unit := do
                      match ← TransportLeanin.Client.Standalone.openStream standalone
                          (getRequest port path) .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} {tagName} openStream failed: {describeFailure failure}"]
                      | .ok emptyHandle => do
                          let h ← StreamHandle.next? emptyHandle
                          let eOut ← StreamHandle.next? emptyHandle
                          let n ← StreamHandle.next? emptyHandle
                          let a ← StreamHandle.await emptyHandle
                          noteFailures failRef
                            ((expectHeadEventH1 s!"{label} {tagName} head" h 200 expectedHeaders)
                             ++ (expectEndEvent s!"{label} {tagName} end" eOut)
                             ++ (expectNextNone s!"{label} {tagName} after end" n)
                             ++ (expectAwaitResponseH1EmptyBody s!"{label} {tagName} await" 200
                                  expectedHeaders [] a))
                    checkEmpty "empty-chunk-1" "/empty-1" emptyHeaders1
                    checkEmpty "empty-chunk-2" "/empty-2" emptyHeaders2
                  else do
                    LeanIn.Task.Async.ofIO (releaseGatesFrom peer gates 0)
                    let _ ← StreamHandle.cancel handle
                    pure ()
                  let after ← LeanIn.Task.Async.ofIO readRssKbStrict
                  LeanIn.Task.Async.ofIO do
                    match before, after with
                    | .ok b, .ok a => do
                        printEvidence label
                          s!"rss_before_kib={b} rss_after_kib={a} rss_delta_kib={a - b} expected_body_octets={expectedBody.size}"
                        if a <= b + 8192 then pure ()
                        else
                          failRef.atomically do
                            let current ← get
                            set (current ++ [s!"{label}: VmRSS delta {a - b} KiB exceeds the 8192 KiB ceiling (before={b}, after={a})"])
                    | .error detail, _ =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS before unreadable: {detail}"])
                    | _, .error detail =>
                        failRef.atomically do
                          let current ← get
                          set (current ++ [s!"{label}: VmRSS after unreadable: {detail}"])
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        pure (driverFailures
          ++ (if accepts == 1 then []
              else [s!"{label}: expected 1 accepted connection, got {accepts}"])
          ++ (if pathsOf requests == ["/no-retain", "/empty-1", "/empty-2"] then []
              else [s!"{label}: expected requests [/no-retain, /empty-1, /empty-2], got {reprStr (pathsOf requests)}"])
          ++ (if connIdsOf requests == [0, 0, 0] then []
              else [s!"{label}: expected all requests on connection 0, got {reprStr (connIdsOf requests)}"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row nr-await-semantics -/

def awaitChunkCount : Nat := 5
def awaitChunkSize : Nat := 8192
def awaitSeed : Nat := 71

def runAwaitSemantics : IO Bool := do
  let label := "nr-await-semantics"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let chunks := makeChunks awaitChunkCount awaitChunkSize awaitSeed
      let wireChunks := chunks.toList.map chunkedPieceBytes
      let gatesPartial ← makeGates awaitChunkCount
      let gatesCached ← makeGates awaitChunkCount
      let acksPartial ← makeSignals awaitChunkCount
      let acksCached ← makeSignals awaitChunkCount
      let trailersA := [("x-await", "direct")]
      let trailersB := [("x-await", "partial")]
      let trailersC := [("x-await", "cached")]
      let headersA := chunkedHeaders "await-direct"
      let headersB := chunkedHeaders "await-partial"
      let headersC := chunkedHeaders "await-cached"
      let headersCancel := chunkedHeaders "cancel-stream"
      let headersDeadline := chunkedHeaders "deadline-stream"
      let headersMid := chunkedHeaders "mid-close"
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun ctx req => do
          match req.path with
          | "/await-direct" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headersA) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendWireList ctx wireChunks
                  if !ok2 then pure false
                  else ctx.sendBytesSafe (chunkedTerminator trailersA)
          | "/await-partial" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headersB) >>= fun ok =>
                if !ok then pure false else do
                  let okA ← sendGatedList ctx (wireChunks.take 2) gatesPartial acksPartial 0
                  if !okA then pure false else do
                    let okB ← sendGatedList ctx (wireChunks.drop 2) gatesPartial acksPartial 2
                    if !okB then pure false
                    else ctx.sendBytesSafe (chunkedTerminator trailersB)
          | "/await-cached" =>
              sendGatedChunkedResponse ctx "await-cached" wireChunks gatesCached acksCached trailersC
          | "/cancel-stream" => do
              -- Send the head and one chunk, then wait for the next request; the client's
              -- cancel closes the carrier, which the peer observes as a clean close.
              sendChunkedPrefix ctx "cancel-stream" (wireChunks.take 1)
          | "/deadline-stream" =>
              sendChunkedPrefix ctx "deadline-stream" (wireChunks.take 1)
          | "/mid-close" => do
              let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" headersMid)
              if !ok then pure false else do
                let ok2 ← ctx.sendBytesSafe (wireChunks.headD ByteArray.empty)
                if !ok2 then pure false else pure false
          | _ => pure true
      withH1PeerFailures clientPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err => noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              -- (a) await directly after open drains without retaining.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/await-direct") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (a) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let awaitOut ← StreamHandle.await handle
                  noteFailures failRef
                    (expectAwaitResponseH1EmptyBody s!"{label} (a) direct await" 200
                      headersA trailersA awaitOut)
              -- (b) next? head + first two data pieces then await drains the remaining three.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/await-partial") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (b) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (b) head" headOut 200 headersB)
                  releaseGateAsync peer gatesPartial 0
                  awaitSignalAsync acksPartial 0
                  let data0 ← StreamHandle.next? handle
                  releaseGateAsync peer gatesPartial 1
                  awaitSignalAsync acksPartial 1
                  let data1 ← StreamHandle.next? handle
                  noteFailures failRef
                    ((match chunks[0]? with
                      | some expected => expectDataEvent s!"{label} (b) data 0" data0 expected
                      | none => [])
                     ++ (match chunks[1]? with
                      | some expected => expectDataEvent s!"{label} (b) data 1" data1 expected
                      | none => []))
                  LeanIn.Task.Async.ofIO (releaseGatesFrom peer gatesPartial 2)
                  awaitSignalAsync acksPartial 2
                  awaitSignalAsync acksPartial 3
                  awaitSignalAsync acksPartial 4
                  let awaitOut ← StreamHandle.await handle
                  noteFailures failRef
                    (expectAwaitResponseH1EmptyBody s!"{label} (b) await" 200
                      headersB trailersB awaitOut)
              -- (c) consume to .end, then two awaits return identical cached metadata/trailers.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/await-cached") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (c) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (c) head" headOut 200 headersC)
                  let chunksDone ← expectGatedChunkSequence label handle chunks gatesCached
                    acksCached peer 0 failRef
                  if chunksDone then do
                    let trOut ← StreamHandle.next? handle
                    let endOut ← StreamHandle.next? handle
                    let noneOut ← StreamHandle.next? handle
                    noteFailures failRef
                      ((expectTrailersEvent s!"{label} (c) trailers" trOut trailersC)
                       ++ (expectEndEvent s!"{label} (c) end" endOut)
                       ++ (expectNextNone s!"{label} (c) after end" noneOut))
                    let awaitOne ← StreamHandle.await handle
                    let awaitTwo ← StreamHandle.await handle
                    let afterNone ← StreamHandle.next? handle
                    noteFailures failRef
                      ((expectAwaitResponseH1EmptyBody s!"{label} (c) await one" 200
                          headersC trailersC awaitOne)
                       ++ (expectAwaitResponseH1EmptyBody s!"{label} (c) await two" 200
                          headersC trailersC awaitTwo)
                       ++ (match awaitOne, awaitTwo with
                          | .ok r1, .ok r2 =>
                              if r1.status.code == r2.status.code
                                && r1.version == r2.version
                                && r1.headers == r2.headers
                                && r1.body == r2.body
                                && r1.trailers == r2.trailers then []
                              else [s!"{label} (c): the two awaits did not return identical cached responses"]
                          | _, _ => [])
                       ++ (expectNextNone s!"{label} (c) next? after awaits" afterNone))
                  else do
                    LeanIn.Task.Async.ofIO (releaseGatesFrom peer gatesCached 0)
                    let _ ← StreamHandle.cancel handle
                    pure ()
              -- (d) cancel after head + one chunk.
              let cancelConn? ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/cancel-stream") .streaming
                  (options := { retainBody := false })
              match cancelConn? with
              | .error failure =>
                  noteFailures failRef [s!"{label} (d) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  let dataOut ← StreamHandle.next? handle
                  noteFailures failRef
                    ((expectHeadEventH1 s!"{label} (d) head" headOut 200 headersCancel)
                     ++ (match chunks[0]? with
                        | some expected => expectDataEvent s!"{label} (d) data 0" dataOut expected
                        | none => []))
                  let cancelOut ← StreamHandle.cancel handle
                  noteFailures failRef (expectStreamOkUnit s!"{label} (d) cancel" cancelOut)
                  let nextAfter ← StreamHandle.next? handle
                  let awaitAfter ← StreamHandle.await handle
                  noteFailures failRef
                    ((expectStreamFailure s!"{label} (d) next? terminal"
                        isCancelledFailure ".stream .cancelled" nextAfter)
                     ++ (expectStreamFailure s!"{label} (d) await"
                        isCancelledFailure ".stream .cancelled" awaitAfter))
                  peer.awaitCloses 1
              -- (e) deadline after head + one chunk.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/deadline-stream") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (e) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  let dataOut ← StreamHandle.next? handle
                  noteFailures failRef
                    ((expectHeadEventH1 s!"{label} (e) head" headOut 200 headersDeadline)
                     ++ (match chunks[0]? with
                        | some expected => expectDataEvent s!"{label} (e) data 0" dataOut expected
                        | none => []))
                  let deadlineOut ← StreamHandle.deadline handle
                  noteFailures failRef
                    (expectStreamOkUnit s!"{label} (e) deadline" deadlineOut)
                  let nextAfter ← StreamHandle.next? handle
                  let awaitAfter ← StreamHandle.await handle
                  noteFailures failRef
                    ((expectStreamFailure s!"{label} (e) next? terminal"
                        isDeadlineFailure ".stream .deadline" nextAfter)
                     ++ (expectStreamFailure s!"{label} (e) await"
                        isDeadlineFailure ".stream .deadline" awaitAfter))
                  peer.awaitCloses 2
              -- (f) peer closes mid-chunked-body before the terminator.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/mid-close") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (f) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  let dataOut ← StreamHandle.next? handle
                  noteFailures failRef
                    ((expectHeadEventH1 s!"{label} (f) head" headOut 200 headersMid)
                     ++ (match chunks[0]? with
                        | some expected => expectDataEvent s!"{label} (f) data 0" dataOut expected
                        | none => []))
                  let failedOut ← StreamHandle.next? handle
                  let awaitOut ← StreamHandle.await handle
                  noteFailures failRef
                    ((expectStreamFailure s!"{label} (f) next? typed transport"
                        isTransportFailure ".stream (.transport _)" failedOut)
                     ++ (expectStreamFailure s!"{label} (f) await typed transport"
                        isTransportFailure ".stream (.transport _)" awaitOut))
                  peer.awaitCloses 3
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let closes ← peer.closesSnapshot
        let expectedPaths :=
          ["/await-direct", "/await-partial", "/await-cached",
           "/cancel-stream", "/deadline-stream", "/mid-close"]
        let expectedConns := [0, 0, 0, 0, 1, 2]
        pure (driverFailures
          ++ (if accepts == 3 then []
              else [s!"{label}: expected 3 accepted connections, got {accepts}"])
          ++ (if pathsOf requests == expectedPaths then []
              else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr (pathsOf requests)}"])
          ++ (if connIdsOf requests == expectedConns then []
              else [s!"{label}: expected connection ids {reprStr expectedConns}, got {reprStr (connIdsOf requests)}"])
          ++ (if closes.contains 0 && closes.contains 1 && closes.contains 2 then []
              else [s!"{label}: expected closes of connections 0, 1 and 2, got {reprStr closes.toList}"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row nr-max-body-bytes -/

def maxChunkCount : Nat := 16
def maxChunkSize : Nat := 8192
def maxSeed : Nat := 29
def maxLimit : Nat := 65536
def maxWideLimit : Nat := 131072

def runMaxBodyBytes : IO Bool := do
  let label := "nr-max-body-bytes"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let chunks := makeChunks maxChunkCount maxChunkSize maxSeed
      let wireChunks := chunks.toList.map chunkedPieceBytes
      let gatesA ← makeGates 9
      let gatesB ← makeGates 5
      let gatesC ← makeGates maxChunkCount
      let acksA ← makeSignals 9
      let acksB ← makeSignals 4
      let acksC ← makeSignals maxChunkCount
      let headers := chunkedHeaders "max-body"
      let trailers := [("x-max", "done")]
      let afterHeaders := chunkedHeaders "after"
      let afterBody := "after-ok".toUTF8
      let afterTrailers := [("x-after", "ok")]
      let wireAfter := [chunkedPieceBytes afterBody]
      let afterTerm := chunkedTerminator afterTrailers
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun ctx req => do
          match req.path with
          | "/a" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headers) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendGatedList ctx (wireChunks.take 9) gatesA acksA 0
                  if !ok2 then pure false else pure true
          | "/b" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headers) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendGatedList ctx (wireChunks.take 4) gatesB acksB 0
                  if !ok2 then pure false else do
                    match gatesB[4]? with
                    | none => pure false
                    | some gate => do
                        let _ ← LeanIn.Task.EAsync.ofAsync (Gate.await gate)
                        let ok3 ← sendWireList ctx ((wireChunks.drop 4).take 5)
                        if !ok3 then pure false else pure true
          | "/c" =>
              sendGatedChunkedResponse ctx "max-body" wireChunks gatesC acksC trailers
          | "/after-a" | "/after-b" | "/c-reuse" =>
              ctx.sendBytesSafe (h1ResponseHead "200 OK" afterHeaders) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendWireList ctx wireAfter
                  if !ok2 then pure false
                  else ctx.sendBytesSafe afterTerm
          | _ => pure true
      withH1PeerFailures clientPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          let cfg ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1)
          match ← TransportLeanin.Client.Standalone.new e cfg controls with
          | .error err => noteFailures failRef [s!"{label} Standalone.new failed: {reprStr err}"]
          | .ok standalone => do
              -- (a) head + 8 chunks == 65536 allowed; the next next? is the sticky refusal.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/a") .streaming
                  (options := { retainBody := false, maxBodyBytes := some maxLimit }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (a) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (a) head" headOut 200 headers)
                  let firstEight := chunks.extract 0 8
                  let chunksDone ← expectGatedChunkSequence s!"{label} (a)" handle
                    firstEight gatesA acksA peer 0 failRef
                  if chunksDone then do
                    releaseGateAsync peer gatesA 8
                    awaitSignalAsync acksA 8
                    let refusalOne ← StreamHandle.next? handle
                    let refusalTwo ← StreamHandle.next? handle
                    noteFailures failRef
                      ((expectStreamFailure s!"{label} (a) next? refusal"
                          (isBodyTooLargeRefusal maxLimit) ".refusal (.bodyTooLarge 65536)"
                          refusalOne)
                       ++ (expectStreamFailure s!"{label} (a) repeat next? refusal"
                          (isBodyTooLargeRefusal maxLimit) ".refusal (.bodyTooLarge 65536)"
                          refusalTwo))
                  else do
                    LeanIn.Task.Async.ofIO (releaseGatesFrom peer gatesA 0)
                    let _ ← StreamHandle.cancel handle
                    pure ()
                  peer.awaitCloses 1
              -- The following request opens a fresh connection after the refusal close.
              let afterA ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/after-a") .streaming
                (options := { retainBody := false })
              consumeNonRetaining s!"{label} (a) after" (pure afterA)
                200 afterHeaders #[afterBody] afterTrailers failRef
              -- (b) fresh handle reads 4 chunks then await counts cumulatively and refuses.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/b") .streaming
                  (options := { retainBody := false, maxBodyBytes := some maxLimit }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (b) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (b) head" headOut 200 headers)
                  let firstFour := chunks.extract 0 4
                  let chunksDone ← expectGatedChunkSequence s!"{label} (b)" handle
                    firstFour gatesB acksB peer 0 failRef
                  if chunksDone then do
                    releaseGateAsync peer gatesB 4
                    let awaitOut ← StreamHandle.await handle
                    noteFailures failRef
                      (expectStreamFailure s!"{label} (b) await refusal"
                        (isBodyTooLargeRefusal maxLimit) ".refusal (.bodyTooLarge 65536)"
                        awaitOut)
                  else do
                    LeanIn.Task.Async.ofIO (releaseGatesFrom peer gatesB 0)
                    let _ ← StreamHandle.cancel handle
                    pure ()
                  peer.awaitCloses 2
              let afterB ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/after-b") .streaming
                (options := { retainBody := false })
              consumeNonRetaining s!"{label} (b) after" (pure afterB)
                200 afterHeaders #[afterBody] afterTrailers failRef
              -- (c) the same body with a 131072 limit delivers all 16 chunks and reuses the carrier.
              match ← TransportLeanin.Client.Standalone.openStream standalone
                  (getRequest port "/c") .streaming
                  (options := { retainBody := false, maxBodyBytes := some maxWideLimit }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (c) openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (c) head" headOut 200 headers)
                  let chunksDone ← expectGatedChunkSequence s!"{label} (c)" handle
                    chunks gatesC acksC peer 0 failRef
                  if chunksDone then do
                    let trOut ← StreamHandle.next? handle
                    let endOut ← StreamHandle.next? handle
                    let noneOut ← StreamHandle.next? handle
                    noteFailures failRef
                      ((expectTrailersEvent s!"{label} (c) trailers" trOut trailers)
                       ++ (expectEndEvent s!"{label} (c) end" endOut)
                       ++ (expectNextNone s!"{label} (c) after end" noneOut))
                    let awaitOut ← StreamHandle.await handle
                    noteFailures failRef
                      (expectAwaitResponseH1EmptyBody s!"{label} (c) await" 200
                        headers trailers awaitOut)
                  else do
                    LeanIn.Task.Async.ofIO (releaseGatesFrom peer gatesC 0)
                    let _ ← StreamHandle.cancel handle
                    pure ()
              let reuseC ← TransportLeanin.Client.Standalone.openStream standalone
                (getRequest port "/c-reuse") .streaming
                (options := { retainBody := false })
              consumeNonRetaining s!"{label} (c) reuse" (pure reuseC)
                200 afterHeaders #[afterBody] afterTrailers failRef
              let closeOut ← TransportLeanin.Client.Standalone.close standalone
              noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let expectedPaths :=
          ["/a", "/after-a", "/b", "/after-b", "/c", "/c-reuse"]
        let expectedConns := [0, 1, 1, 2, 2, 2]
        pure (driverFailures
          ++ (if accepts == 3 then []
              else [s!"{label}: expected 3 accepted connections, got {accepts}"])
          ++ (if pathsOf requests == expectedPaths then []
              else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr (pathsOf requests)}"])
          ++ (if connIdsOf requests == expectedConns then []
              else [s!"{label}: expected connection ids {reprStr expectedConns}, got {reprStr (connIdsOf requests)}"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row nr-reuse-close-on-abandon -/

def runReuseCloseOnAbandon : IO Bool := do
  let label := "nr-reuse-close-on-abandon"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let smallChunks := makeChunks 1 1024 53
      let smallWire := smallChunks.toList.map chunkedPieceBytes
      let overChunks := makeChunks 2 8192 97
      let overWire := overChunks.toList.map chunkedPieceBytes
      let gatesOver ← makeGates 2
      let acksOver ← makeSignals 2
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun ctx req => do
          match req.path with
          | "/reuse-1" | "/reuse-2" =>
              let tag := (if req.path == "/reuse-1" then "reuse-1" else "reuse-2")
              let headers := chunkedHeaders tag
              let trailers := [("x-tag", tag ++ "-sum")]
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headers) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendWireList ctx smallWire
                  if !ok2 then pure false
                  else ctx.sendBytesSafe (chunkedTerminator trailers)
          | "/cancel-a" | "/deadline-a" =>
              let tag := (if req.path == "/cancel-a" then "cancel-a" else "deadline-a")
              sendChunkedPrefix ctx tag (smallWire.take 1)
          | "/over-limit-a" =>
              let headers := chunkedHeaders "over-limit-a"
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headers) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← sendGatedList ctx overWire gatesOver acksOver 0
                  pure ok2
          | "/mid-close-a" => do
              let headers := chunkedHeaders "mid-close-a"
              let ok ← ctx.sendBytesSafe (h1ResponseHead "200 OK" headers)
              if !ok then pure false else do
                let ok2 ← ctx.sendBytesSafe (smallWire.headD ByteArray.empty)
                if !ok2 then pure false else pure false
          | "/after-cancel-a" | "/after-deadline-a" | "/after-over-limit-a"
            | "/after-mid-close-a" =>
              let tag := req.path.drop 1 |>.toString
              let headers := chunkedHeaders tag
              let body := s!"{tag}-body".toUTF8
              let trailers := [("x-tag", tag ++ "-sum")]
              ctx.sendBytesSafe (h1ResponseHead "200 OK" headers) >>= fun ok =>
                if !ok then pure false else do
                  let ok2 ← ctx.sendBytesSafe (chunkedPieceBytes body)
                  if !ok2 then pure false
                  else ctx.sendBytesSafe (chunkedTerminator trailers)
          | _ => pure true
      withH1PeerFailures clientPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          -- Phase (a): reuse and close only at standalone close.
          let cfgA ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1 (maxConnections := 1))
          match ← TransportLeanin.Client.Standalone.new e cfgA controls with
          | .error err => noteFailures failRef [s!"{label} (a) Standalone.new failed: {reprStr err}"]
          | .ok standaloneA => do
              let headers1 := chunkedHeaders "reuse-1"
              let trailers1 := [("x-tag", "reuse-1-sum")]
              let first ← TransportLeanin.Client.Standalone.openStream standaloneA
                (getRequest port "/reuse-1") .streaming
                (options := { retainBody := false })
              consumeNonRetaining s!"{label} (a) first" (pure first) 200
                headers1 smallChunks trailers1 failRef
              let headers2 := chunkedHeaders "reuse-2"
              let trailers2 := [("x-tag", "reuse-2-sum")]
              let second ← TransportLeanin.Client.Standalone.openStream standaloneA
                (getRequest port "/reuse-2") .streaming
                (options := { retainBody := false })
              consumeNonRetaining s!"{label} (a) second" (pure second) 200
                headers2 smallChunks trailers2 failRef
              let acceptsMid ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
              let closesMid ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
              let requestsMid ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              noteFailures failRef
                ((if acceptsMid == 1 then []
                  else [s!"{label} (a): expected 1 accepted connection, got {acceptsMid}"])
                 ++ (if connIdsOf requestsMid == [0, 0] then []
                     else [s!"{label} (a): expected both requests on connection 0, got {reprStr (connIdsOf requestsMid)}"])
                 ++ (if closesMid.isEmpty then []
                     else [s!"{label} (a): peer observed a close before standalone close: {reprStr closesMid.toList}"]))
              let closeA ← TransportLeanin.Client.Standalone.close standaloneA
              noteFailures failRef
                (match closeA with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} (a) Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} (a) Standalone.close returned error {reprStr err}"])
              peer.awaitCloses 1
          -- Phase (b): each abandonment closes and removes its carrier; the next request opens
          -- a fresh connection and completes exactly.
          let cfgB ← LeanIn.Task.Async.ofIO (makeStandaloneConfig port .http1 (maxConnections := 1))
          match ← TransportLeanin.Client.Standalone.new e cfgB controls with
          | .error err => noteFailures failRef [s!"{label} (b) Standalone.new failed: {reprStr err}"]
          | .ok standaloneB => do
              let checkAfter (tagName : String) (path : String)
                  (abandonedConn : Nat) (closeCount : Nat) : LeanIn.Task.Async Unit := do
                let headers := chunkedHeaders tagName
                let body := s!"{tagName}-body".toUTF8
                let trailers := [("x-tag", tagName ++ "-sum")]
                let after ← TransportLeanin.Client.Standalone.openStream standaloneB
                  (getRequest port path) .streaming
                  (options := { retainBody := false })
                consumeNonRetaining s!"{label} (b) {tagName}" (pure after) 200
                  headers #[body] trailers failRef
                peer.awaitCloses closeCount
                let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                noteFailures failRef
                  (if closes.contains abandonedConn then []
                   else [s!"{label} (b) {tagName}: peer did not observe close of connection {abandonedConn}, closes {reprStr closes.toList}"])
              -- cancel after head (+ one chunk)
              let cancelHeaders := chunkedHeaders "cancel-a"
              match ← TransportLeanin.Client.Standalone.openStream standaloneB
                  (getRequest port "/cancel-a") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (b) cancel openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (b) cancel head" headOut 200 cancelHeaders)
                  let cancelOut ← StreamHandle.cancel handle
                  noteFailures failRef
                    (expectStreamOkUnit s!"{label} (b) cancel" cancelOut)
              peer.awaitCloses 2
              let connsAfterCancel ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let cancelConn := (connIdForPath? connsAfterCancel "/cancel-a").getD 0
              checkAfter "after-cancel-a" "/after-cancel-a" cancelConn 2
              -- deadline after head
              let deadlineHeaders := chunkedHeaders "deadline-a"
              match ← TransportLeanin.Client.Standalone.openStream standaloneB
                  (getRequest port "/deadline-a") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (b) deadline openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (b) deadline head" headOut 200 deadlineHeaders)
                  let deadlineOut ← StreamHandle.deadline handle
                  noteFailures failRef
                    (expectStreamOkUnit s!"{label} (b) deadline" deadlineOut)
              peer.awaitCloses 3
              let connsAfterDeadline ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let deadlineConn := (connIdForPath? connsAfterDeadline "/deadline-a").getD 1
              checkAfter "after-deadline-a" "/after-deadline-a" deadlineConn 3
              -- over-limit refusal
              let overHeaders := chunkedHeaders "over-limit-a"
              match ← TransportLeanin.Client.Standalone.openStream standaloneB
                  (getRequest port "/over-limit-a") .streaming
                  (options := { retainBody := false, maxBodyBytes := some 8192 }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (b) over-limit openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (b) over-limit head" headOut 200 overHeaders)
                  releaseGateAsync peer gatesOver 0
                  awaitSignalAsync acksOver 0
                  let dataOne ← StreamHandle.next? handle
                  noteFailures failRef
                    ((match overChunks[0]? with
                      | some expected => expectDataEvent s!"{label} (b) over-limit data 0" dataOne expected
                      | none => []))
                  releaseGateAsync peer gatesOver 1
                  awaitSignalAsync acksOver 1
                  let refusal ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectStreamFailure s!"{label} (b) over-limit refusal"
                      (isBodyTooLargeRefusal 8192) ".refusal (.bodyTooLarge 8192)" refusal)
              peer.awaitCloses 4
              let connsAfterOver ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let overConn := (connIdForPath? connsAfterOver "/over-limit-a").getD 2
              checkAfter "after-over-limit-a" "/after-over-limit-a" overConn 4
              -- peer mid-body read failure
              let midHeaders := chunkedHeaders "mid-close-a"
              match ← TransportLeanin.Client.Standalone.openStream standaloneB
                  (getRequest port "/mid-close-a") .streaming
                  (options := { retainBody := false }) with
              | .error failure =>
                  noteFailures failRef [s!"{label} (b) mid-close openStream failed: {describeFailure failure}"]
              | .ok handle => do
                  let headOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectHeadEventH1 s!"{label} (b) mid-close head" headOut 200 midHeaders)
                  let dataOut ← StreamHandle.next? handle
                  noteFailures failRef
                    ((match smallChunks[0]? with
                      | some expected => expectDataEvent s!"{label} (b) mid-close data 0" dataOut expected
                      | none => []))
                  let failureOut ← StreamHandle.next? handle
                  noteFailures failRef
                    (expectStreamFailure s!"{label} (b) mid-close typed transport"
                      isTransportFailure ".stream (.transport _)" failureOut)
              peer.awaitCloses 5
              let connsAfterMid ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
              let midConn := (connIdForPath? connsAfterMid "/mid-close-a").getD 3
              checkAfter "after-mid-close-a" "/after-mid-close-a" midConn 5
              let closeB ← TransportLeanin.Client.Standalone.close standaloneB
              noteFailures failRef
                (match closeB with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} (b) Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} (b) Standalone.close returned error {reprStr err}"])
              peer.awaitCloses 6
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        let closes ← peer.closesSnapshot
        let expectedPaths :=
          ["/reuse-1", "/reuse-2", "/cancel-a", "/after-cancel-a",
           "/deadline-a", "/after-deadline-a", "/over-limit-a",
           "/after-over-limit-a", "/mid-close-a", "/after-mid-close-a"]
        pure (driverFailures
          ++ (if accepts == 6 then []
              else [s!"{label}: expected 6 accepted connections, got {accepts}"])
          ++ (if pathsOf requests == expectedPaths then []
              else [s!"{label}: expected requests {reprStr expectedPaths}, got {reprStr (pathsOf requests)}"])
          ++ (if closes.toList == [0, 1, 2, 3, 4, 5] then []
              else [s!"{label}: expected closes [0, 1, 2, 3, 4, 5], got {reprStr closes.toList}"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row nr-multiworker-client-originpool -/

def mwChunkCount : Nat := 32
def mwChunkSize : Nat := 4096
def mwSeed : Nat := 17

def runMultiworkerClientOriginPool : IO Bool := do
  let label := "nr-multiworker-client-originpool"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 2
      let controls ← freshControlsIO e
      let driverPush := pinnedPushTo e 0
      let pool ← TransportLeanin.Client.OriginPool.new e controls
      let chunks := makeChunks mwChunkCount mwChunkSize mwSeed
      let wireChunks := chunks.toList.map chunkedPieceBytes
      let expectedBody := expectedPatternBody mwChunkCount mwChunkSize mwSeed
      let trailersFor := fun (tag : String) => [("x-tag", tag ++ "-sum")]
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun ctx req => do
          match req.path with
          | "/w0-a" =>
              sendChunkedResponse ctx "w0-a" wireChunks (trailersFor "w0-a")
          | "/w0-b" =>
              sendChunkedResponse ctx "w0-b" wireChunks (trailersFor "w0-b")
          | "/w1-a" =>
              sendChunkedResponse ctx "w1-a" wireChunks (trailersFor "w1-a")
          | "/w1-b" =>
              sendChunkedResponse ctx "w1-b" wireChunks (trailersFor "w1-b")
          | _ => pure true
      withH1PeerFailures driverPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let cfg := makeClientConfig (.http1) (pendingLimit := 16) (maxConnections := 1)
          (pool := some pool)
        let worker1Carriers ← LeanIn.Runtime.startCarriersFrom e 1 1
        let driver : LeanIn.Task.Async Unit := do
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfg controls) with
          | .error err => noteFailures failRef [s!"{label} Client A new failed: {reprStr err}"]
          | .ok clientA => do
              match ← LeanIn.Task.Async.ofIO
                  (TransportLeanin.Client.Client.new e cfg controls) with
              | .error err => noteFailures failRef [s!"{label} Client B new failed: {reprStr err}"]
              | .ok clientB => do
                  let makeAction (client : TransportLeanin.Client.Client)
                      (path : String) : LeanIn.Runtime.Pinned Unit :=
                    pinnedAsync do
                      let tag := path.drop 1 |>.toString
                      let headers := chunkedHeaders tag
                      let trailers := trailersFor tag
                      match ← TransportLeanin.Client.Client.openStream client
                          (getRequest port path) .streaming
                          (options := { retainBody := false }) with
                      | .error failure =>
                          noteFailures failRef
                            [s!"{label} {path} openStream failed: {describeFailure failure}"]
                      | .ok handle => do
                          let headOut ← StreamHandle.next? handle
                          noteFailures failRef
                            (expectHeadEventH1 s!"{label} {path} head" headOut 200 headers)
                          let bodyDone ← consumeToTrailers s!"{label} {path}"
                            handle expectedBody 0 trailers failRef
                          if bodyDone then do
                            let endOut ← StreamHandle.next? handle
                            let noneOut ← StreamHandle.next? handle
                            let awaitOut ← StreamHandle.await handle
                            noteFailures failRef
                              ((expectEndEvent s!"{label} {path} end" endOut)
                               ++ (expectNextNone s!"{label} {path} after end" noneOut)
                               ++ (expectAwaitResponseH1EmptyBody s!"{label} {path} await" 200
                                    headers trailers awaitOut))
                  let runOne (worker : Nat) (client : TransportLeanin.Client.Client)
                      (path : String) : LeanIn.Task.Async Unit := do
                    match ← callOnWorker e worker (makeAction client path) with
                    | .error msg => noteFailures failRef [s!"{label} {path} worker {worker}: {msg}"]
                    | .ok () => pure ()
                  -- Worker 0: both clients share the worker-0 connection.
                  runOne 0 clientA "/w0-a"
                  runOne 0 clientB "/w0-b"
                  -- Worker 1: both clients share the worker-1 connection.
                  runOne 1 clientA "/w1-a"
                  runOne 1 clientB "/w1-b"
                  let acceptsMid ← LeanIn.Task.Async.ofIO (peer.acceptsCount)
                  let requestsMid ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  noteFailures failRef
                    ((if acceptsMid == 2 then []
                      else [s!"{label}: expected 2 accepted connections, got {acceptsMid}"])
                     ++ (match connIdForPath? requestsMid "/w0-a",
                              connIdForPath? requestsMid "/w0-b",
                              connIdForPath? requestsMid "/w1-a",
                              connIdForPath? requestsMid "/w1-b" with
                         | some c0a, some c0b, some c1a, some c1b =>
                             (if c0a == c0b then []
                              else [s!"{label}: worker-0 requests used different connections {c0a} and {c0b}"])
                             ++ (if c1a == c1b then []
                                 else [s!"{label}: worker-1 requests used different connections {c1a} and {c1b}"])
                             ++ (if c0a != c1a then []
                                 else [s!"{label}: workers shared connection {c0a} across workers"])
                         | _, _, _, _ => [s!"{label}: missing recorded requests {reprStr (pathsOf requestsMid)}"]))
                  let closeA ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close clientA)
                  let closeB ← runUnpinnedIO driverPush
                    (TransportLeanin.Client.Client.close clientB)
                  noteFailures failRef
                    ((match closeA with
                      | none => []
                      | some err => [s!"{label} Client A close returned {reprStr err}"])
                     ++ (match closeB with
                      | none => []
                      | some err => [s!"{label} Client B close returned {reprStr err}"]))
                  let _ ← runUnpinnedIO driverPush (do
                    TransportLeanin.Client.OriginPool.close pool
                    pure ())
                  peer.awaitCloses 2
                  let closes ← LeanIn.Task.Async.ofIO (peer.closesSnapshot)
                  let requestsEnd ← LeanIn.Task.Async.ofIO (peer.requestsSnapshot)
                  noteFailures failRef
                    ((if closes.contains 0 && closes.contains 1 then []
                      else [s!"{label}: expected both peer connections closed, got {reprStr closes.toList}"])
                     ++ (if pathsOf requestsEnd == ["/w0-a", "/w0-b", "/w1-a", "/w1-b"] then []
                         else [s!"{label}: expected four requests, got {reprStr (pathsOf requestsEnd)}"]))
        try
          LeanIn.Runtime.runFresh e driver
        finally
          finishCarriers worker1Carriers
        let driverFailures ← failRef.atomically do pure (← get)
        pure driverFailures
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

/-! ## Row nr-refusals -/

def runRefusals : IO Bool := do
  let label := "nr-refusals"
  let failures ←
    try
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let clientPush := LeanIn.Runtime.sharedPush e
      let onRequest : H1ConnCtx → H1Request → LeanIn.Task.EAsync IO.Error Bool :=
        fun _ctx _req => pure true
      withH1PeerFailures clientPush onRequest label fun peer => do
        let port := peer.port
        let failRef ← Std.Mutex.new ([] : List String)
        let driver : LeanIn.Task.Async Unit := do
          -- (a) H2 Standalone refusal.
          let cfgH2 ← LeanIn.Task.Async.ofIO
            (makeStandaloneConfig port .http2)
          match ← TransportLeanin.Client.Standalone.new e cfgH2 controls with
          | .error err =>
              noteFailures failRef [s!"{label} (a) H2 Standalone.new failed: {reprStr err}"]
          | .ok h2Standalone => do
              let out ← TransportLeanin.Client.Standalone.openStream h2Standalone
                (getRequest port "/h2-refuse") .streaming
                (options := { retainBody := false })
              noteFailures failRef
                (match out with
                 | .error failure =>
                     if isUnsupportedKindRefusal .streaming failure then []
                     else [s!"{label} (a) H2 Standalone expected .refusal (.unsupportedKind .streaming), got {describeFailure failure}"]
                 | .ok _ => [s!"{label} (a) H2 Standalone expected refusal, got a handle"])
              let closeOut ← TransportLeanin.Client.Standalone.close h2Standalone
              noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} (a) H2 Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} (a) H2 Standalone.close returned error {reprStr err}"])
          -- (a) H2 Client refusal.
          let cfgClientH2 := makeClientConfig (.http2) (pendingLimit := 16)
          match ← LeanIn.Task.Async.ofIO
              (TransportLeanin.Client.Client.new e cfgClientH2 controls) with
          | .error err =>
              noteFailures failRef [s!"{label} (a) H2 Client.new failed: {reprStr err}"]
          | .ok h2Client => do
              let out ← TransportLeanin.Client.Client.openStream h2Client
                (getRequest port "/h2-client-refuse") .streaming
                (options := { retainBody := false })
              noteFailures failRef
                (match out with
                 | .error failure =>
                     if isUnsupportedKindRefusal .streaming failure then []
                     else [s!"{label} (a) H2 Client expected .refusal (.unsupportedKind .streaming), got {describeFailure failure}"]
                 | .ok _ => [s!"{label} (a) H2 Client expected refusal, got a handle"])
              let closeOut ← runUnpinnedIO clientPush
                (TransportLeanin.Client.Client.close h2Client)
              noteFailures failRef
                (match closeOut with
                 | none => []
                 | some err => [s!"{label} (a) H2 Client.close returned {reprStr err}"])
          -- (b) H1 Standalone refusals for non-streaming kinds.
          let cfgH1 ← LeanIn.Task.Async.ofIO
            (makeStandaloneConfig port .http1)
          match ← TransportLeanin.Client.Standalone.new e cfgH1 controls with
          | .error err =>
              noteFailures failRef [s!"{label} (b) H1 Standalone.new failed: {reprStr err}"]
          | .ok h1Standalone => do
              let checkKind (kind : Http.Session.StreamKind) : LeanIn.Task.Async Unit := do
                let out ← TransportLeanin.Client.Standalone.openStream h1Standalone
                  (getRequest port "/h1-refuse") kind
                  (options := { retainBody := false })
                noteFailures failRef
                  (match out with
                   | .error failure =>
                       if isUnsupportedKindRefusal kind failure then []
                       else [s!"{label} (b) H1 Standalone expected .refusal (.unsupportedKind {reprStr kind}), got {describeFailure failure}"]
                   | .ok _ => [s!"{label} (b) H1 Standalone expected refusal for {reprStr kind}, got a handle"])
              checkKind .awaitOnly
              checkKind .duplex
              checkKind .subscription
              let closeOut ← TransportLeanin.Client.Standalone.close h1Standalone
              noteFailures failRef
                (match closeOut with
                 | .ok none => []
                 | .ok (some err) => [s!"{label} (b) H1 Standalone.close returned some error {reprStr err}"]
                 | .error err => [s!"{label} (b) H1 Standalone.close returned error {reprStr err}"])
        let _ ← LeanIn.Runtime.runCarriers e 1 driver
        let driverFailures ← failRef.atomically do pure (← get)
        let accepts ← peer.acceptsCount
        let requests ← peer.requestsSnapshot
        pure (driverFailures
          ++ (if accepts == 0 then []
              else [s!"{label}: expected 0 peer accepts, got {accepts}"])
          ++ (if requests.isEmpty && requestBytes requests == 0 then []
              else [s!"{label}: expected 0 request bytes, got {requests.size} requests / {requestBytes requests} bytes"]))
    catch error => pure [s!"{label}: the scenario threw: {error}"]
  finishRow label failures

end ClientNonRetainingStreamContract

def main : IO UInt32 := do
  let mut ok := true
  for run in [
      ClientNonRetainingStreamContract.runDefaultRetainingControl,
      ClientNonRetainingStreamContract.runEventOrderNoRetention,
      ClientNonRetainingStreamContract.runAwaitSemantics,
      ClientNonRetainingStreamContract.runMaxBodyBytes,
      ClientNonRetainingStreamContract.runReuseCloseOnAbandon,
      ClientNonRetainingStreamContract.runMultiworkerClientOriginPool,
      ClientNonRetainingStreamContract.runRefusals] do
    let passed ← run
    if !passed then ok := false
  if ok then pure 0 else pure 1
