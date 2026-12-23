/-
  H2 inline response fast-path route check.

  Actor: a consumer of `HttpServerLeanin` driving the public HTTP/2 routes with a check-owned raw
  HTTP/2 loopback peer (`H2Peer.PeerClient`), check-owned scripted handlers, body sources, source
  gates, and handler/failure registers.

  Boundary: the public routes' loopback listeners on `127.0.0.1` (ephemeral port, announced
  address), the raw h2c wire frames decoded with the public `Http.H2.Codec` entry points, the
  handler-visible source boundary (`openReader` calls and `next` pull observations), the
  handler/failure callback registers, the documented `H2_STAGE_INSTRUMENT` dump line and its
  route-level fields, and the returned route outcome. No internal adapter, core, or runtime state
  is reached.

  Given: each exchange starts its own `serveH2CarrierGroupPinnedStreamingInline`, `serveH2CarrierGroupPinnedStreaming` (`.inline` or default `.mailbox`),
  or `serveH2SinglePinnedStreaming` route on a fresh executor/connection with one request on stream 1 (or the
  stated streams) and a check-owned scripted body source. Non-attested inline response body
  sources stream by default (`inlineResponsePrefetch := false`): `HEADERS` is written before the
  source is opened or pulled, and the source is pulled to its terminal `.end`. An eligible
  attested eager response body source — its `eagerBytes?` present with declared `length` equal
  to those bytes' size, at most 4096 octets, on a non-head-only response carrying no `Trailer`
  header field — is delivered from its attested bytes on the owner lane regardless of
  `inlineResponsePrefetch`, with no reader open. `inlineResponsePrefetch := true` opts the route
  into the bounded buffered inline response fast path for non-attested sources and is the
  caller's attestation that body sources on that route do not gate `openReader` or the first
  `next`; non-attested `.mailbox` responses still stream by default and ignore
  `inlineResponsePrefetch`, while an eligible attested eager response on `.mailbox` is sent as
  one response batch from the stream worker to the owner and stepped in one action batch. The
  route's documented public inline response buffer bound is 4096 octets; the check writes its
  own 64, 100, 200, 4096, 4097, and 5000 octet literals directly.

  When: the check-owned loopback peer performs the standard h2c SETTINGS exchange, sends the
  request frames, reads response frames and parses the response head, ordered regular fields, and
  body bytes, and records the source's exact open/pull log. Default-false and ineligible-fallback
  gated rows hold a check-owned source gate until the frame(s) that must precede the gate release
  have been observed and then release it; the opted-in gated known-small sub-row instead waits on
  a check-owned source-entry signal, checks the gate is still held, releases the gate, and reads
  the response to completion.

  Then:
    Non-head-only response bodies use one uniform frame shape: each non-empty source piece (or the
    attested bytes as one piece) is emitted immediately as a non-final DATA frame, zero-sized
    source pieces produce no DATA frame, and completion writes exactly one empty final DATA frame
    carrying END_STREAM. Under a zero initial stream send window, unchanged core coalescing
    releases the buffered completed body as one final DATA frame carrying END_STREAM when
    WINDOW_UPDATE grants credit. Head-only and bodyless responses write HEADERS with END_STREAM.
    H2FP1 `fast-wire-parity` (serveH2CarrierGroupPinnedStreamingInline, route opted in) — an exact declared length of 200
      (one or several pieces), 4096 (at the bound), zero (0), an early end, and an overrun serve
      the same parsed status, ordered regular fields, body bytes, and exact response frame
      sequence as their unknown-length controls; an eligible positive exact-length source opens
      once and pulls only its declared pieces with no terminal `.end` pull, while the zero-length,
      early-end, and overrun controls pull `.end` by design.
    H2FP2 `inline-entry-points` — with `inlineResponsePrefetch := true`, `serveH2CarrierGroupPinnedStreamingInline`,
      `serveH2CarrierGroupPinnedStreaming` (`.inline`), and `serveH2SinglePinnedStreaming` share the exact-length source boundary and
      identical wire output, while the `serveH2CarrierGroupPinnedStreaming` (`.mailbox`) control with the option set `true`
      keeps the streaming machine and drains to `.end`.
    H2FP3 `fallback-controls` — under route opt-in, a declared 4097-octet source streams
      generically through `.end`; an unknown-length source gated at `openReader` delivers HEADERS
      before the source is opened; a `Trailer` header field (including case-varied spellings) keeps
      the streaming machine with the header preserved on the wire and a terminal `.end` pull; an
      eligible 200-octet control in the same row opens once and stops without `.end`. Default
      `inlineResponsePrefetch := false` streams known-small exact-length 200- and 64-octet sources
      with terminal `.end`, and known-small sources gated at `openReader` or at first pull deliver
      HEADERS while the gate is held and then complete with terminal `.end`, each with an
      opted-in fast control showing no-end wire parity; an opted-in gated known-small source
      completes deterministically after the source-entry signal and gate release.
    H2FP4 `flow-control` — under route opt-in, with a zero initial stream send window an eligible
      response writes HEADERS only, its fast source log is exactly `open` then `piece:200` (one
      open, no terminal `.end`), a bodyless sibling completes, and a `WINDOW_UPDATE` releases the
      exact body bytes as one coalesced final DATA frame; a normal-window control carries the same
      eligible source boundary with the uniform non-final-plus-empty-final shape.
    H2FP5 `typed-failures` — under route opt-in, a pre-response handler failure and
      invalid/informational status policy failures stay stream-local
      `RST_STREAM(INTERNAL_ERROR)` with typed stream callback details and a served follow-up; an
      eligible source whose `openReader` throws or whose first `next` returns `.error`/throws
      writes HEADERS (no `END_STREAM`) then one GOAWAY with the mapped code and active-stream plus
      connection callback rows; pull-then-error emits each earlier non-empty piece as non-final
      DATA before the failure with generic parity; an overrun fallback serves all bytes; a paired
      fast success control carries the eligible source boundary.
    H2FP6 `reset-stop` — under route opt-in, a peer reset of an incomplete request stream retires
      it without handler invocation or late response frames while a sibling completes on the same
      connection; a pre-fired read-control stop prevents handler invocation and reports the typed
      read-stopped connection failure with no response bytes and no partial frame bytes.
    H2FP7 `bounded-buffering` — under route opt-in, a small declared length whose actual single
      piece crosses the bound falls back and streams HEADERS before the gate release with all
      bytes delivered; a large gated source writes HEADERS and early DATA before a later blocked
      pull; a paired eligible fast control carries the source boundary.
    H2FP8 `attested-inline-wire-parity` — under both default options and
      `inlineResponsePrefetch := true`, attested 200-, 4096-, and 0-octet logging sources are
      served with zero opens, parsed status/fields/body and frame parity against generic
      controls, and throwing attested 200- and 0-octet sources complete with zero opens.
    H2FP9 `attested-inline-entry-points` — all three inline entry points under both options
      serve attested logging and throwing 200-octet sources with zero opens and identical wire
      output to the inline opted-in reference arm, each with a one-open generic control.
    H2FP10 `attested-inline-fallback-gates` — moved-length, over-limit 4097, trailer-bearing
      (two spellings), and unknown-length attested sources fall back under both options with
      one open and generic log/frame parity, while a paired exact attested 200 logging control
      opens zero times.
    H2FP11 `attested-inline-flow-control` — with a zero initial stream send window the attested
      source opens zero times, stream 1 writes HEADERS only until `WINDOW_UPDATE` releases the
      exact body bytes as one coalesced final DATA frame, the bodyless sibling completes, and
      normal-window (uniform non-final-plus-empty-final) and one-open generic zero-window
      controls carry the same headers and body payload. The default generic streaming-pump
      zero-window control may legally complete as either one coalesced final DATA frame or a
      non-final body DATA frame followed by an empty final DATA frame, while the opt-in prefetch
      generic and attested zero-window arms keep the deterministic single-final coalesced shape;
      attested and generic frames are compared by semantic parity (HEADERS, concatenated DATA
      payload bytes, END_STREAM on the final DATA frame, and parsed status/fields/body).
    H2FP12 `attested-inline-headonly-bodyless` — HEAD, 204, 205, 304, and bodyless responses
      write HEADERS with END_STREAM and open the source zero times, while a paired GET opens
      the attested source zero times and its generic control once.
    H2FP13 `attested-inline-gated-source` — a gated attested eager source completes with zero
      opens and its gate never entered, while an unknown-length gated source still streams
      HEADERS before the gate release with generic log and frame parity.
    H2FP14 `attested-mailbox-wire-parity` — under both mailbox option values, attested 200-,
      4096-, and 0-octet logging sources open zero times with parsed and frame parity against
      one-open generic mailbox controls and the inline attested reference, and throwing attested
      200- and 0-octet sources complete with zero opens and no GOAWAY.
    H2FP15 `attested-mailbox-fallback-gates` — moved-length, over-limit 4097, trailer-bearing
      (two spellings), and unknown-length attested sources fall back under both mailbox option
      values with one open and generic log/frame parity, while a paired exact attested 200
      logging control opens zero times with generic and inline parity.
    H2FP16 `attested-mailbox-bodyful-request` — a POST bodyful stream pulls contiguous 64-octet
      cursor pieces and trailers with exact request-credit WINDOW_UPDATE totals while a bodyless
      sibling completes, and its attested response opens zero times with generic parity.
    H2FP17 `attested-mailbox-flow-control` — with a zero initial stream send window the attested
      mailbox source opens zero times and HEADERS precedes DATA until WINDOW_UPDATE releases the
      exact body as one coalesced final DATA frame, with bodyless sibling, normal-window
      (uniform non-final-plus-empty-final), and one-open generic zero-window controls carrying
      the same headers and body payload. The generic mailbox streaming-pump zero-window control
      may legally complete as either one coalesced final DATA frame or a non-final body DATA frame
      followed by an empty final DATA frame, while the attested zero-window arm keeps the
      deterministic single-final coalesced shape; attested and generic frames are compared by
      semantic parity (HEADERS, concatenated DATA payload bytes, END_STREAM on the final DATA
      frame, and parsed status/fields/body).
    H2FP18 `attested-mailbox-headonly-bodyless` — HEAD, 204, 205, 304, and bodyless responses
      write HEADERS with END_STREAM and open the source zero times, while a paired GET opens the
      attested source zero times with generic and inline attested parity.
    H2FP19 `attested-mailbox-reset-failures` — stream-local pre-response and policy RST_STREAM
      failures, peer reset suppression, connection-refusal failAll callbacks, and a throwing
      attested source stay at the public boundary while attested positive controls and throwing
      completion open the source zero times with generic and inline parity.
    H2FP20 `immediate-data-no-lookahead` — with a non-attested source that yields piece 1
      immediately and gates before piece 2, the peer observes DATA carrying piece 1 with
      END_STREAM unset while the gate is still held and before piece 2 is pulled, under both the
      inline route and the mailbox route; after gate release each remaining non-empty piece is
      non-final DATA in order, zero-sized source pieces produce no DATA frame, and exactly one
      empty final DATA frame carries END_STREAM; a paired HEAD control writes HEADERS with
      END_STREAM and opens the source zero times.
    H2FP21 `inline-owner-lane-fastpath` — on `serveH2CarrierGroupPinnedStreamingInline` with an
      `H2_STAGE_INSTRUMENT` dump, a synchronous handler returning an attested fixed response
      observes route `.ok ()`, parsed status/ordered fields/body and response frames equal to the
      attested expectations, zero source opens, and a `h2-stage request=1` record with `spawns=0`,
      `channel=0`, `outcome-awaits=0`, `locks=0`, `waits=0`, `wake-alls=0`, `owner-stops=0`,
      `targeted-wakes=0`, `ring=0`, `sync-handlers=1`, and `deferred-handlers=0`; a paired
      suspending handler whose first step awaits a check-owned `Task.Join` resolved from the
      loopback client observes the same route outcome and wire/status/body/frame parity with zero
      source opens, and a `h2-stage request=1` record with `spawns=0`, `channel=0`,
      `outcome-awaits=1`, `locks=0`, `waits=0`, `wake-alls=0`, `owner-stops=1`,
      `targeted-wakes=1`, `ring=1`, `sync-handlers=0`, and `deferred-handlers=1`; every asserted
      stage field is looked up by name and an absent field fails the row.
    H2FP22 `inline-owner-lane-gated-fallback` — on `serveH2CarrierGroupPinnedStreamingInline` with
      an `H2_STAGE_INSTRUMENT` dump, a paired synchronous attested handler observes route `.ok ()`,
      parsed status 200/ordered fields/body and response frames equal to the attested expectation,
      zero source opens, and a `h2-stage request=1` record with `spawns=0`, `channel=0`,
      `outcome-awaits=0`, `locks=0`, `waits=0`, `wake-alls=0`, `owner-stops=0`,
      `targeted-wakes=0`, `ring=0`, `sync-handlers=1`, and `deferred-handlers=0`; a gated
      non-attested prefetch source under `inlineResponsePrefetch := true` (source entry observed
      while the gate is held, then the gate released) serves the same wire/status/body/frames with
      source log `["open","piece:200"]` and a `h2-stage request=1` record with `spawns=0`,
      `channel=0`, `locks=0`, `waits=0`, `wake-alls=0`, `owner-stops=1`, `outcome-awaits=1`,
      `ring=1`, `targeted-wakes=1`, `sync-handlers=1`, and `deferred-handlers=0`; a default-option
      generic gated source (HEADERS observed while the gate is held, then the gate released)
      serves the same wire/status/body/frames with source log `["open","piece:200","end"]` and a
      `h2-stage request=1` record with `spawns=0`, `channel=0`, `locks=0`, `waits=0`,
      `wake-alls=0`, `owner-stops=0`, `sync-handlers=1`, `deferred-handlers=0`, and
      `outcome-awaits = ring = targeted-wakes = 3`; a paired default-option peer reset while the
      generic source's first pull is gated suppresses further response frames and leaves the
      source log `["open","gate","piece:200"]` with no terminal pull; every asserted stage field
      is looked up by name and an absent field fails the row.
    H2FP23 `inline-v030-eager-fastpath-fallback` — on `serveH2CarrierGroupPinnedStreamingInline`
      with an `H2_STAGE_INSTRUMENT` dump, a paired synchronous attested handler observes route
      `.ok ()`, announced loopback, handshake parity, parsed status 200/ordered fields/body and
      response frames equal to the attested expectation, zero source opens, and a
      `h2-stage request=1` record with `spawns=0`, `channel=0`, `outcome-awaits=0`, `locks=0`,
      `waits=0`, `wake-alls=0`, `owner-stops=0`, `targeted-wakes=0`, `ring=0`,
      `sync-handlers=1`, and `deferred-handlers=0`; a suspending handler whose first step awaits
      a check-owned `Task.Join` resolved from the loopback client after an entered signal observes
      the same route outcome and wire/status/body/frame parity with zero source opens, and a
      `h2-stage request=1` record with `spawns=0`, `channel=0`, `outcome-awaits=1`, `locks=0`,
      `waits=0`, `wake-alls=0`, `owner-stops=1`, `targeted-wakes=1`, `ring=1`,
      `sync-handlers=0`, and `deferred-handlers=1`; a controlled-read route with a pre-fired
      `readControls.stop?` observes route `.ok ()`, the handler never invoked, no HEADERS or DATA
      frame (only GOAWAY or no frame), no unread partial frame bytes, and a failure register
      recording exactly the typed read-stopped connection failure; every asserted stage field is
      looked up by name and an absent field fails the row.

  Why: every non-head-only response body uses uniform framing (each non-empty piece as non-final
  DATA written immediately with no one-piece lookahead, zero-sized pieces skipped, then one empty
  final DATA frame carrying END_STREAM), with the attested zero-open and one-batch mechanics
  preserved. With the default `inlineResponsePrefetch := false`, every non-attested inline response body
  source keeps the streaming machine (HEADERS before the source is opened or pulled, and a
  terminal `.end` pull), an eligible attested eager source is delivered from its attested bytes
  on the owner lane regardless of `inlineResponsePrefetch`, non-attested mailbox responses still
  stream by default and ignore `inlineResponsePrefetch`, and an eligible attested eager response
  on `.mailbox` is sent as one response batch from the stream worker to the owner and stepped in
  one action batch. Setting `inlineResponsePrefetch := true` enables the bounded inline fast
  path, which buffers a small exact-length non-attested response body in one blocking-pool drain
  and stops pulling at the declared octet count, while every other shape and every opted-in
  route keeps streaming fallback. The check pins that observable source boundary together with
  wire, flow control, failure, reset/stop, default-streaming, attested zero-open, mailbox batch,
  bodyful-request, reset/failure, and fallback parity at the public route boundary, and pins the
  inline route's stage diagnostic: the synchronous owner-lane fast path reports zero spawns,
  channels, outcome awaits, route-level locks, waits, wake-alls, owner stops, targeted wakes, and
  handoff-ring entries with one synchronous handler, a deferred handler resolved off the owner lane
  reports the bounded targeted handoff counters with the same wire response, and gated non-attested
  sources report the blocking-pool fallback counters with the same wire response while peer reset
  suppresses later response frames and pulls.

  Scope and residuals: H2FP21–H2FP23 pin route-level observations of the approved inline
  owner-lane eager/ready acceptance scope (the eager/ready fast path carries no per-request
  route/runtime mutex, condvar, global registry/stop-table lock, or wake-all; gated/off-owner work
  uses bounded targeted handoff) through the documented stage fields and wire/source parity; they
  do not observe LeanIn internals or claim strict lock-free sequential-empty-buffer receive. The
  documented sequential empty-buffer fallback residual (#319: basemutex ~5/req, `Leaf.watchCancel`
  observer locks, `pinnedTaken`, downstream inline `Task.Cancel.new` token mint (2 `Std.Mutex`
  allocs/req, downstream)) and H2 non-eager `pthread_mutex`/`notePoll` costs (`pthread_mutex_lock`
  increment 0.381/req; `CarrierLoop.notePoll` increment 0.127/req, floor 3), plus adverse
  allocator-call rows (inline 1138.93→1195.36,
  dispatch 1151.93→1195.05 calls/req), are disclosed in `docs/PERFORMANCE.md` and external
  measurements; mailbox adoption/speedups remain deferred (#302/#298/#316) and are not claimed
  lock-free; no zero-allocation or speedup claim is made.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-h2-inline-fastpath-contract && timeout --kill-after=1s 40s lake exe http-server-leanin-h2-inline-fastpath-contract'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import H2Peer
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Async.TCP
import Std.Sync.Mutex

open Http
open HttpServerLeanin
open H2Peer

namespace H2InlineFastPathContract

/-! ## Assertion helpers -/

def checkFramesEq (label : String) (expected actual : Array Frame) : IO Bool :=
  if expected == actual then do
    reportPass label
    pure true
  else do
    reportFailure label s!"expected {describeFrames expected}, got {describeFrames actual}"
    pure false

def describeErrorText : IO.Error → String
  | .userError message => message
  | other => toString other

def cleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def describePinnedFailure : LeanIn.Runtime.PinnedServeFailure → String
  | .refused refusal =>
      match refusal with
      | .nonOwner => ".refused .nonOwner"
      | .unregisteredThread => ".refused .unregisteredThread"
      | .stoppedLane => ".refused .stoppedLane"
  | .failed cause => s!".failed ({describeErrorText cause})"

def countEntries (entries : Array String) (target : String) : Nat :=
  entries.foldl (fun count entry => if entry == target then count + 1 else count) 0

def expectedFields (pairs : Array (String × String)) : Array (String × String) :=
  pairs.map fun pair => (pair.1.toLower, pair.2)

def checkFastSourceLog (label : String) (expected actual : Array String) : IO Bool := do
  let mut ok := true
  ok := (← checkTrue s!"{label}: fast source log pulls no terminal end"
    (!(actual.contains "end"))) && ok
  ok := (← checkEq s!"{label}: fast source log opens the source exactly once"
    1 (countEntries actual "open")) && ok
  ok := (← checkEq s!"{label}: fast source log matches the exact pull sequence"
    expected actual) && ok
  pure ok

def checkSourceLog (label : String) (expected actual : Array String) : IO Bool :=
  checkEq s!"{label}: source log matches the exact pull sequence" expected actual

/-! ## Check-owned source gate and watchdog -/

structure SourceGate where
  state : Std.Mutex Bool
  cv : Std.Condvar
  entered : Std.Mutex Bool
  enteredCv : Std.Condvar

def SourceGate.new : IO SourceGate := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new,
         entered := ← Std.Mutex.new false, enteredCv := ← Std.Condvar.new }

def SourceGate.release (gate : SourceGate) : IO Unit := do
  gate.state.atomically do
    set true
    gate.cv.notifyAll
  gate.entered.atomically do
    set true
    gate.enteredCv.notifyAll

def SourceGate.isReleased (gate : SourceGate) : IO Bool :=
  gate.state.atomically do get

def SourceGate.wait (gate : SourceGate) : IO Unit := do
  gate.entered.atomically do
    set true
    gate.enteredCv.notifyAll
  gate.state.atomicallyOnce gate.cv (pred := do pure (← get)) (k := pure ())

def SourceGate.waitEntered (gate : SourceGate) : IO Unit :=
  gate.entered.atomicallyOnce gate.enteredCv (pred := do pure (← get)) (k := pure ())

/-- Check-owned source-entry signal: the scripted source signals immediately before blocking on a
gate, and a client that must let a gated source complete without waiting on a wire frame waits
on this signal. -/
structure SourceEntry where
  state : Std.Mutex Bool
  cv : Std.Condvar

def SourceEntry.new : IO SourceEntry := do
  pure { state := ← Std.Mutex.new false, cv := ← Std.Condvar.new }

def SourceEntry.signal (entry : SourceEntry) : IO Unit := do
  entry.state.atomically do
    set true
    entry.cv.notifyAll

def SourceEntry.wait (entry : SourceEntry) : IO Unit := do
  entry.state.atomicallyOnce entry.cv (pred := do pure (← get)) (k := pure ())

/-- The real-time ceiling after which the watchdog releases a source gate. It exists only so a
route that parks inside a source pull fails its ordering assertion instead of leaving the check
to be killed by the outer timeout; the only real-time use in this check is that bounded release,
which asserts no elapsed-time value. -/
def watchdogCeilingMs : UInt32 := 10000

def startWatchdog (gate : SourceGate) : IO (Task (Except IO.Error Unit)) :=
  IO.asTask do
    IO.sleep watchdogCeilingMs
    gate.release

/-! ## Scripted body sources -/

def bytesOfSize (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

inductive BodyStep where
  | piece (bytes : ByteArray)
  | end
  | error (detail : String)
  | throw (detail : String)
  | wait (gate : SourceGate)

def scriptedCursor (steps : List BodyStep) (log : IO.Ref (Array String))
    (entry? : Option SourceEntry := none) :
    IO Http.BodyReader := do
  let remaining ← IO.mkRef steps
  let rec pull (current : List BodyStep) : IO (Http.BodyRead × List BodyStep) := do
    match current with
    | [] => do
        log.modify fun entries => entries.push "end"
        pure (.end, [])
    | entry :: rest =>
        match entry with
        | .piece bytes => do
            log.modify fun entries => entries.push s!"piece:{bytes.size}"
            pure (.piece bytes, rest)
        | .end => do
            log.modify fun entries => entries.push "end"
            pure (.end, rest)
        | .error detail => do
            log.modify fun entries => entries.push s!"error:{detail}"
            pure (.error detail, rest)
        | .throw detail => do
            log.modify fun entries => entries.push s!"throw:{detail}"
            throw (IO.userError detail)
        | .wait gate => do
            log.modify fun entries => entries.push "gate"
            match entry? with
            | some entry => entry.signal
            | none => pure ()
            gate.wait
            pull rest
  pure { next := do
    let current ← remaining.get
    let (result, rest) ← pull current
    remaining.set rest
    pure result }

def scriptedSource (length : Option Nat) (script : List BodyStep)
    (openGate? : Option SourceGate) (log : IO.Ref (Array String))
    (entry? : Option SourceEntry := none) : Http.BodySource :=
  { length := length
    openReader := do
      log.modify fun entries => entries.push "open"
      match openGate? with
      | some gate => do
          log.modify fun entries => entries.push "gate"
          match entry? with
          | some entry => entry.signal
          | none => pure ()
          gate.wait
      | none => pure ()
      scriptedCursor script log entry? }

def openThrowingSource (length : Option Nat) (detail : String)
    (log : IO.Ref (Array String)) : Http.BodySource :=
  { length := length
    openReader := do
      log.modify fun entries => entries.push "open"
      throw (IO.userError detail) }

/-! ## Response and frame construction -/

def headersFromPairs (pairs : Array (String × String)) : IO (Array Http.Header) := do
  let mut headers : Array Http.Header := #[]
  for pair in pairs do
    match Http.Header.of? pair.1 pair.2 with
    | .ok header => headers := headers.push header
    | .error error =>
        throw (IO.userError
          s!"the check's header pair {reprStr pair} was refused: {reprStr error}")
  pure headers

def responseWithHeaders (status : Nat) (pairs : Array (String × String))
    (body? : Option Http.BodySource) : IO Http.Server.Response := do
  let headers ← headersFromPairs pairs
  pure { status := ({ code := status } : Http.Status), headers := headers, body := body? }

def expectedHeadFrame (streamId : UInt32) (status : Nat) (headers : Array Http.Header)
    (endStream : Bool := false) : Frame :=
  let flags :=
    if endStream then
      Http.H2.Codec.Flags.union Http.H2.Codec.Flags.endHeaders Http.H2.Codec.Flags.endStream
    else
      Http.H2.Codec.Flags.endHeaders
  { frameType := .headers, flags := flags, streamId := streamId,
    payload := Http.H2.Server.encodeResponseHead ({ code := status } : Http.Status) headers }

def expectedHeadFromResponse (streamId : UInt32) (response : Http.Server.Response)
    (endStream : Bool := false) : Frame :=
  expectedHeadFrame streamId response.status.code response.headers endStream

def expectedHeadForPairs (streamId : UInt32) (status : Nat)
    (pairs : Array (String × String)) (endStream : Bool := false) : IO Frame := do
  let headers ← headersFromPairs pairs
  pure (expectedHeadFrame streamId status headers endStream)

def responseFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (streamFramesFor frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation
      || frame.frameType == .data

def responseHeaderFramesFor (frames : Array Frame) (streamId : UInt32) : Array Frame :=
  (responseFramesFor frames streamId).filter fun frame =>
    frame.frameType == .headers || frame.frameType == .continuation

def responseDataBytes (frames : Array Frame) (streamId : UInt32) : ByteArray :=
  ((responseFramesFor frames streamId).filter fun frame => frame.frameType == .data).foldl
    (fun acc frame => acc ++ frame.payload) ByteArray.empty

def responseFrameHasEndStream (frame : Frame) : Bool :=
  Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream

/-- A response body ends with exactly one DATA frame carrying END_STREAM, and that frame is the
last response frame for the stream; no earlier response frame carries END_STREAM. -/
def checkEndStreamOnlyOnFinalData (label : String) (frames : Array Frame)
    (streamId : UInt32) : IO Bool := do
  let responseFrames := responseFramesFor frames streamId
  let mut ok := true
  ok := (← checkTrue s!"{label}: the stream has at least one DATA frame"
    (responseFrames.any fun frame => frame.frameType == .data)) && ok
  match responseFrames.toList.getLast? with
  | none => do
      reportFailure s!"{label}: the final response frame is DATA carrying END_STREAM"
        "no response frame was observed for the stream"
      ok := false
  | some lastFrame =>
      ok := (← checkTrue s!"{label}: the final response frame is DATA carrying END_STREAM"
        (lastFrame.frameType == Http.H2.Codec.FrameType.data
          && responseFrameHasEndStream lastFrame)) && ok
  let endStreamFrames := responseFrames.filter responseFrameHasEndStream
  ok := (← checkEq s!"{label}: exactly one response frame carries END_STREAM"
    1 endStreamFrames.size) && ok
  pure ok

/-- A zero-window generic streaming-pump response may legally finish as either one coalesced
final DATA frame carrying the whole body and END_STREAM, or the whole non-empty body as a
non-final DATA frame followed by one empty final DATA frame carrying END_STREAM. The legal shape
must carry the fixture headers, status, and body bytes, exactly one END_STREAM on the final DATA
frame, and non-empty payload on every non-final DATA frame. -/
def checkZeroWindowDualShape (label : String) (frames : Array Frame) (streamId : UInt32)
    (head : Frame) (body : ByteArray) : IO Bool := do
  let responseFrames := responseFramesFor frames streamId
  let coalesced : Array Frame := #[head, dataFrame streamId body true]
  let uniform : Array Frame :=
    #[head, dataFrame streamId body false, dataFrame streamId ByteArray.empty true]
  let mut ok := true
  if responseFrames == coalesced || responseFrames == uniform then
    reportPass
      s!"{label}: response frames equal a legal zero-window shape (coalesced final DATA or non-final body DATA then empty final DATA)"
  else do
    reportFailure
      s!"{label}: response frames equal a legal zero-window shape (coalesced final DATA or non-final body DATA then empty final DATA)"
      s!"got {describeFrames responseFrames}"
    ok := false
  ok := (← checkEndStreamOnlyOnFinalData label frames streamId) && ok
  let nonFinalData := responseFrames.filter fun frame =>
    frame.frameType == .data && !responseFrameHasEndStream frame
  ok := (← checkTrue s!"{label}: every non-final DATA frame carries non-empty payload"
    (nonFinalData.all fun frame => frame.payload.size > 0)) && ok
  ok := (← checkEqBytes s!"{label}: concatenated DATA payload bytes equal the constructed body"
    body (responseDataBytes frames streamId)) && ok
  pure ok

/-- Before WINDOW_UPDATE releases credits, attested and generic zero-window arms must agree on
their HEADERS frames, carry no DATA payload bytes, and write no END_STREAM frame. -/
def checkZeroWindowBeforeParity (label : String) (attestedFrames genericFrames : Array Frame)
    (streamId : UInt32) : IO Bool := do
  let mut ok := true
  ok := (← checkFramesEq
    s!"{label}: before WINDOW_UPDATE attested and generic HEADERS frames are equal"
    (responseHeaderFramesFor attestedFrames streamId)
    (responseHeaderFramesFor genericFrames streamId)) && ok
  ok := (← checkEqBytes
    s!"{label}: before WINDOW_UPDATE attested and generic DATA payload bytes are equal"
    (responseDataBytes attestedFrames streamId)
    (responseDataBytes genericFrames streamId)) && ok
  let attestedEnds :=
    (responseFramesFor attestedFrames streamId).filter responseFrameHasEndStream
  let genericEnds :=
    (responseFramesFor genericFrames streamId).filter responseFrameHasEndStream
  ok := (← checkTrue
    s!"{label}: before WINDOW_UPDATE neither attested nor generic carries an END_STREAM frame"
    (attestedEnds.isEmpty && genericEnds.isEmpty)) && ok
  pure ok

/-- Semantic parity between two response encodings of the same body: same HEADERS frames, same
concatenated DATA payload bytes, END_STREAM only on the final DATA frame in both, and the same
parsed status, regular fields, and body bytes. -/
def checkResponseSemanticParity (label : String) (leftFrames rightFrames : Array Frame)
    (streamId : UInt32) (leftResponse rightResponse : WireResponse) : IO Bool := do
  let mut ok := true
  ok := (← checkFramesEq s!"{label}: response HEADERS frames are equal"
    (responseHeaderFramesFor leftFrames streamId)
    (responseHeaderFramesFor rightFrames streamId)) && ok
  ok := (← checkEqBytes s!"{label}: concatenated DATA payload bytes are equal"
    (responseDataBytes leftFrames streamId)
    (responseDataBytes rightFrames streamId)) && ok
  ok := (← checkEndStreamOnlyOnFinalData s!"{label} left" leftFrames streamId) && ok
  ok := (← checkEndStreamOnlyOnFinalData s!"{label} right" rightFrames streamId) && ok
  ok := (← checkEq s!"{label}: parsed statuses are equal"
    leftResponse.status rightResponse.status) && ok
  ok := (← checkEq s!"{label}: parsed regular fields are equal"
    leftResponse.fields rightResponse.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed bodies are equal"
    leftResponse.body rightResponse.body) && ok
  pure ok

def goAwayFramesOf (frames : Array Frame) : Array Frame :=
  frames.filter fun frame => frame.frameType == .goAway

def checkGoAwayShape (label : String) (frames : Array Frame) (expectedLastStream : UInt32)
    (expectedCode : UInt32) : IO Bool := do
  let goAways := goAwayFramesOf frames
  let mut ok := true
  ok := (← checkEq s!"{label}: exactly one GOAWAY frame is written" 1 goAways.size) && ok
  let lastType := frames.toList.getLast?.map fun frame => frame.frameType
  ok := (← checkTrue
    s!"{label}: the GOAWAY is the last frame observed before the connection closes"
    (goAways.size == 1 && lastType == some Http.H2.Codec.FrameType.goAway)) && ok
  match goAways[0]? with
  | none => pure ok
  | some goAway => do
      ok := (← checkTrue
        s!"{label}: GOAWAY targets stream 0 with the fixed 8-octet payload"
        (goAway.streamId == 0 && goAway.payload.size == 8)) && ok
      if goAway.payload.size >= 8 then do
        let lastStreamId := Http.H2.readUInt32 goAway.payload 0
        let errorCode := Http.H2.readUInt32 goAway.payload 4
        ok := (← checkEq
          s!"{label}: GOAWAY last-stream identifier is the highest client stream opened"
          expectedLastStream lastStreamId) && ok
        ok := (← checkEq
          s!"{label}: GOAWAY carries the mapped INTERNAL_ERROR error code"
          expectedCode errorCode) && ok
      pure ok

/-! ## Client helpers over `H2Peer.PeerClient` -/

def performHandshake (peer : PeerClient)
    (settings : Array Http.H2.Codec.Settings.Setting := Http.H2.clientSettings) :
    LeanIn.Task.EAsync IO.Error (Frame × Frame) := do
  peer.sendHandshake settings
  let first ← peer.nextFrame
  let second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  pure (first, second)

partial def readResponseToCompletion (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) : LeanIn.Task.EAsync IO.Error WireResponse := do
  if build.complete then
    pure { status := build.status, fields := build.fields, body := build.body,
           trailers := build.trailers }
  else
    match ← PeerClient.nextFrame? peer with
    | none => throw (.userError "the server closed before the stream response completed")
    | some frame =>
        if frame.streamId == streamId then
          match feedFrameToResponse build frame with
          | .error message => throw (.userError message)
          | .ok next => readResponseToCompletion peer streamId next
        else
          readResponseToCompletion peer streamId build

def readResponseWithFirst (peer : PeerClient) (streamId : UInt32) (first : Frame) :
    LeanIn.Task.EAsync IO.Error WireResponse := do
  match feedFrameToResponse ({ } : ResponseBuild) first with
  | .error message => throw (.userError message)
  | .ok build => readResponseToCompletion peer streamId build

partial def collectFramesUntilClose (client : PeerClient) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray) := do
  match ← PeerClient.nextFrame? client with
  | some _ => collectFramesUntilClose client
  | none => do
      let leftover ← eio client.buffer.get
      let frames ← eio client.log.get
      pure (frames, leftover)

structure Exchange where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def exchangeClient (request : RequestSpec) (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error Exchange := do
  let peer ← PeerClient.connect port
  let (first, second) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let response ← readResponse peer request.streamId
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := first, secondFrame := second, response := response,
         frames := frames, sourceLog := sourceLog }

def responseHandler (response : Http.Server.Response) : H2StreamingHandler Unit :=
  fun _ _ => pure response

/-! ## Route setup helpers and assertions -/

structure InlineRouteRun (α : Type) where
  clientResult : Except IO.Error α
  announced? : Option Std.Net.SocketAddress
  routeOutcome? : Option (Except IO.Error Unit)

def withInlineRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (InlineRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        try
          serveH2CarrierGroupPinnedStreamingInline executor () 1 (LeanIn.Runtime.loopback 0) handler
            onFailure options
            (count? := some connections)
            (announce := fun address _ => do
              announcedRef.set (some address)
              Announce.publish announce address)
        catch error =>
          routeOutcomeRef.set (some (.error error))
          throw error
      routeOutcomeRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, announced? := announced?,
             routeOutcome? := routeOutcome? }
  | .ok address => do
      let port :=
        match address with
        | .v4 bound => bound.port.toNat
        | .v6 bound => bound.port.toNat
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← match ← routeOutcomeRef.get with
        | some recorded => pure (some recorded)
        | none => pure (some (.error
            (.userError "the H2 inline route task ended without publishing an outcome")))
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      pure { clientResult := outcome, announced? := announced?,
             routeOutcome? := routeOutcome? }

structure SharedRouteRun (α : Type) where
  clientResult : Except IO.Error α
  routeOutcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)
  announced? : Option Std.Net.SocketAddress
  failures : Array FailureObservation

def withSharedRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (failures : Std.Mutex (Array FailureObservation))
    (options : H2InlineOptions := {})
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (SharedRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let routeOutcomeRef ← IO.mkRef
    (none : Option (Except LeanIn.Runtime.PinnedServeFailure Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      try
        let result ← LeanIn.Runtime.withCarrierLoop fun loop =>
          serveH2SinglePinnedStreaming loop executor () (LeanIn.Runtime.loopback 0) handler
            (recordFailure failures) options
            (count? := some connections)
            (announce := fun address _ => do
              announcedRef.set (some address)
              Announce.publish announce address)
        routeOutcomeRef.set (some result)
        match result with
        | .ok () => pure ()
        | .error failure => throw (IO.userError (describePinnedFailure failure))
      catch error =>
        Announce.fail announce error
        throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      let failuresSnapshot ← snapshotFailures failures
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, routeOutcome? := routeOutcome?,
             announced? := announced?, failures := failuresSnapshot }
  | .ok address => do
      let port :=
        match address with
        | .v4 bound => bound.port.toNat
        | .v6 bound => bound.port.toNat
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      try executor.stop catch _error => pure ()
      LeanIn.Runtime.Io.stop
      let failuresSnapshot ← snapshotFailures failures
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := outcome, routeOutcome? := routeOutcome?,
             announced? := announced?, failures := failuresSnapshot }

def checkRouteOutcomeOk (label : String)
    (outcome? : Option (Except IO.Error Unit)) : IO Bool :=
  match outcome? with
  | some (.ok ()) => do
      reportPass label
      pure true
  | some (.error error) => do
      reportFailure label s!"observed .error ({describeErrorText error})"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkPinnedRouteOk (label : String)
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)) : IO Bool :=
  match outcome? with
  | some (.ok ()) => do
      reportPass label
      pure true
  | some (.error failure) => do
      reportFailure label s!"observed .error ({describePinnedFailure failure})"
      pure false
  | none => do
      reportFailure label "no route outcome was recorded"
      pure false

def checkAnnouncedLoopback (label : String)
    (announced? : Option Std.Net.SocketAddress) : IO Bool :=
  match announced? with
  | some (.v4 bound) =>
      let addressOk := bound.addr.octets == #v[127, 0, 0, 1] && bound.port != 0
      if addressOk then do
        reportPass label
        pure true
      else do
        reportFailure label s!"observed address {toString bound.addr} and port {bound.port.toNat}"
        pure false
  | some address => do
      reportFailure label s!"observed {toString address}"
      pure false
  | none => do
      reportFailure label "no announced address was recorded"
      pure false

def checkInlineServerSettingsFrame (label : String) (options : H2InlineOptions)
    (frame : Frame) : IO Bool :=
  if frame.frameType != .settings || frame.streamId != 0
      || Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then do
    reportFailure label s!"expected the server's initial SETTINGS frame, got {describeFrame frame}"
    pure false
  else
    match Http.H2.Codec.Settings.decode frame with
    | .error error => do
        reportFailure label s!"the server's SETTINGS frame was refused: {reprStr error}"
        pure false
    | .ok settings =>
        let expected := Http.H2.Server.advertisedSettings options.serverSettings
        if settings == expected then do
          reportPass label
          pure true
        else do
          reportFailure label s!"expected settings {reprStr expected}, got {reprStr settings}"
          pure false

def checkInlineHandshake (label : String) (options : H2InlineOptions)
    (first second : Frame) : IO Bool := do
  let settingsOk ← checkInlineServerSettingsFrame
    s!"{label}: the server's initial SETTINGS frame carries the configured settings"
    options first
  let ackOk ← checkSettingsAckFrame
    s!"{label}: the server acknowledges the client's SETTINGS" second
  pure (settingsOk && ackOk)

def checkH2Handshake (label : String) (options : H2Options)
    (first second : Frame) : IO Bool := do
  let settingsOk ← checkServerSettingsFrame
    s!"{label}: the server's initial SETTINGS frame carries the configured settings"
    options first
  let ackOk ← checkSettingsAckFrame
    s!"{label}: the server acknowledges the client's SETTINGS" second
  pure (settingsOk && ackOk)

def checkExchange (label : String) (expectedPairs : Array (String × String))
    (expectedBody : ByteArray) (expectedFrames : Array Frame)
    (expectedLog : Array String) (fastPositive : Bool) (observed : Exchange) : IO Bool := do
  let mut ok := true
  ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
  ok := (← checkEq s!"{label}: regular fields match the fixture headers in order"
    (expectedFields expectedPairs) observed.response.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed body equals the fixture body"
    expectedBody observed.response.body) && ok
  ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
    expectedFrames (responseFramesFor observed.frames 1)) && ok
  if fastPositive then
    ok := (← checkFastSourceLog label expectedLog observed.sourceLog) && ok
  else
    ok := (← checkSourceLog label expectedLog observed.sourceLog) && ok
  pure ok

def runParityPair (label : String) (requestPath : String)
    (pairs : Array (String × String))
    (fastLength : Option Nat) (script : List BodyStep)
    (expectedBody : ByteArray)
    (expectedFastLog expectedGenericLog : Array String)
    (expectedFrames : Array Frame) (fastPositive : Bool)
    (fastOptions : H2InlineOptions := { inlineResponsePrefetch := true })
    (genericOptions : H2InlineOptions := { inlineResponsePrefetch := true }) : IO Bool := do
  let fastLog ← IO.mkRef (#[] : Array String)
  let genericLog ← IO.mkRef (#[] : Array String)
  let fastSource := scriptedSource fastLength script none fastLog
  let genericSource := scriptedSource none script none genericLog
  let fastResponse ← responseWithHeaders 200 pairs (some fastSource)
  let genericResponse ← responseWithHeaders 200 pairs (some genericSource)
  let request : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := requestPath }
  let fastRun ← withInlineRoute 1 (responseHandler fastResponse) (fun _ => pure ())
    fastOptions (fun port => exchangeClient request fastLog port)
  match fastRun.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete" (describeErrorText error)
      pure false
  | .ok fastObserved => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label} fast: the route returns .ok ()"
        fastRun.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label} fast: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        fastRun.announced?) && ok
      ok := (← checkInlineHandshake s!"{label} fast" fastOptions
        fastObserved.firstFrame fastObserved.secondFrame) && ok
      ok := (← checkExchange s!"{label} fast" pairs expectedBody expectedFrames
        expectedFastLog fastPositive fastObserved) && ok
      let genericRun ← withInlineRoute 1 (responseHandler genericResponse) (fun _ => pure ())
        genericOptions (fun port => exchangeClient request genericLog port)
      match genericRun.clientResult with
      | .error error => do
          reportFailure s!"{label}: the generic control route and client complete"
            (describeErrorText error)
          pure false
      | .ok genericObserved => do
          ok := (← checkRouteOutcomeOk s!"{label} generic: the route returns .ok ()"
            genericRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} generic: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            genericRun.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} generic" genericOptions
            genericObserved.firstFrame genericObserved.secondFrame) && ok
          ok := (← checkExchange s!"{label} generic" pairs expectedBody expectedFrames
            expectedGenericLog false genericObserved) && ok
          ok := (← checkFramesEq
            s!"{label}: fast and generic response frames are identical"
            (responseFramesFor fastObserved.frames 1)
            (responseFramesFor genericObserved.frames 1)) && ok
          pure ok

/-! ## H2FP1 — fast-wire-parity -/

def runFastWireParity : IO Bool := do
  let label := "H2FP1 fast-wire-parity"
  try
    let body200 := bytesOfSize 200 11
    let body4096 := bytesOfSize 4096 13
    let p80 := body200.extract 0 80
    let p70 := body200.extract 80 150
    let p50 := body200.extract 150 200
    let big200 := bytesOfSize 200 15
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairs4096 : Array (String × String) := #[("Content-Length", "4096")]
    let pairs0 : Array (String × String) := #[("Content-Length", "0")]
    let pairsEarly : Array (String × String) := #[("X-Check", "early-end")]
    let pairsOverrun : Array (String × String) := #[("X-Check", "overrun")]
    let head200 ← expectedHeadForPairs 1 200 pairs200 false
    let head4096 ← expectedHeadForPairs 1 200 pairs4096 false
    let head0 ← expectedHeadForPairs 1 200 pairs0 false
    let headEarly ← expectedHeadForPairs 1 200 pairsEarly false
    let headOverrun ← expectedHeadForPairs 1 200 pairsOverrun false
    let onePiece ← runParityPair s!"{label} small-one-piece" "/small-one-piece"
      pairs200 (some 200) [.piece body200] body200
      #["open", "piece:200"] #["open", "piece:200", "end"]
      #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true] true
    let multiPiece ← runParityPair s!"{label} small-multi-piece" "/small-multi-piece"
      pairs200 (some 200) [.piece p80, .piece p70, .piece p50] (p80 ++ p70 ++ p50)
      #["open", "piece:80", "piece:70", "piece:50"]
      #["open", "piece:80", "piece:70", "piece:50", "end"]
      #[head200, dataFrame 1 p80 false, dataFrame 1 p70 false, dataFrame 1 p50 false,
        dataFrame 1 ByteArray.empty true] true
    let atLimit ← runParityPair s!"{label} at-limit" "/at-limit"
      pairs4096 (some 4096) [.piece body4096] body4096
      #["open", "piece:4096"] #["open", "piece:4096", "end"]
      #[head4096, dataFrame 1 body4096 false, dataFrame 1 ByteArray.empty true] true
    let zeroLength ← runParityPair s!"{label} zero-length" "/zero-length"
      pairs0 (some 0) [.end] ByteArray.empty
      #["open", "end"] #["open", "end"]
      #[head0, dataFrame 1 ByteArray.empty true] false
    let earlyEnd ← runParityPair s!"{label} early-end" "/early-end"
      pairsEarly (some 200) [.piece p80, .end] p80
      #["open", "piece:80", "end"] #["open", "piece:80", "end"]
      #[headEarly, dataFrame 1 p80 false, dataFrame 1 ByteArray.empty true] false
    let overrun ← runParityPair s!"{label} overrun" "/overrun"
      pairsOverrun (some 100) [.piece big200, .end] big200
      #["open", "piece:200", "end"] #["open", "piece:200", "end"]
      #[headOverrun, dataFrame 1 big200 false, dataFrame 1 ByteArray.empty true] false
    pure (onePiece && multiPiece && atLimit && zeroLength && earlyEnd && overrun)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP2 — inline-entry-points -/

structure EntryPointArm where
  exchange : Exchange
  announced? : Option Std.Net.SocketAddress

def checkEntryExchange (label : String) (expectedLog : Array String) (fastPositive : Bool)
    (pairs : Array (String × String)) (body : ByteArray) (expectedFrames : Array Frame)
    (observed : Exchange) : IO Bool :=
  checkExchange label pairs body expectedFrames expectedLog fastPositive observed

def checkExchangeEqual (label : String) (expected actual : Exchange) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: parsed status equals the serveH2Inline arm's"
    expected.response.status actual.response.status) && ok
  ok := (← checkEq s!"{label}: parsed regular fields equal the serveH2Inline arm's"
    expected.response.fields actual.response.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed body equals the serveH2Inline arm's"
    expected.response.body actual.response.body) && ok
  ok := (← checkFramesEq s!"{label}: wire response frames equal the serveH2Inline arm's"
    (responseFramesFor expected.frames 1) (responseFramesFor actual.frames 1)) && ok
  pure ok

def runInlineEntryPoints : IO Bool := do
  let label := "H2FP2 inline-entry-points"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let expectedBodyLog : Array String := #["open", "piece:200"]
    let expectedMailboxLog : Array String := #["open", "piece:200", "end"]
    let head ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[head, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/entry" }
    let buildResponse (log : IO.Ref (Array String)) : IO Http.Server.Response :=
      responseWithHeaders 200 pairs
        (some (scriptedSource (some 200) [.piece body200] none log))
    let mut ok := true
    let mut inlineArm? : Option Exchange := none
    let mut serveInlineArm? : Option Exchange := none
    let mut serveSharedArm? : Option Exchange := none
    let mut mailboxArm? : Option Exchange := none

    -- serveH2CarrierGroupPinnedStreamingInline with H2InlineOptions { inlineResponsePrefetch := true }
    do
      let log ← IO.mkRef (#[] : Array String)
      let response ← buildResponse log
      let options : H2InlineOptions := { inlineResponsePrefetch := true }
      let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
        options (fun port => exchangeClient request log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} serveH2Inline: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkRouteOutcomeOk
            s!"{label} serveH2Inline: the route returns .ok ()" run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} serveH2Inline: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} serveH2Inline" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkEntryExchange s!"{label} serveH2Inline" expectedBodyLog true
            pairs body200 expectedFrames observed) && ok
          inlineArm? := some observed

    -- serveH2CarrierGroupPinnedStreaming with dispatch := .inline through H2Peer.withH2Route
    do
      let log ← IO.mkRef (#[] : Array String)
      let response ← buildResponse log
      let options : H2Options := { dispatch := .inline, inlineResponsePrefetch := true }
      match ← withH2Route 1 (responseHandler response) options
          (fun port => exchangeClient request log port) with
      | .error error => do
          reportFailure s!"{label} serveH2 inline: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          reportPass s!"{label} serveH2 inline: the route returns .ok () and serves the exchange"
          ok := (← checkH2Handshake s!"{label} serveH2 inline" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkEntryExchange s!"{label} serveH2 inline" expectedBodyLog true
            pairs body200 expectedFrames observed) && ok
          serveInlineArm? := some observed

    -- serveH2SinglePinnedStreaming through the caller-owned CarrierLoop
    do
      let log ← IO.mkRef (#[] : Array String)
      let response ← buildResponse log
      let failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let options : H2InlineOptions := { inlineResponsePrefetch := true }
      let run ← withSharedRoute 1 (responseHandler response) failures options
        (fun port => exchangeClient request log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} serveH2Shared: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkPinnedRouteOk
            s!"{label} serveH2Shared: the route returns .ok ()" run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} serveH2Shared: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} serveH2Shared" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkEntryExchange s!"{label} serveH2Shared" expectedBodyLog true
            pairs body200 expectedFrames observed) && ok
          serveSharedArm? := some observed

    -- serveH2CarrierGroupPinnedStreaming mailbox control with inlineResponsePrefetch := true ignored
    do
      let log ← IO.mkRef (#[] : Array String)
      let response ← buildResponse log
      let options : H2Options := { dispatch := .mailbox, inlineResponsePrefetch := true }
      match ← withH2Route 1 (responseHandler response) options
          (fun port => exchangeClient request log port) with
      | .error error => do
          reportFailure s!"{label} serveH2 mailbox: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          reportPass s!"{label} serveH2 mailbox: the route returns .ok () and serves the exchange"
          ok := (← checkH2Handshake s!"{label} serveH2 mailbox" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkEntryExchange s!"{label} serveH2 mailbox" expectedMailboxLog false
            pairs body200 expectedFrames observed) && ok
          mailboxArm? := some observed

    match inlineArm?, serveInlineArm?, serveSharedArm?, mailboxArm? with
    | some inline, some serveInline, some serveShared, some mailbox => do
        ok := (← checkExchangeEqual s!"{label} serveH2 inline arm" inline serveInline) && ok
        ok := (← checkExchangeEqual s!"{label} serveH2Shared arm" inline serveShared) && ok
        ok := (← checkExchangeEqual s!"{label} serveH2 mailbox arm" inline mailbox) && ok
    | _, _, _, _ => ok := false
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP3 — fallback-controls -/

structure GatedHeadObservations where
  firstFrame : Frame
  secondFrame : Frame
  headFrame : Frame
  gateHeld : Bool
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def gatedHeadClient (request : RequestSpec) (gate : SourceGate)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error GatedHeadObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let headFrame ← peer.nextFrame
  let released ← eio (gate.isReleased)
  let gateHeld := !released
  eio (SourceGate.release gate)
  let response ← readResponseWithFirst peer request.streamId headFrame
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, headFrame := headFrame,
         gateHeld := gateHeld, response := response, frames := frames, sourceLog := sourceLog }

structure EntryGatedObservations where
  firstFrame : Frame
  secondFrame : Frame
  gateHeld : Bool
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def entryGatedClient (request : RequestSpec) (gate : SourceGate)
    (entry : SourceEntry) (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error EntryGatedObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  eio (entry.wait)
  let released ← eio (gate.isReleased)
  let gateHeld := !released
  eio (SourceGate.release gate)
  let response ← readResponse peer request.streamId
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, gateHeld := gateHeld,
         response := response, frames := frames, sourceLog := sourceLog }

def runDefaultStreamingPair (label : String) (requestPath : String)
    (pairs : Array (String × String))
    (length : Nat) (script : List BodyStep)
    (expectedBody : ByteArray)
    (expectedStreamingLog expectedOptInLog : Array String)
    (expectedFrames : Array Frame) : IO Bool := do
  let streamingLog ← IO.mkRef (#[] : Array String)
  let optInLog ← IO.mkRef (#[] : Array String)
  let streamingResponse ← responseWithHeaders 200 pairs
    (some (scriptedSource (some length) script none streamingLog))
  let optInResponse ← responseWithHeaders 200 pairs
    (some (scriptedSource (some length) script none optInLog))
  let request : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := requestPath }
  let defaultOptions : H2InlineOptions := {}
  let optInOptions : H2InlineOptions := { inlineResponsePrefetch := true }
  let streamingRun ← withInlineRoute 1 (responseHandler streamingResponse)
    (fun _ => pure ()) defaultOptions
    (fun port => exchangeClient request streamingLog port)
  match streamingRun.clientResult with
  | .error error => do
      reportFailure s!"{label} default: the inline route and client complete"
        (describeErrorText error)
      pure false
  | .ok streamingObserved => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label} default: the route returns .ok ()"
        streamingRun.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label} default: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        streamingRun.announced?) && ok
      ok := (← checkInlineHandshake s!"{label} default" defaultOptions
        streamingObserved.firstFrame streamingObserved.secondFrame) && ok
      ok := (← checkExchange s!"{label} default" pairs expectedBody expectedFrames
        expectedStreamingLog false streamingObserved) && ok
      let optInRun ← withInlineRoute 1 (responseHandler optInResponse)
        (fun _ => pure ()) optInOptions
        (fun port => exchangeClient request optInLog port)
      match optInRun.clientResult with
      | .error error => do
          reportFailure s!"{label} opt-in: the inline route and client complete"
            (describeErrorText error)
          pure false
      | .ok optInObserved => do
          ok := (← checkRouteOutcomeOk s!"{label} opt-in: the route returns .ok ()"
            optInRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} opt-in: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            optInRun.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} opt-in" optInOptions
            optInObserved.firstFrame optInObserved.secondFrame) && ok
          ok := (← checkExchange s!"{label} opt-in" pairs expectedBody expectedFrames
            expectedOptInLog true optInObserved) && ok
          ok := (← checkFramesEq
            s!"{label}: default and opt-in response frames are identical"
            (responseFramesFor streamingObserved.frames 1)
            (responseFramesFor optInObserved.frames 1)) && ok
          ok := (← checkEq
            s!"{label}: default and opt-in parsed statuses are identical"
            streamingObserved.response.status optInObserved.response.status) && ok
          ok := (← checkEq
            s!"{label}: default and opt-in parsed regular fields are identical"
            streamingObserved.response.fields optInObserved.response.fields) && ok
          ok := (← checkEqBytes
            s!"{label}: default and opt-in parsed bodies are identical"
            streamingObserved.response.body optInObserved.response.body) && ok
          pure ok

def runDefaultGatedKnownSmall (label : String) (requestPath : String)
    (pairs : Array (String × String)) (gateAtOpen : Bool) : IO Bool := do
  try
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let p64 := bytesOfSize 64 19
    let script : List BodyStep :=
      if gateAtOpen then [.piece p64, .end] else [.wait gate, .piece p64, .end]
    let openGate? : Option SourceGate := if gateAtOpen then some gate else none
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (scriptedSource (some 64) script openGate? log))
    let head := expectedHeadFromResponse 1 response false
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := requestPath }
    let options : H2InlineOptions := {}
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => gatedHeadClient request gate log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: HEADERS is the first response frame observed while the source gate is held"
          #[head] #[observed.headFrame]) && ok
        ok := (← checkTrue
          s!"{label}: the source gate was still held when HEADERS was observed"
          observed.gateHeld) && ok
        ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
        ok := (← checkEq s!"{label}: regular fields match the fixture headers"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes s!"{label}: parsed body equals the constructed fixture body"
          p64 observed.response.body) && ok
        ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
          #[head, dataFrame 1 p64 false, dataFrame 1 ByteArray.empty true]
          (responseFramesFor observed.frames 1)) && ok
        ok := (← checkSourceLog label #["open", "gate", "piece:64", "end"]
          observed.sourceLog) && ok
        ok := (← checkEq s!"{label}: the source is opened exactly once"
          1 (countEntries observed.sourceLog "open")) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

-- With `inlineResponsePrefetch := true`, the route prefetches an eligible source before stepping
-- HEADERS, so HEADERS is not written while the source gate is held. The source gate holds the
-- prefetched response until released; callers opting in must not supply gated sources. This row
-- waits on the check-owned source-entry signal, checks the gate is still held, releases it, and
-- then reads the response, rather than waiting on a wire frame or a clock. The wire-observable
-- HEADERS-while-held assertion belongs to the default `false` rows.
def runOptInGatedKnownSmall (label : String) (requestPath : String)
    (pairs : Array (String × String)) (gateAtOpen : Bool) : IO Bool := do
  try
    let gate ← SourceGate.new
    let entry ← SourceEntry.new
    let p64 := bytesOfSize 64 19
    let script : List BodyStep :=
      if gateAtOpen then [.piece p64, .end] else [.wait gate, .piece p64, .end]
    let openGate? : Option SourceGate := if gateAtOpen then some gate else none
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (scriptedSource (some 64) script openGate? log (entry? := some entry)))
    let head := expectedHeadFromResponse 1 response false
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := requestPath }
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => entryGatedClient request gate entry log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkTrue
          s!"{label}: the source gate was still held when the source entered it"
          observed.gateHeld) && ok
        ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
        ok := (← checkEq s!"{label}: regular fields match the fixture headers"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes s!"{label}: parsed body equals the constructed fixture body"
          p64 observed.response.body) && ok
        ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
          #[head, dataFrame 1 p64 false, dataFrame 1 ByteArray.empty true]
          (responseFramesFor observed.frames 1)) && ok
        ok := (← checkEq s!"{label}: the source is opened exactly once"
          1 (countEntries observed.sourceLog "open")) && ok
        ok := (← checkSourceLog label #["open", "gate", "piece:64"]
          observed.sourceLog) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runFallbackGated : IO Bool := do
  let label := "H2FP3 fallback-controls 3b"
  try
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let p64 := bytesOfSize 64 19
    let pairs : Array (String × String) := #[("X-Check", "gated")]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (scriptedSource none [.piece p64, .end] (some gate) log))
    let head := expectedHeadFromResponse 1 response false
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/gated" }
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => gatedHeadClient request gate log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: HEADERS is the first response frame observed while the source gate is held"
          #[head] #[observed.headFrame]) && ok
        ok := (← checkTrue
          s!"{label}: the source gate was still held when HEADERS was observed"
          observed.gateHeld) && ok
        ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
        ok := (← checkEq s!"{label}: regular fields match the fixture headers"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes s!"{label}: parsed body equals the constructed fixture body"
          p64 observed.response.body) && ok
        ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
          #[head, dataFrame 1 p64 false, dataFrame 1 ByteArray.empty true]
          (responseFramesFor observed.frames 1)) && ok
        ok := (← checkSourceLog label #["open", "gate", "piece:64", "end"]
          observed.sourceLog) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runFallbackDefaultStreamingAndGated : IO Bool := do
  let label := "H2FP3 fallback-controls 3e"
  try
    let body200 := bytesOfSize 200 11
    let p64 := bytesOfSize 64 19
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairs64 : Array (String × String) := #[("Content-Length", "64")]
    let head200 ← expectedHeadForPairs 1 200 pairs200 false
    let head64 ← expectedHeadForPairs 1 200 pairs64 false
    let default200 ← runDefaultStreamingPair s!"{label} 3e(i) default-streaming-200"
      "/default-200" pairs200 200 [.piece body200] body200
      #["open", "piece:200", "end"] #["open", "piece:200"]
      #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let default64 ← runDefaultStreamingPair s!"{label} 3e(i) default-streaming-64"
      "/default-64" pairs64 64 [.piece p64] p64
      #["open", "piece:64", "end"] #["open", "piece:64"]
      #[head64, dataFrame 1 p64 false, dataFrame 1 ByteArray.empty true]
    let pairsOpen : Array (String × String) := #[("X-Check", "small-gated-open")]
    let pairsPull : Array (String × String) := #[("X-Check", "small-gated-pull")]
    let gatedOpen ← runDefaultGatedKnownSmall s!"{label} 3e(ii) default-gated-open"
      "/default-gated-open" pairsOpen true
    let gatedPull ← runDefaultGatedKnownSmall s!"{label} 3e(iii) default-gated-pull"
      "/default-gated-pull" pairsPull false
    let optInGatedOpen ← runOptInGatedKnownSmall s!"{label} 3e(iv) opt-in-gated-open"
      "/opt-in-gated-open" pairsOpen true
    let optInGatedPull ← runOptInGatedKnownSmall s!"{label} 3e(iv) opt-in-gated-pull"
      "/opt-in-gated-pull" pairsPull false
    pure (default200 && default64 && gatedOpen && gatedPull && optInGatedOpen
      && optInGatedPull)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runFallbackControls : IO Bool := do
  let label := "H2FP3 fallback-controls"
  try
    let body4097 := bytesOfSize 4097 17
    let p2048 := body4097.extract 0 2048
    let p2049 := body4097.extract 2048 4097
    let pairsOver : Array (String × String) :=
      #[("Content-Length", "4097"), ("X-Check", "fallback")]
    let headOver ← expectedHeadForPairs 1 200 pairsOver false
    let overLimit ← runParityPair s!"{label} 3a over-limit-4097" "/over-limit"
      pairsOver (some 4097) [.piece p2048, .piece p2049, .end] (p2048 ++ p2049)
      #["open", "piece:2048", "piece:2049", "end"]
      #["open", "piece:2048", "piece:2049", "end"]
      #[headOver, dataFrame 1 p2048 false, dataFrame 1 p2049 false,
        dataFrame 1 ByteArray.empty true] false
    let gated ← runFallbackGated
    let body200 := bytesOfSize 200 11
    let pairsT1 : Array (String × String) :=
      #[("Content-Length", "200"), ("Trailer", "x-check-digest")]
    let pairsT2 : Array (String × String) :=
      #[("Content-Length", "200"), ("tRaIlEr", "x-check-second")]
    let headT1 ← expectedHeadForPairs 1 200 pairsT1 false
    let headT2 ← expectedHeadForPairs 1 200 pairsT2 false
    let trailerT1 ← runParityPair s!"{label} 3c trailer-t1" "/trailer-t1"
      pairsT1 (some 200) [.piece body200] body200
      #["open", "piece:200", "end"] #["open", "piece:200", "end"]
      #[headT1, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true] false
    let trailerT2 ← runParityPair s!"{label} 3c trailer-t2" "/trailer-t2"
      pairsT2 (some 200) [.piece body200] body200
      #["open", "piece:200", "end"] #["open", "piece:200", "end"]
      #[headT2, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true] false
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let head200 ← expectedHeadForPairs 1 200 pairs200 false
    let eligibleControl ← runParityPair s!"{label} 3d eligible-control" "/eligible-control"
      pairs200 (some 200) [.piece body200] body200
      #["open", "piece:200"] #["open", "piece:200", "end"]
      #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true] true
    let defaultStreamingAndGated ← runFallbackDefaultStreamingAndGated
    pure (overLimit && gated && trailerT1 && trailerT2 && eligibleControl
      && defaultStreamingAndGated)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP4 — flow-control -/

structure FlowObservations where
  firstFrame : Frame
  secondFrame : Frame
  beforeFrames : Array Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

structure FlowNormalObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def zeroWindowClient (bodyLog : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error FlowObservations := do
  let peer ← PeerClient.connect port
  let settings : Array Http.H2.Codec.Settings.Setting :=
    #[{ id := .enablePush, value := 0 }, { id := .initialWindowSize, value := 0 }]
  let (firstFrame, secondFrame) ← performHandshake peer settings
  let bodyRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/body" }
  let emptyRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/empty" }
  peer.sendFrames #[bodyRequest.frame true]
  let headFrame ← peer.nextFrame
  peer.sendFrames #[emptyRequest.frame true]
  let _emptyResponse ← readResponse peer 3
  let beforeFrames ← eio peer.log.get
  peer.sendFrames #[windowUpdateFrame 1 200]
  let response ← readResponseWithFirst peer 1 headFrame
  let frames ← eio peer.log.get
  let sourceLog ← eio bodyLog.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, beforeFrames := beforeFrames,
         response := response, frames := frames, sourceLog := sourceLog }

def normalWindowClient (bodyLog : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error FlowNormalObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  let bodyRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/body" }
  peer.sendFrames #[bodyRequest.frame true]
  let response ← readResponse peer 1
  let frames ← eio peer.log.get
  let sourceLog ← eio bodyLog.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
         frames := frames, sourceLog := sourceLog }

def runFlowControl : IO Bool := do
  let label := "H2FP4 flow-control"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let head ← expectedHeadForPairs 1 200 pairs false
    let emptyHead ← expectedHeadForPairs 3 200 (#[] : Array (String × String)) true
    let zeroWindowExpectedFrames : Array Frame := #[head, dataFrame 1 body200 true]
    let expectedFrames : Array Frame :=
      #[head, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let options : H2InlineOptions := { inlineResponsePrefetch := true }

    -- 4a zero initial stream send window
    let logA ← IO.mkRef (#[] : Array String)
    let bodyResponseA ← responseWithHeaders 200 pairs
      (some (scriptedSource (some 200) [.piece body200] none logA))
    let emptyResponse : Http.Server.Response :=
      { status := { code := 200 }, headers := #[], body := none }
    let handlerA : H2StreamingHandler Unit := fun _ request =>
      if request.head.path == "/body" then pure bodyResponseA
      else if request.head.path == "/empty" then pure emptyResponse
      else throw (IO.userError s!"unexpected path {request.head.path}")
    let runA ← withInlineRoute 1 handlerA (fun _ => pure ()) options
      (fun port => zeroWindowClient logA port)
    let mut ok := true
    let mut observedA? : Option FlowObservations := none
    match runA.clientResult with
    | .error error => do
        reportFailure s!"{label} 4a: the inline route and client complete"
          (describeErrorText error)
        ok := false
    | .ok observed => do
        ok := (← checkRouteOutcomeOk s!"{label} 4a: the route returns .ok ()"
          runA.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label} 4a: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          runA.announced?) && ok
        ok := (← checkInlineHandshake s!"{label} 4a" options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label} 4a: before WINDOW_UPDATE stream 1 has only the response HEADERS frame"
          #[head] (streamFramesFor observed.beforeFrames 1)) && ok
        ok := (← checkFramesEq
          s!"{label} 4a: the bodyless sibling stream 3 completes while stream 1 DATA is credit-blocked"
          #[emptyHead] (streamFramesFor observed.beforeFrames 3)) && ok
        ok := (← checkStatus s!"{label} 4a after WINDOW_UPDATE: status 200"
          200 observed.response) && ok
        ok := (← checkEq
          s!"{label} 4a after WINDOW_UPDATE: regular fields match the fixture headers"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes
          s!"{label} 4a after WINDOW_UPDATE: parsed body equals the constructed fixture body"
          body200 observed.response.body) && ok
        ok := (← checkFramesEq
          s!"{label} 4a after WINDOW_UPDATE: stream 1 response frames equal the expected sequence"
          zeroWindowExpectedFrames (streamFramesFor observed.frames 1)) && ok
        let pieceEntries := observed.sourceLog.filter fun entry => entry.startsWith "piece:"
        ok := (← checkEq
          s!"{label} 4a: the source is opened exactly once"
          1 (countEntries observed.sourceLog "open")) && ok
        ok := (← checkEq
          s!"{label} 4a: the source pulls exactly the 200-byte piece and no extra bytes"
          (#["piece:200"] : Array String) pieceEntries) && ok
        ok := (← checkFastSourceLog s!"{label} 4a" #["open", "piece:200"]
          observed.sourceLog) && ok
        observedA? := some observed

    -- 4b normal-window fast control
    let logB ← IO.mkRef (#[] : Array String)
    let bodyResponseB ← responseWithHeaders 200 pairs
      (some (scriptedSource (some 200) [.piece body200] none logB))
    let runB ← withInlineRoute 1 (responseHandler bodyResponseB) (fun _ => pure ())
      options (fun port => normalWindowClient logB port)
    match runB.clientResult with
    | .error error => do
        reportFailure s!"{label} 4b: the inline route and client complete"
          (describeErrorText error)
        ok := false
    | .ok observed => do
        ok := (← checkRouteOutcomeOk s!"{label} 4b: the route returns .ok ()"
          runB.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label} 4b: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          runB.announced?) && ok
        ok := (← checkInlineHandshake s!"{label} 4b" options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkStatus s!"{label} 4b: status 200" 200 observed.response) && ok
        ok := (← checkEq
          s!"{label} 4b: regular fields match the fixture headers"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes
          s!"{label} 4b: parsed body equals the constructed fixture body"
          body200 observed.response.body) && ok
        ok := (← checkFramesEq
          s!"{label} 4b: stream 1 response frames equal the expected sequence"
          expectedFrames (streamFramesFor observed.frames 1)) && ok
        ok := (← checkFastSourceLog s!"{label} 4b" #["open", "piece:200"]
          observed.sourceLog) && ok
        match observedA? with
        | some observedA => do
            ok := (← checkEq
              s!"{label} 4a and 4b: parsed statuses are equal"
              observed.response.status observedA.response.status) && ok
            ok := (← checkEq
              s!"{label} 4a and 4b: parsed regular fields are equal"
              observed.response.fields observedA.response.fields) && ok
            ok := (← checkEqBytes
              s!"{label} 4a and 4b: parsed bodies are equal"
              observed.response.body observedA.response.body) && ok
            ok := (← checkFramesEq
              s!"{label} 4a and 4b: stream 1 HEADERS frames are equal"
              (responseHeaderFramesFor observed.frames 1)
              (responseHeaderFramesFor observedA.frames 1)) && ok
            ok := (← checkEqBytes
              s!"{label} 4a and 4b: stream 1 DATA payload bytes are equal"
              (responseDataBytes observed.frames 1)
              (responseDataBytes observedA.frames 1)) && ok
        | none => ok := false
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Handler event register -/

inductive HandlerPhase where
  | started
  | completed
  deriving Repr, BEq

structure HandlerEvent where
  streamId : UInt32
  path : String
  phase : HandlerPhase
  deriving Repr, BEq

def recordHandlerStart (register : Std.Mutex (Array HandlerEvent))
    (streamId : UInt32) (path : String) : IO Unit :=
  register.atomically do
    set ((← get).push { streamId := streamId, path := path, phase := .started })

def recordHandlerComplete (register : Std.Mutex (Array HandlerEvent))
    (streamId : UInt32) (path : String) : IO Unit :=
  register.atomically do
    set ((← get).push { streamId := streamId, path := path, phase := .completed })

def snapshotHandlerEvents (register : Std.Mutex (Array HandlerEvent)) :
    IO (Array HandlerEvent) :=
  register.atomically do pure (← get)

/-! ## H2FP5 — typed-failures -/

structure PreResponseObservations where
  firstFrame : Frame
  secondFrame : Frame
  failureFrame : Frame
  responseFollowup : WireResponse
  frames : Array Frame
  preCloseFailures : Array FailureObservation
  followupLog : Array String

def preResponseClient (followupLog : IO.Ref (Array String))
    (failures : Std.Mutex (Array FailureObservation)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error PreResponseObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  let failsRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/fails" }
  let fixedRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/fixed" }
  peer.sendFrames #[failsRequest.frame true]
  let failureFrame ← peer.nextFrame
  peer.sendFrames #[fixedRequest.frame true]
  let responseFollowup ← readResponse peer 3
  let frames ← eio peer.log.get
  let followupLogSnapshot ← eio followupLog.get
  let preCloseFailures ← eio (snapshotFailures failures)
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, failureFrame := failureFrame,
         responseFollowup := responseFollowup, frames := frames,
         preCloseFailures := preCloseFailures, followupLog := followupLogSnapshot }

def preResponseFailureMessage : String :=
  "inline handler failure before any response byte"

def runTypedFailurePreResponse : IO Bool := do
  let label := "H2FP5 typed-failures 5a pre-response"
  try
    let body200 := bytesOfSize 200 11
    let fixedPairs : Array (String × String) := #[("Content-Length", "200")]
    let fixedLog ← IO.mkRef (#[] : Array String)
    let fixedResponse ← responseWithHeaders 200 fixedPairs
      (some (scriptedSource (some 200) [.piece body200] none fixedLog))
    let register ← Std.Mutex.new (#[] : Array HandlerEvent)
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let handler : H2StreamingHandler Unit := fun _ request => do
      eio (recordHandlerStart register request.streamId request.head.path)
      if request.head.path == "/fails" then
        throw (IO.userError preResponseFailureMessage)
      else if request.head.path == "/fixed" then do
        eio (recordHandlerComplete register request.streamId request.head.path)
        pure fixedResponse
      else
        throw (IO.userError s!"unexpected path {request.head.path}")
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 handler (recordFailure failures) options
      (fun port => preResponseClient fixedLog failures port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: failed stream 1 writes only RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 1 2] (streamFramesFor observed.frames 1)) && ok
        ok := (← checkStatus s!"{label} follow-up stream 3: status 200"
          200 observed.responseFollowup) && ok
        ok := (← checkEq
          s!"{label} follow-up stream 3: regular fields match the fixture headers"
          (expectedFields fixedPairs) observed.responseFollowup.fields) && ok
        ok := (← checkEqBytes
          s!"{label} follow-up stream 3: parsed body equals the constructed fixture body"
          body200 observed.responseFollowup.body) && ok
        let followHead ← expectedHeadForPairs 3 200 fixedPairs false
        ok := (← checkFramesEq
          s!"{label} follow-up stream 3: response frames equal the expected sequence"
          #[followHead, dataFrame 3 body200 false, dataFrame 3 ByteArray.empty true]
          (responseFramesFor observed.frames 3)) && ok
        ok := (← checkFastSourceLog s!"{label} follow-up stream 3"
          #["open", "piece:200"] observed.followupLog) && ok
        let failureRow := FailureObservation.stream 1
          (toString (IO.userError preResponseFailureMessage))
        ok := (← checkEq
          s!"{label}: before close the failure register records exactly the stream 1 failure"
          #[failureRow] observed.preCloseFailures) && ok
        let afterFailures ← snapshotFailures failures
        ok := (← checkEq
          s!"{label}: after the route returns the failure register records the stream failure then the clean-close connection failure"
          #[failureRow, FailureObservation.connection cleanCloseDetail] afterFailures) && ok
        let events ← snapshotHandlerEvents register
        let expectedEvents : Array HandlerEvent := #[
          { streamId := 1, path := "/fails", phase := .started },
          { streamId := 3, path := "/fixed", phase := .started },
          { streamId := 3, path := "/fixed", phase := .completed }]
        ok := (← checkEq
          s!"{label}: handler register shows stream 1 started not completed and stream 3 started and completed"
          expectedEvents events) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure PolicyObservations where
  firstFrame : Frame
  secondFrame : Frame
  invalidResetFrame : Frame
  informationalResetFrame : Frame
  responseFollowup : WireResponse
  frames : Array Frame
  preCloseFailures : Array FailureObservation
  followupLog : Array String

def policyClient (followupLog : IO.Ref (Array String))
    (failures : Std.Mutex (Array FailureObservation)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error PolicyObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  let invalidRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/invalid" }
  let informationalRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/informational" }
  let fixedRequest : RequestSpec :=
    { streamId := 5, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/fixed" }
  peer.sendFrames #[invalidRequest.frame true]
  let invalidResetFrame ← peer.nextFrame
  peer.sendFrames #[informationalRequest.frame true]
  let informationalResetFrame ← peer.nextFrame
  peer.sendFrames #[fixedRequest.frame true]
  let responseFollowup ← readResponse peer 5
  let frames ← eio peer.log.get
  let followupLogSnapshot ← eio followupLog.get
  let preCloseFailures ← eio (snapshotFailures failures)
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         invalidResetFrame := invalidResetFrame,
         informationalResetFrame := informationalResetFrame,
         responseFollowup := responseFollowup, frames := frames,
         preCloseFailures := preCloseFailures, followupLog := followupLogSnapshot }

def runTypedFailurePolicy : IO Bool := do
  let label := "H2FP5 typed-failures 5b policy"
  try
    let body200 := bytesOfSize 200 11
    let fixedPairs : Array (String × String) := #[("Content-Length", "200")]
    let invalidLog ← IO.mkRef (#[] : Array String)
    let informationalLog ← IO.mkRef (#[] : Array String)
    let fixedLog ← IO.mkRef (#[] : Array String)
    let invalidResponse ← responseWithHeaders 99 #[]
      (some (scriptedSource (some 1) [.piece (bytesOfSize 1 5)] none invalidLog))
    let informationalResponse ← responseWithHeaders 100 #[]
      (some (scriptedSource (some 1) [.piece (bytesOfSize 1 7)] none informationalLog))
    let fixedResponse ← responseWithHeaders 200 fixedPairs
      (some (scriptedSource (some 200) [.piece body200] none fixedLog))
    let register ← Std.Mutex.new (#[] : Array HandlerEvent)
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let handler : H2StreamingHandler Unit := fun _ request => do
      eio (recordHandlerStart register request.streamId request.head.path)
      if request.head.path == "/invalid" then
        pure invalidResponse
      else if request.head.path == "/informational" then
        pure informationalResponse
      else if request.head.path == "/fixed" then do
        eio (recordHandlerComplete register request.streamId request.head.path)
        pure fixedResponse
      else
        throw (IO.userError s!"unexpected path {request.head.path}")
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 handler (recordFailure failures) options
      (fun port => policyClient fixedLog failures port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: invalid status stream 1 writes only RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 1 2] (streamFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: informational status stream 3 writes only RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 3 2] (streamFramesFor observed.frames 3)) && ok
        ok := (← checkFramesEq
          s!"{label}: invalid status stream 1 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: informational status stream 3 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 3)) && ok
        let invalidLogSnapshot ← invalidLog.get
        let informationalLogSnapshot ← informationalLog.get
        ok := (← checkEq
          s!"{label}: the invalid-status response source is never opened"
          (#[] : Array String) invalidLogSnapshot) && ok
        ok := (← checkEq
          s!"{label}: the informational-status response source is never opened"
          (#[] : Array String) informationalLogSnapshot) && ok
        ok := (← checkStatus s!"{label} follow-up stream 5: status 200"
          200 observed.responseFollowup) && ok
        ok := (← checkEq
          s!"{label} follow-up stream 5: regular fields match the fixture headers"
          (expectedFields fixedPairs) observed.responseFollowup.fields) && ok
        ok := (← checkEqBytes
          s!"{label} follow-up stream 5: parsed body equals the constructed fixture body"
          body200 observed.responseFollowup.body) && ok
        let followHead ← expectedHeadForPairs 5 200 fixedPairs false
        ok := (← checkFramesEq
          s!"{label} follow-up stream 5: response frames equal the expected sequence"
          #[followHead, dataFrame 5 body200 false, dataFrame 5 ByteArray.empty true]
          (responseFramesFor observed.frames 5)) && ok
        ok := (← checkFastSourceLog s!"{label} follow-up stream 5"
          #["open", "piece:200"] observed.followupLog) && ok
        let expectedPreClose : Array FailureObservation := #[
          FailureObservation.stream 1
            "the response status 99 is outside 100 through 999",
          FailureObservation.stream 3
            "the response status 100 is informational; this route writes one final response"]
        ok := (← checkEq
          s!"{label}: before close the failure register records exactly the two policy failures"
          expectedPreClose observed.preCloseFailures) && ok
        let afterFailures ← snapshotFailures failures
        ok := (← checkEq
          s!"{label}: after the route returns the failure register appends the clean-close connection failure"
          (expectedPreClose.push (FailureObservation.connection cleanCloseDetail))
          afterFailures) && ok
        let events ← snapshotHandlerEvents register
        let expectedEvents : Array HandlerEvent := #[
          { streamId := 1, path := "/invalid", phase := .started },
          { streamId := 3, path := "/informational", phase := .started },
          { streamId := 5, path := "/fixed", phase := .started },
          { streamId := 5, path := "/fixed", phase := .completed }]
        ok := (← checkEq
          s!"{label}: handler register shows streams 1 and 3 started not completed and stream 5 started and completed"
          expectedEvents events) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure DrainObservations where
  firstFrame : Frame
  secondFrame : Frame
  frames : Array Frame
  leftover : ByteArray
  failures : Array FailureObservation
  sourceLog : Array String

def drainClient (request : RequestSpec) (log : IO.Ref (Array String))
    (failures : Std.Mutex (Array FailureObservation)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error DrainObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let (frames, leftover) ← collectFramesUntilClose peer
  let failuresSnapshot ← eio (snapshotFailures failures)
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, frames := frames,
         leftover := leftover, failures := failuresSnapshot, sourceLog := sourceLog }

def runDrainCase (label : String) (pairs : Array (String × String))
    (makeFastSource : IO.Ref (Array String) → Http.BodySource)
    (makeGenericSource : IO.Ref (Array String) → Http.BodySource)
    (expectedFastLog expectedGenericLog : Array String)
    (expectedError : Http.H2.Server.ServerError)
    (expectedStreamFrames : Array Frame)
    (expectedHighestStream expectedCode : UInt32) : IO Bool := do
  let fastLog ← IO.mkRef (#[] : Array String)
  let genericLog ← IO.mkRef (#[] : Array String)
  let fastResponse ← responseWithHeaders 200 pairs (some (makeFastSource fastLog))
  let genericResponse ← responseWithHeaders 200 pairs (some (makeGenericSource genericLog))
  let fastFailures ← Std.Mutex.new (#[] : Array FailureObservation)
  let genericFailures ← Std.Mutex.new (#[] : Array FailureObservation)
  let request : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/drain" }
  let options : H2InlineOptions := { inlineResponsePrefetch := true }
  let fastRun ← withInlineRoute 1 (responseHandler fastResponse) (recordFailure fastFailures)
    options (fun port => drainClient request fastLog fastFailures port)
  match fastRun.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete"
        (describeErrorText error)
      pure false
  | .ok fastObserved => do
      let genericRun ← withInlineRoute 1 (responseHandler genericResponse)
        (recordFailure genericFailures) options
        (fun port => drainClient request genericLog genericFailures port)
      match genericRun.clientResult with
      | .error error => do
          reportFailure s!"{label}: the generic control route and client complete"
            (describeErrorText error)
          pure false
      | .ok genericObserved => do
          let mut ok := true
          ok := (← checkRouteOutcomeOk s!"{label} fast: the route returns .ok ()"
            fastRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} fast: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            fastRun.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} fast" options
            fastObserved.firstFrame fastObserved.secondFrame) && ok
          ok := (← checkRouteOutcomeOk s!"{label} generic: the route returns .ok ()"
            genericRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} generic: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            genericRun.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} generic" options
            genericObserved.firstFrame genericObserved.secondFrame) && ok
          let expectedFailures : Array FailureObservation := #[
            FailureObservation.stream 1 (reprStr expectedError),
            FailureObservation.connection (reprStr expectedError)]
          ok := (← checkFramesEq
            s!"{label} fast: stream 1 frames equal the expected sequence"
            expectedStreamFrames (streamFramesFor fastObserved.frames 1)) && ok
          ok := (← checkGoAwayShape s!"{label} fast" fastObserved.frames
            expectedHighestStream expectedCode) && ok
          ok := (← checkSourceLog s!"{label} fast" expectedFastLog
            fastObserved.sourceLog) && ok
          ok := (← checkEq
            s!"{label} fast: the failure register records the active-stream failAll outcome then the connection failure"
            expectedFailures fastObserved.failures) && ok
          ok := (← checkFramesEq
            s!"{label} generic: stream 1 frames equal the expected sequence"
            expectedStreamFrames (streamFramesFor genericObserved.frames 1)) && ok
          ok := (← checkGoAwayShape s!"{label} generic" genericObserved.frames
            expectedHighestStream expectedCode) && ok
          ok := (← checkSourceLog s!"{label} generic" expectedGenericLog
            genericObserved.sourceLog) && ok
          ok := (← checkEq
            s!"{label} generic: the failure register records the active-stream failAll outcome then the connection failure"
            expectedFailures genericObserved.failures) && ok
          ok := (← checkFramesEq
            s!"{label}: fast and generic stream 1 frames are identical"
            (streamFramesFor fastObserved.frames 1)
            (streamFramesFor genericObserved.frames 1)) && ok
          ok := (← checkFramesEq
            s!"{label}: fast and generic GOAWAY frames are identical"
            (goAwayFramesOf fastObserved.frames)
            (goAwayFramesOf genericObserved.frames)) && ok
          ok := (← checkEq
            s!"{label}: fast and generic failure registers are identical"
            fastObserved.failures genericObserved.failures) && ok
          ok := (← checkEq
            s!"{label}: fast and generic source logs are identical"
            fastObserved.sourceLog genericObserved.sourceLog) && ok
          pure ok

def runTypedFailures : IO Bool := do
  let label := "H2FP5 typed-failures"
  try
    let preResponse ← runTypedFailurePreResponse
    let policy ← runTypedFailurePolicy
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let head200 ← expectedHeadForPairs 1 200 pairs200 false
    let openFailure ← runDrainCase s!"{label} 5c open-throw" pairs200
      (fun log => openThrowingSource (some 200) "scripted open failure" log)
      (fun log => openThrowingSource none "scripted open failure" log)
      #["open"] #["open"]
      (.invalidEvent (toString (IO.userError "scripted open failure")))
      #[head200] 1 2
    let nextError ← runDrainCase s!"{label} 5d next-error" pairs200
      (fun log => scriptedSource (some 200) [.error "scripted read failure"] none log)
      (fun log => scriptedSource none [.error "scripted read failure"] none log)
      #["open", "error:scripted read failure"] #["open", "error:scripted read failure"]
      (.invalidEvent "scripted read failure")
      #[head200] 1 2
    let nextThrow ← runDrainCase s!"{label} 5e next-throw" pairs200
      (fun log => scriptedSource (some 200) [.throw "scripted next failure"] none log)
      (fun log => scriptedSource none [.throw "scripted next failure"] none log)
      #["open", "throw:scripted next failure"] #["open", "throw:scripted next failure"]
      (.invalidEvent (toString (IO.userError "scripted next failure")))
      #[head200] 1 2
    let p100a := bytesOfSize 100 27
    let heldFirst ← runDrainCase s!"{label} 5f pull-then-error-held-first" pairs200
      (fun log => scriptedSource (some 200)
        [.piece p100a, .error "scripted second read failure"] none log)
      (fun log => scriptedSource none
        [.piece p100a, .error "scripted second read failure"] none log)
      #["open", "piece:100", "error:scripted second read failure"]
      #["open", "piece:100", "error:scripted second read failure"]
      (.invalidEvent "scripted second read failure")
      #[head200, dataFrame 1 p100a false] 1 2
    let pairs300 : Array (String × String) := #[("Content-Length", "300")]
    let head300 ← expectedHeadForPairs 1 200 pairs300 false
    let p1 := bytesOfSize 100 29
    let p2 := bytesOfSize 100 41
    let heldLast ← runDrainCase s!"{label} 5g pull-pull-error-held-last" pairs300
      (fun log => scriptedSource (some 300)
        [.piece p1, .piece p2, .error "scripted third read failure"] none log)
      (fun log => scriptedSource none
        [.piece p1, .piece p2, .error "scripted third read failure"] none log)
      #["open", "piece:100", "piece:100", "error:scripted third read failure"]
      #["open", "piece:100", "piece:100", "error:scripted third read failure"]
      (.invalidEvent "scripted third read failure")
      #[head300, dataFrame 1 p1 false, dataFrame 1 p2 false] 1 2
    let big200 := bytesOfSize 200 15
    let pairsOverrun : Array (String × String) := #[("X-Check", "overrun")]
    let headOverrun ← expectedHeadForPairs 1 200 pairsOverrun false
    let overrunParity ← runParityPair s!"{label} 5h overrun-fallback" "/overrun"
      pairsOverrun (some 100) [.piece big200, .end] big200
      #["open", "piece:200", "end"] #["open", "piece:200", "end"]
      #[headOverrun, dataFrame 1 big200 false, dataFrame 1 ByteArray.empty true] false
    let body200 := bytesOfSize 200 11
    let headFast ← expectedHeadForPairs 1 200 pairs200 false
    let fastControl ← runParityPair s!"{label} 5i fast-success-control" "/fast"
      pairs200 (some 200) [.piece body200] body200
      #["open", "piece:200"] #["open", "piece:200", "end"]
      #[headFast, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true] true
    pure (preResponse && policy && openFailure && nextError && nextThrow && heldFirst
      && heldLast && overrunParity && fastControl)
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP6 — reset-stop -/

def newStop : IO (LeanIn.Task.Task Unit) := do
  let cell ← (LeanIn.Task.Join.new : IO (LeanIn.Task.Join Unit))
  let token ← LeanIn.Task.Cancel.new
  pure { cell := cell, token := token }

def fireStop (stop : LeanIn.Task.Task Unit) : IO Unit :=
  LeanIn.Task.Cancel.cancel stop.token

def stopDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport
    (Http.H2.TransportError.readFailed "the HTTP/2 connection read was stopped")) :
    Http.H2.Server.ServerError)

structure ResetSiblingObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def resetSiblingClient (resetRequest fastRequest : RequestSpec)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ResetSiblingObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[resetRequest.frame false, rstStreamFrame 1 8, fastRequest.frame true]
  let response ← readResponse peer fastRequest.streamId
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
         frames := frames, sourceLog := sourceLog }

def stopClient (failures : Std.Mutex (Array FailureObservation)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error (Array Frame × ByteArray × Array FailureObservation) := do
  let peer ← PeerClient.connect port
  let (frames, leftover) ← collectFramesUntilClose peer
  let failuresSnapshot ← eio (snapshotFailures failures)
  try PeerClient.close peer catch _error => pure ()
  pure (frames, leftover, failuresSnapshot)

def runResetStop : IO Bool := do
  let label := "H2FP6 reset-stop"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let head ← expectedHeadForPairs 3 200 pairs false
    let mut ok := true

    -- 6a peer reset of an incomplete stream with a completing sibling
    do
      let log ← IO.mkRef (#[] : Array String)
      let response ← responseWithHeaders 200 pairs
        (some (scriptedSource (some 200) [.piece body200] none log))
      let register ← Std.Mutex.new (#[] : Array HandlerEvent)
      let handler : H2StreamingHandler Unit := fun _ request => do
        eio (recordHandlerStart register request.streamId request.head.path)
        if request.head.path == "/fast" then
          eio (recordHandlerComplete register request.streamId request.head.path)
        pure response
      let resetRequest : RequestSpec :=
        { streamId := 1, method := "POST", scheme := "http", authority := "h2.inline",
          path := "/reset" }
      let fastRequest : RequestSpec :=
        { streamId := 3, method := "GET", scheme := "http", authority := "h2.inline",
          path := "/fast" }
      let options : H2InlineOptions := { inlineResponsePrefetch := true }
      let run ← withInlineRoute 1 handler (fun _ => pure ()) options
        (fun port => resetSiblingClient resetRequest fastRequest log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} 6a: the inline route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkRouteOutcomeOk s!"{label} 6a: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} 6a: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} 6a" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkFramesEq
            s!"{label} 6a: the reset stream 1 has no response frames"
            (#[] : Array Frame) (streamFramesFor observed.frames 1)) && ok
          let events ← snapshotHandlerEvents register
          let expectedEvents : Array HandlerEvent := #[
            { streamId := 3, path := "/fast", phase := .started },
            { streamId := 3, path := "/fast", phase := .completed }]
          ok := (← checkEq
            s!"{label} 6a: handler register has no entry for reset stream 1 and stream 3 started and completed"
            expectedEvents events) && ok
          ok := (← checkStatus s!"{label} 6a: stream 3 response status 200"
            200 observed.response) && ok
          ok := (← checkEq
            s!"{label} 6a: stream 3 regular fields match the fixture headers"
            (expectedFields pairs) observed.response.fields) && ok
          ok := (← checkEqBytes
            s!"{label} 6a: stream 3 parsed body equals the constructed fixture body"
            body200 observed.response.body) && ok
          ok := (← checkFramesEq
            s!"{label} 6a: stream 3 response frames equal the expected sequence"
            #[head, dataFrame 3 body200 false, dataFrame 3 ByteArray.empty true]
            (responseFramesFor observed.frames 3)) && ok
          ok := (← checkFastSourceLog s!"{label} 6a stream 3"
            #["open", "piece:200"] observed.sourceLog) && ok

    -- 6b pre-fired read-control stop
    do
      let failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← IO.mkRef (0 : Nat)
      let log ← IO.mkRef (#[] : Array String)
      let response ← responseWithHeaders 200 pairs
        (some (scriptedSource (some 200) [.piece body200] none log))
      let handler : H2StreamingHandler Unit := fun _ _ => do
        eio (invocations.modify fun count => count + 1)
        pure response
      let stop ← newStop
      fireStop stop
      let options : H2InlineOptions :=
        { readControls := { stop? := some stop }, inlineResponsePrefetch := true }
      let run ← withInlineRoute 1 handler (recordFailure failures) options
        (fun port => stopClient failures port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} 6b: the inline route and client complete"
            (describeErrorText error)
          ok := false
      | .ok (frames, leftover, failuresSnapshot) => do
          ok := (← checkRouteOutcomeOk s!"{label} 6b: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} 6b: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkEq
            s!"{label} 6b: the handler was never invoked" 0 (← invocations.get)) && ok
          ok := (← checkTrue
            s!"{label} 6b: the wire carries only a GOAWAY frame or no frame"
            (frames.all fun frame => frame.frameType == .goAway)) && ok
          ok := (← checkTrue
            s!"{label} 6b: the wire carries no HEADERS or DATA frame"
            (frames.all fun frame =>
              frame.frameType != .headers && frame.frameType != .data)) && ok
          ok := (← checkEqBytes
            s!"{label} 6b: no unread partial frame bytes remain"
            ByteArray.empty leftover) && ok
          ok := (← checkEq
            s!"{label} 6b: the failure register records exactly the typed read-stopped connection failure"
            #[FailureObservation.connection stopDetail] failuresSnapshot) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP7 — bounded-buffering -/

structure GatedReleaseObservations where
  firstFrame : Frame
  secondFrame : Frame
  framesBefore : Array Frame
  sourceLogBefore : Array String
  gateHeld : Bool
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def oversizeGatedClient (request : RequestSpec) (gate : SourceGate)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error GatedReleaseObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let head ← peer.nextFrame
  let firstData ← peer.nextFrame
  let released ← eio (gate.isReleased)
  let gateHeld := !released
  eio (gate.waitEntered)
  let framesBefore ← eio peer.log.get
  let sourceLogBefore ← eio log.get
  eio (SourceGate.release gate)
  let build0 : ResponseBuild ← match feedFrameToResponse ({ } : ResponseBuild) head with
    | .error message => throw (.userError message)
    | .ok build => pure build
  let build1 : ResponseBuild ← match feedFrameToResponse build0 firstData with
    | .error message => throw (.userError message)
    | .ok build => pure build
  let response ← readResponseToCompletion peer request.streamId build1
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, framesBefore := framesBefore,
         sourceLogBefore := sourceLogBefore, gateHeld := gateHeld, response := response,
         frames := frames, sourceLog := sourceLog }

def largeGatedClient (request : RequestSpec) (gate : SourceGate)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error GatedReleaseObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let head ← peer.nextFrame
  let firstData ← peer.nextFrame
  let released ← eio (gate.isReleased)
  let gateHeld := !released
  eio (gate.waitEntered)
  let framesBefore ← eio peer.log.get
  let sourceLogBefore ← eio log.get
  eio (SourceGate.release gate)
  let build0 : ResponseBuild ← match feedFrameToResponse ({ } : ResponseBuild) head with
    | .error message => throw (.userError message)
    | .ok build => pure build
  let build1 : ResponseBuild ← match feedFrameToResponse build0 firstData with
    | .error message => throw (.userError message)
    | .ok build => pure build
  let response ← readResponseToCompletion peer request.streamId build1
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, framesBefore := framesBefore,
         sourceLogBefore := sourceLogBefore, gateHeld := gateHeld, response := response,
         frames := frames, sourceLog := sourceLog }

def checkGatedParity (label : String) (expected actual : GatedReleaseObservations) :
    IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: gate-held observation matches"
    expected.gateHeld actual.gateHeld) && ok
  ok := (← checkEq s!"{label}: source log snapshot matches"
    expected.sourceLogBefore actual.sourceLogBefore) && ok
  ok := (← checkFramesEq s!"{label}: stream 1 frame snapshot matches"
    (streamFramesFor expected.framesBefore 1)
    (streamFramesFor actual.framesBefore 1)) && ok
  ok := (← checkEq s!"{label}: full source log matches"
    expected.sourceLog actual.sourceLog) && ok
  ok := (← checkFramesEq s!"{label}: full stream 1 response frames match"
    (responseFramesFor expected.frames 1) (responseFramesFor actual.frames 1)) && ok
  ok := (← checkEq s!"{label}: parsed response status matches"
    expected.response.status actual.response.status) && ok
  ok := (← checkEq s!"{label}: parsed regular fields match"
    expected.response.fields actual.response.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed bodies match"
    expected.response.body actual.response.body) && ok
  pure ok

def runGatedOversizeCase (label : String) (length : Option Nat) :
    IO (Option (GatedReleaseObservations × Frame × ByteArray)) := do
  try
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let big5000 := bytesOfSize 5000 31
    let pairs : Array (String × String) := #[("X-Check", "oversize")]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (scriptedSource length
        [.piece big5000, .wait gate, .end] none log))
    let head := expectedHeadFromResponse 1 response false
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/oversize" }
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => oversizeGatedClient request gate log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure none
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        if ok then pure (some (observed, head, big5000)) else pure none
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure none

def checkOversizeObservation (label : String) (observed : GatedReleaseObservations)
    (head : Frame) (big5000 : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkFramesEq
    s!"{label}: while the source gate is held, stream 1 frames are HEADERS and the non-final oversized DATA"
    #[head, dataFrame 1 big5000 false] (streamFramesFor observed.framesBefore 1)) && ok
  ok := (← checkEq
    s!"{label}: while the source gate is held, the source log is exactly the open, oversized pull, and gate wait"
    #["open", "piece:5000", "gate"] observed.sourceLogBefore) && ok
  ok := (← checkTrue
    s!"{label}: the source gate was still held when the snapshot was taken"
    observed.gateHeld) && ok
  ok := (← checkEq
    s!"{label}: after release the source log matches the exact pull sequence"
    #["open", "piece:5000", "gate", "end"] observed.sourceLog) && ok
  ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
  ok := (← checkEq s!"{label}: regular fields match the fixture headers"
    #[("x-check", "oversize")] observed.response.fields) && ok
  ok := (← checkEqBytes
    s!"{label}: parsed body equals the constructed oversized piece"
    big5000 observed.response.body) && ok
  ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
    #[head, dataFrame 1 big5000 false, dataFrame 1 ByteArray.empty true]
    (responseFramesFor observed.frames 1)) && ok
  pure ok

def runGatedLargeCase (label : String) (length : Option Nat) :
    IO (Option (GatedReleaseObservations × Frame × ByteArray × ByteArray × ByteArray)) := do
  try
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let body4097 := bytesOfSize 4097 23
    let p1 := body4097.extract 0 2048
    let p2 := body4097.extract 2048 2049
    let p3 := body4097.extract 2049 4097
    let pairs : Array (String × String) := #[("X-Check", "large-gated")]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (scriptedSource length
        [.piece p1, .piece p2, .wait gate, .piece p3, .end] none log))
    let head := expectedHeadFromResponse 1 response false
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/large-gated" }
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => largeGatedClient request gate log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure none
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        if ok then pure (some (observed, head, p1, p2, p3)) else pure none
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure none

def checkLargeObservation (label : String) (observed : GatedReleaseObservations)
    (head : Frame) (p1 p2 p3 : ByteArray) : IO Bool := do
  let mut ok := true
  ok := (← checkFramesEq
    s!"{label}: while the source gate is held after the first DATA, stream 1 frames are HEADERS and the first non-final DATA"
    #[head, dataFrame 1 p1 false] (streamFramesFor observed.framesBefore 1)) && ok
  ok := (← checkEq
    s!"{label}: while the source gate is held, the source log is exactly the open, two pieces, and gate wait"
    #["open", "piece:2048", "piece:1", "gate"] observed.sourceLogBefore) && ok
  ok := (← checkTrue
    s!"{label}: the source gate was still held when the snapshot was taken"
    observed.gateHeld) && ok
  ok := (← checkEq
    s!"{label}: after release the source log matches the exact pull sequence"
    #["open", "piece:2048", "piece:1", "gate", "piece:2048", "end"]
    observed.sourceLog) && ok
  ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
  ok := (← checkEq s!"{label}: regular fields match the fixture headers"
    #[("x-check", "large-gated")] observed.response.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed body equals the concatenated constructed pieces"
    (p1 ++ p2 ++ p3) observed.response.body) && ok
  ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
    #[head, dataFrame 1 p1 false, dataFrame 1 p2 false, dataFrame 1 p3 false,
      dataFrame 1 ByteArray.empty true]
    (responseFramesFor observed.frames 1)) && ok
  pure ok

def runBoundedBuffering : IO Bool := do
  let label := "H2FP7 bounded-buffering"
  try
    let mut ok := true

    -- 7a small declared length with an oversized single piece
    match ← runGatedOversizeCase s!"{label} 7a fast" (some 100) with
    | none => ok := false
    | some (fastObs, fastHead, big5000) => do
        ok := (← checkOversizeObservation s!"{label} 7a fast"
          fastObs fastHead big5000) && ok
        match ← runGatedOversizeCase s!"{label} 7a generic" none with
        | none => ok := false
        | some (genericObs, genericHead, genericBig) => do
            ok := (← checkOversizeObservation s!"{label} 7a generic"
              genericObs genericHead genericBig) && ok
            ok := (← checkEqBytes
              s!"{label} 7a: generic control constructs the same oversized piece"
              big5000 genericBig) && ok
            ok := (← checkFramesEq
              s!"{label} 7a: generic control HEADERS frame equals the fast run's"
              #[fastHead] #[genericHead]) && ok
            ok := (← checkGatedParity s!"{label} 7a fast/generic parity"
              fastObs genericObs) && ok

    -- 7b gated large source with early DATA
    match ← runGatedLargeCase s!"{label} 7b fast" (some 4097) with
    | none => ok := false
    | some (fastObs, fastHead, p1, p2, p3) => do
        ok := (← checkLargeObservation s!"{label} 7b fast"
          fastObs fastHead p1 p2 p3) && ok
        match ← runGatedLargeCase s!"{label} 7b generic" none with
        | none => ok := false
        | some (genericObs, genericHead, q1, q2, q3) => do
            ok := (← checkLargeObservation s!"{label} 7b generic"
              genericObs genericHead q1 q2 q3) && ok
            ok := (← checkFramesEq
              s!"{label} 7b: generic control HEADERS frame equals the fast run's"
              #[fastHead] #[genericHead]) && ok
            ok := (← checkEqBytes s!"{label} 7b: generic control first piece matches"
              p1 q1) && ok
            ok := (← checkEqBytes s!"{label} 7b: generic control second piece matches"
              p2 q2) && ok
            ok := (← checkEqBytes s!"{label} 7b: generic control third piece matches"
              p3 q3) && ok
            ok := (← checkGatedParity s!"{label} 7b fast/generic parity"
              fastObs genericObs) && ok

    -- 7c paired eligible fast control
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let head ← expectedHeadForPairs 1 200 pairs false
    let fastControl ← runParityPair s!"{label} 7c paired-fast-control" "/fast"
      pairs (some 200) [.piece body200] body200
      #["open", "piece:200"] #["open", "piece:200", "end"]
      #[head, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true] true
    ok := fastControl && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Attested eager source fixtures and helpers -/

def loggingFixedReader (bytes : ByteArray) (log : IO.Ref (Array String)) :
    IO Http.BodyReader := do
  let stage ← IO.mkRef (0 : Nat)
  pure { next := do
    let current ← stage.get
    if current == 0 && !bytes.isEmpty then do
      stage.set 1
      log.modify fun entries => entries.push s!"piece:{bytes.size}"
      pure (.piece bytes)
    else if current < 2 then do
      stage.set 2
      log.modify fun entries => entries.push "end"
      pure .end
    else pure .end }

def attestedLoggingSource (bytes : ByteArray) (log : IO.Ref (Array String)) :
    Http.BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        log.modify fun entries => entries.push "open"
        loggingFixedReader bytes log }

def attestedThrowingSource (bytes : ByteArray) (log : IO.Ref (Array String)) :
    Http.BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        log.modify fun entries => entries.push "open"
        throw (IO.userError "attested eager source openReader was invoked") }

def attestedMovedLengthSource (bytes : ByteArray) (log : IO.Ref (Array String)) :
    Http.BodySource :=
  { Http.BodySource.ofBytes bytes with
      length := some (bytes.size + 1)
      openReader := do
        log.modify fun entries => entries.push "open"
        loggingFixedReader bytes log }

def attestedUnknownLengthSource (bytes : ByteArray) (log : IO.Ref (Array String)) :
    Http.BodySource :=
  { Http.BodySource.ofBytes bytes with
      length := none
      openReader := do
        log.modify fun entries => entries.push "open"
        loggingFixedReader bytes log }

def attestedGatedSource (bytes : ByteArray) (gate : SourceGate)
    (gateEntered : IO.Ref Bool) (log : IO.Ref (Array String)) : Http.BodySource :=
  { Http.BodySource.ofBytes bytes with
      openReader := do
        log.modify fun entries => entries.push "open"
        log.modify fun entries => entries.push "gate"
        gateEntered.set true
        gate.wait
        (Http.BodySource.ofBytes bytes).openReader }

def startGateReleaseTimer (gate : SourceGate) : IO (Task (Except IO.Error Unit)) :=
  IO.asTask do
    IO.sleep 500
    gate.release

partial def readTolerant (peer : PeerClient) (streamId : UInt32)
    (build : ResponseBuild) :
    LeanIn.Task.EAsync IO.Error (ResponseBuild × Option String) := do
  if build.complete then pure (build, none)
  else
    match ← PeerClient.nextFrame? peer with
    | none => pure (build, none)
    | some frame =>
        if frame.streamId == streamId then
          match feedFrameToResponse build frame with
          | .error message => pure (build, some message)
          | .ok next => readTolerant peer streamId next
        else readTolerant peer streamId build

structure TolerantObservations where
  firstFrame : Frame
  secondFrame : Frame
  frames : Array Frame
  response? : Option WireResponse
  parseError? : Option String

def tolerantClient (request : RequestSpec) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TolerantObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let (build, parseError?) ← readTolerant peer request.streamId ({ } : ResponseBuild)
  let frames ← eio peer.log.get
  let response? : Option WireResponse :=
    if build.complete then
      some { status := build.status, fields := build.fields, body := build.body,
             trailers := build.trailers }
    else none
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, frames := frames,
         response? := response?, parseError? := parseError? }

structure InlineExchangeRun where
  clientError? : Option String
  routeOutcome? : Option (Except IO.Error Unit)
  announced? : Option Std.Net.SocketAddress
  observed? : Option Exchange
  log : Array String

structure InlineTolerantRun where
  clientError? : Option String
  routeOutcome? : Option (Except IO.Error Unit)
  announced? : Option Std.Net.SocketAddress
  observed? : Option TolerantObservations
  log : Array String

def executeInline (request : RequestSpec) (options : H2InlineOptions)
    (makeResponse : IO.Ref (Array String) → IO Http.Server.Response) :
    IO InlineExchangeRun := do
  let log ← IO.mkRef (#[] : Array String)
  let response ← makeResponse log
  let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
    options (fun port => exchangeClient request log port)
  let logSnapshot ← log.get
  match run.clientResult with
  | .error error =>
      pure { clientError? := some (describeErrorText error),
             routeOutcome? := run.routeOutcome?, announced? := run.announced?,
             observed? := none, log := logSnapshot }
  | .ok observed =>
      pure { clientError? := none, routeOutcome? := run.routeOutcome?,
             announced? := run.announced?, observed? := some observed, log := logSnapshot }

def executeInlineTolerant (request : RequestSpec) (options : H2InlineOptions)
    (makeResponse : IO.Ref (Array String) → IO Http.Server.Response) :
    IO InlineTolerantRun := do
  let log ← IO.mkRef (#[] : Array String)
  let response ← makeResponse log
  let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
    options (fun port => tolerantClient request port)
  let logSnapshot ← log.get
  match run.clientResult with
  | .error error =>
      pure { clientError? := some (describeErrorText error),
             routeOutcome? := run.routeOutcome?, announced? := run.announced?,
             observed? := none, log := logSnapshot }
  | .ok observed =>
      pure { clientError? := none, routeOutcome? := run.routeOutcome?,
             announced? := run.announced?, observed? := some observed, log := logSnapshot }

def checkInlineRunStandard (label : String) (options : H2InlineOptions)
    (run : InlineExchangeRun) : IO Bool := do
  match run.clientError? with
  | some message => do
      reportFailure s!"{label}: the inline route and client complete" message
      pure false
  | none => do
      match run.observed? with
      | none => do
          reportFailure s!"{label}: the inline route and client complete" "no exchange observed"
          pure false
      | some observed => do
          let mut ok := true
          ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkInlineHandshake label options
            observed.firstFrame observed.secondFrame) && ok
          pure ok

def checkInlineTolerantStandard (label : String) (options : H2InlineOptions)
    (run : InlineTolerantRun) : IO Bool := do
  match run.clientError? with
  | some message => do
      reportFailure s!"{label}: the inline route and client complete" message
      pure false
  | none => do
      match run.observed? with
      | none => do
          reportFailure s!"{label}: the inline route and client complete" "no observation"
          pure false
      | some observed => do
          let mut ok := true
          ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkInlineHandshake label options
            observed.firstFrame observed.secondFrame) && ok
          pure ok

def checkTolerantAttested (label : String) (pairs : Array (String × String))
    (body : ByteArray) (expectedFrames : Array Frame)
    (observed : TolerantObservations) : IO Bool := do
  let mut ok := true
  match observed.parseError? with
  | some message => do
      reportFailure s!"{label}: response frames parse without error" message
      ok := false
  | none => pure ()
  match observed.response? with
  | none => do
      reportFailure s!"{label}: the connection delivers a complete response"
        s!"observed frames: {describeFrames observed.frames}"
      ok := false
  | some response => do
      ok := (← checkStatus s!"{label}: status 200" 200 response) && ok
      ok := (← checkEq s!"{label}: regular fields match the fixture headers in order"
        (expectedFields pairs) response.fields) && ok
      ok := (← checkEqBytes s!"{label}: parsed body equals the fixture body"
        body response.body) && ok
      ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
        expectedFrames (responseFramesFor observed.frames 1)) && ok
  pure ok

def runAttestedLoggingParity (label : String) (request : RequestSpec)
    (options : H2InlineOptions) (pairs : Array (String × String))
    (bytes : ByteArray) : IO Bool := do
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    if bytes.isEmpty then
      #[expectedHead, dataFrame 1 ByteArray.empty true]
    else
      #[expectedHead, dataFrame 1 bytes false, dataFrame 1 ByteArray.empty true]
  let genericLogExpected : Array String :=
    if bytes.isEmpty then #["open", "end"]
    else if options.inlineResponsePrefetch then #["open", s!"piece:{bytes.size}"]
    else #["open", s!"piece:{bytes.size}", "end"]
  let script : List BodyStep :=
    if bytes.isEmpty then [.end] else [.piece bytes]
  let attestedRun ← executeInline request options
    (fun log => responseWithHeaders 200 pairs (some (attestedLoggingSource bytes log)))
  let mut ok := (← checkInlineRunStandard s!"{label} attested" options attestedRun)
  match attestedRun.observed? with
  | none => pure false
  | some observed => do
      ok := (← checkExchange s!"{label} attested-logging" pairs bytes expectedFrames
        (#[] : Array String) false observed) && ok
      ok := (← checkEq s!"{label} attested-logging: the source is opened zero times"
        0 (countEntries attestedRun.log "open")) && ok
      let genericRun ← executeInline request options
        (fun log => responseWithHeaders 200 pairs
          (some (scriptedSource (some bytes.size) script none log)))
      ok := (← checkInlineRunStandard s!"{label} generic" options genericRun) && ok
      match genericRun.observed? with
      | none => pure false
      | some genericObserved => do
          ok := (← checkExchange s!"{label} generic" pairs bytes expectedFrames
            genericLogExpected false genericObserved) && ok
          ok := (← checkEq s!"{label} generic: the source is opened exactly once"
            1 (countEntries genericRun.log "open")) && ok
          ok := (← checkFramesEq
            s!"{label}: attested and generic response frames are identical"
            (responseFramesFor genericObserved.frames 1)
            (responseFramesFor observed.frames 1)) && ok
          ok := (← checkEq s!"{label}: attested and generic parsed statuses are equal"
            genericObserved.response.status observed.response.status) && ok
          ok := (← checkEq s!"{label}: attested and generic parsed regular fields are equal"
            genericObserved.response.fields observed.response.fields) && ok
          ok := (← checkEqBytes s!"{label}: attested and generic parsed bodies are equal"
            genericObserved.response.body observed.response.body) && ok
          pure ok

def runAttestedThrowingCase (label : String) (request : RequestSpec)
    (options : H2InlineOptions) (pairs : Array (String × String))
    (bytes : ByteArray) : IO Bool := do
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    if bytes.isEmpty then
      #[expectedHead, dataFrame 1 ByteArray.empty true]
    else
      #[expectedHead, dataFrame 1 bytes false, dataFrame 1 ByteArray.empty true]
  let run ← executeInlineTolerant request options
    (fun log => responseWithHeaders 200 pairs (some (attestedThrowingSource bytes log)))
  let mut ok := (← checkInlineTolerantStandard label options run)
  match run.observed? with
  | none => pure false
  | some observed => do
      ok := (← checkTolerantAttested s!"{label} throwing" pairs bytes expectedFrames
        observed) && ok
      ok := (← checkEq s!"{label} throwing: the source is opened zero times"
        0 (countEntries run.log "open")) && ok
      pure ok

/-! ## H2FP8 — attested-inline-wire-parity -/

def runAttestedInlineWireParity : IO Bool := do
  let label := "H2FP8 attested-inline-wire-parity"
  try
    let body200 := bytesOfSize 200 11
    let body4096 := bytesOfSize 4096 13
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairs4096 : Array (String × String) := #[("Content-Length", "4096")]
    let pairs0 : Array (String × String) := #[("Content-Length", "0")]
    let optionCases : Array (String × H2InlineOptions) :=
      #[("default", ({} : H2InlineOptions)),
        ("opt-in", ({ inlineResponsePrefetch := true } : H2InlineOptions))]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/attested-wire" }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let rowPrefix := s!"{label} {optionLabel}"
      ok := (← runAttestedLoggingParity s!"{rowPrefix} 200" request options pairs200 body200) && ok
      ok := (← runAttestedLoggingParity s!"{rowPrefix} 4096" request options pairs4096 body4096) && ok
      ok := (← runAttestedLoggingParity s!"{rowPrefix} 0" request options pairs0 ByteArray.empty) && ok
      ok := (← runAttestedThrowingCase s!"{rowPrefix} 200" request options pairs200 body200) && ok
      ok := (← runAttestedThrowingCase s!"{rowPrefix} 0" request options pairs0 ByteArray.empty) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP9 — attested-inline-entry-points -/

inductive EntryKind where
  | carrierGroupInline
  | carrierGroupStreamingInline
  | singlePinned

def withGroupInlineRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (InlineRouteRun α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let announcedRef ← IO.mkRef (none : Option Std.Net.SocketAddress)
  let routeOutcomeRef ← IO.mkRef (none : Option (Except IO.Error Unit))
  let server : _root_.Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ←
        try
          serveH2CarrierGroupPinnedStreaming executor () 1 (LeanIn.Runtime.loopback 0) handler
            onFailure options
            (count? := some connections)
            (announce := fun address _ => do
              announcedRef.set (some address)
              Announce.publish announce address)
        catch error =>
          routeOutcomeRef.set (some (.error error))
          throw error
      routeOutcomeRef.set (some outcome)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error => do
      try executor.stop catch _error => pure ()
      let _ ← IO.wait server
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      let routeOutcome? ← routeOutcomeRef.get
      pure { clientResult := .error error, announced? := announced?,
             routeOutcome? := routeOutcome? }
  | .ok address => do
      let port :=
        match address with
        | .v4 bound => bound.port.toNat
        | .v6 bound => bound.port.toNat
      let clientExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
        let result : Except IO.Error α ← try
            LeanIn.Runtime.runOn loop clientExecutor (client port)
          catch error => pure (.error error)
        clientExecutor.stop
        pure result
      match outcome with
      | .error _ => try executor.stop catch _error => pure ()
      | .ok _ => pure ()
      let _ ← IO.wait server
      let routeOutcome? ← match ← routeOutcomeRef.get with
        | some recorded => pure (some recorded)
        | none => pure (some (.error
            (.userError "the H2 group inline route task ended without publishing an outcome")))
      LeanIn.Runtime.Io.stop
      let announced? ← announcedRef.get
      pure { clientResult := outcome, announced? := announced?,
             routeOutcome? := routeOutcome? }

structure EntryExchangeRun where
  clientError? : Option String
  routeOk : Bool
  routeDetail? : Option String
  announced? : Option Std.Net.SocketAddress
  observed? : Option Exchange
  log : Array String

structure EntryTolerantRun where
  clientError? : Option String
  routeOk : Bool
  routeDetail? : Option String
  announced? : Option Std.Net.SocketAddress
  observed? : Option TolerantObservations
  log : Array String

def routeOutcomeFields (outcome? : Option (Except IO.Error Unit)) : Bool × Option String :=
  match outcome? with
  | some (.ok ()) => (true, none)
  | some (.error error) => (false, some s!"observed .error ({describeErrorText error})")
  | none => (false, some "no route outcome was recorded")

def pinnedOutcomeFields
    (outcome? : Option (Except LeanIn.Runtime.PinnedServeFailure Unit)) : Bool × Option String :=
  match outcome? with
  | some (.ok ()) => (true, none)
  | some (.error failure) =>
      (false, some s!"observed .error ({describePinnedFailure failure})")
  | none => (false, some "no route outcome was recorded")

def executeEntryLogging (kind : EntryKind) (request : RequestSpec)
    (options : H2InlineOptions)
    (makeResponse : IO.Ref (Array String) → IO Http.Server.Response) :
    IO EntryExchangeRun := do
  let log ← IO.mkRef (#[] : Array String)
  let response ← makeResponse log
  match kind with
  | .carrierGroupInline => do
      let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
        options (fun port => exchangeClient request log port)
      let logSnapshot ← log.get
      match run.clientResult with
      | .error error =>
          pure { clientError? := some (describeErrorText error), routeOk := false,
                 routeDetail? := none, announced? := run.announced?,
                 observed? := none, log := logSnapshot }
      | .ok observed =>
          let (routeOk, routeDetail?) := routeOutcomeFields run.routeOutcome?
          pure { clientError? := none, routeOk := routeOk, routeDetail? := routeDetail?,
                 announced? := run.announced?, observed? := some observed,
                 log := logSnapshot }
  | .carrierGroupStreamingInline => do
      let groupOptions : H2Options :=
        { serverSettings := options.serverSettings, dispatch := .inline,
          readControls := options.readControls,
          inlineResponsePrefetch := options.inlineResponsePrefetch }
      let run ← withGroupInlineRoute 1 (responseHandler response) (fun _ => pure ())
        groupOptions (fun port => exchangeClient request log port)
      let logSnapshot ← log.get
      match run.clientResult with
      | .error error =>
          pure { clientError? := some (describeErrorText error), routeOk := false,
                 routeDetail? := none, announced? := run.announced?,
                 observed? := none, log := logSnapshot }
      | .ok observed =>
          let (routeOk, routeDetail?) := routeOutcomeFields run.routeOutcome?
          pure { clientError? := none, routeOk := routeOk, routeDetail? := routeDetail?,
                 announced? := run.announced?, observed? := some observed,
                 log := logSnapshot }
  | .singlePinned => do
      let failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let run ← withSharedRoute 1 (responseHandler response) failures options
        (fun port => exchangeClient request log port)
      let logSnapshot ← log.get
      match run.clientResult with
      | .error error =>
          pure { clientError? := some (describeErrorText error), routeOk := false,
                 routeDetail? := none, announced? := run.announced?,
                 observed? := none, log := logSnapshot }
      | .ok observed =>
          let (routeOk, routeDetail?) := pinnedOutcomeFields run.routeOutcome?
          pure { clientError? := none, routeOk := routeOk, routeDetail? := routeDetail?,
                 announced? := run.announced?, observed? := some observed,
                 log := logSnapshot }

def executeEntryTolerant (kind : EntryKind) (request : RequestSpec)
    (options : H2InlineOptions)
    (makeResponse : IO.Ref (Array String) → IO Http.Server.Response) :
    IO EntryTolerantRun := do
  let log ← IO.mkRef (#[] : Array String)
  let response ← makeResponse log
  match kind with
  | .carrierGroupInline => do
      let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
        options (fun port => tolerantClient request port)
      let logSnapshot ← log.get
      match run.clientResult with
      | .error error =>
          pure { clientError? := some (describeErrorText error), routeOk := false,
                 routeDetail? := none, announced? := run.announced?,
                 observed? := none, log := logSnapshot }
      | .ok observed =>
          let (routeOk, routeDetail?) := routeOutcomeFields run.routeOutcome?
          pure { clientError? := none, routeOk := routeOk, routeDetail? := routeDetail?,
                 announced? := run.announced?, observed? := some observed,
                 log := logSnapshot }
  | .carrierGroupStreamingInline => do
      let groupOptions : H2Options :=
        { serverSettings := options.serverSettings, dispatch := .inline,
          readControls := options.readControls,
          inlineResponsePrefetch := options.inlineResponsePrefetch }
      let run ← withGroupInlineRoute 1 (responseHandler response) (fun _ => pure ())
        groupOptions (fun port => tolerantClient request port)
      let logSnapshot ← log.get
      match run.clientResult with
      | .error error =>
          pure { clientError? := some (describeErrorText error), routeOk := false,
                 routeDetail? := none, announced? := run.announced?,
                 observed? := none, log := logSnapshot }
      | .ok observed =>
          let (routeOk, routeDetail?) := routeOutcomeFields run.routeOutcome?
          pure { clientError? := none, routeOk := routeOk, routeDetail? := routeDetail?,
                 announced? := run.announced?, observed? := some observed,
                 log := logSnapshot }
  | .singlePinned => do
      let failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let run ← withSharedRoute 1 (responseHandler response) failures options
        (fun port => tolerantClient request port)
      let logSnapshot ← log.get
      match run.clientResult with
      | .error error =>
          pure { clientError? := some (describeErrorText error), routeOk := false,
                 routeDetail? := none, announced? := run.announced?,
                 observed? := none, log := logSnapshot }
      | .ok observed =>
          let (routeOk, routeDetail?) := pinnedOutcomeFields run.routeOutcome?
          pure { clientError? := none, routeOk := routeOk, routeDetail? := routeDetail?,
                 announced? := run.announced?, observed? := some observed,
                 log := logSnapshot }

def checkRouteBool (label : String) (routeOk : Bool) (detail? : Option String) : IO Bool :=
  if routeOk then do
    reportPass label
    pure true
  else do
    reportFailure label (detail?.getD "route did not return .ok ()")
    pure false

def checkEntryLoggingArm (label : String) (options : H2InlineOptions)
    (pairs : Array (String × String)) (body : ByteArray) (expectedFrames : Array Frame)
    (run : EntryExchangeRun) : IO (Bool × Option Exchange) := do
  match run.clientError? with
  | some message => do
      reportFailure s!"{label}: the route and client complete" message
      pure (false, none)
  | none => do
      let mut ok := true
      ok := (← checkRouteBool s!"{label}: the route returns .ok ()" run.routeOk
        run.routeDetail?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      match run.observed? with
      | none => do
          reportFailure s!"{label}: an exchange was observed" "none"
          pure (false, none)
      | some observed => do
          ok := (← checkInlineHandshake label options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkExchange label pairs body expectedFrames
            (#[] : Array String) false observed) && ok
          ok := (← checkEq s!"{label}: the attested source is opened zero times"
            0 (countEntries run.log "open")) && ok
          pure (ok, some observed)

def checkEntryTolerantArm (label : String) (options : H2InlineOptions)
    (pairs : Array (String × String)) (body : ByteArray) (expectedFrames : Array Frame)
    (run : EntryTolerantRun) : IO (Bool × Option TolerantObservations) := do
  match run.clientError? with
  | some message => do
      reportFailure s!"{label}: the route and client complete" message
      pure (false, none)
  | none => do
      let mut ok := true
      ok := (← checkRouteBool s!"{label}: the route returns .ok ()" run.routeOk
        run.routeDetail?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      match run.observed? with
      | none => do
          reportFailure s!"{label}: the client observed the response frames" "none"
          pure (false, none)
      | some observed => do
          ok := (← checkInlineHandshake label options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkTolerantAttested label pairs body expectedFrames observed) && ok
          ok := (← checkEq s!"{label}: the attested source is opened zero times"
            0 (countEntries run.log "open")) && ok
          pure (ok, some observed)

def runAttestedInlineEntryPoints : IO Bool := do
  let label := "H2FP9 attested-inline-entry-points"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let head ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[head, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/entry-attested" }
    let optIn : H2InlineOptions := { inlineResponsePrefetch := true }
    let referenceRun ← executeEntryLogging .carrierGroupInline request optIn
      (fun log => responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log)))
    let (referenceArmOk, referenceOpt?) ← checkEntryLoggingArm
      s!"{label} reference serveH2CarrierGroupPinnedStreamingInline opt-in" optIn
      pairs body200 expectedFrames referenceRun
    let mut ok := referenceArmOk
    let kinds : Array (EntryKind × String) :=
      #[(.carrierGroupInline, "serveH2CarrierGroupPinnedStreamingInline"),
        (.carrierGroupStreamingInline, "serveH2CarrierGroupPinnedStreaming-inline"),
        (.singlePinned, "serveH2SinglePinnedStreaming")]
    let optionCases : Array (String × H2InlineOptions) :=
      #[("default", ({} : H2InlineOptions)), ("opt-in", optIn)]
    match referenceOpt? with
    | none => pure false
    | some reference => do
        for kindCase in kinds do
          let kind := kindCase.1
          let kindLabel := kindCase.2
          for optionCase in optionCases do
            let optionLabel := optionCase.1
            let options := optionCase.2
            let armLabel := s!"{label} {kindLabel} {optionLabel}"
            let armRun ← executeEntryLogging kind request options
              (fun log => responseWithHeaders 200 pairs
                (some (attestedLoggingSource body200 log)))
            let (armOk, armOpt?) ← checkEntryLoggingArm armLabel options
              pairs body200 expectedFrames armRun
            ok := armOk && ok
            match armOpt? with
            | none => pure ()
            | some observed => do
                ok := (← checkExchangeEqual s!"{armLabel} attested" reference
                  observed) && ok
            let genericRun ← executeEntryLogging kind request options
              (fun log => responseWithHeaders 200 pairs
                (some (scriptedSource (some 200) [.piece body200] none log)))
            match genericRun.clientError? with
            | some message => do
                reportFailure s!"{armLabel} generic: the route and client complete" message
                ok := false
            | none => do
                ok := (← checkRouteBool s!"{armLabel} generic: the route returns .ok ()"
                  genericRun.routeOk genericRun.routeDetail?) && ok
                match genericRun.observed? with
                | none => do
                    reportFailure s!"{armLabel} generic: an exchange was observed" "none"
                    ok := false
                | some genericObserved => do
                    ok := (← checkEq s!"{armLabel} generic: the source is opened exactly once"
                      1 (countEntries genericRun.log "open")) && ok
                    ok := (← checkExchangeEqual s!"{armLabel} generic" reference
                      genericObserved) && ok
            let throwRun ← executeEntryTolerant kind request options
              (fun log => responseWithHeaders 200 pairs
                (some (attestedThrowingSource body200 log)))
            let (throwOk, _throwOpt?) ← checkEntryTolerantArm
              s!"{armLabel} throwing" options pairs body200
              (responseFramesFor reference.frames 1) throwRun
            ok := throwOk && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP10 — attested-inline-fallback-gates -/

def runFallbackAttestedPair (label : String) (options : H2InlineOptions)
    (pairs : Array (String × String))
    (makeFixture : IO.Ref (Array String) → Http.BodySource)
    (controlLength : Option Nat) (body : ByteArray)
    (expectedLog : Array String) (expectedFrames : Array Frame) : IO Bool := do
  let request : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/fallback" }
  let fixtureRun ← executeInline request options
    (fun log => responseWithHeaders 200 pairs (some (makeFixture log)))
  let mut ok := (← checkInlineRunStandard label options fixtureRun)
  match fixtureRun.observed? with
  | none => pure false
  | some observed => do
      ok := (← checkExchange s!"{label} fixture" pairs body expectedFrames
        expectedLog false observed) && ok
      ok := (← checkEq s!"{label} fixture: the source is opened exactly once"
        1 (countEntries fixtureRun.log "open")) && ok
      let controlRun ← executeInline request options
        (fun log => responseWithHeaders 200 pairs
          (some (scriptedSource controlLength [.piece body, .end] none log)))
      ok := (← checkInlineRunStandard s!"{label} generic" options controlRun) && ok
      match controlRun.observed? with
      | none => pure false
      | some controlObserved => do
          ok := (← checkExchange s!"{label} generic" pairs body expectedFrames
            expectedLog false controlObserved) && ok
          ok := (← checkEq s!"{label} generic: the source is opened exactly once"
            1 (countEntries controlRun.log "open")) && ok
          ok := (← checkEq s!"{label}: fixture and generic source logs are identical"
            controlRun.log fixtureRun.log) && ok
          ok := (← checkFramesEq s!"{label}: fixture and generic response frames are identical"
            (responseFramesFor controlObserved.frames 1)
            (responseFramesFor observed.frames 1)) && ok
          ok := (← checkEq s!"{label}: fixture and generic parsed statuses are equal"
            controlObserved.response.status observed.response.status) && ok
          ok := (← checkEq s!"{label}: fixture and generic parsed regular fields are equal"
            controlObserved.response.fields observed.response.fields) && ok
          ok := (← checkEqBytes s!"{label}: fixture and generic parsed bodies are equal"
            controlObserved.response.body observed.response.body) && ok
          pure ok

def runAttestedFallbackGates : IO Bool := do
  let label := "H2FP10 attested-inline-fallback-gates"
  try
    let body200 := bytesOfSize 200 11
    let body4097 := bytesOfSize 4097 17
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairs4097 : Array (String × String) := #[("Content-Length", "4097")]
    let pairsT1 : Array (String × String) :=
      #[("Content-Length", "200"), ("Trailer", "x-check-digest")]
    let pairsT2 : Array (String × String) :=
      #[("Content-Length", "200"), ("tRaIlEr", "x-check-second")]
    let head200 ← expectedHeadForPairs 1 200 pairs200 false
    let head4097 ← expectedHeadForPairs 1 200 pairs4097 false
    let headT1 ← expectedHeadForPairs 1 200 pairsT1 false
    let headT2 ← expectedHeadForPairs 1 200 pairsT2 false
    let optionCases : Array (String × H2InlineOptions) :=
      #[("default", ({} : H2InlineOptions)),
        ("opt-in", ({ inlineResponsePrefetch := true } : H2InlineOptions))]
    let pairedRequest : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/paired-attested" }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let rowPrefix := s!"{label} {optionLabel}"
      ok := (← runFallbackAttestedPair s!"{rowPrefix} moved-length"
        options pairs200 (fun log => attestedMovedLengthSource body200 log)
        (some 201) body200 #["open", "piece:200", "end"]
        #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runFallbackAttestedPair s!"{rowPrefix} over-limit-4097"
        options pairs4097 (fun log => attestedLoggingSource body4097 log)
        (some 4097) body4097 #["open", "piece:4097", "end"]
        #[head4097, dataFrame 1 body4097 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runFallbackAttestedPair s!"{rowPrefix} trailer-Trailer"
        options pairsT1 (fun log => attestedLoggingSource body200 log)
        (some 200) body200 #["open", "piece:200", "end"]
        #[headT1, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runFallbackAttestedPair s!"{rowPrefix} trailer-tRaIlEr"
        options pairsT2 (fun log => attestedLoggingSource body200 log)
        (some 200) body200 #["open", "piece:200", "end"]
        #[headT2, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runFallbackAttestedPair s!"{rowPrefix} unknown-length"
        options pairs200 (fun log => attestedUnknownLengthSource body200 log)
        none body200 #["open", "piece:200", "end"]
        #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runAttestedLoggingParity s!"{rowPrefix} paired-attested-control"
        pairedRequest options pairs200 body200) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP11 — attested-inline-flow-control -/

structure FlowSnapshotObservations where
  firstFrame : Frame
  secondFrame : Frame
  beforeFrames : Array Frame
  sourceLogBefore : Array String
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def zeroWindowClientWithSnapshot (bodyLog : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error FlowSnapshotObservations := do
  let peer ← PeerClient.connect port
  let settings : Array Http.H2.Codec.Settings.Setting :=
    #[{ id := .enablePush, value := 0 }, { id := .initialWindowSize, value := 0 }]
  let (firstFrame, secondFrame) ← performHandshake peer settings
  let bodyRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/body" }
  let emptyRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/empty" }
  peer.sendFrames #[bodyRequest.frame true]
  let headFrame ← peer.nextFrame
  peer.sendFrames #[emptyRequest.frame true]
  let _emptyResponse ← readResponse peer 3
  let beforeFrames ← eio peer.log.get
  let sourceLogBefore ← eio bodyLog.get
  peer.sendFrames #[windowUpdateFrame 1 200]
  let response ← readResponseWithFirst peer 1 headFrame
  let frames ← eio peer.log.get
  let sourceLog ← eio bodyLog.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, beforeFrames := beforeFrames,
         sourceLogBefore := sourceLogBefore, response := response, frames := frames,
         sourceLog := sourceLog }

def runAttestedInlineFlowControl : IO Bool := do
  let label := "H2FP11 attested-inline-flow-control"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let head ← expectedHeadForPairs 1 200 pairs false
    let emptyHead ← expectedHeadForPairs 3 200 (#[] : Array (String × String)) true
    let zeroWindowExpectedFrames : Array Frame := #[head, dataFrame 1 body200 true]
    let expectedFrames : Array Frame :=
      #[head, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let optionCases : Array (String × H2InlineOptions) :=
      #[("default", ({} : H2InlineOptions)),
        ("opt-in", ({ inlineResponsePrefetch := true } : H2InlineOptions))]
    let emptyResponse : Http.Server.Response :=
      { status := { code := 200 }, headers := #[], body := none }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let armLabel := s!"{label} {optionLabel}"
      let expectedGenericLog : Array String :=
        if options.inlineResponsePrefetch then #["open", "piece:200"]
        else #["open", "piece:200", "end"]

      -- attested zero-window arm
      let attestLog ← IO.mkRef (#[] : Array String)
      let attestBodyResponse ← responseWithHeaders 200 pairs
        (some (attestedLoggingSource body200 attestLog))
      let attestHandler : H2StreamingHandler Unit := fun _ request =>
        if request.head.path == "/body" then pure attestBodyResponse
        else if request.head.path == "/empty" then pure emptyResponse
        else throw (IO.userError s!"unexpected path {request.head.path}")
      let zeroRun ← withInlineRoute 1 attestHandler (fun _ => pure ()) options
        (fun port => zeroWindowClientWithSnapshot attestLog port)
      let mut zeroOk := true
      match zeroRun.clientResult with
      | .error error => do
          reportFailure s!"{armLabel} attested zero-window: the route and client complete"
            (describeErrorText error)
          zeroOk := false
      | .ok observed => do
          zeroOk := (← checkRouteOutcomeOk
            s!"{armLabel} attested zero-window: the route returns .ok ()"
            zeroRun.routeOutcome?) && zeroOk
          zeroOk := (← checkAnnouncedLoopback
            s!"{armLabel} attested zero-window: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            zeroRun.announced?) && zeroOk
          zeroOk := (← checkInlineHandshake s!"{armLabel} attested zero-window" options
            observed.firstFrame observed.secondFrame) && zeroOk
          zeroOk := (← checkFramesEq
            s!"{armLabel} attested zero-window: before WINDOW_UPDATE stream 1 has only the response HEADERS frame"
            #[head] (streamFramesFor observed.beforeFrames 1)) && zeroOk
          zeroOk := (← checkEq
            s!"{armLabel} attested zero-window: before WINDOW_UPDATE the attested source log is empty"
            (#[] : Array String) observed.sourceLogBefore) && zeroOk
          zeroOk := (← checkFramesEq
            s!"{armLabel} attested zero-window: the bodyless sibling stream 3 completes while stream 1 DATA is credit-blocked"
            #[emptyHead] (streamFramesFor observed.beforeFrames 3)) && zeroOk
          zeroOk := (← checkStatus
            s!"{armLabel} attested zero-window after WINDOW_UPDATE: status 200"
            200 observed.response) && zeroOk
          zeroOk := (← checkEq
            s!"{armLabel} attested zero-window after WINDOW_UPDATE: regular fields match the fixture headers"
            (expectedFields pairs) observed.response.fields) && zeroOk
          zeroOk := (← checkEqBytes
            s!"{armLabel} attested zero-window after WINDOW_UPDATE: parsed body equals the constructed fixture body"
            body200 observed.response.body) && zeroOk
          zeroOk := (← checkFramesEq
            s!"{armLabel} attested zero-window after WINDOW_UPDATE: stream 1 response frames equal the expected sequence"
            zeroWindowExpectedFrames (streamFramesFor observed.frames 1)) && zeroOk
          zeroOk := (← checkEq
            s!"{armLabel} attested zero-window: the source is opened zero times"
            0 (countEntries observed.sourceLog "open")) && zeroOk
          zeroOk := (← checkEq
            s!"{armLabel} attested zero-window: the attested source log remains empty"
            (#[] : Array String) observed.sourceLog) && zeroOk

      -- attested normal-window control arm
      let normalLog ← IO.mkRef (#[] : Array String)
      let normalResponse ← responseWithHeaders 200 pairs
        (some (attestedLoggingSource body200 normalLog))
      let normalRun ← withInlineRoute 1 (responseHandler normalResponse) (fun _ => pure ())
        options (fun port => normalWindowClient normalLog port)
      let mut normalOk := true
      match normalRun.clientResult with
      | .error error => do
          reportFailure s!"{armLabel} attested normal-window: the route and client complete"
            (describeErrorText error)
          normalOk := false
      | .ok normalObserved => do
          normalOk := (← checkRouteOutcomeOk
            s!"{armLabel} attested normal-window: the route returns .ok ()"
            normalRun.routeOutcome?) && normalOk
          normalOk := (← checkAnnouncedLoopback
            s!"{armLabel} attested normal-window: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            normalRun.announced?) && normalOk
          normalOk := (← checkInlineHandshake s!"{armLabel} attested normal-window" options
            normalObserved.firstFrame normalObserved.secondFrame) && normalOk
          normalOk := (← checkStatus s!"{armLabel} attested normal-window: status 200"
            200 normalObserved.response) && normalOk
          normalOk := (← checkEq
            s!"{armLabel} attested normal-window: regular fields match the fixture headers"
            (expectedFields pairs) normalObserved.response.fields) && normalOk
          normalOk := (← checkEqBytes
            s!"{armLabel} attested normal-window: parsed body equals the constructed fixture body"
            body200 normalObserved.response.body) && normalOk
          normalOk := (← checkFramesEq
            s!"{armLabel} attested normal-window: stream 1 response frames equal the expected sequence"
            expectedFrames (streamFramesFor normalObserved.frames 1)) && normalOk
          normalOk := (← checkEq
            s!"{armLabel} attested normal-window: the source is opened zero times"
            0 (countEntries normalObserved.sourceLog "open")) && normalOk
          normalOk := (← checkEq
            s!"{armLabel} attested normal-window: the attested source log is empty"
            (#[] : Array String) normalObserved.sourceLog) && normalOk
          match zeroRun.clientResult with
          | .error _ => pure ()
          | .ok zeroObserved => do
              normalOk := (← checkEq
                s!"{armLabel} zero and normal windows: parsed statuses are equal"
                normalObserved.response.status zeroObserved.response.status) && normalOk
              normalOk := (← checkEq
                s!"{armLabel} zero and normal windows: parsed regular fields are equal"
                normalObserved.response.fields zeroObserved.response.fields) && normalOk
              normalOk := (← checkEqBytes
                s!"{armLabel} zero and normal windows: parsed bodies are equal"
                normalObserved.response.body zeroObserved.response.body) && normalOk
              normalOk := (← checkFramesEq
                s!"{armLabel} zero and normal windows: stream 1 HEADERS frames are equal"
                (responseHeaderFramesFor normalObserved.frames 1)
                (responseHeaderFramesFor zeroObserved.frames 1)) && normalOk
              normalOk := (← checkEqBytes
                s!"{armLabel} zero and normal windows: stream 1 DATA payload bytes are equal"
                (responseDataBytes normalObserved.frames 1)
                (responseDataBytes zeroObserved.frames 1)) && normalOk

      -- generic zero-window control arm
      let genericLog ← IO.mkRef (#[] : Array String)
      let genericBodyResponse ← responseWithHeaders 200 pairs
        (some (scriptedSource (some 200) [.piece body200] none genericLog))
      let genericHandler : H2StreamingHandler Unit := fun _ request =>
        if request.head.path == "/body" then pure genericBodyResponse
        else if request.head.path == "/empty" then pure emptyResponse
        else throw (IO.userError s!"unexpected path {request.head.path}")
      let genericRun ← withInlineRoute 1 genericHandler (fun _ => pure ()) options
        (fun port => zeroWindowClientWithSnapshot genericLog port)
      let mut genericOk := true
      match genericRun.clientResult with
      | .error error => do
          reportFailure s!"{armLabel} generic zero-window: the route and client complete"
            (describeErrorText error)
          genericOk := false
      | .ok observed => do
          genericOk := (← checkRouteOutcomeOk
            s!"{armLabel} generic zero-window: the route returns .ok ()"
            genericRun.routeOutcome?) && genericOk
          genericOk := (← checkAnnouncedLoopback
            s!"{armLabel} generic zero-window: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            genericRun.announced?) && genericOk
          genericOk := (← checkInlineHandshake s!"{armLabel} generic zero-window" options
            observed.firstFrame observed.secondFrame) && genericOk
          genericOk := (← checkFramesEq
            s!"{armLabel} generic zero-window: before WINDOW_UPDATE stream 1 has only the response HEADERS frame"
            #[head] (streamFramesFor observed.beforeFrames 1)) && genericOk
          genericOk := (← checkFramesEq
            s!"{armLabel} generic zero-window: the bodyless sibling stream 3 completes while stream 1 DATA is credit-blocked"
            #[emptyHead] (streamFramesFor observed.beforeFrames 3)) && genericOk
          genericOk := (← checkStatus
            s!"{armLabel} generic zero-window after WINDOW_UPDATE: status 200"
            200 observed.response) && genericOk
          genericOk := (← checkEq
            s!"{armLabel} generic zero-window after WINDOW_UPDATE: regular fields match the fixture headers"
            (expectedFields pairs) observed.response.fields) && genericOk
          genericOk := (← checkEqBytes
            s!"{armLabel} generic zero-window after WINDOW_UPDATE: parsed body equals the constructed fixture body"
            body200 observed.response.body) && genericOk
          if options.inlineResponsePrefetch then
            genericOk := (← checkFramesEq
              s!"{armLabel} generic zero-window after WINDOW_UPDATE: stream 1 response frames equal the expected sequence"
              zeroWindowExpectedFrames (streamFramesFor observed.frames 1)) && genericOk
          else
            genericOk := (← checkZeroWindowDualShape
              s!"{armLabel} generic zero-window after WINDOW_UPDATE"
              observed.frames 1 head body200) && genericOk
          genericOk := (← checkEq
            s!"{armLabel} generic zero-window: the source is opened exactly once"
            1 (countEntries observed.sourceLog "open")) && genericOk
          genericOk := (← checkEq
            s!"{armLabel} generic zero-window: source log matches the expected pull sequence"
            expectedGenericLog observed.sourceLog) && genericOk
          match zeroRun.clientResult with
          | .error _ => pure ()
          | .ok zeroObserved => do
              genericOk := (← checkResponseSemanticParity
                s!"{armLabel} attested and generic zero-window"
                zeroObserved.frames observed.frames 1
                zeroObserved.response observed.response) && genericOk
              genericOk := (← checkZeroWindowBeforeParity
                s!"{armLabel} attested and generic zero-window"
                zeroObserved.beforeFrames observed.beforeFrames 1) && genericOk
      ok := zeroOk && normalOk && genericOk && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP12 — attested-inline-headonly-bodyless -/

def runAttestedInlineHeadOnlyBodyless : IO Bool := do
  let label := "H2FP12 attested-inline-headonly-bodyless"
  try
    let body200 := bytesOfSize 200 11
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairsHead : Array (String × String) := #[("X-Check", "headonly")]
    let optionCases : Array (String × H2InlineOptions) :=
      #[("default", ({} : H2InlineOptions)),
        ("opt-in", ({ inlineResponsePrefetch := true } : H2InlineOptions))]
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let armLabel := s!"{label} {optionLabel}"
      let headRequest : RequestSpec :=
        { streamId := 1, method := "HEAD", scheme := "http", authority := "h2.inline",
          path := "/head" }
      let getRequest : RequestSpec :=
        { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
          path := "/get" }
      let headExpected ← expectedHeadForPairs 1 200 pairs200 true

      -- HEAD with a logging attested source
      let headLogRun ← executeInline headRequest options
        (fun log => responseWithHeaders 200 pairs200
          (some (attestedLoggingSource body200 log)))
      let mut headOk := (← checkInlineRunStandard
        s!"{armLabel} HEAD attested-logging" options headLogRun)
      match headLogRun.observed? with
      | none => headOk := false
      | some observed => do
          headOk := (← checkExchange s!"{armLabel} HEAD attested-logging" pairs200
            ByteArray.empty #[headExpected] (#[] : Array String) false observed) && headOk
          headOk := (← checkEq
            s!"{armLabel} HEAD attested-logging: the source is opened zero times"
            0 (countEntries headLogRun.log "open")) && headOk

      -- HEAD with a throwing attested source
      let headThrowRun ← executeInline headRequest options
        (fun log => responseWithHeaders 200 pairs200
          (some (attestedThrowingSource body200 log)))
      let mut headThrowOk := (← checkInlineRunStandard
        s!"{armLabel} HEAD attested-throwing" options headThrowRun)
      match headThrowRun.observed? with
      | none => headThrowOk := false
      | some observed => do
          headThrowOk := (← checkExchange s!"{armLabel} HEAD attested-throwing" pairs200
            ByteArray.empty #[headExpected] (#[] : Array String) false observed) && headThrowOk
          headThrowOk := (← checkEq
            s!"{armLabel} HEAD attested-throwing: the source is opened zero times"
            0 (countEntries headThrowRun.log "open")) && headThrowOk

      -- no-body statuses 204, 205, 304
      let mut statusOk := true
      let statusCases : Array (String × Nat) :=
        #[("204", 204), ("205", 205), ("304", 304)]
      for statusCase in statusCases do
        let statusLabel := statusCase.1
        let statusCode := statusCase.2
        let statusExpected ← expectedHeadForPairs 1 statusCode pairsHead true
        let statusRun ← executeInline getRequest options
          (fun log => responseWithHeaders statusCode pairsHead
            (some (attestedLoggingSource body200 log)))
        let mut oneOk := (← checkInlineRunStandard
          s!"{armLabel} status {statusLabel} attested-logging" options statusRun)
        match statusRun.observed? with
        | none => oneOk := false
        | some observed => do
            oneOk := (← checkStatus
              s!"{armLabel} status {statusLabel}: status {statusCode}"
              statusCode observed.response) && oneOk
            oneOk := (← checkEq
              s!"{armLabel} status {statusLabel}: regular fields match the fixture headers"
              (expectedFields pairsHead) observed.response.fields) && oneOk
            oneOk := (← checkEqBytes
              s!"{armLabel} status {statusLabel}: parsed body is empty"
              ByteArray.empty observed.response.body) && oneOk
            oneOk := (← checkFramesEq
              s!"{armLabel} status {statusLabel}: response frames equal the expected sequence"
              #[statusExpected] (responseFramesFor observed.frames 1)) && oneOk
            oneOk := (← checkEq
              s!"{armLabel} status {statusLabel}: the source is opened zero times"
              0 (countEntries statusRun.log "open")) && oneOk
        statusOk := oneOk && statusOk

      -- bodyless response (body := none)
      let bodylessHead ← expectedHeadForPairs 1 200 pairsHead true
      let bodylessRun ← executeInline getRequest options
        (fun _log => responseWithHeaders 200 pairsHead none)
      let mut bodylessOk := (← checkInlineRunStandard
        s!"{armLabel} bodyless" options bodylessRun)
      match bodylessRun.observed? with
      | none => bodylessOk := false
      | some observed => do
          bodylessOk := (← checkStatus s!"{armLabel} bodyless: status 200"
            200 observed.response) && bodylessOk
          bodylessOk := (← checkEq s!"{armLabel} bodyless: regular fields match the fixture headers"
            (expectedFields pairsHead) observed.response.fields) && bodylessOk
          bodylessOk := (← checkEqBytes s!"{armLabel} bodyless: parsed body is empty"
            ByteArray.empty observed.response.body) && bodylessOk
          bodylessOk := (← checkFramesEq
            s!"{armLabel} bodyless: response frames equal the expected sequence"
            #[bodylessHead] (responseFramesFor observed.frames 1)) && bodylessOk

      -- paired GET on the same 200 response with the attested logging source
      let pairedOk ← runAttestedLoggingParity s!"{armLabel} paired-GET"
        getRequest options pairs200 body200
      ok := headOk && headThrowOk && statusOk && bodylessOk && pairedOk && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP13 — attested-inline-gated-source -/

def runAttestedGatedArm (label : String) (options : H2InlineOptions) : IO Bool := do
  try
    let gate ← SourceGate.new
    let gateEntered ← IO.mkRef false
    let log ← IO.mkRef (#[] : Array String)
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/attested-gated" }
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let releaseTask ← startGateReleaseTimer gate
    let response ← responseWithHeaders 200 pairs
      (some (attestedGatedSource body200 gate gateEntered log))
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => exchangeClient request log port)
    let _ ← IO.wait releaseTask
    let entered ← gateEntered.get
    let logSnapshot ← log.get
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkExchange label pairs body200 expectedFrames
          (#[] : Array String) false observed) && ok
        ok := (← checkTrue s!"{label}: the attested source gate was never entered"
          (!entered)) && ok
        ok := (← checkEq s!"{label}: the source is opened zero times"
          0 (countEntries logSnapshot "open")) && ok
        ok := (← checkTrue s!"{label}: the source log contains no open or gate entry"
          (!(logSnapshot.contains "open") && !(logSnapshot.contains "gate"))) && ok
        ok := (← checkEq s!"{label}: the source log is empty"
          (#[] : Array String) logSnapshot) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runGatedUnknownFallbackArm (label : String) (options : H2InlineOptions) : IO Bool := do
  try
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/gated-unknown" }
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (scriptedSource none [.piece body200, .end] (some gate) log))
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ())
      options (fun port => gatedHeadClient request gate log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the route and client complete" (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: HEADERS is the first response frame observed while the source gate is held"
          #[expectedHead] #[observed.headFrame]) && ok
        ok := (← checkTrue
          s!"{label}: the source gate was still held when HEADERS was observed"
          observed.gateHeld) && ok
        ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
        ok := (← checkEq s!"{label}: regular fields match the fixture headers"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes s!"{label}: parsed body equals the constructed fixture body"
          body200 observed.response.body) && ok
        ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
          expectedFrames (responseFramesFor observed.frames 1)) && ok
        ok := (← checkSourceLog label #["open", "gate", "piece:200", "end"]
          observed.sourceLog) && ok
        ok := (← checkEq
          s!"{label}: the unknown-length gated source is opened exactly once"
          1 (countEntries observed.sourceLog "open")) && ok
        let controlRun ← executeInline request options
          (fun controlLog => responseWithHeaders 200 pairs
            (some (scriptedSource none [.piece body200, .end] none controlLog)))
        ok := (← checkInlineRunStandard s!"{label} generic" options controlRun) && ok
        match controlRun.observed? with
        | none => pure false
        | some controlObserved => do
            ok := (← checkExchange s!"{label} generic" pairs body200 expectedFrames
              #["open", "piece:200", "end"] false controlObserved) && ok
            ok := (← checkFramesEq s!"{label}: gated and generic response frames are identical"
              (responseFramesFor controlObserved.frames 1)
              (responseFramesFor observed.frames 1)) && ok
            ok := (← checkEq s!"{label}: gated and generic parsed statuses are equal"
              controlObserved.response.status observed.response.status) && ok
            ok := (← checkEq s!"{label}: gated and generic parsed regular fields are equal"
              controlObserved.response.fields observed.response.fields) && ok
            ok := (← checkEqBytes s!"{label}: gated and generic parsed bodies are equal"
              controlObserved.response.body observed.response.body) && ok
            pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runAttestedInlineGatedSource : IO Bool := do
  let label := "H2FP13 attested-inline-gated-source"
  try
    let optionCases : Array (String × H2InlineOptions) :=
      #[("default", ({} : H2InlineOptions)),
        ("opt-in", ({ inlineResponsePrefetch := true } : H2InlineOptions))]
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      ok := (← runAttestedGatedArm s!"{label} {optionLabel} attested-gated" options) && ok
      ok := (← runGatedUnknownFallbackArm
        s!"{label} {optionLabel} unknown-length-fallback" options) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## Mailbox attested response helpers -/

def mailboxOptions (prefetch : Bool) : H2Options :=
  { dispatch := .mailbox, inlineResponsePrefetch := prefetch }

def withMailboxRoute {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (InlineRouteRun α) := do
  withGroupInlineRoute connections handler onFailure options client

def withMailboxRouteResult {α : Type} (connections : Nat)
    (handler : H2StreamingHandler Unit)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error (InlineRouteRun α)) := do
  let run ← withMailboxRoute connections handler onFailure options client
  match run.clientResult with
  | .error error => pure (.error error)
  | .ok _ => pure (.ok run)

def executeMailbox (request : RequestSpec) (options : H2Options)
    (makeResponse : IO.Ref (Array String) → IO Http.Server.Response) :
    IO InlineExchangeRun := do
  let log ← IO.mkRef (#[] : Array String)
  let response ← makeResponse log
  let run ← withMailboxRoute 1 (responseHandler response) (fun _ => pure ())
    options (fun port => exchangeClient request log port)
  let logSnapshot ← log.get
  match run.clientResult with
  | .error error =>
      pure { clientError? := some (describeErrorText error),
             routeOutcome? := run.routeOutcome?, announced? := run.announced?,
             observed? := none, log := logSnapshot }
  | .ok observed =>
      pure { clientError? := none, routeOutcome? := run.routeOutcome?,
             announced? := run.announced?, observed? := some observed, log := logSnapshot }

def executeMailboxTolerant (request : RequestSpec) (options : H2Options)
    (makeResponse : IO.Ref (Array String) → IO Http.Server.Response) :
    IO InlineTolerantRun := do
  let log ← IO.mkRef (#[] : Array String)
  let response ← makeResponse log
  let run ← withMailboxRoute 1 (responseHandler response) (fun _ => pure ())
    options (fun port => tolerantClient request port)
  let logSnapshot ← log.get
  match run.clientResult with
  | .error error =>
      pure { clientError? := some (describeErrorText error),
             routeOutcome? := run.routeOutcome?, announced? := run.announced?,
             observed? := none, log := logSnapshot }
  | .ok observed =>
      pure { clientError? := none, routeOutcome? := run.routeOutcome?,
             announced? := run.announced?, observed? := some observed, log := logSnapshot }

def checkMailboxRunStandard (label : String) (options : H2Options)
    (run : InlineExchangeRun) : IO Bool := do
  match run.clientError? with
  | some message => do
      reportFailure s!"{label}: the mailbox route and client complete" message
      pure false
  | none => do
      match run.observed? with
      | none => do
          reportFailure s!"{label}: the mailbox route and client complete"
            "no exchange observed"
          pure false
      | some observed => do
          let mut ok := true
          ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkH2Handshake label options
            observed.firstFrame observed.secondFrame) && ok
          pure ok

def checkMailboxTolerantStandard (label : String) (options : H2Options)
    (run : InlineTolerantRun) : IO Bool := do
  match run.clientError? with
  | some message => do
      reportFailure s!"{label}: the mailbox route and client complete" message
      pure false
  | none => do
      match run.observed? with
      | none => do
          reportFailure s!"{label}: the mailbox route and client complete" "no observation"
          pure false
      | some observed => do
          let mut ok := true
          ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkH2Handshake label options
            observed.firstFrame observed.secondFrame) && ok
          pure ok

def checkWireParity (label : String) (streamId : UInt32)
    (expectedFrames : Array Frame) (expectedResponse : WireResponse)
    (actualFrames : Array Frame) (actualResponse : WireResponse) : IO Bool := do
  let mut ok := true
  ok := (← checkEq s!"{label}: parsed statuses are equal"
    expectedResponse.status actualResponse.status) && ok
  ok := (← checkEq s!"{label}: parsed regular fields are equal"
    expectedResponse.fields actualResponse.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed bodies are equal"
    expectedResponse.body actualResponse.body) && ok
  ok := (← checkFramesEq s!"{label}: response frames are equal"
    (responseFramesFor expectedFrames streamId)
    (responseFramesFor actualFrames streamId)) && ok
  pure ok

def runMailboxAttestedLoggingParity (label : String) (request : RequestSpec)
    (options : H2Options) (pairs : Array (String × String))
    (bytes : ByteArray) : IO (Bool × Option Exchange) := do
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    if bytes.isEmpty then
      #[expectedHead, dataFrame 1 ByteArray.empty true]
    else
      #[expectedHead, dataFrame 1 bytes false, dataFrame 1 ByteArray.empty true]
  let genericLogExpected : Array String :=
    if bytes.isEmpty then #["open", "end"]
    else #["open", s!"piece:{bytes.size}", "end"]
  let script : List BodyStep :=
    if bytes.isEmpty then [.end] else [.piece bytes]
  let attestedRun ← executeMailbox request options
    (fun log => responseWithHeaders 200 pairs (some (attestedLoggingSource bytes log)))
  let mut ok := (← checkMailboxRunStandard s!"{label} attested" options attestedRun)
  match attestedRun.observed? with
  | none => pure (false, none)
  | some observed => do
      ok := (← checkExchange s!"{label} attested-logging" pairs bytes expectedFrames
        (#[] : Array String) false observed) && ok
      ok := (← checkEq s!"{label} attested-logging: the source is opened zero times"
        0 (countEntries attestedRun.log "open")) && ok
      let genericRun ← executeMailbox request options
        (fun log => responseWithHeaders 200 pairs
          (some (scriptedSource (some bytes.size) script none log)))
      ok := (← checkMailboxRunStandard s!"{label} generic" options genericRun) && ok
      match genericRun.observed? with
      | none => pure (false, some observed)
      | some genericObserved => do
          ok := (← checkExchange s!"{label} generic" pairs bytes expectedFrames
            genericLogExpected false genericObserved) && ok
          ok := (← checkEq s!"{label} generic: the source is opened exactly once"
            1 (countEntries genericRun.log "open")) && ok
          ok := (← checkFramesEq
            s!"{label}: attested and generic response frames are identical"
            (responseFramesFor genericObserved.frames 1)
            (responseFramesFor observed.frames 1)) && ok
          ok := (← checkEq s!"{label}: attested and generic parsed statuses are equal"
            genericObserved.response.status observed.response.status) && ok
          ok := (← checkEq
            s!"{label}: attested and generic parsed regular fields are equal"
            genericObserved.response.fields observed.response.fields) && ok
          ok := (← checkEqBytes s!"{label}: attested and generic parsed bodies are equal"
            genericObserved.response.body observed.response.body) && ok
          let inlineOptions : H2InlineOptions := { inlineResponsePrefetch := true }
          let inlineRun ← executeInline request inlineOptions
            (fun log => responseWithHeaders 200 pairs
              (some (attestedLoggingSource bytes log)))
          ok := (← checkInlineRunStandard
            s!"{label} inline-attested" inlineOptions inlineRun) && ok
          match inlineRun.observed? with
          | none => pure (false, some observed)
          | some inlineObserved => do
              ok := (← checkExchange s!"{label} inline-attested" pairs bytes expectedFrames
                (#[] : Array String) false inlineObserved) && ok
              ok := (← checkEq s!"{label} inline-attested: the source is opened zero times"
                0 (countEntries inlineRun.log "open")) && ok
              ok := (← checkFramesEq
                s!"{label}: mailbox attested and inline attested response frames are identical"
                (responseFramesFor inlineObserved.frames 1)
                (responseFramesFor observed.frames 1)) && ok
              ok := (← checkEq
                s!"{label}: mailbox attested and inline attested parsed statuses are equal"
                inlineObserved.response.status observed.response.status) && ok
              ok := (← checkEq
                s!"{label}: mailbox attested and inline attested parsed regular fields are equal"
                inlineObserved.response.fields observed.response.fields) && ok
              ok := (← checkEqBytes
                s!"{label}: mailbox attested and inline attested parsed bodies are equal"
                inlineObserved.response.body observed.response.body) && ok
              pure (ok, some observed)

def runMailboxAttestedThrowingCase (label : String) (request : RequestSpec)
    (options : H2Options) (pairs : Array (String × String))
    (bytes : ByteArray) : IO Bool := do
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    if bytes.isEmpty then
      #[expectedHead, dataFrame 1 ByteArray.empty true]
    else
      #[expectedHead, dataFrame 1 bytes false, dataFrame 1 ByteArray.empty true]
  let run ← executeMailboxTolerant request options
    (fun log => responseWithHeaders 200 pairs (some (attestedThrowingSource bytes log)))
  let mut ok := (← checkMailboxTolerantStandard label options run)
  match run.observed? with
  | none => pure false
  | some observed => do
      ok := (← checkTolerantAttested s!"{label} throwing" pairs bytes expectedFrames
        observed) && ok
      ok := (← checkEq s!"{label} throwing: the source is opened zero times"
        0 (countEntries run.log "open")) && ok
      ok := (← checkEq s!"{label} throwing: the source log is empty"
        (#[] : Array String) run.log) && ok
      ok := (← checkFramesEq s!"{label} throwing: no GOAWAY frame is observed"
        (#[] : Array Frame) (goAwayFramesOf observed.frames)) && ok
      pure ok

def runMailboxFallbackPair (label : String) (options : H2Options)
    (pairs : Array (String × String))
    (makeFixture : IO.Ref (Array String) → Http.BodySource)
    (controlLength : Option Nat) (body : ByteArray)
    (expectedLog : Array String) (expectedFrames : Array Frame) : IO Bool := do
  let request : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
      path := "/fallback" }
  let fixtureRun ← executeMailbox request options
    (fun log => responseWithHeaders 200 pairs (some (makeFixture log)))
  let mut ok := (← checkMailboxRunStandard label options fixtureRun)
  match fixtureRun.observed? with
  | none => pure false
  | some observed => do
      ok := (← checkExchange s!"{label} fixture" pairs body expectedFrames
        expectedLog false observed) && ok
      ok := (← checkEq s!"{label} fixture: the source is opened exactly once"
        1 (countEntries fixtureRun.log "open")) && ok
      let controlRun ← executeMailbox request options
        (fun log => responseWithHeaders 200 pairs
          (some (scriptedSource controlLength [.piece body, .end] none log)))
      ok := (← checkMailboxRunStandard s!"{label} generic" options controlRun) && ok
      match controlRun.observed? with
      | none => pure false
      | some controlObserved => do
          ok := (← checkExchange s!"{label} generic" pairs body expectedFrames
            expectedLog false controlObserved) && ok
          ok := (← checkEq s!"{label} generic: the source is opened exactly once"
            1 (countEntries controlRun.log "open")) && ok
          ok := (← checkEq s!"{label}: fixture and generic source logs are identical"
            controlRun.log fixtureRun.log) && ok
          ok := (← checkFramesEq s!"{label}: fixture and generic response frames are identical"
            (responseFramesFor controlObserved.frames 1)
            (responseFramesFor observed.frames 1)) && ok
          ok := (← checkEq s!"{label}: fixture and generic parsed statuses are equal"
            controlObserved.response.status observed.response.status) && ok
          ok := (← checkEq s!"{label}: fixture and generic parsed regular fields are equal"
            controlObserved.response.fields observed.response.fields) && ok
          ok := (← checkEqBytes s!"{label}: fixture and generic parsed bodies are equal"
            controlObserved.response.body observed.response.body) && ok
          pure ok

/-! ## H2FP14 — attested-mailbox-wire-parity -/

def runAttestedMailboxWireParity : IO Bool := do
  let label := "H2FP14 attested-mailbox-wire-parity"
  try
    let body200 := bytesOfSize 200 11
    let body4096 := bytesOfSize 4096 13
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairs4096 : Array (String × String) := #[("Content-Length", "4096")]
    let pairs0 : Array (String × String) := #[("Content-Length", "0")]
    let optionCases : Array (String × H2Options) :=
      #[("default", mailboxOptions false), ("opt-in", mailboxOptions true)]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
        path := "/attested-wire" }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let rowPrefix := s!"{label} {optionLabel}"
      let (ok200, _) ← runMailboxAttestedLoggingParity
        s!"{rowPrefix} 200" request options pairs200 body200
      ok := ok200 && ok
      let (ok4096, _) ← runMailboxAttestedLoggingParity
        s!"{rowPrefix} 4096" request options pairs4096 body4096
      ok := ok4096 && ok
      let (ok0, _) ← runMailboxAttestedLoggingParity
        s!"{rowPrefix} 0" request options pairs0 ByteArray.empty
      ok := ok0 && ok
      ok := (← runMailboxAttestedThrowingCase s!"{rowPrefix} 200"
        request options pairs200 body200) && ok
      ok := (← runMailboxAttestedThrowingCase s!"{rowPrefix} 0"
        request options pairs0 ByteArray.empty) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP15 — attested-mailbox-fallback-gates -/

def runAttestedMailboxFallbackGates : IO Bool := do
  let label := "H2FP15 attested-mailbox-fallback-gates"
  try
    let body200 := bytesOfSize 200 11
    let body4097 := bytesOfSize 4097 17
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairs4097 : Array (String × String) := #[("Content-Length", "4097")]
    let pairsT1 : Array (String × String) :=
      #[("Content-Length", "200"), ("Trailer", "x-check-digest")]
    let pairsT2 : Array (String × String) :=
      #[("Content-Length", "200"), ("tRaIlEr", "x-check-second")]
    let head200 ← expectedHeadForPairs 1 200 pairs200 false
    let head4097 ← expectedHeadForPairs 1 200 pairs4097 false
    let headT1 ← expectedHeadForPairs 1 200 pairsT1 false
    let headT2 ← expectedHeadForPairs 1 200 pairsT2 false
    let optionCases : Array (String × H2Options) :=
      #[("default", mailboxOptions false), ("opt-in", mailboxOptions true)]
    let pairedRequest : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
        path := "/paired-attested" }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let rowPrefix := s!"{label} {optionLabel}"
      ok := (← runMailboxFallbackPair s!"{rowPrefix} moved-length"
        options pairs200 (fun log => attestedMovedLengthSource body200 log)
        (some 201) body200 #["open", "piece:200", "end"]
        #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runMailboxFallbackPair s!"{rowPrefix} over-limit-4097"
        options pairs4097 (fun log => attestedLoggingSource body4097 log)
        (some 4097) body4097 #["open", "piece:4097", "end"]
        #[head4097, dataFrame 1 body4097 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runMailboxFallbackPair s!"{rowPrefix} trailer-Trailer"
        options pairsT1 (fun log => attestedLoggingSource body200 log)
        (some 200) body200 #["open", "piece:200", "end"]
        #[headT1, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runMailboxFallbackPair s!"{rowPrefix} trailer-tRaIlEr"
        options pairsT2 (fun log => attestedLoggingSource body200 log)
        (some 200) body200 #["open", "piece:200", "end"]
        #[headT2, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      ok := (← runMailboxFallbackPair s!"{rowPrefix} unknown-length"
        options pairs200 (fun log => attestedUnknownLengthSource body200 log)
        none body200 #["open", "piece:200", "end"]
        #[head200, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]) && ok
      let (pairedOk, _) ← runMailboxAttestedLoggingParity
        s!"{rowPrefix} paired-attested-control" pairedRequest options pairs200 body200
      ok := pairedOk && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP16 — attested-mailbox-bodyful-request -/

inductive BodyCursorObservation where
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (fields : Array (String × String))
  | end
  | error (detail : String)

def describeBodyCursorObservation : BodyCursorObservation → String
  | .piece offset bytes endStream =>
      s!"piece(offset={offset}, size={bytes.size}, endStream={endStream})"
  | .trailers fields => s!"trailers({reprStr fields})"
  | .end => "end"
  | .error detail => s!"error({detail})"

structure BodyCursorRecord where
  streamId : UInt32
  observations : Array BodyCursorObservation := #[]
  completed : Bool := false

structure BodyCursorRegister where
  records : Array BodyCursorRecord := #[]

def bodyCursorRecordUpdate (register : Std.Mutex BodyCursorRegister) (streamId : UInt32)
    (f : BodyCursorRecord → BodyCursorRecord) : IO Unit :=
  register.atomically do
    let before ← get
    let records := before.records.map fun record =>
      if record.streamId == streamId then f record else record
    let records :=
      if records.any (fun record => record.streamId == streamId) then records
      else records.push (f { streamId := streamId })
    set { before with records := records }

def recordBodyCursorStart (register : Std.Mutex BodyCursorRegister)
    (streamId : UInt32) : IO Unit :=
  bodyCursorRecordUpdate register streamId fun record => record

def recordBodyCursorFinish (register : Std.Mutex BodyCursorRegister)
    (streamId : UInt32) (observations : Array BodyCursorObservation) : IO Unit :=
  bodyCursorRecordUpdate register streamId fun record =>
    { record with observations := observations, completed := true }

def snapshotBodyCursorRegister (register : Std.Mutex BodyCursorRegister) :
    IO BodyCursorRegister :=
  register.atomically do pure (← get)

def findBodyCursorRecord (state : BodyCursorRegister) (streamId : UInt32) :
    Option BodyCursorRecord :=
  state.records.findSome? fun record =>
    if record.streamId == streamId then some record else none

def cursorPiecesOf (observations : Array BodyCursorObservation) :
    Array (Nat × ByteArray × Bool) :=
  observations.filterMap fun observation =>
    match observation with
    | .piece offset bytes endStream => some (offset, bytes, endStream)
    | _ => none

def collectBodyCursor (reader : H2BodyReader) :
    LeanIn.Task.EAsync IO.Error (Array BodyCursorObservation) := do
  let mut observations : Array BodyCursorObservation := #[]
  let mut done := false
  while !done do
    match ← reader.next with
    | .piece offset chunk endStream => do
        observations := observations.push (.piece offset chunk endStream)
        if endStream then done := true
    | .trailers trailers => do
        observations := observations.push
          (.trailers (trailers.map fun (header : Http.Header) =>
            (header.name, header.value)))
        done := true
    | .end => do
        observations := observations.push .end
        done := true
    | .error detail => do
        observations := observations.push (.error detail)
        done := true
  pure observations

def bodyfulCursorHandler (entry : SourceEntry)
    (handlerEvents : Std.Mutex (Array HandlerEvent))
    (bodyRegister : Std.Mutex BodyCursorRegister)
    (bodyResponse emptyResponse : Http.Server.Response) : H2StreamingHandler Unit :=
  fun _ request => do
    if request.head.path == "/body" then do
      eio (recordHandlerStart handlerEvents request.streamId request.head.path)
      eio (recordBodyCursorStart bodyRegister request.streamId)
      eio (entry.signal)
      let observations ← collectBodyCursor request.body
      eio (recordBodyCursorFinish bodyRegister request.streamId observations)
      eio (recordHandlerComplete handlerEvents request.streamId request.head.path)
      pure bodyResponse
    else if request.head.path == "/sibling" then
      pure emptyResponse
    else
      throw (IO.userError s!"unexpected path {request.head.path}")

def checkBodyCursorArm (label : String) (piece1 piece2 : ByteArray)
    (trailerPairs : Array (String × String))
    (record? : Option BodyCursorRecord) : IO Bool := do
  match record? with
  | none => do
      reportFailure s!"{label}: the body cursor registers stream 1"
        "no body cursor record was observed"
      pure false
  | some record => do
      let mut ok := true
      let pieces := cursorPiecesOf record.observations
      ok := (← checkEq s!"{label}: the body cursor reports two pieces"
        2 pieces.size) && ok
      let offsets := pieces.map fun piece => piece.1
      ok := (← checkEq
        s!"{label}: piece offsets are contiguous starting at 0 with the first piece size"
        #[0, piece1.size] offsets) && ok
      if pieces.size == 2 then do
        ok := (← checkEqBytes
          s!"{label}: the first piece bytes equal the first DATA payload"
          piece1 pieces[0]!.2.1) && ok
        ok := (← checkEqBytes
          s!"{label}: the second piece bytes equal the second DATA payload"
          piece2 pieces[1]!.2.1) && ok
        ok := (← checkTrue
          s!"{label}: neither body piece carries END_STREAM before the trailers block"
          (!pieces[0]!.2.2 && !pieces[1]!.2.2)) && ok
      let assembled := pieces.foldl (fun acc piece => acc ++ piece.2.1) ByteArray.empty
      ok := (← checkEqBytes s!"{label}: assembled body bytes equal the sent DATA payloads"
        (piece1 ++ piece2) assembled) && ok
      match record.observations.toList.getLast? with
      | some (.trailers fields) =>
          ok := (← checkEq
            s!"{label}: the cursor reports .trailers with the sent fields after the final piece"
            trailerPairs fields) && ok
      | some other => do
          reportFailure
            s!"{label}: the cursor reports .trailers with the sent fields after the final piece"
            s!"the final observation was {describeBodyCursorObservation other}"
          ok := false
      | none => do
          reportFailure
            s!"{label}: the cursor reports .trailers with the sent fields after the final piece"
            "no body observations were recorded"
          ok := false
      ok := (← checkTrue s!"{label}: the body cursor handler completed"
        record.completed) && ok
      pure ok

structure BodyfulObservations where
  firstFrame : Frame
  secondFrame : Frame
  siblingResponse : WireResponse
  framesBeforeTrailing : Array Frame
  eventsAtWait : Array HandlerEvent
  bodyAtWait : BodyCursorRegister
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String
  bodyRegister : BodyCursorRegister

def bodyfulMailboxClient (entry : SourceEntry)
    (handlerEvents : Std.Mutex (Array HandlerEvent))
    (bodyRegister : Std.Mutex BodyCursorRegister)
    (sourceLog : IO.Ref (Array String))
    (piece1 piece2 : ByteArray) (trailerPairs : Array (String × String))
    (port : Nat) : LeanIn.Task.EAsync IO.Error BodyfulObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  let bodyRequest : RequestSpec :=
    { streamId := 1, method := "POST", scheme := "http", authority := "h2.mailbox",
      path := "/body" }
  let siblingRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.mailbox",
      path := "/sibling" }
  peer.sendFrames #[bodyRequest.frame false, dataFrame 1 piece1 false,
    siblingRequest.frame true]
  let siblingResponse ← readResponse peer 3
  let framesBeforeTrailing ← eio peer.log.get
  eio (entry.wait)
  let eventsAtWait ← eio (snapshotHandlerEvents handlerEvents)
  let bodyAtWait ← eio (snapshotBodyCursorRegister bodyRegister)
  let trailerFields : Array Http.H2.Codec.Hpack.HeaderField :=
    trailerPairs.map fun field => headerField field.1 field.2
  peer.sendFrames #[dataFrame 1 piece2 false, headersFrame 1 trailerFields true]
  let response ← readResponse peer 1
  let frames ← eio peer.log.get
  let sourceLogSnapshot ← eio sourceLog.get
  let bodySnapshot ← eio (snapshotBodyCursorRegister bodyRegister)
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame,
         siblingResponse := siblingResponse, framesBeforeTrailing := framesBeforeTrailing,
         eventsAtWait := eventsAtWait, bodyAtWait := bodyAtWait, response := response,
         frames := frames, sourceLog := sourceLogSnapshot, bodyRegister := bodySnapshot }

def runAttestedMailboxBodyfulRequest : IO Bool := do
  let label := "H2FP16 attested-mailbox-bodyful-request"
  try
    let body200 := bytesOfSize 200 11
    let piece1 := bytesOfSize 64 31
    let piece2 := bytesOfSize 64 37
    let trailerPairs : Array (String × String) := #[("x-trailer", "done")]
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let emptyHead3 ← expectedHeadForPairs 3 200 (#[] : Array (String × String)) true
    let optionCases : Array (String × H2Options) :=
      #[("default", mailboxOptions false), ("opt-in", mailboxOptions true)]
    let emptyResponse : Http.Server.Response :=
      { status := { code := 200 }, headers := #[], body := none }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let armLabel := s!"{label} {optionLabel}"
      let entry ← SourceEntry.new
      let handlerEvents ← Std.Mutex.new (#[] : Array HandlerEvent)
      let bodyRegister ← Std.Mutex.new ({} : BodyCursorRegister)
      let sourceLog ← IO.mkRef (#[] : Array String)
      let bodyResponse ← responseWithHeaders 200 pairs
        (some (attestedLoggingSource body200 sourceLog))
      let handler := bodyfulCursorHandler entry handlerEvents bodyRegister
        bodyResponse emptyResponse
      match ← withMailboxRouteResult 1 handler (fun _ => pure ()) options
          (fun port => bodyfulMailboxClient entry handlerEvents bodyRegister sourceLog
            piece1 piece2 trailerPairs port) with
      | .error error => do
          reportFailure s!"{armLabel}: the mailbox route and client complete"
            (describeErrorText error)
          ok := false
      | .ok routeRun => do
          ok := (← checkRouteOutcomeOk s!"{armLabel}: the route returns .ok ()"
            routeRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{armLabel}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            routeRun.announced?) && ok
          match routeRun.clientResult with
          | .error error => do
              reportFailure s!"{armLabel}: the mailbox route and client complete"
                (describeErrorText error)
              ok := false
          | .ok exchange => do
              ok := (← checkH2Handshake armLabel options
                exchange.firstFrame exchange.secondFrame) && ok
              ok := (← checkStatus s!"{armLabel}: sibling stream 3 status 200"
                200 exchange.siblingResponse) && ok
              ok := (← checkEqBytes s!"{armLabel}: sibling stream 3 parsed body is empty"
                ByteArray.empty exchange.siblingResponse.body) && ok
              ok := (← checkFramesEq
                s!"{armLabel}: sibling stream 3 response frames complete before the trailing frames are sent"
                #[emptyHead3] (responseFramesFor exchange.framesBeforeTrailing 3)) && ok
              let stream1StartedAtWait := exchange.eventsAtWait.any fun event =>
                event.streamId == 1 && event.path == "/body" && event.phase == .started
              let stream1CompletedAtWait := exchange.eventsAtWait.any fun event =>
                event.streamId == 1 && event.path == "/body" && event.phase == .completed
              ok := (← checkTrue
                s!"{armLabel}: stream 1 handler started before the request body completed"
                stream1StartedAtWait) && ok
              ok := (← checkTrue
                s!"{armLabel}: stream 1 handler had not completed while the request body was still incomplete"
                (!stream1CompletedAtWait)) && ok
              let bodyIncompleteAtWait :=
                match findBodyCursorRecord exchange.bodyAtWait 1 with
                | some record => !record.completed
                | none => false
              ok := (← checkTrue
                s!"{armLabel}: the body cursor register shows stream 1 incomplete when the handler start signal fired"
                bodyIncompleteAtWait) && ok
              ok := (← checkBodyCursorArm s!"{armLabel} stream 1 body cursor"
                piece1 piece2 trailerPairs
                (findBodyCursorRecord exchange.bodyRegister 1)) && ok
              ok := (← checkStatus s!"{armLabel}: stream 1 status 200"
                200 exchange.response) && ok
              ok := (← checkEq
                s!"{armLabel}: stream 1 regular fields match the fixture headers"
                (expectedFields pairs) exchange.response.fields) && ok
              ok := (← checkEqBytes
                s!"{armLabel}: stream 1 parsed body equals the attested body"
                body200 exchange.response.body) && ok
              ok := (← checkFramesEq
                s!"{armLabel}: stream 1 response frames equal the expected sequence"
                expectedFrames (responseFramesFor exchange.frames 1)) && ok
              ok := (← checkEq
                s!"{armLabel}: stream 1 attested source is opened zero times"
                0 (countEntries exchange.sourceLog "open")) && ok
              ok := (← checkEq s!"{armLabel}: stream 1 attested source log is empty"
                (#[] : Array String) exchange.sourceLog) && ok
              let consumedTotal := piece1.size + piece2.size
              ok := (← checkEq
                s!"{armLabel}: stream 1 WINDOW_UPDATE increments sum to the consumed request body octets"
                consumedTotal (totalWindowUpdateIncrement exchange.frames 1)) && ok
              ok := (← checkEq
                s!"{armLabel}: connection-level WINDOW_UPDATE increments equal the consumed request body octets"
                consumedTotal (totalWindowUpdateIncrement exchange.frames 0)) && ok
              ok := (← checkTrue
                s!"{armLabel}: at least one stream 1 WINDOW_UPDATE frame is observed"
                ((windowUpdatesFor exchange.frames 1).size > 0)) && ok
              let genericEntry ← SourceEntry.new
              let genericEvents ← Std.Mutex.new (#[] : Array HandlerEvent)
              let genericBodyRegister ← Std.Mutex.new ({} : BodyCursorRegister)
              let genericLog ← IO.mkRef (#[] : Array String)
              let genericResponse ← responseWithHeaders 200 pairs
                (some (scriptedSource (some 200) [.piece body200] none genericLog))
              let genericHandler := bodyfulCursorHandler genericEntry genericEvents
                genericBodyRegister genericResponse emptyResponse
              match ← withMailboxRouteResult 1 genericHandler (fun _ => pure ()) options
                  (fun port => bodyfulMailboxClient genericEntry genericEvents
                    genericBodyRegister genericLog piece1 piece2 trailerPairs port) with
              | .error error => do
                  reportFailure s!"{armLabel} generic: the mailbox route and client complete"
                    (describeErrorText error)
                  ok := false
              | .ok genericRoute => do
                  ok := (← checkRouteOutcomeOk
                    s!"{armLabel} generic: the route returns .ok ()"
                    genericRoute.routeOutcome?) && ok
                  match genericRoute.clientResult with
                  | .error error => do
                      reportFailure s!"{armLabel} generic: the mailbox route and client complete"
                        (describeErrorText error)
                      ok := false
                  | .ok generic => do
                      ok := (← checkEq
                        s!"{armLabel} generic: the source is opened exactly once"
                        1 (countEntries generic.sourceLog "open")) && ok
                      ok := (← checkSourceLog s!"{armLabel} generic"
                        #["open", "piece:200", "end"] generic.sourceLog) && ok
                      ok := (← checkWireParity
                        s!"{armLabel}: attested and generic response parity"
                        1 exchange.frames exchange.response generic.frames generic.response) && ok
                      ok := (← checkBodyCursorArm
                        s!"{armLabel} generic stream 1 body cursor"
                        piece1 piece2 trailerPairs
                        (findBodyCursorRecord generic.bodyRegister 1)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP17 — attested-mailbox-flow-control -/

def runAttestedMailboxFlowControl : IO Bool := do
  let label := "H2FP17 attested-mailbox-flow-control"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let head ← expectedHeadForPairs 1 200 pairs false
    let emptyHead ← expectedHeadForPairs 3 200 (#[] : Array (String × String)) true
    let zeroWindowExpectedFrames : Array Frame := #[head, dataFrame 1 body200 true]
    let expectedFrames : Array Frame :=
      #[head, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let optionCases : Array (String × H2Options) :=
      #[("default", mailboxOptions false), ("opt-in", mailboxOptions true)]
    let emptyResponse : Http.Server.Response :=
      { status := { code := 200 }, headers := #[], body := none }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let armLabel := s!"{label} {optionLabel}"
      let mut zeroObs? : Option FlowSnapshotObservations := none

      -- attested zero-window arm
      let attestLog ← IO.mkRef (#[] : Array String)
      let attestBodyResponse ← responseWithHeaders 200 pairs
        (some (attestedLoggingSource body200 attestLog))
      let attestHandler : H2StreamingHandler Unit := fun _ request =>
        if request.head.path == "/body" then pure attestBodyResponse
        else if request.head.path == "/empty" then pure emptyResponse
        else throw (IO.userError s!"unexpected path {request.head.path}")
      match ← withMailboxRouteResult 1 attestHandler (fun _ => pure ()) options
          (fun port => zeroWindowClientWithSnapshot attestLog port) with
      | .error error => do
          reportFailure
            s!"{armLabel} attested zero-window: the mailbox route and client complete"
            (describeErrorText error)
          ok := false
      | .ok zeroRun => do
          ok := (← checkRouteOutcomeOk
            s!"{armLabel} attested zero-window: the route returns .ok ()"
            zeroRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{armLabel} attested zero-window: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            zeroRun.announced?) && ok
          match zeroRun.clientResult with
          | .error error => do
              reportFailure
                s!"{armLabel} attested zero-window: the mailbox route and client complete"
                (describeErrorText error)
              ok := false
          | .ok observed => do
              zeroObs? := some observed
              ok := (← checkH2Handshake s!"{armLabel} attested zero-window" options
                observed.firstFrame observed.secondFrame) && ok
              ok := (← checkFramesEq
                s!"{armLabel} attested zero-window: before WINDOW_UPDATE stream 1 has only the response HEADERS frame"
                #[head] (streamFramesFor observed.beforeFrames 1)) && ok
              ok := (← checkEq
                s!"{armLabel} attested zero-window: before WINDOW_UPDATE the attested source log is empty"
                (#[] : Array String) observed.sourceLogBefore) && ok
              ok := (← checkFramesEq
                s!"{armLabel} attested zero-window: the bodyless sibling stream 3 completes while stream 1 DATA is credit-blocked"
                #[emptyHead] (streamFramesFor observed.beforeFrames 3)) && ok
              ok := (← checkStatus
                s!"{armLabel} attested zero-window after WINDOW_UPDATE: status 200"
                200 observed.response) && ok
              ok := (← checkEq
                s!"{armLabel} attested zero-window after WINDOW_UPDATE: regular fields match the fixture headers"
                (expectedFields pairs) observed.response.fields) && ok
              ok := (← checkEqBytes
                s!"{armLabel} attested zero-window after WINDOW_UPDATE: parsed body equals the constructed fixture body"
                body200 observed.response.body) && ok
              ok := (← checkFramesEq
                s!"{armLabel} attested zero-window after WINDOW_UPDATE: stream 1 response frames equal the expected sequence"
                zeroWindowExpectedFrames (streamFramesFor observed.frames 1)) && ok
              ok := (← checkEq
                s!"{armLabel} attested zero-window: the source is opened zero times"
                0 (countEntries observed.sourceLog "open")) && ok
              ok := (← checkEq
                s!"{armLabel} attested zero-window: the attested source log remains empty"
                (#[] : Array String) observed.sourceLog) && ok

      -- attested normal-window control arm
      let normalLog ← IO.mkRef (#[] : Array String)
      let normalResponse ← responseWithHeaders 200 pairs
        (some (attestedLoggingSource body200 normalLog))
      match ← withMailboxRouteResult 1 (responseHandler normalResponse) (fun _ => pure ())
          options (fun port => normalWindowClient normalLog port) with
      | .error error => do
          reportFailure
            s!"{armLabel} attested normal-window: the mailbox route and client complete"
            (describeErrorText error)
          ok := false
      | .ok normalRun => do
          ok := (← checkRouteOutcomeOk
            s!"{armLabel} attested normal-window: the route returns .ok ()"
            normalRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{armLabel} attested normal-window: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            normalRun.announced?) && ok
          match normalRun.clientResult with
          | .error error => do
              reportFailure
                s!"{armLabel} attested normal-window: the mailbox route and client complete"
                (describeErrorText error)
              ok := false
          | .ok normalObserved => do
              ok := (← checkH2Handshake s!"{armLabel} attested normal-window" options
                normalObserved.firstFrame normalObserved.secondFrame) && ok
              ok := (← checkStatus
                s!"{armLabel} attested normal-window: status 200"
                200 normalObserved.response) && ok
              ok := (← checkEq
                s!"{armLabel} attested normal-window: regular fields match the fixture headers"
                (expectedFields pairs) normalObserved.response.fields) && ok
              ok := (← checkEqBytes
                s!"{armLabel} attested normal-window: parsed body equals the constructed fixture body"
                body200 normalObserved.response.body) && ok
              ok := (← checkFramesEq
                s!"{armLabel} attested normal-window: stream 1 response frames equal the expected sequence"
                expectedFrames (streamFramesFor normalObserved.frames 1)) && ok
              ok := (← checkEq
                s!"{armLabel} attested normal-window: the source is opened zero times"
                0 (countEntries normalObserved.sourceLog "open")) && ok
              ok := (← checkEq
                s!"{armLabel} attested normal-window: the attested source log is empty"
                (#[] : Array String) normalObserved.sourceLog) && ok
              match zeroObs? with
              | none => pure ()
              | some zeroObserved => do
                  ok := (← checkEq
                    s!"{armLabel} zero and normal windows: parsed statuses are equal"
                    normalObserved.response.status zeroObserved.response.status) && ok
                  ok := (← checkEq
                    s!"{armLabel} zero and normal windows: parsed regular fields are equal"
                    normalObserved.response.fields zeroObserved.response.fields) && ok
                  ok := (← checkEqBytes
                    s!"{armLabel} zero and normal windows: parsed bodies are equal"
                    normalObserved.response.body zeroObserved.response.body) && ok
                  ok := (← checkFramesEq
                    s!"{armLabel} zero and normal windows: stream 1 HEADERS frames are equal"
                    (responseHeaderFramesFor normalObserved.frames 1)
                    (responseHeaderFramesFor zeroObserved.frames 1)) && ok
                  ok := (← checkEqBytes
                    s!"{armLabel} zero and normal windows: stream 1 DATA payload bytes are equal"
                    (responseDataBytes normalObserved.frames 1)
                    (responseDataBytes zeroObserved.frames 1)) && ok

      -- generic mailbox zero-window control arm
      let genericLog ← IO.mkRef (#[] : Array String)
      let genericBodyResponse ← responseWithHeaders 200 pairs
        (some (scriptedSource (some 200) [.piece body200] none genericLog))
      let genericHandler : H2StreamingHandler Unit := fun _ request =>
        if request.head.path == "/body" then pure genericBodyResponse
        else if request.head.path == "/empty" then pure emptyResponse
        else throw (IO.userError s!"unexpected path {request.head.path}")
      match ← withMailboxRouteResult 1 genericHandler (fun _ => pure ()) options
          (fun port => zeroWindowClientWithSnapshot genericLog port) with
      | .error error => do
          reportFailure
            s!"{armLabel} generic zero-window: the mailbox route and client complete"
            (describeErrorText error)
          ok := false
      | .ok genericRun => do
          ok := (← checkRouteOutcomeOk
            s!"{armLabel} generic zero-window: the route returns .ok ()"
            genericRun.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{armLabel} generic zero-window: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            genericRun.announced?) && ok
          match genericRun.clientResult with
          | .error error => do
              reportFailure
                s!"{armLabel} generic zero-window: the mailbox route and client complete"
                (describeErrorText error)
              ok := false
          | .ok observed => do
              ok := (← checkH2Handshake s!"{armLabel} generic zero-window" options
                observed.firstFrame observed.secondFrame) && ok
              ok := (← checkFramesEq
                s!"{armLabel} generic zero-window: before WINDOW_UPDATE stream 1 has only the response HEADERS frame"
                #[head] (streamFramesFor observed.beforeFrames 1)) && ok
              ok := (← checkFramesEq
                s!"{armLabel} generic zero-window: the bodyless sibling stream 3 completes while stream 1 DATA is credit-blocked"
                #[emptyHead] (streamFramesFor observed.beforeFrames 3)) && ok
              ok := (← checkStatus
                s!"{armLabel} generic zero-window after WINDOW_UPDATE: status 200"
                200 observed.response) && ok
              ok := (← checkEq
                s!"{armLabel} generic zero-window after WINDOW_UPDATE: regular fields match the fixture headers"
                (expectedFields pairs) observed.response.fields) && ok
              ok := (← checkEqBytes
                s!"{armLabel} generic zero-window after WINDOW_UPDATE: parsed body equals the constructed fixture body"
                body200 observed.response.body) && ok
              ok := (← checkZeroWindowDualShape
                s!"{armLabel} generic zero-window after WINDOW_UPDATE"
                observed.frames 1 head body200) && ok
              ok := (← checkEq
                s!"{armLabel} generic zero-window: the source is opened exactly once"
                1 (countEntries observed.sourceLog "open")) && ok
              ok := (← checkEq
                s!"{armLabel} generic zero-window: source log matches the expected pull sequence"
                #["open", "piece:200", "end"] observed.sourceLog) && ok
              match zeroObs? with
              | none => pure ()
              | some zeroObserved => do
                  ok := (← checkResponseSemanticParity
                    s!"{armLabel} attested and generic zero-window"
                    zeroObserved.frames observed.frames 1
                    zeroObserved.response observed.response) && ok
                  ok := (← checkZeroWindowBeforeParity
                    s!"{armLabel} attested and generic zero-window"
                    zeroObserved.beforeFrames observed.beforeFrames 1) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP18 — attested-mailbox-headonly-bodyless -/

def runAttestedMailboxHeadOnlyBodyless : IO Bool := do
  let label := "H2FP18 attested-mailbox-headonly-bodyless"
  try
    let body200 := bytesOfSize 200 11
    let pairs200 : Array (String × String) := #[("Content-Length", "200")]
    let pairsHead : Array (String × String) := #[("X-Check", "headonly")]
    let optionCases : Array (String × H2Options) :=
      #[("default", mailboxOptions false), ("opt-in", mailboxOptions true)]
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let armLabel := s!"{label} {optionLabel}"
      let headRequest : RequestSpec :=
        { streamId := 1, method := "HEAD", scheme := "http", authority := "h2.mailbox",
          path := "/head" }
      let getRequest : RequestSpec :=
        { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
          path := "/get" }
      let headExpected ← expectedHeadForPairs 1 200 pairs200 true

      let headLogRun ← executeMailbox headRequest options
        (fun log => responseWithHeaders 200 pairs200
          (some (attestedLoggingSource body200 log)))
      let mut headOk := (← checkMailboxRunStandard
        s!"{armLabel} HEAD attested-logging" options headLogRun)
      match headLogRun.observed? with
      | none => headOk := false
      | some observed => do
          headOk := (← checkExchange s!"{armLabel} HEAD attested-logging" pairs200
            ByteArray.empty #[headExpected] (#[] : Array String) false observed) && headOk
          headOk := (← checkEq
            s!"{armLabel} HEAD attested-logging: the source is opened zero times"
            0 (countEntries headLogRun.log "open")) && headOk

      let headThrowRun ← executeMailbox headRequest options
        (fun log => responseWithHeaders 200 pairs200
          (some (attestedThrowingSource body200 log)))
      let mut headThrowOk := (← checkMailboxRunStandard
        s!"{armLabel} HEAD attested-throwing" options headThrowRun)
      match headThrowRun.observed? with
      | none => headThrowOk := false
      | some observed => do
          headThrowOk := (← checkExchange s!"{armLabel} HEAD attested-throwing" pairs200
            ByteArray.empty #[headExpected] (#[] : Array String) false observed) && headThrowOk
          headThrowOk := (← checkEq
            s!"{armLabel} HEAD attested-throwing: the source is opened zero times"
            0 (countEntries headThrowRun.log "open")) && headThrowOk

      let mut statusOk := true
      let statusCases : Array (String × Nat) :=
        #[("204", 204), ("205", 205), ("304", 304)]
      for statusCase in statusCases do
        let statusLabel := statusCase.1
        let statusCode := statusCase.2
        let statusExpected ← expectedHeadForPairs 1 statusCode pairsHead true
        let statusRun ← executeMailbox getRequest options
          (fun log => responseWithHeaders statusCode pairsHead
            (some (attestedLoggingSource body200 log)))
        let mut oneOk := (← checkMailboxRunStandard
          s!"{armLabel} status {statusLabel} attested-logging" options statusRun)
        match statusRun.observed? with
        | none => oneOk := false
        | some observed => do
            oneOk := (← checkStatus
              s!"{armLabel} status {statusLabel}: status {statusCode}"
              statusCode observed.response) && oneOk
            oneOk := (← checkEq
              s!"{armLabel} status {statusLabel}: regular fields match the fixture headers"
              (expectedFields pairsHead) observed.response.fields) && oneOk
            oneOk := (← checkEqBytes
              s!"{armLabel} status {statusLabel}: parsed body is empty"
              ByteArray.empty observed.response.body) && oneOk
            oneOk := (← checkFramesEq
              s!"{armLabel} status {statusLabel}: response frames equal the expected sequence"
              #[statusExpected] (responseFramesFor observed.frames 1)) && oneOk
            oneOk := (← checkEq
              s!"{armLabel} status {statusLabel}: the source is opened zero times"
              0 (countEntries statusRun.log "open")) && oneOk
        statusOk := oneOk && statusOk

      let bodylessHead ← expectedHeadForPairs 1 200 pairsHead true
      let bodylessRun ← executeMailbox getRequest options
        (fun _log => responseWithHeaders 200 pairsHead none)
      let mut bodylessOk := (← checkMailboxRunStandard
        s!"{armLabel} bodyless" options bodylessRun)
      match bodylessRun.observed? with
      | none => bodylessOk := false
      | some observed => do
          bodylessOk := (← checkStatus s!"{armLabel} bodyless: status 200"
            200 observed.response) && bodylessOk
          bodylessOk := (← checkEq
            s!"{armLabel} bodyless: regular fields match the fixture headers"
            (expectedFields pairsHead) observed.response.fields) && bodylessOk
          bodylessOk := (← checkEqBytes s!"{armLabel} bodyless: parsed body is empty"
            ByteArray.empty observed.response.body) && bodylessOk
          bodylessOk := (← checkFramesEq
            s!"{armLabel} bodyless: response frames equal the expected sequence"
            #[bodylessHead] (responseFramesFor observed.frames 1)) && bodylessOk

      let (pairedOk, _) ← runMailboxAttestedLoggingParity
        s!"{armLabel} paired-GET" getRequest options pairs200 body200
      ok := headOk && headThrowOk && statusOk && bodylessOk && pairedOk && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP19 — attested-mailbox-reset-failures -/

def streamFailuresOf (failures : Array FailureObservation) : Array FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream streamId detail => some (.stream streamId detail)
    | .connection _ => none

def connectionFailuresOf (failures : Array FailureObservation) :
    Array FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream _ _ => none
    | .connection detail => some (.connection detail)

def overflowingDataFrames (window maxFrame : Nat) (streamId : UInt32) : Array Frame :=
  Id.run do
    let total := window + 1
    let mut frames : Array Frame := #[]
    let mut remaining := total
    let mut index := 0
    while remaining > 0 do
      let chunk := Nat.min maxFrame remaining
      frames := frames.push (dataFrame streamId (bytesOfSize chunk index) false none)
      remaining := remaining - chunk
      index := index + 1
    return frames

structure ServerFailureReplay where
  stateBefore : Http.H2.Server.State
  error : Http.H2.Server.ServerError

partial def replayUntilFailure (state : Http.H2.Server.State)
    (frames : List Frame) : Option ServerFailureReplay :=
  match frames with
  | [] => none
  | frame :: rest =>
      match Http.H2.Server.step state (.frame frame) with
      | .error error => some { stateBefore := state, error := error }
      | .ok (next, _) => replayUntilFailure next rest

def deriveServerFailure (options : H2Options) (frames : Array Frame) :
    Option ServerFailureReplay :=
  replayUntilFailure
    (Http.H2.Server.initialState options.serverSettings
      ({} : Http.H2.Server.ClientSettings)) frames.toList

def mailboxPreResponseFailureMessage : String :=
  "mailbox handler failure before any response byte"

def runMailboxPreResponseFailure (label : String) (options : H2Options)
    (pairs : Array (String × String)) (body200 : ByteArray) : IO Bool := do
  try
    let fixedHead ← expectedHeadForPairs 3 200 pairs false
    let expectedFrames : Array Frame :=
      #[fixedHead, dataFrame 3 body200 false, dataFrame 3 ByteArray.empty true]
    let fixedLog ← IO.mkRef (#[] : Array String)
    let fixedResponse ← responseWithHeaders 200 pairs
      (some (attestedLoggingSource body200 fixedLog))
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let handler : H2StreamingHandler Unit := fun _ request => do
      if request.head.path == "/fails" then
        throw (IO.userError mailboxPreResponseFailureMessage)
      else if request.head.path == "/fixed" then
        pure fixedResponse
      else
        throw (IO.userError s!"unexpected path {request.head.path}")
    match ← withH2RouteObservingFailures 1 handler failures options
        (fun port => preResponseClient fixedLog failures port) with
    | .error error => do
        reportFailure s!"{label}: the mailbox route and client complete"
          s!"the route or client failed: {error}"
        pure false
    | .ok observed => do
        let mut ok := true
        reportPass s!"{label}: the route returns .ok () and serves the exchange"
        ok := (← checkH2Handshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: failed stream 1 writes only RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 1 2] (streamFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: failed stream 1 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 1)) && ok
        ok := (← checkStatus s!"{label} follow-up stream 3: status 200"
          200 observed.responseFollowup) && ok
        ok := (← checkEq
          s!"{label} follow-up stream 3: regular fields match the fixture headers"
          (expectedFields pairs) observed.responseFollowup.fields) && ok
        ok := (← checkEqBytes
          s!"{label} follow-up stream 3: parsed body equals the constructed fixture body"
          body200 observed.responseFollowup.body) && ok
        ok := (← checkFramesEq
          s!"{label} follow-up stream 3: response frames equal the expected sequence"
          expectedFrames (responseFramesFor observed.frames 3)) && ok
        ok := (← checkEq
          s!"{label}: the attested follow-up source is opened zero times"
          0 (countEntries observed.followupLog "open")) && ok
        ok := (← checkEq s!"{label}: the attested follow-up source log is empty"
          (#[] : Array String) observed.followupLog) && ok
        let failureRow := FailureObservation.stream 1
          (toString (IO.userError mailboxPreResponseFailureMessage))
        ok := (← checkEq
          s!"{label}: before close the failure register records exactly the stream 1 failure"
          #[failureRow] observed.preCloseFailures) && ok
        let afterFailures ← snapshotFailures failures
        ok := (← checkEq
          s!"{label}: after the route returns the failure register records the stream failure then the clean-close connection failure"
          #[failureRow, FailureObservation.connection cleanCloseDetail] afterFailures) && ok
        let genericLog ← IO.mkRef (#[] : Array String)
        let genericResponse ← responseWithHeaders 200 pairs
          (some (scriptedSource (some 200) [.piece body200] none genericLog))
        let genericFailures ← Std.Mutex.new (#[] : Array FailureObservation)
        let genericHandler : H2StreamingHandler Unit := fun _ request => do
          if request.head.path == "/fails" then
            throw (IO.userError mailboxPreResponseFailureMessage)
          else if request.head.path == "/fixed" then
            pure genericResponse
          else
            throw (IO.userError s!"unexpected path {request.head.path}")
        match ← withH2RouteObservingFailures 1 genericHandler genericFailures options
            (fun port => preResponseClient genericLog genericFailures port) with
        | .error error => do
            reportFailure s!"{label} generic: the mailbox route and client complete"
              s!"the route or client failed: {error}"
            ok := false
        | .ok genericObserved => do
            ok := (← checkEq s!"{label} generic: the source is opened exactly once"
              1 (countEntries genericObserved.followupLog "open")) && ok
            ok := (← checkSourceLog s!"{label} generic follow-up"
              #["open", "piece:200", "end"] genericObserved.followupLog) && ok
            ok := (← checkWireParity s!"{label}: attested and generic follow-up parity"
              3 observed.frames observed.responseFollowup
              genericObserved.frames genericObserved.responseFollowup) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runMailboxPolicyFailure (label : String) (options : H2Options)
    (pairs : Array (String × String)) (body200 : ByteArray) : IO Bool := do
  try
    let body1 := bytesOfSize 1 5
    let followHead ← expectedHeadForPairs 5 200 pairs false
    let expectedFrames : Array Frame :=
      #[followHead, dataFrame 5 body200 false, dataFrame 5 ByteArray.empty true]
    let invalidLog ← IO.mkRef (#[] : Array String)
    let informationalLog ← IO.mkRef (#[] : Array String)
    let fixedLog ← IO.mkRef (#[] : Array String)
    let invalidResponse ← responseWithHeaders 99 #[]
      (some (attestedLoggingSource body1 invalidLog))
    let informationalResponse ← responseWithHeaders 100 #[]
      (some (attestedLoggingSource body1 informationalLog))
    let fixedResponse ← responseWithHeaders 200 pairs
      (some (attestedLoggingSource body200 fixedLog))
    let register ← Std.Mutex.new (#[] : Array HandlerEvent)
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let handler : H2StreamingHandler Unit := fun _ request => do
      eio (recordHandlerStart register request.streamId request.head.path)
      if request.head.path == "/invalid" then
        pure invalidResponse
      else if request.head.path == "/informational" then
        pure informationalResponse
      else if request.head.path == "/fixed" then do
        eio (recordHandlerComplete register request.streamId request.head.path)
        pure fixedResponse
      else
        throw (IO.userError s!"unexpected path {request.head.path}")
    match ← withH2RouteObservingFailures 1 handler failures options
        (fun port => policyClient fixedLog failures port) with
    | .error error => do
        reportFailure s!"{label}: the mailbox route and client complete"
          s!"the route or client failed: {error}"
        pure false
    | .ok observed => do
        let mut ok := true
        reportPass s!"{label}: the route returns .ok () and serves the exchange"
        ok := (← checkH2Handshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: invalid status stream 1 writes only RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 1 2] (streamFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: informational status stream 3 writes only RST_STREAM carrying INTERNAL_ERROR"
          #[rstStreamFrame 3 2] (streamFramesFor observed.frames 3)) && ok
        ok := (← checkFramesEq
          s!"{label}: invalid status stream 1 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: informational status stream 3 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 3)) && ok
        let invalidLogSnapshot ← invalidLog.get
        let informationalLogSnapshot ← informationalLog.get
        ok := (← checkEq
          s!"{label}: the invalid-status attested source log is empty"
          (#[] : Array String) invalidLogSnapshot) && ok
        ok := (← checkEq
          s!"{label}: the invalid-status attested source is opened zero times"
          0 (countEntries invalidLogSnapshot "open")) && ok
        ok := (← checkEq
          s!"{label}: the informational-status attested source log is empty"
          (#[] : Array String) informationalLogSnapshot) && ok
        ok := (← checkEq
          s!"{label}: the informational-status attested source is opened zero times"
          0 (countEntries informationalLogSnapshot "open")) && ok
        ok := (← checkStatus s!"{label} follow-up stream 5: status 200"
          200 observed.responseFollowup) && ok
        ok := (← checkEq
          s!"{label} follow-up stream 5: regular fields match the fixture headers"
          (expectedFields pairs) observed.responseFollowup.fields) && ok
        ok := (← checkEqBytes
          s!"{label} follow-up stream 5: parsed body equals the constructed fixture body"
          body200 observed.responseFollowup.body) && ok
        ok := (← checkFramesEq
          s!"{label} follow-up stream 5: response frames equal the expected sequence"
          expectedFrames (responseFramesFor observed.frames 5)) && ok
        ok := (← checkEq
          s!"{label}: the attested follow-up stream 5 source is opened zero times"
          0 (countEntries observed.followupLog "open")) && ok
        ok := (← checkEq s!"{label}: the attested follow-up stream 5 source log is empty"
          (#[] : Array String) observed.followupLog) && ok
        let expectedPreClose : Array FailureObservation := #[
          FailureObservation.stream 1
            "the response status 99 is outside 100 through 999",
          FailureObservation.stream 3
            "the response status 100 is informational; this route writes one final response"]
        ok := (← checkEq
          s!"{label}: before close the failure register records exactly the two policy failures"
          expectedPreClose observed.preCloseFailures) && ok
        let afterFailures ← snapshotFailures failures
        ok := (← checkEq
          s!"{label}: after the route returns the failure register appends the clean-close connection failure"
          (expectedPreClose.push (FailureObservation.connection cleanCloseDetail))
          afterFailures) && ok
        let events ← snapshotHandlerEvents register
        let expectedEvents : Array HandlerEvent := #[
          { streamId := 1, path := "/invalid", phase := .started },
          { streamId := 3, path := "/informational", phase := .started },
          { streamId := 5, path := "/fixed", phase := .started },
          { streamId := 5, path := "/fixed", phase := .completed }]
        ok := (← checkEq
          s!"{label}: handler register shows streams 1 and 3 started not completed and stream 5 started and completed"
          expectedEvents events) && ok
        let genericLog ← IO.mkRef (#[] : Array String)
        let genericInvalidLog ← IO.mkRef (#[] : Array String)
        let genericInformationalLog ← IO.mkRef (#[] : Array String)
        let genericInvalidResponse ← responseWithHeaders 99 #[]
          (some (scriptedSource (some 1) [.piece body1] none genericInvalidLog))
        let genericInformationalResponse ← responseWithHeaders 100 #[]
          (some (scriptedSource (some 1) [.piece body1] none genericInformationalLog))
        let genericFixedResponse ← responseWithHeaders 200 pairs
          (some (scriptedSource (some 200) [.piece body200] none genericLog))
        let genericFailures ← Std.Mutex.new (#[] : Array FailureObservation)
        let genericHandler : H2StreamingHandler Unit := fun _ request => do
          if request.head.path == "/invalid" then
            pure genericInvalidResponse
          else if request.head.path == "/informational" then
            pure genericInformationalResponse
          else if request.head.path == "/fixed" then
            pure genericFixedResponse
          else
            throw (IO.userError s!"unexpected path {request.head.path}")
        match ← withH2RouteObservingFailures 1 genericHandler genericFailures options
            (fun port => policyClient genericLog genericFailures port) with
        | .error error => do
            reportFailure s!"{label} generic: the mailbox route and client complete"
              s!"the route or client failed: {error}"
            ok := false
        | .ok genericObserved => do
            ok := (← checkEq s!"{label} generic: the source is opened exactly once"
              1 (countEntries genericObserved.followupLog "open")) && ok
            ok := (← checkSourceLog s!"{label} generic follow-up"
              #["open", "piece:200", "end"] genericObserved.followupLog) && ok
            ok := (← checkWireParity s!"{label}: attested and generic follow-up parity"
              5 observed.frames observed.responseFollowup
              genericObserved.frames genericObserved.responseFollowup) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure ZeroWindowResetObservations where
  firstFrame : Frame
  secondFrame : Frame
  headFrame : Frame
  siblingResponse : WireResponse
  frames : Array Frame
  sourceLog : Array String

def zeroWindowPostHeadResetClient (sourceLog : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ZeroWindowResetObservations := do
  let peer ← PeerClient.connect port
  let settings : Array Http.H2.Codec.Settings.Setting :=
    #[{ id := .enablePush, value := 0 }, { id := .initialWindowSize, value := 0 }]
  let (firstFrame, secondFrame) ← performHandshake peer settings
  let bodyRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
      path := "/body" }
  let emptyRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.mailbox",
      path := "/empty" }
  peer.sendFrames #[bodyRequest.frame true]
  let headFrame ← peer.nextFrame
  peer.sendFrames #[rstStreamFrame 1 8, windowUpdateFrame 1 200, emptyRequest.frame true]
  let siblingResponse ← readResponse peer 3
  let frames ← eio peer.log.get
  let sourceLogSnapshot ← eio sourceLog.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, headFrame := headFrame,
         siblingResponse := siblingResponse, frames := frames, sourceLog := sourceLogSnapshot }

def runMailboxPostHeadReset (label : String) (options : H2Options)
    (body200 : ByteArray) (pairs : Array (String × String)) : IO Bool := do
  try
    let head ← expectedHeadForPairs 1 200 pairs false
    let emptyHead3 ← expectedHeadForPairs 3 200 (#[] : Array (String × String)) true
    let emptyResponse : Http.Server.Response :=
      { status := { code := 200 }, headers := #[], body := none }
    let mut ok := true
    let mut attestObs? : Option ZeroWindowResetObservations := none

    let attestLog ← IO.mkRef (#[] : Array String)
    let attestBodyResponse ← responseWithHeaders 200 pairs
      (some (attestedLoggingSource body200 attestLog))
    let attestHandler : H2StreamingHandler Unit := fun _ request =>
      if request.head.path == "/body" then pure attestBodyResponse
      else if request.head.path == "/empty" then pure emptyResponse
      else throw (IO.userError s!"unexpected path {request.head.path}")
    match ← withMailboxRouteResult 1 attestHandler (fun _ => pure ()) options
        (fun port => zeroWindowPostHeadResetClient attestLog port) with
    | .error error => do
        reportFailure s!"{label} attested: the mailbox route and client complete"
          (describeErrorText error)
        ok := false
    | .ok attestRoute => do
        ok := (← checkRouteOutcomeOk s!"{label} attested: the route returns .ok ()"
          attestRoute.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label} attested: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          attestRoute.announced?) && ok
        match attestRoute.clientResult with
        | .error error => do
            reportFailure s!"{label} attested: the mailbox route and client complete"
              (describeErrorText error)
            ok := false
        | .ok observed => do
            attestObs? := some observed
            ok := (← checkH2Handshake s!"{label} attested" options
              observed.firstFrame observed.secondFrame) && ok
            ok := (← checkFramesEq
              s!"{label} attested: the observed stream 1 HEADERS frame is the response head"
              #[head] #[observed.headFrame]) && ok
            ok := (← checkFramesEq
              s!"{label} attested: after RST_STREAM and WINDOW_UPDATE stream 1 has only the observed HEADERS frame"
              #[observed.headFrame] (streamFramesFor observed.frames 1)) && ok
            ok := (← checkFramesEq
              s!"{label} attested: sibling stream 3 bodyless response frames complete"
              #[emptyHead3] (responseFramesFor observed.frames 3)) && ok
            ok := (← checkStatus s!"{label} attested: sibling stream 3 status 200"
              200 observed.siblingResponse) && ok
            ok := (← checkEq
              s!"{label} attested: the attested source is opened zero times"
              0 (countEntries observed.sourceLog "open")) && ok
            ok := (← checkEq s!"{label} attested: the attested source log is empty"
              (#[] : Array String) observed.sourceLog) && ok

    let genericLog ← IO.mkRef (#[] : Array String)
    let genericBodyResponse ← responseWithHeaders 200 pairs
      (some (scriptedSource (some 200) [.piece body200] none genericLog))
    let genericHandler : H2StreamingHandler Unit := fun _ request =>
      if request.head.path == "/body" then pure genericBodyResponse
      else if request.head.path == "/empty" then pure emptyResponse
      else throw (IO.userError s!"unexpected path {request.head.path}")
    match ← withMailboxRouteResult 1 genericHandler (fun _ => pure ()) options
        (fun port => zeroWindowPostHeadResetClient genericLog port) with
    | .error error => do
        reportFailure s!"{label} generic: the mailbox route and client complete"
          (describeErrorText error)
        ok := false
    | .ok genericRoute => do
        ok := (← checkRouteOutcomeOk s!"{label} generic: the route returns .ok ()"
          genericRoute.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label} generic: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          genericRoute.announced?) && ok
        match genericRoute.clientResult with
        | .error error => do
            reportFailure s!"{label} generic: the mailbox route and client complete"
              (describeErrorText error)
            ok := false
        | .ok observed => do
            ok := (← checkH2Handshake s!"{label} generic" options
              observed.firstFrame observed.secondFrame) && ok
            ok := (← checkFramesEq
              s!"{label} generic: the observed stream 1 HEADERS frame is the response head"
              #[head] #[observed.headFrame]) && ok
            ok := (← checkFramesEq
              s!"{label} generic: after RST_STREAM and WINDOW_UPDATE stream 1 has only the observed HEADERS frame"
              #[observed.headFrame] (streamFramesFor observed.frames 1)) && ok
            ok := (← checkFramesEq
              s!"{label} generic: sibling stream 3 bodyless response frames complete"
              #[emptyHead3] (responseFramesFor observed.frames 3)) && ok
            ok := (← checkStatus s!"{label} generic: sibling stream 3 status 200"
              200 observed.siblingResponse) && ok
            ok := (← checkEq
              s!"{label} generic: the source is opened exactly once"
              1 (countEntries observed.sourceLog "open")) && ok
            match attestObs? with
            | none => pure ()
            | some attestObserved => do
                ok := (← checkFramesEq
                  s!"{label}: attested and generic stream 1 frames are equal"
                  (streamFramesFor attestObserved.frames 1)
                  (streamFramesFor observed.frames 1)) && ok
                ok := (← checkFramesEq
                  s!"{label}: attested and generic sibling stream 3 frames are equal"
                  (responseFramesFor attestObserved.frames 3)
                  (responseFramesFor observed.frames 3)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure PreResponseResetObservations where
  firstFrame : Frame
  secondFrame : Frame
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def preResponseResetClient (sourceLog : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error PreResponseResetObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  let resetRequest : RequestSpec :=
    { streamId := 1, method := "POST", scheme := "http", authority := "h2.mailbox",
      path := "/reset" }
  let siblingRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.mailbox",
      path := "/sibling" }
  peer.sendFrames #[resetRequest.frame false, rstStreamFrame 1 8, siblingRequest.frame true]
  let response ← readResponse peer 3
  let frames ← eio peer.log.get
  let sourceLogSnapshot ← eio sourceLog.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, response := response,
         frames := frames, sourceLog := sourceLogSnapshot }

def runMailboxPreResponseReset (label : String) (options : H2Options)
    (pairs : Array (String × String)) (body200 : ByteArray) : IO Bool := do
  try
    let head3 ← expectedHeadForPairs 3 200 pairs false
    let expectedFrames : Array Frame :=
      #[head3, dataFrame 3 body200 false, dataFrame 3 ByteArray.empty true]
    let emptyResponse : Http.Server.Response :=
      { status := { code := 200 }, headers := #[], body := none }
    let mut ok := true

    let attestLog ← IO.mkRef (#[] : Array String)
    let attestResponse ← responseWithHeaders 200 pairs
      (some (attestedLoggingSource body200 attestLog))
    let attestHandler : H2StreamingHandler Unit := fun _ request =>
      if request.head.path == "/sibling" then pure attestResponse
      else pure emptyResponse
    match ← withMailboxRouteResult 1 attestHandler (fun _ => pure ()) options
        (fun port => preResponseResetClient attestLog port) with
    | .error error => do
        reportFailure s!"{label} attested: the mailbox route and client complete"
          (describeErrorText error)
        ok := false
    | .ok attestRoute => do
        ok := (← checkRouteOutcomeOk s!"{label} attested: the route returns .ok ()"
          attestRoute.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label} attested: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          attestRoute.announced?) && ok
        match attestRoute.clientResult with
        | .error error => do
            reportFailure s!"{label} attested: the mailbox route and client complete"
              (describeErrorText error)
            ok := false
        | .ok observed => do
            ok := (← checkH2Handshake s!"{label} attested" options
              observed.firstFrame observed.secondFrame) && ok
            ok := (← checkFramesEq
              s!"{label} attested: reset stream 1 has no response frames"
              (#[] : Array Frame) (responseFramesFor observed.frames 1)) && ok
            ok := (← checkFramesEq
              s!"{label} attested: reset stream 1 has no stream frames"
              (#[] : Array Frame) (streamFramesFor observed.frames 1)) && ok
            ok := (← checkStatus s!"{label} attested: sibling stream 3 status 200"
              200 observed.response) && ok
            ok := (← checkEq
              s!"{label} attested: sibling stream 3 regular fields match the fixture headers"
              (expectedFields pairs) observed.response.fields) && ok
            ok := (← checkEqBytes s!"{label} attested: sibling stream 3 body equals the attested body"
              body200 observed.response.body) && ok
            ok := (← checkFramesEq
              s!"{label} attested: sibling stream 3 response frames equal the expected sequence"
              expectedFrames (responseFramesFor observed.frames 3)) && ok
            ok := (← checkEq
              s!"{label} attested: the sibling attested source is opened zero times"
              0 (countEntries observed.sourceLog "open")) && ok
            ok := (← checkEq s!"{label} attested: the sibling attested source log is empty"
              (#[] : Array String) observed.sourceLog) && ok

    let genericLog ← IO.mkRef (#[] : Array String)
    let genericResponse ← responseWithHeaders 200 pairs
      (some (scriptedSource (some 200) [.piece body200] none genericLog))
    let genericHandler : H2StreamingHandler Unit := fun _ request =>
      if request.head.path == "/sibling" then pure genericResponse
      else pure emptyResponse
    match ← withMailboxRouteResult 1 genericHandler (fun _ => pure ()) options
        (fun port => preResponseResetClient genericLog port) with
    | .error error => do
        reportFailure s!"{label} generic: the mailbox route and client complete"
          (describeErrorText error)
        ok := false
    | .ok genericRoute => do
        ok := (← checkRouteOutcomeOk s!"{label} generic: the route returns .ok ()"
          genericRoute.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label} generic: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          genericRoute.announced?) && ok
        match genericRoute.clientResult with
        | .error error => do
            reportFailure s!"{label} generic: the mailbox route and client complete"
              (describeErrorText error)
            ok := false
        | .ok observed => do
            ok := (← checkH2Handshake s!"{label} generic" options
              observed.firstFrame observed.secondFrame) && ok
            ok := (← checkFramesEq
              s!"{label} generic: reset stream 1 has no response frames"
              (#[] : Array Frame) (responseFramesFor observed.frames 1)) && ok
            ok := (← checkFramesEq
              s!"{label} generic: reset stream 1 has no stream frames"
              (#[] : Array Frame) (streamFramesFor observed.frames 1)) && ok
            ok := (← checkEq s!"{label} generic: the source is opened exactly once"
              1 (countEntries observed.sourceLog "open")) && ok
            ok := (← checkSourceLog s!"{label} generic"
              #["open", "piece:200", "end"] observed.sourceLog) && ok
            ok := (← checkStatus s!"{label} generic: sibling stream 3 status 200"
              200 observed.response) && ok
            ok := (← checkEq
              s!"{label} generic: sibling stream 3 regular fields match the fixture headers"
              (expectedFields pairs) observed.response.fields) && ok
            ok := (← checkEqBytes s!"{label} generic: sibling stream 3 body equals the attested body"
              body200 observed.response.body) && ok
            ok := (← checkFramesEq
              s!"{label} generic: sibling stream 3 response frames equal the expected sequence"
              expectedFrames (responseFramesFor observed.frames 3)) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure MailboxRefusalObservations where
  firstFrame : Frame
  secondFrame : Frame
  frames : Array Frame
  leftover : ByteArray
  preCloseFailures : Array FailureObservation

def mailboxRefusalClient (gate : Gate)
    (failures : Std.Mutex (Array FailureObservation))
    (requestFrames : Array Frame) (port : Nat) :
    LeanIn.Task.EAsync IO.Error MailboxRefusalObservations := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let firstFrame ← peer.nextFrame
  let secondFrame ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames requestFrames
  let (frames, leftover) ← collectFramesUntilClose peer
  let preCloseFailures ← eio (snapshotFailures failures)
  eio (Gate.release gate)
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, frames := frames,
         leftover := leftover, preCloseFailures := preCloseFailures }

def runMailboxConnectionRefusal (label : String) (options : H2Options)
    (body200 : ByteArray) (pairs : Array (String × String)) : IO Bool := do
  try
    let activeOne : RequestSpec :=
      { streamId := 1, method := "POST", scheme := "http", authority := "h2.mailbox",
        path := "/active-one" }
    let activeThree : RequestSpec :=
      { streamId := 3, method := "GET", scheme := "http", authority := "h2.mailbox",
        path := "/active-three" }
    let requestFrames : Array Frame :=
      #[activeOne.frame false, activeThree.frame true]
        ++ overflowingDataFrames options.serverSettings.initialWindowSize
            options.serverSettings.maxFrameSize activeOne.streamId
    let gate ← Gate.new
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let logOne ← IO.mkRef (#[] : Array String)
    let logThree ← IO.mkRef (#[] : Array String)
    let responseOne ← responseWithHeaders 200 pairs
      (some (attestedLoggingSource body200 logOne))
    let responseThree ← responseWithHeaders 200 pairs
      (some (attestedLoggingSource body200 logThree))
    let handler : H2StreamingHandler Unit := fun _ request => do
      if request.head.path == "/active-one" then do
        Gate.wait gate
        pure responseOne
      else if request.head.path == "/active-three" then do
        Gate.wait gate
        pure responseThree
      else
        throw (IO.userError s!"unexpected path {request.head.path}")
    match ← withH2RouteObservingFailures 1 handler failures options
        (fun port => mailboxRefusalClient gate failures requestFrames port) with
    | .error error => do
        reportFailure s!"{label}: the mailbox route and client complete"
          s!"the route or client failed: {error}"
        pure false
    | .ok observed => do
        let mut ok := true
        reportPass s!"{label}: the route returns .ok () and serves the exchange"
        ok := (← checkH2Handshake label options
          observed.firstFrame observed.secondFrame) && ok
        let goAways := goAwayFramesOf observed.frames
        ok := (← checkEq s!"{label}: exactly one GOAWAY frame is written"
          1 goAways.size) && ok
        let lastType := observed.frames.toList.getLast?.map fun frame => frame.frameType
        ok := (← checkTrue
          s!"{label}: the GOAWAY frame is the last frame observed before close"
          (goAways.size == 1 && lastType == some .goAway)) && ok
        match goAways[0]? with
        | none => pure ()
        | some goAway => do
            ok := (← checkTrue
              s!"{label}: the GOAWAY targets stream 0 with the fixed 8-octet payload"
              (goAway.streamId == 0 && goAway.payload.size == 8)) && ok
            if goAway.payload.size >= 8 then do
              let lastStreamId := Http.H2.readUInt32 goAway.payload 0
              let errorCode := Http.H2.readUInt32 goAway.payload 4
              ok := (← checkEq
                s!"{label}: the GOAWAY last-stream identifier is the highest client stream opened"
                3 lastStreamId) && ok
              ok := (← checkEq
                s!"{label}: the GOAWAY carries the flow-control error code"
                3 errorCode) && ok
        ok := (← checkFramesEq
          s!"{label}: active stream 1 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: active stream 3 writes no HEADERS or DATA response frames"
          (#[] : Array Frame) (responseFramesFor observed.frames 3)) && ok
        match deriveServerFailure options requestFrames with
        | none => do
            reportFailure s!"{label}: the pure core refuses the scripted connection frames"
              "replaying the constructed frames on the public Server core produced no refusal"
            ok := false
        | some replay => do
            let error := replay.error
            let (_, outcomes) := Http.H2.Server.failAll replay.stateBefore error
            let expectedStreamFailures := outcomes.filterMap fun entry =>
              match entry.2 with
              | .error streamError =>
                  some (FailureObservation.stream entry.1 (reprStr streamError))
              | .ok () => none
            ok := (← checkTrue
              s!"{label}: both constructed streams are active at failure time"
              (outcomes.size == 2 &&
                outcomes.all fun entry => entry.1 == 1 || entry.1 == 3)) && ok
            ok := (← checkEq
              s!"{label}: the callback receives one stream-scoped outcome per active stream from failAll"
              expectedStreamFailures (streamFailuresOf observed.preCloseFailures)) && ok
            ok := (← checkEq
              s!"{label}: the callback receives one connection-scoped failure with the typed detail"
              #[FailureObservation.connection (reprStr error)]
              (connectionFailuresOf observed.preCloseFailures)) && ok
            ok := (← checkEq
              s!"{label}: the callback observes every failure exactly once and nothing else"
              (expectedStreamFailures.size + 1) observed.preCloseFailures.size) && ok
        let logOneSnapshot ← logOne.get
        let logThreeSnapshot ← logThree.get
        ok := (← checkEq
          s!"{label}: the active-one attested source log is empty"
          (#[] : Array String) logOneSnapshot) && ok
        ok := (← checkEq
          s!"{label}: the active-three attested source log is empty"
          (#[] : Array String) logThreeSnapshot) && ok
        ok := (← checkEq
          s!"{label}: the active-one attested source is opened zero times"
          0 (countEntries logOneSnapshot "open")) && ok
        ok := (← checkEq
          s!"{label}: the active-three attested source is opened zero times"
          0 (countEntries logThreeSnapshot "open")) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

structure TolerantFailureObservations where
  firstFrame : Frame
  secondFrame : Frame
  frames : Array Frame
  response? : Option WireResponse
  parseError? : Option String
  preCloseFailures : Array FailureObservation
  sourceLog : Array String

def tolerantMailboxFailureClient (request : RequestSpec)
    (failures : Std.Mutex (Array FailureObservation))
    (sourceLog : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error TolerantFailureObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let (build, parseError?) ← readTolerant peer request.streamId ({ } : ResponseBuild)
  let frames ← eio peer.log.get
  let preCloseFailures ← eio (snapshotFailures failures)
  let sourceLogSnapshot ← eio sourceLog.get
  let response? : Option WireResponse :=
    if build.complete then
      some { status := build.status, fields := build.fields, body := build.body,
             trailers := build.trailers }
    else none
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, frames := frames,
         response? := response?, parseError? := parseError?,
         preCloseFailures := preCloseFailures, sourceLog := sourceLogSnapshot }

def runMailboxThrowingAttestedFailures (label : String) (options : H2Options)
    (pairs : Array (String × String)) (body200 : ByteArray)
    (attestedControl? : Option Exchange) : IO Bool := do
  try
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
        path := "/fixed" }
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (attestedThrowingSource body200 log))
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    match ← withH2RouteObservingFailures 1 (responseHandler response) failures options
        (fun port => tolerantMailboxFailureClient request failures log port) with
    | .error error => do
        reportFailure s!"{label}: the mailbox route and client complete"
          s!"the route or client failed: {error}"
        pure false
    | .ok observed => do
        let mut ok := true
        reportPass s!"{label}: the route returns .ok () and serves the exchange"
        ok := (← checkH2Handshake label options
          observed.firstFrame observed.secondFrame) && ok
        let tolerant : TolerantObservations :=
          { firstFrame := observed.firstFrame, secondFrame := observed.secondFrame,
            frames := observed.frames, response? := observed.response?,
            parseError? := observed.parseError? }
        ok := (← checkTolerantAttested s!"{label} throwing" pairs body200 expectedFrames
          tolerant) && ok
        ok := (← checkEq s!"{label}: the attested source is opened zero times"
          0 (countEntries observed.sourceLog "open")) && ok
        ok := (← checkEq s!"{label}: the attested source log is empty"
          (#[] : Array String) observed.sourceLog) && ok
        ok := (← checkEq s!"{label}: before close the failure register is empty"
          (#[] : Array FailureObservation) observed.preCloseFailures) && ok
        let afterFailures ← snapshotFailures failures
        ok := (← checkEq
          s!"{label}: after the route returns the failure register records exactly the clean-close connection failure"
          #[FailureObservation.connection cleanCloseDetail] afterFailures) && ok
        match attestedControl?, observed.response? with
        | some control, some response => do
            ok := (← checkWireParity
              s!"{label}: response matches the attested logging control"
              1 control.frames control.response observed.frames response) && ok
        | some _, none => do
            reportFailure s!"{label}: response matches the attested logging control"
              "no complete response observed"
            ok := false
        | none, _ => pure ()
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runAttestedMailboxResetFailures : IO Bool := do
  let label := "H2FP19 attested-mailbox-reset-failures"
  try
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let optionCases : Array (String × H2Options) :=
      #[("default", mailboxOptions false), ("opt-in", mailboxOptions true)]
    let pairedRequest : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.mailbox",
        path := "/paired-attested" }
    let mut ok := true
    for optionCase in optionCases do
      let optionLabel := optionCase.1
      let options := optionCase.2
      let rowPrefix := s!"{label} {optionLabel}"
      let (pairedOk, attestedControl?) ← runMailboxAttestedLoggingParity
        s!"{rowPrefix} paired-attested-control" pairedRequest options pairs body200
      ok := pairedOk && ok
      ok := (← runMailboxPreResponseFailure s!"{rowPrefix} 19a"
        options pairs body200) && ok
      ok := (← runMailboxPolicyFailure s!"{rowPrefix} 19b"
        options pairs body200) && ok
      ok := (← runMailboxPostHeadReset s!"{rowPrefix} 19c-i"
        options body200 pairs) && ok
      ok := (← runMailboxPreResponseReset s!"{rowPrefix} 19c-ii"
        options pairs body200) && ok
      ok := (← runMailboxConnectionRefusal s!"{rowPrefix} 19d-refusal"
        options body200 pairs) && ok
      ok := (← runMailboxThrowingAttestedFailures s!"{rowPrefix} 19d-throwing"
        options pairs body200 attestedControl?) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP20 — immediate-data-no-lookahead -/

structure ImmediateDataObservations where
  firstFrame : Frame
  secondFrame : Frame
  headFrame : Frame
  firstDataFrame : Frame
  gateHeldAtFirstData : Bool
  framesBefore : Array Frame
  sourceLogBefore : Array String
  response : WireResponse
  frames : Array Frame
  sourceLog : Array String

def immediateDataClient (request : RequestSpec) (gate : SourceGate)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ImmediateDataObservations := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  peer.sendFrames #[request.frame true]
  let headFrame ← peer.nextFrame
  let firstDataFrame ← peer.nextFrame
  let released ← eio (gate.isReleased)
  let gateHeld := !released
  let framesBefore ← eio peer.log.get
  let sourceLogBefore ← eio log.get
  eio (SourceGate.release gate)
  let build0 : ResponseBuild ← match feedFrameToResponse ({ } : ResponseBuild) headFrame with
    | .error message => throw (.userError message)
    | .ok build => pure build
  let build1 : ResponseBuild ← match feedFrameToResponse build0 firstDataFrame with
    | .error message => throw (.userError message)
    | .ok build => pure build
  let response ← readResponseToCompletion peer request.streamId build1
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, headFrame := headFrame,
         firstDataFrame := firstDataFrame, gateHeldAtFirstData := gateHeld,
         framesBefore := framesBefore, sourceLogBefore := sourceLogBefore,
         response := response, frames := frames, sourceLog := sourceLog }

def immediateDataScript (p1 p2 : ByteArray) (gate : SourceGate) : List BodyStep :=
  [.piece p1, .wait gate, .piece ByteArray.empty, .piece p2, .piece ByteArray.empty, .end]

def checkImmediateDataObservation (label : String) (head : Frame)
    (p1 p2 : ByteArray) (pairs : Array (String × String))
    (observed : ImmediateDataObservations) : IO Bool := do
  let mut ok := true
  ok := (← checkFramesEq
    s!"{label}: piece 1 DATA carries END_STREAM unset and piece 1 bytes"
    #[dataFrame 1 p1 false] #[observed.firstDataFrame]) && ok
  ok := (← checkTrue
    s!"{label}: piece 1 DATA is observed while the second-pull gate is still held"
    observed.gateHeldAtFirstData) && ok
  ok := (← checkFramesEq
    s!"{label}: before gate release the decoded response frames are HEADERS then non-final piece 1 DATA"
    #[head, dataFrame 1 p1 false] (responseFramesFor observed.framesBefore 1)) && ok
  ok := (← checkTrue
    s!"{label}: before gate release the source is open and has pulled piece 1 only"
    (observed.sourceLogBefore.contains "open"
      && observed.sourceLogBefore.contains s!"piece:{p1.size}"
      && !(observed.sourceLogBefore.contains s!"piece:{p2.size}")
      && !(observed.sourceLogBefore.contains "end"))) && ok
  ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
  ok := (← checkEq s!"{label}: regular fields match the fixture headers"
    (expectedFields pairs) observed.response.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed body equals the non-empty pieces in order"
    (p1 ++ p2) observed.response.body) && ok
  ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
    #[head, dataFrame 1 p1 false, dataFrame 1 p2 false,
      dataFrame 1 ByteArray.empty true]
    (responseFramesFor observed.frames 1)) && ok
  let stream1Frames := responseFramesFor observed.frames 1
  let nonFinalData := stream1Frames.filter fun frame =>
    frame.frameType == .data
      && !(Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream)
  ok := (← checkTrue
    s!"{label}: zero-sized source pieces produce no non-final DATA frame"
    (nonFinalData.all fun frame => frame.payload.size > 0)) && ok
  let finalData := stream1Frames.filter fun frame =>
    frame.frameType == .data
      && Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
  ok := (← checkEq s!"{label}: exactly one final DATA frame ends the response"
    1 finalData.size) && ok
  ok := (← checkTrue
    s!"{label}: the final DATA frame carries no payload"
    (finalData.all fun frame => frame.payload.size == 0)) && ok
  let expectedLog : Array String :=
    #["open", s!"piece:{p1.size}", "gate", "piece:0", s!"piece:{p2.size}", "piece:0", "end"]
  ok := (← checkSourceLog label expectedLog observed.sourceLog) && ok
  pure ok

def runImmediateDataNoLookahead : IO Bool := do
  let label := "H2FP20 immediate-data-no-lookahead"
  try
    let p1 := bytesOfSize 64 23
    let p2 := bytesOfSize 80 29
    let total := p1.size + p2.size
    let pairs : Array (String × String) := #[("Content-Length", s!"{total}")]
    let request : RequestSpec :=
      { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
        path := "/immediate" }
    let mut ok := true

    -- inline route arm
    do
      let gate ← SourceGate.new
      let _watchdog ← startWatchdog gate
      let log ← IO.mkRef (#[] : Array String)
      let response ← responseWithHeaders 200 pairs
        (some (scriptedSource (some total) (immediateDataScript p1 p2 gate) none log))
      let head := expectedHeadFromResponse 1 response false
      let options : H2InlineOptions := {}
      let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
        (fun port => immediateDataClient request gate log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} inline: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkRouteOutcomeOk s!"{label} inline: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} inline: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkInlineHandshake s!"{label} inline" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkImmediateDataObservation s!"{label} inline" head p1 p2 pairs
            observed) && ok

    -- mailbox route arm
    do
      let gate ← SourceGate.new
      let _watchdog ← startWatchdog gate
      let log ← IO.mkRef (#[] : Array String)
      let response ← responseWithHeaders 200 pairs
        (some (scriptedSource (some total) (immediateDataScript p1 p2 gate) none log))
      let head := expectedHeadFromResponse 1 response false
      let options : H2Options := { dispatch := .mailbox }
      let run ← withMailboxRoute 1 (responseHandler response) (fun _ => pure ()) options
        (fun port => immediateDataClient request gate log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} mailbox: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkRouteOutcomeOk s!"{label} mailbox: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkAnnouncedLoopback
            s!"{label} mailbox: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
            run.announced?) && ok
          ok := (← checkH2Handshake s!"{label} mailbox" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkImmediateDataObservation s!"{label} mailbox" head p1 p2 pairs
            observed) && ok

    -- paired head-only controls: HEADERS with END_STREAM and zero opens
    do
      let headRequest : RequestSpec :=
        { streamId := 1, method := "HEAD", scheme := "http", authority := "h2.inline",
          path := "/immediate-head" }
      let headPairs : Array (String × String) := #[("X-Check", "head-control")]
      let headExpected ← expectedHeadForPairs 1 200 headPairs true
      let gate ← SourceGate.new
      let _watchdog ← startWatchdog gate
      let log ← IO.mkRef (#[] : Array String)
      let response ← responseWithHeaders 200 headPairs
        (some (scriptedSource (some total) (immediateDataScript p1 p2 gate) none log))
      let options : H2InlineOptions := {}
      let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
        (fun port => exchangeClient headRequest log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} head-only inline: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkRouteOutcomeOk s!"{label} head-only inline: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkInlineHandshake s!"{label} head-only inline" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkExchange s!"{label} head-only inline" headPairs ByteArray.empty
            #[headExpected] (#[] : Array String) false observed) && ok

    do
      let headRequest : RequestSpec :=
        { streamId := 1, method := "HEAD", scheme := "http", authority := "h2.mailbox",
          path := "/immediate-head" }
      let headPairs : Array (String × String) := #[("X-Check", "head-control")]
      let headExpected ← expectedHeadForPairs 1 200 headPairs true
      let gate ← SourceGate.new
      let _watchdog ← startWatchdog gate
      let log ← IO.mkRef (#[] : Array String)
      let response ← responseWithHeaders 200 headPairs
        (some (scriptedSource (some total) (immediateDataScript p1 p2 gate) none log))
      let options : H2Options := { dispatch := .mailbox }
      let run ← withMailboxRoute 1 (responseHandler response) (fun _ => pure ()) options
        (fun port => exchangeClient headRequest log port)
      match run.clientResult with
      | .error error => do
          reportFailure s!"{label} head-only mailbox: the route and client complete"
            (describeErrorText error)
          ok := false
      | .ok observed => do
          ok := (← checkRouteOutcomeOk s!"{label} head-only mailbox: the route returns .ok ()"
            run.routeOutcome?) && ok
          ok := (← checkH2Handshake s!"{label} head-only mailbox" options
            observed.firstFrame observed.secondFrame) && ok
          ok := (← checkExchange s!"{label} head-only mailbox" headPairs ByteArray.empty
            #[headExpected] (#[] : Array String) false observed) && ok
    pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

/-! ## H2FP21 — inline-owner-lane-fastpath -/

def stageChildRowVariable : String := "H2_STAGE_CHILD_ROW"
def stageChildDumpVariable : String := "H2_STAGE_CHILD_DUMP"

def removeStageDump (path : String) : IO Unit := do
  let file : System.FilePath := path
  if ← file.pathExists then
    try IO.FS.removeFile file catch _ => pure ()

def readStageDumpContent (path : String) : IO (Option String) := do
  let file : System.FilePath := path
  if ← file.pathExists then
    some <$> IO.FS.readFile file
  else
    pure none

def stageRecordTokens (content : String) (requestId : Nat) : Option (List String) :=
  let target := s!"request={requestId}"
  (content.splitOn "\n").findSome? fun line =>
    let tokens := (line.splitOn " ").filter fun token => !token.isEmpty
    if tokens.head? == some "h2-stage" && tokens.contains target then some tokens else none

def stageTokenField (tokens : List String) (name : String) : Option Nat :=
  let fieldPrefix := name ++ "="
  tokens.findSome? fun token =>
    if token.startsWith fieldPrefix then
      (token.drop fieldPrefix.length).toString.toNat?
    else
      none

/-- Assert one stage field by explicit token lookup; an absent token is a named failure and is
never treated as zero. -/
def checkStageField (label : String) (tokens : List String) (requestId : Nat)
    (name : String) (expected : Nat) : IO Bool := do
  match stageTokenField tokens name with
  | none => do
      reportFailure label
        s!"field `{name}=` is absent from the h2-stage request={requestId} record"
      pure false
  | some observed =>
      if observed == expected then do
        reportPass s!"{label}: {name}={observed}"
        pure true
      else do
        reportFailure label s!"field {name}: expected {expected}, observed {observed}"
        pure false

/-- Fire a delivered waiter item inline on the thread that resolves the check-owned join cell. -/
def fireItemPush : LeanIn.Task.Item → BaseIO Unit :=
  fun item => do
    match ← EIO.toBaseIO item.fire with
    | .ok () => pure ()
    | .error _ => pure ()

def stageDumpPath (contract rowId : String) : IO String := do
  let pid ← IO.Process.getPID
  pure s!"/tmp/h2-stage-child-{contract}-{rowId}-{pid}.dump"

def checkInlineFastpathStageRecord (label : String) (dumpPath : String) (requestId : Nat)
    (checkFields : List String → IO Bool) : IO Bool := do
  match ← readStageDumpContent dumpPath with
  | none => do
      reportFailure label s!"observed no h2-stage dump file at {dumpPath}"
      pure false
  | some content =>
      match stageRecordTokens content requestId with
      | none => do
          reportFailure label
            s!"observed no h2-stage request={requestId} record in {dumpPath}"
          pure false
      | some tokens => checkFields tokens

def inlineFastpathRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
    path := "/owner-lane-fastpath" }

structure InlineFastpathArmResult where
  ok : Bool
  observed? : Option Exchange

def checkInlineFastpathExchange (label : String) (pairs : Array (String × String))
    (body : ByteArray) (expectedFrames : Array Frame) (observed : Exchange) : IO Bool := do
  let mut ok := true
  ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
  ok := (← checkEq s!"{label}: regular fields match the attested headers in order"
    (expectedFields pairs) observed.response.fields) && ok
  ok := (← checkEqBytes s!"{label}: parsed body equals the attested bytes"
    body observed.response.body) && ok
  ok := (← checkFramesEq s!"{label}: response frames equal the attested expectation"
    expectedFrames (responseFramesFor observed.frames 1)) && ok
  ok := (← checkEq s!"{label}: the attested source is opened zero times"
    0 (countEntries observed.sourceLog "open")) && ok
  ok := (← checkEq s!"{label}: the attested source log is empty"
    (#[] : Array String) observed.sourceLog) && ok
  pure ok

def checkInlineFastpathArmAStageFields (label : String) (tokens : List String)
    (requestId : Nat) : IO Bool := do
  let mut ok := true
  ok := (← checkStageField label tokens requestId "spawns" 0) && ok
  ok := (← checkStageField label tokens requestId "channel" 0) && ok
  ok := (← checkStageField label tokens requestId "outcome-awaits" 0) && ok
  ok := (← checkStageField label tokens requestId "locks" 0) && ok
  ok := (← checkStageField label tokens requestId "waits" 0) && ok
  ok := (← checkStageField label tokens requestId "wake-alls" 0) && ok
  ok := (← checkStageField label tokens requestId "owner-stops" 0) && ok
  ok := (← checkStageField label tokens requestId "targeted-wakes" 0) && ok
  ok := (← checkStageField label tokens requestId "ring" 0) && ok
  ok := (← checkStageField label tokens requestId "sync-handlers" 1) && ok
  ok := (← checkStageField label tokens requestId "deferred-handlers" 0) && ok
  pure ok

def runInlineOwnerLaneFastpathArmA (dumpPath : String) :
    IO InlineFastpathArmResult := do
  let label := "H2FP21 inline-owner-lane-fastpath arm A synchronous attested"
  removeStageDump dumpPath
  let body200 := bytesOfSize 200 11
  let pairs : Array (String × String) := #[("Content-Length", "200")]
  let log ← IO.mkRef (#[] : Array String)
  let response ← responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log))
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
  let options : H2InlineOptions := {}
  let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
    (fun port => exchangeClient inlineFastpathRequest log port)
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete"
        (describeErrorText error)
      pure { ok := false, observed? := none }
  | .ok observed => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
        run.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      ok := (← checkInlineHandshake label options
        observed.firstFrame observed.secondFrame) && ok
      ok := (← checkInlineFastpathExchange label pairs body200 expectedFrames observed) && ok
      ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens =>
        checkInlineFastpathArmAStageFields label tokens 1) && ok
      pure { ok := ok, observed? := some observed }

def runInlineOwnerLaneFastpathArmB (dumpPath : String) :
    IO InlineFastpathArmResult := do
  let label := "H2FP21 inline-owner-lane-fastpath arm B deferred handler"
  removeStageDump dumpPath
  let body200 := bytesOfSize 200 11
  let pairs : Array (String × String) := #[("Content-Length", "200")]
  let log ← IO.mkRef (#[] : Array String)
  let response ← responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log))
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
  let options : H2InlineOptions := {}
  let replyCell ←
    (LeanIn.Task.Join.new :
      IO (LeanIn.Task.Join (Except IO.Error Http.Server.Response)))
  let replyToken ← LeanIn.Task.Cancel.new
  let replyTask : LeanIn.Task.Task (Except IO.Error Http.Server.Response) :=
    { cell := replyCell, token := replyToken }
  let entered ← Signal.new UInt32
  let handler : H2StreamingHandler Unit := fun _ request => do
    Signal.send entered request.streamId
    let answer ←
      (LeanIn.Task.MonadAwait.await replyTask :
        LeanIn.Task.EAsync IO.Error Http.Server.Response)
    pure answer
  let client : Nat → LeanIn.Task.EAsync IO.Error Exchange := fun port => do
    let peer ← PeerClient.connect port
    let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
    peer.sendFrames #[inlineFastpathRequest.frame true]
    let _ ← Signal.await entered
    eio (LeanIn.Task.Join.resolveFirst replyCell fireItemPush (.ok response))
    let observedResponse ← readResponse peer inlineFastpathRequest.streamId
    let frames ← eio peer.log.get
    let sourceLog ← eio log.get
    try PeerClient.close peer catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           response := observedResponse, frames := frames, sourceLog := sourceLog }
  let run ← withInlineRoute 1 handler (fun _ => pure ()) options client
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete"
        (describeErrorText error)
      pure { ok := false, observed? := none }
  | .ok observed => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
        run.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      ok := (← checkInlineHandshake label options
        observed.firstFrame observed.secondFrame) && ok
      ok := (← checkInlineFastpathExchange label pairs body200 expectedFrames observed) && ok
      ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens => do
        let mut stageOk := true
        stageOk := (← checkStageField label tokens 1 "spawns" 0) && stageOk
        stageOk := (← checkStageField label tokens 1 "channel" 0) && stageOk
        stageOk := (← checkStageField label tokens 1 "outcome-awaits" 1) && stageOk
        stageOk := (← checkStageField label tokens 1 "locks" 0) && stageOk
        stageOk := (← checkStageField label tokens 1 "waits" 0) && stageOk
        stageOk := (← checkStageField label tokens 1 "wake-alls" 0) && stageOk
        stageOk := (← checkStageField label tokens 1 "owner-stops" 1) && stageOk
        stageOk := (← checkStageField label tokens 1 "targeted-wakes" 1) && stageOk
        stageOk := (← checkStageField label tokens 1 "ring" 1) && stageOk
        stageOk := (← checkStageField label tokens 1 "sync-handlers" 0) && stageOk
        stageOk := (← checkStageField label tokens 1 "deferred-handlers" 1) && stageOk
        pure stageOk) && ok
      pure { ok := ok, observed? := some observed }

def runInlineOwnerLaneFastpathChild : IO Bool := do
  let label := "H2FP21 inline-owner-lane-fastpath"
  match ← IO.getEnv stageChildDumpVariable with
  | none => do
      reportFailure s!"{label}: the diagnostic child has a stage dump path"
        "H2_STAGE_CHILD_DUMP is absent"
      pure false
  | some dumpPath => do
      let armAResult ← runInlineOwnerLaneFastpathArmA dumpPath
      let armBResult ← runInlineOwnerLaneFastpathArmB dumpPath
      let parityOk ← match armAResult.observed?, armBResult.observed? with
        | some armA, some armB => do
            let mut ok := true
            ok := (← checkFramesEq
              s!"{label}: arm A and arm B response frames are identical"
              (responseFramesFor armA.frames 1)
              (responseFramesFor armB.frames 1)) && ok
            ok := (← checkEq s!"{label}: arm A and arm B parsed fields are identical"
              armA.response.fields armB.response.fields) && ok
            ok := (← checkEqBytes s!"{label}: arm A and arm B parsed bodies are identical"
              armA.response.body armB.response.body) && ok
            pure ok
        | _, _ => do
            reportFailure s!"{label}: both arms observed a response for wire parity"
              "at least one arm produced no observable exchange"
            pure false
      pure (armAResult.ok && armBResult.ok && parityOk)

def runInlineOwnerLaneFastpathStageChildRow : IO Bool := do
  let label := "H2FP21 inline-owner-lane-fastpath"
  let dumpPath ← stageDumpPath "inline-fastpath" "H2FP21"
  removeStageDump dumpPath
  let child ← IO.Process.spawn {
    cmd := "/proc/self/exe",
    env := #[("H2_STAGE_CHILD_ROW", some "H2FP21"),
            ("H2_STAGE_CHILD_DUMP", some dumpPath),
            ("H2_STAGE_INSTRUMENT", some (dumpPath ++ "|1"))],
    stdout := .inherit, stderr := .inherit, inheritEnv := true }
  let code ← child.wait
  removeStageDump dumpPath
  if code == 0 then do
    reportPass s!"{label}: the diagnostic child passed every assertion"
    pure true
  else do
    reportFailure s!"{label}: the diagnostic child exited nonzero"
      s!"exit status {code}"
    pure false

def runInlineOwnerLaneFastpath : IO Bool :=
  runInlineOwnerLaneFastpathStageChildRow

/-! ## H2FP22 — inline-owner-lane-gated-fallback -/

/-- A non-attested check-owned response body source that logs `open`, signals the check-owned
source-entry signal, blocks on the check-owned gate until released, and then yields one piece and
a terminal end. -/
def gatedNonAttestedPieceSource (length : Option Nat) (bytes : ByteArray)
    (gate : SourceGate) (entry : SourceEntry) (log : IO.Ref (Array String)) :
    Http.BodySource :=
  { length := length
    openReader := do
      log.modify fun entries => entries.push "open"
      entry.signal
      gate.wait
      let seen ← IO.mkRef false
      pure { next := do
        if ← seen.get then do
          log.modify fun entries => entries.push "end"
          pure .end
        else do
          seen.set true
          log.modify fun entries => entries.push s!"piece:{bytes.size}"
          pure (.piece bytes) } }

/-- A default-option generic response body source whose first pull logs `gate`, signals entry,
blocks on the check-owned gate, then returns one piece and signals `released`; a later terminal
pull would log `end`. -/
def gatedResetSuppressionSource (bytes : ByteArray) (gate : SourceGate)
    (entry released : SourceEntry) (log : IO.Ref (Array String)) : Http.BodySource :=
  { length := none
    openReader := do
      log.modify fun entries => entries.push "open"
      let stage ← IO.mkRef (0 : Nat)
      pure { next := do
        let current ← stage.get
        if current == 0 then do
          stage.set 1
          log.modify fun entries => entries.push "gate"
          entry.signal
          gate.wait
          log.modify fun entries => entries.push s!"piece:{bytes.size}"
          released.signal
          pure (.piece bytes)
        else if current == 1 then do
          stage.set 2
          log.modify fun entries => entries.push "end"
          pure .end
        else pure .end } }

def checkInlineGatedFallbackPrefetchStageFields (label : String) (tokens : List String)
    (requestId : Nat) : IO Bool := do
  let mut ok := true
  ok := (← checkStageField label tokens requestId "spawns" 0) && ok
  ok := (← checkStageField label tokens requestId "channel" 0) && ok
  ok := (← checkStageField label tokens requestId "locks" 0) && ok
  ok := (← checkStageField label tokens requestId "waits" 0) && ok
  ok := (← checkStageField label tokens requestId "wake-alls" 0) && ok
  ok := (← checkStageField label tokens requestId "owner-stops" 1) && ok
  ok := (← checkStageField label tokens requestId "outcome-awaits" 1) && ok
  ok := (← checkStageField label tokens requestId "ring" 1) && ok
  ok := (← checkStageField label tokens requestId "targeted-wakes" 1) && ok
  ok := (← checkStageField label tokens requestId "sync-handlers" 1) && ok
  ok := (← checkStageField label tokens requestId "deferred-handlers" 0) && ok
  pure ok

def checkInlineGatedFallbackGenericStageFields (label : String) (tokens : List String)
    (requestId n : Nat) : IO Bool := do
  let mut ok := true
  ok := (← checkStageField label tokens requestId "spawns" 0) && ok
  ok := (← checkStageField label tokens requestId "channel" 0) && ok
  ok := (← checkStageField label tokens requestId "locks" 0) && ok
  ok := (← checkStageField label tokens requestId "waits" 0) && ok
  ok := (← checkStageField label tokens requestId "wake-alls" 0) && ok
  ok := (← checkStageField label tokens requestId "owner-stops" 0) && ok
  ok := (← checkStageField label tokens requestId "sync-handlers" 1) && ok
  ok := (← checkStageField label tokens requestId "deferred-handlers" 0) && ok
  ok := (← checkStageField label tokens requestId "outcome-awaits" n) && ok
  ok := (← checkStageField label tokens requestId "ring" n) && ok
  ok := (← checkStageField label tokens requestId "targeted-wakes" n) && ok
  pure ok

def inlineGatedFallbackRequest : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
    path := "/owner-lane-gated-fallback" }

def runInlineOwnerLaneGatedFallbackArmA (dumpPath : String) :
    IO InlineFastpathArmResult := do
  let label := "H2FP22 inline-owner-lane-gated-fallback arm A synchronous attested"
  removeStageDump dumpPath
  let body200 := bytesOfSize 200 11
  let pairs : Array (String × String) := #[("Content-Length", "200")]
  let log ← IO.mkRef (#[] : Array String)
  let response ← responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log))
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
  let options : H2InlineOptions := {}
  let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
    (fun port => exchangeClient inlineGatedFallbackRequest log port)
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete"
        (describeErrorText error)
      pure { ok := false, observed? := none }
  | .ok observed => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
        run.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      ok := (← checkInlineHandshake label options
        observed.firstFrame observed.secondFrame) && ok
      ok := (← checkInlineFastpathExchange label pairs body200 expectedFrames observed) && ok
      ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens =>
        checkInlineFastpathArmAStageFields label tokens 1) && ok
      pure { ok := ok, observed? := some observed }

def runInlineOwnerLaneGatedFallbackPrefetch (dumpPath : String) :
    IO InlineFastpathArmResult := do
  let label := "H2FP22 inline-owner-lane-gated-fallback arm B prefetch opt-in"
  try
    removeStageDump dumpPath
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let entry ← SourceEntry.new
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (gatedNonAttestedPieceSource (some body200.size) body200 gate entry log))
    let options : H2InlineOptions := { inlineResponsePrefetch := true }
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
      (fun port => entryGatedClient inlineGatedFallbackRequest gate entry log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure { ok := false, observed? := none }
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkTrue
          s!"{label}: the source gate was still held when the source entered it"
          observed.gateHeld) && ok
        ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
        ok := (← checkEq s!"{label}: regular fields match the attested headers in order"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes s!"{label}: parsed body equals the constructed body"
          body200 observed.response.body) && ok
        ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
          expectedFrames (responseFramesFor observed.frames 1)) && ok
        ok := (← checkSourceLog label #["open", "piece:200"]
          observed.sourceLog) && ok
        ok := (← checkEq s!"{label}: the prefetch source is opened exactly once"
          1 (countEntries observed.sourceLog "open")) && ok
        ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens =>
          checkInlineGatedFallbackPrefetchStageFields label tokens 1) && ok
        let exchange : Exchange :=
          { firstFrame := observed.firstFrame, secondFrame := observed.secondFrame,
            response := observed.response, frames := observed.frames,
            sourceLog := observed.sourceLog }
        pure { ok := ok, observed? := some exchange }
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure { ok := false, observed? := none }

def runInlineOwnerLaneGatedFallbackGeneric (dumpPath : String) :
    IO InlineFastpathArmResult := do
  let label := "H2FP22 inline-owner-lane-gated-fallback arm C generic"
  try
    removeStageDump dumpPath
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let entry ← SourceEntry.new
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let expectedFrames : Array Frame :=
      #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs
      (some (gatedNonAttestedPieceSource none body200 gate entry log))
    let options : H2InlineOptions := {}
    let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
      (fun port => gatedHeadClient inlineGatedFallbackRequest gate log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure { ok := false, observed? := none }
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: HEADERS is the first response frame observed while the source gate is held"
          #[expectedHead] #[observed.headFrame]) && ok
        ok := (← checkTrue
          s!"{label}: the source gate was still held when HEADERS was observed"
          observed.gateHeld) && ok
        ok := (← checkStatus s!"{label}: status 200" 200 observed.response) && ok
        ok := (← checkEq s!"{label}: regular fields match the attested headers in order"
          (expectedFields pairs) observed.response.fields) && ok
        ok := (← checkEqBytes s!"{label}: parsed body equals the constructed body"
          body200 observed.response.body) && ok
        ok := (← checkFramesEq s!"{label}: response frames equal the expected sequence"
          expectedFrames (responseFramesFor observed.frames 1)) && ok
        ok := (← checkSourceLog label #["open", "piece:200", "end"]
          observed.sourceLog) && ok
        ok := (← checkEq s!"{label}: the generic gated source is opened exactly once"
          1 (countEntries observed.sourceLog "open")) && ok
        ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens =>
          checkInlineGatedFallbackGenericStageFields label tokens 1 3) && ok
        let exchange : Exchange :=
          { firstFrame := observed.firstFrame, secondFrame := observed.secondFrame,
            response := observed.response, frames := observed.frames,
            sourceLog := observed.sourceLog }
        pure { ok := ok, observed? := some exchange }
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure { ok := false, observed? := none }

structure ResetSuppressionExchange where
  firstFrame : Frame
  secondFrame : Frame
  headFrame : Frame
  gateHeldAtHead : Bool
  siblingResponse : WireResponse
  followupResponse : WireResponse
  frames : Array Frame
  sourceLog : Array String

def inlineGatedResetSuppressionClient (gate : SourceGate) (entry released : SourceEntry)
    (log : IO.Ref (Array String)) (port : Nat) :
    LeanIn.Task.EAsync IO.Error ResetSuppressionExchange := do
  let peer ← PeerClient.connect port
  let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
  let resetRequest : RequestSpec :=
    { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/owner-lane-gated-reset" }
  let siblingRequest : RequestSpec :=
    { streamId := 3, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/owner-lane-gated-reset-sibling" }
  let followupRequest : RequestSpec :=
    { streamId := 5, method := "GET", scheme := "http", authority := "h2.inline",
      path := "/owner-lane-gated-reset-followup" }
  peer.sendFrames #[resetRequest.frame true]
  let headFrame ← peer.nextFrame
  let releasedFlag ← eio (gate.isReleased)
  let gateHeld := !releasedFlag
  eio (entry.wait)
  peer.sendFrames #[rstStreamFrame 1 8, siblingRequest.frame true]
  let siblingResponse ← readResponseToCompletion peer 3 ({ } : ResponseBuild)
  eio (SourceGate.release gate)
  eio (released.wait)
  peer.sendFrames #[followupRequest.frame true]
  let followupResponse ← readResponseToCompletion peer 5 ({ } : ResponseBuild)
  let frames ← eio peer.log.get
  let sourceLog ← eio log.get
  try PeerClient.close peer catch _error => pure ()
  pure { firstFrame := firstFrame, secondFrame := secondFrame, headFrame := headFrame,
         gateHeldAtHead := gateHeld, siblingResponse := siblingResponse,
         followupResponse := followupResponse, frames := frames, sourceLog := sourceLog }

def runInlineOwnerLaneGatedFallbackResetSuppression : IO Bool := do
  let label := "H2FP22 inline-owner-lane-gated-fallback arm C reset-suppression"
  try
    let gate ← SourceGate.new
    let _watchdog ← startWatchdog gate
    let entry ← SourceEntry.new
    let released ← SourceEntry.new
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let expectedHead ← expectedHeadForPairs 1 200 pairs false
    let log ← IO.mkRef (#[] : Array String)
    let siblingLog ← IO.mkRef (#[] : Array String)
    let siblingBody := bytesOfSize 32 7
    let siblingPairs : Array (String × String) := #[("Content-Length", "32")]
    let siblingResponse ← responseWithHeaders 200 siblingPairs
      (some (scriptedSource (some siblingBody.size) [.piece siblingBody] none siblingLog))
    let followupLog ← IO.mkRef (#[] : Array String)
    let followupBody := bytesOfSize 16 9
    let followupPairs : Array (String × String) := #[("Content-Length", "16")]
    let followupResponse ← responseWithHeaders 200 followupPairs
      (some (scriptedSource (some followupBody.size) [.piece followupBody] none followupLog))
    let resetResponse ← responseWithHeaders 200 pairs
      (some (gatedResetSuppressionSource body200 gate entry released log))
    let handler : H2StreamingHandler Unit := fun _ request => do
      if request.streamId == 1 then pure resetResponse
      else if request.streamId == 3 then pure siblingResponse
      else if request.streamId == 5 then pure followupResponse
      else throw (IO.userError s!"unexpected stream {request.streamId}")
    let options : H2InlineOptions := {}
    let run ← withInlineRoute 1 handler (fun _ => pure ()) options
      (fun port => inlineGatedResetSuppressionClient gate entry released log port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok observed => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkInlineHandshake label options
          observed.firstFrame observed.secondFrame) && ok
        ok := (← checkFramesEq
          s!"{label}: stream 1 first response frame is HEADERS while the pull gate is held"
          #[expectedHead] #[observed.headFrame]) && ok
        ok := (← checkTrue
          s!"{label}: the first-pull gate was still held when HEADERS was observed"
          observed.gateHeldAtHead) && ok
        ok := (← checkStatus s!"{label}: sibling status 200"
          200 observed.siblingResponse) && ok
        ok := (← checkEqBytes s!"{label}: sibling body equals its constructed pieces"
          siblingBody observed.siblingResponse.body) && ok
        let siblingHead ← expectedHeadForPairs 3 200 siblingPairs false
        ok := (← checkFramesEq
          s!"{label}: no further stream 1 response frames are written after reset and gate release"
          #[expectedHead] (responseFramesFor observed.frames 1)) && ok
        ok := (← checkFramesEq
          s!"{label}: the sibling stream response frames equal the expected sequence"
          #[siblingHead, dataFrame 3 siblingBody false, dataFrame 3 ByteArray.empty true]
          (responseFramesFor observed.frames 3)) && ok
        ok := (← checkSourceLog label #["open", "gate", "piece:200"]
          observed.sourceLog) && ok
        ok := (← checkStatus s!"{label}: follow-up status 200"
          200 observed.followupResponse) && ok
        ok := (← checkEqBytes s!"{label}: follow-up body equals its constructed piece"
          followupBody observed.followupResponse.body) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runInlineOwnerLaneGatedFallbackChild : IO Bool := do
  let label := "H2FP22 inline-owner-lane-gated-fallback"
  match ← IO.getEnv stageChildDumpVariable with
  | none => do
      reportFailure s!"{label}: the diagnostic child has a stage dump path"
        "H2_STAGE_CHILD_DUMP is absent"
      pure false
  | some dumpPath => do
      let armAResult ← runInlineOwnerLaneGatedFallbackArmA dumpPath
      let prefetchResult ← runInlineOwnerLaneGatedFallbackPrefetch dumpPath
      let genericResult ← runInlineOwnerLaneGatedFallbackGeneric dumpPath
      let resetOk ← runInlineOwnerLaneGatedFallbackResetSuppression
      let parityOk ← match armAResult.observed?, prefetchResult.observed?,
          genericResult.observed? with
        | some armA, some prefetch, some generic => do
            let mut ok := true
            ok := (← checkFramesEq
              s!"{label}: attested and prefetch response frames are identical"
              (responseFramesFor armA.frames 1)
              (responseFramesFor prefetch.frames 1)) && ok
            ok := (← checkFramesEq
              s!"{label}: attested and generic response frames are identical"
              (responseFramesFor armA.frames 1)
              (responseFramesFor generic.frames 1)) && ok
            ok := (← checkEq
              s!"{label}: attested and prefetch parsed fields are identical"
              armA.response.fields prefetch.response.fields) && ok
            ok := (← checkEq
              s!"{label}: attested and generic parsed fields are identical"
              armA.response.fields generic.response.fields) && ok
            ok := (← checkEqBytes
              s!"{label}: attested and prefetch parsed bodies are identical"
              armA.response.body prefetch.response.body) && ok
            ok := (← checkEqBytes
              s!"{label}: attested and generic parsed bodies are identical"
              armA.response.body generic.response.body) && ok
            ok := (← checkEq
              s!"{label}: prefetch and generic parsed statuses are identical"
              prefetch.response.status generic.response.status) && ok
            pure ok
        | _, _, _ => do
            reportFailure s!"{label}: all three arms observed a response for wire parity"
              "at least one arm produced no observable exchange"
            pure false
      pure (armAResult.ok && prefetchResult.ok && genericResult.ok && resetOk && parityOk)

def runInlineOwnerLaneGatedFallbackStageChildRow : IO Bool := do
  let label := "H2FP22 inline-owner-lane-gated-fallback"
  let dumpPath ← stageDumpPath "inline-fastpath" "H2FP22"
  removeStageDump dumpPath
  let child ← IO.Process.spawn {
    cmd := "/proc/self/exe",
    env := #[("H2_STAGE_CHILD_ROW", some "H2FP22"),
            ("H2_STAGE_CHILD_DUMP", some dumpPath),
            ("H2_STAGE_INSTRUMENT", some (dumpPath ++ "|1"))],
    stdout := .inherit, stderr := .inherit, inheritEnv := true }
  let code ← child.wait
  removeStageDump dumpPath
  if code == 0 then do
    reportPass s!"{label}: the diagnostic child passed every assertion"
    pure true
  else do
    reportFailure s!"{label}: the diagnostic child exited nonzero"
      s!"exit status {code}"
    pure false

def runInlineOwnerLaneGatedFallback : IO Bool :=
  runInlineOwnerLaneGatedFallbackStageChildRow

/-! ## H2FP23 — inline-v030-eager-fastpath-fallback -/

def inlineV030Request : RequestSpec :=
  { streamId := 1, method := "GET", scheme := "http", authority := "h2.inline",
    path := "/inline-v030-eager-fastpath" }

def checkInlineV030ArmBStageFields (label : String) (tokens : List String)
    (requestId : Nat) : IO Bool := do
  let mut ok := true
  ok := (← checkStageField label tokens requestId "spawns" 0) && ok
  ok := (← checkStageField label tokens requestId "channel" 0) && ok
  ok := (← checkStageField label tokens requestId "outcome-awaits" 1) && ok
  ok := (← checkStageField label tokens requestId "locks" 0) && ok
  ok := (← checkStageField label tokens requestId "waits" 0) && ok
  ok := (← checkStageField label tokens requestId "wake-alls" 0) && ok
  ok := (← checkStageField label tokens requestId "owner-stops" 1) && ok
  ok := (← checkStageField label tokens requestId "targeted-wakes" 1) && ok
  ok := (← checkStageField label tokens requestId "ring" 1) && ok
  ok := (← checkStageField label tokens requestId "sync-handlers" 0) && ok
  ok := (← checkStageField label tokens requestId "deferred-handlers" 1) && ok
  pure ok

def runInlineV030ArmA (dumpPath : String) : IO InlineFastpathArmResult := do
  let label := "H2FP23 inline-v030-eager-fastpath-fallback arm A synchronous attested"
  removeStageDump dumpPath
  let body200 := bytesOfSize 200 11
  let pairs : Array (String × String) := #[("Content-Length", "200")]
  let log ← IO.mkRef (#[] : Array String)
  let response ← responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log))
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
  let options : H2InlineOptions := {}
  let run ← withInlineRoute 1 (responseHandler response) (fun _ => pure ()) options
    (fun port => exchangeClient inlineV030Request log port)
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete"
        (describeErrorText error)
      pure { ok := false, observed? := none }
  | .ok observed => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
        run.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      ok := (← checkInlineHandshake label options
        observed.firstFrame observed.secondFrame) && ok
      ok := (← checkInlineFastpathExchange label pairs body200 expectedFrames observed) && ok
      ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens =>
        checkInlineFastpathArmAStageFields label tokens 1) && ok
      pure { ok := ok, observed? := some observed }

def runInlineV030ArmB (dumpPath : String) : IO InlineFastpathArmResult := do
  let label := "H2FP23 inline-v030-eager-fastpath-fallback arm B deferred handler"
  removeStageDump dumpPath
  let body200 := bytesOfSize 200 11
  let pairs : Array (String × String) := #[("Content-Length", "200")]
  let log ← IO.mkRef (#[] : Array String)
  let response ← responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log))
  let expectedHead ← expectedHeadForPairs 1 200 pairs false
  let expectedFrames : Array Frame :=
    #[expectedHead, dataFrame 1 body200 false, dataFrame 1 ByteArray.empty true]
  let options : H2InlineOptions := {}
  let replyCell ←
    (LeanIn.Task.Join.new :
      IO (LeanIn.Task.Join (Except IO.Error Http.Server.Response)))
  let replyToken ← LeanIn.Task.Cancel.new
  let replyTask : LeanIn.Task.Task (Except IO.Error Http.Server.Response) :=
    { cell := replyCell, token := replyToken }
  let entered ← Signal.new UInt32
  let handler : H2StreamingHandler Unit := fun _ request => do
    Signal.send entered request.streamId
    let answer ←
      (LeanIn.Task.MonadAwait.await replyTask :
        LeanIn.Task.EAsync IO.Error Http.Server.Response)
    pure answer
  let client : Nat → LeanIn.Task.EAsync IO.Error Exchange := fun port => do
    let peer ← PeerClient.connect port
    let (firstFrame, secondFrame) ← performHandshake peer Http.H2.clientSettings
    peer.sendFrames #[inlineV030Request.frame true]
    let _ ← Signal.await entered
    eio (LeanIn.Task.Join.resolveFirst replyCell fireItemPush (.ok response))
    let observedResponse ← readResponse peer inlineV030Request.streamId
    let frames ← eio peer.log.get
    let sourceLog ← eio log.get
    try PeerClient.close peer catch _error => pure ()
    pure { firstFrame := firstFrame, secondFrame := secondFrame,
           response := observedResponse, frames := frames, sourceLog := sourceLog }
  let run ← withInlineRoute 1 handler (fun _ => pure ()) options client
  match run.clientResult with
  | .error error => do
      reportFailure s!"{label}: the inline route and client complete"
        (describeErrorText error)
      pure { ok := false, observed? := none }
  | .ok observed => do
      let mut ok := true
      ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
        run.routeOutcome?) && ok
      ok := (← checkAnnouncedLoopback
        s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
        run.announced?) && ok
      ok := (← checkInlineHandshake label options
        observed.firstFrame observed.secondFrame) && ok
      ok := (← checkInlineFastpathExchange label pairs body200 expectedFrames observed) && ok
      ok := (← checkInlineFastpathStageRecord label dumpPath 1 fun tokens =>
        checkInlineV030ArmBStageFields label tokens 1) && ok
      pure { ok := ok, observed? := some observed }

def runInlineV030ArmC : IO Bool := do
  let label := "H2FP23 inline-v030-eager-fastpath-fallback arm C controlled-read stop"
  try
    let failures ← Std.Mutex.new (#[] : Array FailureObservation)
    let invocations ← IO.mkRef (0 : Nat)
    let body200 := bytesOfSize 200 11
    let pairs : Array (String × String) := #[("Content-Length", "200")]
    let log ← IO.mkRef (#[] : Array String)
    let response ← responseWithHeaders 200 pairs (some (attestedLoggingSource body200 log))
    let handler : H2StreamingHandler Unit := fun _ _ => do
      eio (invocations.modify fun count => count + 1)
      pure response
    let stop ← newStop
    fireStop stop
    let options : H2InlineOptions := { readControls := { stop? := some stop } }
    let run ← withInlineRoute 1 handler (recordFailure failures) options
      (fun port => stopClient failures port)
    match run.clientResult with
    | .error error => do
        reportFailure s!"{label}: the inline route and client complete"
          (describeErrorText error)
        pure false
    | .ok (frames, leftover, failuresSnapshot) => do
        let mut ok := true
        ok := (← checkRouteOutcomeOk s!"{label}: the route returns .ok ()"
          run.routeOutcome?) && ok
        ok := (← checkAnnouncedLoopback
          s!"{label}: the announced address is IPv4 loopback 127.0.0.1 with a nonzero port"
          run.announced?) && ok
        ok := (← checkEq
          s!"{label}: the handler was never invoked" 0 (← invocations.get)) && ok
        ok := (← checkTrue
          s!"{label}: the wire carries only a GOAWAY frame or no frame"
          (frames.all fun frame => frame.frameType == .goAway)) && ok
        ok := (← checkTrue
          s!"{label}: the wire carries no HEADERS or DATA frame"
          (frames.all fun frame =>
            frame.frameType != .headers && frame.frameType != .data)) && ok
        ok := (← checkEqBytes
          s!"{label}: no unread partial frame bytes remain"
          ByteArray.empty leftover) && ok
        ok := (← checkEq
          s!"{label}: the failure register records exactly the typed read-stopped connection failure"
          #[FailureObservation.connection stopDetail] failuresSnapshot) && ok
        pure ok
  catch error =>
    reportFailure s!"{label}: the row completed without a setup or client failure"
      (describeErrorText error)
    pure false

def runInlineV030Child : IO Bool := do
  let label := "H2FP23 inline-v030-eager-fastpath-fallback"
  match ← IO.getEnv stageChildDumpVariable with
  | none => do
      reportFailure s!"{label}: the diagnostic child has a stage dump path"
        "H2_STAGE_CHILD_DUMP is absent"
      pure false
  | some dumpPath => do
      let armAResult ← runInlineV030ArmA dumpPath
      let armBResult ← runInlineV030ArmB dumpPath
      let armCOk ← runInlineV030ArmC
      let parityOk ← match armAResult.observed?, armBResult.observed? with
        | some armA, some armB => do
            let mut ok := true
            ok := (← checkFramesEq
              s!"{label}: arm A and arm B response frames are identical"
              (responseFramesFor armA.frames 1)
              (responseFramesFor armB.frames 1)) && ok
            ok := (← checkEq s!"{label}: arm A and arm B parsed fields are identical"
              armA.response.fields armB.response.fields) && ok
            ok := (← checkEqBytes s!"{label}: arm A and arm B parsed bodies are identical"
              armA.response.body armB.response.body) && ok
            pure ok
        | _, _ => do
            reportFailure s!"{label}: both arms observed a response for wire parity"
              "at least one arm produced no observable exchange"
            pure false
      pure (armAResult.ok && armBResult.ok && armCOk && parityOk)

def runInlineV030EagerFastpathFallbackStageChildRow : IO Bool := do
  let label := "H2FP23 inline-v030-eager-fastpath-fallback"
  let dumpPath ← stageDumpPath "inline-fastpath" "H2FP23"
  removeStageDump dumpPath
  let child ← IO.Process.spawn {
    cmd := "/proc/self/exe",
    env := #[("H2_STAGE_CHILD_ROW", some "H2FP23"),
            ("H2_STAGE_CHILD_DUMP", some dumpPath),
            ("H2_STAGE_INSTRUMENT", some (dumpPath ++ "|1"))],
    stdout := .inherit, stderr := .inherit, inheritEnv := true }
  let code ← child.wait
  removeStageDump dumpPath
  if code == 0 then do
    reportPass s!"{label}: the diagnostic child passed every assertion"
    pure true
  else do
    reportFailure s!"{label}: the diagnostic child exited nonzero"
      s!"exit status {code}"
    pure false

def runInlineV030EagerFastpathFallback : IO Bool :=
  runInlineV030EagerFastpathFallbackStageChildRow

/-! ## Contract run -/

def run : IO Bool := do
  let fastWireParity ← runFastWireParity
  let inlineEntryPoints ← runInlineEntryPoints
  let fallbackControls ← runFallbackControls
  let flowControl ← runFlowControl
  let typedFailures ← runTypedFailures
  let resetStop ← runResetStop
  let boundedBuffering ← runBoundedBuffering
  let attestedWireParity ← runAttestedInlineWireParity
  let attestedEntryPoints ← runAttestedInlineEntryPoints
  let attestedFallbackGates ← runAttestedFallbackGates
  let attestedFlowControl ← runAttestedInlineFlowControl
  let attestedHeadOnlyBodyless ← runAttestedInlineHeadOnlyBodyless
  let attestedGatedSource ← runAttestedInlineGatedSource
  let attestedMailboxWireParity ← runAttestedMailboxWireParity
  let attestedMailboxFallbackGates ← runAttestedMailboxFallbackGates
  let attestedMailboxBodyfulRequest ← runAttestedMailboxBodyfulRequest
  let attestedMailboxFlowControl ← runAttestedMailboxFlowControl
  let attestedMailboxHeadOnlyBodyless ← runAttestedMailboxHeadOnlyBodyless
  let attestedMailboxResetFailures ← runAttestedMailboxResetFailures
  let immediateDataNoLookahead ← runImmediateDataNoLookahead
  let inlineOwnerLaneFastpath ← runInlineOwnerLaneFastpath
  let inlineOwnerLaneGatedFallback ← runInlineOwnerLaneGatedFallback
  let inlineV030EagerFastpathFallback ← runInlineV030EagerFastpathFallback
  pure (fastWireParity && inlineEntryPoints && fallbackControls && flowControl
    && typedFailures && resetStop && boundedBuffering && attestedWireParity
    && attestedEntryPoints && attestedFallbackGates && attestedFlowControl
    && attestedHeadOnlyBodyless && attestedGatedSource && attestedMailboxWireParity
    && attestedMailboxFallbackGates && attestedMailboxBodyfulRequest
    && attestedMailboxFlowControl && attestedMailboxHeadOnlyBodyless
    && attestedMailboxResetFailures && immediateDataNoLookahead
    && inlineOwnerLaneFastpath && inlineOwnerLaneGatedFallback
    && inlineV030EagerFastpathFallback)

end H2InlineFastPathContract

open H2InlineFastPathContract

def main : IO UInt32 := do
  let passed ← match ← IO.getEnv stageChildRowVariable with
    | some rowId =>
        match rowId with
        | "H2FP21" => runInlineOwnerLaneFastpathChild
        | "H2FP22" => runInlineOwnerLaneGatedFallbackChild
        | "H2FP23" => runInlineV030Child
        | other => do
            reportFailure s!"inline fast-path diagnostic child: known row {other}"
              "the H2_STAGE_CHILD_ROW value names no inline fast-path row"
            pure false
    | none => run
  if passed then
    IO.println "H2 inline fast-path contract: all assertions passed"
  else
    IO.println "H2 inline fast-path contract: at least one assertion failed"
  (← IO.getStdout).flush
  IO.Process.exit (if passed then 0 else 1)
