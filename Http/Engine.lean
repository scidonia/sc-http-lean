/-
  The exchange engine.

  One pure state machine drives one HTTP/1.1 exchange. `start` renders the request head and the
  engine emits the request head and body once; `step` takes the bytes a transport received, or
  the end-of-input, deadline, and cancellation signals the adapter supplies, and emits the
  actions the transport must perform in order: the response head, body chunks, the trailer
  section, completion, or a typed failure.

  The engine invokes no `IO` action, reads no clock, and uses no runtime adapter. Its exchange
  state retains no request or response body bytes; `start` returns request bytes as write actions
  and response chunks are emitted as body actions. `Init.System.IO` is reachable through Lean's
  implicit prelude, but this module does not invoke it. Deadline and cancellation are explicit
  `Input` values so the adapter owns the only effect, and the response decoder is
  the one in `Http.Wire.Body`. The engine adds the exchange policy around that decoder: it
  delivers a newly parsed head once and clears it, drains the decoder's two-part completion in
  one step, validates a completed trailer section against the caller's limits before adopting
  it, and classifies post-completion bytes and end-of-input as typed outcomes.

  A final `101 Switching Protocols` is decided at the head, before body framing: a clean one
  delivers the head followed by one terminal `switchProtocols` action carrying the exact bytes
  already read after the head, and a `101` that names `Content-Length` or `Transfer-Encoding` is
  refused with `WireError.unsupportedProtocolSwitch`. `Http.Wire.framingFor` and the public
  decoder still refuse `101` for callers that read a response body.

  The response head is delivered before any body bytes; body bytes are not accumulated; and a
  completed state emits no body chunk and does not repeat completion.
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Head
import Http.Wire.Body

namespace Http.Engine

open Http
open Http.Wire

/-! ## Actions, inputs, and state -/

/-- Why an exchange stopped. A wire failure carries the codec's typed error; the deadline and
cancellation failures carry the adapter's abstract signals. -/
inductive Failure where
  /-- The response decoder refused the bytes it read. -/
  | wire (error : WireError)
  /-- The request itself cannot be written: it names both whole-body bytes and a body source, so
  neither body form can be chosen without silently discarding the other. Nothing was written. -/
  | invalidRequestBody (detail : String)
  /-- The adapter reported that the deadline passed. -/
  | deadlineExpired
  /-- The adapter reported that the exchange was cancelled. -/
  | cancelled
deriving Repr, BEq, DecidableEq

/-- One action the exchange asks its transport to take, in order. -/
inductive Action where
  /-- Write the rendered request head. Emitted exactly once, by `start`. -/
  | writeRequestHead (bytes : ByteArray)
  /-- Write the whole request body. Emitted exactly once, by `start`, even when it is empty, for
  a request that carries no body source. -/
  | writeRequestBody (bytes : ByteArray)
  /-- Write a request body pulled from the request's own source, one piece at a time. Emitted
  exactly once, by `start`, for a source-backed request, instead of `writeRequestBody`. The
  declared length is the source's own metadata: equality of this action compares that metadata
  only, never the source or its pieces, which a transport checks separately. -/
  | writeRequestBodySource (declaredLength : Option Nat)
  /-- Deliver the newly parsed final response head, exactly once. -/
  | responseHead (head : ResponseHead)
  /-- Deliver one nonempty body chunk as it arrived. -/
  | bodyChunk (bytes : ByteArray)
  /-- Deliver the trailer section, empty when the message carried none. -/
  | trailers (fields : Array Header)
  /-- The exchange completed. -/
  | complete
  /-- The response switched protocols at its head. The exchange ends here: the carrier and the
  bytes after the response head belong to the caller, and no body, trailer, or completion action
  follows. `prefetched` is every byte the transport had already read after the response-head
  terminator — the caller's first payload input — including an empty array. -/
  | switchProtocols (prefetched : ByteArray)
  /-- The exchange failed; nothing further is emitted. -/
  | fail (failure : Failure)
deriving BEq

/-- What a transport hands the engine: received bytes, the end of the input, or an abstract
deadline or cancellation signal. The engine reads no clock. -/
inductive Input where
  /-- Bytes the transport received. -/
  | received (bytes : ByteArray)
  /-- The peer's end of input. -/
  | endOfInput
  /-- The adapter's deadline signal. -/
  | deadline
  /-- The adapter's cancellation signal. -/
  | cancel
deriving BEq, DecidableEq

/-- Where the exchange is. A completed, switched, or failed exchange emits nothing further; a
completed one absorbs later input and refuses nonempty bytes without repeating completion. -/
inductive Mode where
  /-- The exchange is still consuming the response. -/
  | receiving
  /-- The exchange completed. -/
  | complete
  /-- The response switched protocols at its head. The engine is out of the exchange: the caller
  owns the carrier and the bytes after the head, and later input emits nothing. -/
  | switched
  /-- The exchange stopped on a failure. -/
  | failed (failure : Failure)
deriving Repr, BEq, DecidableEq

/-- One exchange's state: the caller's limits, the response decoder's continuation, and the
engine's mode. The request body and the delivered response head are not retained. -/
structure State where
  /-- The caller's head, line, and field bounds, also used by the decoder. -/
  limits : Limits
  /-- The decoder's continuation; its delivered head is cleared after emission. -/
  decoder : DecoderState := DecoderState.initial
  /-- Where the exchange is. -/
  mode : Mode := .receiving

/-- One pure transition: the successor state and the ordered actions the transport must
perform. -/
structure Transition where
  /-- The successor state. -/
  state : State
  /-- The actions, in the order the transport must perform them. -/
  actions : Array Action

/-! ## Shared observations -/

/-- The request-body write action `start` emits for `request`: the whole-body form when no source
is present, and the source marker otherwise. The caller must first establish that the request's two
body forms do not conflict, which `Request.bodyConflict?` reports. -/
def requestBodyAction (request : Request) : Action :=
  match request.bodySource with
  | some source => .writeRequestBodySource source.length
  | none => .writeRequestBody request.body

/-- The request-write actions in an action trace. -/
def requestWrites (actions : Array Action) : Array Action :=
  actions.filter fun action =>
    match action with
    | .writeRequestHead _ | .writeRequestBody _ | .writeRequestBodySource _ => true
    | _ => false

/-- One lowercase hexadecimal digit. -/
private def hexDigitChar (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

/-- A decimal count as lowercase hexadecimal digits, most significant first. -/
private def hexDigits (n : Nat) : List Char :=
  let rec go (n : Nat) (acc : List Char) : List Char :=
    if n < 16 then hexDigitChar n :: acc
    else go (n / 16) (hexDigitChar (n % 16) :: acc)
  go n []

/-- The size line of one HTTP chunk: its lowercase hexadecimal byte count and CRLF. A transport
writing an unknown-length source emits this before each nonempty piece. -/
def chunkSizeLine (size : Nat) : ByteArray :=
  String.toUTF8 (String.ofList (hexDigits size) ++ "\r\n")

/-- The empty final chunk that ends a chunked request body. -/
def chunkTerminator : ByteArray :=
  String.toUTF8 "0\r\n\r\n"

/-- The body chunks in an action trace. -/
def bodyChunks (actions : Array Action) : Array ByteArray :=
  actions.filterMap fun action =>
    match action with
    | .bodyChunk bytes => some bytes
    | _ => none

/-- Whether a trace carries no body chunk after a completion action. -/
def noBodyAfterComplete : List Action → Bool
  | [] => true
  | .complete :: rest =>
      !rest.any (fun action => match action with
        | .bodyChunk _ => true
        | _ => false)
  | .bodyChunk _ :: rest => noBodyAfterComplete rest
  | _ :: rest => noBodyAfterComplete rest

/-- A field's octets as the decoder stores them: the name, the colon, and the value. `Header.value`
is one character per octet, so `length` is its octet count. -/
def fieldOctets (header : Header) : Nat :=
  header.name.toUTF8.size + 1 + header.value.length

/-- The octets a state retains: the unfinished decoder line plus the stored trailer fields. -/
def retainedOctets (state : State) : Nat :=
  state.decoder.retainedHead.size +
    state.decoder.trailers.foldl (fun total header => total + fieldOctets header) 0

/-- Every bound a state must satisfy: the caller's limits, no retained response head, the
unfinished line within `maxHeadBytes`, the trailer count within `maxHeaderFields`, each stored
trailer field within `maxHeadBytes`, and the total retained octets within
`maxHeadBytes + maxHeaderFields * maxHeadBytes`. -/
def retainedStateWithin (limits : Limits) (state : State) : Prop :=
  state.limits = limits ∧
  state.decoder.head? = none ∧
  state.decoder.retainedHead.size ≤ limits.maxHeadBytes ∧
  state.decoder.trailers.size ≤ limits.maxHeaderFields ∧
  (∀ header ∈ state.decoder.trailers,
    fieldOctets header ≤ limits.maxHeadBytes) ∧
  retainedOctets state ≤
    limits.maxHeadBytes + limits.maxHeaderFields * limits.maxHeadBytes

/-! ## The engine's decoder glue -/

/-- The first limit a trailer section violates, if any. The decoder bounds an unfinished trailer
line and a trailer count as it scans, but a completed field line it has parsed is not itself
re-checked, so the engine refuses a parsed section over either bound before adopting it. -/
private def trailerRefusal (limits : Limits) (fields : Array Header) : Option WireError :=
  if limits.maxHeaderFields < fields.size then
    some (.tooManyHeaderFields limits.maxHeaderFields)
  else if fields.all (fun header => fieldOctets header ≤ limits.maxHeadBytes) then
    none
  else
    some (.lineTooLarge limits.maxHeadBytes)

/-- Stop the exchange, retaining the previous bounded decoder and clearing its delivered head.
A failed exchange emits nothing after this action. -/
private def stopWith (state : State) (failure : Failure) : Transition :=
  { state :=
      { state with
        mode := .failed failure
        decoder := { state.decoder with head? := none } }
    actions := #[.fail failure] }

/-- Complete the exchange: emit the trailer section and the completion action after the prefix.
The stored decoder keeps the successor's unfinished line (empty once complete) and the trailer
section, and its delivered head is cleared. -/
private def completeWith (state : State) (decoder : DecoderState) (trailers : Array Header)
    (prior : Array Action) : Transition :=
  { state :=
      { state with
        mode := .complete
        decoder := { decoder with phase := .terminal, trailers := trailers, head? := none } }
    actions := prior ++ #[.trailers trailers, .complete] }

/-- Complete from an observation without a decoder successor, validating the trailer section
before adopting it. -/
private def finish (state : State) (trailers : Array Header) (prior : Array Action) : Transition :=
  match trailerRefusal state.limits trailers with
  | some error => stopWith state (.wire error)
  | none => completeWith state state.decoder trailers prior

/-- The terminal observation the decoder reports for a successor that reached `.complete`: with
empty input its transition is the terminal one carrying the accumulated trailer section. -/
private theorem step_complete_empty (limits : Limits) (decoder : DecoderState)
    (h : decoder.phase = .complete) :
    Decoder.step limits decoder ByteArray.empty = .terminal decoder.trailers := by
  unfold Decoder.step
  rw [h]
  simp

/-- Drain a `.complete` decoder successor: run its empty-input transition and take the trailer
section its `.terminal` observation reports. The other outcomes are impossible for a
`.complete` decoder, which `step_complete_empty` establishes. -/
private def drain (limits : Limits) (decoder : DecoderState)
    (hcomplete : decoder.phase = .complete) : Array Header :=
  match hstep : Decoder.step limits decoder ByteArray.empty with
  | .terminal trailers => trailers
  | .needMore next =>
      False.elim (by
        have hterm := step_complete_empty limits decoder hcomplete
        rw [hterm] at hstep
        cases hstep)
  | .data bytes next =>
      False.elim (by
        have hterm := step_complete_empty limits decoder hcomplete
        rw [hterm] at hstep
        cases hstep)
  | .error error =>
      False.elim (by
        have hterm := step_complete_empty limits decoder hcomplete
        rw [hterm] at hstep
        cases hstep)

/-- The drained terminal observation of a `.complete` decoder is its trailer section. -/
private theorem drain_complete (limits : Limits) (decoder : DecoderState)
    (h : decoder.phase = .complete) :
    drain limits decoder h = decoder.trailers := by
  obtain ⟨method, phase, retainedHead, head?, trailers⟩ := decoder
  cases phase with
  | complete => simp [drain, Decoder.step]
  | head => cases h
  | fixed remaining => cases h
  | chunkSize => cases h
  | chunkData remaining => cases h
  | chunkDataEnd => cases h
  | trailers => cases h
  | untilClose => cases h
  | terminal => cases h

/-- Adopt a decoder successor. The successor's parsed trailer section is validated first; a
refusal emits only the failure, retains the previous bounded state, and emits no body bytes from
this transition. On success the newly parsed head is emitted before the body bytes, and a
successor whose phase is `.complete` drains the decoder's following empty-input transition —
`Decoder.step` reports `.terminal` with the trailer section — and emits those trailers and
`.complete` in this same step, so the adapter needs no extra read. -/
private def adopt (state : State) (next : DecoderState) (body : Option ByteArray) : Transition :=
  match trailerRefusal state.limits next.trailers with
  | some error => stopWith state (.wire error)
  | none =>
      let headActions : Array Action :=
        match next.head? with
        | some head => #[.responseHead head]
        | none => #[]
      let bodyActions : Array Action :=
        match body with
        | some bytes => if bytes.isEmpty then #[] else #[.bodyChunk bytes]
        | none => #[]
      if hphase : next.phase = .complete then
        completeWith state next (drain state.limits next hphase) (headActions ++ bodyActions)
      else
        { state := { state with decoder := { next with head? := none } }
          actions := headActions ++ bodyActions }

/-- Turn one decoder outcome into an exchange transition. -/
private def applyOutcome (state : State) (outcome : DecodeOutcome) : Transition :=
  match outcome with
  | .terminal trailers => finish state trailers #[]
  | .error error => stopWith state (.wire error)
  | .needMore next => adopt state next none
  | .data bytes next => adopt state next (some bytes)

/-- End the exchange at a switching response head: deliver the head, then the exact prefetched
suffix, and hand ownership of the connection to the caller. No body, trailer, or completion
follows. -/
private def switchTo (state : State) (head : ResponseHead) (prefetched : ByteArray) : Transition :=
  { state :=
      { state with
        mode := .switched
        decoder :=
          { state.decoder with phase := .terminal, retainedHead := .empty, head? := none } }
    actions := #[.responseHead head, .switchProtocols prefetched] }

/-- Read received bytes while the exchange is receiving. While the decoder is reading the head,
resolve the final head once: an error stops with that wire error, an unfinished tail is adopted as
the retained head, a final `101` switches cleanly or is refused when it carries a framing field
without validating that field's value, and any other final head is framed and advanced through
`Decoder.stepResolvedHead` without re-parsing. In every other phase the decoder itself advances. -/
private def receivedStep (state : State) (bytes : ByteArray) : Transition :=
  match state.decoder.phase with
  | .head =>
      let input :=
        if state.decoder.retainedHead.isEmpty then bytes
        else state.decoder.retainedHead ++ bytes
      match Decoder.resolveHead state.limits state.decoder.method input with
      | .error error => stopWith state (.wire error)
      | .incomplete retained =>
          applyOutcome state (.needMore { state.decoder with retainedHead := retained })
      | .finalHead head rest =>
          if head.status.code == 101 then
            if (headerValues head.headers "content-length").isEmpty &&
                (headerValues head.headers "transfer-encoding").isEmpty then
              switchTo state head rest
            else
              stopWith state (.wire .unsupportedProtocolSwitch)
          else
            applyOutcome state
              (Decoder.stepResolvedHead state.limits state.decoder head rest)
  | _ => applyOutcome state (Decoder.step state.limits state.decoder bytes)

/-- The transition the peer's end of input causes. This is the decoder's end-of-input
classification: an unfinished head, a short fixed body, and an unfinished chunked body are
distinct typed failures, while a fixed body owing nothing and a close-delimited body complete,
and a body that has just ended reports its trailer section and completes. -/
private def eofTransition (state : State) : Transition :=
  match state.decoder.phase with
  | .head => stopWith state (.wire .headIncomplete)
  | .fixed 0 => completeWith state state.decoder #[] #[]
  | .fixed (.succ remaining) => stopWith state (.wire (.bodyTooShort (.succ remaining)))
  | .chunkSize => stopWith state (.wire .chunkIncomplete)
  | .chunkData _ => stopWith state (.wire .chunkIncomplete)
  | .chunkDataEnd => stopWith state (.wire .chunkIncomplete)
  | .trailers => stopWith state (.wire .chunkIncomplete)
  | .untilClose => completeWith state state.decoder #[] #[]
  | .complete => completeWith state state.decoder state.decoder.trailers #[]
  | .terminal => completeWith state state.decoder #[] #[]

/-! ## The public entry points -/

/-- Start one exchange: render the request head with the chosen connection mode, emit it followed
by exactly one request-body write, and begin receiving the response. The mode defaults to closing,
so a caller that names no mode keeps its one-exchange-per-connection behaviour. The upgrade mode
writes the generated `Connection: Upgrade` field and requires the request to carry an `Upgrade`
field; a request without one starts failed with the renderer's typed `.missingUpgrade` and emits
no write action.

A request that carries both whole-body bytes and a body source is refused first, with
`Failure.invalidRequestBody`, before the head is rendered and before any write action is emitted,
so neither body form can silently win. On a render refusal the exchange starts failed and emits
only the failure. A source-backed request emits `writeRequestBodySource` instead of
`writeRequestBody`; the transport pulls the pieces from the request's own source. -/
def start (limits : Limits) (request : Request) (connection : ConnectionMode := .closing) :
    Transition :=
  match request.bodyConflict? with
  | some detail =>
      { state :=
          { limits := limits
            decoder := DecoderState.initialFor request.method
            mode := .failed (.invalidRequestBody detail) }
        actions := #[.fail (.invalidRequestBody detail)] }
  | none =>
      match renderRequestHead request connection with
      | .error error =>
          { state :=
              { limits := limits
                decoder := DecoderState.initialFor request.method
                mode := .failed (.wire error) }
            actions := #[.fail (.wire error)] }
      | .ok head =>
          { state :=
              { limits := limits
                decoder := DecoderState.initialFor request.method }
            actions := #[.writeRequestHead head, requestBodyAction request] }

/-- One exchange transition. A completed exchange absorbs later input: empty bytes and the
signals emit nothing, and nonempty bytes yield the typed trailing-byte failure without repeating
completion. A switched or failed exchange emits nothing: a switched response's bytes belong to the
caller's protocol. A receiving exchange decides a `101` at the head and otherwise decodes received
bytes (the decoder's own error becomes the failure), classifying end of input, the deadline, and
cancellation. -/
def step (state : State) (input : Input) : Transition :=
  match state.mode with
  | .complete =>
      match input with
      | .received bytes =>
          if bytes.isEmpty then
            { state := state, actions := #[] }
          else
            { state := state, actions := #[.fail (.wire (.trailingBytes bytes.size))] }
      | .endOfInput => { state := state, actions := #[] }
      | .deadline => { state := state, actions := #[] }
      | .cancel => { state := state, actions := #[] }
  | .switched => { state := state, actions := #[] }
  | .failed _ => { state := state, actions := #[] }
  | .receiving =>
      match input with
      | .received bytes => receivedStep state bytes
      | .endOfInput => eofTransition state
      | .deadline => stopWith state .deadlineExpired
      | .cancel => stopWith state .cancelled

/-! ## Bounds on the decoder successor -/

/-- A fold over a list keeps each element's octets within `limit`, so the total is at most the
element count times `limit`. -/
private theorem list_fieldOctets_foldl_le (fields : List Header) (limit acc : Nat)
    (h : ∀ header ∈ fields, fieldOctets header ≤ limit) :
    fields.foldl (fun total header => total + fieldOctets header) acc
      ≤ acc + fields.length * limit := by
  induction fields generalizing acc with
  | nil => simp
  | cons head tail ih =>
      have hhead : fieldOctets head ≤ limit := h head (List.mem_cons_self ..)
      have htail : ∀ header ∈ tail, fieldOctets header ≤ limit :=
        fun header hmem => h header (List.mem_cons_of_mem head hmem)
      have ih0 := ih (acc + fieldOctets head) htail
      simp only [List.foldl_cons, List.length_cons]
      have hstep : acc + fieldOctets head + tail.length * limit
          ≤ acc + (tail.length + 1) * limit := by
        rw [Nat.succ_mul]
        omega
      omega

/-- The same fold over an array is at most its element count times `limit`. -/
private theorem array_fieldOctets_foldl_le (fields : Array Header) (limit : Nat)
    (h : ∀ header ∈ fields, fieldOctets header ≤ limit) :
    fields.foldl (fun total header => total + fieldOctets header) 0
      ≤ fields.size * limit := by
  rw [← Array.foldl_toList]
  have hlist : ∀ header ∈ fields.toList, fieldOctets header ≤ limit :=
    fun header hmem => h header (Array.mem_def.mpr hmem)
  have hres := list_fieldOctets_foldl_le fields.toList limit 0 hlist
  rw [Array.length_toList] at hres
  simpa using hres

/-- When every stored trailer field is within `maxHeadBytes` and their count within
`maxHeaderFields`, the retained octets are within the configured total. -/
private theorem retainedOctets_le_of_parts (state : State) (limits : Limits)
    (hret : state.decoder.retainedHead.size ≤ limits.maxHeadBytes)
    (hcount : state.decoder.trailers.size ≤ limits.maxHeaderFields)
    (hfield : ∀ header ∈ state.decoder.trailers, fieldOctets header ≤ limits.maxHeadBytes) :
    retainedOctets state ≤
      limits.maxHeadBytes + limits.maxHeaderFields * limits.maxHeadBytes := by
  unfold retainedOctets
  have hsum := array_fieldOctets_foldl_le state.decoder.trailers limits.maxHeadBytes hfield
  have hmul := Nat.mul_le_mul_right limits.maxHeadBytes hcount
  exact Nat.add_le_add hret (Nat.le_trans hsum hmul)

/-- Assemble the bound from its parts. -/
private theorem retainedStateWithin_of_parts (limits : Limits) (state : State)
    (hlim : state.limits = limits)
    (hhead : state.decoder.head? = none)
    (hret : state.decoder.retainedHead.size ≤ limits.maxHeadBytes)
    (hcount : state.decoder.trailers.size ≤ limits.maxHeaderFields)
    (hfield : ∀ header ∈ state.decoder.trailers, fieldOctets header ≤ limits.maxHeadBytes) :
    retainedStateWithin limits state := by
  unfold retainedStateWithin
  exact ⟨hlim, hhead, hret, hcount, hfield,
    retainedOctets_le_of_parts state limits hret hcount hfield⟩

/-- A state whose trailer count is over the configured limit is refused before it is adopted. -/
private theorem trailerRefusal_none_count (limits : Limits) (fields : Array Header)
    (h : trailerRefusal limits fields = none) :
    fields.size ≤ limits.maxHeaderFields := by
  unfold trailerRefusal at h
  by_cases hc : limits.maxHeaderFields < fields.size
  · simp [hc] at h
  · exact Nat.not_lt.mp hc

/-- A state whose trailer section the engine adopts stores no field over `maxHeadBytes`. -/
private theorem trailerRefusal_none_field (limits : Limits) (fields : Array Header)
    (h : trailerRefusal limits fields = none) :
    ∀ header ∈ fields, fieldOctets header ≤ limits.maxHeadBytes := by
  unfold trailerRefusal at h
  by_cases hc : limits.maxHeaderFields < fields.size
  · simp [hc] at h
  · cases ha : fields.all (fun header => fieldOctets header ≤ limits.maxHeadBytes) with
    | true =>
        intro header hmem
        have hall := Array.all_eq_true.mp ha
        rw [Array.mem_def] at hmem
        obtain ⟨i, hi, hget⟩ := List.mem_iff_getElem.mp hmem
        have hsize : i < fields.size := by
          rw [← Array.length_toList]
          exact hi
        have hp := hall i hsize
        have hEq : fields[i] = header := by
          rw [← hget]
          exact (Array.getElem_toList hi).symm
        simpa [hEq] using hp
    | false =>
        simp [hc, ha] at h

/-! ## Helpers for the resolved-head transition and outcome adoption -/

private theorem stepFixed_preserves_bound (limits : Limits) (state : DecoderState)
    (remaining : Nat) (input : ByteArray)
    (h : state.retainedHead.size ≤ limits.maxHeadBytes) :
    (match (Decoder.stepFixed state remaining input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepFixed
  by_cases h0 : (remaining == 0) = true
  · rw [ite_eq_left h0]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
      simpa using h
    · rw [ite_eq_right hi]
      simp only [DecodeOutcome.nextState?]
  · rw [ite_eq_right h0]
    by_cases hi : (input.size == 0) = true
    · rw [ite_eq_left hi]
      simp only [DecodeOutcome.nextState?]
      simp
    · rw [ite_eq_right hi]
      by_cases hgt : input.size > remaining
      · rw [ite_eq_left hgt]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right hgt]
        simp only [DecodeOutcome.nextState?]
        simp

private theorem stepUntilClose_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepUntilClose state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepUntilClose
  by_cases hi : (input.size == 0) = true
  · rw [ite_eq_left hi]
    simp only [DecodeOutcome.nextState?]
    simp
  · rw [ite_eq_right hi]
    simp only [DecodeOutcome.nextState?]
    simp

private theorem stepChunked_preserves_bound (limits : Limits) (state : DecoderState)
    (input : ByteArray) :
    (match (Decoder.stepChunked limits state input).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepChunked
  dsimp only
  cases hs : Decoder.chunkScan limits (state.retainedHead ++ input) 0 state.phase
      state.trailers #[] with
  | failed e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | finished stop pieces trailers =>
      dsimp only
      by_cases ht : stop < (state.retainedHead ++ input).size
      · rw [ite_eq_left ht]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right ht]
        by_cases hd : ((concatBytes pieces).size == 0) = true
        · rw [ite_eq_left hd]
          simp only [DecodeOutcome.nextState?]
          simp
        · rw [ite_eq_right hd]
          simp only [DecodeOutcome.nextState?]
          simp
  | needMore phase retained pieces trailers =>
      dsimp only
      by_cases hb : retained.size > limits.maxHeadBytes
      · rw [ite_eq_left hb]
        simp only [DecodeOutcome.nextState?]
      · rw [ite_eq_right hb]
        by_cases hd : ((concatBytes pieces).size == 0) = true
        · rw [ite_eq_left hd]
          simp only [DecodeOutcome.nextState?]
          omega
        · rw [ite_eq_right hd]
          simp only [DecodeOutcome.nextState?]
          omega

private theorem stepResolvedHead_preserves_bound (limits : Limits) (state : DecoderState)
    (head : ResponseHead) (rest : ByteArray) :
    (match (Decoder.stepResolvedHead limits state head rest).nextState? with
     | none => True
     | some next => next.retainedHead.size ≤ limits.maxHeadBytes) := by
  unfold Decoder.stepResolvedHead
  dsimp only
  cases hf : framingFor state.method head.status head.headers with
  | error e =>
      dsimp only
      simp only [DecodeOutcome.nextState?]
  | ok framing =>
      cases framing with
      | noBody =>
          dsimp only
          by_cases hr : (rest.size == 0) = true
          · rw [ite_eq_left hr]
            simp only [DecodeOutcome.nextState?]
            simp
          · rw [ite_eq_right hr]
            simp only [DecodeOutcome.nextState?]
      | fixed n =>
          cases n with
          | zero =>
              dsimp only
              by_cases hr : (rest.size == 0) = true
              · rw [ite_eq_left hr]
                simp only [DecodeOutcome.nextState?]
                simp
              · rw [ite_eq_right hr]
                simp only [DecodeOutcome.nextState?]
          | succ k =>
              dsimp only
              exact stepFixed_preserves_bound limits
                { method := state.method, phase := DecoderPhase.fixed (Nat.succ k),
                  retainedHead := ByteArray.empty, head? := some head,
                  trailers := state.trailers } (Nat.succ k) rest (by simp)
      | chunked =>
          dsimp only
          exact stepChunked_preserves_bound limits
            { method := state.method, phase := DecoderPhase.chunkSize,
              retainedHead := ByteArray.empty, head? := some head,
              trailers := #[] } rest
      | untilClose =>
          dsimp only
          exact stepUntilClose_preserves_bound limits
            { method := state.method, phase := state.phase,
              retainedHead := ByteArray.empty, head? := some head,
              trailers := state.trailers } rest

private theorem noBodyAfterComplete_applyOutcome (state : State) (outcome : DecodeOutcome) :
    noBodyAfterComplete (applyOutcome state outcome).actions.toList = true := by
  cases outcome with
  | terminal trailers =>
      dsimp only [applyOutcome]
      unfold finish
      cases href : trailerRefusal state.limits trailers with
      | some error => simp [stopWith, noBodyAfterComplete]
      | none => simp [completeWith, noBodyAfterComplete]
  | error error => simp [applyOutcome, stopWith, noBodyAfterComplete]
  | needMore next =>
      dsimp only [applyOutcome]
      unfold adopt
      cases href : trailerRefusal state.limits next.trailers with
      | some error => simp [stopWith, noBodyAfterComplete]
      | none =>
          cases hh : next.head? with
          | none =>
              by_cases hp : next.phase = .complete
              · simp [hp, completeWith, noBodyAfterComplete]
              · simp [hp, noBodyAfterComplete]
          | some head =>
              by_cases hp : next.phase = .complete
              · simp [hp, completeWith, noBodyAfterComplete]
              · simp [hp, noBodyAfterComplete]
  | data bytes next =>
      dsimp only [applyOutcome]
      unfold adopt
      cases href : trailerRefusal state.limits next.trailers with
      | some error => simp [stopWith, noBodyAfterComplete]
      | none =>
          cases hh : next.head? with
          | none =>
              by_cases hp : next.phase = .complete
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, completeWith, noBodyAfterComplete]
                · simp [hp, hb, completeWith, noBodyAfterComplete]
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, noBodyAfterComplete]
                · simp [hp, hb, noBodyAfterComplete]
          | some head =>
              by_cases hp : next.phase = .complete
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, completeWith, noBodyAfterComplete]
                · simp [hp, hb, completeWith, noBodyAfterComplete]
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, noBodyAfterComplete]
                · simp [hp, hb, noBodyAfterComplete]

private theorem requestWrites_applyOutcome (state : State) (outcome : DecodeOutcome) :
    requestWrites (applyOutcome state outcome).actions = #[] := by
  cases outcome with
  | terminal trailers =>
      dsimp only [applyOutcome]
      unfold finish
      cases href : trailerRefusal state.limits trailers with
      | some error => simp [stopWith, requestWrites]
      | none => simp [completeWith, requestWrites]
  | error error => simp [applyOutcome, stopWith, requestWrites]
  | needMore next =>
      dsimp only [applyOutcome]
      unfold adopt
      cases href : trailerRefusal state.limits next.trailers with
      | some error => simp [stopWith, requestWrites]
      | none =>
          cases hh : next.head? with
          | none =>
              by_cases hp : next.phase = .complete
              · simp [hp, completeWith, requestWrites]
              · simp [hp, requestWrites]
          | some head =>
              by_cases hp : next.phase = .complete
              · simp [hp, completeWith, requestWrites]
              · simp [hp, requestWrites]
  | data bytes next =>
      dsimp only [applyOutcome]
      unfold adopt
      cases href : trailerRefusal state.limits next.trailers with
      | some error => simp [stopWith, requestWrites]
      | none =>
          cases hh : next.head? with
          | none =>
              by_cases hp : next.phase = .complete
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, completeWith, requestWrites]
                · simp [hp, hb, completeWith, requestWrites]
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, requestWrites]
                · simp [hp, hb, requestWrites]
          | some head =>
              by_cases hp : next.phase = .complete
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, completeWith, requestWrites]
                · simp [hp, hb, completeWith, requestWrites]
              · by_cases hb : bytes.isEmpty = true
                · simp [hp, hb, requestWrites]
                · simp [hp, hb, requestWrites]

/-- Avoiding an append when the retained head is empty yields the same combined input. -/
private theorem retained_append_input (state : DecoderState) (bytes : ByteArray) :
    (if state.retainedHead.isEmpty = true then bytes
     else state.retainedHead ++ bytes) = state.retainedHead ++ bytes := by
  by_cases h : state.retainedHead.isEmpty = true
  · rw [ite_eq_left h]
    have h0 : state.retainedHead.size = 0 := by
      have h' := h
      unfold ByteArray.isEmpty at h'
      simpa using h'
    rw [ByteArray.size_eq_zero_iff.mp h0, ByteArray.empty_append]
  · rw [ite_eq_right h]

private theorem retainedStateWithin_stopWith (limits : Limits) (state : State)
    (h : retainedStateWithin limits state) (failure : Failure) :
    retainedStateWithin limits (stopWith state failure).state := by
  unfold retainedStateWithin at h
  obtain ⟨hlim, hhead, hret, hcount, hfield, htotal⟩ := h
  unfold retainedStateWithin stopWith
  dsimp only
  refine ⟨hlim, by simp, ?_, ?_, ?_, ?_⟩
  · simpa using hret
  · simpa using hcount
  · intro header hmem
    exact hfield header (by simpa using hmem)
  · simpa [retainedOctets] using htotal

private theorem retainedStateWithin_switchTo (limits : Limits) (state : State)
    (h : retainedStateWithin limits state) (head : ResponseHead) (prefetched : ByteArray) :
    retainedStateWithin limits (switchTo state head prefetched).state := by
  unfold retainedStateWithin at h
  obtain ⟨hlim, hhead, hret, hcount, hfield, htotal⟩ := h
  unfold retainedStateWithin switchTo
  dsimp only
  refine ⟨hlim, by simp, by simp, ?_, ?_, ?_⟩
  · simpa using hcount
  · intro header hmem
    exact hfield header (by simpa using hmem)
  · simp [retainedOctets]
    -- total retained octets drop the cleared retained head
    have hfold := array_fieldOctets_foldl_le state.decoder.trailers limits.maxHeadBytes hfield
    have hmul := Nat.mul_le_mul_right limits.maxHeadBytes hcount
    simpa using Nat.add_le_add (Nat.zero_le limits.maxHeadBytes) (Nat.le_trans hfold hmul)

/-! ## Kernel-checked exchange invariants -/

/-- No body bytes after completion.

Once an exchange completes, neither that action trace nor a later input can deliver body
bytes. A completed state stays complete under every later input. -/
theorem no_body_bytes_after_completion (state : State) (input : Input) :
    noBodyAfterComplete ((step state input).actions.toList) = true ∧
    (state.mode = .complete →
      (step state input).state.mode = .complete ∧
      bodyChunks (step state input).actions = #[]) := by
  constructor
  · cases hm : state.mode with
    | complete =>
        cases hi : input with
        | received bytes =>
            simp only [step, hm]
            split <;> simp [noBodyAfterComplete]
        | endOfInput => simp [step, hm, noBodyAfterComplete]
        | deadline => simp [step, hm, noBodyAfterComplete]
        | cancel => simp [step, hm, noBodyAfterComplete]
    | switched =>
        simp [step, hm, noBodyAfterComplete]
    | failed failure =>
        cases hi : input <;> simp [step, hm, noBodyAfterComplete]
    | receiving =>
        cases hi : input with
        | deadline => simp [step, hm, stopWith, noBodyAfterComplete]
        | cancel => simp [step, hm, stopWith, noBodyAfterComplete]
        | endOfInput =>
            simp only [step, hm]
            unfold eofTransition completeWith stopWith
            cases hp : state.decoder.phase with
            | fixed remaining =>
                cases remaining with
                | zero => simp [noBodyAfterComplete]
                | succ n => simp [noBodyAfterComplete]
            | _ => simp [noBodyAfterComplete]
        | received bytes =>
            simp only [step, hm]
            unfold receivedStep
            cases hphase : state.decoder.phase with
            | head =>
                dsimp only
                generalize hres : Decoder.resolveHead state.limits state.decoder.method
                  (if state.decoder.retainedHead.isEmpty = true then bytes
                   else state.decoder.retainedHead ++ bytes) = resolution
                cases resolution with
                | error error => simp [stopWith, noBodyAfterComplete]
                | incomplete retained =>
                    dsimp only
                    exact noBodyAfterComplete_applyOutcome state
                      (.needMore { state.decoder with retainedHead := retained })
                | finalHead head rest =>
                    dsimp only
                    by_cases h101 : (head.status.code == 101) = true
                    · rw [ite_eq_left h101]
                      by_cases hclean : ((headerValues head.headers "content-length").isEmpty &&
                          (headerValues head.headers "transfer-encoding").isEmpty) = true
                      · rw [ite_eq_left hclean]
                        simp [switchTo, noBodyAfterComplete]
                      · rw [ite_eq_right hclean]
                        simp [stopWith, noBodyAfterComplete]
                    · rw [ite_eq_right h101]
                      exact noBodyAfterComplete_applyOutcome state
                        (Decoder.stepResolvedHead state.limits state.decoder head rest)
            | _ =>
                dsimp only
                cases hstep : Decoder.step state.limits state.decoder bytes with
                | terminal trailers =>
                    unfold applyOutcome finish completeWith stopWith
                    cases href : trailerRefusal state.limits trailers with
                    | some error => simp [href, noBodyAfterComplete]
                    | none => simp [href, noBodyAfterComplete]
                | error error =>
                    unfold applyOutcome stopWith
                    simp [noBodyAfterComplete]
                | needMore next =>
                    unfold applyOutcome adopt completeWith stopWith
                    cases href : trailerRefusal state.limits next.trailers with
                    | some error => simp [href, noBodyAfterComplete]
                    | none =>
                        cases hh : next.head? with
                        | none =>
                            by_cases hp : next.phase = .complete
                            · simp [href, hh, hp, drain_complete state.limits next hp, noBodyAfterComplete]
                            · simp [href, hh, hp, noBodyAfterComplete]
                        | some head =>
                            by_cases hp : next.phase = .complete
                            · simp [href, hh, hp, drain_complete state.limits next hp, noBodyAfterComplete]
                            · simp [href, hh, hp, noBodyAfterComplete]
                | data bytes next =>
                    unfold applyOutcome adopt completeWith stopWith
                    cases href : trailerRefusal state.limits next.trailers with
                    | some error => simp [href, noBodyAfterComplete]
                    | none =>
                        cases hh : next.head? with
                        | none =>
                            by_cases hp : next.phase = .complete
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, noBodyAfterComplete]
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, noBodyAfterComplete]
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, hb, noBodyAfterComplete]
                              · simp [href, hh, hp, hb, noBodyAfterComplete]
                        | some head =>
                            by_cases hp : next.phase = .complete
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, noBodyAfterComplete]
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, noBodyAfterComplete]
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, hb, noBodyAfterComplete]
                              · simp [href, hh, hp, hb, noBodyAfterComplete]
  · intro hcomplete
    cases hm : state.mode with
    | complete =>
        cases hi : input with
        | received bytes =>
            refine ⟨?_, ?_⟩
            · simp only [step, hm]
              split <;> simp [hm]
            · simp only [step, hm]
              split <;> simp [bodyChunks]
        | endOfInput =>
            refine ⟨?_, ?_⟩
            · simp [step, hm]
            · simp [step, hm, bodyChunks]
        | deadline =>
            refine ⟨?_, ?_⟩
            · simp [step, hm]
            · simp [step, hm, bodyChunks]
        | cancel =>
            refine ⟨?_, ?_⟩
            · simp [step, hm]
            · simp [step, hm, bodyChunks]
    | switched => rw [hm] at hcomplete; cases hcomplete
    | failed failure => rw [hm] at hcomplete; cases hcomplete
    | receiving => rw [hm] at hcomplete; cases hcomplete

/-- Request bytes emitted once.

An exclusive, successfully rendered request's head and one body write action occur exactly once,
at `start`, and no step emits a request-write action. The body write is the whole-body form for a
request without a source and the source marker otherwise. -/
theorem request_bytes_emitted_once
    (limits : Limits) (request : Request) (head : ByteArray)
    (rendered : Http.Wire.renderRequestHead request = .ok head)
    (exclusive : request.bodyConflict? = none) :
    requestWrites (start limits request).actions =
      #[.writeRequestHead head, requestBodyAction request] ∧
    ∀ (state : State) (input : Input),
      requestWrites (step state input).actions = #[] := by
  constructor
  · cases hsource : request.bodySource with
    | none =>
        have hconflict : request.bodyConflict? = none := by
          simp [Request.bodyConflict?, hsource]
        simp [start, rendered, requestWrites, requestBodyAction, hsource, hconflict]
    | some source =>
        simp [start, rendered, requestWrites, requestBodyAction, hsource, exclusive]
  · intro state input
    cases hm : state.mode with
    | complete =>
        cases hi : input with
        | received bytes =>
            simp only [step, hm]
            split <;> simp [requestWrites]
        | endOfInput => simp [step, hm, requestWrites]
        | deadline => simp [step, hm, requestWrites]
        | cancel => simp [step, hm, requestWrites]
    | switched =>
        simp [step, hm, requestWrites]
    | failed failure =>
        cases hi : input <;> simp [step, hm, requestWrites]
    | receiving =>
        cases hi : input with
        | deadline => simp [step, hm, stopWith, requestWrites]
        | cancel => simp [step, hm, stopWith, requestWrites]
        | endOfInput =>
            simp only [step, hm]
            unfold eofTransition completeWith stopWith
            cases hp : state.decoder.phase with
            | fixed remaining =>
                cases remaining with
                | zero => simp [requestWrites]
                | succ n => simp [requestWrites]
            | _ => simp [requestWrites]
        | received bytes =>
            simp only [step, hm]
            unfold receivedStep
            cases hphase : state.decoder.phase with
            | head =>
                dsimp only
                generalize hres : Decoder.resolveHead state.limits state.decoder.method
                  (if state.decoder.retainedHead.isEmpty = true then bytes
                   else state.decoder.retainedHead ++ bytes) = resolution
                cases resolution with
                | error error => simp [stopWith, requestWrites]
                | incomplete retained =>
                    dsimp only
                    exact requestWrites_applyOutcome state
                      (.needMore { state.decoder with retainedHead := retained })
                | finalHead head rest =>
                    dsimp only
                    by_cases h101 : (head.status.code == 101) = true
                    · rw [ite_eq_left h101]
                      by_cases hclean : ((headerValues head.headers "content-length").isEmpty &&
                          (headerValues head.headers "transfer-encoding").isEmpty) = true
                      · rw [ite_eq_left hclean]
                        simp [switchTo, requestWrites]
                      · rw [ite_eq_right hclean]
                        simp [stopWith, requestWrites]
                    · rw [ite_eq_right h101]
                      exact requestWrites_applyOutcome state
                        (Decoder.stepResolvedHead state.limits state.decoder head rest)
            | _ =>
                dsimp only
                cases hstep : Decoder.step state.limits state.decoder bytes with
                | terminal trailers =>
                    unfold applyOutcome finish completeWith stopWith
                    cases href : trailerRefusal state.limits trailers with
                    | some error => simp [href, requestWrites]
                    | none => simp [href, requestWrites]
                | error error =>
                    unfold applyOutcome stopWith
                    simp [requestWrites]
                | needMore next =>
                    unfold applyOutcome adopt completeWith stopWith
                    cases href : trailerRefusal state.limits next.trailers with
                    | some error => simp [href, requestWrites]
                    | none =>
                        cases hh : next.head? with
                        | none =>
                            by_cases hp : next.phase = .complete
                            · simp [href, hh, hp, drain_complete state.limits next hp, requestWrites]
                            · simp [href, hh, hp, requestWrites]
                        | some head =>
                            by_cases hp : next.phase = .complete
                            · simp [href, hh, hp, drain_complete state.limits next hp, requestWrites]
                            · simp [href, hh, hp, requestWrites]
                | data bytes next =>
                    unfold applyOutcome adopt completeWith stopWith
                    cases href : trailerRefusal state.limits next.trailers with
                    | some error => simp [href, requestWrites]
                    | none =>
                        cases hh : next.head? with
                        | none =>
                            by_cases hp : next.phase = .complete
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, requestWrites]
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, requestWrites]
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, hb, requestWrites]
                              · simp [href, hh, hp, hb, requestWrites]
                        | some head =>
                            by_cases hp : next.phase = .complete
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, requestWrites]
                              · simp [href, hh, hp, drain_complete state.limits next hp, hb, requestWrites]
                            · by_cases hb : bytes.isEmpty = true
                              · simp [href, hh, hp, hb, requestWrites]
                              · simp [href, hh, hp, hb, requestWrites]

/-- Bounded retained state, including trailers.

Every start state and every step successor keeps the configured limits, retains no delivered
response head, keeps the unfinished line and the trailer fields within the configured bounds, and
refuses an over-limit parsed trailer section before adopting it. -/
theorem retained_state_is_bounded (limits : Limits) (request : Request) :
    retainedStateWithin limits (start limits request).state ∧
    ∀ (state : State) (input : Input),
      retainedStateWithin limits state →
      retainedStateWithin limits (step state input).state := by
  constructor
  · unfold start
    split
    · simp [retainedStateWithin, retainedOctets, DecoderState.initialFor]
    · split <;> simp [retainedStateWithin, retainedOctets, DecoderState.initialFor]
  · intro state input h
    unfold retainedStateWithin at h
    obtain ⟨hlim, hhead, hret, hcount, hfield, htotal⟩ := h
    have hsame : retainedStateWithin limits state := by
      unfold retainedStateWithin
      exact ⟨hlim, hhead, hret, hcount, hfield, htotal⟩
    cases hm : state.mode with
    | complete =>
        cases hi : input with
        | received bytes =>
            simp only [step, hm]
            split <;> exact hsame
        | endOfInput => simpa only [step, hm] using hsame
        | deadline => simpa only [step, hm] using hsame
        | cancel => simpa only [step, hm] using hsame
    | switched =>
        simpa only [step, hm] using hsame
    | failed failure =>
        cases hi : input <;> simpa only [step, hm] using hsame
    | receiving =>
        cases hi : input with
        | deadline =>
            simp only [step, hm]
            unfold stopWith
            refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
            · simpa using hret
            · simpa using hcount
            · simpa using hfield
        | cancel =>
            simp only [step, hm]
            unfold stopWith
            refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
            · simpa using hret
            · simpa using hcount
            · simpa using hfield
        | endOfInput =>
            simp only [step, hm]
            unfold eofTransition completeWith stopWith
            cases hp : state.decoder.phase with
            | head =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simpa using hcount
                · simpa using hfield
            | fixed remaining =>
                cases remaining with
                | zero =>
                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                    · simpa using hret
                    · simp
                    · simp
                | succ n =>
                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                    · simpa using hret
                    · simpa using hcount
                    · simpa using hfield
            | chunkSize =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simpa using hcount
                · simpa using hfield
            | chunkData remaining =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simpa using hcount
                · simpa using hfield
            | chunkDataEnd =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simpa using hcount
                · simpa using hfield
            | trailers =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simpa using hcount
                · simpa using hfield
            | untilClose =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simp
                · simp
            | complete =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simpa using hcount
                · simpa using hfield
            | terminal =>
                refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                · simpa using hret
                · simp
                · simp
        | received bytes =>
            simp only [step, hm]
            unfold receivedStep
            cases hphase : state.decoder.phase with
            | head =>
                dsimp only
                generalize hres : Decoder.resolveHead state.limits state.decoder.method
                  (if state.decoder.retainedHead.isEmpty = true then bytes
                   else state.decoder.retainedHead ++ bytes) = resolution
                cases resolution with
                | error error =>
                    exact retainedStateWithin_stopWith limits state hsame (.wire error)
                | incomplete retained =>
                    let next : DecoderState := { state.decoder with retainedHead := retained }
                    have hstepHead : Decoder.stepHead state.limits state.decoder bytes =
                        .needMore { state.decoder with retainedHead := retained } := by
                      unfold Decoder.stepHead
                      dsimp only
                      rw [← retained_append_input state.decoder bytes]
                      rw [hres]
                    have hstep : Decoder.step state.limits state.decoder bytes =
                        Decoder.stepHead state.limits state.decoder bytes := by
                      unfold Decoder.step
                      rw [hphase]
                    have hb : next.retainedHead.size ≤ state.limits.maxHeadBytes := by
                      have hbound := step_preserves_head_bound state.limits state.decoder bytes
                        (by simpa [hlim] using hret)
                      rw [hstep, hstepHead] at hbound
                      simpa only [DecodeOutcome.nextState?, next] using hbound
                    have hb' : next.retainedHead.size ≤ limits.maxHeadBytes := by
                      rwa [hlim] at hb
                    dsimp only [applyOutcome, adopt]
                    generalize href : trailerRefusal state.limits state.decoder.trailers = refusal
                    cases refusal with
                    | some error =>
                        exact retainedStateWithin_stopWith limits state hsame (.wire error)
                    | none =>
                        simp only [hphase, hhead]
                        exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hcount hfield
                | finalHead head rest =>
                    dsimp only
                    by_cases h101 : (head.status.code == 101) = true
                    · rw [ite_eq_left h101]
                      by_cases hclean : ((headerValues head.headers "content-length").isEmpty &&
                          (headerValues head.headers "transfer-encoding").isEmpty) = true
                      · rw [ite_eq_left hclean]
                        exact retainedStateWithin_switchTo limits state hsame head rest
                      · rw [ite_eq_right hclean]
                        exact retainedStateWithin_stopWith limits state hsame
                          (.wire .unsupportedProtocolSwitch)
                    · rw [ite_eq_right h101]
                      generalize hstep : Decoder.stepResolvedHead state.limits state.decoder
                        head rest = outcome
                      cases outcome with
                      | terminal trailers =>
                          dsimp only [applyOutcome, finish, completeWith, stopWith]
                          generalize href : trailerRefusal state.limits trailers = refusal
                          cases refusal with
                          | some error =>
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · simpa using hret
                              · simpa using hcount
                              · simpa using hfield
                          | none =>
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · simpa using hret
                              · have hc := trailerRefusal_none_count state.limits trailers href
                                simpa [hlim] using hc
                              · have hf := trailerRefusal_none_field state.limits trailers href
                                intro header hmem
                                have := hf header hmem
                                simpa [hlim] using this
                      | error error =>
                          dsimp only [applyOutcome, stopWith]
                          refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                          · simpa using hret
                          · simpa using hcount
                          · simpa using hfield
                      | needMore next =>
                          dsimp only [applyOutcome, adopt, completeWith, stopWith]
                          have hb : next.retainedHead.size ≤ state.limits.maxHeadBytes := by
                            have hbound := stepResolvedHead_preserves_bound state.limits
                              state.decoder head rest
                            rw [hstep] at hbound
                            simpa only [DecodeOutcome.nextState?] using hbound
                          have hb' : next.retainedHead.size ≤ limits.maxHeadBytes := by
                            rwa [hlim] at hb
                          generalize href : trailerRefusal state.limits next.trailers = refusal
                          cases refusal with
                          | some error =>
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · simpa using hret
                              · simpa using hcount
                              · simpa using hfield
                          | none =>
                              have hc : next.trailers.size ≤ limits.maxHeaderFields := by
                                have := trailerRefusal_none_count state.limits next.trailers href
                                rwa [hlim] at this
                              have hf : ∀ header ∈ next.trailers,
                                  fieldOctets header ≤ limits.maxHeadBytes := by
                                intro header hmem
                                have := trailerRefusal_none_field state.limits next.trailers
                                  href header hmem
                                rwa [hlim] at this
                              generalize hh : next.head? = headOpt
                              cases headOpt with
                              | none =>
                                  by_cases hp : next.phase = .complete
                                  · simp only [hp, drain_complete state.limits next hp]
                                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                                    · exact hb'
                                    · exact hc
                                    · exact hf
                                  · simp only [hp]
                                    exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
                              | some head =>
                                  by_cases hp : next.phase = .complete
                                  · simp only [hp, drain_complete state.limits next hp]
                                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                                    · exact hb'
                                    · exact hc
                                    · exact hf
                                  · simp only [hp]
                                    exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
                      | data dataBytes next =>
                          dsimp only [applyOutcome, adopt, completeWith, stopWith]
                          have hb : next.retainedHead.size ≤ state.limits.maxHeadBytes := by
                            have hbound := stepResolvedHead_preserves_bound state.limits
                              state.decoder head rest
                            rw [hstep] at hbound
                            simpa only [DecodeOutcome.nextState?] using hbound
                          have hb' : next.retainedHead.size ≤ limits.maxHeadBytes := by
                            rwa [hlim] at hb
                          generalize href : trailerRefusal state.limits next.trailers = refusal
                          cases refusal with
                          | some error =>
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · simpa using hret
                              · simpa using hcount
                              · simpa using hfield
                          | none =>
                              have hc : next.trailers.size ≤ limits.maxHeaderFields := by
                                have := trailerRefusal_none_count state.limits next.trailers href
                                rwa [hlim] at this
                              have hf : ∀ header ∈ next.trailers,
                                  fieldOctets header ≤ limits.maxHeadBytes := by
                                intro header hmem
                                have := trailerRefusal_none_field state.limits next.trailers
                                  href header hmem
                                rwa [hlim] at this
                              generalize hh : next.head? = headOpt
                              cases headOpt with
                              | none =>
                                  by_cases hp : next.phase = .complete
                                  · simp only [hp, drain_complete state.limits next hp]
                                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                                    · exact hb'
                                    · exact hc
                                    · exact hf
                                  · simp only [hp]
                                    exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
                              | some head =>
                                  by_cases hp : next.phase = .complete
                                  · simp only [hp, drain_complete state.limits next hp]
                                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                                    · exact hb'
                                    · exact hc
                                    · exact hf
                                  · simp only [hp]
                                    exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
            | _ =>
                dsimp only
                generalize hstep : Decoder.step state.limits state.decoder bytes = outcome
                cases outcome with
                | terminal trailers =>
                    dsimp only [applyOutcome, finish, completeWith, stopWith]
                    generalize href : trailerRefusal state.limits trailers = refusal
                    cases refusal with
                    | some error =>
                        refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                        · simpa using hret
                        · simpa using hcount
                        · simpa using hfield
                    | none =>
                        refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                        · simpa using hret
                        · have hc := trailerRefusal_none_count state.limits trailers href
                          simpa [hlim] using hc
                        · have hf := trailerRefusal_none_field state.limits trailers href
                          intro header hmem
                          have := hf header hmem
                          simpa [hlim] using this
                | error error =>
                    dsimp only [applyOutcome, stopWith]
                    refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                    · simpa using hret
                    · simpa using hcount
                    · simpa using hfield
                | needMore next =>
                    dsimp only [applyOutcome, adopt, completeWith, stopWith]
                    have hb : next.retainedHead.size ≤ state.limits.maxHeadBytes := by
                      have hbound := step_preserves_head_bound state.limits state.decoder bytes
                        (by simpa [hlim] using hret)
                      rw [hstep] at hbound
                      simpa only [DecodeOutcome.nextState?] using hbound
                    have hb' : next.retainedHead.size ≤ limits.maxHeadBytes := by
                      rwa [hlim] at hb
                    generalize href : trailerRefusal state.limits next.trailers = refusal
                    cases refusal with
                    | some error =>
                        refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                        · simpa using hret
                        · simpa using hcount
                        · simpa using hfield
                    | none =>
                        have hc : next.trailers.size ≤ limits.maxHeaderFields := by
                          have := trailerRefusal_none_count state.limits next.trailers href
                          rwa [hlim] at this
                        have hf : ∀ header ∈ next.trailers,
                            fieldOctets header ≤ limits.maxHeadBytes := by
                          intro header hmem
                          have := trailerRefusal_none_field state.limits next.trailers href header hmem
                          rwa [hlim] at this
                        generalize hh : next.head? = headOpt
                        cases headOpt with
                        | none =>
                            by_cases hp : next.phase = .complete
                            · simp only [hp, drain_complete state.limits next hp]
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · exact hb'
                              · exact hc
                              · exact hf
                            · simp only [hp]
                              exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
                        | some head =>
                            by_cases hp : next.phase = .complete
                            · simp only [hp, drain_complete state.limits next hp]
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · exact hb'
                              · exact hc
                              · exact hf
                            · simp only [hp]
                              exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
                | data dataBytes next =>
                    dsimp only [applyOutcome, adopt, completeWith, stopWith]
                    have hb : next.retainedHead.size ≤ state.limits.maxHeadBytes := by
                      have hbound := step_preserves_head_bound state.limits state.decoder bytes
                        (by simpa [hlim] using hret)
                      rw [hstep] at hbound
                      simpa only [DecodeOutcome.nextState?] using hbound
                    have hb' : next.retainedHead.size ≤ limits.maxHeadBytes := by
                      rwa [hlim] at hb
                    generalize href : trailerRefusal state.limits next.trailers = refusal
                    cases refusal with
                    | some error =>
                        refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                        · simpa using hret
                        · simpa using hcount
                        · simpa using hfield
                    | none =>
                        have hc : next.trailers.size ≤ limits.maxHeaderFields := by
                          have := trailerRefusal_none_count state.limits next.trailers href
                          rwa [hlim] at this
                        have hf : ∀ header ∈ next.trailers,
                            fieldOctets header ≤ limits.maxHeadBytes := by
                          intro header hmem
                          have := trailerRefusal_none_field state.limits next.trailers href header hmem
                          rwa [hlim] at this
                        generalize hh : next.head? = headOpt
                        cases headOpt with
                        | none =>
                            by_cases hp : next.phase = .complete
                            · simp only [hp, drain_complete state.limits next hp]
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · exact hb'
                              · exact hc
                              · exact hf
                            · simp only [hp]
                              exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf
                        | some head =>
                            by_cases hp : next.phase = .complete
                            · simp only [hp, drain_complete state.limits next hp]
                              refine retainedStateWithin_of_parts limits _ hlim (by simp) ?_ ?_ ?_
                              · exact hb'
                              · exact hc
                              · exact hf
                            · simp only [hp]
                              exact retainedStateWithin_of_parts limits _ hlim (by simp) hb' hc hf

/-- Terminal input classification.

The peer's end of input distinguishes an unfinished head, a short fixed body, and an unfinished
chunked body as typed failures, and completes a body that owed nothing or ran to the close. A
completed state absorbs later input: it stays complete, repeats no completion, emits no body
chunk, and refuses nonempty bytes as trailing bytes with their count. -/
theorem terminal_input_classification (state : State)
    (running : state.mode = .receiving) :
    ((step state .endOfInput).actions =
      (match state.decoder.phase with
      | .head => #[.fail (.wire .headIncomplete)]
      | .fixed 0 => #[.trailers #[], .complete]
      | .fixed (.succ remaining) =>
          #[.fail (.wire (.bodyTooShort (.succ remaining)))]
      | .chunkSize => #[.fail (.wire .chunkIncomplete)]
      | .chunkData _ => #[.fail (.wire .chunkIncomplete)]
      | .chunkDataEnd => #[.fail (.wire .chunkIncomplete)]
      | .trailers => #[.fail (.wire .chunkIncomplete)]
      | .untilClose => #[.trailers #[], .complete]
      | .complete => #[.trailers state.decoder.trailers, .complete]
      | .terminal => #[.trailers #[], .complete])) ∧
    (∀ (completed : State) (input : Input),
      completed.mode = .complete →
        ((step completed input).state.mode = .complete ∧
         (step completed input).actions =
           (match input with
            | .received bytes =>
                if bytes.isEmpty then #[]
                else #[.fail (.wire (.trailingBytes bytes.size))]
            | .endOfInput => #[]
            | .deadline => #[]
            | .cancel => #[]) ∧
         bodyChunks (step completed input).actions = #[])) := by
  constructor
  · simp only [step, running]
    unfold eofTransition completeWith stopWith
    cases hp : state.decoder.phase with
    | head => simp
    | fixed remaining =>
        cases remaining with
        | zero => simp
        | succ n => simp
    | chunkSize => simp
    | chunkData remaining => simp
    | chunkDataEnd => simp
    | trailers => simp
    | untilClose => simp
    | complete => simp
    | terminal => simp
  · intro completed input hcomplete
    refine ⟨?_, ?_, ?_⟩
    · cases hm : completed.mode with
      | complete =>
          cases input with
          | received bytes =>
              simp only [step, hm]
              split <;> simp [hm]
          | endOfInput => simp [step, hm]
          | deadline => simp [step, hm]
          | cancel => simp [step, hm]
      | switched => rw [hm] at hcomplete; cases hcomplete
      | failed failure => rw [hm] at hcomplete; cases hcomplete
      | receiving => rw [hm] at hcomplete; cases hcomplete
    · cases hm : completed.mode with
      | complete =>
          cases hi : input with
          | received bytes =>
              simp only [step, hm]
              split <;> simp
          | endOfInput => simp [step, hm]
          | deadline => simp [step, hm]
          | cancel => simp [step, hm]
      | switched => rw [hm] at hcomplete; cases hcomplete
      | failed failure => rw [hm] at hcomplete; cases hcomplete
      | receiving => rw [hm] at hcomplete; cases hcomplete
    · cases hm : completed.mode with
      | complete =>
          cases hi : input with
          | received bytes =>
              simp only [step, hm]
              split <;> simp [bodyChunks]
          | endOfInput => simp [step, hm, bodyChunks]
          | deadline => simp [step, hm, bodyChunks]
          | cancel => simp [step, hm, bodyChunks]
      | switched => rw [hm] at hcomplete; cases hcomplete
      | failed failure => rw [hm] at hcomplete; cases hcomplete
      | receiving => rw [hm] at hcomplete; cases hcomplete

end Http.Engine
