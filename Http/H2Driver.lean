/-
  The HTTP/2 driver: reading, writing and task topology for the HTTP/2 routes.

  This slice holds the one-shot driver. `Carrier` is the byte-level boundary the caller supplies:
  two effects over a connection it already owns and has already established — write these octets,
  and read at most this many octets. Nothing here opens a socket, negotiates TLS or ALPN, or owns
  a runtime, so the same driver carries an h2c connection and an `https` connection whose `h2`
  protocol the caller negotiated. The request's `:scheme` is the request URL's scheme, unchanged;
  this module never infers a transport choice from it.

  `Carrier.read` returns at most the requested count. Returning fewer octets is ordinary, and a
  carrier that has received more from its transport keeps the remainder for the next call. An
  empty array before the exchange has reached its end is a closed connection, which the exchange
  reports as `TransportError.closed`; the carrier owns the connection's lifetime, so a caller
  closes it after `exchange` returns either outcome.

  The client sends the 24-octet connection preface followed by its SETTINGS, and nothing else,
  before it reads the server's SETTINGS. Its SETTINGS carries only `ENABLE_PUSH: 0`, because
  this exchange cannot accept a pushed stream and because RFC 9113 §6.5.2 lets a client forbid
  push. Every server SETTINGS acknowledgement is written; a later SETTINGS frame is acknowledged
  too. The server's initial `SETTINGS_MAX_FRAME_SIZE` governs the request HEADERS frame, the only
  frame this exchange sends whose size is not fixed; a received frame is checked against this
  exchange's own advertised limit, the protocol default of 16,384 octets, because that is the
  value the client's SETTINGS leaves in force.

  `exchange` drives the pure one-shot machine in `Http.H2.Stream`: it reads a frame, applies
  `step`, writes any control frames the step returns, and stops at `END_STREAM` or the frame
  bound.
-/
import Http.H2.Connection
import Http.H2.Exchange
import Http.H2.Stream

namespace Http.H2

/-- The caller's byte carrier: an already-established connection this exchange may use, and
nothing else. `write` must write every octet of its argument or report `writeFailed`. `read n`
returns at most `n` octets; fewer is ordinary, and the next call continues where it stopped. An
empty result means the connection closed. -/
structure Carrier where
  /-- Write every octet of `bytes`, or report why not. -/
  write : ByteArray → IO (Except TransportError Unit)
  /-- Read at most `count` octets, or report why not. -/
  read : Nat → IO (Except TransportError ByteArray)

/-- Write every octet, mapping the carrier's typed failure. -/
def sendBytes (carrier : Carrier) (bytes : ByteArray) :
    IO (Except ExchangeError Unit) := do
  match ← carrier.write bytes with
  | .error error => pure (.error (.transport error))
  | .ok () => pure (.ok ())

/-- Read exactly `count` octets. A short read is ordinary and is continued; an empty read before
the count is reached is a closed connection. A carrier that returns more than it was asked for
is refused rather than silently truncated, because its contract is then not the one this
exchange relies on. -/
def readExact (carrier : Carrier) (count : Nat) :
    IO (Except ExchangeError ByteArray) := do
  let rec go (chunks : Array ByteArray) (remaining : Nat) :
      IO (Except ExchangeError ByteArray) :=
    if remaining == 0 then
      pure (.ok (concatByteArrays chunks))
    else do
      match ← carrier.read remaining with
      | .error error => pure (.error (.transport error))
      | .ok chunk =>
        if _hzero : chunk.size = 0 then
          pure (.error (.transport .closed))
        else if _hover : chunk.size > remaining then
          pure (.error (.transport (.readFailed
            s!"the carrier returned {chunk.size} octets for a {remaining}-octet read")))
        else
          go (chunks.push chunk) (remaining - chunk.size)
  termination_by remaining
  decreasing_by omega
  go #[] count

/-- Read the nine header octets, then the payload the header announces, and validate the frame
against `maxFrameSize` before its payload is consumed. -/
def readFrame (carrier : Carrier) (maxFrameSize : Nat) :
    IO (Except ExchangeError Codec.Frame) := do
  match ← readExact carrier 9 with
  | .error error => pure (.error error)
  | .ok headerBytes =>
    match Codec.decodeHeader headerBytes with
    | .error error => pure (.error (.protocol (.malformedFrame error)))
    | .ok header =>
      if header.length > maxFrameSize then
        pure (.error (.protocol
          (.malformedFrame (.frameTooLarge header.length maxFrameSize))))
      else
        match ← readExact carrier header.length with
        | .error error => pure (.error error)
        | .ok payload =>
          let frame : Codec.Frame :=
            ⟨header.frameType, header.flags, header.streamId, payload⟩
          match validateFrame frame with
          | .error error => pure (.error (.protocol error))
          | .ok () => pure (.ok frame)

/-- Encode one frame at the given maximum payload size and write it. A frame this exchange
cannot construct is reported as an unsupported request: every such frame is built from the
caller's request header block, whose size is checked before this call. -/
def sendFrame (carrier : Carrier) (frame : Codec.Frame) (maxFrameSize : Nat) :
    IO (Except ExchangeError Unit) := do
  match Codec.encode frame maxFrameSize with
  | .error error => pure (.error (.unsupportedRequest
      s!"the exchange could not frame its own bytes: {reprStr error}"))
  | .ok bytes => sendBytes carrier bytes

/-- Write the connection preface and the client SETTINGS frame. -/
def sendPreface (carrier : Carrier) : IO (Except ExchangeError Unit) := do
  match Codec.Settings.frame clientSettings with
  | .error error => pure (.error (.protocol (.malformedSettings error)))
  | .ok settingsFrame =>
    match Codec.encode settingsFrame with
    | .error error => pure (.error (.protocol (.malformedFrame error)))
    | .ok settingsBytes =>
      sendBytes carrier (connectionPreface ++ settingsBytes)

/-- Read the server's connection preface, which must be a SETTINGS frame that is not an
acknowledgement, and acknowledge it. A SETTINGS acknowledgement in that position is refused:
the server's own SETTINGS must be its first frame. -/
def readInitialSettings (carrier : Carrier) :
    IO (Except ExchangeError ServerSettings) := do
  match ← readFrame carrier Codec.defaultMaxFrameSize with
  | .error error => pure (.error error)
  | .ok frame =>
    if frame.frameType == .goAway then
      pure (.error (.protocol (goAwayRefusal frame)))
    else if frame.frameType != .settings then
      pure (.error (.protocol (.unexpectedFrame frame.frameType frame.streamId)))
    else if Codec.Flags.has frame.flags Codec.Flags.ack then
      pure (.error (.protocol .unexpectedSettingsAck))
    else
      match Codec.Settings.decode frame with
      | .error error => pure (.error (.protocol (.malformedSettings error)))
      | .ok settings =>
        match forbiddenSetting? settings with
        | some error => pure (.error (.protocol error))
        | none =>
          match ← sendFrame carrier Codec.Settings.ackFrame Codec.defaultMaxFrameSize with
          | .error error => pure (.error error)
          | .ok () =>
            pure (.ok
              { maxFrameSize := maxFrameSizeOf settings
                initialWindowSize := initialWindowSizeOf settings
                maxConcurrentStreams := maxConcurrentStreamsOf settings })

/-- Read frames until stream 1 ends, then assemble the result. The bound is structural: every
ignorable frame spends one unit, so a peer that sends only ignorable frames is refused instead
of being read forever. -/
private def readResponse (carrier : Carrier) :
    IO (Except ExchangeError Result) := do
  let rec go (state : Reading) (fuel : Nat) : IO (Except ExchangeError Result) := do
    if state.complete then
      match state.head with
      | some (status, headers) =>
        pure (.ok {
          status
          headers
          body := concatByteArrays state.body
          trailers := state.trailers })
      | none => pure (.error (.protocol .missingStatus))
    else if _hfuel : fuel = 0 then
      pure (.error (.protocol (.tooManyFrames maxFramesPerExchange)))
    else
      match ← readFrame carrier Codec.defaultMaxFrameSize with
      | .error error => pure (.error error)
      | .ok frame =>
        match step state frame with
        | .error error => pure (.error error)
        | .ok (next, outbound) =>
          let rec writeOutbound (frames : List Codec.Frame) :
              IO (Except ExchangeError Unit) := do
            match frames with
            | [] => pure (.ok ())
            | control :: rest =>
              match ← sendFrame carrier control Codec.defaultMaxFrameSize with
              | .error error => pure (.error error)
              | .ok () => writeOutbound rest
          match ← writeOutbound outbound.toList with
          | .error error => pure (.error error)
          | .ok () => go next (fuel - 1)
  termination_by fuel
  decreasing_by omega
  go {} maxFramesPerExchange

/-- Send one request over stream 1 of the caller's connection and read its response.

The wire sequence is: the client preface and client SETTINGS; the server's SETTINGS, which is
acknowledged; the request HEADERS with `END_HEADERS` and `END_STREAM`; then the response frames.
A local preflight validation refusal happens before any setup write. A request header block
larger than the server's advertised frame limit is refused after the preface and client SETTINGS
have been sent and the server's initial SETTINGS has been acknowledged; no further bytes are
written after that refusal. The carrier stays the caller's: this function neither closes it nor
sends a GOAWAY or RST_STREAM; a peer's GOAWAY or RST_STREAM is reported as a typed error. -/
def exchange (carrier : Carrier) (request : Http.Request) :
    IO (Except ExchangeError Result) := do
  match validateRequest request with
  | .error error => pure (.error error)
  | .ok () =>
    let block :=
      (Codec.Hpack.encodeHeaderList (requestFields request)
        Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
    match ← sendPreface carrier with
    | .error error => pure (.error error)
    | .ok () =>
      match ← readInitialSettings carrier with
      | .error error => pure (.error error)
      | .ok server =>
        if block.size > server.maxFrameSize then
          let detail :=
            s!"the request header block is {block.size} octets, above the server's "
              ++ s!"{server.maxFrameSize}-octet frame limit"
          pure (.error (.unsupportedRequest detail))
        else
          let headers : Codec.Frame :=
            ⟨.headers,
              Codec.Flags.union Codec.Flags.endStream Codec.Flags.endHeaders,
              streamId, block⟩
          match ← sendFrame carrier headers server.maxFrameSize with
          | .error error => pure (.error error)
          | .ok () => readResponse carrier

end Http.H2
