/-
  Pure HTTP/3 request, response, and per-request outcome values.

  This module holds the plain values a caller hands to `Http.H3.Connection` and the plain
  events the connection hands back. It imports only the pure H3 field and error codecs, so it
  carries no runtime, socket, clock, or driver dependency.

  A `Request` is the four request pseudo-header components (`method`, `scheme`, `authority`,
  `path`), the regular `Field` list in wire order, and the request body choice:

  * `body = none`, `incrementalBody = false` is a bodyless request; its HEADERS frame ends the
    request stream.
  * `body = some bytes`, `incrementalBody = false` sends a whole body immediately after the
    HEADERS frame, with the final DATA frame ending the request stream.
  * `incrementalBody = true` leaves the request stream open after the HEADERS frame (and after
    any initial `body` bytes, written as non-final DATA frames), so the caller can send further
    DATA frames with `Connection.Event.sendBody` until a final chunk.

  `toFields` builds the pseudo-header sequence followed by the regular fields in wire order.
  A CONNECT request omits `:scheme` and `:path` when they are empty, because RFC 9114 §4.3.4
  requires their absence; a nonempty value in a CONNECT request is kept so validation refuses
  it as a forbidden pseudo-header. `validate` runs `Field.validateRequestHead` over that
  sequence and returns the parsed `RequestHead`, the exact field list that will be encoded, and
  the body choice.

  `ResponseEvent` is the typed event stream a request carries to its consumer: the final
  response head (`:status` and regular fields), each nonempty DATA chunk, the trailing fields,
  and one terminal `completed` event. Informational 1xx responses are filtered by the
  connection and do not appear here.
-/
import Http.H3.Error
import Http.H3.Field

namespace Http.H3

namespace Request

/-- A client HTTP/3 request value. `body` carries whole-body octets when present; with
`incrementalBody = true` the request stream stays open for subsequent `sendBody` events (and
any present `body` bytes are written as non-final DATA frames). -/
structure Request where
  /-- The `:method` value. -/
  method : String := "GET"
  /-- The `:scheme` value; empty for CONNECT. -/
  scheme : String := "https"
  /-- The `:authority` value. -/
  authority : String := ""
  /-- The `:path` value; empty for CONNECT. -/
  path : String := "/"
  /-- Regular request fields in wire order. -/
  headers : Array Field := #[]
  /-- Whole-body octets, or `none` for no whole body. -/
  body : Option ByteArray := none
  /-- Whether the request stream remains open for incremental `sendBody` events. -/
  incrementalBody : Bool := false
  deriving BEq

private def octetCount (bytes : ByteArray) : String :=
  s!"<{bytes.size} octets>"

private def bodySummary : Option ByteArray → String
  | none => "none"
  | some bytes => octetCount bytes

instance : Repr Request where
  reprPrec request _ :=
    reprStr s!"Request({request.method} {request.scheme}://{request.authority}{request.path}, headers={request.headers.size}, body={bodySummary request.body}, incrementalBody={request.incrementalBody})"

/-- The pseudo-header fields followed by the regular fields of `request`. A CONNECT request
omits `:scheme` and `:path` when they are empty, and keeps them when nonempty so validation can
refuse them as forbidden. -/
def toFields (request : Request) : Array Field :=
  let methodField : Field :=
    { name := ":method".toUTF8, value := request.method.toUTF8 }
  let schemeField : Field :=
    { name := ":scheme".toUTF8, value := request.scheme.toUTF8 }
  let authorityField : Field :=
    { name := ":authority".toUTF8, value := request.authority.toUTF8 }
  let pathField : Field :=
    { name := ":path".toUTF8, value := request.path.toUTF8 }
  let pseudo : Array Field :=
    if request.method == "CONNECT" then
      let fields := #[methodField]
      let fields := if request.scheme.isEmpty then fields else fields.push schemeField
      let fields := fields.push authorityField
      if request.path.isEmpty then fields else fields.push pathField
    else
      #[methodField, schemeField, authorityField, pathField]
  pseudo ++ request.headers

/-- A validated request: the parsed head, the exact field list to encode (pseudo-headers then
regular fields), and the body choice. -/
structure ValidatedRequest where
  /-- The validated pseudo-header values and regular fields. -/
  head : Field.RequestHead
  /-- The complete field list in wire order, ready for the QPACK encoder. -/
  fields : Array Field := #[]
  /-- The request's optional whole body. -/
  body : Option ByteArray := none
  /-- Whether the request stream remains open for incremental body events. -/
  incrementalBody : Bool := false
  deriving BEq

instance : Repr ValidatedRequest where
  reprPrec validated _ :=
    reprStr s!"ValidatedRequest(head={reprStr validated.head}, fields={validated.fields.size}, body={bodySummary validated.body}, incrementalBody={validated.incrementalBody})"

/-- Validate `request` through `Field.validateRequestHead`. Pseudo-header presence, ordering and
duplication, CONNECT's omitted `:scheme`/`:path`, lowercase token field names, the
connection-specific field refusal, the `te: trailers` rule and the field-section size bound are
all checked here. A refusal carries the typed `Field.Error` whose `h3Code` names the HTTP/3
code (`H3_MESSAGE_ERROR`, or `H3_EXCESSIVE_LOAD` for a field section over its limit). -/
def validate (request : Request) (maxFieldSectionSize : Option Nat := none) :
    Except Field.Error ValidatedRequest := do
  let fields := toFields request
  let head ← Field.validateRequestHead fields maxFieldSectionSize
  pure
    { head := head
      fields := fields
      body := request.body
      incrementalBody := request.incrementalBody }

/-- One observable response event for a request stream. Informational 1xx response heads are
filtered out before they reach this type; the final head, each nonempty DATA payload, trailing
fields and the single terminal `completed` event are delivered in wire order. -/
inductive ResponseEvent where
  /-- The final response head: the three-digit `:status` and regular fields in wire order. -/
  | responseHead (status : Nat) (fields : Array Field)
  /-- One nonempty response DATA payload. -/
  | data (chunk : ByteArray)
  /-- The validated trailing fields. -/
  | trailers (fields : Array Field)
  /-- The response stream ended normally with a final head and no framing violation. -/
  | completed
  deriving BEq

instance : Repr ResponseEvent where
  reprPrec event _ :=
    match event with
    | .responseHead status fields =>
      reprStr s!"responseHead status={status} fields={fields.size}"
    | .data chunk => reprStr s!"data {octetCount chunk}"
    | .trailers fields => reprStr s!"trailers fields={fields.size}"
    | .completed => reprStr "completed"

/-- The single terminal outcome of one request stream. Every request receives exactly one of
these; a request that already completed or was cancelled is gone and cannot receive a second. -/
inductive RequestOutcome where
  /-- The response head, body and trailers completed and the response stream ended. -/
  | completed
  /-- The caller cancelled this request. -/
  | cancelled
  /-- The caller's deadline fired for this request. -/
  | deadline
  /-- A peer GOAWAY identified a last stream below this request's identifier, so the request
  was not processed. -/
  | goAwayUnprocessed (lastStreamId : Nat)
  /-- The peer reset this request stream with the named application code. -/
  | streamReset (code : Error.Code)
  /-- The peer sent STOP_SENDING for this request stream with the named application code. -/
  | stopSending (code : Error.Code)
  /-- The connection failed or closed while the request was active. -/
  | connectionClosed (error : Error.ProtocolError)
  deriving Repr, BEq

/-- The HTTP/3 error code associated with a terminal outcome, when it has one. `completed` has
none; cancellation and deadline carry `H3_REQUEST_CANCELLED`; an unprocessed GOAWAY request
carries `H3_REQUEST_REJECTED`; a reset, STOP_SENDING or closed connection carries the code it
was given. -/
def RequestOutcome.h3Code? : RequestOutcome → Option Error.Code
  | .completed => none
  | .cancelled => some .h3RequestCancelled
  | .deadline => some .h3RequestCancelled
  | .goAwayUnprocessed _ => some .h3RequestRejected
  | .streamReset code => some code
  | .stopSending code => some code
  | .connectionClosed error => some error.code

end Request

end Http.H3
