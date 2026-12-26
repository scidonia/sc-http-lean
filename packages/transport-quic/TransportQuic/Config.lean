/-
  Configuration, request/response values, validation, and upstream-configuration mapping for
  the `TransportQuic` client adapter.

  All configuration refusals happen before an endpoint or driver session starts: `TlsConfig`
  and `ClientConfig` validation refuse a blank host, a missing or empty CA or client
  credential file, an incomplete client identity pair, and out-of-range limits. The driver's
  engine configuration is derived here with role `.client` and ALPN offer `h3`; ALPN lives in
  `Quic.Connection.Engine.Config.alpnProtocols`, which the driver's TLS bridge maps into the
  native handshake configuration.

  The request value is transport-level and small: method, scheme, authority, path, regular
  fields carrying raw value octets, an optional whole body, and the incremental-body switch.
  `Http.Request` converts through a whole-body path; a request carrying `Http.Request.bodySource`
  is refused as `Error.unsupportedRequest` because automatically pulling a blocking IO source on
  the connection owner lane is outside this first cut. Response heads, response events, and the
  connection observation snapshot live here so the adapter and the public facade share one
  vocabulary without an import cycle.
-/
import TransportQuic.Error
import Http.H3
import Http.Value
import Quic
import QuicDriver
import QuicCrypto
import LeanIn.Runtime.Net
import LeanIn.Runtime.Clock

namespace TransportQuic

/-! ## Requests -/

/-- One request or response field: a name and a raw value octet array. Keeping the value as raw
octets preserves obs-text bytes from a wire field and from `Http.Header`'s one-character-per-octet
carrier. -/
structure RequestField where
  /-- The field name text (lowercase token on the wire). -/
  name : String
  /-- The raw field value octets. -/
  value : ByteArray
  deriving BEq

instance : Repr RequestField where
  reprPrec field _ := reprStr s!"RequestField({field.name}, <{field.value.size} octets>)"

namespace RequestField

/-- A field built from UTF-8 text for both name and value. -/
def ofString (name value : String) : RequestField :=
  { name := name, value := value.toUTF8 }

/-- The value decoded as UTF-8 text, when it is valid UTF-8. -/
def text? (field : RequestField) : Option String :=
  String.fromUTF8? field.value

/-- The value rendered as UTF-8 text (lossy only for non-UTF-8 octets, used in diagnostics). -/
def text (field : RequestField) : String :=
  String.fromUTF8! field.value

/-- Convert a validated HTTP/3 wire field to a transport request field. Field names are already
validated ASCII, so the name decodes losslessly; the value octets are kept unchanged. -/
def ofH3 (field : Http.H3.Field) : RequestField :=
  { name := String.fromUTF8! field.name, value := field.value }

end RequestField

/-- A client HTTP/3 request value. `body = none` with `incrementalBody = false` is a bodyless
request; `body = some bytes` with `incrementalBody = false` is a whole-body request;
`incrementalBody = true` leaves the request stream open for `RequestHandle.sendBody` and
`RequestHandle.finishBody`. -/
structure Request where
  /-- The `:method` value. -/
  method : String := "GET"
  /-- The `:scheme` value. -/
  scheme : String := "https"
  /-- The `:authority` value. -/
  authority : String := ""
  /-- The `:path` value. -/
  path : String := "/"
  /-- Regular request fields in wire order. -/
  headers : Array RequestField := #[]
  /-- Whole-body octets, or `none` for no body. -/
  body : Option ByteArray := none
  /-- Whether the request stream stays open for incremental body sends. -/
  incrementalBody : Bool := false
  deriving BEq

instance : Repr Request where
  reprPrec request _ :=
    let body := match request.body with
      | some bytes => s!"<{bytes.size} octets>"
      | none => "none"
    reprStr s!"Request({request.method} {request.scheme}://{request.authority}{request.path}, headers={request.headers.size}, body={body}, incrementalBody={request.incrementalBody})"

namespace Request

/-- Append one field to the request's regular headers. -/
def withHeader (request : Request) (name value : String) : Request :=
  { request with headers := request.headers.push (RequestField.ofString name value) }

/-- Convert the transport request into the pure `Http.H3.Request.Request`, validating its field
section through `Http.H3.Request.validate`. A validation refusal is `Error.requestRefused`. -/
def toH3 (request : Request) : Except Error Http.H3.Request.Request := do
  let fields : Array Http.H3.Field :=
    request.headers.map fun field =>
      ({ name := field.name.toUTF8, value := field.value } : Http.H3.Field)
  let h3 : Http.H3.Request.Request :=
    { method := request.method
      scheme := request.scheme
      authority := request.authority
      path := request.path
      headers := fields
      body := request.body
      incrementalBody := request.incrementalBody }
  match Http.H3.Request.validate h3 with
  | .ok _ => pure h3
  | .error fieldError => throw (.requestRefused fieldError.describe)

/-- Raw one-character-per-octet carrier text as the octets it denotes. -/
private def carrierOctets (text : String) : ByteArray :=
  ByteArray.mk (text.toList.map (fun c => UInt8.ofNat c.toNat)).toArray

/-- Convert a repository `Http.Request` to a transport request. A request carrying
`Http.Request.bodySource` is refused as `Error.unsupportedRequest`; an empty whole body with no
source sends no body (pass `incrementalBody := true` for an incremental body stream). Header
values keep their raw carrier octets; header names are UTF-8 token text. -/
def ofHttp (request : Http.Request) : Except Error Request := do
  match request.bodySource with
  | some _ =>
      throw (.unsupportedRequest
        "Http.Request.bodySource automatic pulling is not supported; supply a whole body or use RequestHandle.sendBody")
  | none => pure ()
  match Http.Request.bodyConflict? request with
  | some detail => throw (.unsupportedRequest detail)
  | none => pure ()
  let authority :=
    Http.Url.authorityHost request.url.host
      ++ (match request.url.port with
          | some port => ":" ++ toString port
          | none => "")
  let path :=
    (if request.url.path.isEmpty then "/" else request.url.path)
      ++ Http.Query.render request.url.query
  let headers : Array RequestField :=
    request.headers.map fun header =>
      { name := header.name, value := carrierOctets header.value }
  pure
    { method := request.method.toString
      scheme := request.url.scheme
      authority := authority
      path := path
      headers := headers
      body := if request.body.isEmpty then none else some request.body
      incrementalBody := false }

end Request

/-- Per-request options: an explicit deadline in the connection's `Quic.Time` instant
(nanoseconds), or `none` for no per-request deadline. -/
structure RequestOptions where
  /-- The absolute `Quic.Time` by which the request must complete, or `none`. -/
  deadline : Option Quic.Time := none
  deriving Repr, BEq

/-! ## Response and observation values -/

/-- A delivered response head: the `:status` value and regular fields in wire order. -/
structure ResponseHead where
  /-- The three-digit `:status` value. -/
  status : Nat
  /-- Regular response fields in wire order. -/
  headers : Array RequestField := #[]
  deriving Repr, BEq

/-- One observable response event for a request handle. The final head arrives before body
completion, each nonempty DATA chunk arrives in order, trailing fields arrive before
`.completed`, and `.completed` is delivered once. -/
inductive ResponseEvent where
  /-- The final response head. -/
  | head (response : ResponseHead)
  /-- One nonempty response body chunk. -/
  | data (chunk : ByteArray)
  /-- Validated trailing fields. -/
  | trailers (fields : Array RequestField)
  /-- The response completed normally. -/
  | completed
  deriving BEq

instance : Inhabited ResponseEvent := ⟨.completed⟩

instance : Repr ResponseEvent where
  reprPrec event _ :=
    match event with
    | .head response => reprStr s!"head {reprStr response}"
    | .data chunk => reprStr s!"data <{chunk.size} octets>"
    | .trailers fields => reprStr s!"trailers {fields.size}"
    | .completed => reprStr "completed"

namespace ResponseEvent

/-- The byte length a queued event contributes to the bounded response buffer. -/
def bufferedSize : ResponseEvent → Nat
  | .data chunk => chunk.size
  | _ => 0

end ResponseEvent

/-- Read-only observation of one `TransportQuic.Client`: the driver's published connection
snapshot plus the adapter's protocol and buffering counters. Safe to call from any lane. -/
structure Observation where
  /-- The upstream driver's connection observation snapshot. -/
  driver : QuicDriver.ConnectionObservation := {}
  /-- Whether the client's HTTP/3 control/QPACK streams were initialized. -/
  started : Bool := false
  /-- Whether the adapter observed or requested a terminal close. -/
  closed : Bool := false
  /-- Active (nonterminal) request handles. -/
  activeRequests : Nat := 0
  /-- Application commands awaiting a hook turn. -/
  pendingCommands : Nat := 0
  /-- Response body bytes currently buffered for application consumers. -/
  bufferedResponseBytes : Nat := 0
  deriving Repr, BEq

/-! ## Configuration -/

/-- TLS identity and verification configuration for one client connection. `host` is verified
against the peer certificate and sent as SNI; `caFile` extends the trust store; the client
certificate and key are supplied together for mutual TLS. -/
structure TlsConfig where
  /-- The expected server name for certificate verification and SNI. -/
  host : String := "localhost"
  /-- Path to a PEM certificate-authority file added to the trust store. -/
  caFile : Option String := none
  /-- Path to a PEM client certificate for mutual TLS. -/
  clientCertFile : Option String := none
  /-- Path to the PEM private key matching `clientCertFile`. -/
  clientKeyFile : Option String := none
  /-- Whether to offer TLS 1.3 post-handshake authentication. -/
  postHandshakeAuth : Bool := false
  /-- ALPN protocols offered in preference order. This adapter carries HTTP/3 only, so the list
  must include `h3`; an offer that omits it is refused as `Error.alpnRefused` before any endpoint
  starts. -/
  alpnProtocols : Array String := #["h3"]
  deriving Repr, BEq

/-- Protocol, buffering, flow-control, and turn bounds for one client connection. Limits are
validated before any endpoint is opened. -/
structure Limits where
  /-- `QPACK_MAX_TABLE_CAPACITY` advertised to the peer. -/
  qpackMaxTableCapacity : Nat := 4096
  /-- `QPACK_BLOCKED_STREAMS` advertised to the peer. -/
  qpackBlockedStreams : Nat := 16
  /-- Optional `MAX_FIELD_SECTION_SIZE` advertised and enforced. -/
  maxFieldSectionSize : Option Nat := none
  /-- Largest received HTTP/3 frame and outgoing DATA frame payload. The effective H3 frame
  bound is `min maxFrameSize maxBufferedResponseBytes` so one response chunk fits the buffer. -/
  maxFrameSize : Nat := 16384
  /-- Bound on response body bytes buffered for a paused consumer across all requests. When a
  request's buffer is full, the adapter withholds further `takeData` calls so QUIC receive
  credit blocks the peer. -/
  maxBufferedResponseBytes : Nat := 1048576
  /-- Bound on concurrent active request handles. -/
  maxPendingRequests : Nat := 256
  /-- Driver per-stream send-buffer bound, also the maximum queued unsent request-body octets
  per stream accepted by `sendBody`. -/
  sendBufferBytes : Nat := 16384
  /-- Driver bound on parked stream-open requests. -/
  maxPendingOpens : Nat := 16
  /-- Per-turn bounds handed to the driver's live-hook session. -/
  turnConfig : QuicDriver.TurnConfig := {}
  /-- QUIC `max_idle_timeout` in milliseconds; 0 disables the timeout. -/
  idleTimeoutMs : Nat := 30000
  /-- Local `initial_max_data` connection receive window. -/
  maxData : Nat := 1048576
  /-- Local per-stream initial receive window. -/
  maxStreamData : Nat := 65536
  /-- Local `initial_max_streams_bidi` granted to the peer. -/
  maxStreamsBidi : Nat := 16
  /-- Local `initial_max_streams_uni` granted to the peer (at least the three server control
  and QPACK streams are needed for a conforming peer). -/
  maxStreamsUni : Nat := 8
  deriving Repr, BEq

/-- Configuration for one client connection. -/
structure ClientConfig where
  /-- The remote server UDP address. -/
  remoteAddr : Std.Net.SocketAddress
  /-- The clock used for engine deadlines and handshake timing (a `HarnessClock` in checks). -/
  clock : LeanIn.Runtime.Clock
  /-- The local bind address; by default loopback with an ephemeral port. -/
  bindAddr : Std.Net.SocketAddress := LeanIn.Runtime.loopback 0
  /-- TLS configuration. -/
  tls : TlsConfig := {}
  /-- Protocol, buffer, flow-control and turn limits. -/
  limits : Limits := {}

/-! ## Validation -/

namespace TlsConfig

private def validateFile (label : String) (path : String) : IO (Except Error Unit) := do
  let filePath : System.FilePath := System.FilePath.mk path
  if path.trimAscii.isEmpty then
    pure (.error (.invalidConfiguration s!"{label} path is empty"))
  else if !(← System.FilePath.pathExists filePath) then
    pure (.error (.invalidConfiguration s!"{label} file does not exist: {path}"))
  else
    try
      let content ← IO.FS.readFile filePath
      if content.trimAscii.isEmpty then
        pure (.error (.invalidConfiguration s!"{label} file is empty: {path}"))
      else
        pure (.ok ())
    catch _ =>
      pure (.error (.invalidConfiguration s!"{label} file is not readable: {path}"))

private def validateIdentity (tls : TlsConfig) : IO (Except Error Unit) := do
  match tls.clientCertFile, tls.clientKeyFile with
  | none, none => pure (.ok ())
  | some cert, some key =>
      match ← validateFile "TLS client certificate" cert with
      | .error error => pure (.error error)
      | .ok () => validateFile "TLS client key" key
  | some _, none =>
      pure (.error (.invalidConfiguration
        "TLS client certificate supplied without a client key"))
  | none, some _ =>
      pure (.error (.invalidConfiguration
        "TLS client key supplied without a client certificate"))

private def validateAlpn (tls : TlsConfig) : Except Error Unit := do
  if tls.alpnProtocols.isEmpty then
    throw (.alpnRefused "the ALPN offer must not be empty")
  for entry in tls.alpnProtocols do
    if entry.isEmpty || entry.contains ',' then
      throw (.alpnRefused s!"invalid ALPN protocol entry {reprStr entry}")
  if !tls.alpnProtocols.contains "h3" then
    throw (.alpnRefused "HTTP/3 requires the ALPN offer to include h3")
  pure ()

private def validateIdentityAndAlpn (tls : TlsConfig) : IO (Except Error Unit) := do
  match ← validateIdentity tls with
  | .error error => pure (.error error)
  | .ok () => pure (validateAlpn tls)

/-- Validate the TLS configuration: a nonblank host without control octets, every configured
credential file existing and nonempty, a client certificate paired with a client key, and an
ALPN offer that includes `h3`. -/
def validate (tls : TlsConfig) : IO (Except Error Unit) := do
  if tls.host.trimAscii.isEmpty then
    pure (.error (.invalidConfiguration "TLS host must not be blank"))
  else if tls.host.toList.any (fun c => c.toNat < 0x21 || c.toNat == 0x7F) then
    pure (.error (.invalidConfiguration "TLS host contains a control character"))
  else
    match tls.caFile with
    | some path =>
        match ← validateFile "TLS CA certificate" path with
        | .error error => pure (.error error)
        | .ok () => validateIdentityAndAlpn tls
    | none => validateIdentityAndAlpn tls

end TlsConfig

namespace Limits

/-- Validate the protocol, buffering and flow-control bounds against the pure HTTP/3 and QPACK
limits. -/
def validate (limits : Limits) : Except Error Unit := do
  if limits.qpackMaxTableCapacity > Http.H3.Settings.qpackMaxTableCapacityLimit then
    throw (.invalidConfiguration
      s!"qpackMaxTableCapacity {limits.qpackMaxTableCapacity} exceeds {Http.H3.Settings.qpackMaxTableCapacityLimit}")
  if limits.qpackBlockedStreams > Http.H3.Settings.qpackBlockedStreamsLimit then
    throw (.invalidConfiguration
      s!"qpackBlockedStreams {limits.qpackBlockedStreams} exceeds {Http.H3.Settings.qpackBlockedStreamsLimit}")
  match limits.maxFieldSectionSize with
  | some size =>
      if size > Http.H3.VarInt.maxValue then
        throw (.invalidConfiguration
          s!"maxFieldSectionSize {size} exceeds the variable-length integer range")
  | none => pure ()
  if limits.maxFrameSize == 0 then
    throw (.invalidConfiguration "maxFrameSize must be at least one octet")
  if limits.maxBufferedResponseBytes == 0 then
    throw (.invalidConfiguration "maxBufferedResponseBytes must be at least one octet")
  if limits.maxPendingRequests == 0 then
    throw (.invalidConfiguration "maxPendingRequests must be at least one")
  if limits.sendBufferBytes == 0 then
    throw (.invalidConfiguration "sendBufferBytes must be at least one octet")
  if limits.maxPendingOpens == 0 then
    throw (.invalidConfiguration "maxPendingOpens must be at least one")
  if limits.maxData > Http.H3.VarInt.maxValue
      || limits.maxStreamData > Http.H3.VarInt.maxValue
      || limits.idleTimeoutMs > Http.H3.VarInt.maxValue
      || limits.maxStreamsBidi > Http.H3.VarInt.maxValue
      || limits.maxStreamsUni > Http.H3.VarInt.maxValue then
    throw (.invalidConfiguration
      "a QUIC transport parameter exceeds the variable-length integer range")
  pure ()

end Limits

namespace ClientConfig

/-- The pure HTTP/3 connection configuration derived from `limits`. -/
def h3Config (config : ClientConfig) : Http.H3.Connection.Config :=
  let limits := config.limits
  { localSettings :=
      { qpackMaxTableCapacity := limits.qpackMaxTableCapacity
        qpackBlockedStreams := limits.qpackBlockedStreams
        maxFieldSectionSize := limits.maxFieldSectionSize }
    maxFrameSize := min limits.maxFrameSize limits.maxBufferedResponseBytes }

/-- Validate the whole client configuration before any endpoint or driver session starts:
TLS, limits, and the pure HTTP/3 connection configuration. -/
def validate (config : ClientConfig) : IO (Except Error Unit) := do
  match ← config.tls.validate with
  | .error error => pure (.error error)
  | .ok () =>
      match config.limits.validate with
      | .error error => pure (.error error)
      | .ok () =>
          match Http.H3.Connection.validateConfig (h3Config config) with
          | .error protocolError =>
              pure (.error (.invalidConfiguration protocolError.detail))
          | .ok () => pure (.ok ())

end ClientConfig

/-! ## Upstream driver configuration mapping -/

/-- The deterministic client initial source connection ID used by this adapter. -/
def clientScidBytes : Quic.Bytes := [0x11, 0x22, 0x33, 0x44]

/-- The deterministic initial destination connection ID used by this adapter. -/
def initialDcidBytes : Quic.Bytes := [0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08]

private def varintOf (value : Nat) : Quic.Varint :=
  match Quic.Varint.ofNat? value with
  | .ok encoded => encoded
  | .error _ => ⟨0, by decide⟩

namespace ClientConfig

/-- The pure QUIC connection-engine configuration: role `.client`, the adapter's transport
parameters derived from `limits`, and ALPN offer `h3`. -/
def driverEngineConfig (config : ClientConfig) : Quic.Connection.Engine.Config :=
  let limits := config.limits
  let transportParameters : Quic.TransportParameters :=
    { initialSourceConnectionId := some clientScidBytes
      maxIdleTimeout := some (varintOf limits.idleTimeoutMs)
      initialMaxData := some (varintOf limits.maxData)
      initialMaxStreamDataBidiLocal := some (varintOf limits.maxStreamData)
      initialMaxStreamDataBidiRemote := some (varintOf limits.maxStreamData)
      initialMaxStreamDataUni := some (varintOf limits.maxStreamData)
      initialMaxStreamsBidi := some (varintOf limits.maxStreamsBidi)
      initialMaxStreamsUni := some (varintOf limits.maxStreamsUni) }
  { role := .client
    localTransportParameters := transportParameters
    initialDcid := initialDcidBytes
    localInitialScid := clientScidBytes
    originalDcid := initialDcidBytes
    alpnProtocols := config.tls.alpnProtocols.toList.map (fun entry => entry.toUTF8.toList) }

/-- The driver credential paths mapped from `tls`. -/
def driverCredentials (config : ClientConfig) : QuicDriver.TlsCredentials :=
  { host := config.tls.host
    caFile := config.tls.caFile
    clientCertFile := config.tls.clientCertFile
    clientKeyFile := config.tls.clientKeyFile
    postHandshakeAuth := config.tls.postHandshakeAuth }

/-- The complete upstream `QuicDriver.ClientConfig` handed to `Client.startWithOptions`. -/
def toDriverConfig (config : ClientConfig) : QuicDriver.ClientConfig :=
  { engineConfig := driverEngineConfig config
    crypto := QuicCrypto.primitives
    credentials := driverCredentials config
    clock := config.clock
    remoteAddr := config.remoteAddr
    bindAddr := config.bindAddr
    maxSendBufferBytes := config.limits.sendBufferBytes
    maxPendingOpens := config.limits.maxPendingOpens }

end ClientConfig

end TransportQuic
