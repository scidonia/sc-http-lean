/-
  The public `TransportQuic` client surface.

  `Client` is opaque: it wraps one owner-lane driver session, and every operation that touches
  connection state requires the caller to be on that session's owner lane, returning typed
  `Error.wrongLane` otherwise. `Client.start` validates the configuration, opens the loopback
  or remote QUIC/TLS connection with ALPN `h3`, waits for the handshake, and starts the HTTP/3
  control and QPACK unidirectional streams.

  `Client.openRequest` submits a request and returns a `RequestHandle` identified by its
  client-initiated bidirectional stream identifier. `RequestHandle.next?` delivers the response
  head, body chunks, trailers and the single `.completed` event in order, waits when the
  response is still active, raises the request's typed terminal failure, or returns `none`
  after completion. `RequestHandle.sendBody`/`finishBody` drive an incremental request body.
  `Client.close` closes gracefully and is idempotent, `Client.drain` waits for the closed state,
  `Client.shutdown` stops the driver loop and releases the endpoint, and `Client.observation`
  reads the driver and adapter snapshot from any lane.

  The adapter is standalone and is not wired into `Http.Client`; `Http.Protocol.decide .http3`
  remains reserved.
-/
import TransportQuic.Error
import TransportQuic.Config
import TransportQuic.Adapter
import Http.Value

namespace TransportQuic

/-- An opaque, owner-lane-bound `TransportQuic` client connection. -/
structure Client where
  private mk ::
  private session : Internal.Session

/-- An opaque handle to one request on a `Client`. Its `streamId` is the client-initiated
bidirectional stream identifier the connection allocated to the request. -/
structure RequestHandle where
  private mk ::
  private client : Client
  /-- The client-initiated bidirectional stream identifier of this request. -/
  streamId : Nat

namespace Client

/-- Validate `config`, open the driver endpoint and QUIC/TLS connection (ALPN `h3`), wait for
the handshake, and start the HTTP/3 control and QPACK streams. Must be called on an owner lane;
the created client is bound to that lane. -/
def start (config : ClientConfig) : LeanIn.Task.EAsync Error Client := do
  let session ← Internal.startSession config
  pure ⟨session⟩

/-- Alias for `Client.start`. -/
def connect (config : ClientConfig) : LeanIn.Task.EAsync Error Client :=
  start config

/-- Open one request and return its handle. A local validation refusal is `requestRefused`;
a request sent after close is `closed`. -/
def openRequest (client : Client) (request : Request)
    (options : RequestOptions := {}) : LeanIn.Task.EAsync Error RequestHandle := do
  let streamId ← Internal.openRequest client.session request options
  pure { client := client, streamId := streamId }

/-- Convert a repository `Http.Request` and open it. A request carrying
`Http.Request.bodySource` is refused with typed `Error.unsupportedRequest` before any command is
queued; otherwise the whole body (or no body) is sent. -/
def openHttpRequest (client : Client) (request : Http.Request)
    (options : RequestOptions := {}) : LeanIn.Task.EAsync Error RequestHandle := do
  match Request.ofHttp request with
  | .error error => throw error
  | .ok converted => openRequest client converted options

/-- Request a graceful connection close (`H3_NO_ERROR`); idempotent. -/
def close (client : Client) : LeanIn.Task.EAsync Error Unit :=
  Internal.closeClient client.session

/-- Close gracefully if not already closing and wait for the driver's connection to reach the
closed state. -/
def drain (client : Client) : LeanIn.Task.EAsync Error Unit :=
  Internal.drainClient client.session

/-- Stop the driver loop, close its endpoint, and fail any local parked waiters; idempotent. -/
def shutdown (client : Client) : LeanIn.Task.EAsync Error Unit :=
  Internal.shutdownClient client.session

/-- Read the connection observation snapshot. Safe from any lane. -/
def observation (client : Client) : IO Observation :=
  Internal.observation client.session

end Client

namespace RequestHandle

/-- Send one incremental request body chunk; `fin = true` ends the request stream after this
chunk. The bytes are accepted by the HTTP/3 engine and bounded by `Limits.sendBufferBytes`
(`bodyTooLarge` when the stream's queued unsent octets would exceed it). -/
def sendBody (handle : RequestHandle) (bytes : ByteArray) (fin : Bool := false) :
    LeanIn.Task.EAsync Error Unit :=
  Internal.sendBody handle.client.session handle.streamId bytes fin

/-- End an incremental request body stream with an empty final DATA frame. -/
def finishBody (handle : RequestHandle) : LeanIn.Task.EAsync Error Unit :=
  Internal.sendBody handle.client.session handle.streamId ByteArray.empty true

/-- Return the next response event in order. Returns `some event` for a queued event, waits
for one while the request is active, raises the typed terminal failure (`streamCancelled`,
`deadline`, `goAway`, `streamReset`, `stopSending`, `connectionClosed`, `connectionLost`,
`idleTimeout`, `closed`, `protocolError`, ...), or returns `none` after normal completion. -/
def next? (handle : RequestHandle) : LeanIn.Task.EAsync Error (Option ResponseEvent) :=
  Internal.nextEvent handle.client.session handle.streamId

/-- Cancel this request handle. Cancelling an already terminal request is a benign no-op. -/
def cancel (handle : RequestHandle) : LeanIn.Task.EAsync Error Unit :=
  Internal.cancelRequest handle.client.session handle.streamId

/-- Replace or clear this request's explicit `Quic.Time` deadline. -/
def setDeadline (handle : RequestHandle) (deadline : Option Quic.Time) :
    LeanIn.Task.EAsync Error Unit :=
  Internal.setDeadline handle.client.session handle.streamId deadline

end RequestHandle

end TransportQuic
