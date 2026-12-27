/-
  The typed refusal and lifecycle vocabulary of the LeanIn client facade.

  Each class is its own constructor: a protocol refusal, an unresolved or foreign destination,
  owner-lane refusals, queue and lifecycle states, transport loss, a GOAWAY-unprocessed stream,
  the adapter's typed transport error and the signer refusal. A prose detail never stands in for
  a class, and `toString` renders one line.
-/
import Http.Client.Config
import Http.Client.Signer
import Http.Protocol
import Http.Session.Transport
import Http.Value
import TransportLeanin.Error

namespace TransportLeanin.Client

open Http

/-- Why a client operation produced no result. -/
inductive Error where
  /-- The protocol preference or destination security was refused before any socket work. -/
  | protocolRefused (refusal : Http.Protocol.Refusal)
  /-- The request URL has no canonical `http`/`https` origin. -/
  | unresolvedDestination (url : Url)
  /-- The request or redirect hop differs from the configured destination origin. -/
  | wrongDestination (expected actual : Http.Client.Origin)
  /-- No owner-lane identity is available in the current context. -/
  | unboundContext
  /-- The current owner lane belongs to a different worker than the bound owner. -/
  | wrongWorker (expected actual : Http.Session.OwnerToken)
  /-- The current owner-lane identity belongs to a different executor. -/
  | wrongExecutor
  /-- The bounded pending queue is full or the connection is otherwise occupied. -/
  | busy (detail : String)
  /-- The client is closing. -/
  | closing
  /-- The client or the owner lane is closed. -/
  | closed
  /-- The configured drain deadline expired before active work settled. -/
  | drainDeadline
  /-- An active connection failed or closed while carrying work. -/
  | connectionLost (detail : String)
  /-- A GOAWAY left this stream unprocessed above the reported last stream identifier. -/
  | goAwayUnprocessed (lastStreamId : UInt32)
  /-- An HTTP/2 response exceeded the per-response frame budget `limit`; the connection ended
  with the peer-protocol refusal (`ProtocolError.tooManyFrames limit`) rather than a transport
  loss. This refusal is connection-level, not a per-stream application failure. -/
  | h2ResponseFrameBudgetExceeded (limit : Nat)
  /-- The configured HTTP/2 receive-window settings were refused before any socket work; the
  detail names the invalid field, its accepted interval and the observed value. -/
  | invalidH2ReceiveWindow (detail : String)
  /-- The adapter's typed transport failure. -/
  | transport (error : TransportLeanin.Error)
  /-- The request signer refused before any request byte was written. -/
  | signer (error : Http.Client.SignerFailure)
deriving Repr, BEq

/-- The error as one line, naming its class and detail. -/
def Error.toString : Error → String
  | .protocolRefused refusal => s!"protocol refused: {reprStr refusal}"
  | .unresolvedDestination url => s!"unresolved destination: {url.render}"
  | .wrongDestination expected actual =>
      s!"wrong destination: expected {expected.scheme}://{expected.host}:{expected.port}, got {actual.scheme}://{actual.host}:{actual.port}"
  | .unboundContext => "no owner-lane context is available"
  | .wrongWorker expected actual =>
      s!"wrong worker: expected {reprStr expected}, got {reprStr actual}"
  | .wrongExecutor => "the owner lane belongs to a different executor"
  | .busy detail => s!"busy: {detail}"
  | .closing => "the client is closing"
  | .closed => "the client is closed"
  | .drainDeadline => "the drain deadline expired"
  | .connectionLost detail => s!"connection lost: {detail}"
  | .goAwayUnprocessed lastStreamId =>
      s!"the peer reported GOAWAY leaving stream {lastStreamId} unprocessed"
  | .h2ResponseFrameBudgetExceeded limit =>
      s!"HTTP/2 response frame budget exceeded: {limit} frames"
  | .invalidH2ReceiveWindow detail =>
      s!"invalid HTTP/2 receive window settings: {detail}"
  | .transport error => error.toString
  | .signer error => s!"signer refused: {Http.Client.SignerFailure.describe error}"

instance : ToString Error := ⟨Error.toString⟩

end TransportLeanin.Client
