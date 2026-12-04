/-
  The positive control for the handle-capability contract.

  A downstream consumer must still be able to name and use the public client and
  carrier operations at their current result types, including the pure
  `Takeover.prefetched` observation under its existing dotted name, the
  `ConnectFailure.phase` signal, and the documented `InternalTesting` hooks.
  Each definition below pins the exact signature, so a removed, renamed, or
  re-typed operation fails this file rather than passing as a bare name lookup.

  The last three definitions are imported-consumer let-bound controls. A
  consumer may bind the result of a documented `InternalTesting` adapter and
  then invoke an existing public operation on the bound handle, unchanged. They
  pin the nominal handle structure's source compatibility: the library-issued
  value remains usable at its public handle type through a `let` binding, so the
  adapter result can be passed to `close` or `write` without naming any
  implementation state.
-/
import WebSocketStd
import TransportStd

namespace OpaqueHandles.Control

/-- The connect route returns the typed failure or a client handle. -/
def connectRoute (config : WebSocketStd.Config) (url : String) :
    IO (Except WebSocketStd.ConnectFailure WebSocketStd.Client) :=
  WebSocketStd.connect config url

/-- A text send returns the client's typed error channel. -/
def sendTextRoute (client : WebSocketStd.Client) (value : String) :
    IO (Except WebSocketStd.Error Unit) :=
  WebSocketStd.sendText client value

/-- A binary send returns the client's typed error channel. -/
def sendBinaryRoute (client : WebSocketStd.Client) (value : ByteArray) :
    IO (Except WebSocketStd.Error Unit) :=
  WebSocketStd.sendBinary client value

/-- A receive returns one message, a clean end, or the typed error. -/
def receiveRoute (client : WebSocketStd.Client) :
    IO (Except WebSocketStd.Error (Option WebSocketStd.Message)) :=
  WebSocketStd.receive? client

/-- The close handshake returns the client's typed error channel. -/
def closeRoute (client : WebSocketStd.Client) :
    IO (Except WebSocketStd.Error Unit) :=
  WebSocketStd.close client

/-- The same-name public prefetched-bytes observation is still usable. -/
def prefetchedObservation (takeover : TransportStd.Takeover) : ByteArray :=
  takeover.prefetched

/-- The connect-failure phase signal keeps its type. -/
def connectFailurePhase (failure : WebSocketStd.ConnectFailure) :
    WebSocketStd.ConnectPhase :=
  failure.phase

/-- The reuse disposition query keeps its type. -/
def connectionReusableRoute (connection : TransportStd.Connection) : IO Bool :=
  TransportStd.Connection.reusable? connection

/-- The carrier close keeps its typed result. -/
def connectionCloseRoute (connection : TransportStd.Connection) :
    IO (Except TransportStd.ConnectionError (Option TransportStd.Error)) :=
  TransportStd.Connection.close connection

/-- An exchange close keeps its carrier-error result and the carrier's stored
note. -/
def exchangeCloseRoute (exchange : TransportStd.Exchange) :
    IO (Except TransportStd.ConnectionError (Option TransportStd.Error)) :=
  TransportStd.Exchange.close exchange

/-- The public carrier connect route returns the typed failure or an open
connection handle. This is the route that produces a `TransportStd.Connection`;
`Connection.start` starts an `Exchange` over an open connection instead. -/
def transportConnectRoute (config : TransportStd.Config) (request : Http.Request) :
    IO (Except TransportStd.Error TransportStd.Connection) :=
  TransportStd.connect config request

/-- A carrier starts an exchange over the request. -/
def connectionStartRoute (connection : TransportStd.Connection)
    (request : Http.Request) :
    IO (Except TransportStd.ConnectionError TransportStd.Exchange) :=
  TransportStd.Connection.start connection request

/-- A switching exchange hands over its taken carrier. -/
def exchangeTakeoverRoute (exchange : TransportStd.Exchange) :
    IO (Option TransportStd.Takeover) :=
  TransportStd.Exchange.takeover? exchange

/-- An unbounded taken-carrier read keeps its type. -/
def takeoverReadRoute (takeover : TransportStd.Takeover) :
    IO (Except TransportStd.Error (Option ByteArray)) :=
  TransportStd.Takeover.read? takeover

/-- A controlled taken-carrier read keeps its type. -/
def takeoverReadWithRoute (takeover : TransportStd.Takeover)
    (controls : TransportStd.Takeover.ReadControls) :
    IO (Except TransportStd.Error (Option ByteArray)) :=
  TransportStd.Takeover.readWith? takeover controls

/-- A taken-carrier write keeps its type. -/
def takeoverWriteRoute (takeover : TransportStd.Takeover) (bytes : ByteArray) :
    IO (Except TransportStd.Error Unit) :=
  TransportStd.Takeover.write takeover bytes

/-- A controlled taken-carrier write keeps its type. -/
def takeoverWriteWithRoute (takeover : TransportStd.Takeover) (bytes : ByteArray)
    (controls : TransportStd.Takeover.WriteControls) :
    IO (Except TransportStd.Error Unit) :=
  TransportStd.Takeover.writeWith? takeover bytes controls

/-- A taken-carrier close keeps its release-note result. -/
def takeoverCloseRoute (takeover : TransportStd.Takeover) :
    IO (Option TransportStd.Error) :=
  TransportStd.Takeover.close takeover

/-- The close-hook client seam keeps its signature. -/
def clientWithCloseHooksControl (client : WebSocketStd.Client)
    (hooks : TransportStd.InternalTesting.CloseHooks) : WebSocketStd.Client :=
  WebSocketStd.InternalTesting.clientWithCloseHooks client hooks

/-- The write-observer client seam keeps its signature. -/
def withWriteObserverControl (client : WebSocketStd.Client)
    (observe : ByteArray → IO Unit) : WebSocketStd.Client :=
  WebSocketStd.InternalTesting.withWriteObserver client observe

/-- The queued-control-write observer seam keeps its signature. -/
def withControlWriteQueuedObserverControl (client : WebSocketStd.Client)
    (observe : Http.WebSocket.Opcode → IO Unit) : WebSocketStd.Client :=
  WebSocketStd.InternalTesting.withControlWriteQueuedObserver client observe

/-- The text-conversion observer seam keeps its signature. -/
def withTextConversionObserverControl (client : WebSocketStd.Client)
    (observe : ByteArray → IO Unit) : WebSocketStd.Client :=
  WebSocketStd.InternalTesting.withTextConversionObserver client observe

/-- The write-gate client seam keeps its signature. -/
def withWriteGateControl (client : WebSocketStd.Client)
    (gate : TransportStd.InternalTesting.WriteGate) : WebSocketStd.Client :=
  WebSocketStd.InternalTesting.withWriteGate client gate

/-- The connection close-hook seam keeps its signature. It still acts on the real carrier: the
hook runs inside a public close once teardown is reserved. -/
def connectionWithCloseHooksControl (connection : TransportStd.Connection)
    (hooks : TransportStd.InternalTesting.ConnectionCloseHooks) :
    TransportStd.Connection :=
  TransportStd.InternalTesting.connectionWithCloseHooks connection hooks

/-- The takeover write-hook seam keeps its signature. The replacement write is still taken only
after the carrier's one write reservation. -/
def takeoverWithWriteHooksControl (takeover : TransportStd.Takeover)
    (hooks : TransportStd.InternalTesting.WriteHooks) : TransportStd.Takeover :=
  TransportStd.InternalTesting.takeoverWithWriteHooks takeover hooks

/-- The takeover write-gate seam keeps its signature. The gate runs after reservation and before
the real native write, and the real write still reaches the carrier. -/
def takeoverWithWriteGateControl (takeover : TransportStd.Takeover)
    (gate : TransportStd.InternalTesting.WriteGate) : TransportStd.Takeover :=
  TransportStd.InternalTesting.takeoverWithWriteGate takeover gate

/-- The takeover close-hook seam keeps its signature. The hook runs on the reserving close,
before the real teardown; the other operations still act on the real carrier. -/
def takeoverWithCloseHooksControl (takeover : TransportStd.Takeover)
    (hooks : TransportStd.InternalTesting.CloseHooks) : TransportStd.Takeover :=
  TransportStd.InternalTesting.takeoverWithCloseHooks takeover hooks

/-- An imported consumer binds the write-gate client seam's result and then
closes the bound handle with the existing public operation. -/
def withWriteGateThenCloseControl (client : WebSocketStd.Client)
    (gate : TransportStd.InternalTesting.WriteGate) :
    IO (Except WebSocketStd.Error Unit) :=
  let hooked := WebSocketStd.InternalTesting.withWriteGate client gate
  WebSocketStd.close hooked

/-- An imported consumer binds the takeover write-gate seam's result and then
writes through the bound handle with the existing public operation. -/
def takeoverWithWriteGateThenWriteControl (takeover : TransportStd.Takeover)
    (gate : TransportStd.InternalTesting.WriteGate) (bytes : ByteArray) :
    IO (Except TransportStd.Error Unit) :=
  let hooked := TransportStd.InternalTesting.takeoverWithWriteGate takeover gate
  TransportStd.Takeover.write hooked bytes

/-- An imported consumer binds the connection close-hook seam's result and then
closes the bound handle with the existing public operation. -/
def connectionWithCloseHooksThenCloseControl (connection : TransportStd.Connection)
    (hooks : TransportStd.InternalTesting.ConnectionCloseHooks) :
    IO (Except TransportStd.ConnectionError (Option TransportStd.Error)) :=
  let hooked := TransportStd.InternalTesting.connectionWithCloseHooks connection hooks
  TransportStd.Connection.close hooked

end OpaqueHandles.Control
