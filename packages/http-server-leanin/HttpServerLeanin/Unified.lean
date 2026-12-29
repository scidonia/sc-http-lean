/-
  The unified H1/h2c serving routes over LeanIn's pinned group-carrier entrypoint.

  The cleartext route accepts one group listener and selects the protocol for each connection from
  its buffered prefix without an HTTP/1.1 upgrade handshake: a connection whose prefix matches the
  exact 24-octet HTTP/2 client connection preface `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n` runs the H2
  streaming-sink handler, while any other prefix runs the H1 `PinnedResponsePlanHandler` with all
  buffered bytes as its pending request-head input. The protocol selection is connection-local:
  unknown or garbage prefixes are answered by the H1 malformed-head policy (`400`, connection
  closed), a read timeout or transport error before selection closes only that connection, and
  accept keeps serving siblings.

  The TLS route accepts one `ServerTlsContext` listener and selects per connection from the
  handshake's ALPN protocol with `serveTlsCarrierGroupPinned`'s pre-bind and per-connection refusal
  semantics: `h2` runs the H2 inline streaming-sink core over the TLS byte seam, `http/1.1` (or no
  protocol under `.allowNone`) runs the H1 streaming-sink core over the same seam, and any other
  selection reports `ServerTlsFailure.unsupportedAlpn`. Handshake, ALPN, read, write and transport
  failures are connection-local, reported once through `onTlsFailure`, and free the session.

  This module is additive; the existing separate H1 and H2 sink routes and their semantics are
  unchanged. No legacy HTTP/1.1 `Upgrade: h2c` is implemented.
-/
import HttpServerLeanin.H2
import HttpServerLeanin.Server

namespace HttpServerLeanin

/-- The exact 24-octet HTTP/2 client connection preface. -/
private def h2ClientPreface : ByteArray :=
  String.toUTF8 "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

/-- Whether `buffer` is a proper prefix of the HTTP/2 client connection preface. -/
private def h2PrefacePrefixMatches (buffer : ByteArray) : Bool :=
  buffer.size <= h2ClientPreface.size &&
    buffer == h2ClientPreface.extract 0 buffer.size

/-- Whether `buffer` begins with the exact HTTP/2 client connection preface. -/
private def h2PrefaceMatches (buffer : ByteArray) : Bool :=
  buffer.size >= h2ClientPreface.size &&
    buffer.extract 0 h2ClientPreface.size == h2ClientPreface

/-- The text of one carrier network error, matching the H1 route's read-failure mapping. -/
private def carrierErrorText : LeanIn.Net.Error → String
  | .connect message => message
  | .dns message => message
  | .deadline => "the carrier deadline expired"
  | .cancelled => "the carrier operation was cancelled"
  | .busy => "the carrier is busy with another operation"
  | .closed => "the carrier is closed"
  | .io message => message

/-- Map a byte-seam receive failure observed before protocol selection to the `IO.Error` reported
once to `onBodyFailure`, using the same detail texts as the H1 head reader. -/
private def sniffFailureError : ConnectionFailure → IO.Error
  | .transport .deadline => .userError "the request head read expired"
  | .transport .cancelled => .userError "the request head read was stopped"
  | .transport .closed => .userError "the connection is closed"
  | .transport (.io message) => .userError message
  | .transport error => .userError (carrierErrorText error)
  | .tls failure => .userError s!"server TLS read failed: {reprStr failure}"

/-- Run one caller-supplied callback on the connection's owner lane and resume the pinned step
there, keeping the leaf registration so a callback still runs while a draining route settles; an
`IO.Error` becomes the pinned failure. -/
private def pinnedCallback {α : Type} (pc : LeanIn.Runtime.PinnedConn) (action : IO α) :
    LeanIn.Runtime.Pinned α := do
  let result ← LeanIn.Runtime.PinnedConn.awaitLeaf pc fun resume => do
    let outcome : Except IO.Error α ←
      try
        pure (.ok (← action))
      catch error =>
        pure (.error error)
    resume (match outcome with
      | .ok value => .value value
      | .error error => .error error)
  match result with
  | .value value => pure value
  | .error error => throw error
  | .abort error => throw error

/-- The protocol selected for one accepted cleartext connection: close cleanly on an empty EOF,
run H1 with the buffered bytes as its pending head prefix, run H2 with the buffered bytes as its
initial prefix, or close the connection after reporting a pre-selection read failure. -/
private inductive UnifiedSelection where
  | close
  | h1 (bytes : ByteArray)
  | h2 (bytes : ByteArray)
  | failed (error : IO.Error)

/-- Read from the connection's owner-lane byte seam until the buffered bytes either match the
exact 24-octet HTTP/2 preface (selecting H2 with every buffered byte preserved), stop being a
proper prefix of that preface (selecting H1 with every buffered byte as its pending head), reach a
clean end of stream (close on empty, otherwise H1 containment), or report a read failure. -/
private partial def sniffUnifiedProtocolPinned (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls)
    (buffer : ByteArray) : LeanIn.Runtime.Pinned UnifiedSelection := do
  if buffer.size >= h2ClientPreface.size then
    if h2PrefaceMatches buffer then pure (UnifiedSelection.h2 buffer)
    else pure (UnifiedSelection.h1 buffer)
  else if !h2PrefacePrefixMatches buffer then
    pure (UnifiedSelection.h1 buffer)
  else
    match ← ConnectionIo.recv (ConnectionIo.raw pc) clock controls with
    | ConnectionRead.data chunk =>
        sniffUnifiedProtocolPinned pc clock controls (buffer ++ chunk)
    | ConnectionRead.endOfStream =>
        if buffer.isEmpty then pure UnifiedSelection.close
        else pure (UnifiedSelection.h1 buffer)
    | ConnectionRead.expired =>
        pure (UnifiedSelection.failed (.userError "the request head read expired"))
    | ConnectionRead.failed failure =>
        pure (UnifiedSelection.failed (sniffFailureError failure))

/-- Serve one accepted connection of the cleartext unified listener on its owner lane: observe
`onAccepted?` once before selection, sniff the buffered connection prefix, and dispatch to the H1
streaming-sink bridge or the H2 streaming-sink bridge with the complete buffered prefix as its
initial input. Pre-selection read failures are reported once to `onBodyFailure` and close only
this connection; an answered malformed H1 head stays silent, and H2 failures go to `onFailure`
through the existing H2 connection runtime. -/
private def serveUnifiedConnectionPinned {cap : Nat} {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Pool : LeanIn.Runtime.BlockingPool) (h2Pool : LeanIn.Runtime.BlockingPool)
    (h1Context : H1Context) (h2Context : H2Context)
    (h1Handler : PinnedResponsePlanHandler H1Context)
    (h2Handler : H2ResponsePlanHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options)
    (requestLimits : RequestLimits)
    (onBodyFailure : IO.Error → IO Unit)
    (autoContinue : Bool)
    (telemetry? : Option ServerTelemetryRuntime)
    (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (onAccepted? : Option (Option Nat → IO Unit))
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  match onAccepted? with
  | none => pure ()
  | some observe =>
      let loop? ← LeanIn.Runtime.PinnedConn.acceptedLoopId? pc
      LeanIn.Runtime.PinnedConn.liftIO (observe loop?)
  match ← sniffUnifiedProtocolPinned pc clock controls ByteArray.empty with
  | UnifiedSelection.close => pure ()
  | UnifiedSelection.failed error =>
      let _ ← pinnedCallback pc (onBodyFailure error)
      pure ()
  | UnifiedSelection.h1 pending =>
      H1Internal.serveStreamingSinkConnection h1Pool clock controls requestLimits h1Context
        h1Handler onBodyFailure (ConnectionIo.raw pc) pending
        (autoContinue := autoContinue) (telemetry? := telemetry?)
  | UnifiedSelection.h2 buffered =>
      H2Internal.serveUnifiedConnectionSink executor h2Pool h2Context h2Handler onFailure
        options false buffered pc

/-- Cleartext unified group streaming-sink route: one listener/group serving an H1
`PinnedResponsePlanHandler` and an H2 `H2ResponsePlanHandler`, selecting h2c prior knowledge vs
HTTP/1.1 from a buffered connection prefix (24-octet H2 preface sniff). Unknown/garbage prefixes
are answered/refused connection-locally (H1 malformed-head 400) without stopping accept. No
legacy HTTP/1.1 `Upgrade: h2c`.

Parameters:
- `executor`, `p`, `address`, `count?`, `forceHandoff`, `announce`: LeanIn group startup controls
  as on `serveH1CarrierGroupPinnedStreamingSink` / `serveH2CarrierGroupPinnedStreamingSink`.
- `h1Context`/`h1Handler`: H1 `PinnedResponsePlanHandler`, `RequestLimits`, H1 `onBodyFailure`
  (`IO.Error → IO Unit`, default silent), `autoContinue` (default true), H1 `ServerTelemetry`.
- `h2Context`/`h2Handler`/`onFailure`: H2 `H2ResponsePlanHandler`, `H2Failure → IO Unit`,
  `H2Options` (serverSettings, dispatch `.mailbox`/`.inline`, readControls,
  inlineResponsePrefetch, legacy telemetry/routeTemplate/streamLocal, serverTelemetry).
- `onAccepted?`: observed once per accepted connection before protocol selection.
- `readControls`: route read clock/deadline/stop arm applied to the sniff and per-protocol reads.
- H2 option `readControls` applies to the H2 connection reader as on existing H2 routes.
Returns the group's `Carriers cap × Except IO.Error Unit`, like the existing group routes; group
startup/listener failures remain group-level, per-connection protocol/read/handler failures are
contained as described. -/
def serveUnifiedCarrierGroupPinnedStreamingSink {cap : Nat} {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Context : H1Context) (h2Context : H2Context)
    (p : Nat) (address : Std.Net.SocketAddress)
    (h1Handler : PinnedResponsePlanHandler H1Context)
    (h2Handler : H2ResponsePlanHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2Options := {})
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (onAccepted? : Option (Option Nat → IO Unit) := none)
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) :
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit) := do
  let runtime? ← ServerTelemetryRuntime.new telemetry?
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := readControls.clock?.getD (LeanIn.Runtime.Clock.live hooks)
  let controls : LeanIn.Runtime.PinnedRecvControls :=
    { size := 65536
      deadline := readControls.readDeadline?
      stop := readControls.stop? }
  let h1Pool ← LeanIn.Runtime.BlockingPool.new H1Internal.streamingSinkPoolWidth
  try
    let result ← H2Internal.serveUnifiedGroup executor p address count? forceHandoff announce
      (fun h2Pool pc =>
        serveUnifiedConnectionPinned executor h1Pool h2Pool h1Context h2Context h1Handler
          h2Handler onFailure options requestLimits onBodyFailure autoContinue runtime? clock
          controls onAccepted? pc)
    h1Pool.shutdownAndWait
    pure result
  catch error => do
    h1Pool.shutdownAndWait
    throw error

/-- Serve one accepted connection of the unified TLS streaming-sink listener on its owner lane:
create the per-connection `Tls.Server.Session` through the byte seam, run the handshake under the
context's deadline and the route's read controls, map the selected ALPN protocol to its branch —
`h2` runs the inline H2 streaming-sink core with `H2InlineOptions` converted to `H2Options`
(including `serverTelemetry`) and no stage instrument, `http/1.1` or no protocol under `.allowNone`
runs the H1 streaming-sink core over the TLS seam — report any other selection as
`.unsupportedAlpn`, free the session on every path, and report one typed failure once through
`onTlsFailure`. H1 handler/body/head failures go to `onBodyFailure`; H2 failures go to
`onFailure`; each branch's connection-local containment keeps sibling connections and accept
serving. -/
private def serveTlsUnifiedConnectionPinned {cap : Nat} {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Pool : LeanIn.Runtime.BlockingPool) (h2Pool : LeanIn.Runtime.BlockingPool)
    (h1Context : H1Context) (h2Context : H2Context)
    (h1Handler : PinnedResponsePlanHandler H1Context)
    (h2Handler : H2ResponsePlanHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions)
    (requestLimits : RequestLimits)
    (onBodyFailure : IO.Error → IO Unit)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (routeReadControls : ReadControls)
    (autoContinue : Bool)
    (telemetry? : Option ServerTelemetryRuntime)
    (pc : LeanIn.Runtime.PinnedConn) : LeanIn.Runtime.Pinned Unit := do
  let hooks ← LeanIn.Runtime.PinnedConn.liftIO LeanIn.Runtime.Hooks.new
  let clock := routeReadControls.clock?.getD (LeanIn.Runtime.Clock.live hooks)
  let readControls : LeanIn.Runtime.PinnedRecvControls :=
    { size := 65536
      deadline := routeReadControls.readDeadline?
      stop := routeReadControls.stop? }
  let h2RouteOptions : H2Options :=
    { serverSettings := options.serverSettings, dispatch := .inline,
      readControls := options.readControls,
      inlineResponsePrefetch := options.inlineResponsePrefetch,
      telemetry := options.telemetry,
      routeTemplate := options.routeTemplate,
      streamLocal := options.streamLocal,
      serverTelemetry := options.serverTelemetry }
  let serveH1 : ConnectionIo → LeanIn.Runtime.Pinned (Option ServerTlsFailure) :=
    fun io => H1Internal.serveStreamingSinkConnectionTls h1Pool clock readControls requestLimits
      h1Context h1Handler onBodyFailure io ByteArray.empty
      (autoContinue := autoContinue) (telemetry? := telemetry?)
  match ← ConnectionIo.acceptTls tlsContext pc clock readControls with
  | .error failure =>
      LeanIn.Runtime.PinnedConn.liftIO (onTlsFailure failure)
  | .ok io =>
      let outcome : Except IO.Error (Option ServerTlsFailure) ←
        try
          match ← ConnectionIo.handshake io clock readControls
              (ServerTlsContext.handshakeDeadline? tlsContext) with
          | .error failure => pure (.ok (some failure))
          | .ok () =>
              let selected ← ConnectionIo.selectedAlpn io
              match selected with
              | some "h2" =>
                  let h2Hooks ← LeanIn.Runtime.PinnedConn.liftIO LeanIn.Runtime.Hooks.new
                  let h2Clock := options.readControls.clock?.getD
                    (LeanIn.Runtime.Clock.live h2Hooks)
                  let h2ReadControls : LeanIn.Runtime.PinnedRecvControls :=
                    { size := 65536
                      deadline := options.readControls.readDeadline?
                      stop := options.readControls.stop? }
                  H2Internal.serveEstablishedTlsH2Sink executor h2Pool h2Context h2Handler
                    onFailure h2RouteOptions pc h2Hooks io h2Clock h2ReadControls
              | some "http/1.1" => pure (.ok (← serveH1 io))
              | none =>
                  if ServerTlsContext.alpnPolicy tlsContext == .allowNone then
                    pure (.ok (← serveH1 io))
                  else
                    pure (.ok (some (.unsupportedAlpn none)))
              | some other =>
                  pure (.ok (some (.unsupportedAlpn (some other))))
        catch error =>
          pure (.error error)
      ConnectionIo.free io
      match outcome with
      | .ok none => pure ()
      | .ok (some failure) =>
          LeanIn.Runtime.PinnedConn.liftIO (onTlsFailure failure)
      | .error error => throw error

/-- TLS unified group streaming-sink route: one `ServerTlsContext` listener selecting `h2` or
`http/1.1` by ALPN with `serveTlsCarrierGroupPinned`'s pre-bind and per-connection refusal
semantics. Pre-bind: released context or empty/out-of-set ALPN list returns
`.error (.refused .setup none)` without mutating the context; compatible ALPN is a nonempty subset
of `{h2, http/1.1}`. Per connection: selected `h2` runs the H2 inline streaming-sink core with
`H2InlineOptions` (including `serverTelemetry`); selected `http/1.1`, or `none` under
`.allowNone`, runs the H1 streaming-sink core over the TLS `ConnectionIo` seam; any other selection
reports `ServerTlsFailure.unsupportedAlpn` through `onTlsFailure`. Handshake/ALPN/read/write/
transport failures are connection-local, reported once through `onTlsFailure`, session freed,
accept continues. Normal completion sends TLS write-half shutdown and drains `close_notify`.
Returns `.ok (Carriers cap × Except IO.Error Unit)` or the typed TLS pre-bind refusal error.

Parameters:
- `executor`, `p`, `address`, `count?`, `forceHandoff`, `announce`: LeanIn group startup controls
  as on `serveTlsCarrierGroupPinned` and the existing group routes.
- `h1Context`/`h1Handler`: H1 `PinnedResponsePlanHandler`, `RequestLimits`, H1 `onBodyFailure`
  (`IO.Error → IO Unit`, default silent), `autoContinue` (default true), H1 `ServerTelemetry`.
- `h2Context`/`h2Handler`/`onFailure`: H2 `H2ResponsePlanHandler`, `H2Failure → IO Unit`,
  `H2InlineOptions` (serverSettings, readControls, inlineResponsePrefetch, legacy
  telemetry/routeTemplate/streamLocal, `serverTelemetry`); dispatch is fixed `.inline`.
- `tlsContext`/`onTlsFailure`: the shared server TLS context and the required per-connection typed
  failure callback.
- `readControls`: route read clock/deadline/stop arm applied to the handshake and per-connection
  H1 reads; H2 option `readControls` applies to the H2 connection reader as on existing routes.
No HTTP/1.1 upgrade handover is performed on this route. -/
def serveTlsUnifiedCarrierGroupPinnedStreamingSink {cap : Nat}
    {H1Context H2Context : Type}
    (executor : LeanIn.Runtime.Executor cap)
    (h1Context : H1Context) (h2Context : H2Context)
    (p : Nat) (address : Std.Net.SocketAddress)
    (tlsContext : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (h1Handler : PinnedResponsePlanHandler H1Context)
    (h2Handler : H2ResponsePlanHandler H2Context)
    (onFailure : H2Failure → IO Unit)
    (options : H2InlineOptions := {})
    (requestLimits : RequestLimits := {})
    (onBodyFailure : IO.Error → IO Unit := fun _ => pure ())
    (count? : Option Nat := none) (forceHandoff : Bool := false)
    (announce : Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit :=
      fun _ _ => pure ())
    (readControls : ReadControls := {})
    (autoContinue : Bool := true)
    (telemetry? : Option ServerTelemetry := none) :
    IO (Except Tls.Server.Error (LeanIn.Runtime.Carriers cap × Except IO.Error Unit)) := do
  if ← ServerTlsContext.isReleased tlsContext then
    pure (.error (.refused .setup none))
  else
    let alpn := ServerTlsContext.alpn tlsContext
    let compatible :=
      !alpn.isEmpty && alpn.all (fun entry => entry == "h2" || entry == "http/1.1")
    if !compatible then
      pure (.error (.refused .setup none))
    else do
      let runtime? ← ServerTelemetryRuntime.new telemetry?
      let h1Pool ← LeanIn.Runtime.BlockingPool.new H1Internal.streamingSinkPoolWidth
      try
        let result ← H2Internal.serveUnifiedGroup executor p address count? forceHandoff announce
          (fun h2Pool pc =>
            serveTlsUnifiedConnectionPinned executor h1Pool h2Pool h1Context h2Context
              h1Handler h2Handler onFailure options requestLimits onBodyFailure tlsContext
              onTlsFailure readControls autoContinue runtime? pc)
        h1Pool.shutdownAndWait
        pure (.ok result)
      catch error => do
        h1Pool.shutdownAndWait
        throw error

end HttpServerLeanin
