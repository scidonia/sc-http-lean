/-
  Server-side TLS configuration, context, and the owner-lane connection byte seam.

  `ServerTlsConfig` is the single route-facing configuration value; `ServerTlsContext` wraps one
  validated, immutable `Tls.Server.Context` created once before any listener binds, and is shared
  read-only across carrier lanes. Each accepted TLS connection constructs its own
  `Tls.Server.Session` and drives it on that connection's accepted owner lane through the internal
  byte seam below: the session never leaves the owner lane, and no thread, reader child, or mutex
  is introduced for it.

  The seam has three internal forms. `ConnectionIo.raw` delegates byte operations unchanged to the
  H1 route's existing `PinnedConn` primitives. `ConnectionIo.rawInline` preserves the H2 inline
  route's existing state snapshot, eager read fast path and `PinnedConn.send`/`sendAll` writes.
  `ConnectionIo.tls` wraps one `Tls.Server.Session` and its
  accepted `PinnedConn`; every synchronous session call runs inline on the owner lane through
  `PinnedConn.liftIO`, raw ciphertext is read with the route's `ReadControls`, and after every
  session call the queued ciphertext is drained through `takeOutput` and sent with the owner-lane
  send primitive. A transport end is passed to `Session.inputEof` once so a clean `close_notify`
  and a truncated record stream stay distinct.

  The seam types are internal to the server package and are not part of its public API.
-/
import Tls
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Net
import LeanIn.Task.Error

namespace HttpServerLeanin

/-- One route's server TLS configuration, mirroring `Tls.Server.Config` plus the route's handshake
bound. `serverCertFile` is a PEM certificate chain path, `serverKeyFile` its matching PEM private
key path, and `caFile` extends the platform trust store for client-certificate verification (only
when `requireClientCert` is true). `alpn` lists the ALPN protocols in server preference order and
`alpnPolicy` decides how a client offering no ALPN extension is treated. `handshakeDeadline?` bounds
the handshake when set; `none` leaves it unbounded. -/
structure ServerTlsConfig where
  /-- PEM server certificate chain path. -/
  serverCertFile : String
  /-- PEM private key path matching `serverCertFile`. -/
  serverKeyFile : String
  /-- Optional client-certificate trust extension, permitted only when `requireClientCert` is true. -/
  caFile : Option String := none
  /-- Fail-closed verification of the client certificate when true. -/
  requireClientCert : Bool := false
  /-- Supported ALPN protocols in server preference order. -/
  alpn : Array String := #[]
  /-- Policy for a client that offers no ALPN extension. -/
  alpnPolicy : Tls.Server.AlpnPolicy := .require
  /-- Route handshake bound; `none` leaves the handshake unbounded. -/
  handshakeDeadline? : Option Std.Time.Millisecond.Offset := none
deriving Repr

/-- The private state behind one server TLS context: the validated sc_tls context, the
configuration it was built from, and the single release flag `free` sets. Every field stays behind
the private spec below, so a `ServerTlsContext` exposes no constructor and no eliminator reaches
the sc_tls handle or the release cell. -/
private structure ServerTlsContextImpl where
  /-- The validated, immutable sc_tls server context shared read-only across carrier lanes. -/
  context : Tls.Server.Context
  /-- The configuration the context was validated from. -/
  config : ServerTlsConfig
  /-- Whether `free` has released this context's caller reference. -/
  released : IO.Ref Bool

private structure ServerTlsContextSpec where
  ty : Type
  ofImpl : ServerTlsContextImpl → ty
  toImpl : ty → ServerTlsContextImpl

private def serverTlsContextSpecImpl : ServerTlsContextSpec where
  ty := ServerTlsContextImpl
  ofImpl := id
  toImpl := id

private opaque serverTlsContextSpec : ServerTlsContextSpec := serverTlsContextSpecImpl

/-- A validated server TLS context: an opaque token over one immutable `Tls.Server.Context`, built
only by `ServerTlsContext.new` and released idempotently by `ServerTlsContext.free`. One context
may be shared concurrently across carrier lanes; each accepted connection creates its own
`Tls.Server.Session` on its accepted connection's owner lane. -/
def ServerTlsContext : Type := serverTlsContextSpec.ty

namespace ServerTlsContext

private def ofImpl (impl : ServerTlsContextImpl) : ServerTlsContext :=
  serverTlsContextSpec.ofImpl impl

private def toImpl (ctx : ServerTlsContext) : ServerTlsContextImpl :=
  serverTlsContextSpec.toImpl ctx

/-- The ALPN protocols this server package can serve. A configured protocol outside this set is
refused at context creation, so a listener never negotiates a protocol it cannot dispatch. -/
private def supportedAlpn (entry : String) : Bool :=
  entry == "http/1.1" || entry == "h2"

/-- Create a validated server TLS context. The configuration is validated through
`Tls.Server.Context.new` — cert/key/CA/requireClientCert/ALPN/policy shape and load refusals come
back as their exact `Tls.Server.Error` constructors — and any ALPN entry outside `{"http/1.1","h2"}`
is refused before that call as `.refused .setup none`. No socket is opened and no session exists
after this call. -/
def new (cfg : ServerTlsConfig) : IO (Except Tls.Server.Error ServerTlsContext) := do
  if cfg.alpn.any (fun entry => !supportedAlpn entry) then
    pure (.error (.refused .setup none))
  else
    match ← Tls.Server.Context.new {
      serverCertFile := cfg.serverCertFile
      serverKeyFile := cfg.serverKeyFile
      caFile := cfg.caFile
      requireClientCert := cfg.requireClientCert
      alpn := cfg.alpn
      alpnPolicy := cfg.alpnPolicy } with
    | .error error => pure (.error error)
    | .ok context =>
      let released ← IO.mkRef false
      pure (.ok (ofImpl { context := context, config := cfg, released := released }))

/-- Release this caller's context reference. Idempotent: a second call does nothing. Live sessions
keep their own reference, and contexts already released refuse route use before any bind. -/
def free (ctx : ServerTlsContext) : IO Unit := do
  let impl := toImpl ctx
  if ← impl.released.get then
    pure ()
  else do
    impl.released.set true
    Tls.Server.Context.free impl.context

/-- The configured ALPN protocol list in server preference order. -/
def alpn (ctx : ServerTlsContext) : Array String :=
  (toImpl ctx).config.alpn

/-- The configured policy for a client offering no ALPN extension. -/
def alpnPolicy (ctx : ServerTlsContext) : Tls.Server.AlpnPolicy :=
  (toImpl ctx).config.alpnPolicy

/-- The configured route handshake bound, when one was set. -/
def handshakeDeadline? (ctx : ServerTlsContext) : Option Std.Time.Millisecond.Offset :=
  (toImpl ctx).config.handshakeDeadline?

/-- Whether this context has been released by `free`. -/
def isReleased (ctx : ServerTlsContext) : IO Bool :=
  (toImpl ctx).released.get

/-- The full configuration the context was validated from, read-only. -/
def config (ctx : ServerTlsContext) : ServerTlsConfig :=
  (toImpl ctx).config

end ServerTlsContext

/-- The typed per-connection outcome of a TLS connection. A handshake refusal keeps its exact
sc_tls error, including ALPN and client-certificate constructors; deadline expiry and caller stop
are distinct; a selected protocol the listener cannot dispatch is `.unsupportedAlpn`; a read error
carries the session's refusal (including `.refused .truncated` versus a clean close); a write error
carries the session's write refusal (including `.writeAfterShutdown`); and a raw transport failure
is `.transport`. -/
inductive ServerTlsFailure where
  /-- The TLS handshake refused with this sc_tls error. -/
  | handshake (error : Tls.Server.Error)
  /-- The configured handshake deadline expired before the handshake completed. -/
  | handshakeDeadline
  /-- The caller's stop arm fired while the handshake was waiting. -/
  | handshakeCancelled
  /-- The handshake selected an ALPN protocol this listener cannot dispatch. -/
  | unsupportedAlpn (protocol : Option String)
  /-- A plaintext read refused with this sc_tls error. -/
  | read (error : Tls.Server.Error)
  /-- A plaintext write refused with this sc_tls error. -/
  | write (error : Tls.Server.Error)
  /-- The accepted raw transport failed. -/
  | transport (error : LeanIn.Net.Error)

/-- Structural equality on a raw carrier error. The carrier type derives no `BEq`, so the
`ServerTlsFailure` instance compares its constructors and messages directly. -/
private def netErrorBeq (a b : LeanIn.Net.Error) : Bool :=
  match a, b with
  | .connect x, .connect y => x == y
  | .dns x, .dns y => x == y
  | .deadline, .deadline => true
  | .cancelled, .cancelled => true
  | .busy, .busy => true
  | .closed, .closed => true
  | .io x, .io y => x == y
  | _, _ => false

/-- The rendered text of a raw carrier error, used by `ServerTlsFailure`'s `Repr`. -/
private def netErrorText : LeanIn.Net.Error → String
  | .connect message => s!"connect {message}"
  | .dns message => s!"dns {message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io {message}"

instance : BEq ServerTlsFailure where
  beq
  | .handshake a, .handshake b => a == b
  | .handshakeDeadline, .handshakeDeadline => true
  | .handshakeCancelled, .handshakeCancelled => true
  | .unsupportedAlpn a, .unsupportedAlpn b => a == b
  | .read a, .read b => a == b
  | .write a, .write b => a == b
  | .transport a, .transport b => netErrorBeq a b
  | _, _ => false

instance : Repr ServerTlsFailure where
  reprPrec failure prec :=
    Repr.reprPrec
      (match failure with
       | .handshake error => s!"ServerTlsFailure.handshake {repr error}"
       | .handshakeDeadline => "ServerTlsFailure.handshakeDeadline"
       | .handshakeCancelled => "ServerTlsFailure.handshakeCancelled"
       | .unsupportedAlpn protocol => s!"ServerTlsFailure.unsupportedAlpn {repr protocol}"
       | .read error => s!"ServerTlsFailure.read {repr error}"
       | .write error => s!"ServerTlsFailure.write {repr error}"
       | .transport error => s!"ServerTlsFailure.transport ({netErrorText error})")
      prec

/-! ## Internal owner-lane byte seam

  The types below are internal to the server package. `TlsPump` pairs one accepted pinned
  connection with its per-connection `Tls.Server.Session`; the session is driven only on the
  connection's owner lane. `ConnectionIo` is the owner-lane byte seam a route writes against: a
  raw connection delegates each operation unchanged to the existing `PinnedConn` primitive, while
  a TLS connection feeds, drains, reads, writes, and shuts down its session over that same owner
  lane. -/

/-- Internal: one accepted pinned connection paired with the per-connection server TLS record
session driven on that connection's owner lane. `clock` and `controls` are the route's resolved
read clock and per-call controls, used when a TLS write or shutdown needs to feed ciphertext. -/
structure TlsPump where
  /-- The accepted pinned connection on which the ciphertext travels. -/
  pc : LeanIn.Runtime.PinnedConn
  /-- The per-connection server record session owned by this connection's owner lane. -/
  session : Tls.Server.Session
  /-- The route's resolved read clock. -/
  clock : LeanIn.Runtime.Clock
  /-- The route's resolved per-call read controls. -/
  controls : LeanIn.Runtime.PinnedRecvControls
  /-- The first typed byte-seam failure this connection observed, kept on the owner lane so the
  route reports it once after the H1 connection loop ends. -/
  failure : IO.Ref (Option ServerTlsFailure)

/-- Internal: whether a caller-supplied stop arm has actually fired, reading its token flag and
its completion cell without blocking. -/
private def stopArmReady (controls : LeanIn.Runtime.PinnedRecvControls) : IO Bool :=
  match controls.stop with
  | none => pure false
  | some stop => do
      if ← LeanIn.Task.Cancel.isSet stop.token then
        pure true
      else
        pure ((← LeanIn.Task.Join.value? stop.cell).isSome)

/-- Internal: receive raw bytes on the accepted owner lane through `PinnedConn.recvWithPinned`,
mapping a cancelled outcome to `.closed` when the caller's stop arm did not fire, exactly as the
route's raw receive helper does. -/
private def recvPinnedRaw (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except LeanIn.Net.Error (Option (Option ByteArray))) := do
  match ← LeanIn.Runtime.PinnedConn.recvWithPinned pc clock controls with
  | .error .cancelled =>
      match controls.stop with
      | none => pure (.error .closed)
      | some _ =>
          let stopFired : Bool ←
            try
              LeanIn.Runtime.PinnedConn.liftIO (stopArmReady controls)
            catch _error =>
              pure false
          pure (.error (if stopFired then .cancelled else .closed))
  | other => pure other

/-- Internal: run one synchronous, non-blocking session action inline on the owner lane. -/
private def liftSession {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.PinnedConn.liftIO action

/-- Internal: release one per-connection session on its owner lane. `Session.free` is
idempotent, so a second release does nothing. -/
private def freePumpSession (pump : TlsPump) : LeanIn.Runtime.Pinned Unit :=
  liftSession (Tls.Server.Session.free pump.session)

/-- Internal: a failure on the byte seam: either the raw carrier error or a typed server TLS
failure. -/
inductive ConnectionFailure where
  /-- The accepted raw transport failed. -/
  | transport (error : LeanIn.Net.Error)
  /-- The server TLS session or pump failed. -/
  | tls (failure : ServerTlsFailure)

/-- Internal: record one typed failure for this connection, keeping the first one observed. -/
private def recordFailure (pump : TlsPump) (failure : ServerTlsFailure) : IO Unit := do
  match ← pump.failure.get with
  | some _ => pure ()
  | none => pump.failure.set (some failure)

/-- Internal: record one byte-seam failure on the owner lane as the connection's typed
`ServerTlsFailure`. -/
private def rememberFailure (pump : TlsPump) (failure : ConnectionFailure) :
    LeanIn.Runtime.Pinned Unit := do
  liftSession (recordFailure pump (match failure with
    | .tls failure => failure
    | .transport error => .transport error))

/-- Internal: the outcome of one byte-seam receive. `data` is a non-empty-or-empty plaintext chunk,
`endOfStream` is a clean end of stream, `expired` is a per-call deadline or stall expiry, and
`failed` is a typed transport or TLS failure. -/
inductive ConnectionRead where
  /-- A received plaintext chunk. -/
  | data (bytes : ByteArray)
  /-- A clean end of stream. -/
  | endOfStream
  /-- A per-call deadline or stall expired. -/
  | expired
  /-- The receive failed. -/
  | failed (failure : ConnectionFailure)

/-- Internal: the outcome of one byte-seam write. -/
inductive ConnectionWrite where
  /-- Every byte was accepted and sent. -/
  | sent
  /-- The write failed. -/
  | failed (failure : ConnectionFailure)
  /-- A raw inline write threw this exact `IO.Error` before it could be classified. -/
  | failedRaw (error : IO.Error)

/-- Internal: drain queued session ciphertext through `takeOutput` until empty, sending each piece on
the owner lane through `PinnedConn.sendOnDeliverRoute`. Called after every session call. -/
private partial def drainOutput (pump : TlsPump) :
    LeanIn.Runtime.Pinned (Except ConnectionFailure Unit) := do
  let bytes ← liftSession (Tls.Server.Session.takeOutput pump.session)
  if bytes.isEmpty then
    pure (.ok ())
  else
    match ← LeanIn.Runtime.PinnedConn.sendOnDeliverRoute pump.pc bytes with
    | .ok () => drainOutput pump
    | .error error => pure (.error (.transport error))

/-- Internal: the raw connection's receive path, preserving the route's existing outcome shape:
data as `some (some bytes)`, clean end as `some none`, per-call expiry as `none`, and the raw
carrier error otherwise. -/
private def rawRecv (pc : LeanIn.Runtime.PinnedConn) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) : LeanIn.Runtime.Pinned ConnectionRead := do
  match ← recvPinnedRaw pc clock controls with
  | .ok (some (some bytes)) => pure (.data bytes)
  | .ok (some none) => pure .endOfStream
  | .ok none => pure .expired
  | .error error => pure (.failed (.transport error))

/-- Internal: the raw connection's one-buffer send path through
`PinnedConn.sendOnDeliverRoute`. -/
private def rawSend (pc : LeanIn.Runtime.PinnedConn) (data : ByteArray) :
    LeanIn.Runtime.Pinned ConnectionWrite := do
  match ← LeanIn.Runtime.PinnedConn.sendOnDeliverRoute pc data with
  | .ok () => pure .sent
  | .error error => pure (.failed (.transport error))

/-- Internal: the raw connection's batch send path through `PinnedConn.sendAllOnDeliverRoute`. -/
private def rawSendAll (pc : LeanIn.Runtime.PinnedConn) (chunks : Array ByteArray) :
    LeanIn.Runtime.Pinned ConnectionWrite := do
  match ← LeanIn.Runtime.PinnedConn.sendAllOnDeliverRoute pc chunks with
  | .ok () => pure .sent
  | .error error => pure (.failed (.transport error))

/-- Internal: the H2 inline route's raw receive path, preserving its state snapshot, eager
no-controls `recvOnDeliverRoute` fast path, controlled `recvWithPinned` path, and terminal detail
texts. A terminal raw outcome is carried as a transport failure whose text is already that detail. -/
private partial def rawInlineRecv (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls)
    (controlledReads : Bool) : LeanIn.Runtime.Pinned ConnectionRead := do
  let connState ← LeanIn.Runtime.PinnedConn.state pc
  if connState.closed then
    pure (.failed (.transport (.io "the HTTP/2 connection is closed")))
  else if connState.peerReset then
    pure (.failed (.transport (.io "the HTTP/2 connection was reset by the peer")))
  else if connState.peerClosed then
    pure .endOfStream
  else if controlledReads then
    let outcome : Except LeanIn.Net.Error (Option (Option ByteArray)) ←
      LeanIn.Runtime.PinnedConn.recvWithPinned pc clock controls
    match outcome with
    | .ok (some (some bytes)) => pure (.data bytes)
    | .ok (some none) => pure .endOfStream
    | .ok none => pure .expired
    | .error .deadline => pure .expired
    | .error .cancelled =>
        pure (.failed (.transport (.io "the HTTP/2 connection read was stopped")))
    | .error .closed =>
        pure (.failed (.transport (.io "the HTTP/2 connection is closed")))
    | .error (.io message) => pure (.failed (.transport (.io message)))
    | .error other => pure (.failed (.transport other))
  else
    try
      let chunk? ← LeanIn.Runtime.PinnedConn.recvOnDeliverRoute pc 65536
      match chunk? with
      | some bytes => pure (.data bytes)
      | none => pure .endOfStream
    catch error =>
      let after ← LeanIn.Runtime.PinnedConn.state pc
      if after.closed then
        pure (.failed (.transport (.io "the HTTP/2 connection is closed")))
      else if after.peerReset then
        pure (.failed (.transport (.io "the HTTP/2 connection was reset by the peer")))
      else
        pure (.failed (.transport (.io (toString error))))

/-- Internal: the H2 inline route's raw single-buffer write, retaining the exact thrown error of
`PinnedConn.send`. -/
private def rawInlineSend (pc : LeanIn.Runtime.PinnedConn) (data : ByteArray) :
    LeanIn.Runtime.Pinned ConnectionWrite := do
  try
    let _ ← LeanIn.Runtime.PinnedConn.send pc data
    pure .sent
  catch error => pure (.failedRaw error)

/-- Internal: the H2 inline route's raw batch write, retaining the exact thrown error of
`PinnedConn.sendAll`. -/
private def rawInlineSendAll (pc : LeanIn.Runtime.PinnedConn) (chunks : Array ByteArray) :
    LeanIn.Runtime.Pinned ConnectionWrite := do
  try
    let _ ← LeanIn.Runtime.PinnedConn.sendAll pc chunks
    pure .sent
  catch error => pure (.failedRaw error)

/-- Internal: read plaintext from a server session on the owner lane, feeding raw ciphertext as the
session requests it and draining queued ciphertext after every session call. `eofFed` records that
`inputEof` was already called after the transport ended, so a session that still wants input cannot
loop forever. -/
private partial def readPlaintext (pump : TlsPump) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (max : Nat) (eofFed : Bool) :
    LeanIn.Runtime.Pinned (Except ConnectionFailure (Option (Option ByteArray))) := do
  let result ← liftSession (Tls.Server.Session.read pump.session max)
  match result with
  | .error error =>
      let _ ← drainOutput pump
      pure (.error (.tls (.read error)))
  | .ok (.data bytes) =>
      match ← drainOutput pump with
      | .ok () => pure (.ok (some (some bytes)))
      | .error failure => pure (.error failure)
  | .ok .eof =>
      match ← drainOutput pump with
      | .ok () => pure (.ok (some none))
      | .error failure => pure (.error failure)
  | .ok .wantWrite =>
      match ← drainOutput pump with
      | .error failure => pure (.error failure)
      | .ok () => readPlaintext pump clock controls max eofFed
  | .ok .wantRead =>
      if eofFed then
        -- After `inputEof`, a read that still wants input cannot be a close_notify; the stream
        -- ended without one. The session's next read reports the truncation, so a residual want
        -- is itself the truncated refusal rather than a clean end.
        pure (.error (.tls (.read (.refused .truncated none))))
      else
        match ← recvPinnedRaw pump.pc clock controls with
        | .ok (some (some bytes)) =>
            match ← liftSession (Tls.Server.Session.feed pump.session bytes) with
            | .error error =>
                let _ ← drainOutput pump
                pure (.error (.tls (.read error)))
            | .ok () =>
                match ← drainOutput pump with
                | .error failure => pure (.error failure)
                | .ok () => readPlaintext pump clock controls max false
        | .ok (some none) =>
            liftSession (Tls.Server.Session.inputEof pump.session)
            readPlaintext pump clock controls max true
        | .ok none => pure (.ok none)
        | .error error => pure (.error (.transport error))

/-- Internal: write plaintext into a server session on the owner lane, advancing the offset by each
accepted short write, draining queued ciphertext after every session call, and feeding ciphertext
when the session reports it wants input. -/
private partial def writePlaintext (pump : TlsPump) (plaintext : ByteArray)
    (offset : USize) : LeanIn.Runtime.Pinned (Except ConnectionFailure Unit) := do
  let result ← liftSession (Tls.Server.Session.write pump.session plaintext offset)
  match result with
  | .error error =>
      let _ ← drainOutput pump
      pure (.error (.tls (.write error)))
  | .ok (.written count) =>
      match ← drainOutput pump with
      | .error failure => pure (.error failure)
      | .ok () =>
          let next := offset.toNat + count.toNat
          if next >= plaintext.size then
            pure (.ok ())
          else if count.toNat == 0 then
            pure (.error (.transport (.io "TLS write accepted no bytes before the end of the buffer")))
          else
            writePlaintext pump plaintext (USize.ofNat next)
  | .ok .wantWrite =>
      match ← drainOutput pump with
      | .error failure => pure (.error failure)
      | .ok () => writePlaintext pump plaintext offset
  | .ok .wantRead =>
      match ← recvPinnedRaw pump.pc pump.clock pump.controls with
      | .ok (some (some bytes)) =>
          match ← liftSession (Tls.Server.Session.feed pump.session bytes) with
          | .error error =>
              let _ ← drainOutput pump
              pure (.error (.tls (.write error)))
          | .ok () =>
              match ← drainOutput pump with
              | .error failure => pure (.error failure)
              | .ok () => writePlaintext pump plaintext offset
      | .ok (some none) =>
          liftSession (Tls.Server.Session.inputEof pump.session)
          writePlaintext pump plaintext offset
      | .ok none => pure (.error (.transport .deadline))
      | .error error => pure (.error (.transport error))

/-- Internal: write a sequence of plaintext buffers into a server session in order. -/
private partial def writeAllPlaintext (pump : TlsPump) (chunks : Array ByteArray)
    (index : Nat) : LeanIn.Runtime.Pinned (Except ConnectionFailure Unit) := do
  if index >= chunks.size then
    pure (.ok ())
  else
    match ← writePlaintext pump chunks[index]! 0 with
    | .ok () => writeAllPlaintext pump chunks (index + 1)
    | .error failure => pure (.error failure)

/-- Internal: compute the remaining handshake runtime bound and fold it into the per-call controls
before one raw ciphertext wait. `deadlineEnd?` is the absolute monotone-nanosecond instant the
handshake bound reaches, computed once before the handshake starts. -/
private inductive HandshakeControls where
  /-- The handshake bound already expired. -/
  | expired
  /-- The controls for the next raw ciphertext wait. -/
  | controls (controls : LeanIn.Runtime.PinnedRecvControls)

private def handshakeControls (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (deadlineEnd? : Option Nat) :
    LeanIn.Runtime.Pinned HandshakeControls := do
  match deadlineEnd? with
  | none => pure (.controls controls)
  | some endNs =>
      let now ← liftSession clock.now
      if now >= endNs then
        pure .expired
      else
        let remainingMs := (endNs - now + 999999) / 1000000
        pure (.controls { controls with
          deadline := some (Std.Time.Millisecond.Offset.ofNat remainingMs) })

/-- Internal: drive a server TLS handshake on the owner lane: call `handshake`, drain output after
every call, feed raw ciphertext on `wantInput`, honor the overall handshake deadline and the caller
stop arm, and free the session on any refusal. -/
private partial def handshakeLoop (pump : TlsPump) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) (deadlineEnd? : Option Nat)
    (eofSeen : Bool) :
    LeanIn.Runtime.Pinned (Except ServerTlsFailure Unit) := do
  let result ← liftSession (Tls.Server.Session.handshake pump.session)
  match result with
  | .error error =>
      let _ ← drainOutput pump
      freePumpSession pump
      pure (.error (.handshake error))
  | .ok step =>
      match ← drainOutput pump with
      | .error failure =>
          freePumpSession pump
          pure (.error (match failure with
            | .transport error => .transport error
            | .tls failure => failure))
      | .ok () =>
          match step with
          | .complete => pure (.ok ())
          | .wantOutput => handshakeLoop pump clock controls deadlineEnd? eofSeen
          | .wantInput =>
              if eofSeen then
                freePumpSession pump
                pure (.error (.handshake (.refused .truncated none)))
              else
                match ← handshakeControls clock controls deadlineEnd? with
                | .expired =>
                    freePumpSession pump
                    pure (.error .handshakeDeadline)
                | .controls controls' =>
                    match ← recvPinnedRaw pump.pc clock controls' with
                    | .ok (some (some bytes)) =>
                        match ← liftSession (Tls.Server.Session.feed pump.session bytes) with
                        | .error error =>
                            let _ ← drainOutput pump
                            freePumpSession pump
                            pure (.error (.handshake error))
                        | .ok () =>
                            match ← drainOutput pump with
                            | .error failure =>
                                freePumpSession pump
                                pure (.error (match failure with
                                  | .transport error => .transport error
                                  | .tls failure => failure))
                            | .ok () => handshakeLoop pump clock controls deadlineEnd? false
                    | .ok (some none) =>
                        liftSession (Tls.Server.Session.inputEof pump.session)
                        handshakeLoop pump clock controls deadlineEnd? true
                    | .ok none =>
                        freePumpSession pump
                        pure (.error .handshakeDeadline)
                    | .error .cancelled =>
                        freePumpSession pump
                        pure (.error .handshakeCancelled)
                    | .error error =>
                        freePumpSession pump
                        pure (.error (.transport error))

/-- Internal: run the server session's write-half shutdown on the owner lane, draining the queued
`close_notify` and feeding ciphertext when shutdown reports it wants input. A `queued` outcome is a
clean close whose alert was drained; `refused` is an abrupt close with nothing queued. -/
private partial def shutdownPlaintext (pump : TlsPump) :
    LeanIn.Runtime.Pinned (Except ConnectionFailure Unit) := do
  let outcome ← liftSession (Tls.Server.Session.shutdown pump.session)
  match outcome with
  | .queued =>
      match ← drainOutput pump with
      | .ok () => pure (.ok ())
      | .error failure => pure (.error failure)
  | .refused =>
      match ← drainOutput pump with
      | .ok () => pure (.ok ())
      | .error failure => pure (.error failure)
  | .wantWrite =>
      match ← drainOutput pump with
      | .ok () => shutdownPlaintext pump
      | .error failure => pure (.error failure)
  | .wantRead =>
      match ← recvPinnedRaw pump.pc pump.clock pump.controls with
      | .ok (some (some bytes)) =>
          match ← liftSession (Tls.Server.Session.feed pump.session bytes) with
          | .error error =>
              let _ ← drainOutput pump
              pure (.error (.tls (.read error)))
          | .ok () =>
              match ← drainOutput pump with
              | .ok () => shutdownPlaintext pump
              | .error failure => pure (.error failure)
      | .ok (some none) =>
          liftSession (Tls.Server.Session.inputEof pump.session)
          shutdownPlaintext pump
      | .ok none => pure (.error (.transport .deadline))
      | .error error => pure (.error (.transport error))

private inductive ConnectionIoImpl where
  /-- An accepted raw pinned connection using the H1 route's byte verbs. -/
  | raw (pc : LeanIn.Runtime.PinnedConn)
  /-- An accepted raw pinned connection using the H2 inline route's eager owner-lane verbs. -/
  | rawInline (pc : LeanIn.Runtime.PinnedConn) (controlledReads : Bool)
  /-- An accepted pinned connection carrying one owner-lane server TLS session. -/
  | tls (pump : TlsPump)

private structure ConnectionIoSpec where
  ty : Type
  ofImpl : ConnectionIoImpl → ty
  toImpl : ty → ConnectionIoImpl

private def connectionIoSpecImpl : ConnectionIoSpec where
  ty := ConnectionIoImpl
  ofImpl := id
  toImpl := id

private opaque connectionIoSpec : ConnectionIoSpec := connectionIoSpecImpl

/-- Internal: the owner-lane byte seam behind a serving connection, a raw accepted `PinnedConn`
under the H1 or H2 inline raw verbs, or one carrying an owner-lane `Tls.Server.Session`. Not
public API: routes use its operations to move bytes, and no caller reaches the raw connection or
session through it. -/
def ConnectionIo : Type := connectionIoSpec.ty

namespace ConnectionIo

private def ofImpl (impl : ConnectionIoImpl) : ConnectionIo := connectionIoSpec.ofImpl impl

private def toImpl (io : ConnectionIo) : ConnectionIoImpl := connectionIoSpec.toImpl io

/-- Internal: a raw connection's byte seam, delegating every operation unchanged to the existing
owner-lane `PinnedConn` primitives. -/
def raw (pc : LeanIn.Runtime.PinnedConn) : ConnectionIo :=
  ofImpl (.raw pc)

/-- Internal: a raw connection's byte seam preserving the H2 inline route's existing owner-lane
operations: the zero-lock `PinnedConn.state` snapshot, `recvOnDeliverRoute`/`recvWithPinned`
reads, and `PinnedConn.send`/`sendAll` writes. -/
def rawInline (pc : LeanIn.Runtime.PinnedConn) (controlledReads : Bool) : ConnectionIo :=
  ofImpl (.rawInline pc controlledReads)

/-- Internal: a TLS connection's byte seam over one accepted pinned connection and its
per-connection server session. -/
def tls (pump : TlsPump) : ConnectionIo :=
  ofImpl (.tls pump)

/-- Internal: the accepted pinned connection behind this byte seam, for the owner-lane facilities
that are not byte operations: blocking-pool submissions, callbacks, and the streaming response
driver. -/
def owner (io : ConnectionIo) : LeanIn.Runtime.PinnedConn :=
  match toImpl io with
  | .raw pc => pc
  | .rawInline pc _ => pc
  | .tls pump => pump.pc

/-- Internal: take the connection's recorded typed failure once, clearing it so a later inspection
cannot report the same failure a second time. -/
def takeFailure? (io : ConnectionIo) : LeanIn.Runtime.Pinned (Option ServerTlsFailure) := do
  match toImpl io with
  | .raw _ => pure none
  | .rawInline _ _ => pure none
  | .tls pump =>
      liftSession do
        let current ← pump.failure.get
        if current.isSome then
          pump.failure.set none
        pure current

/-- Internal: receive bytes on the owner lane. For a raw connection the result is the existing raw
receive outcome; for a TLS connection it is plaintext, with raw ciphertext read and fed and the
session's queued output drained on the same owner lane. -/
def recv (io : ConnectionIo) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned ConnectionRead := do
  match toImpl io with
  | .raw pc => rawRecv pc clock controls
  | .rawInline pc controlledReads => rawInlineRecv pc clock controls controlledReads
  | .tls pump =>
      match ← readPlaintext pump clock controls 65536 false with
      | .ok (some (some bytes)) => pure (.data bytes)
      | .ok (some none) => pure .endOfStream
      | .ok none => pure .expired
      | .error failure =>
          rememberFailure pump failure
          pure (.failed failure)

/-- Internal: send one buffer on the owner lane. A raw connection delegates to
`PinnedConn.sendOnDeliverRoute`; a TLS connection encrypts into its session and drains the queued
ciphertext on the same owner lane. -/
def send (io : ConnectionIo) (data : ByteArray) :
    LeanIn.Runtime.Pinned ConnectionWrite := do
  match toImpl io with
  | .raw pc => rawSend pc data
  | .rawInline pc _ => rawInlineSend pc data
  | .tls pump =>
      match ← writePlaintext pump data 0 with
      | .ok () => pure .sent
      | .error failure =>
          rememberFailure pump failure
          pure (.failed failure)

/-- Internal: send several buffers as one batch on the owner lane. A raw connection delegates to
`PinnedConn.sendAllOnDeliverRoute`; a TLS connection writes each buffer into its session in order
and drains each queued ciphertext piece on the same owner lane. -/
def sendAll (io : ConnectionIo) (chunks : Array ByteArray) :
    LeanIn.Runtime.Pinned ConnectionWrite := do
  match toImpl io with
  | .raw pc => rawSendAll pc chunks
  | .rawInline pc _ => rawInlineSendAll pc chunks
  | .tls pump =>
      match ← writeAllPlaintext pump chunks 0 with
      | .ok () => pure .sent
      | .error failure =>
          rememberFailure pump failure
          pure (.failed failure)

/-- Internal: write an upgrade handover response head. A raw connection keeps the existing
`PinnedConn.send` call and its exact error; a TLS connection writes the head through its session
and records a typed failure for the route to report. -/
def sendHandoverHead (io : ConnectionIo) (data : ByteArray) :
    LeanIn.Runtime.Pinned Unit := do
  match toImpl io with
  | .raw pc => LeanIn.Runtime.PinnedConn.send pc data
  | .rawInline pc _ => LeanIn.Runtime.PinnedConn.send pc data
  | .tls pump =>
      match ← writePlaintext pump data 0 with
      | .ok () => pure ()
      | .error failure =>
          rememberFailure pump failure
          match failure with
          | .tls failure => throw (.userError s!"server TLS write failed: {reprStr failure}")
          | .transport error =>
              throw (.userError s!"server TLS transport send failed: {netErrorText error}")

/-- Internal: shut down the connection's write half on the owner lane. A raw connection delegates
to `PinnedConn.shutdown`; a TLS connection runs the session's write-half shutdown and drains the
queued `close_notify` before returning. -/
def shutdown (io : ConnectionIo) :
    LeanIn.Runtime.Pinned (Except ConnectionFailure Unit) := do
  match toImpl io with
  | .raw pc =>
      LeanIn.Runtime.PinnedConn.shutdown pc
      pure (.ok ())
  | .rawInline pc _ =>
      LeanIn.Runtime.PinnedConn.shutdown pc
      pure (.ok ())
  | .tls pump =>
      match ← shutdownPlaintext pump with
      | .ok () => pure (.ok ())
      | .error failure =>
          rememberFailure pump failure
          pure (.error failure)

/-- Internal: drive the handshake of a TLS connection on the owner lane. A raw connection has no
handshake and completes immediately. `deadline?` is the overall handshake bound relative to the
call, folded into each raw ciphertext wait as a remaining deadline. -/
def handshake (io : ConnectionIo) (clock : LeanIn.Runtime.Clock)
    (controls : LeanIn.Runtime.PinnedRecvControls)
    (deadline? : Option Std.Time.Millisecond.Offset) :
    LeanIn.Runtime.Pinned (Except ServerTlsFailure Unit) := do
  match toImpl io with
  | .raw _ => pure (.ok ())
  | .rawInline _ _ => pure (.ok ())
  | .tls pump =>
      let deadlineEnd? ← match deadline? with
        | none => pure none
        | some bound =>
            let now ← liftSession clock.now
            pure (some (now + bound.toInt.toNat * 1000000))
      handshakeLoop pump clock controls deadlineEnd? false

/-- Internal: the ALPN protocol selected by a completed TLS handshake, or `none` for a raw
connection. -/
def selectedAlpn (io : ConnectionIo) : LeanIn.Runtime.Pinned (Option String) := do
  match toImpl io with
  | .raw _ => pure none
  | .rawInline _ _ => pure none
  | .tls pump => liftSession (Tls.Server.Session.selectedAlpn pump.session)

/-- Internal: the verified client certificate subject of a completed TLS handshake, or `none` for
a raw connection. -/
def peerSubject? (io : ConnectionIo) : LeanIn.Runtime.Pinned (Option String) := do
  match toImpl io with
  | .raw _ => pure none
  | .rawInline _ _ => pure none
  | .tls pump => liftSession (Tls.Server.Session.peerSubject? pump.session)

/-- Internal: release a TLS connection's session on its owner lane. Idempotent; a raw connection
has no session to release. -/
def free (io : ConnectionIo) : LeanIn.Runtime.Pinned Unit := do
  match toImpl io with
  | .raw _ => pure ()
  | .rawInline _ _ => pure ()
  | .tls pump => do
      let lifted : Bool ←
        try
          LeanIn.Runtime.PinnedConn.liftIO (Tls.Server.Session.free pump.session)
          pure true
        catch _error => pure false
      if lifted then
        pure ()
      else
        try
          let _ ← LeanIn.Runtime.PinnedConn.awaitLeaf (α := Unit) pump.pc fun resume => do
            let outcome : Except IO.Error Unit ←
              try
                Tls.Server.Session.free pump.session
                pure (.ok ())
              catch error =>
                pure (.error error)
            resume (match outcome with
              | .ok value => .value value
              | .error error => .error error)
          pure ()
        catch _error => pure ()

/-- Internal: wrap one accepted pinned connection with a fresh server TLS session over `ctx` on
its owner lane. A released context is refused as `.handshake (.refused .setup none)` before any
session is allocated; a session allocation refusal returns its exact `.handshake` error. -/
def acceptTls (ctx : ServerTlsContext) (pc : LeanIn.Runtime.PinnedConn)
    (clock : LeanIn.Runtime.Clock) (controls : LeanIn.Runtime.PinnedRecvControls) :
    LeanIn.Runtime.Pinned (Except ServerTlsFailure ConnectionIo) := do
  if ← liftSession (ServerTlsContext.isReleased ctx) then
    pure (.error (.handshake (.refused .setup none)))
  else
    match ← liftSession (Tls.Server.Session.new (ServerTlsContext.toImpl ctx).context) with
    | .error error => pure (.error (.handshake error))
    | .ok session =>
        let failure ← liftSession (IO.mkRef (none : Option ServerTlsFailure))
        pure (.ok (tls { pc := pc, session := session, clock := clock, controls := controls
                         failure := failure }))

end ConnectionIo

end HttpServerLeanin
