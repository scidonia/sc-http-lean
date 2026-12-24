/-
  Server-side TLS WebSocket upgrade and unified ALPN listener behavior check.

  Actor: a package consumer that owns an executor and handler contexts and calls the public
  `HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreamingUpgrade` route or the public
  `HttpServerLeanin.serveTlsCarrierGroupPinned` route with a `ServerTlsContext` and required
  `onTlsFailure`, together with independent OpenSSL client peer processes built from
  `check/contracts/server-tls-ws-peer.c` and check-owned raw TCP loopback clients.

  Boundary: the public TLS upgrade and unified routes (their pre-bind `Except` results and
  `announce` callbacks), the peer-reported TLS handshake facts (verified server certificate,
  selected ALPN, incoming alert, close_notify), the peer decrypted TLS plaintext, the peer's raw
  TCP wire log, the parsed HTTP/1.1 responses (`Http.Wire`), the WebSocket frames and handshake
  accept decoded with the public `Http.WebSocket` codecs, the HTTP/2 frames decoded with the
  public `Http.H2.Codec` and response binder, and the `onTlsFailure`, `onRefusal`, `onFailure`,
  handler-event and handler-context registers. Loopback `127.0.0.1` ephemeral port only; no
  internal byte-seam type or function is called.

  Certificates and keys are generated at run time with the local `openssl` CLI under
  `${TMPDIR}/n238-server-tls-s4-<pid>` (or `/tmp` when `TMPDIR` is unset) and removed on exit,
  including on failure. The peer executable path is passed with `--peer <path>`.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-server-tls-upgrade-contract && bash check/contracts/server-tls-upgrade-contract.sh'
-/
import Http.H1
import Http.H2
import Http.Server
import Http.WebSocket.Frame
import Http.WebSocket.Handshake
import Http.Wire
import HttpServerLeanin
import HttpServerLeanin.Tls
import HttpServerLeanin.WebSocket
import H2Peer
import LeanIn.Net.Tcp
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import LeanIn.Task.Sync
import Std.Sync.Mutex
import Tls

open Http
open HttpServerLeanin
open H2Peer

namespace ServerTlsUpgradeContract

/-! ## Reporting and bytes -/

structure Reporter where
  passed : IO.Ref Nat
  failed : IO.Ref Nat

def Reporter.make : IO Reporter := do
  pure { passed := ← IO.mkRef 0, failed := ← IO.mkRef 0 }

def Reporter.pass (reporter : Reporter) (label : String) : IO Unit := do
  IO.println s!"PASS {label}"
  reporter.passed.modify (· + 1)

def Reporter.fail (reporter : Reporter) (label detail : String) : IO Unit := do
  IO.println s!"FAIL {label}: {detail}"
  reporter.failed.modify (· + 1)

def merge (current next : Except String Unit) : Except String Unit :=
  match current with
  | .error detail => .error detail
  | .ok () => next

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      s!"<{bytes.size} octets: "
        ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def hexDigit (n : Nat) : Char :=
  if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def bytesToHex (bytes : ByteArray) : String :=
  String.mk (bytes.toList.flatMap fun byte =>
    let n := byte.toNat
    [hexDigit (n / 16), hexDigit (n % 16)])

def hexNibble (c : Char) : Option Nat :=
  let n := c.toNat
  if n >= 48 && n <= 57 then some (n - 48)
  else if n >= 97 && n <= 102 then some (n - 87)
  else if n >= 65 && n <= 70 then some (n - 55)
  else none

def decodeHexAux : List Char → ByteArray → Except String ByteArray
  | [], acc => .ok acc
  | first :: second :: rest, acc =>
      match hexNibble first, hexNibble second with
      | some hi, some lo =>
          decodeHexAux rest (acc.push (UInt8.ofNat (hi * 16 + lo)))
      | _, _ => .error "invalid hex digit"
  | [_], _ => .error "odd-length hex string"

def decodeHex (text : String) : Except String ByteArray :=
  decodeHexAux text.toList ByteArray.empty

def containsBytes (haystack needle : ByteArray) : Bool :=
  if needle.isEmpty then true
  else if needle.size > haystack.size then false
  else Id.run do
    let mut found := false
    let mut index := 0
    while !found && index + needle.size <= haystack.size do
      let mut same := true
      let mut offset := 0
      while same && offset < needle.size do
        if haystack.get! (index + offset) != needle.get! offset then
          same := false
        offset := offset + 1
      if same then found := true
      index := index + 1
    return found

def containsText (haystack : ByteArray) (text : String) : Bool :=
  containsBytes haystack text.toUTF8

def pinnedIO {α : Type} (action : IO α) : LeanIn.Runtime.Pinned α :=
  LeanIn.Runtime.Pinned.awaitShared
    (LeanIn.Runtime.Shared.ofEAsync
      (LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO action)))

def runEAsync {α : Type} (action : LeanIn.Task.EAsync IO.Error α) :
    IO (Except IO.Error α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome : Except IO.Error α ← LeanIn.Runtime.withCarrierLoop fun loop => do
    let result : Except IO.Error α ←
      try LeanIn.Runtime.runOn loop executor action
      catch error => pure (.error error)
    executor.stop
    pure result
  pure outcome

def runClient {α : Type} (action : IO α) : IO (Except String α) := do
  try
    pure (.ok (← action))
  catch error =>
    pure (.error s!"{error}")

/-! ## Registers -/

def recordTlsFailure (log : Std.Mutex (Array ServerTlsFailure))
    (failure : ServerTlsFailure) : IO Unit :=
  log.atomically do
    let current ← (get : Std.AtomicT (Array ServerTlsFailure) IO (Array ServerTlsFailure))
    set (current.push failure)

def tlsFailuresSnapshot (log : Std.Mutex (Array ServerTlsFailure)) :
    IO (Array ServerTlsFailure) :=
  log.atomically do
    pure (← (get : Std.AtomicT (Array ServerTlsFailure) IO (Array ServerTlsFailure)))

def expectTlsFailures (log : Std.Mutex (Array ServerTlsFailure))
    (expected : Array ServerTlsFailure) : IO (Except String Unit) := do
  let actual ← tlsFailuresSnapshot log
  if actual == expected then pure (.ok ())
  else pure (.error s!"expected onTlsFailure entries {repr expected}, got {repr actual}")

def expectTlsFailuresWhere (log : Std.Mutex (Array ServerTlsFailure))
    (expectedCount : Nat) (predicate : ServerTlsFailure → Bool) :
    IO (Except String Unit) := do
  let actual ← tlsFailuresSnapshot log
  if actual.size == expectedCount && actual.all predicate then pure (.ok ())
  else pure (.error
    s!"expected {expectedCount} onTlsFailure entr(y/ies) matching the relation, got {repr actual}")

def isTruncatedRead : ServerTlsFailure → Bool
  | .read (.refused .truncated _) => true
  | _ => false

def isRecordRead : ServerTlsFailure → Bool
  | .read (.refused .record _) => true
  | _ => false

def isHandshakeFailure : ServerTlsFailure → Bool
  | .handshake _ => true
  | _ => false

def recordRefusal (log : Std.Mutex (Array HandoverRefusal))
    (refusal : HandoverRefusal) : IO Unit :=
  log.atomically do
    let current ← (get : Std.AtomicT (Array HandoverRefusal) IO (Array HandoverRefusal))
    set (current.push refusal)

def refusalsSnapshot (log : Std.Mutex (Array HandoverRefusal)) :
    IO (Array HandoverRefusal) :=
  log.atomically do
    pure (← (get : Std.AtomicT (Array HandoverRefusal) IO (Array HandoverRefusal)))

def expectRefusals (log : Std.Mutex (Array HandoverRefusal))
    (expected : Array HandoverRefusal) : IO (Except String Unit) := do
  let actual ← refusalsSnapshot log
  if actual == expected then pure (.ok ())
  else pure (.error s!"expected onRefusal entries {repr expected}, got {repr actual}")

def cleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def streamFailuresOf (failures : Array FailureObservation) : Array FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream streamId detail => some (.stream streamId detail)
    | .connection _ => none

def connectionFailuresOf (failures : Array FailureObservation) : Array FailureObservation :=
  failures.filterMap fun failure =>
    match failure with
    | .stream _ _ => none
    | .connection detail => some (.connection detail)

def expectH2Failures (log : Std.Mutex (Array FailureObservation))
    (expected : Array FailureObservation) : IO (Except String Unit) := do
  let actual ← snapshotFailures log
  if actual == expected then pure (.ok ())
  else pure (.error s!"expected onFailure entries {repr expected}, got {repr actual}")

structure Invocation where
  context : String
  target : String
deriving Repr, BEq

def recordInvocation (log : Std.Mutex (Array Invocation)) (context target : String) : IO Unit :=
  log.atomically do
    let current ← (get : Std.AtomicT (Array Invocation) IO (Array Invocation))
    set (current.push { context := context, target := target })

def invocationsSnapshot (log : Std.Mutex (Array Invocation)) :
    IO (Array Invocation) :=
  log.atomically do
    pure (← (get : Std.AtomicT (Array Invocation) IO (Array Invocation)))

structure WsConn where
  context : String
  target : String
  events : IO.Ref (Array WebSocketEvent)
  outcome : IO.Ref (Option WebSocketOutcome)
  sendFailures : IO.Ref (Array String)

def recordWsConn (log : Std.Mutex (Array WsConn)) (context target : String) : IO WsConn := do
  let events ← IO.mkRef (#[] : Array WebSocketEvent)
  let outcome ← IO.mkRef (none : Option WebSocketOutcome)
  let sendFailures ← IO.mkRef (#[] : Array String)
  let conn := { context := context, target := target, events := events, outcome := outcome,
                sendFailures := sendFailures }
  log.atomically do
    let current ← (get : Std.AtomicT (Array WsConn) IO (Array WsConn))
    set (current.push conn)
  pure conn

def wsConnsSnapshot (log : Std.Mutex (Array WsConn)) : IO (Array WsConn) :=
  log.atomically do
    let current ← (get : Std.AtomicT (Array WsConn) IO (Array WsConn))
    pure current

def dummyWsConn : IO WsConn := do
  let events ← IO.mkRef (#[] : Array WebSocketEvent)
  let outcome ← IO.mkRef (none : Option WebSocketOutcome)
  let sendFailures ← IO.mkRef (#[] : Array String)
  pure { context := "", target := "", events := events, outcome := outcome,
         sendFailures := sendFailures }

def firstWsConn (conns : Array WsConn) : IO WsConn := do
  match conns[0]? with
  | some conn => pure conn
  | none => dummyWsConn

def wsConnAt (conns : Array WsConn) (index : Nat) : IO WsConn := do
  match conns[index]? with
  | some conn => pure conn
  | none => dummyWsConn

structure H2StreamRecord where
  context : String
  path : String
  streamId : UInt32
deriving Repr, BEq

def recordH2Stream (log : Std.Mutex (Array H2StreamRecord)) (context : String)
    (request : H2Request) : IO Unit :=
  log.atomically do
    let current ← (get : Std.AtomicT (Array H2StreamRecord) IO (Array H2StreamRecord))
    set (current.push
      { context := context, path := request.head.path, streamId := request.streamId })

def h2StreamsSnapshot (log : Std.Mutex (Array H2StreamRecord)) :
    IO (Array H2StreamRecord) :=
  log.atomically do
    pure (← (get : Std.AtomicT (Array H2StreamRecord) IO (Array H2StreamRecord)))

def countOf {α : Type} [BEq α] (items : Array α) (value : α) : Nat :=
  (items.filter fun item => item == value).size

def expectPairMultiset {α : Type} [BEq α] [Repr α] (label : String)
    (actual expected : Array α) : Except String Unit := do
  if actual.size != expected.size then
    throw s!"{label}: expected {repr expected}, got {repr actual}"
  for value in expected do
    if countOf actual value != countOf expected value then
      throw s!"{label}: expected {repr expected}, got {repr actual}"

def expectInvocationMultiset (label : String) (log : Std.Mutex (Array Invocation))
    (expected : Array Invocation) : IO (Except String Unit) := do
  let actual ← invocationsSnapshot log
  pure (expectPairMultiset label actual expected)

def expectH2StreamMultiset (label : String) (log : Std.Mutex (Array H2StreamRecord))
    (expected : Array (String × String)) : IO (Except String Unit) := do
  let actual ← h2StreamsSnapshot log
  let actualPairs := actual.map fun record => (record.context, record.path)
  let expectedPairs := expected.map fun pair => pair
  pure (expectPairMultiset label actualPairs expectedPairs)

/-! ## Route handlers -/

def httpResponseOf (status : Nat) (body : ByteArray) : Http.Server.Response :=
  { status := { code := status }, headers := #[], body := some (Http.BodySource.ofBytes body) }

def httpResponseEmpty (status : Nat) : Http.Server.Response :=
  { status := { code := status }, headers := #[], body := none }

partial def echoWsConnection (record : WsConn) (conn : WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  match ← conn.next? with
  | .error _ => pure ()
  | .ok event => do
      pinnedIO (record.events.modify fun events => events.push event)
      match event with
      | .text value => do
          let result ← conn.sendText value
          match result with
          | .ok () => pure ()
          | .error failure =>
              pinnedIO (record.sendFailures.modify fun failures => failures.push (reprStr failure))
          echoWsConnection record conn
      | .binary payload => do
          let result ← conn.sendBinary payload
          match result with
          | .ok () => pure ()
          | .error failure =>
              pinnedIO (record.sendFailures.modify fun failures => failures.push (reprStr failure))
          echoWsConnection record conn
      | .close _ => pure ()
      | _ => echoWsConnection record conn

def serverCloseWsConnection (record : WsConn) (conn : WebSocketConnection) :
    LeanIn.Runtime.Pinned Unit := do
  let sent ← conn.sendText "server-close-hello"
  match sent with
  | .ok () => pure ()
  | .error failure =>
      pinnedIO (record.sendFailures.modify fun failures => failures.push (reprStr failure))
  let closed ← conn.close (some 1000) "bye"
  match closed with
  | .ok () => pure ()
  | .error failure =>
      pinnedIO (record.sendFailures.modify fun failures => failures.push (reprStr failure))

def onOutcomeRecord (record : WsConn) : WebSocketOutcome → LeanIn.Runtime.Pinned Unit :=
  fun outcome => pinnedIO (record.outcome.set (some outcome))

def upgradeHandler (invocations : Std.Mutex (Array Invocation))
    (wsConns : Std.Mutex (Array WsConn)) :
    PinnedStreamingUpgradeHandler String (UpgradeChannel 256) :=
  fun context request => do
    let target := request.head.target
    pinnedIO (recordInvocation invocations context target)
    if target == "/ws" then do
      let record ← pinnedIO (recordWsConn wsConns context target)
      let config : WebSocketConfig := {}
      webSocketHandler (cap := 256) (Context := Unit) config
        (echoWsConnection record) (onOutcomeRecord record) (fun _ => pure ()) () request
    else if target == "/ws-server-close" then do
      let record ← pinnedIO (recordWsConn wsConns context target)
      let config : WebSocketConfig := {}
      webSocketUpgrade (cap := 256) config request (serverCloseWsConnection record)
        (onOutcomeRecord record)
    else if target == "/refuse" then
      pure (.handover
        { response := httpResponseEmpty 200
          continuation := fun _ _ => pure () })
    else
      pure (.response (httpResponseEmpty 404))

def unifiedH1Handler (invocations : Std.Mutex (Array Invocation))
    (wsConns : Std.Mutex (Array WsConn)) :
    PinnedStreamingUpgradeHandler String (UpgradeChannel 256) :=
  fun context request => do
    let target := request.head.target
    pinnedIO (recordInvocation invocations context target)
    if target == "/u1/alpha" then
      pure (.response (httpResponseOf 200 "unified-h1-alpha-0123456789".toUTF8))
    else if target == "/u1/beta" then
      pure (.response (httpResponseOf 200 "unified-h1-beta-abcdef".toUTF8))
    else if target == "/ws" then do
      let record ← pinnedIO (recordWsConn wsConns context target)
      let config : WebSocketConfig := {}
      webSocketHandler (cap := 256) (Context := Unit) config
        (echoWsConnection record) (onOutcomeRecord record) (fun _ => pure ()) () request
    else if target == "/refuse" then
      pure (.handover
        { response := httpResponseEmpty 200
          continuation := fun _ _ => pure () })
    else
      pure (.response (httpResponseEmpty 404))

def h2BodyForPath (path : String) : ByteArray :=
  if path == "/u2/alpha" then "unified-h2-alpha-0123456789".toUTF8
  else if path == "/u2/beta" then "unified-h2-beta-abcdef".toUTF8
  else ("unified-h2:" ++ path).toUTF8

def h2HandlerFor (register : Std.Mutex (Array H2StreamRecord)) :
    H2StreamingHandler String :=
  fun context request => do
    eio (recordH2Stream register context request)
    pure (httpResponseOf 200 (h2BodyForPath request.head.path))

/-! ## TLS configuration and route harness -/

def tlsConfig (dir : String) (alpn : Array String := #["http/1.1"])
    (policy : Tls.Server.AlpnPolicy := .require) : ServerTlsConfig :=
  { serverCertFile := dir ++ "/server.crt"
    serverKeyFile := dir ++ "/server.key"
    caFile := none
    requireClientCert := false
    alpn := alpn
    alpnPolicy := policy
    handshakeDeadline? := none }

def newContext (label : String) (cfg : ServerTlsConfig) :
    IO (Except String ServerTlsContext) := do
  match ← ServerTlsContext.new cfg with
  | .error error =>
      pure (.error s!"{label}: ServerTlsContext.new refused with {repr error}")
  | .ok ctx => pure (.ok ctx)

def tryFree (ctx : ServerTlsContext) : IO (Option String) := do
  try
    ServerTlsContext.free ctx
    pure none
  catch error =>
    pure (some s!"{error}")

def freeQuietly (ctx : ServerTlsContext) : IO Unit := do
  try ServerTlsContext.free ctx catch _ => pure ()

def portOf (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

structure RouteResult (α : Type) where
  route : Except String Unit
  client : Except String α

def watchRouteTask (announce : Announce)
    (task : Task (Except IO.Error (Except String Unit))) : IO Unit := do
  let _ ← IO.asTask (do
      match ← IO.wait task with
      | .ok (.ok ()) =>
          Announce.fail announce
            (IO.userError "the route finished without publishing its bound address")
      | .ok (.error detail) => Announce.fail announce (IO.userError detail)
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  pure ()

def finishRouteOutcome (outcome : Except IO.Error (Except String Unit)) :
    Except String Unit :=
  match outcome with
  | .ok (.ok ()) => .ok ()
  | .ok (.error detail) => .error detail
  | .error error => .error s!"the route task failed: {error}"

def runUpgradeTlsRoute {α : Type} (ctx : ServerTlsContext)
    (p count : Nat) (handlerContext : String)
    (handler : PinnedStreamingUpgradeHandler String (UpgradeChannel 256))
    (onRefusal : HandoverRefusal → IO Unit)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (client : Nat → IO (Except String α)) : IO (RouteResult α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let task : Task (Except IO.Error (Except String Unit)) ← IO.asTask (do
      try
        match ← HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreamingUpgrade executor
            handlerContext p (LeanIn.Runtime.loopback 0) ctx onTlsFailure handler onRefusal
            (count? := some count)
            (announce := fun address _ => Announce.publish announce address) with
        | .error tlsError =>
            pure (.error s!"the route returned TLS error {repr tlsError}")
        | .ok (_carriers, inner) =>
            match inner with
            | .ok () => pure (.ok ())
            | .error error =>
                pure (.error s!"the route inner result failed: {error}")
      catch error =>
        Announce.fail announce error
        pure (.error s!"the route threw: {error}")) _root_.Task.Priority.dedicated
  watchRouteTask announce task
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      LeanIn.Runtime.Io.stop
      pure { route := .error s!"the route failed to announce: {error}",
             client := .error "the route never published its bound address" }
  | .ok address => do
      let port := portOf address
      let clientResult ← try client port catch error =>
        pure (.error s!"client threw: {error}")
      let outcome ← IO.wait task
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      pure { route := finishRouteOutcome outcome, client := clientResult }

def runUnifiedTlsRoute {α : Type} (ctx : ServerTlsContext)
    (p count : Nat) (h1Handler : PinnedStreamingUpgradeHandler String (UpgradeChannel 256))
    (onRefusal : HandoverRefusal → IO Unit) (h2Handler : H2StreamingHandler String)
    (onFailure : H2Failure → IO Unit) (onTlsFailure : ServerTlsFailure → IO Unit)
    (client : Nat → IO (Except String α)) : IO (RouteResult α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let task : Task (Except IO.Error (Except String Unit)) ← IO.asTask (do
      try
        match ← HttpServerLeanin.serveTlsCarrierGroupPinned executor "h1-ctx" "h2-ctx"
            p (LeanIn.Runtime.loopback 0) ctx onTlsFailure h1Handler onRefusal h2Handler
            onFailure (count? := some count)
            (announce := fun address _ => Announce.publish announce address) with
        | .error tlsError =>
            pure (.error s!"the route returned TLS error {repr tlsError}")
        | .ok (_carriers, inner) =>
            match inner with
            | .ok () => pure (.ok ())
            | .error error =>
                pure (.error s!"the route inner result failed: {error}")
      catch error =>
        Announce.fail announce error
        pure (.error s!"the route threw: {error}")) _root_.Task.Priority.dedicated
  watchRouteTask announce task
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      LeanIn.Runtime.Io.stop
      pure { route := .error s!"the route failed to announce: {error}",
             client := .error "the route never published its bound address" }
  | .ok address => do
      let port := portOf address
      let clientResult ← try client port catch error =>
        pure (.error s!"client threw: {error}")
      let outcome ← IO.wait task
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      pure { route := finishRouteOutcome outcome, client := clientResult }

/-! ## Independent peer process -/

abbrev PeerChild := IO.Process.Child
  { stdin := .piped, stdout := .piped, stderr := .inherit }

structure TlsPeer where
  child : PeerChild
  report : IO.Ref (List (String × String))
  ready : IO.Ref Bool
  plain : IO.Ref ByteArray
  frames : IO.Ref (Array H2Peer.Frame)
  eof : IO.Ref Bool
  shutdown : IO.Ref Bool
  alert : IO.Ref Nat

def readLineOpt (handle : IO.FS.Handle) (limit : Nat) : IO (Option String) := do
  let mut bytes : Array UInt8 := #[]
  let mut sawAny := false
  let mut done := false
  while !done && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      done := true
    else do
      sawAny := true
      let byte := chunk.get! 0
      if byte == 10 then done := true
      else if byte == 13 then pure ()
      else bytes := bytes.push byte
  if !sawAny && bytes.isEmpty then pure none
  else pure (some (String.fromUTF8? (ByteArray.mk bytes) |>.getD ""))

def parseKvLine (line : String) : Option (String × String) :=
  match line.splitOn "=" with
  | [] => none
  | key :: rest => some (key, String.intercalate "=" rest)

def kvPairs (tokens : List String) : List (String × String) :=
  tokens.filterMap fun token =>
    match token.splitOn "=" with
    | [] => none
    | key :: rest =>
        if key.isEmpty then none
        else some (key, String.intercalate "=" rest)

def kvGet (pairs : List (String × String)) (key : String) : Option String :=
  (pairs.find? fun pair => pair.1 == key).map fun pair => pair.2

def kvBool (pairs : List (String × String)) (key : String) (default : Bool) : Bool :=
  match kvGet pairs key with
  | some "1" => true
  | some "0" => false
  | some _ => default
  | none => default

def kvNat (pairs : List (String × String)) (key : String) (default : Nat) : Nat :=
  match kvGet pairs key with
  | some value => value.toNat? |>.getD default
  | none => default

def spawnTlsPeer (peerPath : String) (port : Nat) (dir : String)
    (alpnArgs : Array String) (minVersion : String := "tls1.3")
    (maxVersion : String := "tls1.3") (rawLog? : Option String := none) : IO TlsPeer := do
  let rawArgs := match rawLog? with
    | some path => #["--raw-log", path]
    | none => #[]
  let args := #["--connect", s!"127.0.0.1:{port}", "--ca", dir ++ "/server-ca.crt",
                "--host", "localhost", "--min-version", minVersion, "--max-version", maxVersion]
                ++ alpnArgs ++ rawArgs
  let child : PeerChild ← IO.Process.spawn {
    cmd := peerPath
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let report ← IO.mkRef ([] : List (String × String))
  let ready ← IO.mkRef false
  let plain ← IO.mkRef ByteArray.empty
  let frames ← IO.mkRef (#[] : Array H2Peer.Frame)
  let eof ← IO.mkRef false
  let shutdown ← IO.mkRef false
  let alert ← IO.mkRef (0 : Nat)
  pure { child := child, report := report, ready := ready, plain := plain, frames := frames,
         eof := eof, shutdown := shutdown, alert := alert }

def peerSendLine (peer : TlsPeer) (line : String) : IO Unit := do
  peer.child.stdin.putStr (line ++ "\n")
  peer.child.stdin.flush

def readPeerLine (peer : TlsPeer) (limit : Nat := 1000000) : IO String := do
  match ← readLineOpt peer.child.stdout limit with
  | none => throw (IO.userError "the peer closed its output before a reply line")
  | some line => pure line.trimAscii.toString

def peerCompleteHandshake (peer : TlsPeer) : IO Unit := do
  let mut ready := false
  let mut closed := false
  let mut guard := 0
  while !ready && !closed && guard < 64 do
    guard := guard + 1
    match ← readLineOpt peer.child.stdout 4096 with
    | none =>
        let report ← peer.report.get
        throw (IO.userError
          s!"the peer ended before reporting ready or closed; report={reprStr report}")
    | some raw =>
        let line := raw.trimAscii.toString
        if line.isEmpty then pure ()
        else
          match parseKvLine line with
          | none => pure ()
          | some (key, value) =>
              if key == "ready" && value == "1" then
                ready := true
              else if key == "closed" && value == "1" then
                closed := true
              else
                peer.report.modify fun entries => entries ++ [(key, value)]
  unless ready || closed do
    throw (IO.userError "the peer printed neither ready nor closed")
  peer.ready.set ready

def peerReportGet (peer : TlsPeer) (key : String) : IO (Option String) := do
  let report ← peer.report.get
  pure ((report.find? fun entry => entry.1 == key).map fun entry => entry.2)

def peerCheckReport (peer : TlsPeer) (expectations : Array (String × String)) :
    IO (Except String Unit) := do
  let mut result : Except String Unit := .ok ()
  for expectation in expectations do
    match ← peerReportGet peer expectation.1 with
    | none =>
        let report ← peer.report.get
        result := merge result
          (.error s!"peer report missing {expectation.1}; report={reprStr report}")
    | some actual =>
        if actual != expectation.2 then
          result := merge result
            (.error s!"peer {expectation.1}: expected {reprStr expectation.2}, got {reprStr actual}")
  pure result

def peerWait (peer : TlsPeer) : IO UInt32 := do
  peer.child.wait

def peerWaitZero (label : String) (peer : TlsPeer) : IO (Except String Unit) := do
  let code ← peer.child.wait
  if code == 0 then pure (.ok ())
  else pure (.error s!"{label}: peer exited {code}")

structure PeerRead where
  data : ByteArray := ByteArray.empty
  eof : Bool := false
  shutdown : Bool := false
  alert : Nat := 0
  idle : Bool := false

def parseCommandReply (label : String) (line : String) :
    IO (String × List (String × String)) := do
  let heading := label ++ " "
  if !line.startsWith heading then
    throw (IO.userError s!"peer reply {reprStr line} does not start with {reprStr heading}")
  let rest := (line.drop heading.length).toString
  if rest.startsWith "eof=" || rest.startsWith "idle=" || rest.startsWith " eof="
      || rest.startsWith " idle=" then
    pure ("", kvPairs (rest.splitOn " "))
  else
    match rest.splitOn " " with
    | hex :: tail => pure (hex, kvPairs tail)
    | [] => pure ("", [])

def decodeHexOrThrow (label : String) (text : String) : IO ByteArray := do
  match decodeHex text with
  | .ok bytes => pure bytes
  | .error detail => throw (IO.userError s!"{label} reply carried invalid hex: {detail}")

def peerRawRead (peer : TlsPeer) (max : Nat) : IO PeerRead := do
  peerSendLine peer s!"READ {max}"
  let line ← readPeerLine peer 1000000
  if line.startsWith "ERROR " then
    throw (IO.userError s!"peer READ failed: {line}")
  let (hex, pairs) ← parseCommandReply "RECV" line
  let data ← decodeHexOrThrow "RECV" hex
  pure { data := data, eof := kvBool pairs "eof" false,
         shutdown := kvBool pairs "shutdown" false, alert := kvNat pairs "alert" 0 }

def peerQuiet (peer : TlsPeer) (ms : Nat) : IO PeerRead := do
  peerSendLine peer s!"QUIET {ms}"
  let line ← readPeerLine peer 1000000
  if line.startsWith "ERROR " then
    throw (IO.userError s!"peer QUIET failed: {line}")
  let (hex, pairs) ← parseCommandReply "QUIET" line
  let data ← decodeHexOrThrow "QUIET" hex
  pure { data := data, idle := kvBool pairs "idle" false, eof := kvBool pairs "eof" false,
         shutdown := kvBool pairs "shutdown" false, alert := kvNat pairs "alert" 0 }

def peerRead (peer : TlsPeer) (max : Nat) : IO PeerRead := do
  let read ← peerRawRead peer max
  if read.data.size > 0 then
    peer.plain.modify fun buffer => buffer ++ read.data
  if read.eof then peer.eof.set true
  if read.shutdown then peer.shutdown.set true
  if read.alert != 0 then peer.alert.set read.alert
  pure read

def peerSendBytes (peer : TlsPeer) (bytes : ByteArray) : IO Unit := do
  peerSendLine peer ("SEND " ++ bytesToHex bytes)
  let reply ← readPeerLine peer 1024
  if reply.startsWith "SENT " then
    let count := ((reply.drop 5).toString.trimAscii.toString).toNat?
    if count == some bytes.size then pure ()
    else throw (IO.userError
      s!"peer SEND acknowledged {reprStr reply} for {bytes.size} octets")
  else throw (IO.userError s!"peer SEND failed: {reprStr reply}")

def peerShutdown (peer : TlsPeer) : IO Unit := do
  peerSendLine peer "SHUTDOWN"
  let reply ← readPeerLine peer 1024
  if reply != "SHUTDOWN sent=1" then
    throw (IO.userError s!"peer SHUTDOWN reply {reprStr reply}")

def peerClose (peer : TlsPeer) : IO UInt32 := do
  peerSendLine peer "CLOSE"
  let reply ← readPeerLine peer 1024
  if reply != "CLOSED" then
    throw (IO.userError s!"peer CLOSE reply {reprStr reply}")
  peer.child.wait

def peerAbort (peer : TlsPeer) : IO UInt32 := do
  peerSendLine peer "ABORT"
  let reply ← readPeerLine peer 1024
  if reply != "ABORTED" then
    throw (IO.userError s!"peer ABORT reply {reprStr reply}")
  peer.child.wait

def peerInject (peer : TlsPeer) (bytes : ByteArray) : IO Unit := do
  peerSendLine peer ("INJECT " ++ bytesToHex bytes)
  let reply ← readPeerLine peer 1024
  if reply == s!"INJECTED {bytes.size}" then pure ()
  else throw (IO.userError s!"peer INJECT reply {reprStr reply} for {bytes.size} octets")

def peerMark (peer : TlsPeer) (label : String) : IO Unit := do
  peerSendLine peer ("MARK " ++ label)
  let reply ← readPeerLine peer 1024
  if reply != "MARKED " ++ label then
    throw (IO.userError s!"peer MARK reply {reprStr reply}")

structure DrainResult where
  data : ByteArray
  eof : Bool
  shutdown : Bool
  alert : Nat

def peerDrainToEof (peer : TlsPeer) : IO DrainResult := do
  let mut done := ← peer.eof.get
  while !done do
    let read ← peerRead peer 65536
    if read.eof then done := true
  let data ← peer.plain.get
  peer.plain.set ByteArray.empty
  pure { data := data, eof := true, shutdown := ← peer.shutdown.get,
         alert := ← peer.alert.get }

/-! ## HTTP/1.1 and WebSocket peer helpers -/

def wsKey : String := "dGhlIHNhbXBsZSBub25jZQ=="

def clientMaskKey : ByteArray := ByteArray.mk #[0x37, 0xfa, 0x21, 0x3d]

def wsRequestBytes (target : String) : ByteArray :=
  s!"GET {target} HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {wsKey}\r\nSec-WebSocket-Version: 13\r\n\r\n".toUTF8

def hasHeadEnd (bytes : ByteArray) : Option Nat := Id.run do
  let mut index := 0
  while index + 4 <= bytes.size do
    if bytes.get! index == 13 && bytes.get! (index + 1) == 10
        && bytes.get! (index + 2) == 13 && bytes.get! (index + 3) == 10 then
      return some (index + 4)
    index := index + 1
  return none

partial def peerReadHttpHead (peer : TlsPeer) : IO Http.Wire.ResponseHead := do
  let buffer ← peer.plain.get
  match hasHeadEnd buffer with
  | none =>
      if ← peer.eof.get then
        throw (IO.userError "the peer stream ended before a response head")
      else do
        let _ ← peerRead peer 65536
        peerReadHttpHead peer
  | some _ =>
      match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) buffer with
      | .error error =>
          throw (IO.userError s!"the response head does not parse: {reprStr error}")
      | .ok (head, rest) =>
          peer.plain.set rest
          pure head

def peerCheckWS101 (head : Http.Wire.ResponseHead) : Except String Unit := do
  if head.version != Version.http11 then
    throw s!"expected HTTP/1.1 101 head, got version {reprStr head.version}"
  if head.status.code != 101 then
    throw s!"expected status 101, got {head.status.code}"
  let upgrades := Http.Wire.headerValues head.headers "upgrade"
  let connections := Http.Wire.headerValues head.headers "connection"
  let accepts := Http.Wire.headerValues head.headers "sec-websocket-accept"
  let expectedAccept := Http.WebSocket.Handshake.acceptKey wsKey
  if upgrades != #["websocket"] then
    throw s!"expected Upgrade: websocket, got {repr upgrades}"
  if connections != #["Upgrade"] then
    throw s!"expected Connection: Upgrade, got {repr connections}"
  if accepts != #[expectedAccept] then
    throw s!"expected Sec-WebSocket-Accept {reprStr expectedAccept}, got {repr accepts}"

def peerWsHandshake (peer : TlsPeer) (target : String) : IO Http.Wire.ResponseHead := do
  peerSendBytes peer (wsRequestBytes target)
  let head ← peerReadHttpHead peer
  match peerCheckWS101 head with
  | .ok () => pure head
  | .error detail => throw (IO.userError detail)

def peerSendMaskedFrame (peer : TlsPeer) (frame : Http.WebSocket.Frame) : IO Unit := do
  match Http.WebSocket.encode clientMaskKey frame with
  | .error error => throw (IO.userError s!"client frame refused: {reprStr error}")
  | .ok bytes => peerSendBytes peer bytes

def peerSendWsText (peer : TlsPeer) (text : String) : IO Unit :=
  peerSendMaskedFrame peer { fin := true, opcode := .text, payload := text.toUTF8 }

def peerSendWsBinary (peer : TlsPeer) (payload : ByteArray) : IO Unit :=
  peerSendMaskedFrame peer { fin := true, opcode := .binary, payload := payload }

def peerSendWsClose (peer : TlsPeer) (code : Nat) (reason : String) : IO Unit := do
  match Http.WebSocket.closeFrame (some code) reason with
  | .error error => throw (IO.userError s!"close frame refused: {reprStr error}")
  | .ok frame => peerSendMaskedFrame peer frame

partial def peerNextWsFrame (peer : TlsPeer) : IO Http.WebSocket.Frame := do
  let buffer ← peer.plain.get
  match Http.WebSocket.decode buffer with
  | .error error =>
      throw (IO.userError s!"server frame refused: {reprStr error}")
  | .ok (.complete frame rest) =>
      peer.plain.set rest
      pure frame
  | .ok .incomplete =>
      if ← peer.eof.get then
        throw (IO.userError
          s!"the server stream ended with an incomplete frame ({buffer.size} octets)")
      else do
        let _ ← peerRead peer 65536
        peerNextWsFrame peer

def describeWsFrame (frame : Http.WebSocket.Frame) : String :=
  s!"frame(fin={frame.fin}, opcode={reprStr frame.opcode}, payload={describeBytes frame.payload})"

def expectWsEchoFrame (label : String) (frame : Http.WebSocket.Frame)
    (expected : Http.WebSocket.Frame) : Except String Unit := do
  if frame != expected then
    throw s!"{label}: expected frame {describeWsFrame expected}, got {describeWsFrame frame}"

def expectWsTextFrame (label : String) (frame : Http.WebSocket.Frame)
    (payload : String) : Except String Unit := do
  if !frame.fin || frame.opcode != .text || frame.payload != payload.toUTF8 then
    throw s!"{label}: expected text frame {reprStr payload}, got {describeWsFrame frame}"

def expectWsBinaryFrame (label : String) (frame : Http.WebSocket.Frame)
    (payload : ByteArray) : Except String Unit := do
  if !frame.fin || frame.opcode != .binary || frame.payload != payload then
    throw s!"{label}: expected binary frame {describeBytes payload}, got {describeWsFrame frame}"

def expectWsCloseFrame (label : String) (frame : Http.WebSocket.Frame)
    (code : Nat) (reason : String) : Except String Unit := do
  match Http.WebSocket.closeInfo frame with
  | .error error => throw s!"{label}: close frame refused: {reprStr error}"
  | .ok info =>
      let expected : Http.WebSocket.CloseInfo := { code := some code, reason := reason }
      if info != expected then
        throw s!"{label}: expected close {repr expected}, got {repr info}"

def expectPlainEmpty (label : String) (peer : TlsPeer) : IO (Except String Unit) := do
  let buffer ← peer.plain.get
  if buffer.isEmpty then pure (.ok ())
  else pure (.error s!"{label}: expected no trailing plaintext, got {describeBytes buffer}")

def expectCleanDrain (label : String) (drain : DrainResult) : Except String Unit := do
  if !drain.data.isEmpty then
    throw s!"{label}: expected no plaintext after close, got {describeBytes drain.data}"
  if !drain.shutdown then
    throw s!"{label}: expected received close_notify (shutdown=1), got shutdown=0"

structure WsCleanResult where
  head : Http.Wire.ResponseHead
  echo : Http.WebSocket.Frame
  close : Http.WebSocket.Frame
  drain : DrainResult

def wsTextEchoClean (peer : TlsPeer) (target : String) (payload : String)
    (closeReason : String := "bye") : IO WsCleanResult := do
  let head ← peerWsHandshake peer target
  peerSendWsText peer payload
  let echo ← peerNextWsFrame peer
  peerSendWsClose peer 1000 closeReason
  peerShutdown peer
  let close ← peerNextWsFrame peer
  let drain ← peerDrainToEof peer
  pure { head := head, echo := echo, close := close, drain := drain }

structure WsEchoResult where
  head : Http.Wire.ResponseHead
  echo : Http.WebSocket.Frame
  close : Http.WebSocket.Frame
  drain : DrainResult

def wsCheckTextExchange (label : String) (observed : WsCleanResult) (payload : String)
    (closeReason : String) : Except String Unit := do
  match peerCheckWS101 observed.head with
  | .error detail => throw s!"{label}: {detail}"
  | .ok () => pure ()
  match expectWsTextFrame label observed.echo payload with
  | .error detail => throw detail
  | .ok () => pure ()
  match expectWsCloseFrame label observed.close 1000 closeReason with
  | .error detail => throw detail
  | .ok () => pure ()
  match expectCleanDrain label observed.drain with
  | .error detail => throw detail
  | .ok () => pure ()

/-! ## Raw H1 response parsing -/

structure ParsedResponse where
  version : Version
  statusCode : Nat
  headers : Array Header
  body : ByteArray

def parseWireResponse (wire : ByteArray) : Except String ParsedResponse := do
  let start := Http.Wire.DecoderState.initialFor .get
  match Http.Wire.Decoder.step {} start wire with
  | .error error => throw s!"the response does not parse: {repr error}"
  | .needMore _ => throw s!"the response is incomplete ({wire.size} bytes arrived)"
  | .terminal _ => throw s!"the response ended before a status line ({wire.size} bytes arrived)"
  | .data body next =>
    match next.head? with
    | none => throw "the response did not deliver a parsed head"
    | some head =>
      match Http.Wire.Decoder.endOfInput next with
      | .terminal _ =>
          pure { version := head.version, statusCode := head.status.code,
                 headers := head.headers, body := body }
      | .error error => throw s!"the response body does not complete: {repr error}"
      | _ => throw "the response body did not reach its terminal state"

def expectResponseBody (label : String) (parsed : ParsedResponse)
    (expectedBody : ByteArray) : Except String Unit := do
  if parsed.statusCode != 200 then
    throw s!"{label}: expected status 200, got {parsed.statusCode}"
  if parsed.body != expectedBody then
    throw s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes parsed.body}"

def h1CloseExchange (peer : TlsPeer) (target : String) (body : ByteArray)
    (label : String) : IO (Except String Unit) := do
  peerSendBytes peer
    s!"GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".toUTF8
  let drain ← peerDrainToEof peer
  let mut result : Except String Unit := .ok ()
  if !drain.shutdown then
    result := merge result (.error s!"{label}: expected received close_notify (shutdown=1)")
  match parseWireResponse drain.data with
  | .error detail => result := merge result (.error s!"{label}: {detail}")
  | .ok parsed =>
      result := merge result (expectResponseBody label parsed body)
  pure result

/-! ## HTTP/2 peer helpers -/

def requestSpec (streamId : UInt32) (method : String) (path : String)
    (regular : Array (String × String) := #[]) : RequestSpec :=
  { streamId := streamId, method := method, scheme := "http", authority := "h2.test",
    path := path, regular := regular }

def peerSendH2Frames (peer : TlsPeer) (frames : Array H2Peer.Frame) : IO Unit := do
  match encodeFrames frames with
  | .error message => throw (IO.userError message)
  | .ok bytes => peerSendBytes peer bytes

partial def peerNextH2Frame? (peer : TlsPeer) : IO (Option H2Peer.Frame) := do
  let buffer ← peer.plain.get
  match decodeOneFrame buffer with
  | .error message => throw (IO.userError message)
  | .ok (some (frame, rest)) =>
      peer.plain.set rest
      peer.frames.modify fun frames => frames.push frame
      pure (some frame)
  | .ok none =>
      if ← peer.eof.get then
        if buffer.isEmpty then pure none
        else throw (IO.userError
          s!"the server stream ended with an incomplete frame ({buffer.size} octets)")
      else do
        let _ ← peerRead peer 65536
        peerNextH2Frame? peer

def peerNextH2Frame (peer : TlsPeer) : IO H2Peer.Frame := do
  match ← peerNextH2Frame? peer with
  | some frame => pure frame
  | none => throw (IO.userError "the server closed before the expected frame")

def peerOpenH2 (peer : TlsPeer) : IO (H2Peer.Frame × H2Peer.Frame) := do
  match clientHandshakeBytes Http.H2.clientSettings with
  | .error message => throw (IO.userError message)
  | .ok bytes => peerSendBytes peer bytes
  let first ← peerNextH2Frame peer
  let second ← peerNextH2Frame peer
  peerSendH2Frames peer #[Http.H2.Codec.Settings.ackFrame]
  pure (first, second)

def peerSendH2Request (peer : TlsPeer) (path : String) (streamId : UInt32 := 1) : IO Unit :=
  peerSendH2Frames peer #[(requestSpec streamId "GET" path).frame true]

partial def peerReadH2ResponseLoop (peer : TlsPeer) (streamId : UInt32)
    (state : ResponseBuild) : IO H2Peer.WireResponse := do
  if state.complete then
    pure { status := state.status, fields := state.fields, body := state.body,
           trailers := state.trailers }
  else
    let frame ← peerNextH2Frame peer
    if frame.streamId == streamId then
      match feedFrameToResponse state frame with
      | .error message => throw (IO.userError message)
      | .ok state' => peerReadH2ResponseLoop peer streamId state'
    else
      peerReadH2ResponseLoop peer streamId state

def peerReadH2Response (peer : TlsPeer) (streamId : UInt32 := 1) :
    IO H2Peer.WireResponse :=
  peerReadH2ResponseLoop peer streamId ({} : ResponseBuild)

def parseAllH2Frames (label : String) (bytes : ByteArray) :
    Except String (Array H2Peer.Frame) := do
  let mut rest := bytes
  let mut frames : Array H2Peer.Frame := #[]
  while !rest.isEmpty do
    match decodeOneFrame rest with
    | .error message => throw s!"{label}: {message}"
    | .ok none => throw s!"{label}: trailing incomplete frame bytes ({rest.size} octets)"
    | .ok (some (frame, next)) =>
        frames := frames.push frame
        rest := next
  pure frames

def peerH2CleanClose (peer : TlsPeer) (label : String) :
    IO (DrainResult × Except String Unit) := do
  peerShutdown peer
  let drain ← peerDrainToEof peer
  if !drain.shutdown then
    pure (drain, .error s!"{label}: expected received close_notify (shutdown=1)")
  else
    match parseAllH2Frames label drain.data with
    | .error detail => pure (drain, .error detail)
    | .ok _ => pure (drain, .ok ())

def checkInlineSettingsFrame (label : String) (options : H2InlineOptions)
    (frame : H2Peer.Frame) : Except String Unit := do
  if frame.frameType != .settings || frame.streamId != 0
      || Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.ack then
    throw s!"{label}: expected the server's initial SETTINGS frame, got {describeFrame frame}"
  match Http.H2.Codec.Settings.decode frame with
  | .error error =>
      throw s!"{label}: the server's SETTINGS frame was refused: {reprStr error}"
  | .ok settings =>
      let expected := Http.H2.Server.advertisedSettings options.serverSettings
      if settings == expected then pure ()
      else throw s!"{label}: expected settings {reprStr expected}, got {reprStr settings}"

def checkSettingsAckFrame (label : String) (frame : H2Peer.Frame) : Except String Unit := do
  if frame == Http.H2.Codec.Settings.ackFrame then pure ()
  else throw s!"{label}: expected SETTINGS acknowledgement, got {describeFrame frame}"

def checkH2ResponseBody (label : String) (response : H2Peer.WireResponse)
    (body : ByteArray) : Except String Unit := do
  if response.status != some 200 then
    throw s!"{label}: expected status 200, got {reprStr response.status}"
  if response.body != body then
    throw s!"{label}: expected body {describeBytes body}, got {describeBytes response.body}"

/-! ## Raw TCP client helpers -/

def rawIdleTimeout : Std.Time.Millisecond.Offset := Std.Time.Millisecond.Offset.ofNat 5000

partial def rawReadToClose (client : LeanIn.Net.Tcp.Client) (acc : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  match ← LeanIn.Net.Tcp.recv client 65536 (idleTimeout := some rawIdleTimeout) with
  | none => pure acc
  | some bytes => rawReadToClose client (acc ++ bytes)

def rawTcpRequestAction (port : Nat) (request : ByteArray) :
    LeanIn.Task.EAsync IO.Error ByteArray := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client request
  let bytes ← rawReadToClose client ByteArray.empty
  LeanIn.Net.Tcp.close client
  pure bytes

partial def rawReadHead (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Http.Wire.ResponseHead × ByteArray) := do
  match hasHeadEnd buffer with
  | some _ =>
      match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) buffer with
      | .error error =>
          throw (IO.userError s!"the response head does not parse: {reprStr error}")
      | .ok pair => pure pair
  | none =>
      match ← LeanIn.Net.Tcp.recv client 65536 (idleTimeout := some rawIdleTimeout) with
      | none => throw (IO.userError "the connection ended before a response head")
      | some bytes => rawReadHead client (buffer ++ bytes)

partial def rawReadFrame (client : LeanIn.Net.Tcp.Client) (buffer : ByteArray) :
    LeanIn.Task.EAsync IO.Error (Http.WebSocket.Frame × ByteArray) := do
  match Http.WebSocket.decode buffer with
  | .error error => throw (IO.userError s!"the server frame does not decode: {reprStr error}")
  | .ok (.complete frame rest) => pure (frame, rest)
  | .ok .incomplete =>
      match ← LeanIn.Net.Tcp.recv client 65536 (idleTimeout := some rawIdleTimeout) with
      | none => throw (IO.userError "the connection ended before a frame")
      | some bytes => rawReadFrame client (buffer ++ bytes)

structure RawWsObs where
  head : Http.Wire.ResponseHead
  echo : Http.WebSocket.Frame
  close : Http.WebSocket.Frame

def rawUpgradeControlAction (port : Nat) : LeanIn.Task.EAsync IO.Error RawWsObs := do
  let client ← liftNet (LeanIn.Net.Tcp.connectAddr (LeanIn.Runtime.loopback port.toUInt16))
  LeanIn.Net.Tcp.send client (wsRequestBytes "/ws")
  let (head, rest) ← rawReadHead client ByteArray.empty
  match Http.WebSocket.encode clientMaskKey
      { fin := true, opcode := .text, payload := "raw-control-echo".toUTF8 } with
  | .error error => throw (IO.userError s!"client text frame refused: {reprStr error}")
  | .ok bytes => LeanIn.Net.Tcp.send client bytes
  let (echo, rest1) ← rawReadFrame client rest
  match Http.WebSocket.closeFrame (some 1000) "bye" with
  | .error error => throw (IO.userError s!"client close frame refused: {reprStr error}")
  | .ok frame =>
      match Http.WebSocket.encode clientMaskKey frame with
      | .error error => throw (IO.userError s!"client close frame encode refused: {reprStr error}")
      | .ok bytes => LeanIn.Net.Tcp.send client bytes
  let (close, _rest2) ← rawReadFrame client rest1
  LeanIn.Net.Tcp.close client
  pure { head := head, echo := echo, close := close }

def rawH2ControlAction (port : Nat) :
    LeanIn.Task.EAsync IO.Error (H2Peer.Frame × H2Peer.Frame × H2Peer.WireResponse) := do
  let peer ← PeerClient.connect port
  peer.sendHandshake Http.H2.clientSettings
  let first ← peer.nextFrame
  let second ← peer.nextFrame
  peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
  peer.sendFrames #[(requestSpec 1 "GET" "/u2/alpha").frame true]
  let response ← readResponse peer 1
  peer.close
  pure (first, second, response)

/-! ## Raw wire log parsing -/

structure RawLogData where
  cAll : ByteArray
  sAll : ByteArray
  cPre : ByteArray
  sPre : ByteArray
  cPost : ByteArray
  sPost : ByteArray
  markers : Array String

def parseRawLog (path : String) : IO RawLogData := do
  let text ← IO.FS.readFile (path : System.FilePath)
  let mut data : RawLogData :=
    { cAll := ByteArray.empty, sAll := ByteArray.empty, cPre := ByteArray.empty,
      sPre := ByteArray.empty, cPost := ByteArray.empty, sPost := ByteArray.empty,
      markers := #[] }
  let mut seenMarker := false
  for rawLine in text.splitOn "\n" do
    let line := rawLine.trimAscii.toString
    if line.isEmpty then pure ()
    else if line.startsWith "M " then
      seenMarker := true
      data := { data with markers := data.markers.push ((line.drop 2).toString) }
    else if line.startsWith "C " || line.startsWith "S " then
      let isClient := line.startsWith "C "
      let hex := (line.drop 2).toString
      let bytes ← match decodeHex hex with
        | .ok bytes => pure bytes
        | .error detail =>
            throw (IO.userError s!"raw log line has invalid hex: {detail}")
      if isClient then
        data := { data with
          cAll := data.cAll ++ bytes
          cPre := if seenMarker then data.cPre else data.cPre ++ bytes
          cPost := if seenMarker then data.cPost ++ bytes else data.cPost }
      else
        data := { data with
          sAll := data.sAll ++ bytes
          sPre := if seenMarker then data.sPre else data.sPre ++ bytes
          sPost := if seenMarker then data.sPost ++ bytes else data.sPost }
  pure data

partial def parseTlsAnnouncementRecordsGo (label : String) (bytes : ByteArray)
    (offset count : Nat) : Except String Nat := do
  if offset == bytes.size then pure count
  else if offset + 5 > bytes.size then
    throw s!"{label}: truncated TLS record header at byte {offset}"
  else do
    let contentType := bytes.get! offset
    let versionMajor := bytes.get! (offset + 1)
    let versionMinor := bytes.get! (offset + 2)
    let length := (bytes.get! (offset + 3)).toNat * 256 + (bytes.get! (offset + 4)).toNat
    if contentType != 0x17 then
      throw s!"{label}: expected TLS application_data record (0x17), got {contentType}"
    if versionMajor != 0x03 || versionMinor != 0x03 then
      throw s!"{label}: expected legacy version 0x0303, got {versionMajor}.{versionMinor}"
    let endPos := offset + 5 + length
    if endPos > bytes.size then
      throw s!"{label}: TLS record length exceeds remaining bytes at byte {offset}"
    parseTlsAnnouncementRecordsGo label bytes endPos (count + 1)

def parseTlsAnnouncementRecords (label : String) (bytes : ByteArray) :
    Except String Nat :=
  parseTlsAnnouncementRecordsGo label bytes 0 0

def expectTlsRecords (label : String) (bytes : ByteArray) : Except String Unit := do
  if bytes.isEmpty then throw s!"{label}: expected at least one TLS record, got none"
  let count ← parseTlsAnnouncementRecords label bytes
  if count == 0 then throw s!"{label}: expected at least one TLS record, got none"

/-! ## Fixtures -/

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateFixtures (dir : String) : IO Unit := do
  let serverCaCert := dir ++ "/server-ca.crt"
  let serverCaKey := dir ++ "/server-ca.key"
  let serverCert := dir ++ "/server.crt"
  let serverKey := dir ++ "/server.key"
  let serverExt := dir ++ "/server.ext"
  runOpenSsl "server CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverCaKey, "-out", serverCaCert, "-days", "2",
    "-subj", "/CN=server-tls-s4 contract server CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile serverExt
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n"
      ++ "subjectAltName=DNS:localhost\n")
  runOpenSsl "server key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", dir ++ "/server.csr", "-subj", "/CN=localhost"]
  runOpenSsl "server certificate signing" #[
    "x509", "-req", "-in", dir ++ "/server.csr", "-CA", serverCaCert, "-CAkey", serverCaKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256", "-extfile", serverExt]

/-! ## Scenario helpers -/

def expectRouteOk (result : Except String Unit) : Except String Unit := result

def expectRouteRefusedSetup (label : String) (result : Except String Unit) :
    Except String Unit :=
  match result with
  | .error detail =>
      if detail.contains "TLS error" then .ok () else .error detail
  | .ok () => .error s!"{label}: expected a pre-bind refusal"

def checkRefusedError (label : String) (error : Tls.Server.Error) : Except String Unit := do
  if error == Tls.Server.Error.refused Tls.Error.setup none then pure ()
  else throw s!"{label}: expected .refused .setup none, got {repr error}"

def wsEventsOf (conn : WsConn) : IO (Array WebSocketEvent) := conn.events.get

def wsOutcomeOf (conn : WsConn) : IO (Option WebSocketOutcome) := conn.outcome.get

def wsTextPayloads (events : Array WebSocketEvent) : Array String :=
  events.filterMap fun event =>
    match event with
    | .text value => some value
    | _ => none

def wsHasText (events : Array WebSocketEvent) (value : String) : Bool :=
  events.any fun event =>
    match event with
    | .text text => text == value
    | _ => false

def wsHasClose (events : Array WebSocketEvent) : Bool :=
  events.any fun event =>
    match event with
    | .close _ => true
    | _ => false

def wsHasCloseInfo (events : Array WebSocketEvent) (code : Nat) (reason : String) : Bool :=
  events.any fun event =>
    match event with
    | .close info => info == { code := some code, reason := reason }
    | _ => false

def expectTransportFailure (label : String) (outcome? : Option WebSocketOutcome)
    (mustContain : Array String) : Except String Unit := do
  match outcome? with
  | some (.transportFailure message) =>
      for required in mustContain do
        if !message.contains required then
          throw s!"{label}: transportFailure message {reprStr message} does not contain {reprStr required}"
  | some other =>
      throw s!"{label}: expected transportFailure, got {repr other}"
  | none =>
      throw s!"{label}: expected transportFailure, got no outcome"

def handshakeRefusalPeerCheck (peer : TlsPeer) (label : String) (alert : String) :
    IO (Except String Unit) := do
  let mut result ← peerCheckReport peer #[("handshake_ok", "0"), ("alert_in", alert)]
  let code ← peer.child.wait
  if code != 0 then
    result := merge result (.error s!"{label}: peer exited {code}")
  pure result

def spawnPeerTriple (peerPath : String) (port : Nat) (dir : String)
    (alpnA alpnB : Array String) : IO (TlsPeer × TlsPeer) := do
  let peerA ← spawnTlsPeer peerPath port dir alpnA
  let peerB ← spawnTlsPeer peerPath port dir alpnB
  pure (peerA, peerB)

/-! ## Scenario implementations -/

def rowWssHandshakeTextBinaryEchoCleanClose (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-handshake-text-binary-echo-clean-close"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 1 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--alpn", "spdy/3,http/1.1"]
          peerCompleteHandshake peer
          let mut result ← peerCheckReport peer #[
            ("handshake_ok", "1"), ("server_verify_ok", "1"), ("selected_alpn", "http/1.1")]
          let head ← peerWsHandshake peer "/ws"
          match peerCheckWS101 head with
          | .error detail => result := merge result (.error detail)
          | .ok () => pure ()
          peerSendWsText peer "wss-text-echo-01"
          let textFrame ← peerNextWsFrame peer
          result := merge result (expectWsTextFrame "wss echo text" textFrame "wss-text-echo-01")
          peerSendWsBinary peer (ByteArray.mk #[0x00, 0x01, 0x02, 0xfe, 0xff])
          let binaryFrame ← peerNextWsFrame peer
          result := merge result (expectWsBinaryFrame "wss echo binary" binaryFrame
            (ByteArray.mk #[0x00, 0x01, 0x02, 0xfe, 0xff]))
          peerSendWsClose peer 1000 "bye"
          peerShutdown peer
          let closeFrame ← peerNextWsFrame peer
          result := merge result (expectWsCloseFrame "wss echo close" closeFrame 1000 "bye")
          let plainEmpty ← expectPlainEmpty "wss clean close" peer
          result := merge result plainEmpty
          let drain ← peerDrainToEof peer
          result := merge result (expectCleanDrain "wss clean close" drain)
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let events ← wsEventsOf conn
        let outcome? ← wsOutcomeOf conn
        let expectedEvents : Array WebSocketEvent := #[
          .text "wss-text-echo-01",
          .binary (ByteArray.mk #[0x00, 0x01, 0x02, 0xfe, 0xff]),
          .close { code := some 1000, reason := "bye" }]
        if events != expectedEvents then
          result := merge result (.error s!"handler events: expected {repr expectedEvents}, got {repr events}")
        if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
          result := merge result (.error s!"outcome: expected peerClosed 1000 bye, got {repr outcome?}")
        if conn.context != "wss-ctx" || conn.target != "/ws" then
          result := merge result (.error s!"handler context/target: got {conn.context}/{conn.target}")
      pure result

def rowWssContinuationFrameEcho (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "wss-continuation-frame-echo"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 1 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peer
          let _ ← peerWsHandshake peer "/ws"
          peerSendMaskedFrame peer
            { fin := false, opcode := .text, payload := "frag-".toUTF8 }
          peerSendMaskedFrame peer
            { fin := true, opcode := .continuation, payload := "ment".toUTF8 }
          let echo ← peerNextWsFrame peer
          let mut result := expectWsTextFrame "wss continuation echo" echo "frag-ment"
          peerSendWsClose peer 1000 "done"
          peerShutdown peer
          let close ← peerNextWsFrame peer
          result := merge result (expectWsCloseFrame "wss continuation close" close 1000 "done")
          result := merge result (← expectPlainEmpty "wss continuation" peer)
          let drain ← peerDrainToEof peer
          result := merge result (expectCleanDrain "wss continuation close" drain)
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let events ← wsEventsOf conn
        let outcome? ← wsOutcomeOf conn
        let expectedEvents : Array WebSocketEvent := #[
          .text "frag-ment", .close { code := some 1000, reason := "done" }]
        if events != expectedEvents then
          result := merge result (.error s!"handler events: expected {repr expectedEvents}, got {repr events}")
        if outcome? != some (.peerClosed { code := some 1000, reason := "done" }) then
          result := merge result (.error s!"outcome: expected peerClosed 1000 done, got {repr outcome?}")
      pure result

def rowWssServerInitiatedCloseWriteShutdown (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-server-initiated-close-write-shutdown"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 1 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peer
          let _ ← peerWsHandshake peer "/ws-server-close"
          let textFrame ← peerNextWsFrame peer
          let mut result := expectWsTextFrame "server-close text" textFrame "server-close-hello"
          let closeFrame ← peerNextWsFrame peer
          result := merge result (expectWsCloseFrame "server-close close" closeFrame 1000 "bye")
          peerSendWsClose peer 1000 "bye"
          peerShutdown peer
          result := merge result (← expectPlainEmpty "server-close" peer)
          let drain ← peerDrainToEof peer
          result := merge result (expectCleanDrain "server-close drain" drain)
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let outcome? ← wsOutcomeOf conn
        if outcome? != some (.closed (some { code := some 1000, reason := "bye" })) then
          result := merge result
            (.error s!"outcome: expected closed 1000 bye, got {repr outcome?}")
      pure result

def rowWssTruncationTypedFailureSessionCleanup (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-truncation-typed-failure-session-cleanup"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 2 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerA
          let _ ← peerWsHandshake peerA "/ws"
          peerSendWsText peerA "wss-text-echo-01"
          let echoA ← peerNextWsFrame peerA
          let mut result := expectWsTextFrame "truncation peer A echo" echoA "wss-text-echo-01"
          let codeA ← peerAbort peerA
          if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerB
          let observedB ← wsTextEchoClean peerB "/ws" "wss-text-echo-01" "bye"
          result := merge result
            (wsCheckTextExchange "truncation peer B" observedB "wss-text-echo-01" "bye")
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let freedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let freedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailuresWhere tlsFailures 1 isTruncatedRead)
      result := merge result (← expectRefusals refusals #[])
      let mut transportConn? : Option WsConn := none
      let mut peerClosedConn? : Option WsConn := none
      for conn in conns do
        match ← wsOutcomeOf conn with
        | some (.transportFailure _) => transportConn? := some conn
        | some (.peerClosed _) => peerClosedConn? := some conn
        | _ => pure ()
      match transportConn?, peerClosedConn? with
      | some connA, some connB =>
          let eventsA ← wsEventsOf connA
          let outcomeA ← wsOutcomeOf connA
          result := merge result
            (expectTransportFailure "truncation peer A outcome" outcomeA
              #["server TLS read failed", "truncated"])
          if eventsA != #[.text "wss-text-echo-01"] then
            result := merge result
              (.error s!"peer A events: expected one echoed text, got {repr eventsA}")
          let eventsB ← wsEventsOf connB
          let outcomeB ← wsOutcomeOf connB
          if !(wsHasText eventsB "wss-text-echo-01" && wsHasCloseInfo eventsB 1000 "bye") then
            result := merge result (.error s!"peer B events missing echo/close: {repr eventsB}")
          if outcomeB != some (.peerClosed { code := some 1000, reason := "bye" }) then
            result := merge result (.error s!"peer B outcome: got {repr outcomeB}")
      | _, _ =>
          result := merge result
            (.error s!"expected one transport and one peerClosed WebSocket connection, got {conns.size} records")
      result := merge result
        (if freedBefore then .error "context was released before explicit free" else .ok ())
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if freedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      pure result

def rowWssRawPlaintextInjectionNotWsData (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-raw-plaintext-injection-not-ws-data"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let payload := "raw-inject-not-ws-data"
      let injectedFrame : Http.WebSocket.Frame :=
        { fin := true, opcode := .text, payload := payload.toUTF8 }
      match Http.WebSocket.encode clientMaskKey injectedFrame with
      | .error error => pure (.error s!"could not encode injected frame: {reprStr error}")
      | .ok rawFrame => do
        let run ← runUpgradeTlsRoute ctx 1 2 "wss-ctx" handler (recordRefusal refusals)
          (recordTlsFailure tlsFailures) fun port => runClient do
            let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
            peerCompleteHandshake peerA
            let _ ← peerWsHandshake peerA "/ws"
            peerInject peerA rawFrame
            let mut result : Except String Unit := .ok ()
            let mut serverPlain := ByteArray.empty
            let mut terminated := false
            let mut guard := 0
            while !terminated && guard < 32 do
              guard := guard + 1
              let read ← peerRead peerA 65536
              serverPlain := serverPlain ++ read.data
              if read.eof || read.alert != 0 then
                terminated := true
            if !terminated then
              result := merge result (.error "peer A did not observe connection termination")
            -- No server plaintext received by A may carry a WebSocket frame with the injected payload.
            let mut remaining := serverPlain
            let mut sawInjected := false
            let mut parsing := true
            while parsing && !remaining.isEmpty do
              match Http.WebSocket.decode remaining with
              | .error _ => parsing := false
              | .ok .incomplete => parsing := false
              | .ok (.complete frame rest) =>
                  if frame.payload == payload.toUTF8 then sawInjected := true
                  remaining := rest
            if sawInjected || containsText serverPlain payload then
              result := merge result
                (.error "server plaintext carried the injected payload")
            let codeA ← peerClose peerA
            if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
            let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
            peerCompleteHandshake peerB
            let observedB ← wsTextEchoClean peerB "/ws" "wss-text-echo-01" "bye"
            result := merge result
              (wsCheckTextExchange "injection peer B" observedB "wss-text-echo-01" "bye")
            let codeB ← peerClose peerB
            if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
            pure result
        let conns ← wsConnsSnapshot wsConns
        let mut result := run.route
        match run.client with
        | .error detail => result := merge result (.error detail)
        | .ok inner => result := merge result inner
        result := merge result (← expectTlsFailuresWhere tlsFailures 1 isRecordRead)
        result := merge result (← expectRefusals refusals #[])
        if conns.size != 2 then
          result := merge result (.error s!"expected two WebSocket connections, got {conns.size}")
        else do
          let mut aRecord? : Option WsConn := none
          let mut bRecord? : Option WsConn := none
          for conn in conns do
            match ← wsOutcomeOf conn with
            | some (.transportFailure _) => aRecord? := some conn
            | some (.peerClosed _) => bRecord? := some conn
            | _ => pure ()
          match aRecord?, bRecord? with
          | some connA, some connB =>
              let eventsA ← wsEventsOf connA
              let outcomeA ← wsOutcomeOf connA
              if !eventsA.isEmpty then
                result := merge result (.error s!"injection peer A handler events not empty: {repr eventsA}")
              result := merge result
                (expectTransportFailure "injection peer A outcome" outcomeA
                  #["server TLS read failed"])
              let eventsB ← wsEventsOf connB
              let outcomeB ← wsOutcomeOf connB
              if !(wsHasText eventsB "wss-text-echo-01" && wsHasClose eventsB) then
                result := merge result (.error s!"injection peer B events missing echo/close: {repr eventsB}")
              if outcomeB != some (.peerClosed { code := some 1000, reason := "bye" }) then
                result := merge result (.error s!"injection peer B outcome: got {repr outcomeB}")
          | _, _ =>
              result := merge result
                (.error s!"expected one transport and one peerClosed WebSocket connection, got {conns.size}")
        pure result

def rowWssWireCiphertextObservation (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-wire-ciphertext-observation"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let rawLogPath := dir ++ "/raw-wire-ciphertext.log"
      let payload := "wss-wire-ciphertext-marker-77"
      let run ← runUpgradeTlsRoute ctx 1 1 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
            (rawLog? := some rawLogPath)
          peerCompleteHandshake peer
          let _ ← peerWsHandshake peer "/ws"
          peerMark peer "after101"
          peerSendWsText peer payload
          let echo ← peerNextWsFrame peer
          let mut result := expectWsTextFrame "wire ciphertext echo" echo payload
          peerSendWsClose peer 1000 "done"
          peerShutdown peer
          let close ← peerNextWsFrame peer
          result := merge result (expectWsCloseFrame "wire ciphertext close" close 1000 "done")
          result := merge result (← expectPlainEmpty "wire ciphertext" peer)
          let drain ← peerDrainToEof peer
          result := merge result (expectCleanDrain "wire ciphertext close" drain)
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let events ← wsEventsOf conn
        let outcome? ← wsOutcomeOf conn
        if !(wsHasText events payload && wsHasCloseInfo events 1000 "done") then
          result := merge result (.error s!"handler events missing echo/close: {repr events}")
        if outcome? != some (.peerClosed { code := some 1000, reason := "done" }) then
          result := merge result (.error s!"outcome: expected peerClosed 1000 done, got {repr outcome?}")
      match ← (try (do let data ← parseRawLog rawLogPath; pure (.ok data : Except String RawLogData))
                     catch error => pure (.error s!"raw log read failed: {error}")) with
      | .error detail => result := merge result (.error detail)
      | .ok logData => do
          if !(logData.markers.contains "after101") then
            result := merge result (.error s!"raw log missing marker after101: {repr logData.markers}")
          if logData.cPre.isEmpty || logData.sPre.isEmpty then
            result := merge result (.error "raw log has no pre-marker C/S bytes")
          if logData.cPost.isEmpty || logData.sPost.isEmpty then
            result := merge result (.error "raw log has no post-marker C/S bytes")
          result := merge result (expectTlsRecords "raw log post-marker C" logData.cPost)
          result := merge result (expectTlsRecords "raw log post-marker S" logData.sPost)
          let forbidden : Array String := #["GET /ws", "HTTP/1.1 101", payload]
          for text in forbidden do
            let bytes := text.toUTF8
            if containsBytes logData.cAll bytes || containsBytes logData.sAll bytes then
              result := merge result
                (.error s!"raw TCP log contains plaintext bytes {reprStr text}")
      pure result

def rowWssRefusedHandoverOnRefusalNoRawLeak (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-refused-handover-onrefusal-no-raw-leak"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let rawLogPath := dir ++ "/raw-refused.log"
      let run ← runUpgradeTlsRoute ctx 1 2 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
            (rawLog? := some rawLogPath)
          peerCompleteHandshake peerA
          peerSendBytes peerA
            "GET /refuse HTTP/1.1\r\nHost: localhost\r\n\r\n".toUTF8
          let drainA ← peerDrainToEof peerA
          let mut result : Except String Unit := .ok ()
          if !drainA.data.isEmpty then
            result := merge result
              (.error s!"refusal peer A received plaintext {describeBytes drainA.data}")
          if !drainA.shutdown then
            result := merge result (.error "refusal peer A expected clean close_notify")
          let codeA ← peerClose peerA
          if codeA != 0 then result := merge result (.error s!"refusal peer A exited {codeA}")
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerB
          let observedB ← wsTextEchoClean peerB "/ws" "wss-text-echo-01" "bye"
          result := merge result
            (wsCheckTextExchange "refusal peer B" observedB "wss-text-echo-01" "bye")
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"refusal peer B exited {codeB}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[.statusNotSwitching { code := 200 }])
      if conns.size != 1 then
        result := merge result
          (.error s!"expected WebSocket handler invoked for peer B only, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let events ← wsEventsOf conn
        let outcome? ← wsOutcomeOf conn
        if !(wsHasText events "wss-text-echo-01" && wsHasCloseInfo events 1000 "bye") then
          result := merge result (.error s!"peer B handler events missing echo/close: {repr events}")
        if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
          result := merge result (.error s!"peer B outcome: got {repr outcome?}")
      match ← (try (do let data ← parseRawLog rawLogPath; pure (.ok data : Except String RawLogData))
                     catch error => pure (.error s!"raw log read failed: {error}")) with
      | .error detail => result := merge result (.error detail)
      | .ok logData => do
          for text in ["HTTP/1.1 200", "HTTP/1.1 101"] do
            let bytes := text.toUTF8
            if containsBytes logData.cAll bytes || containsBytes logData.sAll bytes then
              result := merge result (.error s!"raw log contains plaintext {reprStr text}")
      pure result

def rowWssRawTcpUpgradeNotServed (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-raw-tcp-upgrade-not-served"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 2 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let rawResult ← runEAsync (rawTcpRequestAction port (wsRequestBytes "/ws"))
          let mut result : Except String Unit := .ok ()
          match rawResult with
          | .error error =>
              result := merge result (.error s!"raw TCP client failed: {error}")
          | .ok received => do
              match Http.Wire.parseResponseHead ({} : Http.Wire.Limits) received with
              | .ok _ => result := merge result (.error "raw TCP client received an HTTP response")
              | .error _ => pure ()
              for text in ["HTTP/1.1", "Upgrade: websocket", "101"] do
                if containsText received text then
                  result := merge result (.error s!"raw TCP client received {reprStr text}")
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerB
          let observedB ← wsTextEchoClean peerB "/ws" "wss-text-echo-01" "bye"
          result := merge result
            (wsCheckTextExchange "raw-tcp peer B" observedB "wss-text-echo-01" "bye")
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let invocationsNow ← invocationsSnapshot invocations
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailuresWhere tlsFailures 1 isHandshakeFailure)
      result := merge result (← expectRefusals refusals #[])
      let mut handlerTargets : Array String := #[]
      for invocation in invocationsNow do handlerTargets := handlerTargets.push invocation.target
      if handlerTargets != #["/ws"] then
        result := merge result
          (.error s!"expected handler invoked only for peer B /ws, got {repr handlerTargets}")
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let outcome? ← wsOutcomeOf conn
        if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
          result := merge result (.error s!"peer B outcome: got {repr outcome?}")
      pure result

def rowWssAlpnAbsentAllowNoneServesH1 (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-alpn-absent-allow-none-serves-h1"
      (tlsConfig dir #[] .allowNone) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 1 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--no-alpn"]
          peerCompleteHandshake peer
          let mut result ← peerCheckReport peer #[
            ("handshake_ok", "1"), ("selected_alpn", ""), ("server_verify_ok", "1")]
          let observed ← wsTextEchoClean peer "/ws" "wss-text-echo-01" "bye"
          result := merge result
            (wsCheckTextExchange "wss allow-none" observed "wss-text-echo-01" "bye")
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let outcome? ← wsOutcomeOf conn
        if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
          result := merge result (.error s!"outcome: got {repr outcome?}")
      pure result

def handshakeRefusalUpgradeRow (label : String) (peerPath dir : String)
    (alpnArgs : Array String) (minVersion maxVersion alert : String)
    (expectedFailure : ServerTlsFailure) : IO (Except String Unit) := do
  match ← newContext label (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 1 1 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir alpnArgs minVersion maxVersion
          peerCompleteHandshake peer
          handshakeRefusalPeerCheck peer label alert
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[expectedFailure])
      result := merge result (← expectRefusals refusals #[])
      let invs ← invocationsSnapshot invocations
      let conns ← wsConnsSnapshot wsConns
      if !invs.isEmpty then
        result := merge result (.error s!"expected handler register empty, got {repr invs}")
      if !conns.isEmpty then
        result := merge result (.error s!"expected outcome register empty, got {conns.size} record(s)")
      pure result

def rowWssPrebindIncompatibleAlpnRefused (dir : String) : IO (Except String Unit) := do
  let configs : Array (String × ServerTlsConfig) := #[
    ("wss prebind h2 require", tlsConfig dir #["h2"] .require),
    ("wss prebind http1.1+h2 require", tlsConfig dir #["http/1.1", "h2"] .require),
    ("wss prebind h2 allow-none", tlsConfig dir #["h2"] .allowNone)]
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announceCount ← IO.mkRef (0 : Nat)
  let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
  let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
  let invocations ← Std.Mutex.new (#[] : Array Invocation)
  let wsConns ← Std.Mutex.new (#[] : Array WsConn)
  let handler := upgradeHandler invocations wsConns
  let mut result : Except String Unit := .ok ()
  for (label, cfg) in configs do
    match ← newContext label cfg with
    | .error detail => result := merge result (.error detail)
    | .ok ctx => do
        let outcome ← HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreamingUpgrade executor
          "wss-ctx" 1 (LeanIn.Runtime.loopback 0) ctx (recordTlsFailure tlsFailures) handler
          (recordRefusal refusals) (count? := some 1)
          (announce := fun _ _ => announceCount.modify (· + 1))
        match outcome with
        | .error error => result := merge result (checkRefusedError label error)
        | .ok _ => result := merge result (.error s!"{label}: route returned .ok")
        let releasedBefore ← ServerTlsContext.isReleased ctx
        if releasedBefore then
          result := merge result (.error s!"{label}: context released before free")
        let freeError ← tryFree ctx
        let releasedAfter ← ServerTlsContext.isReleased ctx
        result := merge result
          (match freeError with | none => .ok () | some detail => .error s!"{label}: free threw {detail}")
        if !releasedAfter then
          result := merge result (.error s!"{label}: isReleased false after free")
  match ← ServerTlsContext.new (tlsConfig dir #[] .require) with
  | .ok _ =>
      result := merge result
        (.error "wss prebind empty require: ServerTlsContext.new returned a context")
  | .error error =>
      result := merge result (checkRefusedError "wss prebind empty require" error)
  let announcements ← announceCount.get
  let invs ← invocationsSnapshot invocations
  let tlsEntries ← tlsFailuresSnapshot tlsFailures
  let refusalEntries ← refusalsSnapshot refusals
  let conns ← wsConnsSnapshot wsConns
  try executor.stop catch _ => pure ()
  LeanIn.Runtime.Io.stop
  if announcements != 0 then
    result := merge result (.error s!"announce called {announcements} time(s)")
  if !invs.isEmpty then result := merge result (.error s!"handler invocations not empty: {repr invs}")
  if !tlsEntries.isEmpty then result := merge result (.error s!"tls failures not empty: {repr tlsEntries}")
  if !refusalEntries.isEmpty then result := merge result (.error s!"refusals not empty: {repr refusalEntries}")
  if !conns.isEmpty then result := merge result (.error s!"outcome register not empty: {conns.size}")
  pure result

def rowWssPrebindReleasedContextRefused (dir : String) : IO (Except String Unit) := do
  match ← newContext "wss-prebind-released-context-refused"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      ServerTlsContext.free ctx
      let releasedAfterFirst ← ServerTlsContext.isReleased ctx
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let outcome ← HttpServerLeanin.serveTlsH1CarrierGroupPinnedStreamingUpgrade executor
        "wss-ctx" 1 (LeanIn.Runtime.loopback 0) ctx (recordTlsFailure tlsFailures) handler
        (recordRefusal refusals) (count? := some 1)
        (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let secondFreeError ← tryFree ctx
      let releasedAfterSecond ← ServerTlsContext.isReleased ctx
      let tlsEntries ← tlsFailuresSnapshot tlsFailures
      let refusalEntries ← refusalsSnapshot refusals
      let invs ← invocationsSnapshot invocations
      let conns ← wsConnsSnapshot wsConns
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let mut result : Except String Unit :=
        if releasedAfterFirst then .ok () else .error "isReleased was false after first free"
      match outcome with
      | .error error => result := merge result (checkRefusedError "wss released context" error)
      | .ok _ => result := merge result (.error "wss released context: route returned .ok")
      if announcements != 0 then
        result := merge result (.error s!"announce called {announcements} time(s)")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      if !releasedAfterSecond then
        result := merge result (.error "isReleased was false after second free")
      if !tlsEntries.isEmpty then result := merge result (.error s!"tls failures not empty: {repr tlsEntries}")
      if !refusalEntries.isEmpty then result := merge result (.error s!"refusals not empty: {repr refusalEntries}")
      if !invs.isEmpty then result := merge result (.error s!"handler invocations not empty: {repr invs}")
      if !conns.isEmpty then result := merge result (.error s!"outcome register not empty: {conns.size}")
      pure result

/-! ## Unified listener scenarios -/

def rowUnifiedAlpnH2SelectedPreference (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-alpn-h2-selected-preference"
      (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let options : H2InlineOptions := {}
      let run ← runUnifiedTlsRoute ctx 1 1 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1,h2"]
          peerCompleteHandshake peer
          let mut result ← peerCheckReport peer #[
            ("handshake_ok", "1"), ("server_verify_ok", "1"), ("selected_alpn", "h2")]
          let (first, second) ← peerOpenH2 peer
          result := merge result (checkInlineSettingsFrame "unified h2 settings" options first)
          result := merge result (checkSettingsAckFrame "unified h2 ack" second)
          peerSendH2Request peer "/u2/alpha" 1
          let response ← peerReadH2Response peer 1
          result := merge result
            (checkH2ResponseBody "unified h2 /u2/alpha" response
              "unified-h2-alpha-0123456789".toUTF8)
          let (_drain, closeCheck) ← peerH2CleanClose peer "unified h2 clean close"
          result := merge result closeCheck
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2StreamMultiset "unified h2 register" h2Streams
        #[("h2-ctx", "/u2/alpha")])
      let invs ← invocationsSnapshot invocations
      if !invs.isEmpty then result := merge result (.error s!"h1 handler register not empty: {repr invs}")
      result := merge result (← expectH2Failures h2Failures #[.connection cleanCloseDetail])
      pure result

structure H1UnifiedResult where
  head : Http.Wire.ResponseHead
  body : ByteArray

def unifiedH1Row (label : String) (peerPath dir : String)
    (contextAlpn : Array String) (policy : Tls.Server.AlpnPolicy)
    (peerArgs : Array String) (selectedAlpn : String) (target : String)
    (expectedBody : String) : IO (Except String Unit) := do
  match ← newContext label (tlsConfig dir contextAlpn policy) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 1 1 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir peerArgs
          peerCompleteHandshake peer
          let mut result ← peerCheckReport peer #[
            ("handshake_ok", "1"), ("server_verify_ok", "1"), ("selected_alpn", selectedAlpn)]
          let exchangeResult ← h1CloseExchange peer target expectedBody.toUTF8 label
          result := merge result exchangeResult
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2Failures h2Failures #[])
      result := merge result (← expectInvocationMultiset label invocations
        #[{ context := "h1-ctx", target := target }])
      result := merge result (← expectH2StreamMultiset label h2Streams #[])
      pure result

def handshakeRefusalUnifiedRow (label : String) (peerPath dir : String)
    (alpnArgs : Array String) (minVersion maxVersion alert : String)
    (expectedFailure : ServerTlsFailure) : IO (Except String Unit) := do
  match ← newContext label (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 1 1 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir alpnArgs minVersion maxVersion
          peerCompleteHandshake peer
          handshakeRefusalPeerCheck peer label alert
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[expectedFailure])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2Failures h2Failures #[])
      let invs ← invocationsSnapshot invocations
      let conns ← wsConnsSnapshot wsConns
      let streams ← h2StreamsSnapshot h2Streams
      if !invs.isEmpty then result := merge result (.error s!"h1 register not empty: {repr invs}")
      if !conns.isEmpty then result := merge result (.error s!"ws register not empty: {conns.size}")
      if !streams.isEmpty then result := merge result (.error s!"h2 register not empty: {repr streams}")
      pure result

def rowUnifiedPrebindEmptyAlpnAllowNoneRefused (dir : String) :
    IO (Except String Unit) := do
  match ← ServerTlsContext.new (tlsConfig dir #[] .allowNone) with
  | .error error => pure (.error s!"context creation refused: {repr error}")
  | .ok ctx => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let outcome ← HttpServerLeanin.serveTlsCarrierGroupPinned executor "h1-ctx" "h2-ctx" 1
        (LeanIn.Runtime.loopback 0) ctx (recordTlsFailure tlsFailures) h1Handler
        (recordRefusal refusals) h2Handler (recordFailure h2Failures) (count? := some 1)
        (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let releasedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let releasedAfter ← ServerTlsContext.isReleased ctx
      let tlsEntries ← tlsFailuresSnapshot tlsFailures
      let refusalEntries ← refusalsSnapshot refusals
      let invs ← invocationsSnapshot invocations
      let conns ← wsConnsSnapshot wsConns
      let h2Entries ← snapshotFailures h2Failures
      let h2Records ← h2StreamsSnapshot h2Streams
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let mut result : Except String Unit := .ok ()
      match outcome with
      | .error error => result := merge result (checkRefusedError "unified prebind empty alpn" error)
      | .ok _ => result := merge result (.error "unified prebind empty alpn: route returned .ok")
      if announcements != 0 then
        result := merge result (.error s!"announce called {announcements} time(s)")
      if releasedBefore then
        result := merge result (.error "isReleased was true before free")
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      if !releasedAfter then
        result := merge result (.error "isReleased was false after free")
      if !tlsEntries.isEmpty then result := merge result (.error s!"tls failures not empty: {repr tlsEntries}")
      if !refusalEntries.isEmpty then result := merge result (.error s!"refusals not empty: {repr refusalEntries}")
      if !invs.isEmpty then result := merge result (.error s!"h1 register not empty: {repr invs}")
      if !conns.isEmpty then result := merge result (.error s!"ws register not empty: {conns.size}")
      if !h2Entries.isEmpty then result := merge result (.error s!"h2 failures not empty: {repr h2Entries}")
      if !h2Records.isEmpty then result := merge result (.error s!"h2 register not empty: {repr h2Records}")
      pure result

def rowUnifiedPrebindReleasedContextRefused (dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-prebind-released-context-refused"
      (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      ServerTlsContext.free ctx
      let releasedAfterFirst ← ServerTlsContext.isReleased ctx
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let outcome ← HttpServerLeanin.serveTlsCarrierGroupPinned executor "h1-ctx" "h2-ctx" 1
        (LeanIn.Runtime.loopback 0) ctx (recordTlsFailure tlsFailures) h1Handler
        (recordRefusal refusals) h2Handler (recordFailure h2Failures) (count? := some 1)
        (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let secondFreeError ← tryFree ctx
      let releasedAfterSecond ← ServerTlsContext.isReleased ctx
      let tlsEntries ← tlsFailuresSnapshot tlsFailures
      let refusalEntries ← refusalsSnapshot refusals
      let invs ← invocationsSnapshot invocations
      let conns ← wsConnsSnapshot wsConns
      let h2Entries ← snapshotFailures h2Failures
      let h2Records ← h2StreamsSnapshot h2Streams
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let mut result : Except String Unit :=
        if releasedAfterFirst then .ok () else .error "isReleased was false after first free"
      match outcome with
      | .error error => result := merge result (checkRefusedError "unified released context" error)
      | .ok _ => result := merge result (.error "unified released context: route returned .ok")
      if announcements != 0 then
        result := merge result (.error s!"announce called {announcements} time(s)")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      if !releasedAfterSecond then
        result := merge result (.error "isReleased was false after second free")
      if !tlsEntries.isEmpty then result := merge result (.error s!"tls failures not empty: {repr tlsEntries}")
      if !refusalEntries.isEmpty then result := merge result (.error s!"refusals not empty: {repr refusalEntries}")
      if !invs.isEmpty then result := merge result (.error s!"h1 register not empty: {repr invs}")
      if !conns.isEmpty then result := merge result (.error s!"ws register not empty: {conns.size}")
      if !h2Entries.isEmpty then result := merge result (.error s!"h2 failures not empty: {repr h2Entries}")
      if !h2Records.isEmpty then result := merge result (.error s!"h2 register not empty: {repr h2Records}")
      pure result

def rowUnifiedPrebindUnsupportedAlpnContextRefused (dir : String) :
    IO (Except String Unit) := do
  let configs : Array (String × ServerTlsConfig) := #[
    ("unified unsupported h2+spdy", tlsConfig dir #["h2", "spdy/3"] .require),
    ("unified unsupported http/1.0", tlsConfig dir #["http/1.0"] .require)]
  let mut result : Except String Unit := .ok ()
  for (label, cfg) in configs do
    match ← ServerTlsContext.new cfg with
    | .error error => result := merge result (checkRefusedError label error)
    | .ok _ => result := merge result (.error s!"{label}: context creation returned .ok")
  pure result

def rowUnifiedH2OnlySubsetContextAccepted (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-h2-only-subset-context-accepted"
      (tlsConfig dir #["h2"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 1 1 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peer ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          peerCompleteHandshake peer
          let mut result ← peerCheckReport peer #[
            ("handshake_ok", "1"), ("server_verify_ok", "1"), ("selected_alpn", "h2")]
          let (first, second) ← peerOpenH2 peer
          let options : H2InlineOptions := {}
          result := merge result (checkInlineSettingsFrame "h2-only settings" options first)
          result := merge result (checkSettingsAckFrame "h2-only ack" second)
          peerSendH2Request peer "/u2/beta" 1
          let response ← peerReadH2Response peer 1
          result := merge result
            (checkH2ResponseBody "h2-only /u2/beta" response "unified-h2-beta-abcdef".toUTF8)
          let (_drain, closeCheck) ← peerH2CleanClose peer "h2-only clean close"
          result := merge result closeCheck
          let code ← peerClose peer
          if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2StreamMultiset "h2-only register" h2Streams
        #[("h2-ctx", "/u2/beta")])
      let invs ← invocationsSnapshot invocations
      if !invs.isEmpty then result := merge result (.error s!"h1 register not empty: {repr invs}")
      result := merge result (← expectH2Failures h2Failures #[.connection cleanCloseDetail])
      pure result

/-! ## Isolation and shared-context scenarios -/

def rowUnifiedIsolationAlpnFailureMixedSiblings (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-isolation-alpn-failure-mixed-siblings"
      (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 3 4 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--no-alpn"]
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          let peerC ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerB
          peerCompleteHandshake peerC
          let readyB ← peerB.ready.get
          let readyC ← peerC.ready.get
          let mut result : Except String Unit := .ok ()
          if !(readyB && readyC) then
            result := merge result (.error "h2/http1.1 sibling handshakes did not both succeed")
          peerCompleteHandshake peerA
          result := merge result (← handshakeRefusalPeerCheck peerA "isolation peer A" "120")
          let (firstB, secondB) ← peerOpenH2 peerB
          result := merge result (← peerCheckReport peerB #[
            ("handshake_ok", "1"), ("server_verify_ok", "1"), ("selected_alpn", "h2")])
          let options : H2InlineOptions := {}
          result := merge result (checkInlineSettingsFrame "isolation B settings" options firstB)
          result := merge result (checkSettingsAckFrame "isolation B ack" secondB)
          peerSendH2Request peerB "/u2/alpha" 1
          let responseB ← peerReadH2Response peerB 1
          result := merge result
            (checkH2ResponseBody "isolation B /u2/alpha" responseB
              "unified-h2-alpha-0123456789".toUTF8)
          let (_drainB, closeB) ← peerH2CleanClose peerB "isolation B close"
          result := merge result closeB
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          result := merge result (← peerCheckReport peerC #[
            ("handshake_ok", "1"), ("selected_alpn", "http/1.1")])
          let h1Result ← h1CloseExchange peerC "/u1/alpha"
            "unified-h1-alpha-0123456789".toUTF8 "isolation peer C"
          result := merge result h1Result
          let codeC ← peerClose peerC
          if codeC != 0 then result := merge result (.error s!"peer C exited {codeC}")
          let peerD ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          peerCompleteHandshake peerD
          let (firstD, secondD) ← peerOpenH2 peerD
          result := merge result (← peerCheckReport peerD #[
            ("handshake_ok", "1"), ("server_verify_ok", "1"), ("selected_alpn", "h2")])
          result := merge result (checkInlineSettingsFrame "isolation D settings" options firstD)
          result := merge result (checkSettingsAckFrame "isolation D ack" secondD)
          peerSendH2Request peerD "/u2/beta" 1
          let responseD ← peerReadH2Response peerD 1
          result := merge result
            (checkH2ResponseBody "isolation D /u2/beta" responseD
              "unified-h2-beta-abcdef".toUTF8)
          let (_drainD, closeD) ← peerH2CleanClose peerD "isolation D close"
          result := merge result closeD
          let codeD ← peerClose peerD
          if codeD != 0 then result := merge result (.error s!"peer D exited {codeD}")
          pure result
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures
        #[.handshake (.noCommonAlpn (some 120))])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2Failures h2Failures
        #[.connection cleanCloseDetail, .connection cleanCloseDetail])
      result := merge result (← expectH2StreamMultiset "isolation h2 register" h2Streams
        #[("h2-ctx", "/u2/alpha"), ("h2-ctx", "/u2/beta")])
      result := merge result (← expectInvocationMultiset "isolation h1 register" invocations
        #[{ context := "h1-ctx", target := "/u1/alpha" }])
      pure result

def rowUnifiedIsolationTruncationSibling (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-isolation-truncation-sibling"
      (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 2 3 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerA
          peerCompleteHandshake peerB
          let readyA ← peerA.ready.get
          let readyB ← peerB.ready.get
          let mut result : Except String Unit := .ok ()
          if !(readyA && readyB) then
            result := merge result (.error "truncation siblings' handshakes did not both succeed")
          let (_firstA, _secondA) ← peerOpenH2 peerA
          let abortTask ← IO.asTask (peerAbort peerA) _root_.Task.Priority.dedicated
          let h1B ← h1CloseExchange peerB "/u1/alpha"
            "unified-h1-alpha-0123456789".toUTF8 "truncation peer B"
          result := merge result h1B
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          match ← IO.wait abortTask with
          | .ok codeA =>
              if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
          | .error error => result := merge result (.error s!"peer A abort failed: {error}")
          let peerC ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerC
          let h1C ← h1CloseExchange peerC "/u1/beta"
            "unified-h1-beta-abcdef".toUTF8 "truncation peer C"
          result := merge result h1C
          let codeC ← peerClose peerC
          if codeC != 0 then result := merge result (.error s!"peer C exited {codeC}")
          pure result
      let freeError ← tryFree ctx
      let releasedAfter ← ServerTlsContext.isReleased ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailuresWhere tlsFailures 1 isTruncatedRead)
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectInvocationMultiset "truncation h1 register" invocations
        #[{ context := "h1-ctx", target := "/u1/alpha" },
          { context := "h1-ctx", target := "/u1/beta" }])
      let failures ← snapshotFailures h2Failures
      if !(streamFailuresOf failures).isEmpty then
        result := merge result (.error s!"stream failures: expected none, got {repr (streamFailuresOf failures)}")
      let connectionFailures := connectionFailuresOf failures
      if connectionFailures.size != 1 then
        result := merge result
          (.error s!"expected one connection failure, got {repr connectionFailures}")
      else
        match connectionFailures.toList with
        | [.connection detail] =>
            if !(detail.contains "server TLS read failed" && detail.contains "truncated") then
              result := merge result
                (.error s!"connection failure detail {reprStr detail} missing server TLS read failed/truncated")
        | _ => result := merge result (.error s!"unexpected connection failure {repr connectionFailures}")
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if releasedAfter then .ok () else .error "isReleased was false after free")
      pure result

def rowWssRouteIsolationTruncationSibling (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-route-isolation-truncation-sibling"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 2 3 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerA
          peerCompleteHandshake peerB
          let readyA ← peerA.ready.get
          let readyB ← peerB.ready.get
          let mut result : Except String Unit := .ok ()
          if !(readyA && readyB) then
            result := merge result (.error "WSS isolation handshakes did not both succeed")
          let _ ← peerWsHandshake peerA "/ws"
          peerSendWsText peerA "wss-iso-a"
          let echoA ← peerNextWsFrame peerA
          result := merge result (expectWsTextFrame "WSS isolation A echo" echoA "wss-iso-a")
          let abortTask ← IO.asTask (peerAbort peerA) _root_.Task.Priority.dedicated
          let observedB ← wsTextEchoClean peerB "/ws" "wss-iso-b" "bye"
          result := merge result
            (wsCheckTextExchange "WSS isolation B" observedB "wss-iso-b" "bye")
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          match ← IO.wait abortTask with
          | .ok codeA =>
              if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
          | .error error => result := merge result (.error s!"peer A abort failed: {error}")
          let peerC ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerC
          let observedC ← wsTextEchoClean peerC "/ws" "wss-iso-c" "bye"
          result := merge result
            (wsCheckTextExchange "WSS isolation C" observedC "wss-iso-c" "bye")
          let codeC ← peerClose peerC
          if codeC != 0 then result := merge result (.error s!"peer C exited {codeC}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailuresWhere tlsFailures 1 isTruncatedRead)
      result := merge result (← expectRefusals refusals #[])
      if conns.size != 3 then
        result := merge result (.error s!"expected three WebSocket connections, got {conns.size}")
      else do
        let mut texts : Array String := #[]
        let mut foundA := false
        let mut foundB := false
        let mut foundC := false
        for conn in conns do
          let events ← wsEventsOf conn
          let outcome? ← wsOutcomeOf conn
          let payloads := wsTextPayloads events
          if payloads.size == 1 then texts := texts.push payloads[0]!
          if wsHasText events "wss-iso-a" then
            foundA := true
            result := merge result
              (expectTransportFailure "WSS isolation A outcome" outcome?
                #["server TLS read failed", "truncated"])
            if wsHasClose events then
              result := merge result (.error "WSS isolation A events contain a close event")
          else if wsHasText events "wss-iso-b" then
            foundB := true
            if !wsHasCloseInfo events 1000 "bye" then
              result := merge result (.error s!"WSS isolation B events missing close: {repr events}")
            if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
              result := merge result (.error s!"WSS isolation B outcome: got {repr outcome?}")
          else if wsHasText events "wss-iso-c" then
            foundC := true
            if !wsHasCloseInfo events 1000 "bye" then
              result := merge result (.error s!"WSS isolation C events missing close: {repr events}")
            if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
              result := merge result (.error s!"WSS isolation C outcome: got {repr outcome?}")
        if !(foundA && foundB && foundC) then
          result := merge result (.error "handler event register did not contain all three payloads")
        result := merge result (expectPairMultiset "WSS isolation text payloads" texts
          #["wss-iso-a", "wss-iso-b", "wss-iso-c"])
      pure result

def rowUnifiedSharedContextConcurrentWssH2 (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-shared-context-concurrent-wss-h2"
      (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 2 2 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          peerCompleteHandshake peerA
          peerCompleteHandshake peerB
          let readyA ← peerA.ready.get
          let readyB ← peerB.ready.get
          let mut result : Except String Unit := .ok ()
          if !(readyA && readyB) then
            result := merge result (.error "shared-context handshakes did not both succeed")
          result := merge result (← peerCheckReport peerA #[
            ("handshake_ok", "1"), ("selected_alpn", "http/1.1")])
          result := merge result (← peerCheckReport peerB #[
            ("handshake_ok", "1"), ("selected_alpn", "h2")])
          let observedA ← wsTextEchoClean peerA "/ws" "wss-shared-a" "bye"
          result := merge result
            (wsCheckTextExchange "shared-context A" observedA "wss-shared-a" "bye")
          let codeA ← peerClose peerA
          if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
          let (firstB, secondB) ← peerOpenH2 peerB
          let options : H2InlineOptions := {}
          result := merge result (checkInlineSettingsFrame "shared-context B settings" options firstB)
          result := merge result (checkSettingsAckFrame "shared-context B ack" secondB)
          peerSendH2Request peerB "/u2/alpha" 1
          let responseB ← peerReadH2Response peerB 1
          result := merge result
            (checkH2ResponseBody "shared-context B /u2/alpha" responseB
              "unified-h2-alpha-0123456789".toUTF8)
          let (_drainB, closeB) ← peerH2CleanClose peerB "shared-context B close"
          result := merge result closeB
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let freedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let freedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2Failures h2Failures #[.connection cleanCloseDetail])
      result := merge result (← expectH2StreamMultiset "shared-context h2 register" h2Streams
        #[("h2-ctx", "/u2/alpha")])
      result := merge result (← expectInvocationMultiset "shared-context h1 register" invocations
        #[{ context := "h1-ctx", target := "/ws" }])
      if conns.size != 1 then
        result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
      else do
        let conn ← firstWsConn conns
        let events ← wsEventsOf conn
        let outcome? ← wsOutcomeOf conn
        if !(wsHasText events "wss-shared-a" && wsHasCloseInfo events 1000 "bye") then
          result := merge result (.error s!"shared-context A events missing echo/close: {repr events}")
        if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
          result := merge result (.error s!"shared-context A outcome: got {repr outcome?}")
      result := merge result
        (if freedBefore then .error "context was released before explicit free" else .ok ())
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if freedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      pure result

def rowWssSharedContextConcurrent (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-shared-context-concurrent"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let run ← runUpgradeTlsRoute ctx 2 2 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerA
          peerCompleteHandshake peerB
          let readyA ← peerA.ready.get
          let readyB ← peerB.ready.get
          let mut result : Except String Unit := .ok ()
          if !(readyA && readyB) then
            result := merge result (.error "WSS shared-context handshakes did not both succeed")
          result := merge result (← peerCheckReport peerA #[
            ("handshake_ok", "1"), ("selected_alpn", "http/1.1")])
          result := merge result (← peerCheckReport peerB #[
            ("handshake_ok", "1"), ("selected_alpn", "http/1.1")])
          let observedA ← wsTextEchoClean peerA "/ws" "wss-shared-a" "bye"
          result := merge result
            (wsCheckTextExchange "WSS shared A" observedA "wss-shared-a" "bye")
          let codeA ← peerClose peerA
          if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
          let observedB ← wsTextEchoClean peerB "/ws" "wss-shared-b" "bye"
          result := merge result
            (wsCheckTextExchange "WSS shared B" observedB "wss-shared-b" "bye")
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let freeError ← tryFree ctx
      let freedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectInvocationMultiset "WSS shared register" invocations
        #[{ context := "wss-ctx", target := "/ws" },
          { context := "wss-ctx", target := "/ws" }])
      if conns.size != 2 then
        result := merge result (.error s!"expected two WebSocket connections, got {conns.size}")
      else do
        let mut texts : Array String := #[]
        for conn in conns do
          let events ← wsEventsOf conn
          let outcome? ← wsOutcomeOf conn
          texts := texts ++ wsTextPayloads events
          if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
            result := merge result (.error s!"shared outcome: got {repr outcome?}")
        result := merge result (expectPairMultiset "WSS shared texts" texts
          #["wss-shared-a", "wss-shared-b"])
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if freedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      pure result

def rowWssRepeatedConnectionsContextFree (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "wss-repeated-connections-context-free"
      (tlsConfig dir #["http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let handler := upgradeHandler invocations wsConns
      let payloads : Array String := #["wss-rep-a", "wss-rep-b", "wss-rep-c"]
      let run ← runUpgradeTlsRoute ctx 1 3 "wss-ctx" handler (recordRefusal refusals)
        (recordTlsFailure tlsFailures) fun port => runClient do
          let mut result : Except String Unit := .ok ()
          for payload in payloads do
            let peer ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
            peerCompleteHandshake peer
            let observed ← wsTextEchoClean peer "/ws" payload "bye"
            result := merge result
              (wsCheckTextExchange s!"WSS repeated {payload}" observed payload "bye")
            let code ← peerClose peer
            if code != 0 then result := merge result (.error s!"peer exited {code}")
          pure result
      let conns ← wsConnsSnapshot wsConns
      let freeError ← tryFree ctx
      let freedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      if conns.size != 3 then
        result := merge result (.error s!"expected three WebSocket connections, got {conns.size}")
      else do
        for index in [:3] do
          let conn ← wsConnAt conns index
          let events ← wsEventsOf conn
          let outcome? ← wsOutcomeOf conn
          let payload := payloads[index]!
          if wsTextPayloads events != #[payload] then
            result := merge result
              (.error s!"repeated connection {index}: expected text {payload}, got events {repr events}")
          if !wsHasCloseInfo events 1000 "bye" then
            result := merge result (.error s!"repeated connection {index}: missing close event")
          if outcome? != some (.peerClosed { code := some 1000, reason := "bye" }) then
            result := merge result (.error s!"repeated connection {index}: outcome {repr outcome?}")
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if freedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      pure result

def rowUnifiedRepeatedConnectionsContextFree (peerPath dir : String) :
    IO (Except String Unit) := do
  match ← newContext "unified-repeated-connections-context-free"
      (tlsConfig dir #["h2", "http/1.1"] .require) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let invocations ← Std.Mutex.new (#[] : Array Invocation)
      let wsConns ← Std.Mutex.new (#[] : Array WsConn)
      let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
      let h1Handler := unifiedH1Handler invocations wsConns
      let h2Handler := h2HandlerFor h2Streams
      let run ← runUnifiedTlsRoute ctx 1 3 h1Handler (recordRefusal refusals) h2Handler
        (recordFailure h2Failures) (recordTlsFailure tlsFailures) fun port => runClient do
          let mut result : Except String Unit := .ok ()
          let options : H2InlineOptions := {}
          let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          peerCompleteHandshake peerA
          result := merge result (← peerCheckReport peerA #[
            ("handshake_ok", "1"), ("selected_alpn", "h2")])
          let (_firstA, _secondA) ← peerOpenH2 peerA
          peerSendH2Request peerA "/u2/alpha" 1
          let responseA ← peerReadH2Response peerA 1
          result := merge result
            (checkH2ResponseBody "unified repeated A" responseA
              "unified-h2-alpha-0123456789".toUTF8)
          let (_drainA, closeA) ← peerH2CleanClose peerA "unified repeated A"
          result := merge result closeA
          let codeA ← peerClose peerA
          if codeA != 0 then result := merge result (.error s!"peer A exited {codeA}")
          let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "http/1.1"]
          peerCompleteHandshake peerB
          result := merge result (← peerCheckReport peerB #[
            ("handshake_ok", "1"), ("selected_alpn", "http/1.1")])
          let exchangeB ← h1CloseExchange peerB "/u1/alpha"
            "unified-h1-alpha-0123456789".toUTF8 "unified repeated B"
          result := merge result exchangeB
          let codeB ← peerClose peerB
          if codeB != 0 then result := merge result (.error s!"peer B exited {codeB}")
          let peerC ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
          peerCompleteHandshake peerC
          result := merge result (← peerCheckReport peerC #[
            ("handshake_ok", "1"), ("selected_alpn", "h2")])
          let (_firstC, _secondC) ← peerOpenH2 peerC
          peerSendH2Request peerC "/u2/beta" 1
          let responseC ← peerReadH2Response peerC 1
          result := merge result
            (checkH2ResponseBody "unified repeated C" responseC
              "unified-h2-beta-abcdef".toUTF8)
          let (_drainC, closeC) ← peerH2CleanClose peerC "unified repeated C"
          result := merge result closeC
          let codeC ← peerClose peerC
          if codeC != 0 then result := merge result (.error s!"peer C exited {codeC}")
          pure result
      let freeError ← tryFree ctx
      let freedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok inner => result := merge result inner
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectRefusals refusals #[])
      result := merge result (← expectH2Failures h2Failures
        #[.connection cleanCloseDetail, .connection cleanCloseDetail])
      result := merge result (← expectH2StreamMultiset "unified repeated h2 register" h2Streams
        #[("h2-ctx", "/u2/alpha"), ("h2-ctx", "/u2/beta")])
      result := merge result (← expectInvocationMultiset "unified repeated h1 register" invocations
        #[{ context := "h1-ctx", target := "/u1/alpha" }])
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if freedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      pure result

/-! ## Raw route controls -/

def rowRawUpgradeWebsocketControl (dir : String) : IO (Except String Unit) := do
  let _ := dir
  let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
  let refusals ← Std.Mutex.new (#[] : Array HandoverRefusal)
  let invocations ← Std.Mutex.new (#[] : Array Invocation)
  let wsConns ← Std.Mutex.new (#[] : Array WsConn)
  let handler := upgradeHandler invocations wsConns
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let task : Task (Except IO.Error (Except String Unit)) ← IO.asTask (do
      try
        let (_, inner) ← HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade executor
          "wss-ctx" 1 (LeanIn.Runtime.loopback 0) handler (recordRefusal refusals)
          (count? := some 1) (announce := fun address _ => Announce.publish announce address)
        match inner with
        | .ok () => pure (.ok ())
        | .error error => pure (.error s!"the route inner result failed: {error}")
      catch error =>
        Announce.fail announce error
        pure (.error s!"the route threw: {error}")) _root_.Task.Priority.dedicated
  watchRouteTask announce task
  let mut result : Except String Unit := .ok ()
  match ← Announce.wait announce with
  | .error error =>
      result := .error s!"the route failed to announce: {error}"
  | .ok address => do
      let port := portOf address
      let rawResult ← runClient do
        runEAsync (rawUpgradeControlAction port)
      match rawResult with
      | .error detail => result := merge result (.error detail)
      | .ok inner =>
          match inner with
          | .error error => result := merge result (.error s!"raw client failed: {error}")
          | .ok observed => do
              result := merge result (peerCheckWS101 observed.head)
              result := merge result
                (expectWsTextFrame "raw upgrade echo" observed.echo "raw-control-echo")
              result := merge result
                (expectWsCloseFrame "raw upgrade close" observed.close 1000 "bye")
  let outcome ← IO.wait task
  try executor.stop catch _ => pure ()
  LeanIn.Runtime.Io.stop
  result := merge result (finishRouteOutcome outcome)
  result := merge result (← expectTlsFailures tlsFailures #[])
  result := merge result (← expectRefusals refusals #[])
  let conns ← wsConnsSnapshot wsConns
  if conns.size != 1 then
    result := merge result (.error s!"expected one WebSocket connection, got {conns.size}")
  else do
    let conn ← firstWsConn conns
    let events ← wsEventsOf conn
    let expectedEvents : Array WebSocketEvent := #[
      .text "raw-control-echo", .close { code := some 1000, reason := "bye" }]
    if events != expectedEvents then
      result := merge result (.error s!"raw control events: expected {repr expectedEvents}, got {repr events}")
  pure result

def withRawH2Route {α : Type} (handlerContext : String) (handler : H2StreamingHandler String)
    (onFailure : H2Failure → IO Unit) (options : H2Options) (count : Nat)
    (client : Nat → LeanIn.Task.EAsync IO.Error α) : IO (Except String α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let announce ← Announce.new
  let server : Task (Except IO.Error Unit) ← IO.asTask (do
      let (_carriers, outcome) ← HttpServerLeanin.serveH2CarrierGroupPinnedStreaming executor
        handlerContext 1 (LeanIn.Runtime.loopback 0) handler onFailure options
        (count? := some count) (announce := fun address _ => Announce.publish announce address)
      match outcome with
      | .ok () => pure ()
      | .error error => throw error) _root_.Task.Priority.dedicated
  Announce.watch announce server
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _ => pure ()
      let _ ← IO.wait server
      pure (.error s!"the route failed to announce: {error}")
  | .ok address => do
      let port := portOf address
      let clientResult ← runEAsync (client port)
      let served ← IO.wait server
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      match clientResult with
      | .error error => pure (.error s!"the client failed: {error}")
      | .ok value =>
          match served with
          | .ok () => pure (.ok value)
          | .error error => pure (.error s!"the route failed: {error}")

def rowRawH2RouteControl (dir : String) : IO (Except String Unit) := do
  let _ := dir
  let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
  let h2Streams ← Std.Mutex.new (#[] : Array H2StreamRecord)
  let handler := h2HandlerFor h2Streams
  let options : H2Options := {}
  match ← withRawH2Route "h2-ctx" handler (recordFailure h2Failures) options 1
      rawH2ControlAction with
  | .error error => pure (.error error)
  | .ok (first, second, response) => do
      let mut result : Except String Unit := .ok ()
      if first.frameType != .settings || first.streamId != 0
          || Http.H2.Codec.Flags.has first.flags Http.H2.Codec.Flags.ack then
        result := merge result
          (.error s!"raw h2 control: expected server SETTINGS first, got {describeFrame first}")
      else
        match Http.H2.Codec.Settings.decode first with
        | .error error =>
            result := merge result (.error s!"raw h2 control SETTINGS refused: {reprStr error}")
        | .ok settings =>
            let expected := Http.H2.Server.advertisedSettings options.serverSettings
            if settings != expected then
              result := merge result
                (.error s!"raw h2 control settings: expected {reprStr expected}, got {reprStr settings}")
      result := merge result (checkSettingsAckFrame "raw h2 control" second)
      result := merge result
        (checkH2ResponseBody "raw h2 control /u2/alpha" response
          "unified-h2-alpha-0123456789".toUTF8)
      result := merge result (← expectH2StreamMultiset "raw h2 control register" h2Streams
        #[("h2-ctx", "/u2/alpha")])
      pure result

end ServerTlsUpgradeContract

open ServerTlsUpgradeContract

def parsePeerPath (args : List String) : Option String :=
  match args with
  | "--peer" :: path :: _ => some path
  | _ => none

def runAll (reporter : Reporter) (peerPath dir : String) : IO Unit := do
  let rows : List (String × IO (Except String Unit)) := [
    ("wss-handshake-text-binary-echo-clean-close",
      rowWssHandshakeTextBinaryEchoCleanClose peerPath dir),
    ("wss-continuation-frame-echo", rowWssContinuationFrameEcho peerPath dir),
    ("wss-server-initiated-close-write-shutdown",
      rowWssServerInitiatedCloseWriteShutdown peerPath dir),
    ("wss-truncation-typed-failure-session-cleanup",
      rowWssTruncationTypedFailureSessionCleanup peerPath dir),
    ("wss-raw-plaintext-injection-not-ws-data",
      rowWssRawPlaintextInjectionNotWsData peerPath dir),
    ("wss-wire-ciphertext-observation", rowWssWireCiphertextObservation peerPath dir),
    ("wss-refused-handover-onrefusal-no-raw-leak",
      rowWssRefusedHandoverOnRefusalNoRawLeak peerPath dir),
    ("wss-raw-tcp-upgrade-not-served", rowWssRawTcpUpgradeNotServed peerPath dir),
    ("wss-alpn-absent-allow-none-serves-h1",
      rowWssAlpnAbsentAllowNoneServesH1 peerPath dir),
    ("wss-alpn-absent-require-refused",
      handshakeRefusalUpgradeRow "wss-alpn-absent-require-refused" peerPath dir
        #["--no-alpn"] "tls1.3" "tls1.3" "120"
        (.handshake (.noCommonAlpn (some 120)))),
    ("wss-alpn-no-overlap-refused",
      handshakeRefusalUpgradeRow "wss-alpn-no-overlap-refused" peerPath dir
        #["--alpn", "spdy/3"] "tls1.3" "tls1.3" "120"
        (.handshake (.noCommonAlpn (some 120)))),
    ("wss-prebind-incompatible-alpn-refused",
      rowWssPrebindIncompatibleAlpnRefused dir),
    ("wss-prebind-released-context-refused",
      rowWssPrebindReleasedContextRefused dir),
    ("unified-alpn-h2-selected-preference",
      rowUnifiedAlpnH2SelectedPreference peerPath dir),
    ("unified-alpn-http11-selected-preference",
      unifiedH1Row "unified-alpn-http11-selected-preference" peerPath dir
        #["http/1.1", "h2"] .require #["--alpn", "h2,http/1.1"] "http/1.1"
        "/u1/alpha" "unified-h1-alpha-0123456789"),
    ("unified-alpn-http11-only-client",
      unifiedH1Row "unified-alpn-http11-only-client" peerPath dir
        #["h2", "http/1.1"] .require #["--alpn", "http/1.1"] "http/1.1"
        "/u1/beta" "unified-h1-beta-abcdef"),
    ("unified-allow-none-multi-alpn-absent-h1",
      unifiedH1Row "unified-allow-none-multi-alpn-absent-h1" peerPath dir
        #["http/1.1", "h2"] .allowNone #["--no-alpn"] ""
        "/u1/alpha" "unified-h1-alpha-0123456789"),
    ("unified-allow-none-http11-only-absent-h1",
      unifiedH1Row "unified-allow-none-http11-only-absent-h1" peerPath dir
        #["http/1.1"] .allowNone #["--no-alpn"] ""
        "/u1/beta" "unified-h1-beta-abcdef"),
    ("unified-alpn-absent-require-refused",
      handshakeRefusalUnifiedRow "unified-alpn-absent-require-refused" peerPath dir
        #["--no-alpn"] "tls1.3" "tls1.3" "120"
        (.handshake (.noCommonAlpn (some 120)))),
    ("unified-alpn-no-overlap-refused",
      handshakeRefusalUnifiedRow "unified-alpn-no-overlap-refused" peerPath dir
        #["--alpn", "spdy/3"] "tls1.3" "tls1.3" "120"
        (.handshake (.noCommonAlpn (some 120)))),
    ("unified-tls12-only-peer-refused",
      handshakeRefusalUnifiedRow "unified-tls12-only-peer-refused" peerPath dir
        #["--alpn", "h2"] "tls1.2" "tls1.2" "70"
        (.handshake (.refused .protocolVersion (some 70)))),
    ("unified-prebind-empty-alpn-allow-none-refused",
      rowUnifiedPrebindEmptyAlpnAllowNoneRefused dir),
    ("unified-prebind-released-context-refused",
      rowUnifiedPrebindReleasedContextRefused dir),
    ("unified-prebind-unsupported-alpn-context-refused",
      rowUnifiedPrebindUnsupportedAlpnContextRefused dir),
    ("unified-h2-only-subset-context-accepted",
      rowUnifiedH2OnlySubsetContextAccepted peerPath dir),
    ("unified-isolation-alpn-failure-mixed-siblings",
      rowUnifiedIsolationAlpnFailureMixedSiblings peerPath dir),
    ("unified-isolation-truncation-sibling",
      rowUnifiedIsolationTruncationSibling peerPath dir),
    ("wss-route-isolation-truncation-sibling",
      rowWssRouteIsolationTruncationSibling peerPath dir),
    ("unified-shared-context-concurrent-wss-h2",
      rowUnifiedSharedContextConcurrentWssH2 peerPath dir),
    ("wss-shared-context-concurrent",
      rowWssSharedContextConcurrent peerPath dir),
    ("wss-repeated-connections-context-free",
      rowWssRepeatedConnectionsContextFree peerPath dir),
    ("unified-repeated-connections-context-free",
      rowUnifiedRepeatedConnectionsContextFree peerPath dir),
    ("raw-upgrade-websocket-control", rowRawUpgradeWebsocketControl dir),
    ("raw-h2-route-control", rowRawH2RouteControl dir)
  ]
  for (label, action) in rows do
    try
      match ← action with
      | .ok () => reporter.pass label
      | .error detail => reporter.fail label detail
    catch error =>
      reporter.fail label s!"exception: {error}"

def main (args : List String) : IO UInt32 := do
  match parsePeerPath args with
  | none =>
      IO.println "FAIL fixture-setup: --peer <path> is required"
      IO.println "SUMMARY: 0 passed, 1 failed"
      IO.println "RESULT: FAIL"
      pure 2
  | some peerPath =>
      let tmpBase ← match ← IO.getEnv "TMPDIR" with
        | some value => if value.isEmpty then pure "/tmp" else pure value
        | none => pure "/tmp"
      let pid ← IO.Process.getPID
      let dir := tmpBase ++ "/n238-server-tls-s4-" ++ toString pid
      let cleanup : IO Unit := do
        try
          IO.FS.removeDirAll dir
        catch _ =>
          pure ()
      try
        cleanup
        IO.FS.createDirAll dir
        generateFixtures dir
        let reporter ← Reporter.make
        runAll reporter peerPath dir
        let passed ← reporter.passed.get
        let failed ← reporter.failed.get
        cleanup
        IO.println s!"SUMMARY: {passed} passed, {failed} failed"
        if failed == 0 && passed == 34 then
          IO.println "RESULT: PASS"
          pure 0
        else
          IO.println "RESULT: FAIL"
          pure 1
      catch error => do
        cleanup
        IO.println s!"FAIL fixture-setup: {error}"
        IO.println "SUMMARY: 0 passed, 1 failed"
        IO.println "RESULT: FAIL"
        pure 1
