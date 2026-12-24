/-
  HTTP/2 over the public server TLS route: preface and SETTINGS exchange, multiplexed streams,
  flow control with a client-advertised zero stream window, reset of one stream while a sibling
  completes, client-initiated GOAWAY, connection-level protocol failure, stream-local handler
  failure callbacks, ALPN selection and refusal, TLS 1.2 refusal, pre-bind compatibility
  refusals, per-connection failure containment, shared-context concurrency, repeated connections
  with explicit free, and a cleartext h2c route control.

  Actor: a package consumer that owns an executor and handler context and calls the public
  `HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming` route with a `ServerTlsContext`,
  required `onTlsFailure`, and `onFailure`, together with independent OpenSSL TLS+h2 client peer
  processes (built from `check/contracts/server-tls-h2-peer.c`) and a check-owned raw loopback
  client for the h2c control.

  Boundary: the public TLS H2 route (its pre-bind `Except` result and `announce` callback), the
  peer-reported TLS handshake facts (verified server certificate, selected ALPN, incoming alert),
  the raw TLS plaintext frames decoded by the public `Http.H2.Codec`, the parsed status and body
  bound to the handler response for each request path and stream identity, and the `onTlsFailure`
  and `onFailure` callback registers. Loopback `127.0.0.1` ephemeral port only; no private
  internal adapter call.

  Certificates and keys are generated at run time with the local `openssl` CLI under
  `${TMPDIR}/n238-server-tls-h2-<pid>` (or `/tmp` when `TMPDIR` is unset) and removed on exit,
  including on failure. The peer executable path is passed with `--peer <path>`.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-server-tls-h2-contract && bash check/contracts/server-tls-h2-contract.sh'
-/
import Http.H2
import Http.Server
import HttpServerLeanin
import HttpServerLeanin.Tls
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

namespace ServerTlsH2Contract

/-! ## Reporting -/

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

/-! ## Hex helpers -/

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

/-! ## Fixed handler responses and handler register -/

def contractBodyForPath (path : String) : ByteArray :=
  ("tls-h2-body:" ++ path).toUTF8

def bytesOfSize (size seed : Nat) : ByteArray :=
  Id.run do
    let mut out := ByteArray.empty
    let mut i := 0
    while i < size do
      out := out.push ((seed + i) % 251 + 1).toUInt8
      i := i + 1
    return out

def bigPattern : ByteArray := bytesOfSize 20000 7

def bigSource : Http.BodySource :=
  { length := none
    openReader := do
      let remaining ← IO.mkRef true
      pure { next := do
        let first ← remaining.modifyGet fun pending => (pending, false)
        if first then pure (.piece bigPattern) else pure .end } }

def bigResponse : Http.Server.Response :=
  { status := { code := 200 }, headers := #[], body := some bigSource }

inductive BodyObservation where
  | piece (offset : Nat) (bytes : ByteArray) (endStream : Bool)
  | trailers (fields : Array (String × String))
  | end
  | error (detail : String)
  deriving Repr

structure StreamRecord where
  streamId : UInt32
  methodText : String
  scheme : String
  authority : String
  path : String
  headers : Array (String × String)
  started : Bool := true
  completed : Bool := false
  firstBody : Option BodyObservation := none
  deriving Repr

def recordStart (register : Std.Mutex (Array StreamRecord))
    (request : H2Request) : IO Nat :=
  register.atomically do
    let before ← (get : Std.AtomicT (Array StreamRecord) IO (Array StreamRecord))
    let index := before.size
    let record : StreamRecord :=
      { streamId := request.streamId
        methodText := request.head.method.toString
        scheme := request.head.scheme
        authority := request.head.authority
        path := request.head.path
        headers := request.head.headers.map fun (header : Http.Header) =>
          (header.name, header.value) }
    set (before.push record)
    pure index

def recordCompleteAt (register : Std.Mutex (Array StreamRecord)) (index : Nat) : IO Unit :=
  register.atomically do
    let before ← (get : Std.AtomicT (Array StreamRecord) IO (Array StreamRecord))
    let entries := before.mapIdx fun i entry =>
      if i == index then { entry with completed := true } else entry
    set entries

def recordBodyAt (register : Std.Mutex (Array StreamRecord)) (index : Nat)
    (observation : BodyObservation) : IO Unit :=
  register.atomically do
    let before ← (get : Std.AtomicT (Array StreamRecord) IO (Array StreamRecord))
    let entries := before.mapIdx fun i entry =>
      if i == index then
        { entry with firstBody := if entry.firstBody.isNone then some observation else entry.firstBody }
      else entry
    set entries

def registerSnapshot (register : Std.Mutex (Array StreamRecord)) :
    IO (Array StreamRecord) :=
  register.atomically do
    pure (← (get : Std.AtomicT (Array StreamRecord) IO (Array StreamRecord)))

def observationOf (read : H2BodyRead) : BodyObservation :=
  match read with
  | .piece offset bytes endStream => .piece offset bytes endStream
  | .trailers trailers =>
      .trailers (trailers.map fun (header : Http.Header) => (header.name, header.value))
  | .end => .end
  | .error detail => .error detail

structure HandlerEnv where
  register : Std.Mutex (Array StreamRecord)

def contractHandler (env : HandlerEnv) : H2StreamingHandler Unit :=
  fun _context request => do
    let index ← eio (recordStart env.register request)
    let path := request.head.path
    if path == "/fails" then
      throw (IO.userError "scripted TLS H2 handler failure")
    else if path == "/big" then do
      eio (recordCompleteAt env.register index)
      pure bigResponse
    else do
      eio (recordCompleteAt env.register index)
      pure (responseOf 200 (contractBodyForPath path))

/-! ## Failure registers -/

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
    s!"expected {expectedCount} onTlsFailure entry/entries matching the relation, got {repr actual}")

def isTruncatedRead : ServerTlsFailure → Bool
  | .read (.refused .truncated _) => true
  | _ => false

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

def cleanCloseDetail : String :=
  reprStr ((Http.H2.Server.ServerError.transport Http.H2.TransportError.closed) :
    Http.H2.Server.ServerError)

def expectFailureObservations (failures : Std.Mutex (Array FailureObservation))
    (expected : Array FailureObservation) : IO (Except String Unit) := do
  let actual ← snapshotFailures failures
  if actual == expected then pure (.ok ())
  else pure (.error s!"expected onFailure entries {repr expected}, got {repr actual}")

/-! ## TLS configuration and route harness -/

def tlsConfig (dir : String) (alpn : Array String := #["h2"])
    (policy : Tls.Server.AlpnPolicy := .require) : ServerTlsConfig :=
  { serverCertFile := dir ++ "/server.crt"
    serverKeyFile := dir ++ "/server.key"
    caFile := none
    requireClientCert := false
    alpn := alpn
    alpnPolicy := policy
    handshakeDeadline? := none }

def tryFree (ctx : ServerTlsContext) : IO (Option String) := do
  try
    ServerTlsContext.free ctx
    pure none
  catch error =>
    pure (some s!"{error}")

def freeQuietly (ctx : ServerTlsContext) : IO Unit := do
  try ServerTlsContext.free ctx catch _ => pure ()

def newContext (label : String) (cfg : ServerTlsConfig) :
    IO (Except String ServerTlsContext) := do
  match ← ServerTlsContext.new cfg with
  | .error error =>
      pure (.error s!"{label}: ServerTlsContext.new refused with {repr error}")
  | .ok ctx => pure (.ok ctx)

def portOf (address : Std.Net.SocketAddress) : Nat :=
  match address with
  | .v4 bound => bound.port.toNat
  | .v6 bound => bound.port.toNat

def startTlsRoute (executor : LeanIn.Runtime.Executor 256) (announce : Announce)
    (p : Nat) (ctx : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handler : H2StreamingHandler Unit)
    (onFailure : HttpServerLeanin.H2Failure → IO Unit)
    (options : H2InlineOptions) (count? : Option Nat) :
    IO (Task (Except IO.Error (Except String Unit))) := do
  let task : Task (Except IO.Error (Except String Unit)) ← IO.asTask (do
      try
        match ← HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming executor () p
            (LeanIn.Runtime.loopback 0) ctx onTlsFailure handler onFailure options count?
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
  let _ ← IO.asTask (do
      match ← IO.wait task with
      | .ok (.ok ()) =>
          Announce.fail announce
            (IO.userError "the route finished without publishing its bound address")
      | .ok (.error detail) => Announce.fail announce (IO.userError detail)
      | .error error => Announce.fail announce error) _root_.Task.Priority.dedicated
  pure task

structure TlsRouteResult (α : Type) where
  route : Except String Unit
  client : Except String α

def runTlsRoute {α : Type} (p : Nat) (ctx : ServerTlsContext)
    (onTlsFailure : ServerTlsFailure → IO Unit)
    (handler : H2StreamingHandler Unit)
    (onFailure : HttpServerLeanin.H2Failure → IO Unit)
    (options : H2InlineOptions) (count? : Option Nat)
    (client : Nat → IO (Except String α)) : IO (TlsRouteResult α) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 p
  let announce ← Announce.new
  let task ← startTlsRoute executor announce p ctx onTlsFailure handler onFailure options count?
  match ← Announce.wait announce with
  | .error error =>
      try executor.stop catch _ => pure ()
      let _ ← IO.wait task
      LeanIn.Runtime.Io.stop
      pure { route := .error s!"the route failed to announce: {error}",
             client := .error "the route never published its bound address" }
  | .ok address => do
      let port := portOf address
      let clientResult ← try client port catch error => pure (.error s!"client threw: {error}")
      let outcome ← IO.wait task
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let routeResult : Except String Unit :=
        match outcome with
        | .ok result => result
        | .error error => .error s!"the route task failed: {error}"
      pure { route := routeResult, client := clientResult }

def runEAsyncUnit (action : LeanIn.Task.EAsync IO.Error (Except String Unit)) :
    IO (Except String Unit) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome : Except IO.Error (Except String Unit) ←
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error (Except String Unit) ←
        try LeanIn.Runtime.runOn loop executor action
        catch error => pure (.error error)
      executor.stop
      pure result
  match outcome with
  | .ok (.ok ()) => pure (.ok ())
  | .ok (.error detail) => pure (.error detail)
  | .error error => pure (.error s!"client computation failed: {error}")

/-! ## Independent peer process -/

abbrev PeerChild := IO.Process.Child
  { stdin := .piped, stdout := .piped, stderr := .inherit }

structure TlsPeer where
  child : PeerChild
  report : IO.Ref (List (String × String))
  ready : IO.Ref Bool
  buffer : IO.Ref ByteArray
  frames : IO.Ref (Array Frame)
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
    (maxVersion : String := "tls1.3") : IO TlsPeer := do
  let args := #["--connect", s!"127.0.0.1:{port}", "--ca", dir ++ "/server-ca.crt",
                "--host", "localhost", "--min-version", minVersion, "--max-version", maxVersion]
                ++ alpnArgs
  let child : PeerChild ← IO.Process.spawn {
    cmd := peerPath
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let report ← IO.mkRef ([] : List (String × String))
  let ready ← IO.mkRef false
  let buffer ← IO.mkRef ByteArray.empty
  let frames ← IO.mkRef (#[] : Array Frame)
  let eof ← IO.mkRef false
  let shutdown ← IO.mkRef false
  let alert ← IO.mkRef (0 : Nat)
  pure { child := child, report := report, ready := ready, buffer := buffer,
         frames := frames, eof := eof, shutdown := shutdown, alert := alert }

def peerSendLine (peer : TlsPeer) (line : String) : IO Unit := do
  peer.child.stdin.putStr (line ++ "\n")
  peer.child.stdin.flush

def readPeerLine (peer : TlsPeer) (limit : Nat := 1024) : IO String := do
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
  if rest.startsWith "eof=" || rest.startsWith "idle=" then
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
  let line ← readPeerLine peer 200000
  if line.startsWith "ERROR " then
    throw (IO.userError s!"peer READ failed: {line}")
  let (hex, pairs) ← parseCommandReply "RECV" line
  let data ← decodeHexOrThrow "RECV" hex
  pure { data := data, eof := kvBool pairs "eof" false,
         shutdown := kvBool pairs "shutdown" false, alert := kvNat pairs "alert" 0 }

def peerQuiet (peer : TlsPeer) (ms : Nat) : IO PeerRead := do
  peerSendLine peer s!"QUIET {ms}"
  let line ← readPeerLine peer 200000
  if line.startsWith "ERROR " then
    throw (IO.userError s!"peer QUIET failed: {line}")
  let (hex, pairs) ← parseCommandReply "QUIET" line
  let data ← decodeHexOrThrow "QUIET" hex
  pure { data := data, idle := kvBool pairs "idle" false, eof := kvBool pairs "eof" false,
         shutdown := kvBool pairs "shutdown" false, alert := kvNat pairs "alert" 0 }

def peerAbsorb (peer : TlsPeer) (read : PeerRead) : IO Unit := do
  if read.data.size > 0 then
    peer.buffer.modify fun buffer => buffer ++ read.data
  if read.eof then peer.eof.set true
  if read.shutdown then peer.shutdown.set true
  if read.alert != 0 then peer.alert.set read.alert

def decodeOneFrame (buffer : ByteArray) :
    Except String (Option (Frame × ByteArray)) :=
  match Http.H2.Codec.decode buffer 0 with
  | .ok (frame, consumed) => .ok (some (frame, buffer.extract consumed buffer.size))
  | .error .incompleteHeader => .ok none
  | .error (.incompletePayload _ _) => .ok none
  | .error error => .error s!"the server sent a frame the codec refused: {reprStr error}"

partial def peerNextFrame? (peer : TlsPeer) : IO (Option Frame) := do
  let buffer ← peer.buffer.get
  match decodeOneFrame buffer with
  | .error message => throw (IO.userError message)
  | .ok (some (frame, rest)) =>
      peer.buffer.set rest
      peer.frames.modify fun frames => frames.push frame
      pure (some frame)
  | .ok none =>
      if ← peer.eof.get then
        if buffer.isEmpty then pure none
        else throw (IO.userError
          s!"the server stream ended with an incomplete HTTP/2 frame ({buffer.size} octets)")
      else do
        let read ← peerRawRead peer 65536
        peerAbsorb peer read
        peerNextFrame? peer

def peerNextFrame (peer : TlsPeer) : IO Frame := do
  match ← peerNextFrame? peer with
  | some frame => pure frame
  | none => throw (IO.userError "the server closed before the expected frame")

def peerSendBytes (peer : TlsPeer) (bytes : ByteArray) : IO Unit := do
  peerSendLine peer ("SEND " ++ bytesToHex bytes)
  let reply ← readPeerLine peer 1024
  if reply.startsWith "SENT " then
    let count := ((reply.drop 5).toString.trimAscii.toString).toNat?
    if count == some bytes.size then pure ()
    else throw (IO.userError
      s!"peer SEND acknowledged {reprStr reply} for {bytes.size} octets")
  else throw (IO.userError s!"peer SEND failed: {reprStr reply}")

def peerSendFrames (peer : TlsPeer) (frames : Array Frame) : IO Unit := do
  match encodeFrames frames with
  | .error message => throw (IO.userError message)
  | .ok bytes => peerSendBytes peer bytes

def peerSendHandshake (peer : TlsPeer)
    (settings : Array Http.H2.Codec.Settings.Setting) : IO Unit := do
  match clientHandshakeBytes settings with
  | .error message => throw (IO.userError message)
  | .ok bytes => peerSendBytes peer bytes

partial def peerParseBufferedFrames (peer : TlsPeer) : IO Unit := do
  let buffer ← peer.buffer.get
  if buffer.isEmpty then pure ()
  else
    match decodeOneFrame buffer with
    | .error message => throw (IO.userError message)
    | .ok none =>
        throw (IO.userError
          s!"the server stream ended with {buffer.size} unparsed octet(s)")
    | .ok (some (frame, rest)) =>
        peer.buffer.set rest
        peer.frames.modify fun frames => frames.push frame
        peerParseBufferedFrames peer

def peerCleanClose (peer : TlsPeer) : IO PeerRead := do
  peerSendLine peer "SHUTDOWN"
  let reply ← readPeerLine peer 1024
  if reply != "SHUTDOWN sent=1" then
    throw (IO.userError s!"peer SHUTDOWN reply {reprStr reply}")
  let mut last : PeerRead := {}
  let mut done := false
  let mut guard := 0
  while !done && guard < 64 do
    guard := guard + 1
    let read ← peerRawRead peer 65536
    peerAbsorb peer read
    last := read
    if read.eof then done := true
  unless done do
    throw (IO.userError "the peer did not observe the server close_notify")
  peerParseBufferedFrames peer
  pure last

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

partial def peerDrainToClose (peer : TlsPeer) (acc : Array Frame := #[]) :
    IO (Array Frame) := do
  match ← peerNextFrame? peer with
  | some frame => peerDrainToClose peer (acc.push frame)
  | none => pure acc

/-! ## Response decoding over the peer stream -/

structure TlsResponseBuild where
  status : Option Nat := none
  fields : Array (String × String) := #[]
  body : ByteArray := ByteArray.empty
  trailers : Array (String × String) := #[]
  complete : Bool := false
  pending : Option (Bool × Array ByteArray) := none

def statusOf (fields : Array (String × String)) : Option Nat :=
  fields.findSome? fun field =>
    if field.1 == ":status" then field.2.toNat? else none

def regularFieldsOf (fields : Array (String × String)) : Array (String × String) :=
  fields.filter fun field => !field.1.startsWith ":"

def applyHeaderBlock (state : TlsResponseBuild) (block : ByteArray) (endStream : Bool) :
    Except String TlsResponseBuild := do
  let fields ← decodeHeaderBlock block
  match state.status with
  | none =>
      let status := statusOf fields
      if status.isNone then throw "the response head carried no :status field"
      let state := { state with status := status, fields := regularFieldsOf fields }
      pure (if endStream then { state with complete := true } else state)
  | some _ =>
      if !endStream then throw "a response trailers block did not carry END_STREAM"
      pure { state with trailers := regularFieldsOf fields, complete := true }

def feedResponseFrame (state : TlsResponseBuild) (frame : Frame) :
    Except String TlsResponseBuild := do
  match frame.frameType with
  | .headers =>
      let block ← match Http.H2.Codec.applicationPayload? frame with
        | .ok block => pure block
        | .error error => throw s!"malformed HEADERS frame: {reprStr error}"
      let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders then
        applyHeaderBlock state block endStream
      else
        pure { state with pending := some (endStream, #[block]) }
  | .continuation =>
      match state.pending with
      | none => throw "a CONTINUATION arrived with no open header block"
      | some (endStream, fragments) =>
          let fragments := fragments.push frame.payload
          if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endHeaders then
            let block := Id.run do
              let mut out := ByteArray.empty
              for fragment in fragments do out := out ++ fragment
              return out
            applyHeaderBlock { state with pending := none } block endStream
          else
            pure { state with pending := some (endStream, fragments) }
  | .data =>
      let payload ← match Http.H2.Codec.applicationPayload? frame with
        | .ok payload => pure payload
        | .error error => throw s!"malformed DATA frame: {reprStr error}"
      let endStream := Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream
      let state := { state with body := state.body ++ payload }
      pure (if endStream then { state with complete := true } else state)
  | _ => pure state

def peerFeedFrame (state : TlsResponseBuild) (frame : Frame) :
    IO (Except String TlsResponseBuild) := do
  pure (feedResponseFrame state frame)

def updateResponseBuild (builds : Array (UInt32 × TlsResponseBuild)) (streamId : UInt32)
    (frame : Frame) : Except String (Array (UInt32 × TlsResponseBuild)) := do
  let mut found := false
  let mut out : Array (UInt32 × TlsResponseBuild) := #[]
  for entry in builds do
    if entry.1 == streamId then
      found := true
      let next ← feedResponseFrame entry.2 frame
      out := out.push (entry.1, next)
    else
      out := out.push entry
  if !found then
    throw s!"received a response frame for stream {streamId}, which was not requested"
  return out

partial def peerReadResponsesLoop (peer : TlsPeer) (targets : Array UInt32)
    (builds : Array (UInt32 × TlsResponseBuild)) : IO (Array WireResponse) := do
  if builds.all (fun entry => entry.2.complete) then
    pure (builds.map fun entry =>
      { status := entry.2.status, fields := entry.2.fields, body := entry.2.body,
        trailers := entry.2.trailers })
  else
    match ← peerNextFrame? peer with
    | none => throw (IO.userError
        s!"the server closed before the requested stream responses completed: {builds.toList.map (fun e => (e.1, e.2.complete))}")
    | some frame =>
        if targets.contains frame.streamId then
          match updateResponseBuild builds frame.streamId frame with
          | .error message => throw (IO.userError message)
          | .ok builds' => peerReadResponsesLoop peer targets builds'
        else
          peerReadResponsesLoop peer targets builds

def peerReadResponses (peer : TlsPeer) (targets : Array UInt32) :
    IO (Array WireResponse) := do
  let builds := targets.map fun streamId => (streamId, ({} : TlsResponseBuild))
  peerReadResponsesLoop peer targets builds

def peerReadResponse (peer : TlsPeer) (streamId : UInt32) : IO WireResponse := do
  let responses ← peerReadResponses peer #[streamId]
  match responses[0]? with
  | some response => pure response
  | none => throw (IO.userError "peer read no response")

/-! ## Frame construction helpers -/

def requestSpec (streamId : UInt32) (method : String) (path : String)
    (regular : Array (String × String) := #[]) : RequestSpec :=
  { streamId := streamId, method := method, scheme := "http", authority := "h2.test",
    path := path, regular := regular }

def goAwayFrame (lastStreamId errorCode : UInt32) : Frame :=
  { frameType := .goAway, flags := Http.H2.Codec.Flags.none, streamId := 0,
    payload := u32Bytes lastStreamId ++ u32Bytes errorCode }

def describeFrame (frame : Frame) : String :=
  "frame(type=" ++ reprStr frame.frameType ++ ", flags=" ++ toString frame.flags.raw
    ++ ", streamId=" ++ toString frame.streamId
    ++ ", payload=" ++ describeBytes frame.payload ++ ")"

def describeFrames (frames : Array Frame) : String :=
  "[" ++ String.intercalate ", " (frames.toList.map describeFrame) ++ "]"

def checkServerSettingsFrame (label : String) (options : H2InlineOptions)
    (frame : Frame) : Except String Unit := do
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

def checkSettingsAckFrame (label : String) (frame : Frame) : Except String Unit := do
  if frame == Http.H2.Codec.Settings.ackFrame then pure ()
  else throw s!"{label}: expected SETTINGS acknowledgement, got {describeFrame frame}"

def checkStatusBody (label : String) (status : Nat) (expectedBody : ByteArray)
    (response : WireResponse) : Except String Unit := do
  if response.status != some status then
    throw s!"{label}: expected status {status}, got {reprStr response.status}"
  if response.body != expectedBody then
    throw s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"

def checkPeerExit (label : String) (code : UInt32) : Except String Unit :=
  if code == 0 then .ok () else .error s!"{label}: peer exited {code}"

def checkCleanCloseRead (label : String) (read : PeerRead) : Except String Unit :=
  if read.eof && read.shutdown then .ok ()
  else .error s!"{label}: expected eof=1 shutdown=1, got eof={read.eof} shutdown={read.shutdown}"

/-! ## Pure server core replay -/

structure CoreReplay where
  stateBefore : Http.H2.Server.State
  error : Http.H2.Server.ServerError

partial def replayUntilFailure (state : Http.H2.Server.State)
    (frames : List Frame) : Option CoreReplay :=
  match frames with
  | [] => none
  | frame :: rest =>
      match Http.H2.Server.step state (.frame frame) with
      | .error error => some { stateBefore := state, error := error }
      | .ok (next, _) => replayUntilFailure next rest

def deriveCoreFailure (options : H2InlineOptions) (frames : Array Frame) : Option CoreReplay :=
  replayUntilFailure
    (Http.H2.Server.initialState options.serverSettings
      ({} : Http.H2.Server.ClientSettings)) frames.toList

def expectedReplayFailures (replay : CoreReplay) : Array FailureObservation :=
  let (_, outcomes) := Http.H2.Server.failAll replay.stateBefore replay.error
  let streamExpected := outcomes.filterMap fun entry =>
    match entry.2 with
    | .error streamError => some (.stream entry.1 (reprStr streamError))
    | .ok () => none
  streamExpected.push (.connection (reprStr replay.error))

def mappedConnectionErrorCode? (error : Http.H2.Server.ServerError) : Option UInt32 :=
  match error with
  | .protocol (.flowControl _) => some 3
  | .hpack .headerListTooLarge => some 9
  | _ => none

def checkGoAwayFrame (label : String) (frames : Array Frame) (replay : CoreReplay)
    (expectedErrorCode : UInt32) : Except String Unit := do
  let goAwayFrames := frames.filter fun frame => frame.frameType == .goAway
  if goAwayFrames.size != 1 then
    throw s!"{label}: expected exactly one GOAWAY frame, got {describeFrames goAwayFrames}"
  let lastFrame := frames.toList.getLast?
  if lastFrame.map (fun frame => frame.frameType) != some .goAway then
    throw s!"{label}: expected the GOAWAY to be the last frame observed before close, got {describeFrames frames}"
  match goAwayFrames[0]? with
  | none => throw s!"{label}: expected exactly one GOAWAY frame"
  | some goAway =>
    if goAway.streamId != 0 || goAway.payload.size != 8 then
      throw s!"{label}: expected GOAWAY on stream 0 with an 8-octet payload, got {describeFrame goAway}"
    let lastStreamId := Http.H2.readUInt32 goAway.payload 0
    let errorCode := Http.H2.readUInt32 goAway.payload 4
    let expectedLast := UInt32.ofNat replay.stateBefore.highestClientStreamId
    if lastStreamId != expectedLast then
      throw s!"{label}: expected GOAWAY last-stream-id {expectedLast}, got {lastStreamId}"
    if errorCode != expectedErrorCode then
      throw s!"{label}: expected GOAWAY error code {expectedErrorCode}, got {errorCode}"

def checkNoResponseFramesForStreams (label : String) (frames : Array Frame)
    (streamIds : Array UInt32) : Except String Unit :=
  let offending := frames.filter fun frame =>
    streamIds.contains frame.streamId
      && (frame.frameType == .headers || frame.frameType == .data)
  if offending.isEmpty then .ok ()
  else .error s!"{label}: unexpected response frames {describeFrames offending}"

/-! ## Simple exchange helpers -/

def peerOpenH2 (peer : TlsPeer)
    (settings : Array Http.H2.Codec.Settings.Setting := Http.H2.clientSettings)
    (sendAck : Bool := true) : IO (Frame × Frame) := do
  peerSendHandshake peer settings
  let first ← peerNextFrame peer
  let second ← peerNextFrame peer
  if sendAck then peerSendFrames peer #[Http.H2.Codec.Settings.ackFrame]
  pure (first, second)

def exchangeOnOpenPeer (peer : TlsPeer) (path : String) (streamId : UInt32 := 1) :
    IO (WireResponse × PeerRead × UInt32) := do
  let _ ← peerOpenH2 peer
  peerSendFrames peer #[requestSpec streamId "GET" path |>.frame true]
  let response ← peerReadResponse peer streamId
  let closeRead ← peerCleanClose peer
  let code ← peerClose peer
  pure (response, closeRead, code)

structure SimpleExchange where
  report : List (String × String)
  response : WireResponse
  closeRead : PeerRead
  exitCode : UInt32

def simpleTlsExchange (peerPath dir : String) (port : Nat) (alpnArgs : Array String)
    (path : String) (minVersion : String := "tls1.3") (maxVersion : String := "tls1.3") :
    IO (Except String SimpleExchange) := do
  try
    let peer ← spawnTlsPeer peerPath port dir alpnArgs minVersion maxVersion
    peerCompleteHandshake peer
    let ready ← peer.ready.get
    if !ready then
      let report ← peer.report.get
      pure (.error s!"peer handshake refused: report={reprStr report}")
    else do
      let report ← peer.report.get
      let (response, closeRead, code) ← exchangeOnOpenPeer peer path 1
      pure (.ok { report := report, response := response, closeRead := closeRead,
                  exitCode := code })
  catch error =>
    pure (.error s!"peer exchange threw: {error}")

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
    "-subj", "/CN=server-tls-h2 contract server CA",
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

/-! ## Scenario rows -/

def rowPrefaceSettings (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-preface-settings" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          try
            let peer ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peer
            let ready ← peer.ready.get
            if !ready then
              pure (.error s!"peer handshake refused; report={reprStr (← peer.report.get)}")
            else do
              let mut result : Except String Unit := .ok ()
              result := merge result (← peerCheckReport peer #[
                ("handshake_ok", "1"), ("server_verify_ok", "1"),
                ("selected_alpn", "h2")])
              peerSendHandshake peer Http.H2.clientSettings
              let first ← peerNextFrame peer
              let second ← peerNextFrame peer
              result := merge result (checkServerSettingsFrame "h2-tls-preface-settings" options first)
              result := merge result (checkSettingsAckFrame "h2-tls-preface-settings" second)
              let closeRead ← peerCleanClose peer
              result := merge result (checkCleanCloseRead "h2-tls-preface-settings" closeRead)
              let code ← peerClose peer
              result := merge result (checkPeerExit "h2-tls-preface-settings" code)
              pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let releasesBefore ← ServerTlsContext.isReleased ctx
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectFailureObservations h2Failures
        #[.connection cleanCloseDetail])
      result := merge result
        (if releasesBefore then .error "context was released before explicit free" else .ok ())
      pure result

def rowMultiplexedStreams (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-multiplexed-streams-distinct" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          try
            let peer ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peer
            let ready ← peer.ready.get
            if !ready then
              pure (.error s!"peer handshake refused; report={reprStr (← peer.report.get)}")
            else do
              let mut result : Except String Unit := .ok ()
              let _ ← peerOpenH2 peer
              peerSendFrames peer #[
                (requestSpec 1 "GET" "/alpha").frame true,
                (requestSpec 3 "GET" "/beta").frame true]
              let responses ← peerReadResponses peer #[1, 3]
              match responses[0]?, responses[1]? with
              | some r1, some r3 => do
                  result := merge result (checkStatusBody "h2-tls-multiplexed /alpha" 200
                    (contractBodyForPath "/alpha") r1)
                  result := merge result (checkStatusBody "h2-tls-multiplexed /beta" 200
                    (contractBodyForPath "/beta") r3)
              | _, _ => result := merge result (.error "missing stream 1 or 3 response")
              peerSendFrames peer #[(requestSpec 5 "GET" "/third").frame true]
              let r5 ← peerReadResponse peer 5
              result := merge result (checkStatusBody "h2-tls-multiplexed /third" 200
                (contractBodyForPath "/third") r5)
              let _closeRead ← peerCleanClose peer
              let code ← peerClose peer
              result := merge result (checkPeerExit "h2-tls-multiplexed" code)
              let frames ← peer.frames.get
              let responseFrames := frames.filter fun frame =>
                frame.frameType == .headers || frame.frameType == .data
              let allowedIds : Array UInt32 := #[1, 3, 5]
              let offending := responseFrames.filter fun frame =>
                !allowedIds.contains frame.streamId
              if !offending.isEmpty then
                result := merge result (.error
                  s!"response frames carried unexpected stream ids: {describeFrames offending}")
              -- Each response stream's HEADERS/DATA frames are decoded only for its own stream.
              pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let releasesBefore ← ServerTlsContext.isReleased ctx
      let registerEntries ← registerSnapshot register
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result
        (if releasesBefore then .error "context was released before explicit free" else .ok ())
      result := merge result
        (if registerEntries.size == 3 then .ok ()
         else .error s!"expected 3 handler records, got {repr registerEntries}")
      let sorted := registerEntries.qsort (fun a b => a.streamId < b.streamId)
      let expected : Array (UInt32 × String) := #[(1, "/alpha"), (3, "/beta"), (5, "/third")]
      for i in [:expected.size] do
        match sorted[i]?, expected[i]? with
        | some entry, some (id, path) =>
            if entry.streamId != id || entry.path != path
                || entry.methodText != "GET" || entry.scheme != "http"
                || entry.authority != "h2.test" || !entry.headers.isEmpty
                || !entry.started || !entry.completed then
              result := merge result (.error
                s!"handler record {repr entry} does not match constructed request ({id}, {path})")
        | _, _ => result := merge result (.error "missing handler record")
      result := merge result (← expectFailureObservations h2Failures
        #[.connection cleanCloseDetail])
      pure result

def rowZeroWindow (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-flow-control-zero-window" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          try
            let peer ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peer
            let ready ← peer.ready.get
            if !ready then
              pure (.error s!"peer handshake refused; report={reprStr (← peer.report.get)}")
            else do
              let mut result : Except String Unit := .ok ()
              let zeroWindowSettings : Array Http.H2.Codec.Settings.Setting :=
                Http.H2.clientSettings ++ #[{ id := .initialWindowSize, value := (0 : UInt32) }]
              peerSendHandshake peer zeroWindowSettings
              let first ← peerNextFrame peer
              let second ← peerNextFrame peer
              result := merge result (checkServerSettingsFrame "h2-tls-zero-window" options first)
              result := merge result (checkSettingsAckFrame "h2-tls-zero-window" second)
              peerSendFrames peer #[Http.H2.Codec.Settings.ackFrame]
              peerSendFrames peer #[(requestSpec 1 "GET" "/big").frame true]
              let mut build : TlsResponseBuild := {}
              let mut sawHeaders := false
              let mut guard := 0
              while !sawHeaders && guard < 64 do
                guard := guard + 1
                let frame ← peerNextFrame peer
                if frame.streamId == 1 && frame.frameType == .headers then
                  match feedResponseFrame build frame with
                  | .error message => result := merge result (.error message)
                  | .ok next => build := next
                  sawHeaders := true
                  if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream then
                    result := merge result
                      (.error "the stream-1 response HEADERS carried END_STREAM")
              if !sawHeaders then
                result := merge result (.error "no stream-1 HEADERS frame arrived")
              if build.status != some 200 then
                result := merge result
                  (.error s!"stream-1 HEADERS status: expected 200, got {reprStr build.status}")
              let buffered ← peer.buffer.get
              if !buffered.isEmpty then
                result := merge result (.error
                  s!"the server sent {buffered.size} octet(s) beyond the stream-1 HEADERS before the window update")
              let quiet ← peerQuiet peer 400
              if !(quiet.idle && quiet.data.isEmpty && !quiet.eof) then
                result := merge result (.error
                  s!"QUIET reply: expected idle=1 with empty hex, got idle={quiet.idle} eof={quiet.eof} shutdown={quiet.shutdown} data={quiet.data.size} octet(s)")
              let framesBefore ← peer.frames.get
              let dataBefore := framesBefore.filter fun frame =>
                frame.streamId == 1 && frame.frameType == .data
              if !dataBefore.isEmpty then
                result := merge result (.error
                  s!"DATA arrived on stream 1 before the WINDOW_UPDATE: {describeFrames dataBefore}")
              peerSendFrames peer #[windowUpdateFrame 1 20000]
              let mut body := ByteArray.empty
              let mut done := false
              let mut guard2 := 0
              while !done && guard2 < 512 do
                guard2 := guard2 + 1
                let frame ← peerNextFrame peer
                if frame.streamId == 1 && frame.frameType == .data then
                  match Http.H2.Codec.applicationPayload? frame with
                  | .error error => result := merge result (.error
                      s!"malformed DATA frame: {reprStr error}")
                  | .ok payload =>
                      body := body ++ payload
                      if Http.H2.Codec.Flags.has frame.flags Http.H2.Codec.Flags.endStream then
                        done := true
                else if frame.frameType == .rstStream then
                  result := merge result (.error
                    s!"server reset stream 1: {describeFrame frame}")
                  done := true
              if !done then
                result := merge result (.error "no END_STREAM DATA arrived after the WINDOW_UPDATE")
              if body != bigPattern then
                result := merge result (.error
                  s!"stream-1 body: expected {bigPattern.size} pattern octets, got {describeBytes body}")
              let frames ← peer.frames.get
              let stream1Data := frames.filter fun frame =>
                frame.streamId == 1 && frame.frameType == .data
              match stream1Data.toList.getLast? with
              | none => result := merge result (.error "no stream-1 DATA frame was observed")
              | some lastFrame =>
                  if !Http.H2.Codec.Flags.has lastFrame.flags Http.H2.Codec.Flags.endStream then
                    result := merge result
                      (.error "the last stream-1 DATA frame did not carry END_STREAM")
              let _closeRead ← peerCleanClose peer
              let code ← peerClose peer
              result := merge result (checkPeerExit "h2-tls-zero-window" code)
              pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectFailureObservations h2Failures
        #[.connection cleanCloseDetail])
      pure result

def rowRstStreamSibling (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-rst-stream-sibling" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          try
            let peer ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peer
            let ready ← peer.ready.get
            if !ready then
              pure (.error s!"peer handshake refused; report={reprStr (← peer.report.get)}")
            else do
              let mut result : Except String Unit := .ok ()
              let _ ← peerOpenH2 peer
              let resetRequest := (requestSpec 1 "POST" "/reset").frame false
              let bodyFrames := (Array.range 4).map fun index =>
                dataFrame 1 (bytesOfSize 4 index) false none
              let siblingRequest := (requestSpec 3 "GET" "/sibling").frame true
              peerSendFrames peer
                (#[resetRequest] ++ bodyFrames ++ #[siblingRequest, rstStreamFrame 1 8])
              let response ← peerReadResponse peer 3
              result := merge result (checkStatusBody "h2-tls-rst-stream-sibling /sibling" 200
                (contractBodyForPath "/sibling") response)
              let _closeRead ← peerCleanClose peer
              let code ← peerClose peer
              result := merge result (checkPeerExit "h2-tls-rst-stream-sibling" code)
              let frames ← peer.frames.get
              let stream1Frames := frames.filter fun frame => frame.streamId == 1
              if !stream1Frames.isEmpty then
                result := merge result (.error
                  s!"server wrote frames for the reset stream: {describeFrames stream1Frames}")
              pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let entries ← registerSnapshot register
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      let startedIds := ((entries.filter fun entry => entry.started).map
        (fun entry => entry.streamId)).qsort (· < ·)
      let completedIds := ((entries.filter fun entry => entry.completed).map
        (fun entry => entry.streamId)).qsort (· < ·)
      if startedIds != #[3] then
        result := merge result (.error
          s!"handler started ids: expected [3], got {repr startedIds}")
      if completedIds != #[3] then
        result := merge result (.error
          s!"handler completed ids: expected [3], got {repr completedIds}")
      result := merge result (← expectFailureObservations h2Failures
        #[.connection cleanCloseDetail])
      pure result

structure GoAwayObservations where
  frames : Array Frame
  peerEof : Bool
  peerShutdown : Bool
  exitCode : UInt32

def runEAsyncClientGoAway (action : LeanIn.Task.EAsync IO.Error (Except String GoAwayObservations))
    : IO (Except String GoAwayObservations) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome : Except IO.Error (Except String GoAwayObservations) ←
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error (Except String GoAwayObservations) ←
        try LeanIn.Runtime.runOn loop executor action
        catch error => pure (.error error)
      executor.stop
      pure result
  match outcome with
  | .ok (.ok observed) => pure (.ok observed)
  | .ok (.error detail) => pure (.error detail)
  | .error error => pure (.error s!"client computation failed: {error}")

def rowPeerGoAway (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-peer-goaway" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let requestFrames : Array Frame := #[
        (requestSpec 1 "POST" "/goaway").frame false,
        goAwayFrame 1 0]
      let client (port : Nat) : IO (Except String GoAwayObservations) :=
        let action : LeanIn.Task.EAsync IO.Error (Except String GoAwayObservations) := do
          let peer ← eio (spawnTlsPeer peerPath port dir #["--alpn", "h2"])
          eio (peerCompleteHandshake peer)
          let ready ← eio (peer.ready.get)
          if !ready then
            let report ← eio (peer.report.get)
            throw (IO.userError s!"peer handshake refused: report={reprStr report}")
          eio (peerSendHandshake peer Http.H2.clientSettings)
          let _first ← eio (peerNextFrame peer)
          let _second ← eio (peerNextFrame peer)
          eio (peerSendFrames peer #[Http.H2.Codec.Settings.ackFrame])
          eio (peerSendFrames peer requestFrames)
          let _drained ← eio (peerDrainToClose peer)
          let peerEof ← eio (peer.eof.get)
          let peerShutdown ← eio (peer.shutdown.get)
          let frames ← eio (peer.frames.get)
          let code ← eio (peerClose peer)
          pure (.ok { frames := frames, peerEof := peerEof,
                      peerShutdown := peerShutdown, exitCode := code })
        runEAsyncClientGoAway action
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) client
      let entries ← registerSnapshot register
      freeQuietly ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok observed => do
          result := merge result (checkPeerExit "h2-tls-peer-goaway" observed.exitCode)
          if !(observed.peerEof && observed.peerShutdown) then
            result := merge result (.error
              s!"expected eof=1 shutdown=1 on close, got eof={observed.peerEof} shutdown={observed.peerShutdown}")
          match deriveCoreFailure options requestFrames with
          | none => result := merge result (.error
              "replaying the constructed frames on the public Server core produced no refusal")
          | some replay => do
              result := merge result (checkGoAwayFrame "h2-tls-peer-goaway" observed.frames
                replay 0)
              result := merge result
                (match replay.error with
                 | .protocol (.goAway 0 1) => .ok ()
                 | other => .error s!"expected the public-core GOAWAY refusal, got {reprStr other}")
              result := merge result (checkNoResponseFramesForStreams "h2-tls-peer-goaway"
                observed.frames #[1])
              result := merge result (← expectFailureObservations h2Failures
                (expectedReplayFailures replay))
      let startedForStream1 := entries.filter fun entry =>
        entry.streamId == 1 && entry.started
      if !startedForStream1.isEmpty then
        result := merge result (.error
          s!"handler started for stream 1: {repr startedForStream1}")
      result := merge result (← expectTlsFailures tlsFailures #[])
      pure result

structure ConnectionFailureObservations where
  frames : Array Frame
  peerEof : Bool
  peerShutdown : Bool
  exitCode : UInt32

def runEAsyncClientConnectionFailure
    (action : LeanIn.Task.EAsync IO.Error (Except String ConnectionFailureObservations))
    : IO (Except String ConnectionFailureObservations) := do
  let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let outcome : Except IO.Error (Except String ConnectionFailureObservations) ←
    LeanIn.Runtime.withCarrierLoop fun loop => do
      let result : Except IO.Error (Except String ConnectionFailureObservations) ←
        try LeanIn.Runtime.runOn loop executor action
        catch error => pure (.error error)
      executor.stop
      pure result
  match outcome with
  | .ok (.ok observed) => pure (.ok observed)
  | .ok (.error detail) => pure (.error detail)
  | .error error => pure (.error s!"client computation failed: {error}")

def byteChunks (bytes : ByteArray) (size : Nat) : Array ByteArray :=
  Id.run do
    let mut out : Array ByteArray := #[]
    let mut offset := 0
    while offset < bytes.size do
      let stop := Nat.min (offset + size) bytes.size
      out := out.push (bytes.extract offset stop)
      offset := stop
    return out

def oversizedHeaderFrames (cap maxFrame : Nat) (streamId : UInt32) : Array Frame :=
  let value := bytesOfSize (cap + 4096) 3
  let fields : Array Http.H2.Codec.Hpack.HeaderField :=
    #[⟨"x-big".toUTF8, value⟩]
  let block := (Http.H2.Codec.Hpack.encodeHeaderList fields
    Http.H2.Codec.Hpack.DynamicTable.empty .withoutIndexing false).1
  let fragments := byteChunks block maxFrame
  Id.run do
    let mut frames : Array Frame := #[]
    for index in [:fragments.size] do
      let last := index + 1 == fragments.size
      let frameType :=
        if index == 0 then Http.H2.Codec.FrameType.headers
        else Http.H2.Codec.FrameType.continuation
      let flags :=
        if last then Http.H2.Codec.Flags.endHeaders else Http.H2.Codec.Flags.none
      frames := frames.push
        ({ frameType := frameType, flags := flags, streamId := streamId,
           payload := fragments[index]! } : Frame)
    return frames

def rowConnectionFailureGoAway (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-connection-failure-goaway" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let requestFrames : Array Frame := #[
        (requestSpec 1 "POST" "/active-one").frame false,
        (requestSpec 3 "POST" "/active-three").frame false]
      let oversized := oversizedHeaderFrames Http.H2.maxHeaderListSize
        options.serverSettings.maxFrameSize 5
      let client (port : Nat) : IO (Except String ConnectionFailureObservations) :=
        let action : LeanIn.Task.EAsync IO.Error
            (Except String ConnectionFailureObservations) := do
          let peer ← eio (spawnTlsPeer peerPath port dir #["--alpn", "h2"])
          eio (peerCompleteHandshake peer)
          let ready ← eio (peer.ready.get)
          if !ready then
            let report ← eio (peer.report.get)
            throw (IO.userError s!"peer handshake refused: report={reprStr report}")
          eio (peerSendHandshake peer Http.H2.clientSettings)
          let _first ← eio (peerNextFrame peer)
          let _second ← eio (peerNextFrame peer)
          eio (peerSendFrames peer #[Http.H2.Codec.Settings.ackFrame])
          eio (peerSendFrames peer requestFrames)
          eio (peerSendFrames peer oversized)
          let _drained ← eio (peerDrainToClose peer)
          let peerEof ← eio (peer.eof.get)
          let peerShutdown ← eio (peer.shutdown.get)
          let frames ← eio (peer.frames.get)
          let code ← eio (peerClose peer)
          pure (.ok { frames := frames, peerEof := peerEof,
                      peerShutdown := peerShutdown, exitCode := code })
        runEAsyncClientConnectionFailure action
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) client
      let entries ← registerSnapshot register
      freeQuietly ctx
      let mut result := run.route
      match run.client with
      | .error detail => result := merge result (.error detail)
      | .ok observed => do
          result := merge result
            (checkPeerExit "h2-tls-connection-failure-goaway" observed.exitCode)
          if !(observed.peerEof && observed.peerShutdown) then
            result := merge result (.error
              s!"expected eof=1 shutdown=1 on close, got eof={observed.peerEof} shutdown={observed.peerShutdown}")
          let replayFrames := requestFrames ++ oversized
          match deriveCoreFailure options replayFrames with
          | none => result := merge result (.error
              "replaying the constructed frames on the public Server core produced no refusal")
          | some replay => do
              result := merge result
                (match replay.error with
                 | .hpack .headerListTooLarge => .ok ()
                 | other => .error
                     s!"expected an oversized header-list refusal, got {reprStr other}")
              let (_, outcomes) := Http.H2.Server.failAll replay.stateBefore replay.error
              if outcomes.size != 2 ||
                  !outcomes.all (fun entry => #[1, 3].contains entry.1) then
                result := merge result (.error
                  s!"expected failAll outcomes for active streams 1 and 3, got {reprStr outcomes}")
              match mappedConnectionErrorCode? replay.error with
              | none => result := merge result (.error
                  s!"expected an oversized header-list refusal, got {reprStr replay.error}")
              | some code => do
                  result := merge result (checkGoAwayFrame
                    "h2-tls-connection-failure-goaway" observed.frames replay code)
                  result := merge result (checkNoResponseFramesForStreams
                    "h2-tls-connection-failure-goaway" observed.frames #[1, 3])
                  result := merge result (← expectFailureObservations h2Failures
                    (expectedReplayFailures replay))
      if !entries.isEmpty then
        result := merge result (.error
          s!"handler register: expected no starts, got {repr entries}")
      result := merge result (← expectTlsFailures tlsFailures #[])
      pure result

def rowStreamFailureCallback (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-stream-failure-callback" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          try
            let peer ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peer
            let ready ← peer.ready.get
            if !ready then
              pure (.error s!"peer handshake refused; report={reprStr (← peer.report.get)}")
            else do
              let mut result : Except String Unit := .ok ()
              let _ ← peerOpenH2 peer
              peerSendFrames peer #[
                (requestSpec 1 "GET" "/fails").frame true,
                (requestSpec 3 "GET" "/sibling").frame true]
              let mut build3 : TlsResponseBuild := {}
              let mut sawRst1 := false
              let mut guard := 0
              while !(build3.complete && sawRst1) && guard < 128 do
                guard := guard + 1
                let frame ← peerNextFrame peer
                if frame.streamId == 3 then
                  match feedResponseFrame build3 frame with
                  | .error message => result := merge result (.error message)
                  | .ok next => build3 := next
                if frame.streamId == 1 && frame.frameType == .rstStream then
                  sawRst1 := true
              if !sawRst1 then
                result := merge result (.error "no RST_STREAM for stream 1 was observed")
              if !build3.complete then
                result := merge result (.error "stream 3 response did not complete")
              result := merge result (checkStatusBody "h2-tls-stream-failure /sibling" 200
                (contractBodyForPath "/sibling")
                { status := build3.status, fields := build3.fields, body := build3.body,
                  trailers := build3.trailers })
              peerSendFrames peer #[(requestSpec 5 "GET" "/third").frame true]
              let response5 ← peerReadResponse peer 5
              result := merge result (checkStatusBody "h2-tls-stream-failure /third" 200
                (contractBodyForPath "/third") response5)
              let _closeRead ← peerCleanClose peer
              let code ← peerClose peer
              result := merge result (checkPeerExit "h2-tls-stream-failure" code)
              let frames ← peer.frames.get
              let stream1Frames := frames.filter fun frame => frame.streamId == 1
              let expectedRst := #[rstStreamFrame 1 2]
              if !(stream1Frames == expectedRst) then
                result := merge result (.error
                  s!"stream-1 server frames: expected {describeFrames expectedRst}, got {describeFrames stream1Frames}")
              pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let entries ← registerSnapshot register
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      let startedArr := entries.filter fun entry => entry.started
      let completedArr := entries.filter fun entry => entry.completed
      let startedIds := (startedArr.map (fun entry => entry.streamId)).qsort (· < ·)
      let completedIds := (completedArr.map (fun entry => entry.streamId)).qsort (· < ·)
      if startedIds != #[1, 3, 5] then
        result := merge result (.error s!"handler started ids: expected [1, 3, 5], got {repr startedIds}")
      if completedIds != #[3, 5] then
        result := merge result (.error s!"handler completed ids: expected [3, 5], got {repr completedIds}")
      let expectedFailures : Array FailureObservation := #[
        .stream 1 (toString (IO.userError "scripted TLS H2 handler failure")),
        .connection cleanCloseDetail]
      result := merge result (← expectFailureObservations h2Failures expectedFailures)
      pure result

def rowAlpnH2Selected (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-alpn-h2-selected" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          match ← simpleTlsExchange peerPath dir port #["--alpn", "spdy/3,h2"] "/alpha" with
          | .error detail => pure (.error detail)
          | .ok observed => do
              let mut result : Except String Unit := .ok ()
              result := merge result
                (if observed.exitCode == 0 then .ok ()
                 else .error s!"peer exited {observed.exitCode}")
              let reportPairs := observed.report
              let getReport (key expected : String) : Except String Unit :=
                match (reportPairs.find? fun entry => entry.1 == key).map fun entry => entry.2 with
                | none => .error s!"peer report missing {key}; report={reprStr reportPairs}"
                | some actual =>
                    if actual == expected then .ok ()
                    else .error s!"peer {key}: expected {reprStr expected}, got {reprStr actual}"
              result := merge result (getReport "handshake_ok" "1")
              result := merge result (getReport "server_verify_ok" "1")
              result := merge result (getReport "selected_alpn" "h2")
              result := merge result (checkStatusBody "h2-tls-alpn-h2-selected" 200
                (contractBodyForPath "/alpha") observed.response)
              pure result
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectFailureObservations h2Failures
        #[.connection cleanCloseDetail])
      pure result

structure HandshakeFailureObs where
  report : List (String × String)
  exitCode : UInt32

def runFailingHandshake (peerPath dir : String) (port : Nat) (alpnArgs : Array String)
    (minVersion maxVersion : String) : IO (Except String HandshakeFailureObs) := do
  try
    let peer ← spawnTlsPeer peerPath port dir alpnArgs minVersion maxVersion
    peerCompleteHandshake peer
    let ready ← peer.ready.get
    let report ← peer.report.get
    let code ← peer.child.wait
    pure (.ok { report := report, exitCode := code })
  catch error =>
    pure (.error s!"failing peer interaction failed: {error}")

def checkHandshakeFailureReport (report : List (String × String)) (alert : String) :
    Except String Unit := do
  let lookup (key : String) : Except String String :=
    match (report.find? fun entry => entry.1 == key).map fun entry => entry.2 with
    | none => throw s!"peer report missing {key}; report={reprStr report}"
    | some value => pure value
  if (← lookup "handshake_ok") != "0" then
    throw s!"peer handshake_ok: expected 0, got {(← lookup "handshake_ok")}"
  if (← lookup "alert_in") != alert then
    throw s!"peer alert_in: expected {alert}, got {(← lookup "alert_in")}"

def handshakeRefusalRow (label : String) (peerPath dir : String) (alpnArgs : Array String)
    (minVersion maxVersion : String) (alert : String)
    (expectedFailure : ServerTlsFailure) : IO (Except String Unit) := do
  match ← newContext label (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 1) fun port => do
          match ← runFailingHandshake peerPath dir port alpnArgs minVersion maxVersion with
          | .error detail => pure (.error detail)
          | .ok observed => do
              let mut result : Except String Unit := .ok ()
              result := merge result (checkPeerExit label observed.exitCode)
              result := merge result (checkHandshakeFailureReport observed.report alert)
              pure result
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[expectedFailure])
      result := merge result (← expectFailureObservations h2Failures #[])
      pure result

def prebindRefusalRow (label : String) (dir : String) (cfg : ServerTlsConfig) :
    IO (Except String Unit) := do
  match ← newContext label cfg with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let result ← HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming executor () 1
        (LeanIn.Runtime.loopback 0) ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (count? := some 1)
        (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let releasedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let releasedAfter ← ServerTlsContext.isReleased ctx
      let tlsEntries ← tlsFailuresSnapshot tlsFailures
      let h2Entries ← snapshotFailures h2Failures
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let refusedOk :=
        match result with
        | .error error => error == Tls.Server.Error.refused Tls.Error.setup none
        | .ok _ => false
      let refusalDetail :=
        match result with
        | .error error => s!"got TLS error {repr error}"
        | .ok _ => "route returned .ok"
      let mut outcome : Except String Unit :=
        if refusedOk then .ok ()
        else .error s!"expected pre-bind refusal .refused .setup none, {refusalDetail}"
      outcome := merge outcome
        (if announcements == 0 then .ok () else .error s!"announce called {announcements} time(s)")
      outcome := merge outcome
        (if !releasedBefore then .ok () else .error "context was released before route")
      outcome := merge outcome
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      outcome := merge outcome
        (if releasedAfter then .ok () else .error "isReleased was false after free")
      outcome := merge outcome
        (if tlsEntries.isEmpty then .ok () else .error s!"pre-bind refusal reported TLS failures {repr tlsEntries}")
      outcome := merge outcome
        (if h2Entries.isEmpty then .ok () else .error s!"pre-bind refusal reported H2 failures {repr h2Entries}")
      pure outcome

def rowPrebindReleasedContext (dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-prebind-released-context-refused" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      ServerTlsContext.free ctx
      let releasedAfterFirst ← ServerTlsContext.isReleased ctx
      let executor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let announceCount ← IO.mkRef (0 : Nat)
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let result ← HttpServerLeanin.serveTlsH2CarrierGroupPinnedStreaming executor () 1
        (LeanIn.Runtime.loopback 0) ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (count? := some 1)
        (announce := fun _ _ => announceCount.modify (· + 1))
      let announcements ← announceCount.get
      let secondFreeError ← tryFree ctx
      let releasedAfterSecond ← ServerTlsContext.isReleased ctx
      let tlsEntries ← tlsFailuresSnapshot tlsFailures
      let h2Entries ← snapshotFailures h2Failures
      try executor.stop catch _ => pure ()
      LeanIn.Runtime.Io.stop
      let refusedOk :=
        match result with
        | .error error => error == Tls.Server.Error.refused Tls.Error.setup none
        | .ok _ => false
      let refusalDetail :=
        match result with
        | .error error => s!"got TLS error {repr error}"
        | .ok _ => "route returned .ok"
      let mut outcome : Except String Unit :=
        if releasedAfterFirst then .ok ()
        else .error "isReleased was false after the first free"
      outcome := merge outcome
        (if refusedOk then .ok ()
         else .error s!"expected pre-bind refusal .refused .setup none, {refusalDetail}")
      outcome := merge outcome
        (if announcements == 0 then .ok () else .error s!"announce called {announcements} time(s)")
      outcome := merge outcome
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      outcome := merge outcome
        (if releasedAfterSecond then .ok () else .error "isReleased was false after the second free")
      outcome := merge outcome
        (if tlsEntries.isEmpty then .ok () else .error s!"pre-bind refusal reported TLS failures {repr tlsEntries}")
      outcome := merge outcome
        (if h2Entries.isEmpty then .ok () else .error s!"pre-bind refusal reported H2 failures {repr h2Entries}")
      pure outcome

def checkPathsOnce (label : String) (entries : Array StreamRecord)
    (expected : Array String) : Except String Unit := do
  if entries.size != expected.size then
    throw s!"{label}: expected handler paths {repr expected}, got {entries.size} record(s)"
  for path in expected do
    let count := (entries.filter fun entry => entry.path == path).size
    if count != 1 then
      throw s!"{label}: expected handler path {path} once, got {count} (records {repr entries})"

def isolationRow (label : String) (peerPath dir : String) (failingArgs : Array String)
    (alert : String) (expectedFailure : ServerTlsFailure) : IO (Except String Unit) := do
  match ← newContext label (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 2 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 3) fun port => do
          try
            let peerA ← spawnTlsPeer peerPath port dir failingArgs
            let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peerB
            let readyB ← peerB.ready.get
            if !readyB then
              pure (.error s!"{label}: peer B handshake refused")
            else do
              let mut result : Except String Unit := .ok ()
              result := merge result (← peerCheckReport peerB #[
                ("handshake_ok", "1"), ("selected_alpn", "h2")])
              let (responseB, _closeB, codeB) ← exchangeOnOpenPeer peerB "/alpha" 1
              result := merge result (checkPeerExit label codeB)
              result := merge result (checkStatusBody s!"{label} /alpha" 200
                (contractBodyForPath "/alpha") responseB)
              peerCompleteHandshake peerA
              let reportA ← peerA.report.get
              let codeA ← peerA.child.wait
              result := merge result (checkPeerExit s!"{label} peer A" codeA)
              result := merge result (checkHandshakeFailureReport reportA alert)
              -- Peer C starts on the same still-running listener after A exits.
              match ← simpleTlsExchange peerPath dir port #["--alpn", "h2"] "/beta" with
              | .error detail => result := merge result (.error s!"{label} peer C: {detail}")
              | .ok observedC => do
                  result := merge result (checkPeerExit s!"{label} peer C" observedC.exitCode)
                  let reportC := observedC.report
                  let getC (key expected : String) : Except String Unit :=
                    match (reportC.find? fun entry => entry.1 == key).map fun entry => entry.2 with
                    | none => .error s!"{label}: peer C report missing {key}"
                    | some actual =>
                        if actual == expected then .ok ()
                        else .error s!"{label}: peer C {key}: expected {reprStr expected}, got {reprStr actual}"
                  result := merge result (getC "handshake_ok" "1")
                  result := merge result (getC "selected_alpn" "h2")
                  result := merge result (checkStatusBody s!"{label} /beta" 200
                    (contractBodyForPath "/beta") observedC.response)
              pure result
          catch error =>
            pure (.error s!"{label}: peer interaction failed: {error}")
      let entries ← registerSnapshot register
      freeQuietly ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[expectedFailure])
      let failures ← snapshotFailures h2Failures
      if !(streamFailuresOf failures).isEmpty then
        result := merge result (.error s!"stream failures: expected none, got {repr (streamFailuresOf failures)}")
      let connectionFailures := connectionFailuresOf failures
      let expectedConnection : Array FailureObservation :=
        #[.connection cleanCloseDetail, .connection cleanCloseDetail]
      if connectionFailures != expectedConnection then
        result := merge result (.error
          s!"connection failures: expected two clean-close entries, got {repr connectionFailures}")
      result := merge result (checkPathsOnce label entries #["/alpha", "/beta"])
      pure result

def rowTruncationIsolation (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-truncation-isolation" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 2 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 3) fun port => do
          try
            let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peerA
            let readyA ← peerA.ready.get
            if !readyA then
              pure (.error "peer A handshake refused")
            else do
              let mut result : Except String Unit := .ok ()
              result := merge result (← peerCheckReport peerA #[
                ("handshake_ok", "1"), ("selected_alpn", "h2")])
              let _ ← peerOpenH2 peerA
              peerCompleteHandshake peerB
              let readyB ← peerB.ready.get
              if !readyB then
                pure (.error "peer B handshake refused")
              else do
                result := merge result (← peerCheckReport peerB #[
                  ("handshake_ok", "1"), ("selected_alpn", "h2")])
                let taskA ← IO.asTask (peerAbort peerA) _root_.Task.Priority.dedicated
                let (responseB, _closeB, codeB) ← exchangeOnOpenPeer peerB "/alpha" 1
                result := merge result (checkPeerExit "peer B" codeB)
                result := merge result (checkStatusBody "h2-tls-truncation-isolation /alpha" 200
                  (contractBodyForPath "/alpha") responseB)
                match ← IO.wait taskA with
                | .ok codeA => result := merge result (checkPeerExit "peer A" codeA)
                | .error error => result := merge result (.error s!"peer A abort failed: {error}")
                match ← simpleTlsExchange peerPath dir port #["--alpn", "h2"] "/beta" with
                | .error detail => result := merge result (.error s!"peer C: {detail}")
                | .ok observedC => do
                    result := merge result (checkPeerExit "peer C" observedC.exitCode)
                    result := merge result (checkStatusBody "h2-tls-truncation-isolation /beta" 200
                      (contractBodyForPath "/beta") observedC.response)
                pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let entries ← registerSnapshot register
      let freeError ← tryFree ctx
      let releasedAfter ← ServerTlsContext.isReleased ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailuresWhere tlsFailures 1 isTruncatedRead)
      let failures ← snapshotFailures h2Failures
      if !(streamFailuresOf failures).isEmpty then
        result := merge result (.error
          s!"stream failures: expected none, got {repr (streamFailuresOf failures)}")
      let connectionFailures := connectionFailuresOf failures
      if connectionFailures.size != 3 then
        result := merge result (.error
          s!"expected 3 connection-scoped failures, got {repr connectionFailures}")
      else do
        let cleanCount := (connectionFailures.filter fun failure =>
          match failure with
          | .connection detail => detail == cleanCloseDetail
          | .stream _ _ => false).size
        if cleanCount != 2 then
          result := merge result (.error
            s!"expected 2 clean-close connection failures within {repr connectionFailures}")
        let other := connectionFailures.filter fun failure =>
          match failure with
          | .connection detail => detail != cleanCloseDetail
          | .stream _ _ => false
        match other.toList with
        | [.connection detail] =>
            if !(detail.contains "server TLS read failed"
                && detail.contains "truncated") then
              result := merge result (.error
                s!"truncation failure detail {reprStr detail} does not name the server TLS read failure and truncation")
        | _ => result := merge result (.error
            s!"expected one non-clean connection failure, got {repr other}")
      result := merge result (checkPathsOnce "h2-tls-truncation-isolation" entries #["/alpha", "/beta"])
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if releasedAfter then .ok () else .error "isReleased was false after free")
      pure result

def rowSharedContextConcurrent (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-shared-context-concurrent" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let run ← runTlsRoute 2 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 2) fun port => do
          try
            let peerA ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            let peerB ← spawnTlsPeer peerPath port dir #["--alpn", "h2"]
            peerCompleteHandshake peerA
            peerCompleteHandshake peerB
            let readyA ← peerA.ready.get
            let readyB ← peerB.ready.get
            if !(readyA && readyB) then
              pure (.error "concurrent peer handshakes did not both succeed")
            else do
              let mut result : Except String Unit := .ok ()
              result := merge result (← peerCheckReport peerA #[
                ("handshake_ok", "1"), ("selected_alpn", "h2")])
              result := merge result (← peerCheckReport peerB #[
                ("handshake_ok", "1"), ("selected_alpn", "h2")])
              let _ ← peerOpenH2 peerA
              let _ ← peerOpenH2 peerB
              peerSendFrames peerA #[(requestSpec 1 "GET" "/alpha").frame true]
              peerSendFrames peerB #[(requestSpec 1 "GET" "/beta").frame true]
              let responseA ← peerReadResponse peerA 1
              let responseB ← peerReadResponse peerB 1
              result := merge result (checkStatusBody "h2-tls-shared-context /alpha" 200
                (contractBodyForPath "/alpha") responseA)
              result := merge result (checkStatusBody "h2-tls-shared-context /beta" 200
                (contractBodyForPath "/beta") responseB)
              let _closeA ← peerCleanClose peerA
              let codeA ← peerClose peerA
              let _closeB ← peerCleanClose peerB
              let codeB ← peerClose peerB
              result := merge result (checkPeerExit "concurrent peer A" codeA)
              result := merge result (checkPeerExit "concurrent peer B" codeB)
              pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let entries ← registerSnapshot register
      let releasedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let releasedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let releasedAfterSecond ← ServerTlsContext.isReleased ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectFailureObservations h2Failures
        #[.connection cleanCloseDetail, .connection cleanCloseDetail])
      result := merge result (checkPathsOnce "h2-tls-shared-context" entries #["/alpha", "/beta"])
      result := merge result
        (if releasedBefore then .error "context was released before explicit free" else .ok ())
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if releasedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      result := merge result
        (if releasedAfterSecond then .ok () else .error "isReleased was false after second free")
      pure result

def rowRepeatedConnections (peerPath dir : String) : IO (Except String Unit) := do
  match ← newContext "h2-tls-repeated-connections-context-free" (tlsConfig dir) with
  | .error detail => pure (.error detail)
  | .ok ctx => do
      let tlsFailures ← Std.Mutex.new (#[] : Array ServerTlsFailure)
      let h2Failures ← Std.Mutex.new (#[] : Array FailureObservation)
      let register ← Std.Mutex.new (#[] : Array StreamRecord)
      let options : H2InlineOptions := {}
      let handler := contractHandler { register := register }
      let paths : Array String := #["/alpha", "/beta", "/alpha"]
      let run ← runTlsRoute 1 ctx (recordTlsFailure tlsFailures) handler
        (recordFailure h2Failures) options (some 3) fun port => do
          try
            let mut result : Except String Unit := .ok ()
            for path in paths do
              match ← simpleTlsExchange peerPath dir port #["--alpn", "h2"] path with
              | .error detail => result := merge result (.error detail)
              | .ok observed => do
                  result := merge result (checkPeerExit "h2-tls-repeated-connections" observed.exitCode)
                  result := merge result (checkCleanCloseRead "h2-tls-repeated-connections" observed.closeRead)
                  let report := observed.report
                  let getReport (key expected : String) : Except String Unit :=
                    match (report.find? fun entry => entry.1 == key).map fun entry => entry.2 with
                    | none => .error s!"peer report missing {key}; report={reprStr report}"
                    | some actual =>
                        if actual == expected then .ok ()
                        else .error s!"peer {key}: expected {reprStr expected}, got {reprStr actual}"
                  result := merge result (getReport "handshake_ok" "1")
                  result := merge result (getReport "selected_alpn" "h2")
                  result := merge result (checkStatusBody s!"h2-tls-repeated-connections {path}" 200
                    (contractBodyForPath path) observed.response)
            pure result
          catch error =>
            pure (.error s!"peer interaction failed: {error}")
      let freedBefore ← ServerTlsContext.isReleased ctx
      let freeError ← tryFree ctx
      let freedAfter ← ServerTlsContext.isReleased ctx
      let secondFreeError ← tryFree ctx
      let freedAfterSecond ← ServerTlsContext.isReleased ctx
      let mut result := run.route
      result := merge result (match run.client with | .error detail => .error detail | .ok () => .ok ())
      result := merge result (← expectTlsFailures tlsFailures #[])
      result := merge result (← expectFailureObservations h2Failures #[
        .connection cleanCloseDetail, .connection cleanCloseDetail,
        .connection cleanCloseDetail])
      result := merge result
        (if freedBefore then .error "context was released before explicit free" else .ok ())
      result := merge result
        (match freeError with | none => .ok () | some detail => .error s!"free threw {detail}")
      result := merge result
        (if freedAfter then .ok () else .error "isReleased was false after first free")
      result := merge result
        (match secondFreeError with | none => .ok () | some detail => .error s!"second free threw {detail}")
      result := merge result
        (if freedAfterSecond then .ok () else .error "isReleased was false after second free")
      pure result

def rowH2cRouteControl (dir : String) : IO (Except String Unit) := do
  let _ := dir
  let register ← Std.Mutex.new (#[] : Array StreamRecord)
  let options : HttpServerLeanin.H2Options := {}
  let handler := contractHandler { register := register }
  let client : Nat → LeanIn.Task.EAsync IO.Error (Frame × Frame × WireResponse) :=
    fun port => do
      let peer ← PeerClient.connect port
      peer.sendHandshake Http.H2.clientSettings
      let first ← peer.nextFrame
      let second ← peer.nextFrame
      peer.sendFrames #[Http.H2.Codec.Settings.ackFrame]
      peer.sendFrames #[(requestSpec 1 "GET" "/alpha").frame true]
      let response ← readResponse peer 1
      peer.close
      pure (first, second, response)
  match ← withH2Route 1 handler options client with
  | .error error => pure (.error s!"the h2c route or client failed: {error}")
  | .ok (first, second, response) => do
      let mut result : Except String Unit := .ok ()
      result := merge result (checkServerSettingsFrame "h2c-route-control"
        ({} : H2InlineOptions) first)
      result := merge result (checkSettingsAckFrame "h2c-route-control" second)
      result := merge result (checkStatusBody "h2c-route-control" 200
        (contractBodyForPath "/alpha") response)
      pure result

/-! ## Fixtures cleanup and entry point -/

def runAll (reporter : Reporter) (peerPath dir : String) : IO Unit := do
  let rows : List (String × IO (Except String Unit)) := [
    ("h2-tls-preface-settings", rowPrefaceSettings peerPath dir),
    ("h2-tls-multiplexed-streams-distinct", rowMultiplexedStreams peerPath dir),
    ("h2-tls-flow-control-zero-window", rowZeroWindow peerPath dir),
    ("h2-tls-rst-stream-sibling", rowRstStreamSibling peerPath dir),
    ("h2-tls-peer-goaway", rowPeerGoAway peerPath dir),
    ("h2-tls-connection-failure-goaway", rowConnectionFailureGoAway peerPath dir),
    ("h2-tls-stream-failure-callback", rowStreamFailureCallback peerPath dir),
    ("h2-tls-alpn-h2-selected", rowAlpnH2Selected peerPath dir),
    ("h2-tls-alpn-absent-refused",
      handshakeRefusalRow "h2-tls-alpn-absent-refused" peerPath dir #["--no-alpn"]
        "tls1.3" "tls1.3" "120" (.handshake (.noCommonAlpn (some 120)))),
    ("h2-tls-alpn-no-overlap-refused",
      handshakeRefusalRow "h2-tls-alpn-no-overlap-refused" peerPath dir
        #["--alpn", "http/1.1"] "tls1.3" "tls1.3" "120"
        (.handshake (.noCommonAlpn (some 120)))),
    ("h2-tls-tls12-only-peer-refused",
      handshakeRefusalRow "h2-tls-tls12-only-peer-refused" peerPath dir
        #["--alpn", "h2"] "tls1.2" "tls1.2" "70"
        (.handshake (.refused .protocolVersion (some 70)))),
    ("h2-tls-prebind-nonh2-alpn-refused",
      prebindRefusalRow "h2-tls-prebind-nonh2-alpn-refused" dir
        (tlsConfig dir #["http/1.1"] .require)),
    ("h2-tls-prebind-allow-none-policy-refused",
      prebindRefusalRow "h2-tls-prebind-allow-none-policy-refused" dir
        (tlsConfig dir #["h2"] .allowNone)),
    ("h2-tls-prebind-released-context-refused", rowPrebindReleasedContext dir),
    ("h2-tls-handshake-failure-isolation",
      isolationRow "h2-tls-handshake-failure-isolation" peerPath dir
        #["--alpn", "h2", "--min-version", "tls1.2", "--max-version", "tls1.2"]
        "70" (.handshake (.refused .protocolVersion (some 70)))),
    ("h2-tls-alpn-failure-isolation",
      isolationRow "h2-tls-alpn-failure-isolation" peerPath dir #["--no-alpn"]
        "120" (.handshake (.noCommonAlpn (some 120)))),
    ("h2-tls-truncation-isolation", rowTruncationIsolation peerPath dir),
    ("h2-tls-shared-context-concurrent", rowSharedContextConcurrent peerPath dir),
    ("h2-tls-repeated-connections-context-free", rowRepeatedConnections peerPath dir),
    ("h2c-route-control", rowH2cRouteControl dir)
  ]
  for (label, action) in rows do
    try
      match ← action with
      | .ok () => reporter.pass label
      | .error detail => reporter.fail label detail
    catch error =>
      reporter.fail label s!"exception: {error}"

end ServerTlsH2Contract

open ServerTlsH2Contract

def parsePeerPath (args : List String) : Option String :=
  match args with
  | "--peer" :: path :: _ => some path
  | _ => none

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
      let dir := tmpBase ++ "/n238-server-tls-h2-" ++ toString pid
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
        if failed == 0 && passed == 20 then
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
