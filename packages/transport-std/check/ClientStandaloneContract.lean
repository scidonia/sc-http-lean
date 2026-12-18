/-
  Check: standalone-shaped `TransportStd.Client` contract over loopback.

  Actor: a library consumer holding a `TransportStd.Client.Config` and an `Http.Request`,
  together with a same-peer or check-owned loopback listener used as the external observation
  point and a post-run control connection that orders "no client connection" assertions.

  Boundary: public `TransportStd.Client.plan`, `TransportStd.Client.Client.new`,
  `TransportStd.Client.Client.newPerWorker`, `TransportStd.Client.Client.run` and
  `TransportStd.Client.Client.close`, over the `127.0.0.1` ephemeral-port listener of the tracked
  `packages/transport-std/peer/peer.c` (`length` and `normal` modes) and check-owned
  `Std.Async.TCP.Socket.Server` scripted listeners.

  Given: fixed structured destination and profile values, a tracked C peer compiled into a fresh
  temporary directory under this package's `.lake/build` and reaped, and check-owned listeners
  binding an ephemeral `127.0.0.1` port before the client connects. No wall-clock read, sleep,
  timer, public network or TLS is used.

  When: compare the pure negotiation plans and construction refusals; run request exchanges over
  loopback; read the peer's `ACCEPT`/`REQUEST`/`BYTES`/`DONE` rows and the listener's recorded
  request heads; drive a control request on the observation listener after a refusal; close the
  client and run again.

  Then:
    - CL1: pure plans match the declared values; `.http2` (HTTPS and cleartext) and `.http3`
      constructions return typed `protocolRefused` without a socket, and the same peer instance
      then serves exactly one allowed `.http1` control request, with a clean settle and exit 0.
    - CL2: the `RequestBuilder` request over a profile with default headers, bearer auth and
      overrides reaches the peer with the exact request line and `Host`, the profile default, one
      auth `Authorization`, the case-insensitively replaced override carrying the request value
      only, the profile-only and request-only headers, status 200 and a clean settle.
    - CL3: a same-origin `/start` → `/final` redirect is followed on the listener with the two
      request heads in order, each carrying the profile default and a fresh per-hop signature
      whose context is `(attempt=1, hop=0, timestampMs=1234)` then
      `(attempt=1, hop=1, timestampMs=1234)` without hop-0 accumulation, final status 200.
    - CL4: a cross-origin redirect is refused typed before any foreign connection or write,
      as `Error.foreignOrigin` with no signer and `SignerFailure.wrongDestination` with a signer
      bound to origin A; the bound signer ran for the initial hop, listener A saw exactly one
      `/start`, and listener B observes only the post-refusal `/control` connection.
    - CL5: two concurrent `run` calls over one client use one check-owned persistent listener
      connection, both return status 200, the listener records one client connection carrying both
      request paths `/first` and `/second` in either order (two client heads), `close` twice
      returns `none`, and a later `run` returns `Error.closed` before any connection or write; a
      post-run `/control` connection is the second accept, total heads are the two client heads
      plus `/control`, and the client connection closes cleanly with no further bytes.
    - CL6: a 5-byte `normal` peer response is refused at bound 4 with the exact typed
      `TransportStd.Error.protocolFailed (.wire (.bodyTooLarge 4))` and returns status 200 with
      the exact 5-byte body at bound 5; both peers exit 0 and are reaped.
    - CL7: a refusing `RequestSigner` and a refusing profile `Signer` each return
      `Failure.signer (.refused "refused")` before any transport call; each listener observes only
      the post-run `/control` connection.
    - CL8: `Client.newPerWorker` returns `.perWorkerUnsupported` with no `Client` value, and the
      listener observes only the post-call `/control` connection.
    - CL9: an `ftp` request returns `Error.unresolvedDestination` and a request at origin B while
      the destination is origin A returns `Error.foreignOrigin` before any socket; listener B
      observes only the post-run `/control` connection.
    - CL10: with retry policy `maxAttempts := 2`, a first connection that reads the request head
      and closes without a response is replayed on a second connection when the signer's
      `allowRetry` is true (two client requests with signatures `attempt-1/hop-0` then
      `attempt-2/hop-0`, final 200 with body), and is not replayed when `allowRetry` is false
      (one client request, the typed `Failure.transport`, then only the post-run `/control`
      connection); both settle cleanly.
    - CL11: a successful `Client.new` opens no socket (post-construction `/control` is the only
      connection), and the first `Client.run` opens exactly one client connection carrying the
      request; both settle cleanly.

  Each row prints one `PASS <id>: <summary>` or `FAIL <id>: <details>` line; any failed assertion
  makes the process exit nonzero. Run from the repository root:
    lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneContract.lean
  (through the flake: `nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneContract.lean'`).
-/
import Std.Async
import Http.Client.Config
import Http.Client.Profile
import Http.Client.Request
import Http.Client.Signer
import Http.Session
import Http.Value
import TransportStd.Client
import TransportStd.Error

open Http
open Http.Client

namespace ClientStandaloneCheck

/-! ## Reporting -/

abbrev Failures := IO.Ref (Array String)

def fail (failures : Failures) (label detail : String) : IO Unit :=
  failures.modify fun recorded => recorded.push s!"{label}: {detail}"

def checkTrue (failures : Failures) (label : String) (condition : Bool) : IO Bool :=
  if condition then
    pure true
  else do
    fail failures label "the condition was false"
    pure false

def checkEq {α : Type} (failures : Failures) (label : String)
    (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then
    pure true
  else do
    fail failures label s!"expected {repr expected}, got {repr actual}"
    pure false

def checkBytesEq (failures : Failures) (label : String)
    (expected actual : ByteArray) : IO Bool :=
  if expected == actual then
    pure true
  else do
    fail failures label
      s!"expected {expected.size} body octets, got {actual.size} body octets"
    pure false

def runRow (id summary : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← IO.mkRef (#[] : Array String)
  let ok ←
    try
      body failures
    catch error => do
      fail failures "the row completes" (toString error)
      pure false
  let recorded ← failures.get
  if ok && recorded.isEmpty then do
    IO.println s!"PASS {id}: {summary}"
    pure true
  else do
    let detail :=
      if recorded.isEmpty then "the row reported a failure"
      else String.intercalate "; " recorded.toList
    IO.println s!"FAIL {id}: {detail}"
    pure false

/-! ## Shared values and configuration helpers -/

def caps (http1 : Bool) : Http.Protocol.Capabilities := { http1 }

def planValue (selected : Http.Protocol.Selected) (security : Http.Protocol.Security)
    (alpn : Array String := #[]) (cleartextH2 : Option Http.Protocol.H2Cleartext := none)
    (fallback : Option Http.Protocol.Selected := none) : Http.Protocol.Plan :=
  { selected, security, alpn, cleartextH2, fallback }

def urlOf (scheme host path : String) (port : Option Nat := none) : Url :=
  { scheme, host, port, path }

def requestFor (scheme host path : String) (port : Option Nat := none) : Request :=
  { method := .get, url := { scheme, host, port, path } }

def loopbackAddress (port : UInt16) : Std.Net.SocketAddress :=
  .v4 { addr := Std.Net.IPv4Addr.ofParts 127 0 0 1, port }

def originOf (url : Url) : IO Http.Client.Origin := do
  match Http.Client.Origin.ofUrl? url with
  | some origin => pure origin
  | none => throw (IO.userError s!"no canonical origin for {url.render}")

def destinationFor (url : Url) (protocol : Http.Protocol.Preference := .negotiate)
    (redirectLimits : Http.Policy.Redirect.Limits := {})
    (maxBodyBytes : Nat := Http.Wire.defaultMaxBodyBytes) :
    IO Http.Client.DestinationConfig := do
  match Http.Client.DestinationConfig.ofUrl? url with
  | some destination =>
      pure { destination with
        protocol := protocol
        redirectLimits := redirectLimits
        maxBodyBytes := maxBodyBytes }
  | none => throw (IO.userError s!"no destination for {url.render}")

def headerOf (name value : String) : IO Header := do
  match Header.of? name value with
  | .ok header => pure header
  | .error error => throw (IO.userError s!"header {name} refused: {reprStr error}")

def clientConfig (destination : Http.Client.DestinationConfig)
    (profile : Option Http.Client.Profile := none)
    (signer : Option Http.Client.RequestSigner := none)
    (now : IO Nat := pure 0) : TransportStd.Client.Config :=
  { destination := destination, profile := profile, signer := signer, now := now }

def newClient (config : TransportStd.Client.Config) : IO TransportStd.Client.Client := do
  match ← TransportStd.Client.Client.new config with
  | .ok client => pure client
  | .error error => throw (IO.userError s!"Client.new refused: {reprStr error}")

def checkPlanEq (failures : Failures) (label : String)
    (expected actual : Except Http.Protocol.Refusal Http.Protocol.Plan) : IO Bool :=
  match expected, actual with
  | .ok expectedPlan, .ok actualPlan =>
      checkEq failures label expectedPlan actualPlan
  | .error expectedRefusal, .error actualRefusal =>
      checkEq failures label expectedRefusal actualRefusal
  | _, _ => do
      fail failures label s!"expected {repr expected}, got {repr actual}"
      pure false

abbrev ClientFailure := Http.Session.Failure TransportStd.Client.Error

def expectRunOk (failures : Failures) (label : String)
    (result : Except ClientFailure Response) : IO (Option Response) := do
  match result with
  | .ok response => pure (some response)
  | .error failure => do
      fail failures label s!"expected a response, got {repr failure}"
      pure none

def checkRunError (failures : Failures) (label : String)
    (expected : ClientFailure)
    (result : Except ClientFailure Response) : IO Bool := do
  match result with
  | .error actual =>
      if actual == expected then pure true
      else do
        fail failures label s!"expected {repr expected}, got {repr actual}"
        pure false
  | .ok response => do
      fail failures label
        s!"expected {repr expected}, got response status {response.status.code}"
      pure false

def checkProtocolRefusal (failures : Failures) (label : String)
    (expected : Http.Protocol.Refusal)
    (result : Except TransportStd.Client.Error TransportStd.Client.Client) : IO Bool := do
  match result with
  | .error (.protocolRefused refusal) =>
      checkEq failures label expected refusal
  | .error other => do
      fail failures label s!"expected protocolRefused, got {repr other}"
      pure false
  | .ok client => do
      let _ ← TransportStd.Client.Client.close client
      fail failures label "expected protocolRefused, got a client value"
      pure false

/-! ## Loopback peer compilation, spawning and structured report -/

abbrev PeerChild :=
  IO.Process.Child { stdin := .null, stdout := .piped, stderr := .inherit }

def readLineFrom (handle : IO.FS.Handle) (limit : Nat) : IO String := do
  let mut bytes : Array UInt8 := #[]
  let mut go := true
  while go && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      go := false
    else if chunk.get! 0 == 10 then
      go := false
    else
      bytes := bytes.push (chunk.get! 0)
  pure (String.fromUTF8? (ByteArray.mk bytes) |>.getD "")

def readPort (stdout : IO.FS.Handle) : IO Nat := do
  let text := (← readLineFrom stdout 128).trimAscii.toString
  match (if text.startsWith "PORT " then
          (text.drop 5).toString.toNat?
         else none) with
  | some port =>
      if port == 0 then
        throw (IO.userError s!"the peer reported port zero: {reprStr text}")
      else pure port
  | none =>
      throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")

structure PeerBuild where
  executable : System.FilePath
  buildDir : System.FilePath

def locatePackageDir : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd,
    cwd / "packages" / "transport-std",
    cwd / ".." / ".." / "packages" / "transport-std"]
  let mut found : Option System.FilePath := none
  for candidate in candidates do
    if (← System.FilePath.pathExists (candidate / "peer" / "peer.c")) then
      if found.isNone then
        found := some candidate
  match found with
  | some directory => pure directory
  | none =>
      throw (IO.userError
        s!"the peer source was not found from {cwd}; run this check from the package directory, the checkout root, or tests/suite")

def removeBuildDir (failures : Failures) (directory : System.FilePath) : IO Unit := do
  try
    IO.FS.removeDirAll directory
  catch error =>
    fail failures "the peer build directory cleanup"
      s!"{directory} could not be removed: {error}"

def createBuildDir (packageDir : System.FilePath) (index : Nat) : IO System.FilePath := do
  let parent := packageDir / ".lake" / "build" / "client-standalone-contract"
  IO.FS.createDirAll parent
  let pid ← IO.Process.getPID
  let mut attempt := index * 1000
  while attempt < (index + 1) * 1000 do
    let candidate := parent / s!"peer-{pid}-{attempt}"
    if ← System.FilePath.pathExists candidate then
      attempt := attempt + 1
    else
      IO.FS.createDir candidate
      return candidate
  throw (IO.userError s!"could not create a peer build directory under {parent}")

def buildPeer (failures : Failures) (index : Nat) : IO (Option PeerBuild) := do
  let packageDir ← locatePackageDir
  let source := packageDir / "peer" / "peer.c"
  if !(← System.FilePath.pathExists source) then do
    fail failures "the peer source" s!"{source} does not exist"
    return none
  let buildDir? ←
    try pure (some (← createBuildDir packageDir index))
    catch error => do
      fail failures "the peer build directory" (toString error)
      pure none
  match buildDir? with
  | none => pure none
  | some buildDir => do
      let executable := buildDir / "peer"
      let compiled? ←
        try
          pure (some (← IO.Process.output {
            cmd := "cc"
            args := #["-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
              "-o", executable.toString, source.toString] }))
        catch error => do
          removeBuildDir failures buildDir
          fail failures "the peer build" s!"cc could not be started: {error}"
          pure none
      match compiled? with
      | none => pure none
      | some compiled =>
          if compiled.exitCode != 0 then do
            removeBuildDir failures buildDir
            fail failures "the peer build"
              s!"cc failed to build the peer: {compiled.stderr.trimAscii.toString}"
            pure none
          else pure (some { executable, buildDir })

def stopChild (failures : Failures) (label : String)
    {stdio : IO.Process.StdioConfig} (child : IO.Process.Child stdio) : IO Unit := do
  let tryWaitOnce : IO (Option UInt32) :=
    try child.tryWait catch _ => pure none
  match ← tryWaitOnce with
  | some _ => pure ()
  | none => do
      try
        child.kill
      catch error => do
        match ← tryWaitOnce with
        | some _ => return ()
        | none => do
            fail failures label s!"the kill failed with no confirmed exit: {error}"
            return ()
      try
        let _ ← child.wait
        pure ()
      catch error => do
        match ← tryWaitOnce with
        | some _ => pure ()
        | none => fail failures label s!"the reap failed with no confirmed exit: {error}"

structure RequestHead where
  requestLine : String
  fields : Array (String × String)

def parseField (line : String) : Except String (String × String) :=
  match line.splitOn ":" with
  | name :: rest =>
    match rest with
    | _ :: _ =>
      let name := name.trimAscii.toString
      if name.isEmpty then
        .error "a field line has an empty name"
      else
        .ok (name, (String.intercalate ":" rest).trimAscii.toString)
    | [] => .error s!"the field line {reprStr line} has no colon"
  | [] => .error "a field line is empty"

def parseRequestHead (bytes : ByteArray) : Except String RequestHead := do
  let text ←
    match String.fromUTF8? bytes with
    | some text => pure text
    | none => throw "the reported request head is not UTF-8"
  let head ←
    match text.splitOn "\r\n\r\n" with
    | [head, ""] => pure head
    | _ => throw "the reported request head does not end with the empty line"
  match head.splitOn "\r\n" with
  | [] => throw "the reported request head is empty"
  | requestLine :: fieldLines =>
    if requestLine.isEmpty then
      throw "the reported request head has an empty request line"
    else
      return {
        requestLine
        fields := (← fieldLines.mapM parseField).toArray }

def fieldValues (head : RequestHead) (name : String) : Array String :=
  head.fields.filterMap fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def pathOfRequestLine (line : String) : Except String String :=
  match line.splitOn " " with
  | [method, path, version] =>
      if method == "GET" && version == "HTTP/1.1" then .ok path
      else .error s!"unexpected request line {reprStr line}"
  | _ => .error s!"unexpected request line {reprStr line}"

structure PeerRequest where
  accept : Nat
  ordinal : Nat
  head : ByteArray

structure PeerReport where
  accepts : Array Nat
  requests : Array PeerRequest
  bytes : Array (Nat × Nat)
  doneRows : Nat

inductive PeerRow where
  | accept (id : Nat)
  | request (request : PeerRequest)
  | bytes (accept : Nat) (count : Nat)
  | done
  | malformed (row : String)

def hexNibble? (character : Char) : Option Nat :=
  if '0' ≤ character && character ≤ '9' then
    some (character.toNat - '0'.toNat)
  else if 'a' ≤ character && character ≤ 'f' then
    some (10 + character.toNat - 'a'.toNat)
  else if 'A' ≤ character && character ≤ 'F' then
    some (10 + character.toNat - 'A'.toNat)
  else
    none

def parseHex (text : String) : Option ByteArray :=
  let rec go : List Char → Array UInt8 → Option (Array UInt8)
    | [], bytes => some bytes
    | high :: low :: rest, bytes =>
        match hexNibble? high, hexNibble? low with
        | some high, some low => go rest (bytes.push (UInt8.ofNat (high * 16 + low)))
        | _, _ => none
    | _, _ => none
  (go text.toList #[]).map ByteArray.mk

def parsePeerRow (row : String) : PeerRow :=
  match row.splitOn " " with
  | ["ACCEPT", id] =>
      match id.toNat? with
      | some id => .accept id
      | none => .malformed row
  | ["REQUEST", accept, ordinal, byteCount, hex] =>
      match accept.toNat?, ordinal.toNat?, byteCount.toNat?, parseHex hex with
      | some accept, some ordinal, some byteCount, some head =>
          if head.size == byteCount && !head.isEmpty then
            .request { accept, ordinal, head }
          else
            .malformed row
      | _, _, _, _ => .malformed row
  | ["BYTES", accept, count] =>
      match accept.toNat?, count.toNat? with
      | some accept, some count => .bytes accept count
      | _, _ => .malformed row
  | ["DONE"] => .done
  | _ => .malformed row

def parseReport (rows : Array String) : PeerReport × Array String :=
  let parsed := rows.map parsePeerRow
  let accepts := parsed.filterMap fun row =>
    match row with
    | .accept id => some id
    | _ => none
  let requests := parsed.filterMap fun row =>
    match row with
    | .request request => some request
    | _ => none
  let bytes := parsed.filterMap fun row =>
    match row with
    | .bytes accept count => some (accept, count)
    | _ => none
  let doneRows := parsed.foldl (fun count row =>
    match row with
    | .done => count + 1
    | _ => count) 0
  let malformed := rows.filter fun row =>
    match parsePeerRow row with
    | .malformed _ => true
    | _ => false
  ({ accepts, requests, bytes, doneRows }, malformed)

def runSpawnedPeer (failures : Failures) (build : PeerBuild) (mode : String)
    (action : Nat → IO Bool) :
    IO (Option (Nat × PeerReport × Array String × UInt32)) := do
  let spawned? ←
    try
      pure (some (← IO.Process.spawn {
        cmd := build.executable.toString
        args := #[mode]
        stdin := .null
        stdout := .piped
        stderr := .inherit }))
    catch error => do
      fail failures "the peer start" (toString error)
      pure none
  match spawned? with
  | none => pure none
  | some child => do
      let stdout := child.stdout
      let portOutcome : Except IO.Error Nat ←
        try pure (.ok (← readPort stdout))
        catch error => pure (.error error)
      match portOutcome with
      | .error error => do
          fail failures "the peer port line" (toString error)
          stopChild failures "the peer cleanup" child
          pure none
      | .ok port => do
          let actionOutcome : Except IO.Error Bool ←
            try pure (.ok (← action port))
            catch error => pure (.error error)
          match actionOutcome with
          | .error error => do
              fail failures "the row completes" (toString error)
              stopChild failures "the peer cleanup" child
              pure none
          | .ok false => do
              stopChild failures "the peer cleanup" child
              pure none
          | .ok true => do
              let finished ←
                try
                  let text ← stdout.readToEnd
                  let exitCode ← child.wait
                  let rows := ((text.splitOn "\n").filter fun row => !row.isEmpty).toArray
                  let (report, malformed) := parseReport rows
                  pure (some (report, malformed, exitCode))
                catch _ => pure none
              match finished with
              | some result =>
                  let (report, malformed, exitCode) := result
                  pure (some (port, report, malformed, exitCode))
              | none => do
                  fail failures "the peer report" "the peer report could not be read"
                  stopChild failures "the peer cleanup" child
                  pure none

def withPeer (failures : Failures) (index : Nat) (mode : String)
    (action : Nat → IO Bool) :
    IO (Option (Nat × PeerReport × Array String × UInt32)) := do
  match ← buildPeer failures index with
  | none => pure none
  | some build => do
      let result ←
        try runSpawnedPeer failures build mode action
        catch error => do
          fail failures "the peer run" (toString error)
          pure none
      removeBuildDir failures build.buildDir
      pure result

def peerHead (failures : Failures) (label : String) (request : PeerRequest) :
    IO (Option RequestHead) := do
  match parseRequestHead request.head with
  | .ok head => pure (some head)
  | .error error => do
      fail failures label error
      pure none

def checkPeerCommon (failures : Failures) (label : String)
    (exitCode : UInt32) (malformed : Array String) : IO Bool := do
  let exited ← checkEq failures s!"{label}: peer exit" (0 : UInt32) exitCode
  let rows ← checkTrue failures s!"{label}: report rows" malformed.isEmpty
  pure (exited && rows)

/-! ## Check-owned loopback listener -/

def readHeadFrom (client : Std.Async.TCP.Socket.Client) : IO ByteArray := do
  let mut bytes : Array UInt8 := #[]
  let mut done := false
  while !done do
    if bytes.size ≥ 65536 then
      throw (IO.userError "the listener request head exceeded its bound")
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 1) with
    | none => throw (IO.userError "the connection ended before a complete request head")
    | some chunk =>
        for byte in chunk do
          bytes := bytes.push byte
        let n := bytes.size
        if n ≥ 4 && bytes[n - 4]? == some (13 : UInt8)
            && bytes[n - 3]? == some (10 : UInt8)
            && bytes[n - 2]? == some (13 : UInt8)
            && bytes[n - 1]? == some (10 : UInt8) then
          done := true
  pure (ByteArray.mk bytes)

structure Listener where
  port : Nat
  accepts : IO.Ref Nat
  heads : IO.Ref (Array ByteArray)
  task : Task (Except IO.Error Unit)

def startScriptListener (responses : Array ByteArray) : IO Listener := do
  let server ← Std.Async.TCP.Socket.Server.mk
  Std.Async.TCP.Socket.Server.bind server (loopbackAddress 0)
  Std.Async.TCP.Socket.Server.listen server 8
  let bound ← Std.Async.TCP.Socket.Server.getSockName server
  let port :=
    match bound with
    | .v4 address => address.port.toNat
    | .v6 _ => 0
  if port == 0 then
    throw (IO.userError "the listener bound a non-IPv4 or port-zero address")
  let accepts ← IO.mkRef (0 : Nat)
  let heads ← IO.mkRef (#[] : Array ByteArray)
  let task ← IO.asTask (do
      let client ← Std.Async.Async.block server.accept
      accepts.modify fun count => count + 1
      for response in responses do
        let head ← readHeadFrom client
        heads.modify fun recorded => recorded.push head
        Std.Async.Async.block (client.sendAll #[response])
      Std.Async.Async.block client.shutdown)
    _root_.Task.Priority.dedicated
  pure { port, accepts, heads, task }

def awaitListener (failures : Failures) (label : String) (listener : Listener) :
    IO Bool := do
  match ← IO.wait listener.task with
  | .ok () => pure true
  | .error error => do
      fail failures label (toString error)
      pure false

def controlRequest (port : Nat) : IO Unit := do
  let client ← Std.Async.TCP.Socket.Client.mk
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.connect client
    (loopbackAddress (UInt16.ofNat port)))
  let request := String.toUTF8
    s!"GET /control HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.sendAll client #[request])
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)
  let mut done := false
  while !done do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 4096) with
    | none => done := true
    | some _ => pure ()

def listenerHead (failures : Failures) (label : String) (listener : Listener)
    (index : Nat) : IO (Option RequestHead) := do
  let heads ← listener.heads.get
  match heads[index]? with
  | none => do
      fail failures label s!"expected at least {index + 1} request heads, got {heads.size}"
      pure none
  | some bytes =>
      match parseRequestHead bytes with
      | .ok head => pure (some head)
      | .error error => do
          fail failures label error
          pure none

def checkOnlyControlObservation (failures : Failures) (label : String)
    (listener : Listener) : IO Bool := do
  let accepts ← listener.accepts.get
  let heads ← listener.heads.get
  let acceptsOk ← checkEq failures s!"{label}: accepted connections" 1 accepts
  let headsOk ← checkEq failures s!"{label}: request head count" 1 heads.size
  let controlOk ← match ← listenerHead failures label listener 0 with
    | none => pure false
    | some head => do
        let lineOk ← checkEq failures s!"{label}: control request line"
          "GET /control HTTP/1.1" head.requestLine
        pure lineOk
  pure (acceptsOk && headsOk && controlOk)

def controlResponse : ByteArray :=
  String.toUTF8
    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"

def response302 (location : String) : ByteArray :=
  String.toUTF8
    s!"HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n"

def response200 : ByteArray :=
  String.toUTF8 "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"

def response200Body : ByteArray :=
  String.toUTF8 "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"

def startListenerServer : IO (Std.Async.TCP.Socket.Server × Nat) := do
  let server ← Std.Async.TCP.Socket.Server.mk
  Std.Async.TCP.Socket.Server.bind server (loopbackAddress 0)
  Std.Async.TCP.Socket.Server.listen server 8
  let bound ← Std.Async.TCP.Socket.Server.getSockName server
  let port :=
    match bound with
    | .v4 address => address.port.toNat
    | .v6 _ => 0
  if port == 0 then
    throw (IO.userError "the persistent listener bound a non-IPv4 or port-zero address")
  pure (server, port)

def readHeadOrEof (client : Std.Async.TCP.Socket.Client) : IO (Option ByteArray) := do
  let mut bytes : Array UInt8 := #[]
  let mut done := false
  while !done do
    if bytes.size ≥ 65536 then
      throw (IO.userError "the listener request head exceeded its bound")
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 1) with
    | none =>
        if bytes.isEmpty then
          return none
        else
          throw (IO.userError "the connection ended before a complete request head")
    | some chunk =>
        for byte in chunk do
          bytes := bytes.push byte
        let n := bytes.size
        if n ≥ 4 && bytes[n - 4]? == some (13 : UInt8)
            && bytes[n - 3]? == some (10 : UInt8)
            && bytes[n - 2]? == some (13 : UInt8)
            && bytes[n - 1]? == some (10 : UInt8) then
          done := true
  pure (some (ByteArray.mk bytes))

def shutdownSocket (client : Std.Async.TCP.Socket.Client) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)

def sendBytesTo (client : Std.Async.TCP.Socket.Client) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.sendAll client #[bytes])

def awaitTask (failures : Failures) (label : String) (task : Task (Except IO.Error Unit)) :
    IO Bool := do
  match ← IO.wait task with
  | .ok () => pure true
  | .error error => do
      fail failures label (toString error)
      pure false

def entryHead (failures : Failures) (label : String)
    (entries : Array (Nat × ByteArray)) (index : Nat) :
    IO (Option (Nat × RequestHead)) := do
  match entries[index]? with
  | none => do
      fail failures label s!"expected at least {index + 1} request heads, got {entries.size}"
      pure none
  | some (accept, bytes) =>
      match parseRequestHead bytes with
      | .ok head => pure (some (accept, head))
      | .error error => do
          fail failures label error
          pure none

/-! ## CL1: negotiation plan and refusal before socket, with same-peer control -/

def checkCL1 (failures : Failures) : IO Bool := do
  let httpUrl := urlOf "http" "example.test" "/"
  let httpsUrl := urlOf "https" "example.test" "/"
  let clearPlan := planValue .http1 .cleartext #[] none none
  let tlsPlan := planValue .http1 .tls #["http/1.1"] none none
  let pureChecks : Array Bool ← (#[
    checkEq failures "capabilities"
      (caps true) TransportStd.Client.capabilities,
    do
      let config := clientConfig (← destinationFor httpUrl .negotiate)
      checkPlanEq failures "plan cleartext negotiate" (.ok clearPlan)
        (TransportStd.Client.plan config),
    do
      let config := clientConfig (← destinationFor httpsUrl .negotiate)
      checkPlanEq failures "plan https negotiate" (.ok tlsPlan)
        (TransportStd.Client.plan config),
    do
      let config := clientConfig (← destinationFor httpsUrl .http1)
      checkPlanEq failures "plan https http1" (.ok tlsPlan)
        (TransportStd.Client.plan config),
    do
      let config := clientConfig (← destinationFor httpsUrl .http2)
      checkPlanEq failures "plan https http2 refused"
        (.error (.unsupported .http2 .tls))
        (TransportStd.Client.plan config),
    do
      let config := clientConfig (← destinationFor httpUrl .http2)
      checkPlanEq failures "plan cleartext http2 refused"
        (.error (.unsupported .http2 .cleartext))
        (TransportStd.Client.plan config),
    do
      let config := clientConfig (← destinationFor httpsUrl .http3)
      checkPlanEq failures "plan https http3 refused"
        (.error (.reserved .http3))
        (TransportStd.Client.plan config),
    do
      let config := clientConfig (← destinationFor httpUrl .http3)
      checkPlanEq failures "plan cleartext http3 refused"
        (.error (.reserved .http3))
        (TransportStd.Client.plan config)
  ]).mapM fun assertion => assertion
  let pureOk := pureChecks.all fun result => result
  let peerResult? ← withPeer failures 0 "length" fun port => do
    let refusedChecks : Array Bool ← (#[
      do
        let config := clientConfig
          (← destinationFor (urlOf "http" "127.0.0.1" "/http2-refused" (some port)) .http2)
        checkProtocolRefusal failures "new http2 cleartext"
          (.unsupported .http2 .cleartext)
          (← TransportStd.Client.Client.new config),
      do
        let config := clientConfig
          (← destinationFor (urlOf "https" "127.0.0.1" "/http2-tls-refused" (some port)) .http2)
        checkProtocolRefusal failures "new http2 tls"
          (.unsupported .http2 .tls)
          (← TransportStd.Client.Client.new config),
      do
        let config := clientConfig
          (← destinationFor (urlOf "http" "127.0.0.1" "/http3-refused" (some port)) .http3)
        checkProtocolRefusal failures "new http3"
          (.reserved .http3)
          (← TransportStd.Client.Client.new config)
    ]).mapM fun assertion => assertion
    if !(refusedChecks.all fun result => result) then
      pure false
    else do
      let hello := requestFor "http" "127.0.0.1" "/control" (some port)
      let config := clientConfig
        (← destinationFor (urlOf "http" "127.0.0.1" "/control" (some port)) .http1)
      let client ← newClient config
      let result ← TransportStd.Client.Client.run client hello
      let _ ← TransportStd.Client.Client.close client
      match ← expectRunOk failures "control run" result with
      | none => pure false
      | some response =>
          checkEq failures "control status" 200 response.status.code
  match peerResult? with
  | none => pure false
  | some (port, report, malformed, exitCode) => do
      let common ← checkPeerCommon failures "CL1" exitCode malformed
      let settled ← checkEq failures "CL1: DONE rows" 1 report.doneRows
      let accepted ← checkEq failures "CL1: accepted carriers" #[1] report.accepts
      let bindings ← checkEq failures "CL1: request bindings"
        #[(1, 1)] (report.requests.map fun request => (request.accept, request.ordinal))
      let requestOk ← match report.requests with
        | #[request] =>
            match ← peerHead failures "CL1: reported request head" request with
            | none => pure false
            | some head => do
                let lineOk ← checkEq failures "CL1: request line"
                  "GET /control HTTP/1.1" head.requestLine
                let hostOk ← checkEq failures "CL1: Host field"
                  #[s!"127.0.0.1:{port}"] (fieldValues head "host")
                let bytesOk ← checkEq failures "CL1: byte rows"
                  #[(1, request.head.size)] report.bytes
                pure (lineOk && hostOk && bytesOk)
        | _ => do
            fail failures "CL1: request count"
              s!"expected one reported request, got {report.requests.size}"
            pure false
      pure (pureOk && common && settled && accepted && bindings && requestOk)

/-! ## CL2: defaults, profile auth/overrides and request override merge -/

def checkCL2 (failures : Failures) : IO Bool := do
  let peerResult? ← withPeer failures 1 "length" fun port => do
    let url := urlOf "http" "127.0.0.1" "/profile" (some port)
    let defaultHeader ← headerOf "X-Default" "default-value"
    let profileOverride ← headerOf "X-Override" "profile-loses"
    let profileOnly ← headerOf "X-Profile-Only" "kept"
    let profile : Http.Client.Profile := {
      defaultHeaders := #[defaultHeader]
      auth := some (.bearer "profile-token")
      overrides := #[profileOverride, profileOnly] }
    let builder0 := (Http.Client.RequestBuilder.new url).withMethod .get
    let builder ←
      match builder0.withHeader? "x-override" "request-wins" with
      | .ok next => pure next
      | .error error => throw (IO.userError s!"request header refused: {reprStr error}")
    let builder ←
      match builder.withHeader? "X-Request-Only" "request-only-value" with
      | .ok next => pure next
      | .error error => throw (IO.userError s!"request header refused: {reprStr error}")
    let request := builder.build
    let config := clientConfig
      (← destinationFor url .negotiate) (profile := some profile)
    let client ← newClient config
    let result ← TransportStd.Client.Client.run client request
    let _ ← TransportStd.Client.Client.close client
    match ← expectRunOk failures "profile run" result with
    | none => pure false
    | some response =>
        checkEq failures "profile response status" 200 response.status.code
  match peerResult? with
  | none => pure false
  | some (port, report, malformed, exitCode) => do
      let common ← checkPeerCommon failures "CL2" exitCode malformed
      let settled ← checkEq failures "CL2: DONE rows" 1 report.doneRows
      let accepted ← checkEq failures "CL2: accepted carriers" #[1] report.accepts
      let bindings ← checkEq failures "CL2: request bindings"
        #[(1, 1)] (report.requests.map fun request => (request.accept, request.ordinal))
      let requestOk ← match report.requests with
        | #[request] =>
            match ← peerHead failures "CL2: reported request head" request with
            | none => pure false
            | some head => do
                let lineOk ← checkEq failures "CL2: request line"
                  "GET /profile HTTP/1.1" head.requestLine
                let hostOk ← checkEq failures "CL2: Host field"
                  #[s!"127.0.0.1:{port}"] (fieldValues head "host")
                let defaultOk ← checkEq failures "CL2: profile default"
                  #["default-value"] (fieldValues head "x-default")
                let authOk ← checkEq failures "CL2: profile auth"
                  #["Bearer profile-token"] (fieldValues head "authorization")
                let overrideOk ← checkEq failures "CL2: request override"
                  #["request-wins"] (fieldValues head "x-override")
                let profileOnlyOk ← checkEq failures "CL2: profile-only header"
                  #["kept"] (fieldValues head "x-profile-only")
                let requestOnlyOk ← checkEq failures "CL2: request-only header"
                  #["request-only-value"] (fieldValues head "x-request-only")
                let bytesOk ← checkEq failures "CL2: byte rows"
                  #[(1, request.head.size)] report.bytes
                pure (lineOk && hostOk && defaultOk && authOk && overrideOk
                  && profileOnlyOk && requestOnlyOk && bytesOk)
        | _ => do
            fail failures "CL2: request count"
              s!"expected one reported request, got {report.requests.size}"
            pure false
      pure (common && settled && accepted && bindings && requestOk)

/-! ## CL3: same-origin redirect with per-hop signer context and headers -/

def checkCL3 (failures : Failures) : IO Bool := do
  let listener ← startScriptListener #[response302 "/final", response200]
  let url := urlOf "http" "127.0.0.1" "/start" (some listener.port)
  let origin ← originOf url
  let profileDefault ← headerOf "X-Profile" "profile-default"
  let profile : Http.Client.Profile := { defaultHeaders := #[profileDefault] }
  let signer : Http.Client.RequestSigner := {
    destination := .bound origin
    allowRetry := false
    sign := fun context _ =>
      let value :=
        s!"hop-{context.hop}-attempt-{context.attempt}-ts-{context.timestampMs}"
      match Header.of? "X-Signature" value with
      | .ok header => .ok #[header]
      | .error _ => .error "signature header refused" }
  let destination ← destinationFor url .negotiate
    { maxRedirects := 1 }
  let config := clientConfig destination (profile := some profile)
    (signer := some signer) (now := pure 1234)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client (requestFor "http" "127.0.0.1" "/start" (some listener.port))
  let responseOk ← match ← expectRunOk failures "redirect run" result with
    | none => pure false
    | some response => checkEq failures "redirect final status" 200 response.status.code
  let listenerOk ← awaitListener failures "CL3: listener" listener
  let heads ← listener.heads.get
  let countOk ← checkEq failures "CL3: request head count" 2 heads.size
  let firstOk ← match ← listenerHead failures "CL3: first head" listener 0 with
    | none => pure false
    | some head => do
        let lineOk ← checkEq failures "CL3: first request line"
          "GET /start HTTP/1.1" head.requestLine
        let profileOk ← checkEq failures "CL3: first profile default"
          #["profile-default"] (fieldValues head "x-profile")
        let signatureOk ← checkEq failures "CL3: first signature"
          #["hop-0-attempt-1-ts-1234"] (fieldValues head "x-signature")
        pure (lineOk && profileOk && signatureOk)
  let secondOk ← match ← listenerHead failures "CL3: second head" listener 1 with
    | none => pure false
    | some head => do
        let lineOk ← checkEq failures "CL3: second request line"
          "GET /final HTTP/1.1" head.requestLine
        let profileOk ← checkEq failures "CL3: second profile default"
          #["profile-default"] (fieldValues head "x-profile")
        let signatureOk ← checkEq failures "CL3: second signature"
          #["hop-1-attempt-1-ts-1234"] (fieldValues head "x-signature")
        pure (lineOk && profileOk && signatureOk)
  let _ ← TransportStd.Client.Client.close client
  pure (responseOk && listenerOk && countOk && firstOk && secondOk)

/-! ## CL4: cross-origin redirect refused typed before foreign connect/write -/

def crossOriginSubcase (failures : Failures) (label : String)
    (useSigner : Bool) : IO Bool := do
  let listenerB ← startScriptListener #[controlResponse]
  let portB := listenerB.port
  let foreignTarget := s!"http://127.0.0.1:{portB}/final"
  let listenerA ← startScriptListener #[response302 foreignTarget]
  let portA := listenerA.port
  let urlA := urlOf "http" "127.0.0.1" "/start" (some portA)
  let originA ← originOf urlA
  let originB ← originOf (urlOf "http" "127.0.0.1" "/final" (some portB))
  let signer? : Option Http.Client.RequestSigner :=
    if useSigner then
      some {
        destination := .bound originA
        allowRetry := false
        sign := fun context _ =>
          match Header.of? "X-Signature" s!"hop-{context.hop}" with
          | .ok header => .ok #[header]
          | .error _ => .error "signature header refused" }
    else none
  let destination ← destinationFor urlA .negotiate
    { maxRedirects := 1 }
  let config := clientConfig destination (signer := signer?)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/start" (some portA))
  let errorOk ←
    if useSigner then
      checkRunError failures s!"{label}: bound signer refusal"
        (.signer (.wrongDestination originA originB)) result
    else
      checkRunError failures s!"{label}: foreign origin refusal"
        (.transport (.foreignOrigin originA originB)) result
  let listenerAOk ← awaitListener failures s!"{label}: listener A" listenerA
  let headsA ← listenerA.heads.get
  let headCountA ← checkEq failures s!"{label}: listener A head count" 1 headsA.size
  let headAOk ← match ← listenerHead failures s!"{label}: listener A head" listenerA 0 with
    | none => pure false
    | some head => do
        let lineOk ← checkEq failures s!"{label}: listener A request line"
          "GET /start HTTP/1.1" head.requestLine
        let signatureOk ←
          if useSigner then
            checkEq failures s!"{label}: signer ran on initial hop"
              #["hop-0"] (fieldValues head "x-signature")
          else
            checkEq failures s!"{label}: no signature without signer"
              (#[] : Array String) (fieldValues head "x-signature")
        pure (lineOk && signatureOk)
  controlRequest portB
  let listenerBOk ← awaitListener failures s!"{label}: listener B" listenerB
  let controlOk ← checkOnlyControlObservation failures s!"{label}: listener B" listenerB
  let _ ← TransportStd.Client.Client.close client
  pure (errorOk && listenerAOk && headCountA && headAOk && listenerBOk && controlOk)

def checkCL4 (failures : Failures) : IO Bool := do
  let noSigner ← crossOriginSubcase failures "CL4 no signer" false
  let boundSigner ← crossOriginSubcase failures "CL4 bound signer" true
  pure (noSigner && boundSigner)

/-! ## CL5: connection reuse/serialization, close idempotence and closed refusal -/

def awaitRunTask (failures : Failures) (label : String)
    (task : Task (Except IO.Error (Except ClientFailure Response))) :
    IO (Option (Except ClientFailure Response)) := do
  match ← IO.wait task with
  | .ok result => pure (some result)
  | .error error => do
      fail failures label (toString error)
      pure none

def checkCL5 (failures : Failures) : IO Bool := do
  let (server, port) ← startListenerServer
  let accepts ← IO.mkRef (0 : Nat)
  let entries ← IO.mkRef (#[] : Array (Nat × ByteArray))
  let firstEof ← IO.mkRef false
  let task ← IO.asTask (do
      let first ← Std.Async.Async.block server.accept
      accepts.modify fun count => count + 1
      let primary ← IO.asTask (do
          let mut alive := true
          while alive do
            match ← readHeadOrEof first with
            | none =>
                firstEof.set true
                alive := false
            | some head =>
                entries.modify fun recorded => recorded.push (1, head)
                sendBytesTo first response200
          shutdownSocket first)
        _root_.Task.Priority.dedicated
      let mut seeControl := false
      while !seeControl do
        let conn ← Std.Async.Async.block server.accept
        accepts.modify fun count => count + 1
        let acceptIndex ← accepts.get
        let head ← readHeadFrom conn
        entries.modify fun recorded => recorded.push (acceptIndex, head)
        match parseRequestHead head with
        | .error error => throw (IO.userError error)
        | .ok parsed =>
            match pathOfRequestLine parsed.requestLine with
            | .ok "/control" =>
                sendBytesTo conn controlResponse
                shutdownSocket conn
                seeControl := true
            | .ok _ =>
                sendBytesTo conn response200
                shutdownSocket conn
            | .error error => throw (IO.userError error)
      match ← IO.wait primary with
      | .ok () => pure ()
      | .error error => throw error)
    _root_.Task.Priority.dedicated
  let url := urlOf "http" "127.0.0.1" "/first" (some port)
  let config := clientConfig (← destinationFor url .negotiate)
  let client ← newClient config
  let requestFirst := requestFor "http" "127.0.0.1" "/first" (some port)
  let requestSecond := requestFor "http" "127.0.0.1" "/second" (some port)
  let taskFirst ← IO.asTask (TransportStd.Client.Client.run client requestFirst)
    _root_.Task.Priority.dedicated
  let taskSecond ← IO.asTask (TransportStd.Client.Client.run client requestSecond)
    _root_.Task.Priority.dedicated
  let resultFirst? ← awaitRunTask failures "CL5: first concurrent run task" taskFirst
  let resultSecond? ← awaitRunTask failures "CL5: second concurrent run task" taskSecond
  let firstOk ← match resultFirst? with
    | none => pure false
    | some result => match ← expectRunOk failures "CL5: first concurrent run" result with
      | none => pure false
      | some response => checkEq failures "CL5: first concurrent status" 200 response.status.code
  let secondOk ← match resultSecond? with
    | none => pure false
    | some result => match ← expectRunOk failures "CL5: second concurrent run" result with
      | none => pure false
      | some response => checkEq failures "CL5: second concurrent status" 200 response.status.code
  let closeFirst ← TransportStd.Client.Client.close client
  let closeSecond ← TransportStd.Client.Client.close client
  let closeOk ← do
    let firstNone ← checkEq failures "CL5: first close"
      (none : Option TransportStd.Client.Error) closeFirst
    let secondNone ← checkEq failures "CL5: second close"
      (none : Option TransportStd.Client.Error) closeSecond
    pure (firstNone && secondNone)
  let afterResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/after-close" (some port))
  let afterOk ← checkRunError failures "CL5: run after close"
    (.transport .closed) afterResult
  controlRequest port
  let listenerOk ← awaitTask failures "CL5: listener" task
  let acceptCount ← accepts.get
  let acceptedOk ← checkEq failures "CL5: accepted connections" 2 acceptCount
  let recorded ← entries.get
  let countOk ← checkEq failures "CL5: request head count" 3 recorded.size
  let clientHeadsOk ←
    match ← entryHead failures "CL5: first head" recorded 0,
          ← entryHead failures "CL5: second head" recorded 1 with
    | some (accept0, head0), some (accept1, head1) => do
        let acceptsOk ← checkEq failures "CL5: client head accepts" #[1, 1]
          #[accept0, accept1]
        let linesOk ← checkTrue failures "CL5: client request paths"
          ((head0.requestLine == "GET /first HTTP/1.1"
              && head1.requestLine == "GET /second HTTP/1.1")
            || (head0.requestLine == "GET /second HTTP/1.1"
              && head1.requestLine == "GET /first HTTP/1.1"))
        let host0 ← checkEq failures "CL5: first Host field"
          #[s!"127.0.0.1:{port}"] (fieldValues head0 "host")
        let host1 ← checkEq failures "CL5: second Host field"
          #[s!"127.0.0.1:{port}"] (fieldValues head1 "host")
        pure (acceptsOk && linesOk && host0 && host1)
    | _, _ => pure false
  let controlOk ← match ← entryHead failures "CL5: control head" recorded 2 with
    | none => pure false
    | some (accept, head) => do
        let acceptOk ← checkEq failures "CL5: control accept" 2 accept
        let lineOk ← checkEq failures "CL5: control request line"
          "GET /control HTTP/1.1" head.requestLine
        pure (acceptOk && lineOk)
  let eofOk ← checkTrue failures "CL5: client connection closed cleanly" (← firstEof.get)
  pure (firstOk && secondOk && closeOk && afterOk && listenerOk && acceptedOk
    && countOk && clientHeadsOk && controlOk && eofOk)

/-! ## CL6: body bound refusal with no unbounded fallback -/

def bodyBoundSubcase (failures : Failures) (label : String) (index : Nat)
    (limit : Nat) : IO Bool := do
  let peerResult? ← withPeer failures index "normal" fun port => do
    let url := urlOf "http" "127.0.0.1" "/body" (some port)
    let destination ← destinationFor url .negotiate {} limit
    let config := clientConfig destination
    let client ← newClient config
    let result ← TransportStd.Client.Client.run client
      (requestFor "http" "127.0.0.1" "/body" (some port))
    let _ ← TransportStd.Client.Client.close client
    if limit == 4 then
      checkRunError failures label
        (.transport (.transport
          (TransportStd.Error.protocolFailed (.wire (.bodyTooLarge 4))))) result
    else
      match ← expectRunOk failures label result with
      | none => pure false
      | some response => do
          let statusOk ← checkEq failures s!"{label}: status" 200 response.status.code
          let bodyOk ← checkBytesEq failures s!"{label}: exact body"
            (ByteArray.mk #[0, 1, 255, 111, 107]) response.body
          pure (statusOk && bodyOk)
  match peerResult? with
  | none => pure false
  | some (_, report, malformed, exitCode) => do
      let common ← checkPeerCommon failures label exitCode malformed
      let noRows ← checkEq failures s!"{label}: peer rows"
        (0 : Nat) (report.doneRows + report.accepts.size + report.requests.size
          + report.bytes.size)
      pure (common && noRows)

def checkCL6 (failures : Failures) : IO Bool := do
  let over ← bodyBoundSubcase failures "CL6 over-limit" 3 4
  let within ← bodyBoundSubcase failures "CL6 in-limit" 4 5
  pure (over && within)

/-! ## CL7: signer failure before any write -/

def signerRefusalSubcase (failures : Failures) (label : String)
    (profileSigner : Bool) : IO Bool := do
  let listener ← startScriptListener #[controlResponse]
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/signed" (some port)
  let destination ← destinationFor url .negotiate
  let config ←
    if profileSigner then do
      let origin ← originOf url
      let signer : Http.Client.Signer := {
        origin := origin
        sign := fun _ => .error "refused" }
      let profile : Http.Client.Profile := { signer := some signer }
      pure (clientConfig destination (profile := some profile))
    else
      let signer : Http.Client.RequestSigner := {
        destination := .any
        allowRetry := false
        sign := fun _ _ => .error "refused" }
      pure (clientConfig destination (signer := some signer))
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/signed" (some port))
  let errorOk ← checkRunError failures label
    (.signer (.refused "refused")) result
  controlRequest port
  let listenerOk ← awaitListener failures s!"{label}: listener" listener
  let observationOk ← checkOnlyControlObservation failures s!"{label}: listener" listener
  let _ ← TransportStd.Client.Client.close client
  pure (errorOk && listenerOk && observationOk)

def checkCL7 (failures : Failures) : IO Bool := do
  let requestSigner ← signerRefusalSubcase failures "CL7 request signer" false
  let profileSigner ← signerRefusalSubcase failures "CL7 profile signer" true
  pure (requestSigner && profileSigner)

/-! ## CL8: per-worker acquisition typed unsupported with no socket -/

def checkCL8 (failures : Failures) : IO Bool := do
  let listener ← startScriptListener #[controlResponse]
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/per-worker" (some port)
  let destination ← destinationFor url .negotiate
  let config := clientConfig destination
  let result ← TransportStd.Client.Client.newPerWorker config
  let refusalOk ← match result with
    | .error error =>
        checkEq failures "per-worker refusal"
          TransportStd.Client.Error.perWorkerUnsupported error
    | .ok client => do
        let _ ← TransportStd.Client.Client.close client
        fail failures "per-worker refusal" "expected perWorkerUnsupported, got a client value"
        pure false
  controlRequest port
  let listenerOk ← awaitListener failures "CL8: listener" listener
  let observationOk ← checkOnlyControlObservation failures "CL8: listener" listener
  pure (refusalOk && listenerOk && observationOk)

/-! ## CL9: initial unresolved/foreign destination refused before socket -/

def checkCL9 (failures : Failures) : IO Bool := do
  let listenerB ← startScriptListener #[controlResponse]
  let portB := listenerB.port
  let urlA := urlOf "http" "localhost" "/destination" (some portB)
  let urlB := urlOf "http" "127.0.0.1" "/foreign" (some portB)
  let originA ← originOf urlA
  let originB ← originOf urlB
  let destinationA ← destinationFor urlA .negotiate
  let config := clientConfig destinationA
  let client ← newClient config
  let ftpUrl := urlOf "ftp" "127.0.0.1" "/"
  let ftpResult ← TransportStd.Client.Client.run client
    { method := .get, url := ftpUrl }
  let unresolvedOk ← checkRunError failures "CL9: unresolved destination"
    (.transport (.unresolvedDestination ftpUrl)) ftpResult
  let foreignResult ← TransportStd.Client.Client.run client
    { method := .get, url := urlB }
  let foreignOk ← checkRunError failures "CL9: foreign origin"
    (.transport (.foreignOrigin originA originB)) foreignResult
  controlRequest portB
  let listenerOk ← awaitListener failures "CL9: listener B" listenerB
  let observationOk ← checkOnlyControlObservation failures "CL9: listener B" listenerB
  let _ ← TransportStd.Client.Client.close client
  pure (unresolvedOk && foreignOk && listenerOk && observationOk)

/-! ## CL10: retry/replay behavior and signer allowRetry gating -/

structure RetryListener where
  port : Nat
  accepts : IO.Ref Nat
  entries : IO.Ref (Array (Nat × ByteArray))
  task : Task (Except IO.Error Unit)

def startRetryListener : IO RetryListener := do
  let (server, port) ← startListenerServer
  let accepts ← IO.mkRef (0 : Nat)
  let entries ← IO.mkRef (#[] : Array (Nat × ByteArray))
  let task ← IO.asTask (do
      let seenClients ← IO.mkRef (0 : Nat)
      let openConnections ← IO.mkRef (#[] : Array Std.Async.TCP.Socket.Client)
      let mut seeControl := false
      while !seeControl do
        let conn ← Std.Async.Async.block server.accept
        accepts.modify fun count => count + 1
        let acceptIndex ← accepts.get
        let head ← readHeadFrom conn
        entries.modify fun recorded => recorded.push (acceptIndex, head)
        match parseRequestHead head with
        | .error error => throw (IO.userError error)
        | .ok parsed =>
            match pathOfRequestLine parsed.requestLine with
            | .error error => throw (IO.userError error)
            | .ok path =>
                if path == "/control" then do
                  sendBytesTo conn controlResponse
                  shutdownSocket conn
                  seeControl := true
                else do
                  let previous ← seenClients.get
                  seenClients.set (previous + 1)
                  if previous == 0 then
                    shutdownSocket conn
                  else do
                    sendBytesTo conn response200Body
                    openConnections.modify fun recorded => recorded.push conn
      for conn in (← openConnections.get) do
        shutdownSocket conn)
    _root_.Task.Priority.dedicated
  pure { port, accepts, entries, task }

def retrySubcase (failures : Failures) (label : String)
    (allowRetry : Bool) : IO Bool := do
  let listener ← startRetryListener
  let url := urlOf "http" "127.0.0.1" "/retry" (some listener.port)
  let baseDestination ← destinationFor url .negotiate
  let destination := { baseDestination with
    retry := ({ maxAttempts := 2, initialDelayMs := 0, maxDelayMs := 0 }
      : Http.Policy.Retry.Policy Nat) }
  let signer : Http.Client.RequestSigner := {
    destination := .any
    allowRetry := allowRetry
    sign := fun context _ =>
      match Header.of? "X-Signature"
          s!"attempt-{context.attempt}/hop-{context.hop}" with
      | .ok header => .ok #[header]
      | .error _ => .error "signature header refused" }
  let config := clientConfig destination (signer := some signer)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/retry" (some listener.port))
  let resultOk ←
    if allowRetry then
      match ← expectRunOk failures label result with
      | none => pure false
      | some response => do
          let statusOk ← checkEq failures s!"{label}: status" 200 response.status.code
          let bodyOk ← checkBytesEq failures s!"{label}: body"
            (String.toUTF8 "ok") response.body
          pure (statusOk && bodyOk)
    else
      checkRunError failures label
        (.transport (.transport (.protocolFailed (.wire .headIncomplete)))) result
  let _ ← TransportStd.Client.Client.close client
  controlRequest listener.port
  let listenerOk ← awaitTask failures s!"{label}: listener" listener.task
  let acceptCount ← listener.accepts.get
  let recorded ← listener.entries.get
  if allowRetry then do
    let acceptedOk ← checkEq failures s!"{label}: accepted connections" 3 acceptCount
    let countOk ← checkEq failures s!"{label}: request head count" 3 recorded.size
    let firstOk ← match ← entryHead failures s!"{label}: first head" recorded 0 with
      | none => pure false
      | some (accept, head) => do
          let acceptOk ← checkEq failures s!"{label}: first accept" 1 accept
          let lineOk ← checkEq failures s!"{label}: first request line"
            "GET /retry HTTP/1.1" head.requestLine
          let signatureOk ← checkEq failures s!"{label}: first signature"
            #["attempt-1/hop-0"] (fieldValues head "x-signature")
          pure (acceptOk && lineOk && signatureOk)
    let secondOk ← match ← entryHead failures s!"{label}: second head" recorded 1 with
      | none => pure false
      | some (accept, head) => do
          let acceptOk ← checkEq failures s!"{label}: second accept" 2 accept
          let lineOk ← checkEq failures s!"{label}: second request line"
            "GET /retry HTTP/1.1" head.requestLine
          let signatureOk ← checkEq failures s!"{label}: second signature"
            #["attempt-2/hop-0"] (fieldValues head "x-signature")
          pure (acceptOk && lineOk && signatureOk)
    let controlOk ← match ← entryHead failures s!"{label}: control head" recorded 2 with
      | none => pure false
      | some (accept, head) => do
          let acceptOk ← checkEq failures s!"{label}: control accept" 3 accept
          let lineOk ← checkEq failures s!"{label}: control request line"
            "GET /control HTTP/1.1" head.requestLine
          pure (acceptOk && lineOk)
    pure (resultOk && listenerOk && acceptedOk && countOk && firstOk && secondOk
      && controlOk)
  else do
    let acceptedOk ← checkEq failures s!"{label}: accepted connections" 2 acceptCount
    let countOk ← checkEq failures s!"{label}: request head count" 2 recorded.size
    let firstOk ← match ← entryHead failures s!"{label}: first head" recorded 0 with
      | none => pure false
      | some (accept, head) => do
          let acceptOk ← checkEq failures s!"{label}: first accept" 1 accept
          let lineOk ← checkEq failures s!"{label}: first request line"
            "GET /retry HTTP/1.1" head.requestLine
          let signatureOk ← checkEq failures s!"{label}: first signature"
            #["attempt-1/hop-0"] (fieldValues head "x-signature")
          pure (acceptOk && lineOk && signatureOk)
    let controlOk ← match ← entryHead failures s!"{label}: control head" recorded 1 with
      | none => pure false
      | some (accept, head) => do
          let acceptOk ← checkEq failures s!"{label}: control accept" 2 accept
          let lineOk ← checkEq failures s!"{label}: control request line"
            "GET /control HTTP/1.1" head.requestLine
          pure (acceptOk && lineOk)
    pure (resultOk && listenerOk && acceptedOk && countOk && firstOk && controlOk)

def checkCL10 (failures : Failures) : IO Bool := do
  let replay ← retrySubcase failures "CL10 allowRetry true" true
  let noReplay ← retrySubcase failures "CL10 allowRetry false" false
  pure (replay && noReplay)

/-! ## CL11: successful Client.new laziness and first-run acquisition -/

def checkCL11 (failures : Failures) : IO Bool := do
  let newOnly ← do
    let listener ← startScriptListener #[controlResponse]
    let url := urlOf "http" "127.0.0.1" "/lazy" (some listener.port)
    let config := clientConfig (← destinationFor url .negotiate)
    let client ← newClient config
    controlRequest listener.port
    let listenerOk ← awaitListener failures "CL11 new-only: listener" listener
    let observationOk ← checkOnlyControlObservation failures "CL11 new-only: listener" listener
    let _ ← TransportStd.Client.Client.close client
    pure (listenerOk && observationOk)
  let firstRun ← do
    let listener ← startScriptListener #[response200]
    let port := listener.port
    let url := urlOf "http" "127.0.0.1" "/lazy" (some port)
    let config := clientConfig (← destinationFor url .negotiate)
    let client ← newClient config
    let result ← TransportStd.Client.Client.run client
      (requestFor "http" "127.0.0.1" "/lazy" (some port))
    let responseOk ← match ← expectRunOk failures "CL11 first-run: run" result with
      | none => pure false
      | some response => checkEq failures "CL11 first-run: status" 200 response.status.code
    let listenerOk ← awaitListener failures "CL11 first-run: listener" listener
    let accepts ← listener.accepts.get
    let acceptedOk ← checkEq failures "CL11 first-run: accepted connections" 1 accepts
    let heads ← listener.heads.get
    let countOk ← checkEq failures "CL11 first-run: request head count" 1 heads.size
    let headOk ← match ← listenerHead failures "CL11 first-run: head" listener 0 with
      | none => pure false
      | some head => do
          let lineOk ← checkEq failures "CL11 first-run: request line"
            "GET /lazy HTTP/1.1" head.requestLine
          let hostOk ← checkEq failures "CL11 first-run: Host field"
            #[s!"127.0.0.1:{port}"] (fieldValues head "host")
          pure (lineOk && hostOk)
    let _ ← TransportStd.Client.Client.close client
    pure (responseOk && listenerOk && acceptedOk && countOk && headOk)
  pure (newOnly && firstRun)

end ClientStandaloneCheck

open ClientStandaloneCheck

def main : IO UInt32 := do
  let cl1 ← runRow "CL1" "negotiation plan/refusal before socket with same-peer control" checkCL1
  let cl2 ← runRow "CL2" "defaults, profile auth/overrides and request override merge" checkCL2
  let cl3 ← runRow "CL3" "same-origin redirect with per-hop signer context and headers" checkCL3
  let cl4 ← runRow "CL4" "cross-origin redirect refused typed before foreign connect/write" checkCL4
  let cl5 ← runRow "CL5" "connection reuse/serialization, close idempotence and closed refusal" checkCL5
  let cl6 ← runRow "CL6" "body bound refusal with no unbounded fallback" checkCL6
  let cl7 ← runRow "CL7" "signer failure before any write" checkCL7
  let cl8 ← runRow "CL8" "per-worker acquisition typed unsupported with no socket" checkCL8
  let cl9 ← runRow "CL9" "initial unresolved/foreign destination refused before socket" checkCL9
  let cl10 ← runRow "CL10" "retry/replay behavior and signer allowRetry gating" checkCL10
  let cl11 ← runRow "CL11" "successful Client.new opens no socket and first run opens lazily" checkCL11
  let ok := [cl1, cl2, cl3, cl4, cl5, cl6, cl7, cl8, cl9, cl10, cl11].all fun row => row
  pure (if ok then 0 else 1)
