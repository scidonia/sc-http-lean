/-
  Check: standalone-shaped `TransportStd.Client` independent loopback verification.

  Actor: a library consumer holding a `TransportStd.Client.Config` and `Http.Request`
  (with profile, signer and request-builder values), together with check-owned loopback
  listeners on `127.0.0.1` ephemeral ports and post-run control connections that order
  "no client socket" assertions.

  Boundary: public `TransportStd.Client.capabilities`, `TransportStd.Client.plan`,
  `TransportStd.Client.Client.new`, `TransportStd.Client.Client.newPerWorker`,
  `TransportStd.Client.Client.run`, `TransportStd.Client.Client.close` and their typed
  outcomes, plus listener-observed accepts, request heads, headers, bodies, closes and
  control connections.

  Given: structured destination/profile/signer values, check-owned
  `Std.Async.TCP.Socket.Server` listeners bound to ephemeral `127.0.0.1` ports, and
  deterministic injected values for timestamps and retry delays. No wall-clock read, sleep,
  timer, public network, TLS peer or C peer is used.

  When: compare pure negotiation plans and construction refusals; run request exchanges over
  loopback; inspect listener-recorded heads, headers, bodies and accept order; drive control
  requests after refusals and closes; close clients and run again.

  Then:
    - SV1: pure plans and typed refusals match the declared standalone negotiation; `.http2`/
      `.http3` constructions return typed `protocolRefused` without a socket and the same
      listener instance then serves one `.http1` control request; `newPerWorker` returns
      `.error .perWorkerUnsupported` with no socket; the public Config/Error/Client bindings
      elaborate and expose only the standalone capability surface.
    - SV2: successful `Client.new` opens no socket; the first run opens exactly one connection;
      two concurrent runs on that single persistent connection are bound to distinct
      per-path response bodies (each task receives the body of its own request path), and
      the listener observes no pending second request bytes before releasing the first
      response; `close` twice returns `none`; a post-close run returns typed `closed` before
      any connection or write, with the control proving no further client connection; a
      non-reusable clean response preserves the response, the listener observes the client
      close/EOF on that connection before a later run opens a fresh connection; a
      head-incomplete failure under the explicit `maxAttempts := 1` no-retry policy (the
      default retry policy replays it) returns the exact typed transport failure, the
      listener observes the client close/EOF on that connection before a later run opens a
      fresh connection.
    - SV3: request line, `Host`, profile defaults, case-insensitive override replacement,
      request-only header and single auth header are observed; a same-origin redirect signs
      each hop with contexts `(attempt=1, hop=0, timestampMs=1234)` then `(attempt=1, hop=1,
      timestampMs=1234)` with no hop-0 accumulation; cross-origin redirects are refused typed
      before foreign connect/write as `foreignOrigin` without a signer and as
      `Failure.signer (.wrongDestination ...)` with a bound signer, with listener controls;
      the redirect hop cap returns the last response; an over-limit body returns typed
      `bodyTooLarge 4` while the same 5-byte body succeeds at bound 5.
    - SV4: refusing request and profile signers return typed signer failure before any
      listener client bytes; a destination-bound signer refuses a foreign destination as
      typed `wrongDestination` before its sign hook or send, refuses an unresolved initial
      destination at preflight as typed transport `unresolvedDestination`, and refuses an
      unresolved redirect-hop destination as typed signer `unresolvedDestination`, each
      before its sign hook or any listener client bytes; unresolved and foreign initial
      destinations under an any-destination signer are refused typed before socket or signer
      hook; `.wholeBytes` and
      `.wholeOrDigest` accept empty and whole-body requests with the hook observing `.empty`/
      `.whole`, destination and headers before request bytes, and hook refusal over whole
      bytes returns typed signer failure before any request byte; retry policy `maxAttempts := 2`
      replays a head-incomplete connection only when signer `allowRetry` is true, producing
      `attempt-1/hop-0` then `attempt-2/hop-0` and a final 200, while `allowRetry := false`
      sends one request and returns the typed head-incomplete failure.
    - SV5: two independently constructed clients on one listener open and retain separate
      connections, closing one leaves the other working, `newPerWorker` remains typed
      unsupported, and the public standalone surface elaborates with no per-worker handle,
      owner lane or OriginPool binding; existing standalone contract rows CL1-CL11 are
      preserved by running `check/ClientStandaloneContract.lean` separately.

  Limitations: live TLS ALPN handshake is not re-run here because this check environment does
  not link a TLS peer; the pure ALPN plan outcomes are checked, and TLS handshake behavior is
  covered by the package's existing TLS contract. `TransportStd.Client` exposes no source-body
  route, so streaming source-body digest views are neither probed nor claimed. A non-clean
  carrier close note is not deterministically inducible over plaintext loopback; clean close
  and reuse outcomes are checked behaviorally and the close-note mapping remains an
  inspection limitation. Public-surface absence of per-worker/owner-lane/OriginPool/LeanIn
  bindings is established by compile-time public bindings and module source inspection, not
  by private state.

  Run from the repository root through the flake:
    nix develop "path:$PWD" -c bash -c 'lake build && cd packages/transport-std && lake build && lake env lean --run check/ClientStandaloneVerification.lean'

  Each row prints exactly one `PASS <id>: <summary>` or `FAIL <id>: <detail>` line and any
  failed assertion makes the process exit nonzero. `GAP` is never used as `PASS`.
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

namespace ClientStandaloneVerification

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

def singleLine (text : String) : String :=
  String.intercalate " | " (text.splitOn "\n")

def runRow (id summary : String) (body : Failures → IO Bool) : IO Bool := do
  let failures ← IO.mkRef (#[] : Array String)
  let ok ←
    try
      body failures
    catch error => do
      fail failures "the row completes" (singleLine (toString error))
      pure false
  let recorded ← failures.get
  if ok && recorded.isEmpty then do
    IO.println s!"PASS {id}: {summary}"
    pure true
  else do
    let detail :=
      if recorded.isEmpty then "the row reported a failure"
      else singleLine (String.intercalate "; " recorded.toList)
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

def postRequestFor (scheme host path : String) (port : Option Nat) (body : String) : Request :=
  { method := .post, url := { scheme, host, port, path }, body := String.toUTF8 body }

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

def awaitRunTask (failures : Failures) (label : String)
    (task : Task (Except IO.Error (Except ClientFailure Response))) :
    IO (Option (Except ClientFailure Response)) := do
  match ← IO.wait task with
  | .ok result => pure (some result)
  | .error error => do
      fail failures label (singleLine (toString error))
      pure none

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

/-! ## Check-owned loopback listeners and head/body parsing -/

abbrev ClientSock := Std.Async.TCP.Socket.Client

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
    | none => throw "the request head is not UTF-8"
  let head ←
    match text.splitOn "\r\n\r\n" with
    | [head, ""] => pure head
    | _ => throw "the request head does not end with the empty line"
  match head.splitOn "\r\n" with
  | [] => throw "the request head is empty"
  | requestLine :: fieldLines =>
    if requestLine.isEmpty then
      throw "the request head has an empty request line"
    else
      return {
        requestLine
        fields := (← fieldLines.mapM parseField).toArray }

def fieldValues (head : RequestHead) (name : String) : Array String :=
  head.fields.filterMap fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

def headerValuesOf (headers : Array Header) (name : String) : Array String :=
  headers.filterMap fun header =>
    if header.nameEq name then some header.value else none

def requestPath (line : String) : Except String String :=
  match line.splitOn " " with
  | [_, path, "HTTP/1.1"] => .ok path
  | _ => .error s!"unexpected request line {reprStr line}"

def contentLengthOf (head : RequestHead) : Except String Nat :=
  match fieldValues head "content-length" with
  | #[] => .ok 0
  | #[value] =>
      match value.toNat? with
      | some length => .ok length
      | none => .error s!"invalid Content-Length value {reprStr value}"
  | _ => .error "multiple Content-Length fields"

def readHeadFrom (client : ClientSock) : IO ByteArray := do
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

def readHeadOrEof (client : ClientSock) : IO (Option ByteArray) := do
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

def readExactFrom (client : ClientSock) (count : Nat) : IO ByteArray := do
  let mut bytes : Array UInt8 := #[]
  while bytes.size < count do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 4096) with
    | none => throw (IO.userError "the connection ended before the request body arrived")
    | some chunk =>
        if bytes.size + chunk.size > count then
          throw (IO.userError "the listener read beyond the declared request body")
        for byte in chunk do
          bytes := bytes.push byte
  pure (ByteArray.mk bytes)

structure ObservedRequest where
  accept : Nat
  head : ByteArray
  body : ByteArray := ByteArray.empty

def observeFromHead (accept : Nat) (client : ClientSock)
    (headBytes : ByteArray) : IO ObservedRequest := do
  match parseRequestHead headBytes with
  | .error error => throw (IO.userError error)
  | .ok head =>
      let length ←
        match contentLengthOf head with
        | .ok length => pure length
        | .error error => throw (IO.userError error)
      let body ←
        if length == 0 then pure ByteArray.empty else readExactFrom client length
      pure { accept, head := headBytes, body }

def readObservedRequest (accept : Nat) (client : ClientSock) : IO ObservedRequest := do
  let headBytes ← readHeadFrom client
  observeFromHead accept client headBytes

def sendBytesTo (client : ClientSock) (bytes : ByteArray) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.sendAll client #[bytes])

def shutdownSocket (client : ClientSock) : IO Unit :=
  Std.Async.Async.block (Std.Async.TCP.Socket.Client.shutdown client)

inductive ClientPoll where
  | idle
  | data (bytes : ByteArray)
  | endOfInput

def pollClientInput (client : ClientSock) : IO ClientPoll := do
  let selector := Std.Async.TCP.Socket.Client.recvSelector client 4096
  match ← Std.Async.Async.block selector.tryFn with
  | none => pure .idle
  | some (some bytes) => pure (.data bytes)
  | some none => pure .endOfInput

def awaitClientEof (client : ClientSock) : IO Bool := do
  let mut closedCleanly := true
  let mut done := false
  while !done do
    match ← Std.Async.Async.block (Std.Async.TCP.Socket.Client.recv? client 4096) with
    | none => done := true
    | some _ =>
        closedCleanly := false
        done := true
  pure closedCleanly

structure Listener where
  port : Nat
  accepts : IO.Ref Nat
  task : Task (Except IO.Error Unit)

def startListener (expected : Nat) (handler : Nat → ClientSock → IO Unit) :
    IO Listener := do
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
  let task ← IO.asTask (do
      let mut handlers : Array (Task (Except IO.Error Unit)) := #[]
      for _ in List.range expected do
        let conn ← Std.Async.Async.block server.accept
        accepts.modify fun count => count + 1
        let acceptIndex ← accepts.get
        let handlerTask ← IO.asTask (handler acceptIndex conn)
          _root_.Task.Priority.dedicated
        handlers := handlers.push handlerTask
      for handlerTask in handlers do
        match ← IO.wait handlerTask with
        | .ok () => pure ()
        | .error error => throw error)
    _root_.Task.Priority.dedicated
  pure { port, accepts, task }

def awaitListener (failures : Failures) (label : String) (listener : Listener) :
    IO Bool := do
  match ← IO.wait listener.task with
  | .ok () => pure true
  | .error error => do
      fail failures label (singleLine (toString error))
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

def responseBytes (status : String) (headers : Array (String × String))
    (body : ByteArray) : ByteArray :=
  let rendered := headers.foldl
    (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  String.toUTF8
    (s!"HTTP/1.1 {status}\r\n" ++ rendered ++
      s!"Content-Length: {body.size}\r\n\r\n") ++ body

def response302 (location : String) : ByteArray :=
  responseBytes "302 Found" #[("Location", location)] ByteArray.empty

def response200 : ByteArray :=
  responseBytes "200 OK" #[] ByteArray.empty

def response200Text (body : String) : ByteArray :=
  responseBytes "200 OK" #[] (String.toUTF8 body)

def response200Body : ByteArray :=
  response200Text "ok"

def responseCloseBody : ByteArray :=
  responseBytes "200 OK" #[("Connection", "close")] (String.toUTF8 "ok")

def controlResponse : ByteArray :=
  responseBytes "200 OK" #[("Connection", "close")] (String.toUTF8 "ok")

def serveControl (entries : IO.Ref (Array ObservedRequest)) (accept : Nat)
    (conn : ClientSock) : IO Unit := do
  let req ← readObservedRequest accept conn
  entries.modify fun recorded => recorded.push req
  sendBytesTo conn controlResponse
  shutdownSocket conn

def serveRecorded (entries : IO.Ref (Array ObservedRequest)) (accept : Nat)
    (respond : ObservedRequest → ByteArray) (conn : ClientSock) : IO Unit := do
  let req ← readObservedRequest accept conn
  entries.modify fun recorded => recorded.push req
  sendBytesTo conn (respond req)
  shutdownSocket conn

def serveTwoResponses (entries : IO.Ref (Array ObservedRequest)) (accept : Nat)
    (responses : Array ByteArray) (conn : ClientSock) : IO Unit := do
  for response in responses do
    let req ← readObservedRequest accept conn
    entries.modify fun recorded => recorded.push req
    sendBytesTo conn response
  shutdownSocket conn

def serveLoop (entries : IO.Ref (Array ObservedRequest)) (accept : Nat)
    (respond : ObservedRequest → ByteArray) (conn : ClientSock) : IO Unit := do
  let mut alive := true
  while alive do
    match ← readHeadOrEof conn with
    | none => alive := false
    | some headBytes =>
        let req ← observeFromHead accept conn headBytes
        entries.modify fun recorded => recorded.push req
        sendBytesTo conn (respond req)
  shutdownSocket conn

def observedEntry (failures : Failures) (label : String)
    (entries : Array ObservedRequest) (index : Nat) :
    IO (Option ObservedRequest) := do
  match entries[index]? with
  | none => do
      fail failures label s!"expected at least {index + 1} request heads, got {entries.size}"
      pure none
  | some entry => pure (some entry)

def observedHead (failures : Failures) (label : String)
    (entry : ObservedRequest) : IO (Option RequestHead) := do
  match parseRequestHead entry.head with
  | .ok head => pure (some head)
  | .error error => do
      fail failures label error
      pure none

def checkControlObservation (failures : Failures) (label : String)
    (listener : Listener) (entries : Array ObservedRequest) : IO Bool := do
  let accepts ← listener.accepts.get
  let acceptsOk ← checkEq failures s!"{label}: accepted connections" 1 accepts
  let countOk ← checkEq failures s!"{label}: request head count" 1 entries.size
  let lineOk ← match ← observedEntry failures s!"{label}: control head" entries 0 with
    | none => pure false
    | some entry => match ← observedHead failures s!"{label}: control head" entry with
      | none => pure false
      | some head => do
          checkEq failures s!"{label}: control request line"
            "GET /control HTTP/1.1" head.requestLine
  pure (acceptsOk && countOk && lineOk)

/-! ## SV1: pure plans, typed refusals before socket and per-worker unsupported -/

def checkSV1 (failures : Failures) : IO Bool := do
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
      let config := clientConfig (← destinationFor httpUrl .http1)
      checkPlanEq failures "plan cleartext http1" (.ok clearPlan)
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
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (fun accept conn => do
      let req ← readObservedRequest accept conn
      entries.modify fun recorded => recorded.push req
      sendBytesTo conn controlResponse
      shutdownSocket conn)
  let port := listener.port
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
      checkProtocolRefusal failures "new http3 cleartext"
        (.reserved .http3)
        (← TransportStd.Client.Client.new config),
    do
      let config := clientConfig
        (← destinationFor (urlOf "https" "127.0.0.1" "/http3-tls-refused" (some port)) .http3)
      checkProtocolRefusal failures "new http3 tls"
        (.reserved .http3)
        (← TransportStd.Client.Client.new config)
  ]).mapM fun assertion => assertion
  let refusedOk := refusedChecks.all fun result => result
  let controlOk ← do
    let controlUrl := urlOf "http" "127.0.0.1" "/control" (some port)
    let config := clientConfig
      (← destinationFor controlUrl .http1)
    let client ← newClient config
    let result ← TransportStd.Client.Client.run client
      (requestFor "http" "127.0.0.1" "/control" (some port))
    let responseOk ← match ← expectRunOk failures "SV1 control run" result with
      | none => pure false
      | some response =>
          checkEq failures "SV1 control status" 200 response.status.code
    let _ ← TransportStd.Client.Client.close client
    pure responseOk
  let listenerOk ← awaitListener failures "SV1: listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures "SV1: listener" listener entriesNow
  let pwEntries ← IO.mkRef (#[] : Array ObservedRequest)
  let pwListener ← startListener 1 (fun accept conn => do
      let req ← readObservedRequest accept conn
      pwEntries.modify fun recorded => recorded.push req
      sendBytesTo conn controlResponse
      shutdownSocket conn)
  let pwUrl := urlOf "http" "127.0.0.1" "/per-worker" (some pwListener.port)
  let pwDestination ← destinationFor pwUrl .negotiate
  let pwConfig := clientConfig pwDestination
  let pwResult ← TransportStd.Client.Client.newPerWorker pwConfig
  let pwRefusalOk ← match pwResult with
    | .error error =>
        checkEq failures "SV1 per-worker refusal"
          TransportStd.Client.Error.perWorkerUnsupported error
    | .ok client => do
        let _ ← TransportStd.Client.Client.close client
        fail failures "SV1 per-worker refusal"
          "expected perWorkerUnsupported, got a client value"
        pure false
  controlRequest pwListener.port
  let pwListenerOk ← awaitListener failures "SV1: per-worker listener" pwListener
  let pwEntriesNow ← pwEntries.get
  let pwObservationOk ←
    checkControlObservation failures "SV1: per-worker listener" pwListener pwEntriesNow
  pure (pureOk && refusedOk && controlOk && listenerOk && observationOk && pwRefusalOk
    && pwListenerOk && pwObservationOk)

/-! ## SV2: laziness, reuse/serialization, close and connection disposition -/

def sv2LazyNew (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (serveControl entries)
  let url := urlOf "http" "127.0.0.1" "/lazy" (some listener.port)
  let config := clientConfig (← destinationFor url .negotiate)
  let client ← newClient config
  controlRequest listener.port
  let listenerOk ← awaitListener failures "SV2 lazy new: listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures "SV2 lazy new" listener entriesNow
  let _ ← TransportStd.Client.Client.close client
  pure (listenerOk && observationOk)

def sv2ConcurrentAndClose (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let pipelinedBeforeRelease ← IO.mkRef false
  let responseFor (path : String) : Except String ByteArray :=
    match path with
    | "/first" => .ok (response200Text "first-only-body")
    | "/second" => .ok (response200Text "second-only-body")
    | other => .error s!"unexpected concurrent request path {reprStr other}"
  let listener ← startListener 2 (fun accept conn => do
      if accept == 1 then do
        let headBytes ← readHeadFrom conn
        let firstReq ← observeFromHead accept conn headBytes
        entries.modify fun recorded => recorded.push firstReq
        let firstHead ←
          match parseRequestHead headBytes with
          | .ok head => pure head
          | .error error => throw (IO.userError error)
        let firstPath ←
          match requestPath firstHead.requestLine with
          | .ok path => pure path
          | .error error => throw (IO.userError error)
        let firstResponse ←
          match responseFor firstPath with
          | .ok response => pure response
          | .error error => throw (IO.userError error)
        let polled ← pollClientInput conn
        let pipelined ← match polled with
          | .idle => pure false
          | _ => do
              pipelinedBeforeRelease.set true
              pure true
        sendBytesTo conn firstResponse
        if pipelined then
          shutdownSocket conn
        else do
          let secondBytes ← readHeadFrom conn
          let secondReq ← observeFromHead accept conn secondBytes
          entries.modify fun recorded => recorded.push secondReq
          let secondHead ←
            match parseRequestHead secondBytes with
            | .ok head => pure head
            | .error error => throw (IO.userError error)
          let secondPath ←
            match requestPath secondHead.requestLine with
            | .ok path => pure path
            | .error error => throw (IO.userError error)
          let secondResponse ←
            match responseFor secondPath with
            | .ok response => pure response
            | .error error => throw (IO.userError error)
          sendBytesTo conn secondResponse
          let mut alive := true
          while alive do
            match ← readHeadOrEof conn with
            | none => alive := false
            | some _ =>
                throw (IO.userError
                  "unexpected extra request after the two concurrent requests")
          shutdownSocket conn
      else
        serveControl entries accept conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/first" (some port)
  let config := clientConfig (← destinationFor url .negotiate)
  let client ← newClient config
  let requestFirst := requestFor "http" "127.0.0.1" "/first" (some port)
  let requestSecond := requestFor "http" "127.0.0.1" "/second" (some port)
  let taskFirst ← IO.asTask (TransportStd.Client.Client.run client requestFirst)
    _root_.Task.Priority.dedicated
  let taskSecond ← IO.asTask (TransportStd.Client.Client.run client requestSecond)
    _root_.Task.Priority.dedicated
  let resultFirst? ← awaitRunTask failures "SV2: first concurrent run task" taskFirst
  let resultSecond? ← awaitRunTask failures "SV2: second concurrent run task" taskSecond
  let firstOk ← match resultFirst? with
    | none => pure false
    | some result => match ← expectRunOk failures "SV2: first concurrent run" result with
      | none => pure false
      | some response => do
          let statusOk ← checkEq failures "SV2: first concurrent status" 200
            response.status.code
          let bodyOk ← checkBytesEq failures "SV2: first concurrent request-bound body"
            (String.toUTF8 "first-only-body") response.body
          pure (statusOk && bodyOk)
  let secondOk ← match resultSecond? with
    | none => pure false
    | some result => match ← expectRunOk failures "SV2: second concurrent run" result with
      | none => pure false
      | some response => do
          let statusOk ← checkEq failures "SV2: second concurrent status" 200
            response.status.code
          let bodyOk ← checkBytesEq failures "SV2: second concurrent request-bound body"
            (String.toUTF8 "second-only-body") response.body
          pure (statusOk && bodyOk)
  let closeFirst ← TransportStd.Client.Client.close client
  let closeSecond ← TransportStd.Client.Client.close client
  let closeOk ← do
    let firstNone ← checkEq failures "SV2: first close"
      (none : Option TransportStd.Client.Error) closeFirst
    let secondNone ← checkEq failures "SV2: second close"
      (none : Option TransportStd.Client.Error) closeSecond
    pure (firstNone && secondNone)
  let afterResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/after-close" (some port))
  let afterOk ← checkRunError failures "SV2: run after close"
    (.transport .closed) afterResult
  controlRequest port
  let listenerOk ← awaitListener failures "SV2: serialize listener" listener
  let entriesNow ← entries.get
  let accepts ← listener.accepts.get
  let acceptedOk ← checkEq failures "SV2: accepted connections" 2 accepts
  let countOk ← checkEq failures "SV2: request head count" 3 entriesNow.size
  let clientHeadsOk ←
    match ← observedEntry failures "SV2: first head" entriesNow 0,
          ← observedEntry failures "SV2: second head" entriesNow 1 with
    | some entry0, some entry1 =>
        match ← observedHead failures "SV2: first head" entry0,
              ← observedHead failures "SV2: second head" entry1 with
        | some head0, some head1 => do
            let acceptsOk ← checkEq failures "SV2: client head accepts" #[1, 1]
              #[entry0.accept, entry1.accept]
            let linesOk ← checkTrue failures "SV2: client request paths"
              ((head0.requestLine == "GET /first HTTP/1.1"
                  && head1.requestLine == "GET /second HTTP/1.1")
                || (head0.requestLine == "GET /second HTTP/1.1"
                  && head1.requestLine == "GET /first HTTP/1.1"))
            let host0 ← checkEq failures "SV2: first Host field"
              #[s!"127.0.0.1:{port}"] (fieldValues head0 "host")
            let host1 ← checkEq failures "SV2: second Host field"
              #[s!"127.0.0.1:{port}"] (fieldValues head1 "host")
            pure (acceptsOk && linesOk && host0 && host1)
        | _, _ => pure false
    | _, _ => pure false
  let controlOk ← match ← observedEntry failures "SV2: control head" entriesNow 2 with
    | none => pure false
    | some entry => do
        let acceptOk ← checkEq failures "SV2: control accept" 2 entry.accept
        match ← observedHead failures "SV2: control head" entry with
        | none => pure false
        | some head => do
            let lineOk ← checkEq failures "SV2: control request line"
              "GET /control HTTP/1.1" head.requestLine
            pure (acceptOk && lineOk)
  let pipelineOk ← checkEq failures
    "SV2: no second request bytes observed before the first response was released"
    false (← pipelinedBeforeRelease.get)
  pure (firstOk && secondOk && closeOk && afterOk && listenerOk && acceptedOk
    && countOk && clientHeadsOk && controlOk && pipelineOk)

def sv2NonReusableResponse (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let firstClosed ← IO.mkRef false
  let firstCloseSignal ← (IO.Promise.new : IO (IO.Promise Unit))
  let listener ← startListener 2 (fun accept conn => do
      let req ← readObservedRequest accept conn
      entries.modify fun recorded => recorded.push req
      if accept == 1 then do
        sendBytesTo conn responseCloseBody
        let closed ← awaitClientEof conn
        firstClosed.set closed
        shutdownSocket conn
        firstCloseSignal.resolve ()
      else do
        sendBytesTo conn (responseBytes "200 OK" #[] (String.toUTF8 "fresh"))
        shutdownSocket conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/close" (some port)
  let config := clientConfig (← destinationFor url .negotiate)
  let client ← newClient config
  let firstResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/close" (some port))
  let firstOk ← match ← expectRunOk failures "SV2: non-reusable response" firstResult with
    | none => pure false
    | some response => do
        let statusOk ← checkEq failures "SV2: non-reusable status" 200 response.status.code
        let bodyOk ← checkBytesEq failures "SV2: non-reusable body"
          (String.toUTF8 "ok") response.body
        pure (statusOk && bodyOk)
  let _ ← IO.wait firstCloseSignal.result?
  let freshResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/fresh" (some port))
  let freshOk ← match ← expectRunOk failures "SV2: fresh connection run" freshResult with
    | none => pure false
    | some response => do
        let statusOk ← checkEq failures "SV2: fresh status" 200 response.status.code
        let bodyOk ← checkBytesEq failures "SV2: fresh body"
          (String.toUTF8 "fresh") response.body
        pure (statusOk && bodyOk)
  let closeOk ← checkEq failures "SV2: close after fresh"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures "SV2: non-reusable listener" listener
  let entriesNow ← entries.get
  let accepts ← listener.accepts.get
  let acceptedOk ← checkEq failures "SV2: non-reusable accepts" 2 accepts
  let countOk ← checkEq failures "SV2: non-reusable count" 2 entriesNow.size
  let pathsOk ←
    match ← observedEntry failures "SV2: close head" entriesNow 0,
          ← observedEntry failures "SV2: fresh head" entriesNow 1 with
    | some entry0, some entry1 =>
        match ← observedHead failures "SV2: close head" entry0,
              ← observedHead failures "SV2: fresh head" entry1 with
        | some head0, some head1 => do
            let acceptsOk ← checkEq failures "SV2: fresh connection accept"
              #[1, 2] #[entry0.accept, entry1.accept]
            let linesOk ← checkEq failures "SV2: request lines"
              #["GET /close HTTP/1.1", "GET /fresh HTTP/1.1"]
              #[head0.requestLine, head1.requestLine]
            pure (acceptsOk && linesOk)
        | _, _ => pure false
    | _, _ => pure false
  let closedOk ← checkEq failures
    "SV2: peer observed client close after the non-reusable response"
    true (← firstClosed.get)
  pure (firstOk && freshOk && closeOk && listenerOk && acceptedOk && countOk && pathsOk
    && closedOk)

def sv2FailedExchange (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let firstClosed ← IO.mkRef false
  let firstCloseSignal ← (IO.Promise.new : IO (IO.Promise Unit))
  let listener ← startListener 2 (fun accept conn => do
      let req ← readObservedRequest accept conn
      entries.modify fun recorded => recorded.push req
      if accept == 1 then do
        shutdownSocket conn
        let closed ← awaitClientEof conn
        firstClosed.set closed
        firstCloseSignal.resolve ()
      else do
        sendBytesTo conn response200Body
        shutdownSocket conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/lost" (some port)
  let baseDestination ← destinationFor url .negotiate
  let destination := { baseDestination with
    retry := ({ maxAttempts := 1 } : Http.Policy.Retry.Policy Nat) }
  let config := clientConfig destination
  let client ← newClient config
  let lostResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/lost" (some port))
  let lostOk ← checkRunError failures "SV2: head-incomplete failure"
    (.transport (.transport
      (TransportStd.Error.protocolFailed (.wire .headIncomplete)))) lostResult
  let _ ← IO.wait firstCloseSignal.result?
  let recoverResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/recover" (some port))
  let recoverOk ← match ← expectRunOk failures "SV2: recover run" recoverResult with
    | none => pure false
    | some response => do
        let statusOk ← checkEq failures "SV2: recover status" 200 response.status.code
        let bodyOk ← checkBytesEq failures "SV2: recover body"
          (String.toUTF8 "ok") response.body
        pure (statusOk && bodyOk)
  let closeOk ← checkEq failures "SV2: close after recover"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures "SV2: failed exchange listener" listener
  let entriesNow ← entries.get
  let accepts ← listener.accepts.get
  let acceptedOk ← checkEq failures "SV2: failed exchange accepts" 2 accepts
  let countOk ← checkEq failures "SV2: failed exchange count" 2 entriesNow.size
  let pathsOk ←
    match ← observedEntry failures "SV2: lost head" entriesNow 0,
          ← observedEntry failures "SV2: recover head" entriesNow 1 with
    | some entry0, some entry1 =>
        match ← observedHead failures "SV2: lost head" entry0,
              ← observedHead failures "SV2: recover head" entry1 with
        | some head0, some head1 => do
            let acceptsOk ← checkEq failures "SV2: recover connection accept"
              #[1, 2] #[entry0.accept, entry1.accept]
            let linesOk ← checkEq failures "SV2: failed exchange request lines"
              #["GET /lost HTTP/1.1", "GET /recover HTTP/1.1"]
              #[head0.requestLine, head1.requestLine]
            pure (acceptsOk && linesOk)
        | _, _ => pure false
    | _, _ => pure false
  let closedOk ← checkEq failures
    "SV2: peer observed client close after the head-incomplete failure"
    true (← firstClosed.get)
  pure (lostOk && recoverOk && closeOk && listenerOk && acceptedOk && countOk && pathsOk
    && closedOk)

def checkSV2 (failures : Failures) : IO Bool := do
  let lazyNew ← sv2LazyNew failures
  let concurrent ← sv2ConcurrentAndClose failures
  let nonReusable ← sv2NonReusableResponse failures
  let failed ← sv2FailedExchange failures
  pure (lazyNew && concurrent && nonReusable && failed)

/-! ## SV3: defaults merge, redirects, cross-origin refusal and body bound -/

def checkSV3Defaults (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1
    (fun _ conn => serveRecorded entries 1 (fun _ => response200Body) conn)
  let port := listener.port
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
  let responseOk ← match ← expectRunOk failures "SV3: defaults run" result with
    | none => pure false
    | some response =>
        checkEq failures "SV3: defaults status" 200 response.status.code
  let closeOk ← checkEq failures "SV3: defaults close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures "SV3: defaults listener" listener
  let entriesNow ← entries.get
  let countOk ← checkEq failures "SV3: defaults head count" 1 entriesNow.size
  let requestOk ← match entriesNow[0]? with
    | none => pure false
    | some entry => match ← observedHead failures "SV3: defaults head" entry with
      | none => pure false
      | some head => do
          let lineOk ← checkEq failures "SV3: defaults request line"
            "GET /profile HTTP/1.1" head.requestLine
          let hostOk ← checkEq failures "SV3: defaults Host field"
            #[s!"127.0.0.1:{port}"] (fieldValues head "host")
          let defaultOk ← checkEq failures "SV3: profile default"
            #["default-value"] (fieldValues head "x-default")
          let authOk ← checkEq failures "SV3: single profile auth"
            #["Bearer profile-token"] (fieldValues head "authorization")
          let overrideOk ← checkEq failures "SV3: case-insensitive override"
            #["request-wins"] (fieldValues head "x-override")
          let profileOnlyOk ← checkEq failures "SV3: profile-only header"
            #["kept"] (fieldValues head "x-profile-only")
          let requestOnlyOk ← checkEq failures "SV3: request-only header"
            #["request-only-value"] (fieldValues head "x-request-only")
          pure (lineOk && hostOk && defaultOk && authOk && overrideOk
            && profileOnlyOk && requestOnlyOk)
  pure (responseOk && closeOk && listenerOk && countOk && requestOk)

def checkSV3SameOriginRedirect (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1
    (fun _ conn => serveTwoResponses entries 1
      #[response302 "/final", response200Body] conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/start" (some port)
  let origin ← originOf url
  let profileDefault ← headerOf "X-Profile" "profile-default"
  let profile : Http.Client.Profile := { defaultHeaders := #[profileDefault] }
  let signer : Http.Client.RequestSigner := {
    destination := .bound origin
    allowRetry := false
    sign := fun context req =>
      let value :=
        s!"hop-{context.hop}-attempt-{context.attempt}-ts-{context.timestampMs}"
      let saw :=
        if (headerValuesOf req.headers "X-Signature").isEmpty then "clean" else "accumulated"
      match Header.of? "X-Signature" value, Header.of? "X-Sign-Saw" saw with
      | .ok signatureHeader, .ok sawHeader => .ok #[signatureHeader, sawHeader]
      | _, _ => .error "signature header refused" }
  let destination ← destinationFor url .negotiate { maxRedirects := 1 }
  let config := clientConfig destination (profile := some profile)
    (signer := some signer) (now := pure 1234)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/start" (some port))
  let responseOk ← match ← expectRunOk failures "SV3: redirect run" result with
    | none => pure false
    | some response => do
        let statusOk ← checkEq failures "SV3: redirect status" 200 response.status.code
        let bodyOk ← checkBytesEq failures "SV3: redirect body"
          (String.toUTF8 "ok") response.body
        pure (statusOk && bodyOk)
  let closeOk ← checkEq failures "SV3: redirect close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures "SV3: redirect listener" listener
  let entriesNow ← entries.get
  let countOk ← checkEq failures "SV3: redirect head count" 2 entriesNow.size
  let firstOk ← match ← observedEntry failures "SV3: redirect first head" entriesNow 0 with
    | none => pure false
    | some entry => match ← observedHead failures "SV3: redirect first head" entry with
      | none => pure false
      | some head => do
          let lineOk ← checkEq failures "SV3: redirect first line"
            "GET /start HTTP/1.1" head.requestLine
          let profileOk ← checkEq failures "SV3: first profile default"
            #["profile-default"] (fieldValues head "x-profile")
          let signatureOk ← checkEq failures "SV3: first signature"
            #["hop-0-attempt-1-ts-1234"] (fieldValues head "x-signature")
          let sawOk ← checkEq failures "SV3: first signer base"
            #["clean"] (fieldValues head "x-sign-saw")
          pure (lineOk && profileOk && signatureOk && sawOk)
  let secondOk ← match ← observedEntry failures "SV3: redirect second head" entriesNow 1 with
    | none => pure false
    | some entry => match ← observedHead failures "SV3: redirect second head" entry with
      | none => pure false
      | some head => do
          let lineOk ← checkEq failures "SV3: redirect second line"
            "GET /final HTTP/1.1" head.requestLine
          let profileOk ← checkEq failures "SV3: second profile default"
            #["profile-default"] (fieldValues head "x-profile")
          let signatureOk ← checkEq failures "SV3: second signature"
            #["hop-1-attempt-1-ts-1234"] (fieldValues head "x-signature")
          let sawOk ← checkEq failures "SV3: no hop-0 accumulation"
            #["clean"] (fieldValues head "x-sign-saw")
          pure (lineOk && profileOk && signatureOk && sawOk)
  pure (responseOk && closeOk && listenerOk && countOk && firstOk && secondOk)

def sv3CrossOriginSubcase (failures : Failures) (label : String)
    (useSigner : Bool) : IO Bool := do
  let entriesB ← IO.mkRef (#[] : Array ObservedRequest)
  let listenerB ← startListener 1 (serveControl entriesB)
  let portB := listenerB.port
  let foreignTarget := s!"http://127.0.0.1:{portB}/final"
  let entriesA ← IO.mkRef (#[] : Array ObservedRequest)
  let listenerA ← startListener 1
    (fun _ conn => serveRecorded entriesA 1 (fun _ => response302 foreignTarget) conn)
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
  let destination ← destinationFor urlA .negotiate { maxRedirects := 1 }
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
  let closeOk ← checkEq failures s!"{label}: close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerAOk ← awaitListener failures s!"{label}: listener A" listenerA
  let entriesANow ← entriesA.get
  let headCountA ← checkEq failures s!"{label}: listener A head count" 1 entriesANow.size
  let headAOk ← match entriesANow[0]? with
    | none => pure false
    | some entry => match ← observedHead failures s!"{label}: listener A head" entry with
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
  let entriesBNow ← entriesB.get
  let controlOk ← checkControlObservation failures s!"{label}: listener B"
    listenerB entriesBNow
  pure (errorOk && closeOk && listenerAOk && headCountA && headAOk && listenerBOk
    && controlOk)

def checkSV3HopCap (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1
    (fun _ conn => serveTwoResponses entries 1
      #[response302 "/hop1", response302 "/hop2"] conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/start" (some port)
  let destination ← destinationFor url .negotiate { maxRedirects := 1 }
  let config := clientConfig destination
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/start" (some port))
  let responseOk ← match ← expectRunOk failures "SV3: hop cap run" result with
    | none => pure false
    | some response => do
        let statusOk ← checkEq failures "SV3: hop cap status" 302 response.status.code
        let locationOk ← checkEq failures "SV3: hop cap last response"
          (some "/hop2") (response.header? "Location")
        pure (statusOk && locationOk)
  let closeOk ← checkEq failures "SV3: hop cap close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures "SV3: hop cap listener" listener
  let entriesNow ← entries.get
  let countOk ← checkEq failures "SV3: hop cap head count" 2 entriesNow.size
  let linesOk ←
    match entriesNow.map (fun entry => entry.head) with
    | heads => do
        let parsed ← heads.mapM fun bytes =>
          match parseRequestHead bytes with
          | .ok head => pure (some head.requestLine)
          | .error _ => pure none
        pure (parsed == #[some "GET /start HTTP/1.1", some "GET /hop1 HTTP/1.1"])
  let linesCheck ← checkTrue failures "SV3: hop cap request lines" linesOk
  pure (responseOk && closeOk && listenerOk && countOk && linesCheck)

def sv3BodyBound (failures : Failures) (label : String) (limit : Nat) :
    IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let bodyBytes : ByteArray := ByteArray.mk #[0, 1, 255, 111, 107]
  let listener ← startListener 1
    (fun _ conn => serveRecorded entries 1
      (fun _ => responseBytes "200 OK" #[] bodyBytes) conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/body" (some port)
  let destination ← destinationFor url .negotiate {} limit
  let config := clientConfig destination
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/body" (some port))
  let resultOk ←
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
            bodyBytes response.body
          pure (statusOk && bodyOk)
  let closeOk ← checkEq failures s!"{label}: close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures s!"{label}: listener" listener
  let entriesNow ← entries.get
  let countOk ← checkEq failures s!"{label}: head count" 1 entriesNow.size
  let lineOk ← match entriesNow[0]? with
    | none => pure false
    | some entry => match ← observedHead failures s!"{label}: head" entry with
      | none => pure false
      | some head => do
          checkEq failures s!"{label}: request line"
            "GET /body HTTP/1.1" head.requestLine
  pure (resultOk && closeOk && listenerOk && countOk && lineOk)

def checkSV3 (failures : Failures) : IO Bool := do
  let defaults ← checkSV3Defaults failures
  let redirect ← checkSV3SameOriginRedirect failures
  let crossNoSigner ← sv3CrossOriginSubcase failures "SV3 no signer" false
  let crossBound ← sv3CrossOriginSubcase failures "SV3 bound signer" true
  let hopCap ← checkSV3HopCap failures
  let over ← sv3BodyBound failures "SV3 over-limit" 4
  let within ← sv3BodyBound failures "SV3 in-limit" 5
  pure (defaults && redirect && crossNoSigner && crossBound && hopCap && over && within)

/-! ## SV4: signer binding, body requirement, preflight and retry -/

def sv4RefusingSigner (failures : Failures) (label : String)
    (profileSigner : Bool) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (serveControl entries)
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
    else do
      let origin ← originOf url
      let signer : Http.Client.RequestSigner := {
        destination := .bound origin
        allowRetry := false
        sign := fun _ _ => .error "refused" }
      pure (clientConfig destination (signer := some signer))
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/signed" (some port))
  let errorOk ← checkRunError failures label
    (.signer (.refused "refused")) result
  let closeOk ← checkEq failures s!"{label}: close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  controlRequest port
  let listenerOk ← awaitListener failures s!"{label}: listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures s!"{label}: listener"
    listener entriesNow
  pure (errorOk && closeOk && listenerOk && observationOk)

def sv4BoundSignerForeign (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (serveControl entries)
  let port := listener.port
  let urlA := urlOf "http" "127.0.0.1" "/bound" (some port)
  let originA ← originOf urlA
  let originB ← originOf (urlOf "http" "localhost" "/bound" (some port))
  let signer : Http.Client.RequestSigner := {
    destination := .bound originB
    allowRetry := false
    sign := fun _ _ => .error "hook-should-not-run" }
  let config := clientConfig (← destinationFor urlA .negotiate)
    (signer := some signer)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/bound" (some port))
  let errorOk ← checkRunError failures "SV4: bound signer foreign destination"
    (.signer (.wrongDestination originB originA)) result
  let closeOk ← checkEq failures "SV4: bound signer close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  controlRequest port
  let listenerOk ← awaitListener failures "SV4: bound signer listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures "SV4: bound signer listener"
    listener entriesNow
  pure (errorOk && closeOk && listenerOk && observationOk)

def sv4BoundSignerUnresolvedInitial (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (serveControl entries)
  let port := listener.port
  let urlA := urlOf "http" "127.0.0.1" "/bound" (some port)
  let originA ← originOf urlA
  let ftpUrl := urlOf "ftp" "127.0.0.1" "/unresolved"
  let signer : Http.Client.RequestSigner := {
    destination := .bound originA
    allowRetry := false
    sign := fun _ _ => .error "hook-should-not-run" }
  let config := clientConfig (← destinationFor urlA .negotiate)
    (signer := some signer)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    { method := .get, url := ftpUrl }
  let errorOk ← checkRunError failures
    "SV4: bound signer unresolved initial destination"
    (.transport (.unresolvedDestination ftpUrl)) result
  let closeOk ← checkEq failures "SV4: bound signer unresolved initial close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  controlRequest port
  let listenerOk ← awaitListener failures
    "SV4: bound signer unresolved initial listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures
    "SV4: bound signer unresolved initial listener" listener entriesNow
  pure (errorOk && closeOk && listenerOk && observationOk)

def sv4BoundSignerUnresolvedHop (failures : Failures) : IO Bool := do
  let entriesTarget ← IO.mkRef (#[] : Array ObservedRequest)
  let targetListener ← startListener 1 (serveControl entriesTarget)
  let portTarget := targetListener.port
  let entriesStart ← IO.mkRef (#[] : Array ObservedRequest)
  let ftpTarget := s!"ftp://127.0.0.1:{portTarget}/nowhere"
  let startPeer ← startListener 1 (fun accept conn =>
      serveLoop entriesStart accept (fun _ => response302 ftpTarget) conn)
  let portStart := startPeer.port
  let urlStart := urlOf "http" "127.0.0.1" "/start" (some portStart)
  let originStart ← originOf urlStart
  let ftpUrl := urlOf "ftp" "127.0.0.1" "/nowhere" (some portTarget)
  let signer : Http.Client.RequestSigner := {
    destination := .bound originStart
    allowRetry := false
    sign := fun _ req =>
      if req.url.scheme == "http" && req.url.host == "127.0.0.1"
          && req.url.path == "/start" then
        match Header.of? "X-Signed" "initial-hop" with
        | .ok header => .ok #[header]
        | .error _ => .error "signature header refused"
      else
        .error "hook-should-not-run" }
  let config := clientConfig (← destinationFor urlStart .negotiate)
    (signer := some signer)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/start" (some portStart))
  let errorOk ← checkRunError failures
    "SV4: bound signer unresolved redirect destination"
    (.signer (.unresolvedDestination ftpUrl)) result
  let closeOk ← checkEq failures "SV4: bound signer unresolved redirect close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let startOk ← awaitListener failures
    "SV4: bound signer unresolved redirect start listener" startPeer
  let entriesStartNow ← entriesStart.get
  let startCountOk ← checkEq failures "SV4: unresolved redirect start head count"
    1 entriesStartNow.size
  let startHeadOk ← match entriesStartNow[0]? with
    | none => pure false
    | some entry => do
        match ← observedHead failures
            "SV4: unresolved redirect start head" entry with
        | none => pure false
        | some head => do
            let lineOk ← checkEq failures "SV4: unresolved redirect start line"
              "GET /start HTTP/1.1" head.requestLine
            let signedOk ← checkEq failures "SV4: signer ran on the resolved initial hop"
              #["initial-hop"] (fieldValues head "x-signed")
            pure (lineOk && signedOk)
  let startAccepts ← startPeer.accepts.get
  let startAcceptsOk ← checkEq failures "SV4: unresolved redirect start accepts"
    1 startAccepts
  controlRequest portTarget
  let targetOk ← awaitListener failures
    "SV4: bound signer unresolved redirect target listener" targetListener
  let entriesTargetNow ← entriesTarget.get
  let targetObservationOk ← checkControlObservation failures
    "SV4: bound signer unresolved redirect target listener" targetListener entriesTargetNow
  pure (errorOk && closeOk && startOk && startCountOk && startHeadOk
    && startAcceptsOk && targetOk && targetObservationOk)

def checkSV4Preflight (failures : Failures) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (serveControl entries)
  let port := listener.port
  let destinationUrl := urlOf "http" "127.0.0.1" "/destination" (some port)
  let originA ← originOf destinationUrl
  let ftpUrl := urlOf "ftp" "127.0.0.1" "/"
  let foreignUrl := urlOf "http" "localhost" "/foreign" (some port)
  let originB ← originOf foreignUrl
  let signer : Http.Client.RequestSigner := {
    destination := .any
    allowRetry := false
    sign := fun _ _ => .error "hook-should-not-run" }
  let config := clientConfig
    (← destinationFor destinationUrl .negotiate) (signer := some signer)
  let client ← newClient config
  let unresolvedResult ← TransportStd.Client.Client.run client
    { method := .get, url := ftpUrl }
  let unresolvedOk ← checkRunError failures "SV4: unresolved destination"
    (.transport (.unresolvedDestination ftpUrl)) unresolvedResult
  let foreignResult ← TransportStd.Client.Client.run client
    { method := .get, url := foreignUrl }
  let foreignOk ← checkRunError failures "SV4: foreign initial origin"
    (.transport (.foreignOrigin originA originB)) foreignResult
  let closeOk ← checkEq failures "SV4: preflight close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  controlRequest port
  let listenerOk ← awaitListener failures "SV4: preflight listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures "SV4: preflight listener"
    listener entriesNow
  pure (unresolvedOk && foreignOk && closeOk && listenerOk && observationOk)

def sv4WholeSignerAccept (failures : Failures) (label : String)
    (requirement : Http.Client.BodyRequirement) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (fun accept conn =>
      serveLoop entries accept (fun _ => response200Body) conn)
  let port := listener.port
  let emptyUrl := urlOf "http" "127.0.0.1" "/empty" (some port)
  let wholeUrl := urlOf "http" "127.0.0.1" "/whole" (some port)
  let origin ← originOf emptyUrl
  let profileDefault ← headerOf "X-Default" "default-value"
  let profile : Http.Client.Profile := { defaultHeaders := #[profileDefault] }
  let signer : Http.Client.RequestSigner := {
    destination := .bound origin
    bodyRequirement := requirement
    allowRetry := false
    sign := fun _ req =>
      let bodyView :=
        match req.body with
        | .empty => "empty"
        | .whole bytes => s!"whole:{bytes.size}:{(String.fromUTF8? bytes).getD ""}"
        | .streaming _ => "streaming"
      let defaults := headerValuesOf req.headers "X-Default"
      let seenHeader :=
        if defaults.size == 1 && defaults[0]? == some "default-value" then
          "default-value"
        else "missing"
      match Header.of? "X-Body-View" bodyView,
            Header.of? "X-Obs-Header" seenHeader,
            Header.of? "X-Obs-Path" req.url.path with
      | .ok bodyHeader, .ok headerHeader, .ok pathHeader =>
          .ok #[bodyHeader, headerHeader, pathHeader]
      | _, _, _ => .error "observation header refused" }
  let destination ← destinationFor emptyUrl .negotiate
  let config := clientConfig destination (profile := some profile)
    (signer := some signer)
  let client ← newClient config
  let emptyResult ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/empty" (some port))
  let emptyOk ← match ← expectRunOk failures s!"{label}: empty run" emptyResult with
    | none => pure false
    | some response => checkEq failures s!"{label}: empty status" 200 response.status.code
  let wholeResult ← TransportStd.Client.Client.run client
    { method := .post, url := wholeUrl, body := String.toUTF8 "abcde" }
  let wholeOk ← match ← expectRunOk failures s!"{label}: whole run" wholeResult with
    | none => pure false
    | some response => checkEq failures s!"{label}: whole status" 200 response.status.code
  let closeOk ← checkEq failures s!"{label}: close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  let listenerOk ← awaitListener failures s!"{label}: listener" listener
  let entriesNow ← entries.get
  let countOk ← checkEq failures s!"{label}: head count" 2 entriesNow.size
  let emptyHeadOk ← match ← observedEntry failures s!"{label}: empty head" entriesNow 0 with
    | none => pure false
    | some entry => match ← observedHead failures s!"{label}: empty head" entry with
      | none => pure false
      | some head => do
          let lineOk ← checkEq failures s!"{label}: empty request line"
            "GET /empty HTTP/1.1" head.requestLine
          let viewOk ← checkEq failures s!"{label}: empty body view"
            #["empty"] (fieldValues head "x-body-view")
          let headerObsOk ← checkEq failures s!"{label}: empty observed header"
            #["default-value"] (fieldValues head "x-obs-header")
          let pathObsOk ← checkEq failures s!"{label}: empty observed path"
            #["/empty"] (fieldValues head "x-obs-path")
          let bodyOk ← checkBytesEq failures s!"{label}: empty body bytes"
            ByteArray.empty entry.body
          pure (lineOk && viewOk && headerObsOk && pathObsOk && bodyOk)
  let wholeHeadOk ← match ← observedEntry failures s!"{label}: whole head" entriesNow 1 with
    | none => pure false
    | some entry => match ← observedHead failures s!"{label}: whole head" entry with
      | none => pure false
      | some head => do
          let lineOk ← checkEq failures s!"{label}: whole request line"
            "POST /whole HTTP/1.1" head.requestLine
          let viewOk ← checkEq failures s!"{label}: whole body view"
            #["whole:5:abcde"] (fieldValues head "x-body-view")
          let headerObsOk ← checkEq failures s!"{label}: whole observed header"
            #["default-value"] (fieldValues head "x-obs-header")
          let pathObsOk ← checkEq failures s!"{label}: whole observed path"
            #["/whole"] (fieldValues head "x-obs-path")
          let bodyOk ← checkBytesEq failures s!"{label}: whole body bytes"
            (String.toUTF8 "abcde") entry.body
          pure (lineOk && viewOk && headerObsOk && pathObsOk && bodyOk)
  pure (emptyOk && wholeOk && closeOk && listenerOk && countOk && emptyHeadOk
    && wholeHeadOk)

def sv4WholeSignerRefuse (failures : Failures) (label : String)
    (requirement : Http.Client.BodyRequirement) (detail : String) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 1 (serveControl entries)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/refused-body" (some port)
  let origin ← originOf url
  let profileDefault ← headerOf "X-Default" "default-value"
  let profile : Http.Client.Profile := { defaultHeaders := #[profileDefault] }
  let signer : Http.Client.RequestSigner := {
    destination := .bound origin
    bodyRequirement := requirement
    allowRetry := false
    sign := fun _ req =>
      match req.body with
      | .whole _ =>
          let defaults := headerValuesOf req.headers "X-Default"
          if req.url.path == "/refused-body"
              && defaults.size == 1 && defaults[0]? == some "default-value" then
            .error detail
          else
            .error "unexpected-signer-view"
      | _ => .error "unexpected-body-view" }
  let config := clientConfig (← destinationFor url .negotiate)
    (profile := some profile) (signer := some signer)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (postRequestFor "http" "127.0.0.1" "/refused-body" (some port) "abc")
  let errorOk ← checkRunError failures label (.signer (.refused detail)) result
  let closeOk ← checkEq failures s!"{label}: close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  controlRequest port
  let listenerOk ← awaitListener failures s!"{label}: listener" listener
  let entriesNow ← entries.get
  let observationOk ← checkControlObservation failures s!"{label}: listener"
    listener entriesNow
  pure (errorOk && closeOk && listenerOk && observationOk)

def sv4RetrySubcase (failures : Failures) (label : String)
    (allowRetry : Bool) : IO Bool := do
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let expectedAccepts := if allowRetry then 3 else 2
  let listener ← startListener expectedAccepts fun accept conn => do
    let req ← readObservedRequest accept conn
    entries.modify fun recorded => recorded.push req
    if accept == 1 then
      shutdownSocket conn
    else if accept == 2 && allowRetry then do
      sendBytesTo conn response200Body
      shutdownSocket conn
    else do
      sendBytesTo conn controlResponse
      shutdownSocket conn
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/retry" (some port)
  let origin ← originOf url
  let baseDestination ← destinationFor url .negotiate
  let destination := { baseDestination with
    retry := ({ maxAttempts := 2, initialDelayMs := 0, maxDelayMs := 0 }
      : Http.Policy.Retry.Policy Nat) }
  let signer : Http.Client.RequestSigner := {
    destination := .bound origin
    allowRetry := allowRetry
    sign := fun context _ =>
      match Header.of? "X-Signature"
          s!"attempt-{context.attempt}/hop-{context.hop}" with
      | .ok header => .ok #[header]
      | .error _ => .error "signature header refused" }
  let config := clientConfig destination (signer := some signer)
  let client ← newClient config
  let result ← TransportStd.Client.Client.run client
    (requestFor "http" "127.0.0.1" "/retry" (some port))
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
        (.transport (.transport
          (TransportStd.Error.protocolFailed (.wire .headIncomplete)))) result
  let closeOk ← checkEq failures s!"{label}: close"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close client)
  controlRequest port
  let listenerOk ← awaitListener failures s!"{label}: listener" listener
  let accepts ← listener.accepts.get
  let acceptedOk ← checkEq failures s!"{label}: accepted connections"
    expectedAccepts accepts
  let entriesNow ← entries.get
  let entryChecks ←
    match entriesNow with
    | _ =>
        let expectedCount := if allowRetry then 3 else 2
        let countOk ← checkEq failures s!"{label}: request head count"
          expectedCount entriesNow.size
        let firstOk ← match ← observedEntry failures s!"{label}: first head" entriesNow 0 with
          | none => pure false
          | some entry => do
              let acceptOk ← checkEq failures s!"{label}: first accept" 1 entry.accept
              match ← observedHead failures s!"{label}: first head" entry with
              | none => pure false
              | some head => do
                  let lineOk ← checkEq failures s!"{label}: first request line"
                    "GET /retry HTTP/1.1" head.requestLine
                  let signatureOk ← checkEq failures s!"{label}: first signature"
                    #["attempt-1/hop-0"] (fieldValues head "x-signature")
                  pure (acceptOk && lineOk && signatureOk)
        let secondOk ←
          if allowRetry then
            match ← observedEntry failures s!"{label}: second head" entriesNow 1 with
            | none => pure false
            | some entry => do
                let acceptOk ← checkEq failures s!"{label}: second accept" 2 entry.accept
                match ← observedHead failures s!"{label}: second head" entry with
                | none => pure false
                | some head => do
                    let lineOk ← checkEq failures s!"{label}: second request line"
                      "GET /retry HTTP/1.1" head.requestLine
                    let signatureOk ← checkEq failures s!"{label}: second signature"
                      #["attempt-2/hop-0"] (fieldValues head "x-signature")
                    pure (acceptOk && lineOk && signatureOk)
          else
            match ← observedEntry failures s!"{label}: control head" entriesNow 1 with
            | none => pure false
            | some entry => do
                let acceptOk ← checkEq failures s!"{label}: control accept" 2 entry.accept
                match ← observedHead failures s!"{label}: control head" entry with
                | none => pure false
                | some head => do
                    let lineOk ← checkEq failures s!"{label}: control request line"
                      "GET /control HTTP/1.1" head.requestLine
                    pure (acceptOk && lineOk)
        let thirdOk ←
          if allowRetry then
            match ← observedEntry failures s!"{label}: control head" entriesNow 2 with
            | none => pure false
            | some entry => do
                let acceptOk ← checkEq failures s!"{label}: control accept" 3 entry.accept
                match ← observedHead failures s!"{label}: control head" entry with
                | none => pure false
                | some head => do
                    let lineOk ← checkEq failures s!"{label}: control request line"
                      "GET /control HTTP/1.1" head.requestLine
                    pure (acceptOk && lineOk)
          else pure true
        pure (countOk && firstOk && secondOk && thirdOk)
  pure (resultOk && closeOk && listenerOk && acceptedOk && entryChecks)

def checkSV4 (failures : Failures) : IO Bool := do
  let requestSigner ← sv4RefusingSigner failures "SV4 request signer" false
  let profileSigner ← sv4RefusingSigner failures "SV4 profile signer" true
  let boundForeign ← sv4BoundSignerForeign failures
  let boundUnresolvedInitial ← sv4BoundSignerUnresolvedInitial failures
  let boundUnresolvedHop ← sv4BoundSignerUnresolvedHop failures
  let preflight ← checkSV4Preflight failures
  let wholeAccepts ← sv4WholeSignerAccept failures "SV4 wholeBytes accept" .wholeBytes
  let digestAccepts ← sv4WholeSignerAccept failures "SV4 wholeOrDigest accept" .wholeOrDigest
  let wholeRefuses ← sv4WholeSignerRefuse failures "SV4 wholeBytes refusal"
    .wholeBytes "whole-refused"
  let digestRefuses ← sv4WholeSignerRefuse failures "SV4 wholeOrDigest refusal"
    .wholeOrDigest "whole-or-digest-refused"
  let replay ← sv4RetrySubcase failures "SV4 allowRetry true" true
  let noReplay ← sv4RetrySubcase failures "SV4 allowRetry false" false
  pure (requestSigner && profileSigner && boundForeign && boundUnresolvedInitial
    && boundUnresolvedHop && preflight && wholeAccepts && digestAccepts && wholeRefuses
    && digestRefuses && replay && noReplay)

/-! ## SV5: standalone preservation and independent single-context clients -/

def checkSV5 (failures : Failures) : IO Bool := do
  let capabilityOk ← checkEq failures "SV5 capabilities"
    (caps true) TransportStd.Client.capabilities
  let destinationProbe ← destinationFor
    (urlOf "http" "example.test" "/preserve") .http1
  let configProbe : TransportStd.Client.Config := {
    destination := destinationProbe
    limits := {}
    recvChunkSize := 65536
    deadline := none
    connectTimeout := none
    cancel := none
    profile := none
    signer := none
    now := pure 0 }
  let configOk ← checkEq failures "SV5 public Config destination"
    destinationProbe configProbe.destination
  let errorSummary : TransportStd.Client.Error → String := fun
    | .protocolRefused _ => "protocolRefused"
    | .unresolvedDestination _ => "unresolvedDestination"
    | .foreignOrigin _ _ => "foreignOrigin"
    | .closed => "closed"
    | .perWorkerUnsupported => "perWorkerUnsupported"
    | .cannotEnforceBodyBound => "cannotEnforceBodyBound"
    | .transport _ => "transport"
  let surfaceOk ← checkEq failures "SV5 public Error per-worker tag"
    "perWorkerUnsupported" (errorSummary .perWorkerUnsupported)
  let pwResult ← TransportStd.Client.Client.newPerWorker configProbe
  let perWorkerOk ← match pwResult with
    | .error .perWorkerUnsupported => pure true
    | .error other => do
        fail failures "SV5 newPerWorker" s!"expected perWorkerUnsupported, got {repr other}"
        pure false
    | .ok client => do
        let _ ← TransportStd.Client.Client.close client
        fail failures "SV5 newPerWorker" "expected perWorkerUnsupported, got a client value"
        pure false
  let entries ← IO.mkRef (#[] : Array ObservedRequest)
  let listener ← startListener 2 (fun accept conn =>
      serveLoop entries accept (fun _ => response200Body) conn)
  let port := listener.port
  let url := urlOf "http" "127.0.0.1" "/one" (some port)
  let config := clientConfig (← destinationFor url .negotiate)
  let clientOne ← newClient config
  let clientTwo ← newClient config
  let firstResult ← TransportStd.Client.Client.run clientOne
    (requestFor "http" "127.0.0.1" "/one" (some port))
  let firstOk ← match ← expectRunOk failures "SV5: client one first" firstResult with
    | none => pure false
    | some response => do
        checkEq failures "SV5: client one first status" 200 response.status.code
  let secondResult ← TransportStd.Client.Client.run clientTwo
    (requestFor "http" "127.0.0.1" "/two" (some port))
  let secondOk ← match ← expectRunOk failures "SV5: client two first" secondResult with
    | none => pure false
    | some response => do
        checkEq failures "SV5: client two first status" 200 response.status.code
  let oneAgain ← TransportStd.Client.Client.run clientOne
    (requestFor "http" "127.0.0.1" "/one-again" (some port))
  let oneAgainOk ← match ← expectRunOk failures "SV5: client one reuse" oneAgain with
    | none => pure false
    | some response => do
        checkEq failures "SV5: client one reuse status" 200 response.status.code
  let twoAgain ← TransportStd.Client.Client.run clientTwo
    (requestFor "http" "127.0.0.1" "/two-again" (some port))
  let twoAgainOk ← match ← expectRunOk failures "SV5: client two reuse" twoAgain with
    | none => pure false
    | some response => do
        checkEq failures "SV5: client two reuse status" 200 response.status.code
  let closeOneOk ← checkEq failures "SV5: close client one"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close clientOne)
  let twoThird ← TransportStd.Client.Client.run clientTwo
    (requestFor "http" "127.0.0.1" "/two-third" (some port))
  let twoThirdOk ← match ← expectRunOk failures "SV5: client two after other close"
      twoThird with
    | none => pure false
    | some response => do
        checkEq failures "SV5: client two third status" 200 response.status.code
  let closeTwoOk ← checkEq failures "SV5: close client two"
    (none : Option TransportStd.Client.Error)
    (← TransportStd.Client.Client.close clientTwo)
  let listenerOk ← awaitListener failures "SV5: listener" listener
  let entriesNow ← entries.get
  let accepts ← listener.accepts.get
  let acceptedOk ← checkEq failures "SV5: accepted connections" 2 accepts
  let countOk ← checkEq failures "SV5: request head count" 5 entriesNow.size
  let bindingOk ←
    if entriesNow.size != 5 then pure false
    else do
      let expectedPaths : Array (Nat × String) := #[
        (1, "GET /one HTTP/1.1"),
        (2, "GET /two HTTP/1.1"),
        (1, "GET /one-again HTTP/1.1"),
        (2, "GET /two-again HTTP/1.1"),
        (2, "GET /two-third HTTP/1.1")]
      let mut ok := true
      for index in List.range 5 do
        match entriesNow[index]? with
        | none => ok := false
        | some entry =>
            match parseRequestHead entry.head with
            | .error error =>
                fail failures "SV5: request head" error
                ok := false
            | .ok head =>
                match expectedPaths[index]? with
                | none => ok := false
                | some (expectedAccept, expectedLine) =>
                    if entry.accept != expectedAccept then
                      fail failures "SV5: accept binding"
                        s!"entry {index} expected accept {expectedAccept}, got {entry.accept}"
                      ok := false
                    if head.requestLine != expectedLine then
                      fail failures "SV5: request line"
                        s!"entry {index} expected {expectedLine}, got {head.requestLine}"
                      ok := false
      pure ok
  pure (capabilityOk && configOk && surfaceOk && perWorkerOk && firstOk && secondOk
    && oneAgainOk && twoAgainOk && closeOneOk && twoThirdOk && closeTwoOk
    && listenerOk && acceptedOk && countOk && bindingOk)

end ClientStandaloneVerification

open ClientStandaloneVerification

def main : IO UInt32 := do
  let sv1 ← runRow "SV1"
    "pure plans, typed protocol refusals before socket with same-listener control, per-worker typed refusal and standalone public surface"
    checkSV1
  let sv2 ← runRow "SV2"
    "lazy single connection, request-bound concurrent responses with no pending second request before first response release, idempotent close, closed refusal and peer-observed connection close"
    checkSV2
  let sv3 ← runRow "SV3"
    "defaults merge, same-origin redirect signing, cross-origin typed refusal, hop cap and body bound"
    checkSV3
  let sv4 ← runRow "SV4"
    "signer destination binding, whole-body acceptance/refusal, preflight refusals and allowRetry gating"
    checkSV4
  let sv5 ← runRow "SV5"
    "standalone public surface and two independent single-context clients"
    checkSV5
  let ok := [sv1, sv2, sv3, sv4, sv5].all fun row => row
  pure (if ok then 0 else 1)
