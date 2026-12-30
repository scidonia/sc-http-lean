/-
  Behavior contract for the fixed-authority Unix-domain HTTP/1.1 carrier.

  Actor: a Lean caller using the public `TransportLeanin.Unix` entries — `FixedAuthority.of?` and
  `FixedAuthority.hostHeader`, `sessionTransport` (directly and through `Http.Session.Session`),
  and `TransportLeanin.exchangeOverTransport` with a supplied scripted `Transport` — against an
  in-process raw Unix peer on a temporary filesystem socket path inside `Runtime.withCarrierLoop`,
  with per-connection scripted responses and gate/clock controls.

  Boundary: the public `TransportLeanin.Unix` surface and the public peer socket for UNIX1–UNIX10:
  fixed-authority validation, URL-authority and single-Host refusal before connect/write at the
  peer accept/request boundary, fixed-length and chunked exchanges, same- and cross-authority
  redirects through `Http.Session` with the caller's `prepareHop`, retry replay over fresh
  connections, bounded body limit and the exposed capability fields, owner-thread/registered-loop
  precondition, cancellation/deadline via `Controls` and `HarnessClock`, and the close count seam
  of `exchangeOverTransport`.

  Each row is one Unix-domain peer script started and stopped per scenario. Rows print one
  `PASS UNIX<n>` or `FAIL UNIX<n>: <detail>` line and the executable exits nonzero when any
  assertion fails. No network service, external process, or wall-clock elapsed-time assertion is
  used; readiness is deterministic through peer records, gates, and `HarnessClock` advances. The
  temporary socket directory is created with `IO.FS.createTempDir` and removed in `finally`.
-/
import TransportLeanin
import TransportLeanin.Unix
import Http.Session
import Http.Session.Transport
import Http.Value
import Http.Policy.Retry
import Http.Telemetry
import LeanIn.Net.Unix
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin

namespace UnixCarrierContract

/-! ## Reporting, assertions and byte helpers -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def utf8 (text : String) : ByteArray := text.toUTF8

def containsSubstring (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
      if bytes.size <= 24 then
        s!"<{bytes.size} octets: "
          ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"
      else
        s!"<{bytes.size} octets>"

def checkEq {α : Type} [BEq α] [Repr α] (label : String) (expected actual : α) : List String :=
  if expected == actual then []
  else [s!"{label}: expected {repr expected}, got {repr actual}"]

def checkTrue (label detail : String) (condition : Bool) : List String :=
  if condition then [] else [s!"{label}: {detail}"]

def checkBytes (label : String) (expected actual : ByteArray) : List String :=
  if expected.toList == actual.toList then []
  else [s!"{label}: expected {describeBytes expected}, got {describeBytes actual}"]

def reportRow (id : String) (failures : List String) : IO Bool := do
  match failures with
  | [] =>
      IO.println s!"PASS {id}"
      (← IO.getStdout).flush
      pure true
  | _ =>
      IO.println s!"FAIL {id}: {String.intercalate "; " failures}"
      (← IO.getStdout).flush
      pure false

/-! ## Request and header construction -/

def mkHeader (name value : String) : Header :=
  match Header.of? name value with
  | .ok header => header
  | .error _ => Header.ofValid "X-Contract-Fallback" "fallback" (by decide)

def mkRequest (method : Method) (scheme host : String) (port : Option Nat)
    (path : String) (query : Query := .empty) (headers : Array Header := #[]) : Request :=
  { method := method
    url := { scheme := scheme, host := host, port := port, path := path, query := query }
    headers := headers }

def requireAuthority (host : String) (port : Nat := 80) :
    IO TransportLeanin.Unix.FixedAuthority := do
  match TransportLeanin.Unix.FixedAuthority.of? host port with
  | some authority => pure authority
  | none =>
      throw (IO.userError
        s!"the contract setup could not build FixedAuthority {reprStr host}:{port}")

def authorityPort (authority : TransportLeanin.Unix.FixedAuthority) : Option Nat :=
  if authority.port == 80 then none else some authority.port

def authorityRequest (authority : TransportLeanin.Unix.FixedAuthority) (path : String)
    (query : Query := .empty) (extra : Array Header := #[]) : Request :=
  { method := .get
    url := { scheme := "http", host := authority.host, port := authorityPort authority,
             path := path, query := query }
    headers := #[mkHeader "Host" authority.hostHeader] ++ extra }

/-! ## Error predicates and response checks -/

def isInvalidHost : Error → Bool
  | .invalidHost _ => true
  | _ => false

def isInvalidUrl : Error → Bool
  | .invalidUrl _ => true
  | _ => false

def isUnsupportedScheme (scheme : String) : Error → Bool
  | .unsupportedScheme actual => actual == scheme
  | _ => false

def isCancelled : Error → Bool
  | .protocolFailed .cancelled => true
  | _ => false

def isDeadlineExpired : Error → Bool
  | .protocolFailed .deadlineExpired => true
  | _ => false

def isBodyTooLarge (limit : Nat) : Error → Bool
  | .protocolFailed (.wire (.bodyTooLarge actual)) => actual == limit
  | _ => false

def isOffOwnerPrecondition : Error → Bool
  | .connectFailed detail =>
      let lower := detail.toLower
      containsSubstring lower "connect:" &&
        containsSubstring lower "is not the carrier loop's owner thread"
  | _ => false

def isUnregisteredLoopPrecondition : Error → Bool
  | .connectFailed detail =>
      let lower := detail.toLower
      containsSubstring lower "connect:" &&
        containsSubstring lower "does not own a registered carrier loop"
  | _ => false

def expectDirectResponse (label : String) (status : Nat) (body : String)
    (outcome : Except Error Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.status.code != status then
        [s!"{label}: expected status {status}, got {response.status.code}"]
       else [])
      ++ (if response.body != utf8 body then
            [s!"{label}: expected body {reprStr body}, got {describeBytes response.body}"]
          else [])
  | .error error =>
      [s!"{label}: expected status {status} body {reprStr body}, got error {reprStr error}"]

def expectDirectError (label : String) (pred : Error → Bool) (detail : String)
    (outcome : Except Error Response) : List String :=
  match outcome with
  | .error error =>
      if pred error then []
      else [s!"{label}: expected {detail}, got error {reprStr error}"]
  | .ok response =>
      [s!"{label}: expected {detail}, got response status {response.status.code}"]

def expectSessionResponse (label : String) (status : Nat) (body : String)
    (outcome : Except (Http.Session.Failure Error) Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.status.code != status then
        [s!"{label}: expected status {status}, got {response.status.code}"]
       else [])
      ++ (if response.body != utf8 body then
            [s!"{label}: expected body {reprStr body}, got {describeBytes response.body}"]
          else [])
  | .error failure =>
      [s!"{label}: expected status {status} body {reprStr body}, got error {reprStr failure}"]

def expectSessionError (label : String) (pred : Error → Bool) (detail : String)
    (outcome : Except (Http.Session.Failure Error) Response) : List String :=
  match outcome with
  | .error (.transport error) =>
      if pred error then []
      else [s!"{label}: expected {detail}, got error {reprStr error}"]
  | .error other =>
      [s!"{label}: expected {detail}, got failure {reprStr other}"]
  | .ok response =>
      [s!"{label}: expected {detail}, got response status {response.status.code}"]

def expectBoundedError (label : String) (pred : Error → Bool) (detail : String)
    (outcome : Except (Http.Session.BoundedFailure (Http.Session.Failure Error)) Response) :
    List String :=
  match outcome with
  | .error (.error (.transport error)) =>
      if pred error then []
      else [s!"{label}: expected {detail}, got error {reprStr error}"]
  | .error (.error other) =>
      [s!"{label}: expected {detail}, got failure {reprStr other}"]
  | .error .cannotEnforceBodyBound =>
      [s!"{label}: expected {detail}, got cannotEnforceBodyBound"]
  | .ok response =>
      [s!"{label}: expected {detail}, got response status {response.status.code}"]

/-! ## Session configuration and controls -/

def baseSessionConfig
    (classify : Error → Http.Session.RetryClass := fun _ => .permanent)
    (policy : Http.Policy.Retry.Policy Nat := { maxAttempts := 1 })
    (trace : Http.Session.TraceEvent Error → IO Unit := fun _ => pure ())
    (prepareHop : Http.Telemetry.HopContext → Request → IO (Array Header) :=
      fun _ _ => pure #[]) :
    Http.Session.Config Error :=
  { classify := classify
    policy := policy
    trace := trace
    telemetry := { prepareHop := prepareHop } }

def plainControlsFactory (e : CheckExecutor) : IO (IO Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (Controls.withoutStop hooks clock)

/-! ## Check-owned in-process Unix-domain peer -/

structure Ready where
  state : Std.Mutex (Option (Except String Unit))
  cv : Std.Condvar

def Ready.new : IO Ready := do
  pure { state := ← Std.Mutex.new (none : Option (Except String Unit)),
         cv := ← Std.Condvar.new }

def Ready.publish (ready : Ready) (value : Except String Unit) : IO Unit := do
  ready.state.atomically do
    if (← get).isNone then
      set (some value)
    ready.cv.notifyAll

def Ready.wait (ready : Ready) : IO (Except String Unit) :=
  ready.state.atomicallyOnce ready.cv
    (pred := do return (← get).isSome)
    (k := do
      match ← get with
      | some value => return value
      | none => return .error "the peer published no startup state")

def findHeadEnd (buf : ByteArray) : Option Nat :=
  let rec go (i : Nat) (fuel : Nat) : Option Nat :=
    match fuel with
    | 0 => none
    | fuel + 1 =>
        if i + 4 > buf.size then none
        else if buf.get! i == 13 && buf.get! (i + 1) == 10 &&
            buf.get! (i + 2) == 13 && buf.get! (i + 3) == 10 then
          some (i + 4)
        else go (i + 1) fuel
  go 0 buf.size

def splitHeaderLine (line : String) : Option (String × String) :=
  match line.splitOn ":" with
  | name :: rest =>
      let value := (String.intercalate ":" rest).trimAscii.toString
      if name.isEmpty then none else some (name, value)
  | [] => none

structure ParsedHead where
  method : String
  target : String
  headers : Array (String × String)

def parseHead (head : ByteArray) : Option ParsedHead :=
  match String.fromUTF8? head with
  | none => none
  | some text =>
      match text.splitOn "\r\n" with
      | [] => none
      | first :: rest =>
          match first.splitOn " " with
          | method :: target :: _ =>
              let headers := (rest.filter (fun line => !line.isEmpty)).filterMap splitHeaderLine
              some { method := method, target := target, headers := headers.toArray }
          | _ => none

def ioAsync {α : Type} (act : IO α) : LeanIn.Task.EAsync IO.Error α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

def eaLift {α : Type} (act : IO α) : TransportLeanin.EA α :=
  LeanIn.Task.EAsync.ofAsync (LeanIn.Task.Async.ofIO act)

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

partial def readRequestHead (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks)
    (buf : ByteArray) : LeanIn.Task.EAsync IO.Error (Option (ByteArray × ByteArray)) := do
  match findHeadEnd buf with
  | some endPos => pure (some (buf.extract 0 endPos, buf.extract endPos buf.size))
  | none =>
      let outcome : Option (Option ByteArray) ← try
          let got? ← LeanIn.Runtime.Conn.recv conn hooks 65536
          pure (some got?)
        catch _ => pure (none : Option (Option ByteArray))
      match outcome with
      | none => pure none
      | some none => pure none
      | some (some chunk) =>
          if chunk.isEmpty then readRequestHead conn hooks buf
          else readRequestHead conn hooks (buf ++ chunk)

def sendWire (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (bytes : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  if bytes.isEmpty then pure ()
  else LeanIn.Runtime.Conn.send conn hooks bytes

def fixedResponse (statusLine : String) (headers : List (String × String)) (body : String) :
    ByteArray :=
  let headerText := headers.foldl (fun acc (name, value) => acc ++ s!"{name}: {value}\r\n") ""
  utf8 s!"HTTP/1.1 {statusLine}\r\n{headerText}Content-Length: {body.toUTF8.size}\r\nConnection: close\r\n\r\n{body}"

structure PeerRequest where
  connId : Nat
  requestLine : String
  method : String
  target : String
  headers : Array (String × String)
  head : ByteArray

def PeerRequest.headerValues (request : PeerRequest) (name : String) : List String :=
  (request.headers.toList.filter
    (fun pair => pair.1.toLower == name.toLower)).map (fun pair => pair.2)

inductive PeerAfter where
  | continue
  | done

abbrev PeerHandler := Nat → LeanIn.Runtime.Conn → LeanIn.Runtime.Hooks → PeerRequest →
  LeanIn.Task.EAsync IO.Error PeerAfter

structure PeerShared where
  handler : PeerHandler
  accepts : Std.Mutex Nat
  requests : Std.Mutex (Array PeerRequest)
  closeState : Std.Mutex (Array Nat)
  closeCv : Std.Condvar
  failure : Std.Mutex (Option String)
  ready : Ready
  pushRef : Std.Mutex (Option (LeanIn.Task.Item → BaseIO Unit))

def PeerShared.recordFailure (shared : PeerShared) (detail : String) : IO Unit := do
  shared.failure.atomically do
    if (← get).isNone then set (some detail)

def PeerShared.recordRequest (shared : PeerShared) (request : PeerRequest) : IO Unit := do
  shared.requests.atomically do
    set ((← get).push request)

def PeerShared.recordClose (shared : PeerShared) (connId : Nat) : IO Unit := do
  shared.closeState.atomically do
    set ((← get).push connId)
    shared.closeCv.notifyAll

def PeerShared.nextConnId (shared : PeerShared) : IO Nat :=
  shared.accepts.atomically do
    let id ← get
    set (id + 1)
    pure id

def PeerShared.push (shared : PeerShared) : IO (LeanIn.Task.Item → BaseIO Unit) := do
  shared.pushRef.atomically do
    match ← get with
    | some push => pure push
    | none => pure (fun _ => pure ())

def finishConn (shared : PeerShared) (connId : Nat) (conn : LeanIn.Runtime.Conn) :
    LeanIn.Task.EAsync IO.Error Unit := do
  ioAsync (try LeanIn.Runtime.Io.close conn catch _ => pure ())
  ioAsync (shared.recordClose connId)

partial def serveConnection (shared : PeerShared) (connId : Nat)
    (conn : LeanIn.Runtime.Conn) (hooks : LeanIn.Runtime.Hooks) (buf : ByteArray) :
    LeanIn.Task.EAsync IO.Error Unit := do
  match ← readRequestHead conn hooks buf with
  | none => finishConn shared connId conn
  | some (head, rest) =>
      match parseHead head with
      | none => do
          ioAsync (shared.recordFailure s!"connection {connId}: the peer could not parse a request head")
          finishConn shared connId conn
      | some parsed => do
          let request : PeerRequest :=
            { connId := connId
              requestLine := s!"{parsed.method} {parsed.target} HTTP/1.1"
              method := parsed.method
              target := parsed.target
              headers := parsed.headers
              head := head }
          ioAsync (shared.recordRequest request)
          let after : PeerAfter ← try
              shared.handler connId conn hooks request
            catch error => do
              ioAsync (shared.recordFailure s!"connection {connId} handler failed: {error}")
              pure .done
          match after with
          | .done => finishConn shared connId conn
          | .continue => serveConnection shared connId conn hooks rest

def unixListenerCapability :
    LeanIn.Net.Listener IO.Error LeanIn.Net.Unix.Listener LeanIn.Runtime.Conn ByteArray :=
  LeanIn.Net.Unix.listener

partial def acceptLoop (shared : PeerShared) (listener : LeanIn.Net.Unix.Listener)
    (hooks : LeanIn.Runtime.Hooks) : LeanIn.Task.EAsync IO.Error Unit := do
  let accepted : Option LeanIn.Runtime.Conn ← try
      let conn ← unixListenerCapability.accept listener
      pure (some conn)
    catch _ => pure none
  match accepted with
  | none => pure ()
  | some conn => do
      let connId ← ioAsync (shared.nextConnId)
      let _ ← LeanIn.Task.MonadAsync.spawn
        (serveConnection shared connId conn hooks ByteArray.empty)
      acceptLoop shared listener hooks

def peerProgram (shared : PeerShared) (path : ByteArray)
    (stopCell : LeanIn.Task.Join Unit) : LeanIn.Task.EAsync IO.Error Unit := do
  let listener ← unixListenerCapability.bind path
  ioAsync (shared.ready.publish (.ok ()))
  let hooks ← ioAsync LeanIn.Runtime.Hooks.new
  let acceptHandle ← LeanIn.Task.MonadAsync.spawn (acceptLoop shared listener hooks)
  let _ ← LeanIn.Task.EAsync.ofAsync (awaitJoinCell stopCell)
  let _ ← try unixListenerCapability.close listener catch _ => pure ()
  let _ ← try LeanIn.Task.MonadAwait.await acceptHandle catch _ => pure ()
  pure ()

def peerThreadMain (ready : Ready) (shared : PeerShared) (path : ByteArray)
    (stopCell : LeanIn.Task.Join Unit) : IO Unit := do
  try
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let peerExecutor ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      shared.pushRef.atomically do
        set (some (LeanIn.Runtime.sharedPush peerExecutor))
      let outcome ← LeanIn.Runtime.runOn lp peerExecutor
        (peerProgram shared path stopCell)
      match outcome with
      | .ok () => pure ()
      | .error error => shared.recordFailure s!"the peer program failed: {error}"
  catch error => do
    ready.publish (.error (toString error))
    shared.recordFailure s!"the peer thread threw: {error}"

structure Peer where
  shared : PeerShared
  stopCell : LeanIn.Task.Join Unit
  thread : _root_.Task (Except IO.Error Unit)
  stopped : Std.Mutex Bool

def startPeer (dir : System.FilePath) (name : String) (handler : PeerHandler) : IO Peer := do
  let pathText := dir.toString ++ "/" ++ name
  let pathBytes := pathText.toUTF8
  if pathBytes.size > 107 then
    throw (IO.userError s!"the Unix socket path {reprStr pathText} is longer than 107 bytes")
  let ready ← Ready.new
  let accepts ← Std.Mutex.new (0 : Nat)
  let requests ← Std.Mutex.new (#[] : Array PeerRequest)
  let closeState ← Std.Mutex.new (#[] : Array Nat)
  let closeCv ← Std.Condvar.new
  let failure ← Std.Mutex.new (none : Option String)
  let pushRef ← Std.Mutex.new (none : Option (LeanIn.Task.Item → BaseIO Unit))
  let shared : PeerShared :=
    { handler := handler
      accepts := accepts
      requests := requests
      closeState := closeState
      closeCv := closeCv
      failure := failure
      ready := ready
      pushRef := pushRef }
  let stopCell ← LeanIn.Task.Join.new (α := Unit)
  let thread ← IO.asTask (peerThreadMain ready shared pathBytes stopCell)
    _root_.Task.Priority.dedicated
  match ← Ready.wait ready with
  | .ok () =>
      let stopped ← Std.Mutex.new (false : Bool)
      pure { shared := shared, stopCell := stopCell, thread := thread, stopped := stopped }
  | .error detail =>
      let _ ← IO.wait thread
      throw (IO.userError s!"the check-owned Unix peer failed to start: {detail}")

def Peer.acceptsCount (peer : Peer) : IO Nat :=
  peer.shared.accepts.atomically do pure (← get)

def Peer.requestsSnapshot (peer : Peer) : IO (Array PeerRequest) :=
  peer.shared.requests.atomically do pure (← get)

def Peer.closesSnapshot (peer : Peer) : IO (Array Nat) :=
  peer.shared.closeState.atomically do pure (← get)

def Peer.failureText? (peer : Peer) : IO (Option String) :=
  peer.shared.failure.atomically do pure (← get)

def Peer.awaitCloses (peer : Peer) (n : Nat) : IO Unit := do
  peer.shared.closeState.atomicallyOnce peer.shared.closeCv
    (pred := do return (← get).size >= n)
    (k := pure ())

def Peer.stop (peer : Peer) : IO (Except IO.Error Unit) := do
  let first ← peer.stopped.atomically do
    let already ← get
    if already then pure false
    else do
      set true
      pure true
  if first then
    let push ← peer.shared.push
    LeanIn.Task.Join.resolveFirst peer.stopCell push ()
  IO.wait peer.thread

def withPeer (dir : System.FilePath) (name : String) (handler : PeerHandler)
    (label : String) (body : Peer → IO (List String)) : IO (List String) := do
  let startResult : Except IO.Error Peer ←
    try pure (.ok (← startPeer dir name handler))
    catch error => pure (.error error)
  match startResult with
  | .error error =>
      pure [s!"{label}: starting the check-owned Unix peer failed: {error}"]
  | .ok peer => do
      let failures ←
        try body peer
        catch error => pure [s!"{label}: the scenario threw: {error}"]
      let stopOutcome ←
        try peer.stop
        catch error => pure (.error (.userError (toString error)))
      let peerFailure? ← peer.failureText?
      let mut all := failures
      match stopOutcome with
      | .error error => all := all ++ [s!"{label}: the peer failed during teardown: {error}"]
      | .ok () => pure ()
      match peerFailure? with
      | some detail => all := all ++ [s!"{label}: the peer recorded a failure: {detail}"]
      | none => pure ()
      pure all

def peerTargets (requests : Array PeerRequest) : List String :=
  requests.toList.map (fun request => request.target)

def traceAttempts (events : Array (Http.Session.TraceEvent Error)) :
    List (Request × Nat × Except Error Response) :=
  events.toList.filterMap fun event =>
    match event with
    | .attempt request number outcome => some (request, number, outcome)
    | .redirect _ _ _ _ => none

def traceHasRedirect (events : Array (Http.Session.TraceEvent Error)) : Bool :=
  events.any fun event =>
    match event with
    | .redirect _ _ _ _ => true
    | .attempt _ _ _ => false

/-! ## UNIX1 — fixed-authority validation and canonicalization -/

def unix1 : IO (List String) := do
  let mut fs : List String := []
  let rejectHost (label host : String) : List String :=
    checkTrue s!"UNIX1 {label}" s!"of? accepted {reprStr host}"
      ((TransportLeanin.Unix.FixedAuthority.of? host 80).isNone)
  let rejectPort (label : String) (port : Nat) : List String :=
    checkTrue s!"UNIX1 {label}" s!"of? accepted localhost:{port}"
      ((TransportLeanin.Unix.FixedAuthority.of? "localhost" port).isNone)
  let acceptCase (label host : String) (port : Nat) (expectedHost : String)
      (expectedPort : Nat) (expectedHeader : String) : List String :=
    match TransportLeanin.Unix.FixedAuthority.of? host port with
    | none => [s!"UNIX1 {label}: expected acceptance of {reprStr host}:{port}, got none"]
    | some authority =>
        checkEq s!"UNIX1 {label} host" expectedHost authority.host
        ++ checkEq s!"UNIX1 {label} port" expectedPort authority.port
        ++ checkEq s!"UNIX1 {label} hostHeader" expectedHeader authority.hostHeader
  fs := fs ++ rejectHost "empty host" ""
  fs := fs ++ rejectHost "bracketed IPv6 host" "[::1]"
  fs := fs ++ rejectHost "whitespace host" "local host"
  fs := fs ++ rejectHost "control host"
    ("local" ++ String.singleton (Char.ofNat 1) ++ "host")
  fs := fs ++ rejectHost "embedded port host" "localhost:80"
  fs := fs ++ rejectHost "malformed IPv6 host" "2001:db8:::1"
  fs := fs ++ rejectHost "malformed IPv6 hex host" "2001:db8::zz"
  fs := fs ++ rejectPort "port 0" 0
  fs := fs ++ rejectPort "port 65536" 65536
  fs := fs ++ acceptCase "canonical localhost default" "localhost" 80 "localhost" 80 "localhost"
  fs := fs ++ acceptCase "uppercase host lowercase" "LOCALHOST" 80 "localhost" 80 "localhost"
  fs := fs ++ acceptCase "non-default port" "localhost" 8080 "localhost" 8080 "localhost:8080"
  fs := fs ++ acceptCase "uppercase IPv6 unbracketed" "2001:DB8::1" 80
    "2001:db8::1" 80 "[2001:db8::1]"
  fs := fs ++ acceptCase "IPv6 non-default port" "2001:db8::1" 8080
    "2001:db8::1" 8080 "[2001:db8::1]:8080"
  fs := fs ++ acceptCase "port 1" "localhost" 1 "localhost" 1 "localhost:1"
  fs := fs ++ acceptCase "port 65535" "localhost" 65535 "localhost" 65535 "localhost:65535"
  match TransportLeanin.Unix.FixedAuthority.of? "localhost" with
  | none => fs := fs ++ ["UNIX1 default port builder: expected acceptance, got none"]
  | some authority =>
      fs := fs ++ checkEq "UNIX1 default port builder port" 80 authority.port
  pure fs

/-! ## UNIX2 — fixed-length exchange and canonical URL/Host mapping -/

def unix2 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let pathBytes := (dir.toString ++ "/u2.sock").toUTF8
  let handler : PeerHandler := fun _ conn hooks _ => do
    sendWire conn hooks (fixedResponse "200 OK" [] "fixed-body")
    pure .continue
  withPeer dir "u2.sock" handler "UNIX2" fun peer => do
    let callerRequest : Request :=
      mkRequest .get "http" "LOCALHOST" (some 80) "/items" (.raw "q=1")
        #[mkHeader "Host" "localhost"]
    let originalUrl := callerRequest.url
    let originalHeaders := callerRequest.headers
    let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let session : Http.Session.Session Error :=
        { config := baseSessionConfig, transport := transport }
      Http.Session.Session.run session callerRequest
    let mut fs := expectSessionResponse "UNIX2 fixed-length exchange" 200 "fixed-body" outcome
    fs := fs ++ checkEq "UNIX2 caller URL unchanged" originalUrl
      { scheme := "http", host := "LOCALHOST", port := some 80, path := "/items",
        query := Query.raw "q=1" }
    fs := fs ++ checkEq "UNIX2 caller headers unchanged" originalHeaders
      #[mkHeader "Host" "localhost"]
    peer.awaitCloses 1
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX2 peer accepted one connection" 1 accepts
    fs := fs ++ checkEq "UNIX2 peer observed one request" 1 requests.size
    fs := fs ++ checkEq "UNIX2 peer closed the connection" [0] closes.toList
    match requests[0]? with
    | none => fs := fs ++ ["UNIX2 wire: the peer recorded no request"]
    | some request =>
        fs := fs ++ checkEq "UNIX2 wire request line" "GET /items?q=1 HTTP/1.1"
          request.requestLine
        fs := fs ++ checkEq "UNIX2 wire Host" ["localhost"] (request.headerValues "Host")
    pure fs

/-! ## UNIX3 — chunked exchange and non-default port -/

def unix3 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 8080
  let pathBytes := (dir.toString ++ "/u3.sock").toUTF8
  let chunked := utf8
    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-Checksum\r\nConnection: close\r\n\r\n6\r\nchunk1\r\n6\r\nchunk2\r\n0\r\nX-Checksum: ok\r\n\r\n"
  let handler : PeerHandler := fun _ conn hooks _ => do
    sendWire conn hooks chunked
    pure .continue
  withPeer dir "u3.sock" handler "UNIX3" fun peer => do
    let request := authorityRequest authority "/chunked"
    let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let session : Http.Session.Session Error :=
        { config := baseSessionConfig, transport := transport }
      Http.Session.Session.run session request
    let mut fs := expectSessionResponse "UNIX3 chunked with trailer" 200 "chunk1chunk2" outcome
    peer.awaitCloses 1
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX3 peer accepted one connection" 1 accepts
    fs := fs ++ checkEq "UNIX3 peer observed one request" 1 requests.size
    fs := fs ++ checkEq "UNIX3 peer closed the connection" [0] closes.toList
    match requests[0]? with
    | none => fs := fs ++ ["UNIX3 wire: the peer recorded no request"]
    | some observed =>
        fs := fs ++ checkEq "UNIX3 wire request line" "GET /chunked HTTP/1.1"
          observed.requestLine
        fs := fs ++ checkEq "UNIX3 wire Host" ["localhost:8080"]
          (observed.headerValues "Host")
    pure fs

/-! ## UNIX4 — authority and Host refusal before connect/write, with acceptance control -/

def unix4 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let pathBytes := (dir.toString ++ "/u4.sock").toUTF8
  let handler : PeerHandler := fun _ conn hooks _ => do
    sendWire conn hooks (fixedResponse "200 OK" [] "control-ok")
    pure .continue
  withPeer dir "u4.sock" handler "UNIX4" fun peer => do
    let absentHost := mkRequest .get "http" "localhost" none "/absent" .empty #[]
    let duplicateHost := mkRequest .get "http" "localhost" none "/duplicate" .empty
      #[mkHeader "Host" "localhost", mkHeader "Host" "localhost"]
    let mismatchHost := mkRequest .get "http" "localhost" none "/mismatch" .empty
      #[mkHeader "Host" "localhost:80"]
    let httpsScheme := mkRequest .get "https" "localhost" (some 80) "/scheme" .empty
      #[mkHeader "Host" "localhost"]
    let hostMismatch := mkRequest .get "http" "other.local" none "/host" .empty
      #[mkHeader "Host" "localhost"]
    let portMismatch := mkRequest .get "http" "localhost" (some 8080) "/port" .empty
      #[mkHeader "Host" "localhost"]
    let control := authorityRequest authority "/control"
    let fs ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let mut fs : List String := []
      fs := fs ++ expectDirectError "UNIX4 direct absent Host" isInvalidHost ".invalidHost"
        (← transport.send absentHost)
      fs := fs ++ expectDirectError "UNIX4 direct duplicate Host" isInvalidHost ".invalidHost"
        (← transport.send duplicateHost)
      fs := fs ++ expectDirectError "UNIX4 direct mismatching Host" isInvalidHost
        ".invalidHost" (← transport.send mismatchHost)
      fs := fs ++ expectDirectError "UNIX4 direct https scheme"
        (isUnsupportedScheme "https") ".unsupportedScheme https"
        (← transport.send httpsScheme)
      fs := fs ++ expectDirectError "UNIX4 direct URL host mismatch" isInvalidUrl
        ".invalidUrl" (← transport.send hostMismatch)
      fs := fs ++ expectDirectError "UNIX4 direct URL port mismatch" isInvalidUrl
        ".invalidUrl" (← transport.send portMismatch)
      fs := fs ++ checkEq "UNIX4 peer accepted zero connections for direct refusals" 0
        (← peer.acceptsCount)
      let runWithTrace (label : String) (request : Request)
          (originalHeaders : Array Header) : IO (List String) := do
        let traceRef ← IO.mkRef (#[] : Array (Http.Session.TraceEvent Error))
        let config := baseSessionConfig
          (trace := fun event => traceRef.modify fun events => events.push event)
        let session : Http.Session.Session Error :=
          { config := config, transport := transport }
        let outcome ← Http.Session.Session.run session request
        let events ← traceRef.get
        let mut inner := expectSessionError label isInvalidHost ".invalidHost" outcome
        let attempts := traceAttempts events
        match attempts with
        | [(traceReq, number, traceOutcome)] =>
            inner := inner ++ checkEq s!"{label} trace attempt number" 1 number
            inner := inner ++ checkEq s!"{label} trace request headers unchanged"
              originalHeaders traceReq.headers
            match traceOutcome with
            | .error error =>
                inner := inner ++ checkTrue s!"{label} trace outcome invalidHost"
                  s!"got {reprStr error}" (isInvalidHost error)
            | .ok response =>
                inner := inner ++
                  [s!"{label} trace outcome: expected .invalidHost, got response status {response.status.code}"]
        | _ =>
            inner := inner ++
              [s!"{label} trace: expected one attempt event, got {attempts.length}"]
        pure inner
      fs := fs ++ (← runWithTrace "UNIX4 session absent Host" absentHost
        absentHost.headers)
      fs := fs ++ (← runWithTrace "UNIX4 session duplicate Host" duplicateHost
        duplicateHost.headers)
      fs := fs ++ (← runWithTrace "UNIX4 session mismatching Host" mismatchHost
        mismatchHost.headers)
      fs := fs ++ checkEq "UNIX4 peer accepted zero connections for all refusals" 0
        (← peer.acceptsCount)
      let session : Http.Session.Session Error :=
        { config := baseSessionConfig, transport := transport }
      let controlOutcome ← Http.Session.Session.run session control
      fs := fs ++ expectSessionResponse "UNIX4 acceptance control" 200 "control-ok"
        controlOutcome
      pure fs
    peer.awaitCloses 1
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    let mut all := fs
    all := all ++ checkEq "UNIX4 peer accepted one connection (control only)" 1 accepts
    all := all ++ checkEq "UNIX4 peer observed one request (control only)" 1 requests.size
    all := all ++ checkEq "UNIX4 peer closed the control connection" [0] closes.toList
    match requests[0]? with
    | none => all := all ++ ["UNIX4 control wire: the peer recorded no request"]
    | some observed =>
        all := all ++ checkEq "UNIX4 control wire request line" "GET /control HTTP/1.1"
          observed.requestLine
        all := all ++ checkEq "UNIX4 control wire Host" ["localhost"]
          (observed.headerValues "Host")
    pure all

/-! ## UNIX5 — same-authority redirect follow vs absent-Host refusal -/

def unix5 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let handlerA : PeerHandler := fun _ conn hooks request => do
    if request.target == "/start" then
      sendWire conn hooks (fixedResponse "302 Found" [("Location", "/final")] "")
    else
      sendWire conn hooks (fixedResponse "200 OK" [] "redirected")
    pure .continue
  let fsA ← withPeer dir "u5a.sock" handlerA "UNIX5" fun peer => do
    let pathBytes := (dir.toString ++ "/u5a.sock").toUTF8
    let request := authorityRequest authority "/start"
    let traceRef ← IO.mkRef (#[] : Array (Http.Session.TraceEvent Error))
    let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let config := baseSessionConfig
        (trace := fun event => traceRef.modify fun events => events.push event)
        (prepareHop := fun _ _ => pure #[mkHeader "Host" authority.hostHeader])
      let session : Http.Session.Session Error := { config := config, transport := transport }
      Http.Session.Session.run session request
    let mut fs := expectSessionResponse "UNIX5 with Host hook follows same-authority redirect"
      200 "redirected" outcome
    let events ← traceRef.get
    fs := fs ++ checkTrue "UNIX5 with Host hook trace records a redirect"
      "no redirect event in trace" (traceHasRedirect events)
    peer.awaitCloses 2
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX5 with Host hook peer accepted two connections" 2 accepts
    fs := fs ++ checkEq "UNIX5 with Host hook peer targets" ["/start", "/final"]
      (peerTargets requests)
    fs := fs ++ checkEq "UNIX5 with Host hook both wire Hosts" [["localhost"], ["localhost"]]
      (requests.toList.map fun observed => observed.headerValues "Host")
    let closeList := closes.toList
    fs := fs ++ checkTrue "UNIX5 with Host hook both connections closed"
      s!"closes {repr closeList}" (closeList.length == 2 && closeList.contains 0 &&
        closeList.contains 1)
    pure fs
  let handlerB : PeerHandler := fun _ conn hooks request => do
    if request.target == "/start" then
      sendWire conn hooks (fixedResponse "302 Found" [("Location", "/final")] "")
    else
      sendWire conn hooks (fixedResponse "200 OK" [] "unexpected")
    pure .continue
  let fsB ← withPeer dir "u5b.sock" handlerB "UNIX5" fun peer => do
    let pathBytes := (dir.toString ++ "/u5b.sock").toUTF8
    let request := authorityRequest authority "/start"
    let traceRef ← IO.mkRef (#[] : Array (Http.Session.TraceEvent Error))
    let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let config := baseSessionConfig
        (trace := fun event => traceRef.modify fun events => events.push event)
      let session : Http.Session.Session Error := { config := config, transport := transport }
      Http.Session.Session.run session request
    let mut fs := expectSessionError "UNIX5 without Host hook refuses followed hop"
      isInvalidHost ".invalidHost" outcome
    let events ← traceRef.get
    let followed := (traceAttempts events).filter fun entry =>
      entry.1.url.path == "/final"
    match followed with
    | [(finalReq, _, finalOutcome)] =>
        fs := fs ++ checkEq "UNIX5 followed hop carries no injected Host"
          (#[] : Array String) (finalReq.headerValues "Host")
        match finalOutcome with
        | .error error =>
            fs := fs ++ checkTrue "UNIX5 followed hop outcome is invalidHost"
              s!"got {reprStr error}" (isInvalidHost error)
        | .ok response =>
            fs := fs ++ [s!"UNIX5 followed hop: expected .invalidHost, got status {response.status.code}"]
    | _ =>
        fs := fs ++ [s!"UNIX5 followed hop trace: expected one /final attempt, got {followed.length}"]
    peer.awaitCloses 1
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX5 without Host hook peer accepted one connection" 1 accepts
    fs := fs ++ checkEq "UNIX5 without Host hook peer targets" ["/start"] (peerTargets requests)
    fs := fs ++ checkEq "UNIX5 without Host hook peer closed initial connection" [0] closes.toList
    pure fs
  pure (fsA ++ fsB)

/-! ## UNIX6 — cross-authority redirect refusal and credential stripping -/

def unix6 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let pathBytes := (dir.toString ++ "/u6.sock").toUTF8
  let handler : PeerHandler := fun _ conn hooks _ => do
    sendWire conn hooks
      (fixedResponse "302 Found" [("Location", "http://other.example/other")] "")
    pure .continue
  withPeer dir "u6.sock" handler "UNIX6" fun peer => do
    let initial := authorityRequest authority "/secret" .empty
      #[mkHeader "Authorization" "Bearer secret",
        mkHeader "Cookie" "session=secret",
        mkHeader "Proxy-Authorization" "Basic secret"]
    let traceRef ← IO.mkRef (#[] : Array (Http.Session.TraceEvent Error))
    let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let config := baseSessionConfig
        (trace := fun event => traceRef.modify fun events => events.push event)
        (prepareHop := fun _ _ => pure #[mkHeader "Host" authority.hostHeader])
      let session : Http.Session.Session Error := { config := config, transport := transport }
      Http.Session.Session.run session initial
    let mut fs := expectSessionError "UNIX6 cross-authority redirect refusal"
      isInvalidUrl ".invalidUrl" outcome
    let events ← traceRef.get
    let foreignAttempts := (traceAttempts events).filter fun entry =>
      entry.1.url.host.toLower == "other.example"
    match foreignAttempts with
    | [(foreignReq, _, foreignOutcome)] =>
        fs := fs ++ checkEq "UNIX6 followed hop URL host" "other.example"
          foreignReq.url.host.toLower
        fs := fs ++ checkEq "UNIX6 followed hop URL path" "/other" foreignReq.url.path
        fs := fs ++ checkEq "UNIX6 followed hop strips Authorization"
          (#[] : Array String) (foreignReq.headerValues "Authorization")
        fs := fs ++ checkEq "UNIX6 followed hop strips Cookie"
          (#[] : Array String) (foreignReq.headerValues "Cookie")
        fs := fs ++ checkEq "UNIX6 followed hop strips Proxy-Authorization"
          (#[] : Array String) (foreignReq.headerValues "Proxy-Authorization")
        fs := fs ++ checkEq "UNIX6 followed hop Host is supplied by caller hook"
          (#["localhost"] : Array String) (foreignReq.headerValues "Host")
        match foreignOutcome with
        | .error error =>
            fs := fs ++ checkTrue "UNIX6 followed hop outcome is invalidUrl"
              s!"got {reprStr error}" (isInvalidUrl error)
        | .ok response =>
            fs := fs ++ [s!"UNIX6 followed hop: expected .invalidUrl, got status {response.status.code}"]
    | _ =>
        fs := fs ++ [s!"UNIX6 followed hop trace: expected one foreign attempt, got {foreignAttempts.length}"]
    peer.awaitCloses 1
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX6 peer accepted one connection" 1 accepts
    fs := fs ++ checkEq "UNIX6 peer observed only the initial request" ["/secret"]
      (peerTargets requests)
    fs := fs ++ checkEq "UNIX6 peer closed the initial connection" [0] closes.toList
    match requests[0]? with
    | none => fs := fs ++ ["UNIX6 initial wire: the peer recorded no request"]
    | some observed =>
        fs := fs ++ checkEq "UNIX6 initial wire Authorization" ["Bearer secret"]
          (observed.headerValues "Authorization")
        fs := fs ++ checkEq "UNIX6 initial wire Cookie" ["session=secret"]
          (observed.headerValues "Cookie")
        fs := fs ++ checkEq "UNIX6 initial wire Proxy-Authorization" ["Basic secret"]
          (observed.headerValues "Proxy-Authorization")
    pure fs

/-! ## UNIX7 — retry preservation with fresh carriers -/

def unix7 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let pathBytes := (dir.toString ++ "/u7.sock").toUTF8
  let handler : PeerHandler := fun connId conn hooks _ => do
    if connId == 0 then do
      let _ ← try LeanIn.Runtime.Conn.shutdown conn hooks catch _ => pure ()
      pure .done
    else do
      sendWire conn hooks (fixedResponse "200 OK" [] "retried")
      pure .continue
  withPeer dir "u7.sock" handler "UNIX7" fun peer => do
    let request := authorityRequest authority "/retry"
    let traceRef ← IO.mkRef (#[] : Array (Http.Session.TraceEvent Error))
    let sleepCalls ← IO.mkRef ([] : List Nat)
    let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let baseConfig := baseSessionConfig
        (classify := fun _ => .retryable)
        (policy := { maxAttempts := 2, initialDelayMs := 0, maxDelayMs := 0 })
        (trace := fun event => traceRef.modify fun events => events.push event)
      let config := { baseConfig with
        sleep := fun delay => sleepCalls.modify fun calls => calls ++ [delay] }
      let session : Http.Session.Session Error := { config := config, transport := transport }
      Http.Session.Session.run session request
    let mut fs := expectSessionResponse "UNIX7 retry replay" 200 "retried" outcome
    peer.awaitCloses 2
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX7 peer accepted two connections" 2 accepts
    fs := fs ++ checkEq "UNIX7 peer observed two requests" ["/retry", "/retry"]
      (peerTargets requests)
    let closeList := closes.toList
    fs := fs ++ checkTrue "UNIX7 both connections closed"
      s!"closes {repr closeList}" (closeList.length == 2 && closeList.contains 0 &&
        closeList.contains 1)
    let delays ← sleepCalls.get
    fs := fs ++ checkEq "UNIX7 replay delay is zero" [0] delays
    let events ← traceRef.get
    let attempts := traceAttempts events
    fs := fs ++ checkEq "UNIX7 trace records two attempts" 2 attempts.length
    let numbers := attempts.map fun entry =>
      match entry with
      | (_, number, _) => number
    fs := fs ++ checkEq "UNIX7 attempt numbers" [1, 2] numbers
    match attempts with
    | [(_, _, firstOutcome), (_, _, secondOutcome)] =>
        fs := fs ++ (match firstOutcome with
          | .error _ => []
          | .ok response =>
              [s!"UNIX7 first attempt: expected a transport error, got status {response.status.code}"])
        fs := fs ++ (match secondOutcome with
          | .ok response =>
              (if response.status.code != 200 then
                [s!"UNIX7 second attempt: expected status 200, got {response.status.code}"]
               else [])
              ++ (if response.body != utf8 "retried" then
                    [s!"UNIX7 second attempt: expected body \"retried\", got {describeBytes response.body}"]
                  else [])
          | .error error =>
              [s!"UNIX7 second attempt: expected a response, got {reprStr error}"])
    | _ => pure ()
    pure fs

/-! ## UNIX8 — bounded body limit and capability surface -/

def unix8 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let pathBytes := (dir.toString ++ "/u8.sock").toUTF8
  let handler : PeerHandler := fun _ conn hooks request => do
    if request.target == "/over" then
      sendWire conn hooks (fixedResponse "200 OK" [] "0123456789")
    else
      sendWire conn hooks (fixedResponse "200 OK" [] "abc")
    pure .continue
  withPeer dir "u8.sock" handler "UNIX8" fun peer => do
    let requestOver := authorityRequest authority "/over"
    let requestUnder := authorityRequest authority "/under"
    let fs ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let controlsFactory ← plainControlsFactory e
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let mut fs : List String := []
      fs := fs ++ checkTrue "UNIX8 sendBounded? present" "sendBounded? is none"
        transport.sendBounded?.isSome
      fs := fs ++ checkTrue "UNIX8 sendSource? absent" "sendSource? is some"
        transport.sendSource?.isNone
      fs := fs ++ checkTrue "UNIX8 openStream? absent" "openStream? is some"
        transport.openStream?.isNone
      fs := fs ++ checkTrue "UNIX8 openStreamPolicy? absent" "openStreamPolicy? is some"
        transport.openStreamPolicy?.isNone
      let session : Http.Session.Session Error :=
        { config := baseSessionConfig, transport := transport }
      let overOutcome ← Http.Session.Session.runWithBodyLimit session requestOver 6
      fs := fs ++ expectBoundedError "UNIX8 over-limit body" (isBodyTooLarge 6)
        ".protocolFailed (.wire (.bodyTooLarge 6))" overOutcome
      let underOutcome ← Http.Session.Session.runWithBodyLimit session requestUnder 6
      fs := fs ++ (match underOutcome with
        | .ok response =>
            (if response.status.code != 200 then
              [s!"UNIX8 under-limit body: expected status 200, got {response.status.code}"]
             else [])
            ++ (if response.body != utf8 "abc" then
                  [s!"UNIX8 under-limit body: expected body \"abc\", got {describeBytes response.body}"]
                else [])
        | .error failure =>
            [s!"UNIX8 under-limit body: expected 200 body \"abc\", got error {reprStr failure}"])
      pure fs
    peer.awaitCloses 2
    let accepts ← peer.acceptsCount
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    let mut all := fs
    all := all ++ checkEq "UNIX8 peer accepted two connections" 2 accepts
    all := all ++ checkEq "UNIX8 peer observed two requests" ["/over", "/under"]
      (peerTargets requests)
    let closeList := closes.toList
    all := all ++ checkTrue "UNIX8 both connections closed"
      s!"closes {repr closeList}" (closeList.length == 2 && closeList.contains 0 &&
        closeList.contains 1)
    pure all

/-! ## UNIX9 — owner-lane precondition and `connectPinned` -/

def unix9 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let pathBytes := (dir.toString ++ "/u9.sock").toUTF8
  let handler : PeerHandler := fun _ conn hooks _ => do
    sendWire conn hooks (fixedResponse "200 OK" [] "owner-ok")
    pure .continue
  withPeer dir "u9.sock" handler "UNIX9" fun peer => do
    let controlsFactory ← plainControlsFactory e
    let requestOwner := authorityRequest authority "/owner"
    let (fsOwner, transport) ← LeanIn.Runtime.withCarrierLoop fun lp => do
      let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
        controlsFactory
      let ownerOutcome ← transport.send requestOwner
      let mut fs := expectDirectResponse "UNIX9 owner-thread send" 200 "owner-ok"
        ownerOutcome
      let offRequest := authorityRequest authority "/off-owner"
      let offTask ← IO.asTask (transport.send offRequest) _root_.Task.Priority.dedicated
      let offOutcome ← IO.wait offTask
      match offOutcome with
      | .ok outcome =>
          fs := fs ++ expectDirectError "UNIX9 off-owner send" isOffOwnerPrecondition
            "typed .connectFailed naming the owner-thread precondition" outcome
      | .error error =>
          fs := fs ++ [s!"UNIX9 off-owner send raised: {error}"]
      fs := fs ++ checkEq "UNIX9 off-owner refusal accepts zero additional connections" 1
        (← peer.acceptsCount)
      pure (fs, transport)
    let unregisteredOutcome ← transport.send (authorityRequest authority "/unregistered")
    let mut fs := fsOwner
    fs := fs ++ expectDirectError "UNIX9 unregistered-loop send" isUnregisteredLoopPrecondition
      "typed .connectFailed naming the registered-carrier-loop precondition"
      unregisteredOutcome
    fs := fs ++ checkEq "UNIX9 unregistered-loop refusal accepts zero additional connections" 1
      (← peer.acceptsCount)
    peer.awaitCloses 1
    let requests ← peer.requestsSnapshot
    let closes ← peer.closesSnapshot
    fs := fs ++ checkEq "UNIX9 peer observed only the owner request" ["/owner"]
      (peerTargets requests)
    fs := fs ++ checkEq "UNIX9 peer closed the owner connection" [0] closes.toList
    pure fs

/-! ## UNIX10 — cancellation, deadline, and bounded close -/

def yieldRound : LeanIn.Task.EAsync IO.Error Unit := do
  let task ← LeanIn.Task.MonadAsync.spawn
    (pure () : LeanIn.Task.EAsync IO.Error Unit)
  let _ ← LeanIn.Task.MonadAwait.await task
  pure ()

partial def waitPendingAndThen (hc : LeanIn.Runtime.HarnessClock) (action : IO Unit) :
    LeanIn.Task.EAsync IO.Error Unit := do
  let pending ← ioAsync (LeanIn.Runtime.HarnessClock.pending hc)
  if pending == 0 then do
    yieldRound
    waitPendingAndThen hc action
  else do
    ioAsync action
    pure ()

def advanceHarness (hc : LeanIn.Runtime.HarnessClock) : IO Unit := do
  let _ ← LeanIn.Runtime.HarnessClock.advance hc
  pure ()

def makeScriptedTransport
    (responses : List (Except LeanIn.Net.Error (Option (Option ByteArray))))
    (closeFailure : Option Error := none) :
    IO (TransportLeanin.Transport × IO.Ref Nat × IO.Ref Nat) := do
  let reads ← IO.mkRef (0 : Nat)
  let closes ← IO.mkRef (0 : Nat)
  let sends ← IO.mkRef (0 : Nat)
  let recv : Controls → LeanIn.Runtime.Clock → Option Std.Time.Millisecond.Offset →
      TransportLeanin.EA (Except LeanIn.Net.Error (Option (Option ByteArray))) :=
    fun _ _ _ => do
      let index ← eaLift (reads.modifyGet fun n => (n, n + 1))
      match responses[index]? with
      | some outcome => pure outcome
      | none => pure (.ok (some none))
  let send : ByteArray → TransportLeanin.EA Unit :=
    fun _ => do
      let _ ← eaLift (sends.modifyGet fun n => (n, n + 1))
      pure ()
  let close : Unit → TransportLeanin.EA Unit :=
    fun () => do
      let _ ← eaLift (closes.modifyGet fun n => (n, n + 1))
      match closeFailure with
      | none => pure ()
      | some error => throw error
  pure ({ recv := recv, send := send, close := close }, closes, sends)

def unix10 (dir : System.FilePath) (e : CheckExecutor) : IO (List String) := do
  let authority ← requireAuthority "localhost" 80
  let mut all : List String := []
  -- (a) cancellation wakes a parked read and the carrier is still closed.
  let fsCancel ← do
    let pathBytes := (dir.toString ++ "/u10a.sock").toUTF8
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let controlsCell ← Std.Mutex.new (none : Option Controls)
    let controlsCount ← IO.mkRef (0 : Nat)
    let controlsFactory : IO Controls := do
      let controls ← Controls.withoutStop hooks clock
      let _ ← controlsCount.modifyGet fun n => (n, n + 1)
      let bounded :=
        { controls with readDeadline := some (Std.Time.Millisecond.Offset.ofNat 3_600_000) }
      controlsCell.atomically do set (some bounded)
      pure bounded
    let handler : PeerHandler := fun connId conn hooks _ => do
      if connId == 0 then do
        let recorded ← ioAsync (controlsCell.atomically do pure (← get))
        match recorded with
        | some controls =>
            waitPendingAndThen hc (LeanIn.Task.Cancel.cancel controls.stop.token)
        | none =>
            throw (IO.userError "UNIX10 cancellation: no Controls were recorded")
        pure .continue
      else do
        sendWire conn hooks (fixedResponse "200 OK" [] "after-cancel")
        pure .continue
    withPeer dir "u10a.sock" handler "UNIX10" fun peer => do
      let (cancelFs, afterFs) ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
          controlsFactory
        let session : Http.Session.Session Error :=
          { config := baseSessionConfig, transport := transport }
        let cancelOutcome ← Http.Session.Session.run session
          (authorityRequest authority "/cancel")
        let mut fs := expectSessionError "UNIX10 cancellation" isCancelled
          ".protocolFailed .cancelled" cancelOutcome
        peer.awaitCloses 1
        fs := fs ++ checkEq "UNIX10 cancellation peer closed connection 0" [0]
          (← peer.closesSnapshot).toList
        let afterOutcome ← Http.Session.Session.run session
          (authorityRequest authority "/after")
        pure (fs, expectSessionResponse "UNIX10 exchange after cancellation" 200
          "after-cancel" afterOutcome)
      peer.awaitCloses 2
      let mut fs := cancelFs ++ afterFs
      fs := fs ++ checkEq "UNIX10 cancellation peer accepted two connections" 2
        (← peer.acceptsCount)
      fs := fs ++ checkEq "UNIX10 cancellation peer observed two requests"
        ["/cancel", "/after"] (peerTargets (← peer.requestsSnapshot))
      fs := fs ++ checkEq "UNIX10 two fresh Controls obtained" 2 (← controlsCount.get)
      let closeList := (← peer.closesSnapshot).toList
      fs := fs ++ checkTrue "UNIX10 cancellation both connections closed"
        s!"closes {repr closeList}" (closeList.length == 2 && closeList.contains 0 &&
          closeList.contains 1)
      pure fs
  all := all ++ fsCancel
  -- (b) relative read deadline driven by the harness clock.
  let fsRelative ← do
    let pathBytes := (dir.toString ++ "/u10b.sock").toUTF8
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let controlsFactory : IO Controls := do
      let controls ← Controls.withoutStop hooks clock
      pure { controls with readDeadline := some (Std.Time.Millisecond.Offset.ofNat 10) }
    let handler : PeerHandler := fun _ _ _ _ => do
      waitPendingAndThen hc (advanceHarness hc)
      pure .continue
    withPeer dir "u10b.sock" handler "UNIX10" fun peer => do
      let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
          controlsFactory
        let session : Http.Session.Session Error :=
          { config := baseSessionConfig, transport := transport }
        Http.Session.Session.run session
          (authorityRequest authority "/deadline-relative")
      let mut fs := expectSessionError "UNIX10 relative read deadline" isDeadlineExpired
        ".protocolFailed .deadlineExpired" outcome
      peer.awaitCloses 1
      fs := fs ++ checkEq "UNIX10 relative deadline peer accepted one connection" 1
        (← peer.acceptsCount)
      fs := fs ++ checkEq "UNIX10 relative deadline peer closed connection" [0]
        (← peer.closesSnapshot).toList
      pure fs
  all := all ++ fsRelative
  -- (c) absolute deadline reached after connect and request.
  let fsAbsolute ← do
    let pathBytes := (dir.toString ++ "/u10c.sock").toUTF8
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let controlsFactory : IO Controls := do
      let controls ← Controls.withoutStop hooks clock
      pure { controls with deadlineAt := some 50_000_000 }
    let handler : PeerHandler := fun _ _ _ _ => do
      waitPendingAndThen hc (advanceHarness hc)
      pure .continue
    withPeer dir "u10c.sock" handler "UNIX10" fun peer => do
      let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
          controlsFactory
        let session : Http.Session.Session Error :=
          { config := baseSessionConfig, transport := transport }
        Http.Session.Session.run session
          (authorityRequest authority "/deadline-absolute")
      let mut fs := expectSessionError "UNIX10 absolute deadline" isDeadlineExpired
        ".protocolFailed .deadlineExpired" outcome
      peer.awaitCloses 1
      fs := fs ++ checkEq "UNIX10 absolute deadline peer accepted one connection" 1
        (← peer.acceptsCount)
      fs := fs ++ checkEq "UNIX10 absolute deadline peer closed connection" [0]
        (← peer.closesSnapshot).toList
      pure fs
  all := all ++ fsAbsolute
  -- (d) absolute deadline already expired before connect.
  let fsPreConnect ← do
    let pathBytes := (dir.toString ++ "/u10d.sock").toUTF8
    let hooks ← LeanIn.Runtime.Hooks.new
    let hc ← LeanIn.Runtime.HarnessClock.new
    let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
    let controlsFactory : IO Controls := do
      let controls ← Controls.withoutStop hooks clock
      pure { controls with deadlineAt := some 0 }
    let handler : PeerHandler := fun _ conn hooks _ => do
      sendWire conn hooks (fixedResponse "200 OK" [] "unexpected")
      pure .continue
    withPeer dir "u10d.sock" handler "UNIX10" fun peer => do
      let outcome ← LeanIn.Runtime.withCarrierLoop fun lp => do
        let transport := TransportLeanin.Unix.sessionTransport pathBytes authority {} e lp
          controlsFactory
        transport.send (authorityRequest authority "/deadline-pre")
      let mut fs := expectDirectError "UNIX10 pre-connect absolute deadline"
        (fun error => error == Error.connectFailed "connect: the deadline expired")
        ".connectFailed \"connect: the deadline expired\"" outcome
      let accepts ← peer.acceptsCount
      fs := fs ++ checkEq "UNIX10 pre-connect deadline accepts zero connections" 0 accepts
      fs := fs ++ checkEq "UNIX10 pre-connect deadline observes zero requests" 0
        (← peer.requestsSnapshot).size
      pure fs
  all := all ++ fsPreConnect
  -- (e) exchangeOverTransport close-count seam over supplied scripted transports.
  let fsClose ← do
    let controlsFactory ← plainControlsFactory e
    let exchangeRequest := mkRequest .get "http" "localhost" none "/close" .empty
      #[mkHeader "Host" "localhost"]
    let badRequest := mkRequest .get "ftp" "localhost" none "/bad" .empty
      #[mkHeader "Host" "localhost"]
    LeanIn.Runtime.withCarrierLoop fun lp => do
      let mut fs : List String := []
      let controls1 ← controlsFactory
      let (t1, closes1, _) ← makeScriptedTransport
        [.ok (some (some (fixedResponse "200 OK" [] "ok")))] none
      let out1 ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} exchangeRequest controls1 t1 none)
      fs := fs ++ expectDirectResponse "UNIX10 close-seam success" 200 "ok" out1
      fs := fs ++ checkEq "UNIX10 close-seam success close count" 1 (← closes1.get)
      let controls2 ← controlsFactory
      let (t2, closes2, sends2) ← makeScriptedTransport [] none
      let out2 ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} badRequest controls2 t2 none)
      fs := fs ++ expectDirectError "UNIX10 close-seam validation refusal"
        (isUnsupportedScheme "ftp") ".unsupportedScheme ftp" out2
      fs := fs ++ checkEq "UNIX10 close-seam validation refusal close count" 1
        (← closes2.get)
      fs := fs ++ checkEq "UNIX10 close-seam validation refusal send count" 0
        (← sends2.get)
      let controls3 ← controlsFactory
      let (t3, closes3, _) ← makeScriptedTransport
        [.error (.io "injected read failure")] none
      let out3 ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} exchangeRequest controls3 t3 none)
      fs := fs ++ expectDirectError "UNIX10 close-seam read failure"
        (fun error => match error with
          | .receiveFailed detail => detail == "injected read failure"
          | _ => false)
        ".receiveFailed \"injected read failure\"" out3
      fs := fs ++ checkEq "UNIX10 close-seam read failure close count" 1 (← closes3.get)
      let controls3b ← controlsFactory
      let (t3b, closes3b, _) ← makeScriptedTransport
        [.ok (some (some (utf8 "NOT HTTP\r\n\r\n")))] none
      let out3b ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} exchangeRequest controls3b t3b none)
      fs := fs ++ expectDirectError "UNIX10 close-seam protocol failure"
        (fun error => match error with
          | .protocolFailed _ => true
          | _ => false)
        ".protocolFailed" out3b
      fs := fs ++ checkEq "UNIX10 close-seam protocol failure close count" 1
        (← closes3b.get)
      let controls4 ← controlsFactory
      let (t4, closes4, _) ← makeScriptedTransport
        [.ok (some (some (fixedResponse "200 OK" [] "0123456789")))] none
      let out4 ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} exchangeRequest controls4 t4 (some 6))
      fs := fs ++ expectDirectError "UNIX10 close-seam over-limit"
        (isBodyTooLarge 6) ".protocolFailed (.wire (.bodyTooLarge 6))" out4
      fs := fs ++ checkEq "UNIX10 close-seam over-limit close count" 1 (← closes4.get)
      let controls5 ← controlsFactory
      let (t5, closes5, _) ← makeScriptedTransport
        [.error (.io "injected read failure")]
        (some (.cleanupFailed "injected close failure"))
      let out5 ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} exchangeRequest controls5 t5 none)
      fs := fs ++ expectDirectError "UNIX10 close-seam joined close failure"
        (fun error => match error with
          | .cleanupFailed detail =>
              detail == "carrier read failed: injected read failure; releasing the carrier failed: injected close failure"
          | _ => false)
        ".cleanupFailed naming both primary and cleanup failures" out5
      fs := fs ++ checkEq "UNIX10 close-seam joined close failure close count" 1
        (← closes5.get)
      let controls6 ← controlsFactory
      let (t6, closes6, _) ← makeScriptedTransport
        [.ok (some (some (fixedResponse "200 OK" [] "ok")))]
        (some (.cleanupFailed "injected success close failure"))
      let out6 ← LeanIn.Runtime.runOn lp e
        (TransportLeanin.exchangeOverTransport {} exchangeRequest controls6 t6 none)
      fs := fs ++ expectDirectError "UNIX10 close-seam success close failure"
        (fun error => error == Error.cleanupFailed "injected success close failure")
        ".cleanupFailed \"injected success close failure\"" out6
      fs := fs ++ checkEq "UNIX10 close-seam success close failure close count" 1
        (← closes6.get)
      pure fs
  all := all ++ fsClose
  pure all

/-! ## Runner -/

def runAll (dir : System.FilePath) : IO (List (String × List String)) := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  let mut rows : List (String × List String) := []
  let r1 ← unix1
  rows := rows ++ [("UNIX1", r1)]
  let r2 ← unix2 dir e
  rows := rows ++ [("UNIX2", r2)]
  let r3 ← unix3 dir e
  rows := rows ++ [("UNIX3", r3)]
  let r4 ← unix4 dir e
  rows := rows ++ [("UNIX4", r4)]
  let r5 ← unix5 dir e
  rows := rows ++ [("UNIX5", r5)]
  let r6 ← unix6 dir e
  rows := rows ++ [("UNIX6", r6)]
  let r7 ← unix7 dir e
  rows := rows ++ [("UNIX7", r7)]
  let r8 ← unix8 dir e
  rows := rows ++ [("UNIX8", r8)]
  let r9 ← unix9 dir e
  rows := rows ++ [("UNIX9", r9)]
  let r10 ← unix10 dir e
  rows := rows ++ [("UNIX10", r10)]
  LeanIn.Runtime.Io.stop
  pure rows

def run : IO UInt32 := do
  let dir ← IO.FS.createTempDir
  let code ←
    try
      let rows ← runAll dir
      let mut failedIds : List String := []
      for (id, failures) in rows do
        if !(← reportRow id failures) then
          failedIds := failedIds ++ [id]
      let ok := failedIds.isEmpty
      IO.println (if ok then
        "PASS transport-leanin-unix-carrier-contract: all scenarios passed"
      else
        s!"FAIL transport-leanin-unix-carrier-contract: failed scenarios {String.intercalate ", " failedIds}")
      pure (if ok then (0 : UInt32) else 1)
    catch error =>
      IO.println s!"FAIL UNIX-setup: {error}"
      pure (1 : UInt32)
  try IO.FS.removeDirAll dir catch _ => pure ()
  pure code

end UnixCarrierContract

def main : IO UInt32 := UnixCarrierContract.run
