/-
  Loopback behavior contract for HTTP/2 client receive-window scaling, credit batching and the
  preserved HTTP/1.1 pool route on the public `TransportLeanin.Client` facade.

  Actor: Lean caller tasks on a shared `LeanIn.Runtime.Executor` driving the public
  `Standalone`, `Client`, `ConnectionConfig`, `StreamHandle` and `StreamOptions` values; the
  wire actor is the check-owned `ClientH2ReceiveWindowPeer` process compiled from
  `ClientH2ReceiveWindowPeer.c`, bound to loopback `127.0.0.1` on an ephemeral port.

  Boundary: public `Standalone.new`/`run`/`openStream`/`close`, `Client.new`/`run`/`close`,
  `ConnectionConfig.h2ReceiveWindow` and `ConnectionConfig.poolKey`,
  `Standalone.Config.h2ReceiveWindow`, typed `TransportLeanin.Client.Error` and
  `Http.Session` failure/event values, `StreamHandle` operations, `StreamOptions`, and the
  peer's accepted-connection, ALPN, client SETTINGS/WINDOW_UPDATE/DATA/RST, request, credit-wait
  and per-stream statistics lines. No private connection, lane, queue, mutex or backend state is
  named.

  Rows (each prints one `PASS <id>` or `FAIL <id>: detail` line; the process exits nonzero on
  any FAIL):
  * `client-rw-refusal-poolkey`: invalid `h2ReceiveWindow` is refused typed with detail naming
    the field and value before any peer accept on `Standalone.new` and on a `Client` request;
    configs differing only in `h2ReceiveWindow` produce distinct `PoolKey` values; explicit
    `.http1` ignores the invalid H2 setting and completes an HTTP/1.1 request.
  * `client-rw-many-streams`: tuned TLS `.negotiate` advertises SETTINGS_INITIAL_WINDOW_SIZE
    262144 and stream-0 WINDOW_UPDATE 1048576-65535, completes 8/16/32 concurrent small/large
    `.streaming` retaining responses with exact bytes on one accepted connection, emits fewer
    batched WINDOW_UPDATEs than DATA frames for each large response with exact restored sums,
    and a default config control advertises no INITIAL_WINDOW_SIZE.
  * `client-rw-nonretaining-backpressure`: a paused non-retaining stream stalls at the configured
    stream receive window while a sibling completes, consuming it restores credit and delivers
    exact bytes, `coalesceChunkSize` none vs 65536 preserve exact bytes and summed credit, and a
    `maxBodyBytes` crossing is a sticky stream-scoped refusal resetting only that stream over a
    reusable connection.
  * `client-rw-peer-window-settings`: a zero server initial window parks a request upload until
    a peer WINDOW_UPDATE and resumes to the exact peer-observed body, the response is received
    under the tuned client window, a peer SETTINGS overflow fails connection-level typed, and a
    small peer window still receives the tuned response.
  * `client-rw-reset-goaway-sibling`: a peer RST_STREAM, caller cancel and caller deadline each
    scope to their own stream while the sibling and a later request complete on one connection.
  * `client-rw-h1-pool-control`: `.negotiate` against an HTTP/1.1-only ALPN peer completes
    concurrent gated requests at `maxConnections` 1/2/4/8 within the pool bound with no H3 offered
    and tuned/invalid H2 settings not changing H1 behavior, while explicit `.http2` refuses the
    H1-only peer typed.

  Run from the package directory with the peer executable and a writable certificate directory
  passed through the environment:
    lake build transport-leanin-client-h2-receive-window-contract &&
    TRANSPORT_LEANIN_H2_RW_PEER=<peer> TRANSPORT_LEANIN_CERTS=<dir> \
      lake exe transport-leanin-client-h2-receive-window-contract
-/
import TransportLeanin
import TransportLeanin.Client
import Http.H2
import Http.Protocol
import Http.Session
import Http.Session.Transport
import Http.Value
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Runtime.Net
import LeanIn.Sched.Executor
import LeanIn.Task.Basic
import LeanIn.Task.Error
import Std.Sync.Mutex

open Http
open TransportLeanin.Client

namespace ClientH2ReceiveWindowContract

abbrev PolicyFailure := Http.Session.StreamPolicyFailure TransportLeanin.Client.Error
abbrev RunFailure := Http.Session.Failure TransportLeanin.Client.Error
abbrev Push := LeanIn.Task.Item → BaseIO Unit

/-! ## Reporting and value helpers -/

def finishRow (label : String) (failures : List String) : IO Bool := do
  let result ← match failures with
    | [] => do
        IO.println s!"PASS {label}"
        pure true
    | _ => do
        IO.println s!"FAIL {label}: {String.intercalate "; " failures}"
        pure false
  (← IO.getStdout).flush
  pure result

def bytesEqual (a b : ByteArray) : Bool := a.toList == b.toList

def containsSubstring (haystack needle : String) : Bool :=
  (haystack.splitOn needle).length > 1

def describeBytes (bytes : ByteArray) : String :=
  if bytes.size <= 24 then
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"
  else
    s!"<{bytes.size} octets>"

def headerPairs (headers : Array Header) : List (String × String) :=
  headers.toList.map fun header => (header.name, header.value)

def patternBytes (size : Nat) (shift : Nat := 0) : ByteArray :=
  ByteArray.mk ((Array.range size).map fun index => UInt8.ofNat ((index + shift) % 251))

def expectRunOk (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray) (outcome : Except RunFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != expectedMajor then
          [s!"{label}: expected HTTP major {expectedMajor}, got {response.version.major}"]
         else [])
      ++ (if !bytesEqual expectedBody response.body then
          [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
         else [])
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} major {expectedMajor} body {describeBytes expectedBody}, got error {reprStr failure}"]

def expectRunFailure (label : String) (pred : RunFailure → Bool) (detail : String)
    (outcome : Except RunFailure Response) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok response =>
      [s!"{label}: expected {detail}, got status {response.status.code} body {describeBytes response.body}"]

def expectStreamOk (label : String) (expectedStatus : Nat) (expectedMajor : Nat)
    (expectedBody : ByteArray) (outcome : Except PolicyFailure Response) : List String :=
  match outcome with
  | .ok response =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != expectedMajor then
          [s!"{label}: expected HTTP major {expectedMajor}, got {response.version.major}"]
         else [])
      ++ (if !bytesEqual expectedBody response.body then
          [s!"{label}: expected body {describeBytes expectedBody}, got {describeBytes response.body}"]
         else [])
  | .error failure =>
      [s!"{label}: expected status {expectedStatus} major {expectedMajor} body {describeBytes expectedBody}, got error {reprStr failure}"]

def expectStreamFailure {α : Type} (label : String) (pred : PolicyFailure → Bool)
    (detail : String) (outcome : Except PolicyFailure α) : List String :=
  match outcome with
  | .error failure =>
      if pred failure then [] else [s!"{label}: expected {detail}, got error {reprStr failure}"]
  | .ok _ => [s!"{label}: expected {detail}, got ok"]

def expectStreamOkUnit (label : String) (outcome : Except PolicyFailure Unit) : List String :=
  match outcome with
  | .ok () => []
  | .error failure => [s!"{label}: expected .ok (), got error {reprStr failure}"]

def isCancelledFailure : PolicyFailure → Bool
  | .stream .cancelled => true
  | _ => false

def isDeadlineFailure : PolicyFailure → Bool
  | .stream .deadline => true
  | _ => false

def isBodyTooLargeRefusal (limit : Nat) : PolicyFailure → Bool
  | .refusal (.bodyTooLarge n) => n == limit
  | _ => false

def isResetStream (code : UInt32) : PolicyFailure → Bool
  | .stream (.transport (.transport (.receiveFailed detail))) =>
      detail == s!"HTTP/2 protocol refusal: {reprStr (Http.H2.ProtocolError.reset code)}"
  | _ => false

def isFlowControlRunFailure : RunFailure → Bool
  | .transport (.transport (.receiveFailed detail)) =>
      containsSubstring detail "flowControl"
  | .transport (.connectionLost detail) =>
      containsSubstring detail "flowControl"
  | _ => false

def expectStandaloneCloseNone (label : String)
    (outcome : Except Error (Option Error)) : List String :=
  match outcome with
  | .ok none => []
  | .ok (some error) => [s!"{label}: close returned {reprStr error}"]
  | .error error => [s!"{label}: close refused: {reprStr error}"]

def isUnsupportedAlpnNoneRun : RunFailure → Bool
  | .transport (.transport (.unsupportedAlpn "none")) => true
  | _ => false

def describeStreamEvent : Option Http.Session.StreamEvent → String
  | none => "none"
  | some (.head r) => s!"head({r.status.code})"
  | some (.data b) => s!"data({describeBytes b})"
  | some (.trailers _) => "trailers"
  | some .end => "end"
  | some (.piece _) => "piece"
  | some (.message b) => s!"message({describeBytes b})"

def expectStreamEventHead (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent))
    (expectedStatus : Nat) : List String :=
  match outcome with
  | .ok (some (.head response)) =>
      (if response.status.code != expectedStatus then
        [s!"{label}: expected head status {expectedStatus}, got {response.status.code}"]
       else [])
      ++ (if response.version.major != 2 then
          [s!"{label}: expected head major 2, got {response.version.major}"]
         else [])
  | .ok event => [s!"{label}: expected head event, got {describeStreamEvent event}"]
  | .error failure => [s!"{label}: expected head event, got error {reprStr failure}"]

/-! ## Peer process driver -/

structure Peer where
  port : Nat
  acceptCountNow : IO (Option Nat)
  sendLine : String → IO Bool
  waitForExactLine : String → IO Bool
  finish : IO (UInt32 × List String)
  stop : IO Unit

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

def startPeer (executable : String) (args : Array String) : IO Peer := do
  let child ← IO.Process.spawn {
    cmd := executable
    args := args
    stdin := .piped
    stdout := .piped
    stderr := .inherit }
  let killAndWait : IO Unit := do
    try child.kill catch _ => pure ()
    try
      let _ ← child.wait
      pure ()
    catch _ => pure ()
  try
    let portLine ← readLineFrom child.stdout 128
    let portText := portLine.trimAscii.toString
    let port? : Option Nat :=
      if portText.startsWith "PORT " then
        (portText.drop 5).toString.toNat?
      else none
    match port? with
    | some port =>
        if port == 0 || port > 65535 then
          killAndWait
          throw (IO.userError s!"the loopback peer reported port {port}")
        else do
          let readyLine ← readLineFrom child.stdout 128
          if readyLine.trimAscii.toString != "LISTENING" then
            killAndWait
            throw (IO.userError
              s!"the loopback peer printed {reprStr readyLine.trimAscii.toString} instead of LISTENING")
          let pending ← IO.mkRef ([] : List String)
          let resultRef ← IO.mkRef (none : Option (UInt32 × List String))
          let sendLine (text : String) : IO Bool := do
            try
              child.stdin.putStr (text ++ "\n")
              child.stdin.flush
              pure true
            catch _ => pure false
          let readLine? : IO (Option String) := do
            let line ← readLineFrom child.stdout 4096
            if line == "" then pure none else pure (some line)
          let collect : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let mut remaining : List String := []
                let mut go := true
                while go do
                  match ← readLine? with
                  | some line => remaining := line :: remaining
                  | none => go := false
                let code ← child.wait
                let buffered ← pending.get
                let lines := buffered ++ remaining.reverse
                resultRef.set (some (code, lines))
                pure (code, lines)
          let finish : IO (UInt32 × List String) := do
            match ← resultRef.get with
            | some result => pure result
            | none => do
                let _ ← sendLine "STOP"
                collect
          let stop : IO Unit := do
            match ← resultRef.get with
            | some _ => pure ()
            | none => do
                killAndWait
                let _ ← collect
                pure ()
          let acceptCountNow : IO (Option Nat) := do
            match ← resultRef.get with
            | some _ => pure none
            | none => do
                if !(← sendLine "COUNT") then pure none
                else do
                  let bufferedRef ← IO.mkRef ([] : List String)
                  let mut answer : Option Nat := none
                  let mut fuel := 256
                  while fuel > 0 && answer.isNone do
                    fuel := fuel - 1
                    match ← readLine? with
                    | none => fuel := 0
                    | some line =>
                        if line.startsWith "ACCEPT_COUNT " then
                          answer := (line.dropPrefix? "ACCEPT_COUNT ").bind fun text =>
                            text.toString.trimAscii.toString.toNat?
                        else do
                          let current ← bufferedRef.get
                          bufferedRef.set (line :: current)
                  let buffered ← bufferedRef.get
                  let previous ← pending.get
                  pending.set (previous ++ buffered.reverse)
                  pure answer
          let waitForExactLine (target : String) : IO Bool := do
            let buffered ← pending.get
            if buffered.contains target then
              pure true
            else do
              let mut found := false
              let mut eof := false
              while !found && !eof do
                match ← readLine? with
                | some line => do
                    let current ← pending.get
                    pending.set (current ++ [line])
                    if line == target then found := true
                | none => eof := true
              pure found
          pure { port := port, acceptCountNow := acceptCountNow, sendLine := sendLine,
                 waitForExactLine := waitForExactLine, finish := finish, stop := stop }
    | none =>
        killAndWait
        throw (IO.userError
          s!"the loopback peer printed {reprStr portText} instead of a `PORT <n>` line")
  catch error =>
    killAndWait
    throw error

def withPeer (label : String) (executable : String) (args : Array String)
    (body : Peer → IO (List String)) : IO (List String) := do
  let peer? ←
    try pure (some (← startPeer executable args))
    catch error => do
      IO.println s!"FAIL {label}: starting the loopback peer failed: {error}"
      pure none
  match peer? with
  | none => pure [s!"{label}: the loopback peer failed to start"]
  | some peer => do
      let bodyFailures ←
        try body peer
        catch error =>
          pure [s!"{label}: the scenario threw: {error}"]
      if !bodyFailures.isEmpty then
        peer.stop
        pure bodyFailures
      else do
        let (code, lines) ← peer.finish
        let exitFailures :=
          (if code != 0 then
            [s!"{label}: the peer exited {code}: {String.intercalate " | " (lines.take 8)}"]
           else [])
          ++ (if code == 0 && !(lines.contains "DONE") then
                [s!"{label}: the peer exited 0 without a DONE line"]
              else [])
        pure (bodyFailures ++ exitFailures)

/-! ## Peer observation parsing -/

def peerValues (start : String) (lines : List String) : List String :=
  lines.filterMap fun line =>
    match line.dropPrefix? start with
    | some value => some value.toString.trimAscii.toString
    | none => none

def peerHasExact (line : String) (lines : List String) : Bool := lines.contains line

def peerAlpnSelected (lines : List String) : List String :=
  peerValues "ALPN SELECTED " lines

def peerH1RequestLines (lines : List String) : List String :=
  peerValues "H1_REQUEST " lines

def peerAcceptLines (lines : List String) : List String :=
  lines.filter fun line => line.startsWith "ACCEPT "

structure StreamStats where
  connId : Nat
  streamId : Nat
  path : String
  sent : Nat
  dataFrames : Nat
  updateCount : Nat
  updateSum : Nat
deriving Repr, BEq

def parseStreamStats (line : String) : Option StreamStats :=
  match line.splitOn " " with
  | ["STREAM_STATS", conn, stream, path, sent, frames, count, sum] =>
      match conn.toNat?, stream.toNat?, sent.toNat?, frames.toNat?, count.toNat?, sum.toNat? with
      | some c, some s, some se, some df, some uc, some us =>
          some { connId := c, streamId := s, path := path, sent := se,
                 dataFrames := df, updateCount := uc, updateSum := us }
      | _, _, _, _, _, _ => none
  | _ => none

def peerStreamStats (lines : List String) : List StreamStats :=
  lines.filterMap parseStreamStats

structure RequestRecord where
  connId : Nat
  streamId : Nat
  path : String
deriving Repr, BEq

def parseRequestRecord (line : String) : Option RequestRecord :=
  match line.splitOn " " with
  | ["REQUEST", conn, stream, path] =>
      match conn.toNat?, stream.toNat? with
      | some c, some s => some { connId := c, streamId := s, path := path }
      | _, _ => none
  | _ => none

def peerRequestRecords (lines : List String) : List RequestRecord :=
  lines.filterMap parseRequestRecord

/-! ## Executor, controls and configuration helpers -/

def freshControlsIO {cap : Nat} (e : LeanIn.Runtime.Executor cap) :
    IO (IO TransportLeanin.Controls) := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let hc ← LeanIn.Runtime.HarnessClock.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  pure (TransportLeanin.Controls.withoutStop hooks clock)

def awaitJoinCell {α : Type} (cell : LeanIn.Task.Join α) : LeanIn.Task.Async α :=
  ⟨fun k ctx => LeanIn.Task.Join.onReady cell ctx k⟩

def runUnpinnedIO {α : Type} (push : Push) (action : IO α) :
    LeanIn.Task.Async α := do
  let cell ← LeanIn.Task.Async.ofIO (LeanIn.Task.Join.new (α := α))
  let _task ← LeanIn.Task.Async.ofIO (IO.asTask (do
    let value ← action
    LeanIn.Task.Join.resolveFirst cell push value))
  awaitJoinCell cell

def noteFailures (ref : Std.Mutex (List String)) (failures : List String) :
    LeanIn.Task.Async Unit := do
  LeanIn.Task.Async.ofIO do
    if failures.isEmpty then pure ()
    else ref.atomically do set ((← get) ++ failures)

def makeStandaloneConfig (scheme host : String) (port : Nat)
    (protocol : Http.Protocol.Preference) (caFile : Option String)
    (h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {})
    (maxBodyBytes : Nat := 4096)
    (maxConnections : Nat := 1)
    (pendingLimit : Nat := 64) :
    IO TransportLeanin.Client.Standalone.Config := do
  let url : Url := { scheme := scheme, host := host, port := some port, path := "/" }
  match Http.Client.Origin.ofUrl? url with
  | none => throw (IO.userError s!"{scheme}://{host}:{port} has no canonical origin")
  | some origin =>
      pure {
        destination := {
          origin := origin
          protocol := protocol
          tls := { verification := { caFile := caFile } }
          retry := { maxAttempts := 1 }
          maxBodyBytes := maxBodyBytes }
        h2ReceiveWindow := h2ReceiveWindow
        maxConnections := maxConnections
        pendingLimit := pendingLimit
        drainDeadlineMs := 5000 }

def makeClientConfig (protocol : Http.Protocol.Preference) (caFile : Option String)
    (h2ReceiveWindow : Http.H2.ReceiveWindowSettings := {}) :
    TransportLeanin.Client.Config :=
  { connection := {
      protocol := protocol
      tls := { verification := { caFile := caFile } }
      h2ReceiveWindow := h2ReceiveWindow }
    retry := { maxAttempts := 1 }
    maxBodyBytes := 4096
    maxConnections := 1
    pendingLimit := 64
    pool := none }

def urlFor (scheme host : String) (port : Nat) (path : String) : Url :=
  { scheme := scheme, host := host, port := some port, path := path }

def requestFor (scheme host : String) (port : Nat) (path : String) : Request :=
  { method := .get, url := urlFor scheme host port path }

def uploadRequestFor (scheme host : String) (port : Nat) (path : String)
    (body : ByteArray) : Request :=
  { method := .post, url := urlFor scheme host port path, body := body }

structure CertPaths where
  ca : String
  serverCert : String
  serverKey : String

def peerArgsTls (certs : CertPaths) (alpn : String) (extra : Array String := #[]) :
    Array String :=
  #["--alpn", alpn, "--cert", certs.serverCert, "--key", certs.serverKey] ++ extra

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateCertificates (certsDir : String) : IO CertPaths := do
  IO.FS.createDirAll certsDir
  let caCert := certsDir ++ "/ca.crt"
  let caKey := certsDir ++ "/ca.key"
  let serverCert := certsDir ++ "/server.crt"
  let serverKey := certsDir ++ "/server.key"
  let leafCsr := certsDir ++ "/leaf.csr"
  let leafExt := certsDir ++ "/leaf.ext"
  runOpenSsl "ca root" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey, "-out", caCert, "-days", "2",
    "-subj", "/CN=transport-leanin check CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "leaf key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", leafCsr, "-subj", "/CN=localhost"]
  IO.FS.writeFile leafExt
    ("subjectAltName=DNS:localhost\n"
      ++ "basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n")
  runOpenSsl "leaf signing" #[
    "x509", "-req", "-in", leafCsr, "-CA", caCert, "-CAkey", caKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256",
    "-extfile", leafExt]
  pure { ca := caCert, serverCert := serverCert, serverKey := serverKey }

def checkAcceptCountNow (label : String) (peer : Peer) (expected : Nat) :
    LeanIn.Task.Async (List String) := do
  match ← LeanIn.Task.Async.ofIO peer.acceptCountNow with
  | some actual =>
      if actual == expected then pure []
      else pure [s!"{label}: expected {expected} accepted connections, got {actual}"]
  | none => pure [s!"{label}: the peer did not answer the accepted-connection count"]

def acceptCountFailures (label : String) (expected : Nat) (lines : List String) :
    List String :=
  let actual := (peerAcceptLines lines).length
  if actual == expected then []
  else [s!"{label}: expected {expected} accepted connections, got {actual}"]

/-! ## Streaming consumption helpers -/

def expectNextAfterEnd (label : String)
    (outcome : Except PolicyFailure (Option Http.Session.StreamEvent)) : List String :=
  match outcome with
  | .ok none => []
  | .ok _ => [s!"{label}: expected next? none after end, got some event"]
  | .error failure => [s!"{label}: expected next? none after end, got error {reprStr failure}"]

def consumeStreaming (label : String) (handle : StreamHandle)
    (expectedRetainedBody : Option ByteArray) :
    LeanIn.Task.Async (List String × ByteArray × Nat) := do
  let mut failures : List String := []
  let mut bytes := ByteArray.empty
  let mut eventCount := 0
  let mut sawHead := false
  let mut done := false
  let mut fuel := 0
  while !done && fuel < 200000 do
    fuel := fuel + 1
    let ev ← StreamHandle.next? handle
    match ev with
    | .error failure =>
        failures := failures ++ [s!"{label}: next? failed: {reprStr failure}"]
        done := true
    | .ok none =>
        failures := failures ++ [s!"{label}: next? returned none before end"]
        done := true
    | .ok (some (.head response)) =>
        sawHead := true
        if response.status.code != 200 then
          failures := failures ++
            [s!"{label}: expected head status 200, got {response.status.code}"]
        if response.version.major != 2 then
          failures := failures ++
            [s!"{label}: expected head major 2, got {response.version.major}"]
    | .ok (some (.data chunk)) =>
        if chunk.size == 0 then
          failures := failures ++ [s!"{label}: empty data event on wire streaming"]
        bytes := bytes ++ chunk
        eventCount := eventCount + 1
    | .ok (some (.trailers _)) => pure ()
    | .ok (some .end) => done := true
    | .ok (some (.piece piece)) =>
        match piece with
        | .data chunk =>
            if chunk.size == 0 then
              failures := failures ++ [s!"{label}: empty piece data event"]
            bytes := bytes ++ chunk
            eventCount := eventCount + 1
        | .trailers _ => pure ()
    | .ok (some (.message _)) => pure ()
  if !sawHead then failures := failures ++ [s!"{label}: no head event observed"]
  if !done then failures := failures ++ [s!"{label}: streaming end was not reached"]
  let after ← StreamHandle.next? handle
  failures := failures ++ expectNextAfterEnd s!"{label} after end" after
  let awaitOut ← StreamHandle.await handle
  match awaitOut with
  | .ok response =>
      if response.status.code != 200 then
        failures := failures ++
          [s!"{label}: expected await status 200, got {response.status.code}"]
      if response.version.major != 2 then
        failures := failures ++
          [s!"{label}: expected await major 2, got {response.version.major}"]
      match expectedRetainedBody with
      | some expected =>
          if !bytesEqual expected response.body then
            failures := failures ++
              [s!"{label}: retained await body {describeBytes response.body} differs from expected {describeBytes expected}"]
      | none =>
          if response.body.size != 0 then
            failures := failures ++
              [s!"{label}: non-retaining await body should be empty, got {describeBytes response.body}"]
  | .error failure =>
      failures := failures ++ [s!"{label}: await failed: {reprStr failure}"]
  pure (failures, bytes, eventCount)

def consumeNonRetainingUntilBytes (label : String) (handle : StreamHandle)
    (expectedSize : Nat) : LeanIn.Task.Async (List String × ByteArray × Nat) := do
  let mut failures : List String := []
  let mut bytes := ByteArray.empty
  let mut eventCount := 0
  let mut done := false
  let mut fuel := 0
  while !done && fuel < 200000 do
    fuel := fuel + 1
    let ev ← StreamHandle.next? handle
    match ev with
    | .error failure =>
        failures := failures ++ [s!"{label}: next? failed: {reprStr failure}"]
        done := true
    | .ok none =>
        failures := failures ++ [s!"{label}: next? returned none before expected bytes"]
        done := true
    | .ok (some (.head response)) =>
        if response.status.code != 200 then
          failures := failures ++
            [s!"{label}: expected head status 200, got {response.status.code}"]
    | .ok (some (.data chunk)) =>
        bytes := bytes ++ chunk
        eventCount := eventCount + 1
        if bytes.size >= expectedSize then done := true
    | .ok (some (.trailers _)) => pure ()
    | .ok (some .end) =>
        failures := failures ++ [s!"{label}: stream ended before the expected bytes"]
        done := true
    | .ok (some (.piece piece)) =>
        match piece with
        | .data chunk =>
            bytes := bytes ++ chunk
            eventCount := eventCount + 1
            if bytes.size >= expectedSize then done := true
        | .trailers _ => pure ()
    | .ok (some (.message _)) => pure ()
  if !done then
    failures := failures ++ [s!"{label}: did not reach the expected payload bytes"]
  pure (failures, bytes, eventCount)

def finishNonRetainingStream (label : String) (handle : StreamHandle) :
    LeanIn.Task.Async (List String) := do
  let mut failures : List String := []
  let mut done := false
  let mut fuel := 0
  while !done && fuel < 10000 do
    fuel := fuel + 1
    let ev ← StreamHandle.next? handle
    match ev with
    | .error failure =>
        failures := failures ++ [s!"{label}: next? failed: {reprStr failure}"]
        done := true
    | .ok none =>
        failures := failures ++ [s!"{label}: next? returned none before end"]
        done := true
    | .ok (some (.data _)) =>
        failures := failures ++ [s!"{label}: unexpected data after expected total"]
    | .ok (some (.head _)) => pure ()
    | .ok (some (.trailers _)) => pure ()
    | .ok (some .end) => done := true
    | .ok (some (.piece _)) => pure ()
    | .ok (some (.message _)) => pure ()
  let after ← StreamHandle.next? handle
  failures := failures ++ expectNextAfterEnd s!"{label} after end" after
  let awaitOut ← StreamHandle.await handle
  match awaitOut with
  | .ok response =>
      if response.status.code != 200 then
        failures := failures ++
          [s!"{label}: expected await status 200, got {response.status.code}"]
      if response.version.major != 2 then
        failures := failures ++
          [s!"{label}: expected await major 2, got {response.version.major}"]
      if response.body.size != 0 then
        failures := failures ++
          [s!"{label}: non-retaining await body should be empty"]
  | .error failure =>
      failures := failures ++ [s!"{label}: await failed: {reprStr failure}"]
  pure failures

def validTunedSettings : Http.H2.ReceiveWindowSettings :=
  { initialStreamWindowSize := 262144
    connectionReceiveWindow := 1048576
    windowUpdateThreshold := 65536 }

def nonRetainingSettings : Http.H2.ReceiveWindowSettings :=
  { initialStreamWindowSize := 262144
    connectionReceiveWindow := 1048576
    windowUpdateThreshold := 0 }

def invalidSettings : Http.H2.ReceiveWindowSettings :=
  { initialStreamWindowSize := 0 }

def rowRefusalPoolKey (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "client-rw-refusal-poolkey"
  let failRef ← Std.Mutex.new ([] : List String)
  -- Phase A: invalid H2 receive settings refuse before any peer accept on Standalone and Client.
  let phaseA ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let baseCfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          invalidSettings)
      match ← (Standalone.new e baseCfg controls) with
      | .ok _ =>
          noteFailures failRef
            [s!"{label}: Standalone.new accepted invalid h2ReceiveWindow"]
      | .error (.invalidH2ReceiveWindow detail) =>
          let _ ← noteFailures failRef
            (if containsSubstring detail "initialStreamWindowSize"
                && containsSubstring detail "0" then []
             else [s!"{label}: invalidH2ReceiveWindow detail {reprStr detail} does not name field and value"])
          pure ()
      | .error error =>
          noteFailures failRef
            [s!"{label}: Standalone.new expected .invalidH2ReceiveWindow, got {reprStr error}"]
      let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} after standalone refusal" peer 0)
      let negCfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
          invalidSettings)
      match ← (Standalone.new e negCfg controls) with
      | .ok _ =>
          noteFailures failRef
            [s!"{label}: Standalone.new .negotiate accepted invalid h2ReceiveWindow"]
      | .error (.invalidH2ReceiveWindow _) => pure ()
      | .error error =>
          noteFailures failRef
            [s!"{label}: Standalone.new .negotiate expected .invalidH2ReceiveWindow, got {reprStr error}"]
      let clientCfg := makeClientConfig .http2 (some certs.ca) invalidSettings
      match ← LeanIn.Task.Async.ofIO (Client.new e clientCfg controls) with
      | .error error =>
          noteFailures failRef
            [s!"{label}: Client.new invalid config refused before request: {reprStr error}"]
      | .ok client => do
          let out ← Client.run client
            (requestFor "https" "localhost" peer.port "/refused")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} Client.run invalid receive window"
              (fun failure => match failure with
                | .transport (.invalidH2ReceiveWindow detail) =>
                    containsSubstring detail "initialStreamWindowSize"
                | _ => false)
              "Failure.transport (.invalidH2ReceiveWindow detail naming the field)" out)
          let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} after Client.run refusal" peer 0)
          let _ ← LeanIn.Task.Async.ofIO (Client.close client)
          pure ()
      let _ ← noteFailures failRef (← checkAcceptCountNow s!"{label} end of phase A" peer 0)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures ++ acceptCountFailures s!"{label} refusal phase" 0 lines
      ++ (if (peerRequestRecords lines).isEmpty then []
          else [s!"{label}: peer observed requests despite refusal"]))

  -- Phase B: explicit .http1 ignores invalid h2ReceiveWindow and completes an HTTP/1.1 request.
  let phaseB ← withPeer label exe (peerArgsTls certs "http1") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http1 (some certs.ca)
          invalidSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: .http1 Standalone.new refused: {reprStr error}"]
      | .ok standalone => do
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/h1-ignored")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} .http1 ignores invalid h2ReceiveWindow" 200 1 "h1-ok".toUTF8 out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ (if (peerAcceptLines lines).length == 1 then []
          else [s!"{label}: expected 1 H1 connection, got {(peerAcceptLines lines).length}"])
      ++ (if (peerValues "H1_REQUEST " lines).any (fun line => line.endsWith "/h1-ignored") then []
          else [s!"{label}: peer did not observe the H1 request"]))

  -- Phase C: pure PoolKey equality and inequality on h2ReceiveWindow.
  let poolKeyFailures ← do
    let url : Url := { scheme := "https", host := "localhost", port := some 443, path := "/" }
    match Http.Client.Origin.ofUrl? url with
    | none => pure ["client-rw-refusal-poolkey: origin fixture rejected"]
    | some origin => do
        let cfgDefault : ConnectionConfig := { protocol := .http2 }
        let cfgTuned : ConnectionConfig :=
          { protocol := .http2, h2ReceiveWindow := validTunedSettings }
        let cfgTunedAgain : ConnectionConfig :=
          { protocol := .http2, h2ReceiveWindow := validTunedSettings }
        let keyDefault := cfgDefault.poolKey origin
        let keyTuned := cfgTuned.poolKey origin
        let keyTunedAgain := cfgTunedAgain.poolKey origin
        let keyDefaultAgain := cfgDefault.poolKey origin
        pure
          ((if keyDefault == keyTuned then
              [s!"{label}: distinct h2ReceiveWindow configs produced equal PoolKey"]
            else [])
           ++ (if keyTuned == keyTunedAgain then []
               else [s!"{label}: equal tuned configs produced distinct PoolKey"])
           ++ (if keyDefault == keyDefaultAgain then []
               else [s!"{label}: equal default configs produced distinct PoolKey"]))
  finishRow label (phaseA ++ phaseB ++ poolKeyFailures)

/-! ## Row 2 — client-rw-many-streams -/

def rowManyStreams (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "client-rw-many-streams"
  let failRef ← Std.Mutex.new ([] : List String)
  let phaseTuned ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
          validTunedSettings (maxBodyBytes := 1024 * 1024))
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          for batchSize in [8, 16, 32] do
            let mut handles : Array (StreamHandle × String × ByteArray) := #[]
            let mut openFailures : List String := []
            for index in [0:batchSize] do
              let (path, expected) :=
                if index % 2 == 0 then
                  ("/data/1024", patternBytes 1024)
                else
                  ("/data/262144", patternBytes 262144)
              match ← Standalone.openStream standalone
                  (requestFor "https" "localhost" peer.port path) .streaming with
              | .error failure =>
                  openFailures := openFailures ++
                    [s!"{label} batch {batchSize} open {index} failed: {reprStr failure}"]
              | .ok handle =>
                  handles := handles.push (handle, path, expected)
            let _ ← noteFailures failRef openFailures
            for (handle, path, expected) in handles do
              let (failures, bytes, _) ←
                consumeStreaming s!"{label} batch {batchSize} {path}" handle (some expected)
              let _ ← noteFailures failRef failures
              if !bytesEqual expected bytes then
                let _ ← noteFailures failRef
                  [s!"{label} batch {batchSize} {path}: delivered {describeBytes bytes} != expected {describeBytes expected}"]
                pure ()
          -- A final small request ensures every earlier response's outbound credit update is
          -- written before the connection closes.
          let sentinel ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/1024")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} sentinel request" 200 2 (patternBytes 1024) sentinel)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    let stats := peerStreamStats lines
    let largeStats := stats.filter fun entry => entry.path == "/data/262144" && entry.sent == 262144
    let largeExpectedCount := (8 / 2) + (16 / 2) + (32 / 2)
    let largeFailures :=
      (if largeStats.length == largeExpectedCount then []
       else [s!"{label}: expected {largeExpectedCount} large stream stats, got {largeStats.length}"])
      ++ largeStats.flatMap fun entry =>
        (if entry.updateSum == entry.sent then []
         else [s!"{label}: large stream {entry.streamId} update sum {entry.updateSum} != sent {entry.sent}"])
        ++ (if entry.updateCount > 0 && entry.updateCount < entry.dataFrames then []
            else [s!"{label}: large stream {entry.streamId} expected 0 < updates {entry.updateCount} < data frames {entry.dataFrames}"])
    let requests := peerRequestRecords lines
    let totalRequests := 8 + 16 + 32 + 1
    pure (failures
      ++ acceptCountFailures label 1 lines
      ++ largeFailures
      ++ (if requests.length == totalRequests then []
          else [s!"{label}: expected {totalRequests} requests, got {requests.length}"])
      ++ (if requests.all (fun entry => entry.connId == 0) then []
          else [s!"{label}: expected all requests on connection 0"])
      ++ (if peerHasExact "CLIENT_SETTINGS_INITIAL_WINDOW 262144" lines then []
          else [s!"{label}: peer did not observe INITIAL_WINDOW_SIZE 262144 in client SETTINGS"])
      ++ (if peerHasExact "CLIENT_CONN_WINDOW_UPDATE 983041" lines then []
          else [s!"{label}: peer did not observe stream-0 WINDOW_UPDATE 983041"])
      ++ (if peerAlpnSelected lines == ["h2"] then []
          else [s!"{label}: expected ALPN h2, got {reprStr (peerAlpnSelected lines)}"]))

  let phaseDefault ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca))
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: default Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/1024")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} default control" 200 2 (patternBytes 1024) out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} default close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ (if peerHasExact "CLIENT_SETTINGS_INITIAL_WINDOW default" lines then []
          else [s!"{label}: default client SETTINGS carried INITIAL_WINDOW_SIZE"])
      ++ (if !((peerValues "CLIENT_CONN_WINDOW_UPDATE " lines).contains "983041") then []
          else [s!"{label}: default client sent the tuned initial connection WINDOW_UPDATE"])
      ++ acceptCountFailures s!"{label} default control" 1 lines)
  finishRow label (phaseTuned ++ phaseDefault)

/-! ## Row 3 — client-rw-nonretaining-backpressure -/

def rowNonRetainingBackpressure (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "client-rw-nonretaining-backpressure"
  let failRef ← Std.Mutex.new ([] : List String)

  -- Phase A: paused stream stalls at the configured window while a sibling completes.
  let phaseA ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          nonRetainingSettings (maxBodyBytes := 1024 * 1024))
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/gated/524288") .streaming
              (options := { retainBody := false }) with
          | .error failure =>
              noteFailures failRef [s!"{label}: paused openStream failed: {reprStr failure}"]
          | .ok paused => do
              let held ← runUnpinnedIO push
                (peer.waitForExactLine "CREDIT_WAIT 0 1 262144")
              if !held then
                let _ ← noteFailures failRef
                  [s!"{label}: peer did not report CREDIT_WAIT at the configured stream window"]
                pure ()
              let siblingOut ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/data/1024")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} sibling while paused" 200 2 (patternBytes 1024) siblingOut)
              let (failures, bytes, _) ←
                consumeNonRetainingUntilBytes s!"{label} paused stream" paused 524288
              let _ ← noteFailures failRef failures
              let expected := patternBytes 524288
              if !bytesEqual expected bytes then
                let _ ← noteFailures failRef
                  [s!"{label}: paused stream delivered {describeBytes bytes}, expected {describeBytes expected}"]
                pure ()
              let sentinel ← Standalone.run standalone
                (requestFor "https" "localhost" peer.port "/release")
              let _ ← noteFailures failRef
                (expectRunOk s!"{label} paused sentinel" 200 2 (patternBytes 1024) sentinel)
              let finishFailures ← finishNonRetainingStream s!"{label} paused end" paused
              let _ ← noteFailures failRef finishFailures
              let closeOut ← Standalone.close standalone
              let _ ← noteFailures failRef
                (expectStandaloneCloseNone s!"{label} close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    let stats := peerStreamStats lines
    let pausedStat? := stats.find? fun entry => entry.path == "/gated/524288"
    let statsFailures :=
      match pausedStat? with
      | some entry =>
          (if entry.sent == 524288 then []
           else [s!"{label}: paused stream sent {entry.sent}, expected 524288"])
          ++ (if entry.updateSum == entry.sent then []
              else [s!"{label}: paused stream update sum {entry.updateSum} != sent {entry.sent}"])
      | none => [s!"{label}: missing stats for paused stream"]
    pure (failures
      ++ acceptCountFailures label 1 lines
      ++ statsFailures
      ++ (if peerHasExact "CREDIT_WAIT 0 1 262144" lines then []
          else [s!"{label}: peer did not report the stream-window CREDIT_WAIT"])
      ++ (if peerHasExact "TRAILERS_READY 0 1" lines then []
          else [s!"{label}: peer did not report TRAILERS_READY for the paused stream"])
      ++ (if (peerRequestRecords lines).all (fun entry => entry.connId == 0) then []
          else [s!"{label}: expected all requests on connection 0"]))

  -- Phase B: coalesce none vs 65536 preserve exact bytes and summed credit.
  let runCoalesce (option : Option Nat) (tag : String) :
      IO (List String) := do
    let phaseFailures ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let driver : LeanIn.Task.Async (List String) := do
        let cfg ← LeanIn.Task.Async.ofIO
          (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
            nonRetainingSettings (maxBodyBytes := 1024 * 1024))
        match ← (Standalone.new e cfg controls) with
        | .error error =>
            noteFailures failRef [s!"{label} {tag}: Standalone.new failed: {reprStr error}"]
        | .ok standalone => do
            match ← Standalone.openStream standalone
                (requestFor "https" "localhost" peer.port "/gated/131072") .streaming
                (options := { retainBody := false, coalesceChunkSize := option }) with
            | .error failure =>
                noteFailures failRef [s!"{label} {tag}: openStream failed: {reprStr failure}"]
            | .ok handle => do
                let (failures, bytes, _) ←
                  consumeNonRetainingUntilBytes s!"{label} {tag}" handle 131072
                let _ ← noteFailures failRef failures
                let expected := patternBytes 131072
                if !bytesEqual expected bytes then
                  let _ ← noteFailures failRef
                    [s!"{label} {tag}: delivered {describeBytes bytes}, expected {describeBytes expected}"]
                  pure ()
                let sentinel ← Standalone.run standalone
                  (requestFor "https" "localhost" peer.port "/release")
                let _ ← noteFailures failRef
                  (expectRunOk s!"{label} {tag} sentinel" 200 2 (patternBytes 1024) sentinel)
                let finishFailures ← finishNonRetainingStream s!"{label} {tag} end" handle
                let _ ← noteFailures failRef finishFailures
            let closeOut ← Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneCloseNone s!"{label} {tag} close" closeOut)
        LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
      let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
      let (_, lines) ← peer.finish
      let stat? := (peerStreamStats lines).find? fun entry => entry.path == "/gated/131072"
      let statFailures :=
        match stat? with
        | some entry =>
            (if entry.sent == 131072 then []
             else [s!"{label} {tag}: sent {entry.sent}, expected 131072"])
            ++ (if entry.updateSum == 131072 then []
                else [s!"{label} {tag}: update sum {entry.updateSum}, expected 131072"])
        | none => [s!"{label} {tag}: missing stream stats"]
      pure (failures ++ acceptCountFailures s!"{label} {tag}" 1 lines ++ statFailures)
    pure phaseFailures
  let noneFailures ← runCoalesce none "coalesce-none"
  let coalesceFailures ← runCoalesce (some 65536) "coalesce-65536"

  -- Phase C: maxBodyBytes crossing is sticky, resets only its stream, sibling and reuse survive.
  let phaseC ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          validTunedSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: maxBody Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          match ← Standalone.openStream standalone
              (requestFor "https" "localhost" peer.port "/gated/32768") .streaming
              (options := { retainBody := false, maxBodyBytes := some 20000 }) with
          | .error failure =>
              noteFailures failRef [s!"{label} maxBody openStream failed: {reprStr failure}"]
          | .ok handle => do
              let head ← StreamHandle.next? handle
              let _ ← noteFailures failRef
                (expectStreamEventHead s!"{label} maxBody head" head 200)
              let ev1 ← StreamHandle.next? handle
              let _ ← noteFailures failRef
                (match ev1 with
                 | .ok (some (.data bytes)) =>
                     if bytes.size <= 20000 then []
                     else [s!"{label} maxBody first data event {bytes.size} exceeded the 20000 bound"]
                 | .ok _ => [s!"{label} maxBody expected a data event, got another event"]
                 | .error failure =>
                     [s!"{label} maxBody next? failed: {reprStr failure}"])
              let refusal1 ← StreamHandle.next? handle
              let refusal2 ← StreamHandle.next? handle
              let awaitRefusal ← StreamHandle.await handle
              let _ ← noteFailures failRef
                ((expectStreamFailure s!"{label} maxBody crossing"
                    (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)" refusal1)
                 ++ (expectStreamFailure s!"{label} maxBody sticky next?"
                    (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)" refusal2)
                 ++ (expectStreamFailure s!"{label} maxBody sticky await"
                    (isBodyTooLargeRefusal 20000) ".refusal (.bodyTooLarge 20000)" awaitRefusal))
          let siblingOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/1024")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} maxBody sibling" 200 2 (patternBytes 1024) siblingOut)
          let followOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/512")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} maxBody follow reuse" 200 2 (patternBytes 512) followOut)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} maxBody close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    let requests := peerRequestRecords lines
    pure (failures
      ++ acceptCountFailures s!"{label} maxBody" 1 lines
      ++ (if peerHasExact "CLIENT_RST 1 8" lines then []
          else [s!"{label}: peer did not observe RST_STREAM CANCEL on the refused stream"])
      ++ (if requests.length == 3 && requests.all (fun entry => entry.connId == 0) then []
          else [s!"{label}: maxBody expected 3 requests on connection 0, got {reprStr requests}"]))

  finishRow label (phaseA ++ noneFailures ++ coalesceFailures ++ phaseC)

/-! ## Row 4 — client-rw-peer-window-settings -/

def rowPeerWindowSettings (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "client-rw-peer-window-settings"
  let failRef ← Std.Mutex.new ([] : List String)

  -- Phase A: zero server initial window parks upload until peer WINDOW_UPDATE, then echoes body,
  -- and a following GET receives the tuned client window response.
  let phaseA ← withPeer label exe
      (peerArgsTls certs "h2" #["--server-initial-window", "0"]) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let push := LeanIn.Runtime.sharedPush e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          validTunedSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: zero-window Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          let uploadBody := patternBytes 3072 7
          match ← Standalone.openStream standalone
              (uploadRequestFor "https" "localhost" peer.port "/upload" uploadBody) .awaitOnly with
          | .error failure =>
              noteFailures failRef [s!"{label}: upload openStream failed: {reprStr failure}"]
          | .ok handle => do
              let waiting ← runUnpinnedIO push
                (peer.waitForExactLine "UPLOAD_WAITING 0 1")
              if !waiting then
                let _ ← noteFailures failRef
                  [s!"{label}: peer did not report the zero-window upload wait"]
                pure ()
              let granted ← LeanIn.Task.Async.ofIO (peer.sendLine "GRANT 1 4096")
              if !granted then
                let _ ← noteFailures failRef [s!"{label}: peer stdin closed before GRANT"]
                pure ()
              let uploadOut ← StreamHandle.await handle
              let _ ← noteFailures failRef
                (expectStreamOk s!"{label} upload echo" 200 2 uploadBody uploadOut)
          let smallOut ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/1024")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} zero peer window receive" 200 2 (patternBytes 1024) smallOut)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} zero-window close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ acceptCountFailures s!"{label} zero-window" 1 lines
      ++ (if peerHasExact "GRANT_SENT 0 1 4096" lines then []
          else [s!"{label}: peer did not send the granted stream WINDOW_UPDATE"])
      ++ (if peerHasExact "UPLOAD_BYTES 0 1 3072" lines then []
          else [s!"{label}: peer did not receive the exact 3072-octet upload body"])
      ++ (if peerHasExact "CLIENT_SETTINGS_INITIAL_WINDOW 262144" lines then []
          else [s!"{label}: peer did not observe tuned client INITIAL_WINDOW_SIZE"])
      ++ (if (peerRequestRecords lines).length == 2 then []
          else [s!"{label}: expected upload and small GET requests"]))

  -- Phase B: peer SETTINGS overflow is a connection-level typed flow-control failure.
  let phaseB ← withPeer label exe
      (peerArgsTls certs "h2" #["--overflow-settings", "--server-initial-window", "0"]) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          validTunedSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: overflow Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/overflow")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} peer SETTINGS overflow" isFlowControlRunFailure
              "Failure.transport (.transport (.receiveFailed detail containing flowControl))"
              out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} overflow close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ acceptCountFailures s!"{label} overflow" 1 lines
      ++ (if peerHasExact "OVERFLOW_SENT 1" lines then []
          else [s!"{label}: peer did not send the overflowing SETTINGS sequence"]))

  -- Phase C: small peer send window still receives the tuned client-window response.
  let phaseC ← withPeer label exe
      (peerArgsTls certs "h2" #["--server-initial-window", "1"]) fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          validTunedSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: small-window Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/1024")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} small peer window" 200 2 (patternBytes 1024) out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} small-window close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ acceptCountFailures s!"{label} small-window" 1 lines
      ++ (if peerHasExact "CLIENT_SETTINGS_INITIAL_WINDOW 262144" lines then []
          else [s!"{label}: small-window phase did not observe tuned client SETTINGS"]))
  finishRow label (phaseA ++ phaseB ++ phaseC)

/-! ## Row 5 — client-rw-reset-goaway-sibling -/

def rowResetSibling (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "client-rw-reset-goaway-sibling"
  let failRef ← Std.Mutex.new ([] : List String)

  let phaseReset ← withPeer label exe (peerArgsTls certs "h2") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          validTunedSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: reset Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          let resetOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/reset") .awaitOnly
          let siblingOut ← Standalone.openStream standalone
            (requestFor "https" "localhost" peer.port "/data/1024") .awaitOnly
          match resetOut, siblingOut with
          | .ok hReset, .ok hSibling => do
              let resetResult ← StreamHandle.await hReset
              let siblingResult ← StreamHandle.await hSibling
              let _ ← noteFailures failRef
                (expectStreamFailure s!"{label} reset stream" (isResetStream 7)
                    "StreamPolicyFailure .stream (.transport (.transport (.receiveFailed reset 7)))"
                    resetResult
                 ++ expectStreamOk s!"{label} reset sibling" 200 2 (patternBytes 1024)
                      siblingResult)
          | _, _ =>
              noteFailures failRef
                [s!"{label}: reset phase openStream failed"]
          let reuse ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/512")
          let _ ← noteFailures failRef
            (expectRunOk s!"{label} reset reuse" 200 2 (patternBytes 512) reuse)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} reset close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ acceptCountFailures s!"{label} reset" 1 lines
      ++ (if peerHasExact "PEER_RESET 0 1 7" lines then []
          else [s!"{label}: peer did not send RST_STREAM code 7 on stream 1"])
      ++ (if (peerRequestRecords lines).length == 3
             && (peerRequestRecords lines).all (fun entry => entry.connId == 0) then []
          else [s!"{label}: reset phase expected 3 requests on one connection"]))

  let runSignalPhase (kind : String) (isFailure : PolicyFailure → Bool)
      (detail : String) : IO (List String) := do
    withPeer label exe (peerArgsTls certs "h2") fun peer => do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let driver : LeanIn.Task.Async (List String) := do
        let cfg ← LeanIn.Task.Async.ofIO
          (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
            validTunedSettings)
        match ← (Standalone.new e cfg controls) with
        | .error error =>
            noteFailures failRef [s!"{label} {kind}: Standalone.new failed: {reprStr error}"]
        | .ok standalone => do
            match ← Standalone.openStream standalone
                (requestFor "https" "localhost" peer.port "/hold") .streaming with
            | .error failure =>
                noteFailures failRef [s!"{label} {kind}: hold openStream failed: {reprStr failure}"]
            | .ok hold => do
                let head ← StreamHandle.next? hold
                let _ ← noteFailures failRef
                  (expectStreamEventHead s!"{label} {kind} hold head" head 200)
                let siblingOut ← Standalone.openStream standalone
                  (requestFor "https" "localhost" peer.port "/data/1024") .awaitOnly
                let signalOut ←
                  if kind == "cancel" then StreamHandle.cancel hold
                  else StreamHandle.deadline hold
                let _ ← noteFailures failRef
                  (expectStreamOkUnit s!"{label} {kind} signal" signalOut)
                let holdOut ← StreamHandle.await hold
                let _ ← noteFailures failRef
                  (expectStreamFailure s!"{label} {kind} hold await" isFailure detail holdOut)
                match siblingOut with
                | .error failure =>
                    noteFailures failRef
                      [s!"{label} {kind}: sibling openStream failed: {reprStr failure}"]
                | .ok siblingHandle => do
                    let siblingResult ← StreamHandle.await siblingHandle
                    let _ ← noteFailures failRef
                      (expectStreamOk s!"{label} {kind} sibling" 200 2 (patternBytes 1024)
                        siblingResult)
                let reuse ← Standalone.run standalone
                  (requestFor "https" "localhost" peer.port "/data/512")
                let _ ← noteFailures failRef
                  (expectRunOk s!"{label} {kind} reuse" 200 2 (patternBytes 512) reuse)
            let closeOut ← Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneCloseNone s!"{label} {kind} close" closeOut)
        LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
      let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
      let (_, lines) ← peer.finish
      pure (failures
        ++ acceptCountFailures s!"{label} {kind}" 1 lines
        ++ (if peerHasExact "CLIENT_RST 1 8" lines then []
            else [s!"{label} {kind}: peer did not observe client RST_STREAM CANCEL on stream 1"])
        ++ (if (peerRequestRecords lines).length == 3
               && (peerRequestRecords lines).all (fun entry => entry.connId == 0) then []
            else [s!"{label} {kind}: expected 3 requests on one connection"]))
  let cancelFailures ← runSignalPhase "cancel" isCancelledFailure
    "StreamPolicyFailure.stream .cancelled"
  let deadlineFailures ← runSignalPhase "deadline" isDeadlineFailure
    "StreamPolicyFailure.stream .deadline"
  finishRow label (phaseReset ++ cancelFailures ++ deadlineFailures)

/-! ## Row 6 — client-rw-h1-pool-control -/

def rowH1PoolControl (exe : String) (certs : CertPaths) : IO Bool := do
  let label := "client-rw-h1-pool-control"
  let failRef ← Std.Mutex.new ([] : List String)

  let runLadder (maxConnections requestCount : Nat) : IO (List String) := do
    withPeer label exe (peerArgsTls certs "http1") fun peer => do
      let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
      let controls ← freshControlsIO e
      let push := LeanIn.Runtime.sharedPush e
      let driver : LeanIn.Task.Async (List String) := do
        let cfg ← LeanIn.Task.Async.ofIO
          (makeStandaloneConfig "https" "localhost" peer.port .negotiate (some certs.ca)
            validTunedSettings (maxConnections := maxConnections) (pendingLimit := 64))
        match ← (Standalone.new e cfg controls) with
        | .error error =>
            noteFailures failRef
              [s!"{label} ladder {maxConnections}: Standalone.new failed: {reprStr error}"]
        | .ok standalone => do
            let gated := requestFor "https" "localhost" peer.port "/gate/gate"
            let mut tasks : Array (LeanIn.Task.Task (Except RunFailure Response)) := #[]
            for _ in [0:requestCount] do
              let task ← LeanIn.Task.Async.spawn (Standalone.run standalone gated)
              tasks := tasks.push task
            let heldLine := s!"H1_HELD {maxConnections - 1} gate"
            let held ← runUnpinnedIO push (peer.waitForExactLine heldLine)
            if !held then
              let _ ← noteFailures failRef
                [s!"{label} ladder {maxConnections}: peer did not report {heldLine}"]
              pure ()
            let released ← LeanIn.Task.Async.ofIO (peer.sendLine "RELEASE gate")
            if !released then
              let _ ← noteFailures failRef
                [s!"{label} ladder {maxConnections}: peer stdin closed before RELEASE gate"]
              pure ()
            let mut outcomes : Array (Except RunFailure Response) := #[]
            for task in tasks do
              outcomes := outcomes.push (← LeanIn.Task.Async.await task)
            let mut outcomeFailures : List String := []
            let mut requestIndex := 0
            for outcome in outcomes do
              outcomeFailures := outcomeFailures ++
                expectRunOk s!"{label} ladder {maxConnections} request {requestIndex}"
                  200 1 "h1-ok".toUTF8 outcome
              requestIndex := requestIndex + 1
            let _ ← noteFailures failRef outcomeFailures
            let closeOut ← Standalone.close standalone
            let _ ← noteFailures failRef
              (expectStandaloneCloseNone s!"{label} ladder {maxConnections} close" closeOut)
        LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
      let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
      let (_, lines) ← peer.finish
      let accepts := (peerAcceptLines lines).length
      let offered := (peerValues "ALPN OFFERED " lines).flatMap fun text => text.splitOn ","
      let expectedAccepts := min requestCount maxConnections
      pure (failures
        ++ (if accepts <= maxConnections then []
            else [s!"{label} ladder {maxConnections}: accepted {accepts} > maxConnections"])
        ++ (if accepts == expectedAccepts then []
            else
              [s!"{label} ladder {maxConnections}: expected {expectedAccepts} accepted connections, got {accepts}"])
        ++ (if !(peerAlpnSelected lines).isEmpty
               && (peerAlpnSelected lines).all (fun text => text == "http/1.1") then []
            else [s!"{label} ladder {maxConnections}: expected ALPN http/1.1 on every connection, got {reprStr (peerAlpnSelected lines)}"])
        ++ (if offered.contains "h3" then
              [s!"{label} ladder {maxConnections}: client offered h3"]
            else [])
        ++ (if (peerH1RequestLines lines).length == requestCount then []
            else [s!"{label} ladder {maxConnections}: expected {requestCount} H1 requests, got {(peerH1RequestLines lines).length}"])
        ++ (if peerHasExact "PREFACE" lines then
              [s!"{label} ladder {maxConnections}: HTTP/2 preface appeared on H1"]
            else []))

  let ladder1 ← runLadder 1 4
  let ladder2 ← runLadder 2 4
  let ladder4 ← runLadder 4 4
  let ladder8 ← runLadder 8 8

  let refusalPhase ← withPeer label exe (peerArgsTls certs "http1") fun peer => do
    let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
    let controls ← freshControlsIO e
    let driver : LeanIn.Task.Async (List String) := do
      let cfg ← LeanIn.Task.Async.ofIO
        (makeStandaloneConfig "https" "localhost" peer.port .http2 (some certs.ca)
          validTunedSettings)
      match ← (Standalone.new e cfg controls) with
      | .error error =>
          noteFailures failRef [s!"{label}: explicit h2 Standalone.new failed: {reprStr error}"]
      | .ok standalone => do
          let out ← Standalone.run standalone
            (requestFor "https" "localhost" peer.port "/data/1024")
          let _ ← noteFailures failRef
            (expectRunFailure s!"{label} explicit .http2 refuses H1-only peer"
              isUnsupportedAlpnNoneRun
              "Failure.transport (.transport (.unsupportedAlpn \"none\"))" out)
          let closeOut ← Standalone.close standalone
          let _ ← noteFailures failRef
            (expectStandaloneCloseNone s!"{label} explicit h2 close" closeOut)
      LeanIn.Task.Async.ofIO (failRef.atomically do pure (← get))
    let (_, failures) ← LeanIn.Runtime.runCarriers e 1 driver
    let (_, lines) ← peer.finish
    pure (failures
      ++ (if (peerValues "H1_REQUEST " lines).isEmpty then []
          else [s!"{label}: peer served an H1 request to explicit .http2"])
      ++ (if (peerValues "APPBYTES " lines).all (fun value => value == "0") then []
          else [s!"{label}: explicit .http2 sent application bytes after ALPN refusal"])
      ++ (if peerHasExact "ALPN SELECTED none" lines then []
          else [s!"{label}: peer did not report no ALPN selection"]))
  finishRow label (ladder1 ++ ladder2 ++ ladder4 ++ ladder8 ++ refusalPhase)

/-! ## Entrypoint -/

def absolutePath (path : String) : Bool := path.startsWith "/"

def run (args : List String) : IO UInt32 := do
  let _ := args
  let setupFailure (detail : String) : IO UInt32 := do
    IO.println s!"FAIL setup: {detail}"
    pure 1
  match ← IO.getEnv "TRANSPORT_LEANIN_H2_RW_PEER" with
  | none =>
      setupFailure
        "TRANSPORT_LEANIN_H2_RW_PEER must name the compiled loopback peer executable"
  | some exe =>
      if !absolutePath exe then
        setupFailure s!"TRANSPORT_LEANIN_H2_RW_PEER must be an absolute path, got {reprStr exe}"
      else if !(← System.FilePath.pathExists exe) then
        setupFailure s!"the loopback peer executable is missing at {exe}"
      else do
        match ← IO.getEnv "TRANSPORT_LEANIN_CERTS" with
        | none =>
            setupFailure
              "TRANSPORT_LEANIN_CERTS must name a writable certificate directory outside the repository"
        | some certsDir =>
            if !absolutePath certsDir then
              setupFailure s!"TRANSPORT_LEANIN_CERTS must be an absolute path, got {reprStr certsDir}"
            else do
              let certs? ←
                try pure (some (← generateCertificates certsDir))
                catch error => do
                  IO.println s!"FAIL setup: certificate generation failed: {error}"
                  pure none
              match certs? with
              | none => pure 1
              | some certs => do
                  let rows : List (String × IO Bool) := [
                    ("client-rw-refusal-poolkey", rowRefusalPoolKey exe certs),
                    ("client-rw-many-streams", rowManyStreams exe certs),
                    ("client-rw-nonretaining-backpressure", rowNonRetainingBackpressure exe certs),
                    ("client-rw-peer-window-settings", rowPeerWindowSettings exe certs),
                    ("client-rw-reset-goaway-sibling", rowResetSibling exe certs),
                    ("client-rw-h1-pool-control", rowH1PoolControl exe certs)
                  ]
                  let mut ok := true
                  for (_id, action) in rows do
                    let passed ← action
                    if !passed then ok := false
                  IO.println (if ok then
                    "PASS transport-leanin-client-h2-receive-window-contract: all cases passed"
                  else
                    "FAIL transport-leanin-client-h2-receive-window-contract: one or more cases failed")
                  pure (if ok then 0 else 1)

end ClientH2ReceiveWindowContract

def main (args : List String) : IO UInt32 :=
  ClientH2ReceiveWindowContract.run args
