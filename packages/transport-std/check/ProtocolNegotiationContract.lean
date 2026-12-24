/-
  Check: protocol preference negotiation on the pure decision table, the `TransportStd`
  adapter (including cleartext loopback rows), and the `TransportLeanin` adapter (pure rows and
  typed wrapper refusals).

  Actor: a consumer of the pure `Http.Protocol` decision, of the `TransportStd` package holding an
  `Http.Request` and a `TransportStd.Config`, and of the `TransportLeanin` package holding an
  `Http.Request`, a `TransportLeanin.Config` and `Controls` on a LeanIn executor and carrier loop.

  Boundary: public `Http.Protocol.securityOfUrl`/`Http.Protocol.decide`,
  `TransportStd.Config.protocol`/`tlsAlpn`, `TransportStd.Negotiation.capabilities`/`plan`/
  `configure`/`open`, public `TransportStd.nextEvent`, the `127.0.0.1` ephemeral-port listener of
  the tracked `packages/transport-std/peer/peer.c` in `length` mode, `TransportLeanin.Config`
  defaults, `TransportLeanin.Negotiation.capabilities`/`http1Capabilities`/`h2cCapabilities`/
  `planWith`/`plan`/`planHttp1`/`planH2c`/`configure`/`prepare`/`openStream`/`openExchange`, and
  (PN8) `LeanIn.Sched.Executor` plus `LeanIn.Runtime.withCarrierLoop` with an injected
  `LeanIn.Net.Resolver` that records requested hosts and returns no addresses.

  Given: fixed structured values for the pure decisions, one fresh `length` peer process per
  loopback row, compiled from the tracked peer source into a fresh directory under
  `packages/transport-std/.lake/build/protocol-negotiation-contract`, and for PN8 one fresh
  executor, carrier loop, hooks, harness clock, stop-free controls and recording resolver per
  call.

  When: compare the pure `securityOfUrl`, `decide`, `plan`, `configure`, `capabilities`,
  `planWith` and `prepare` values; on the loopback rows, open a request under a protocol
  preference through `TransportStd.Negotiation.open`, drain its response through
  `TransportStd.nextEvent`, and read the peer's `ACCEPT`/`REQUEST`/`BYTES`/`DONE` report; on PN8,
  call `TransportLeanin.Negotiation.openStream`/`openExchange` through `LeanIn.Runtime.runOn` and
  read the returned outcome and the resolver's host log.

  Then:
    - PN1: the pure decision table yields the exact structured plan or refusal values.
    - PN2: the default configuration, adapter capabilities, plan rows and `configure` field
      preservation match the declared values.
    - PN3: `.negotiate` on a cleartext destination falls back to HTTP/1.1 and the peer reports the
      exact request line, `Host` field and received byte count.
    - PN4: explicit `.http1` forces HTTP/1.1 on the same peer report.
    - PN5: explicit `.http2` on cleartext is refused typed before any write, paired with an
      allowed `.http1` control request on the same peer instance reporting exactly one carrier,
      one request and one byte row.
    - PN6: explicit `.http3` is refused typed before any write, paired with an allowed `.http1`
      control request on the same peer instance reporting exactly one carrier, one request and
      one byte row.
    - PN7: the Leanin default configuration, capability records, `planWith`/`plan`/`planHttp1`/
      `planH2c` rows, `configure` field preservation and `prepare` plan/configuration pairs or
      typed refusals match the declared values.
    - PN8: Leanin `openStream`/`openExchange` return the exact `Http.Protocol.Refusal` as an outer
      `.ok` with an empty resolver host log for unsupported preferences and schemes, while the
      same-wrapper `.http1` control returns outer `.error (.resolveFailed ...)` with the resolver
      host entered exactly once and no socket opened.

  Each row prints one `PASS <id>: <summary>` or `FAIL <id>: <details>` line; any failed assertion
  makes the process exit nonzero. The peer binds only `127.0.0.1` on an ephemeral port; no
  wall-clock reads, sleeps, public network or TLS bridge is used.

  Run from the `tests/suite` Lake directory so both adapter packages and the LeanIn native
  library resolve:
    lake build && lake env lean \
      --load-dynlib=../../packages/transport-leanin/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --run ../../packages/transport-std/check/ProtocolNegotiationContract.lean
-/
import Http.Protocol
import TransportStd
import TransportStd.Negotiation
import TransportLeanin
import TransportLeanin.Negotiation
import LeanIn.Net.Resolver
import LeanIn.Runtime.Basic
import LeanIn.Runtime.Clock
import LeanIn.Runtime.Io
import LeanIn.Sched.Executor
import LeanIn.Task.Basic

open Http
open Http.Protocol
open TransportStd

namespace ProtocolNegotiationCheck

/-! ## Reporting -/

/-- The failed assertions recorded for the row in progress. -/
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

/-- Run one row and print exactly one line for it. -/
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

/-! ## Shared value shapes -/

def caps (http1 h2OverTls h2cUpgrade h2cPriorKnowledge : Bool) : Http.Protocol.Capabilities :=
  { http1, h2OverTls, h2cUpgrade, h2cPriorKnowledge }

def planValue (selected : Http.Protocol.Selected) (security : Http.Protocol.Security)
    (alpn : Array String := #[]) (cleartextH2 : Option Http.Protocol.H2Cleartext := none)
    (fallback : Option Http.Protocol.Selected := none) : Http.Protocol.Plan :=
  { selected, security, alpn, cleartextH2, fallback }

def urlOf (scheme host path : String) : Url :=
  { scheme, host, path }

def requestFor (scheme host path : String) (port : Option Nat := none) : Request :=
  { method := .get, url := { scheme, host, port, path } }

def configWithProtocol (preference : Http.Protocol.Preference) : TransportStd.Config :=
  { protocol := preference }

def defaultConfig : TransportStd.Config := {}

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

def checkSecurityEq (failures : Failures) (label : String)
    (expected actual : Except Http.Protocol.Refusal Http.Protocol.Security) : IO Bool :=
  match expected, actual with
  | .ok expectedSecurity, .ok actualSecurity =>
      checkEq failures label expectedSecurity actualSecurity
  | .error expectedRefusal, .error actualRefusal =>
      checkEq failures label expectedRefusal actualRefusal
  | _, _ => do
      fail failures label s!"expected {repr expected}, got {repr actual}"
      pure false

/-! ## PN1: pure decision table -/

def checkPN1 (failures : Failures) : IO Bool := do
  let results : Array Bool ←
    #[
      checkSecurityEq failures "securityOfUrl http"
        (.ok .cleartext)
        (Http.Protocol.securityOfUrl (urlOf "http" "example.test" "/")),
      checkSecurityEq failures "securityOfUrl https"
        (.ok .tls)
        (Http.Protocol.securityOfUrl (urlOf "https" "example.test" "/")),
      checkSecurityEq failures "securityOfUrl HTTPS"
        (.ok .tls)
        (Http.Protocol.securityOfUrl (urlOf "HTTPS" "example.test" "/")),
      checkSecurityEq failures "securityOfUrl ftp"
        (.error (.unsupportedScheme "ftp"))
        (Http.Protocol.securityOfUrl (urlOf "ftp" "example.test" "/")),
      checkPlanEq failures "negotiate tls with h2"
        (.ok (planValue .http2 .tls #["h2", "http/1.1"] none (some .http1)))
        (Http.Protocol.decide .negotiate .tls (caps true true false false)),
      checkPlanEq failures "negotiate tls without h2"
        (.ok (planValue .http1 .tls #["http/1.1"] none none))
        (Http.Protocol.decide .negotiate .tls (caps true false false false)),
      checkPlanEq failures "negotiate tls with no protocol carried"
        (.error (.unsupported .negotiate .tls))
        (Http.Protocol.decide .negotiate .tls (caps false false false false)),
      checkPlanEq failures "http2 tls forced"
        (.ok (planValue .http2 .tls #["h2"] none none))
        (Http.Protocol.decide .http2 .tls (caps false true false false)),
      checkPlanEq failures "http2 tls unsupported"
        (.error (.unsupported .http2 .tls))
        (Http.Protocol.decide .http2 .tls (caps true false false false)),
      checkPlanEq failures "http1 tls forced"
        (.ok (planValue .http1 .tls #["http/1.1"] none none))
        (Http.Protocol.decide .http1 .tls (caps true true false false)),
      checkPlanEq failures "http1 cleartext carried"
        (.ok (planValue .http1 .cleartext #[] none none))
        (Http.Protocol.decide .http1 .cleartext (caps true false false true)),
      checkPlanEq failures "http1 cleartext unsupported"
        (.error (.unsupported .http1 .cleartext))
        (Http.Protocol.decide .http1 .cleartext (caps false false false true)),
      checkPlanEq failures "negotiate cleartext prefers upgrade"
        (.ok (planValue .http2 .cleartext #[] (some .upgrade) (some .http1)))
        (Http.Protocol.decide .negotiate .cleartext (caps true false true true)),
      checkPlanEq failures "negotiate cleartext prefers prior knowledge next"
        (.ok (planValue .http2 .cleartext #[] (some .priorKnowledge) none))
        (Http.Protocol.decide .negotiate .cleartext (caps true false false true)),
      checkPlanEq failures "negotiate cleartext falls back to http1"
        (.ok (planValue .http1 .cleartext #[] none none))
        (Http.Protocol.decide .negotiate .cleartext (caps true false false false)),
      checkPlanEq failures "negotiate cleartext with no protocol carried"
        (.error (.unsupported .negotiate .cleartext))
        (Http.Protocol.decide .negotiate .cleartext (caps false false false false)),
      checkPlanEq failures "http2 cleartext prefers upgrade"
        (.ok (planValue .http2 .cleartext #[] (some .upgrade) none))
        (Http.Protocol.decide .http2 .cleartext (caps false false true true)),
      checkPlanEq failures "http2 cleartext chooses prior knowledge"
        (.ok (planValue .http2 .cleartext #[] (some .priorKnowledge) none))
        (Http.Protocol.decide .http2 .cleartext (caps false false false true)),
      checkPlanEq failures "http2 cleartext unsupported"
        (.error (.unsupported .http2 .cleartext))
        (Http.Protocol.decide .http2 .cleartext (caps true false false false)),
      checkPlanEq failures "http3 tls reserved"
        (.error (.reserved .http3))
        (Http.Protocol.decide .http3 .tls (caps true true true true)),
      checkPlanEq failures "http3 cleartext reserved"
        (.error (.reserved .http3))
        (Http.Protocol.decide .http3 .cleartext (caps true true true true))
    ].mapM (fun assertion => assertion)
  pure (results.all fun result => result)

/-! ## PN2: Std defaults, capabilities, plan and configure -/

def checkPN2 (failures : Failures) : IO Bool := do
  let negotiateTlsPlan := planValue .http2 .tls #["h2", "http/1.1"] none (some .http1)
  let http2TlsPlan := planValue .http2 .tls #["h2"] none none
  let http1TlsPlan := planValue .http1 .tls #["http/1.1"] none none
  let http1ClearPlan := planValue .http1 .cleartext #[] none none
  let configuredTls : TransportStd.Config :=
    { tlsAlpn := #["old"], recvChunkSize := 1234, tlsCaFile := some "ca.pem",
      protocol := .http2 }
  let configuredHttp2 := TransportStd.Negotiation.configure configuredTls http2TlsPlan
  let configuredDefault := TransportStd.Negotiation.configure defaultConfig negotiateTlsPlan
  let results : Array Bool ← (#[
    checkEq failures "default protocol"
      Http.Protocol.Preference.negotiate defaultConfig.protocol,
    checkEq failures "default tlsAlpn" (#[] : Array String) defaultConfig.tlsAlpn,
    checkEq failures "std capabilities"
      (caps true true false false) TransportStd.Negotiation.capabilities,
    checkPlanEq failures "plan default https"
      (.ok negotiateTlsPlan)
      (TransportStd.Negotiation.plan defaultConfig (requestFor "https" "example.test" "/")),
    checkPlanEq failures "plan http2 https"
      (.ok http2TlsPlan)
      (TransportStd.Negotiation.plan (configWithProtocol .http2)
        (requestFor "https" "example.test" "/")),
    checkPlanEq failures "plan http1 https"
      (.ok http1TlsPlan)
      (TransportStd.Negotiation.plan (configWithProtocol .http1)
        (requestFor "https" "example.test" "/")),
    checkPlanEq failures "plan default http"
      (.ok http1ClearPlan)
      (TransportStd.Negotiation.plan defaultConfig (requestFor "http" "example.test" "/")),
    checkPlanEq failures "plan http2 http"
      (.error (.unsupported .http2 .cleartext))
      (TransportStd.Negotiation.plan (configWithProtocol .http2)
        (requestFor "http" "example.test" "/")),
    checkPlanEq failures "plan http3 http"
      (.error (.reserved .http3))
      (TransportStd.Negotiation.plan (configWithProtocol .http3)
        (requestFor "http" "example.test" "/")),
    checkPlanEq failures "plan http3 https"
      (.error (.reserved .http3))
      (TransportStd.Negotiation.plan (configWithProtocol .http3)
        (requestFor "https" "example.test" "/")),
    checkPlanEq failures "plan ftp scheme"
      (.error (.unsupportedScheme "ftp"))
      (TransportStd.Negotiation.plan defaultConfig (requestFor "ftp" "example.test" "/")),
    checkEq failures "configure sets tlsAlpn from plan"
      (#["h2"] : Array String) configuredHttp2.tlsAlpn,
    checkEq failures "configure keeps recvChunkSize"
      (1234 : UInt64) configuredHttp2.recvChunkSize,
    checkEq failures "configure keeps tlsCaFile"
      (some "ca.pem") configuredHttp2.tlsCaFile,
    checkEq failures "configure keeps protocol"
      Http.Protocol.Preference.http2 configuredHttp2.protocol,
    checkEq failures "configure default sets negotiate offer"
      (#["h2", "http/1.1"] : Array String) configuredDefault.tlsAlpn,
    checkEq failures "configure default keeps protocol"
      Http.Protocol.Preference.negotiate configuredDefault.protocol,
    checkEq failures "configure default keeps recvChunkSize"
      (65536 : UInt64) configuredDefault.recvChunkSize
  ]).mapM fun assertion => assertion
  pure (results.all fun result => result)

/-! ## Loopback peer and structured report -/

abbrev PeerChild :=
  IO.Process.Child { stdin := .null, stdout := .piped, stderr := .inherit }

/-- Read one line from a pipe one byte at a time, so an unflushed-looking pipe is safe. -/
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

/-- Read the peer's readiness line, which is exactly `PORT <n>`. -/
def readPort (stdout : IO.FS.Handle) : IO Nat := do
  let text := (← readLineFrom stdout 128).trimAscii.toString
  match (if text.startsWith "PORT " then
          (text.drop 5).toString.toNat?
         else none) with
  | some port =>
      if port == 0 then
        throw (IO.userError s!"the length peer reported port zero: {reprStr text}")
      else pure port
  | none =>
      throw (IO.userError s!"the length peer printed {reprStr text} instead of a port line")

structure PeerBuild where
  executable : System.FilePath
  buildDir : System.FilePath

/-- Locate the `transport-std` package directory from the package directory, the checkout root,
or the `tests/suite` Lake directory. -/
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

/-- Remove one peer build directory, recording a failed removal. -/
def removeBuildDir (failures : Failures) (directory : System.FilePath) : IO Unit := do
  try
    IO.FS.removeDirAll directory
  catch error =>
    fail failures "the peer build directory cleanup"
      s!"{directory} could not be removed: {error}"

/-- Create a fresh build directory under the package's `.lake/build`. -/
def createBuildDir (packageDir : System.FilePath) (index : Nat) : IO System.FilePath := do
  let parent := packageDir / ".lake" / "build" / "protocol-negotiation-contract"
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

/-- Compile the tracked peer into a fresh build directory. -/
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
            args := #["-O2", "-std=c11", "-Wall", "-Wextra",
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
              s!"cc failed to build the length peer: {compiled.stderr.trimAscii.toString}"
            pure none
          else pure (some { executable, buildDir })

/-- Kill and reap one child, recording a failed kill or reap when exit cannot be confirmed. -/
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

/-- One parsed request head reported by the peer. -/
structure RequestHead where
  requestLine : String
  fields : Array (String × String)

/-- Parse one `name: value` field line. -/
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

/-- Parse a request head the peer reported, requiring its terminating empty line. -/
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

/-- The values of every field whose name matches `name` case-insensitively. -/
def fieldValues (head : RequestHead) (name : String) : Array String :=
  head.fields.filterMap fun (fieldName, value) =>
    if fieldName.toLower == name.toLower then some value else none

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

/-- Parse the peer's rows into structured records and the unparseable rows. -/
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

/-! ## Response observation -/

/-- Pull every response event until the stream ends, fails, or the local limit is reached. -/
partial def collectEvents (exchange : TransportStd.Exchange) (limit : Nat) :
    IO (Except TransportStd.Error (Array TransportStd.Event)) := do
  let mut events : Array TransportStd.Event := #[]
  let mut outcome : Except TransportStd.Error (Array TransportStd.Event) := .ok events
  let mut done := false
  while !done do
    if events.size ≥ limit then
      outcome := .ok events
      done := true
    else
      match ← TransportStd.nextEvent exchange with
      | .error error =>
          outcome := .error error
          done := true
      | .ok none =>
          outcome := .ok events
          done := true
      | .ok (some event) =>
          events := events.push event
  return outcome

/-- Open a request and drain its response, requiring an exchange handle, status 200 and the
complete event as the last event. -/
def openAndDrain (failures : Failures) (label : String)
    (config : TransportStd.Config) (request : Request) : IO Bool := do
  match ← TransportStd.Negotiation.«open» config request with
  | .error error => do
      fail failures s!"{label}: open"
        s!"expected an open exchange, got the error {reprStr error}"
      pure false
  | .ok (.h2Carrier _) => do
      fail failures s!"{label}: open" "expected an exchange handle, got an h2 carrier"
      pure false
  | .ok (.exchange exchange) => do
      match ← collectEvents exchange 100000 with
      | .error error => do
          fail failures s!"{label}: response" s!"the event stream failed with {toString error}"
          pure false
      | .ok events => do
          let heads := events.filterMap fun event =>
            match event with
            | .head head => some head
            | _ => none
          let statusOk ← match heads.toList with
            | [head] => checkEq failures s!"{label}: response status" 200 head.status.code
            | _ => do
                fail failures s!"{label}: response head"
                  s!"expected one response head, got {heads.size}"
                pure false
          let completeOk ← match events[events.size - 1]? with
            | some .complete => pure true
            | _ => do
                fail failures s!"{label}: response completion"
                  "the last event was not complete"
                pure false
          pure (statusOk && completeOk)

/-- Open a request that must be refused before any carrier work, comparing the exact typed
refusal. Returns `true` only for the exact refusal, and `false` for any other result. -/
def expectRefusal (failures : Failures) (label : String)
    (expected : TransportStd.Negotiation.Error)
    (result : Except TransportStd.Negotiation.Error TransportStd.Negotiation.Opened) : IO Bool := do
  match result with
  | .error error =>
      if error == expected then pure true
      else do
        fail failures label s!"expected {repr expected}, got {repr error}"
        pure false
  | .ok _ => do
      fail failures label "the call returned an opened handle instead of the typed refusal"
      pure false

/-- Assert the length peer report for a control request: exit 0, one accepted carrier `1`, one
request `(1, 1)` with the exact request line and `Host`, one `BYTES (1, head.size)` row, one
`DONE` row and no malformed row. -/
def checkLengthReport (failures : Failures) (label : String) (port : Nat) (path : String)
    (report : PeerReport) (malformed : Array String) (exitCode : UInt32) : IO Bool := do
  let exited ← checkEq failures s!"{label}: peer exit" (0 : UInt32) exitCode
  let parsed ← checkTrue failures s!"{label}: report rows" malformed.isEmpty
  let settled ← checkEq failures s!"{label}: DONE rows" 1 report.doneRows
  let accepted ← checkEq failures s!"{label}: accepted carriers" #[1] report.accepts
  let bindings ← checkEq failures s!"{label}: request bindings"
    #[(1, 1)] (report.requests.map fun request => (request.accept, request.ordinal))
  let headChecks : Array Bool ← match report.requests with
    | #[request] =>
        match parseRequestHead request.head with
        | .error error => do
            fail failures s!"{label}: reported request head" error
            pure #[false]
        | .ok head => do
            let lineOk ← checkEq failures s!"{label}: request line"
              s!"GET {path} HTTP/1.1" head.requestLine
            let hostOk ← checkEq failures s!"{label}: Host field"
              #[s!"127.0.0.1:{port}"] (fieldValues head "host")
            let bytesOk ← checkEq failures s!"{label}: byte rows"
              #[(1, request.head.size)] report.bytes
            pure #[lineOk, hostOk, bytesOk]
    | _ => do
        fail failures s!"{label}: request count"
          s!"expected one reported request, got {report.requests.size}"
        pure #[false]
  pure (exited && parsed && settled && accepted && bindings && headChecks.all fun ok => ok)

/-- Spawn one length peer and let `action` drive it. `action` returns `true` once the peer has
served the expected control request and should finish and settle on its own; `false` means the
peer did not receive a completed control request and is stopped. -/
def runLengthPeer (failures : Failures) (build : PeerBuild)
    (action : Nat → IO Bool) :
    IO (Option (Nat × PeerReport × Array String × UInt32)) := do
  let spawned? ←
    try
      pure (some (← IO.Process.spawn {
        cmd := build.executable.toString
        args := #["length"]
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

/-- Compile a fresh length peer, run the row action against it, and remove its build directory. -/
def withLengthPeer (failures : Failures) (index : Nat)
    (action : Nat → IO Bool) :
    IO (Option (Nat × PeerReport × Array String × UInt32)) := do
  match ← buildPeer failures index with
  | none => pure none
  | some build => do
      let result ←
        try runLengthPeer failures build action
        catch error => do
          fail failures "the peer run" (toString error)
          pure none
      removeBuildDir failures build.buildDir
      pure result

/-! ## PN3-PN6: loopback rows -/

def responseRowBody (id : String) (index : Nat) (path : String)
    (config : TransportStd.Config) (failures : Failures) : IO Bool := do
  let result? ← withLengthPeer failures index fun port => do
    let request := requestFor "http" "127.0.0.1" path (some port)
    openAndDrain failures id config request
  match result? with
  | none => pure false
  | some (port, report, malformed, exitCode) =>
      checkLengthReport failures id port path report malformed exitCode

def refusalControlRowBody (id : String) (index : Nat)
    (refusedPath controlPath : String)
    (preference : Http.Protocol.Preference)
    (expectedRefusal : Http.Protocol.Refusal) (failures : Failures) : IO Bool := do
  let result? ← withLengthPeer failures index fun port => do
    let refusedRequest := requestFor "http" "127.0.0.1" refusedPath (some port)
    let refused ← TransportStd.Negotiation.«open»
      (configWithProtocol preference) refusedRequest
    let refusalOk ← expectRefusal failures s!"{id}: refused open"
      (.refused expectedRefusal) refused
    if !refusalOk then
      pure false
    else do
      let controlRequest := requestFor "http" "127.0.0.1" controlPath (some port)
      openAndDrain failures s!"{id}: control" (configWithProtocol .http1) controlRequest
  match result? with
  | none => pure false
  | some (port, report, malformed, exitCode) =>
      checkLengthReport failures s!"{id}: control report" port controlPath
        report malformed exitCode

/-! ## PN7: Leanin defaults, capabilities, plan, configure and prepare rows -/

def leaninConfigWithProtocol (preference : Http.Protocol.Preference) :
    TransportLeanin.Config :=
  { protocol := preference }

def leaninConfiguredConfig : TransportLeanin.Config :=
  { tlsAlpn := #["old"]
    recvChunkSize := 1234
    clientKind := .ordinary
    caFile := some "ca.pem"
    protocol := .http2
    connectTimeout := Std.Time.Millisecond.Offset.ofNat 4321 }

def checkPreparePlan (failures : Failures) (label : String)
    (expectedPlan : Http.Protocol.Plan)
    (actual : Except Http.Protocol.Refusal
      (Http.Protocol.Plan × TransportLeanin.Config))
    (checkConfigured : TransportLeanin.Config → IO Bool) : IO Bool := do
  match actual with
  | .error refusal => do
      fail failures label
        s!"expected the plan {repr expectedPlan}, got the refusal {repr refusal}"
      pure false
  | .ok (plan, configured) => do
      let planOk ← checkEq failures s!"{label}: plan" expectedPlan plan
      let configuredOk ← checkConfigured configured
      pure (planOk && configuredOk)

def checkPrepareRefusal (failures : Failures) (label : String)
    (expected : Http.Protocol.Refusal)
    (actual : Except Http.Protocol.Refusal
      (Http.Protocol.Plan × TransportLeanin.Config)) : IO Bool := do
  match actual with
  | .error refusal => checkEq failures label expected refusal
  | .ok _ => do
      fail failures label
        s!"expected the refusal {repr expected}, got a prepared plan and configuration"
      pure false

def checkPN7 (failures : Failures) : IO Bool := do
  let defaultLeanin : TransportLeanin.Config := {}
  let httpRequest := requestFor "http" "example.test" "/"
  let httpsRequest := requestFor "https" "example.test" "/"
  let ftpRequest := requestFor "ftp" "example.test" "/"
  let priorKnowledgePlan := planValue .http2 .cleartext #[] (some .priorKnowledge) none
  let upgradePlan := planValue .http2 .cleartext #[] (some .upgrade) (some .http1)
  let http1TlsPlan := planValue .http1 .tls #["http/1.1"] none none
  let http1ClearPlan := planValue .http1 .cleartext #[] none none
  let http2TlsPlan := planValue .http2 .tls #["h2"] none none
  let negotiateTlsPlan := planValue .http2 .tls #["h2", "http/1.1"] none (some .http1)
  let configuredH2c :=
    TransportLeanin.Negotiation.configure leaninConfiguredConfig priorKnowledgePlan
  let configuredDefault :=
    TransportLeanin.Negotiation.configure defaultLeanin http1TlsPlan
  let prepareHttp1Https := TransportLeanin.Negotiation.prepare
    (leaninConfigWithProtocol .http1) httpsRequest
  let prepareDefaultHttp := TransportLeanin.Negotiation.prepare defaultLeanin httpRequest
  let results : Array Bool ← (#[
    checkEq failures "leanin default protocol"
      Http.Protocol.Preference.negotiate defaultLeanin.protocol,
    checkEq failures "leanin default tlsAlpn"
      (#["http/1.1"] : Array String) defaultLeanin.tlsAlpn,
    checkEq failures "leanin default recvChunkSize"
      (65536 : UInt64) defaultLeanin.recvChunkSize,
    checkEq failures "leanin default clientKind"
      TransportLeanin.ClientKind.pinned defaultLeanin.clientKind,
    checkEq failures "leanin default caFile"
      (none : Option String) defaultLeanin.caFile,
    checkEq failures "leanin default tlsClientCertFile"
      (none : Option String) defaultLeanin.tlsClientCertFile,
    checkEq failures "leanin default tlsClientKeyFile"
      (none : Option String) defaultLeanin.tlsClientKeyFile,
    checkEq failures "leanin capabilities"
      (caps true true false true) TransportLeanin.Negotiation.capabilities,
    checkEq failures "leanin http1Capabilities"
      (caps true false false false) TransportLeanin.Negotiation.http1Capabilities,
    checkEq failures "leanin h2cCapabilities"
      (caps false false false true) TransportLeanin.Negotiation.h2cCapabilities,
    checkPlanEq failures "plan negotiate http"
      (.ok priorKnowledgePlan)
      (TransportLeanin.Negotiation.plan defaultLeanin httpRequest),
    checkPlanEq failures "plan http2 http"
      (.ok priorKnowledgePlan)
      (TransportLeanin.Negotiation.plan (leaninConfigWithProtocol .http2) httpRequest),
    checkPlanEq failures "plan http1 http"
      (.ok http1ClearPlan)
      (TransportLeanin.Negotiation.plan (leaninConfigWithProtocol .http1) httpRequest),
    checkPlanEq failures "plan negotiate https"
      (.ok negotiateTlsPlan)
      (TransportLeanin.Negotiation.plan defaultLeanin httpsRequest),
    checkPlanEq failures "plan http2 https"
      (.ok http2TlsPlan)
      (TransportLeanin.Negotiation.plan (leaninConfigWithProtocol .http2) httpsRequest),
    checkPlanEq failures "plan http3 http"
      (.error (.reserved .http3))
      (TransportLeanin.Negotiation.plan (leaninConfigWithProtocol .http3) httpRequest),
    checkPlanEq failures "plan http3 https"
      (.error (.reserved .http3))
      (TransportLeanin.Negotiation.plan (leaninConfigWithProtocol .http3) httpsRequest),
    checkPlanEq failures "plan negotiate ftp"
      (.error (.unsupportedScheme "ftp"))
      (TransportLeanin.Negotiation.plan defaultLeanin ftpRequest),
    checkPlanEq failures "planHttp1 negotiate http"
      (.ok http1ClearPlan)
      (TransportLeanin.Negotiation.planHttp1 defaultLeanin httpRequest),
    checkPlanEq failures "planHttp1 negotiate https"
      (.ok http1TlsPlan)
      (TransportLeanin.Negotiation.planHttp1 defaultLeanin httpsRequest),
    checkPlanEq failures "planHttp1 http1 https"
      (.ok http1TlsPlan)
      (TransportLeanin.Negotiation.planHttp1 (leaninConfigWithProtocol .http1) httpsRequest),
    checkPlanEq failures "planHttp1 http2 http"
      (.error (.unsupported .http2 .cleartext))
      (TransportLeanin.Negotiation.planHttp1 (leaninConfigWithProtocol .http2) httpRequest),
    checkPlanEq failures "planHttp1 http2 https"
      (.error (.unsupported .http2 .tls))
      (TransportLeanin.Negotiation.planHttp1 (leaninConfigWithProtocol .http2) httpsRequest),
    checkPlanEq failures "planHttp1 http3 http"
      (.error (.reserved .http3))
      (TransportLeanin.Negotiation.planHttp1 (leaninConfigWithProtocol .http3) httpRequest),
    checkPlanEq failures "planHttp1 negotiate ftp"
      (.error (.unsupportedScheme "ftp"))
      (TransportLeanin.Negotiation.planHttp1 defaultLeanin ftpRequest),
    checkPlanEq failures "planH2c negotiate http"
      (.ok priorKnowledgePlan)
      (TransportLeanin.Negotiation.planH2c defaultLeanin httpRequest),
    checkPlanEq failures "planH2c http2 http"
      (.ok priorKnowledgePlan)
      (TransportLeanin.Negotiation.planH2c (leaninConfigWithProtocol .http2) httpRequest),
    checkPlanEq failures "planH2c http1 http"
      (.error (.unsupported .http1 .cleartext))
      (TransportLeanin.Negotiation.planH2c (leaninConfigWithProtocol .http1) httpRequest),
    checkPlanEq failures "planH2c negotiate https"
      (.error (.unsupported .negotiate .tls))
      (TransportLeanin.Negotiation.planH2c defaultLeanin httpsRequest),
    checkPlanEq failures "planH2c http2 https"
      (.error (.unsupported .http2 .tls))
      (TransportLeanin.Negotiation.planH2c (leaninConfigWithProtocol .http2) httpsRequest),
    checkPlanEq failures "planH2c http3 http"
      (.error (.reserved .http3))
      (TransportLeanin.Negotiation.planH2c (leaninConfigWithProtocol .http3) httpRequest),
    checkPlanEq failures "planH2c negotiate ftp"
      (.error (.unsupportedScheme "ftp"))
      (TransportLeanin.Negotiation.planH2c defaultLeanin ftpRequest),
    checkPlanEq failures "planWith upgrade capabilities"
      (.ok upgradePlan)
      (TransportLeanin.Negotiation.planWith (caps false false true true)
        defaultLeanin httpRequest),
    checkPlanEq failures "planWith empty capabilities"
      (.error (.unsupported .negotiate .cleartext))
      (TransportLeanin.Negotiation.planWith (caps false false false false)
        defaultLeanin httpRequest),
    checkEq failures "configure h2c sets tlsAlpn"
      (#[] : Array String) configuredH2c.tlsAlpn,
    checkEq failures "configure h2c keeps recvChunkSize"
      (1234 : UInt64) configuredH2c.recvChunkSize,
    checkEq failures "configure h2c keeps clientKind"
      TransportLeanin.ClientKind.ordinary configuredH2c.clientKind,
    checkEq failures "configure h2c keeps caFile"
      (some "ca.pem") configuredH2c.caFile,
    checkEq failures "configure h2c keeps protocol"
      Http.Protocol.Preference.http2 configuredH2c.protocol,
    checkEq failures "configure h2c keeps connectTimeout"
      (4321 : Int) configuredH2c.connectTimeout.val,
    checkEq failures "configure default sets http1 tlsAlpn"
      (#["http/1.1"] : Array String) configuredDefault.tlsAlpn,
    checkEq failures "configure default keeps protocol"
      Http.Protocol.Preference.negotiate configuredDefault.protocol,
    checkEq failures "configure default keeps recvChunkSize"
      (65536 : UInt64) configuredDefault.recvChunkSize,
    checkEq failures "configure default keeps clientKind"
      TransportLeanin.ClientKind.pinned configuredDefault.clientKind,
    checkEq failures "configure default keeps caFile"
      (none : Option String) configuredDefault.caFile,
    checkPreparePlan failures "prepare http1 https" http1TlsPlan prepareHttp1Https
      fun configured => do
        let mut ok := true
        ok := (← checkEq failures "prepare http1 https: tlsAlpn"
          (#["http/1.1"] : Array String) configured.tlsAlpn) && ok
        ok := (← checkEq failures "prepare http1 https: protocol"
          Http.Protocol.Preference.http1 configured.protocol) && ok
        ok := (← checkEq failures "prepare http1 https: recvChunkSize"
          (65536 : UInt64) configured.recvChunkSize) && ok
        ok := (← checkEq failures "prepare http1 https: clientKind"
          TransportLeanin.ClientKind.pinned configured.clientKind) && ok
        pure ok,
    checkPreparePlan failures "prepare default http" priorKnowledgePlan prepareDefaultHttp
      fun configured => do
        let mut ok := true
        ok := (← checkEq failures "prepare default http: tlsAlpn"
          (#[] : Array String) configured.tlsAlpn) && ok
        ok := (← checkEq failures "prepare default http: protocol"
          Http.Protocol.Preference.negotiate configured.protocol) && ok
        pure ok,
    checkPreparePlan failures "prepare http2 https" http2TlsPlan
      (TransportLeanin.Negotiation.prepare
        (leaninConfigWithProtocol .http2) httpsRequest)
      fun configured => do
        let mut ok := true
        ok := (← checkEq failures "prepare http2 https: tlsAlpn"
          (#["h2"] : Array String) configured.tlsAlpn) && ok
        ok := (← checkEq failures "prepare http2 https: protocol"
          Http.Protocol.Preference.http2 configured.protocol) && ok
        pure ok,
    checkPrepareRefusal failures "prepare http3 http"
      (.reserved .http3)
      (TransportLeanin.Negotiation.prepare
        (leaninConfigWithProtocol .http3) httpRequest),
    checkPrepareRefusal failures "prepare negotiate ftp"
      (.unsupportedScheme "ftp")
      (TransportLeanin.Negotiation.prepare defaultLeanin ftpRequest)
  ]).mapM fun assertion => assertion
  pure (results.all fun result => result)

/-! ## PN8: Leanin wrapper typed refusals with resolver control -/

abbrev CheckExecutor := LeanIn.Runtime.Executor 256

def harnessControlsOf (e : CheckExecutor) (hc : LeanIn.Runtime.HarnessClock) :
    IO TransportLeanin.Controls := do
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  TransportLeanin.Controls.withoutStop hooks clock

def recordingEmptyResolver (hosts : IO.Ref (Array String)) : LeanIn.Net.Resolver :=
  { resolve := fun host _ =>
      ⟨fun k ctx => do
        hosts.modify fun recorded => recorded.push host
        k (.ok (#[] : Array LeanIn.Net.Resolved)) ctx⟩ }

def leaninProbeRequest (scheme path : String) : Request :=
  requestFor scheme "negotiation-probe.invalid" path

/-- Run one wrapper call on the shared executor and carrier loop with fresh hooks, harness clock,
stop-free controls and a fresh recording resolver per call; return the outcome and the host log. -/
def leaninProbe {α : Type} (failures : Failures) (label : String)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (preference : Http.Protocol.Preference)
    (call : TransportLeanin.Config → TransportLeanin.Controls →
      LeanIn.Task.EAsync TransportLeanin.Error (Except Http.Protocol.Refusal α)) :
    IO (Option (Except TransportLeanin.Error (Except Http.Protocol.Refusal α) × Array String)) := do
  let hc ← LeanIn.Runtime.HarnessClock.new
  let hooks ← LeanIn.Runtime.Hooks.new
  let clock := LeanIn.Runtime.HarnessClock.clockWithWake hc (LeanIn.Runtime.sharedPush e)
  let controls ← TransportLeanin.Controls.withoutStop hooks clock
  let hosts ← IO.mkRef (#[] : Array String)
  let resolver := recordingEmptyResolver hosts
  let config : TransportLeanin.Config :=
    { protocol := preference
      clientKind := TransportLeanin.ClientKind.pinned
      connectTimeout := Std.Time.Millisecond.Offset.ofNat 3600000
      resolver := resolver }
  let outcome? ←
    try
      pure (some (← LeanIn.Runtime.runOn lp e (call config controls)))
    catch error => do
      fail failures s!"{label}: runtime call" s!"the call raised {toString error}"
      pure none
  match outcome? with
  | none => pure none
  | some outcome => do
      let recorded ← hosts.get
      pure (some (outcome, recorded))

def pn8RefusalRow {α : Type} (failures : Failures) (label : String)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (preference : Http.Protocol.Preference)
    (expected : Http.Protocol.Refusal)
    (call : TransportLeanin.Config → TransportLeanin.Controls →
      LeanIn.Task.EAsync TransportLeanin.Error (Except Http.Protocol.Refusal α)) : IO Bool := do
  match ← leaninProbe failures label lp e preference call with
  | none => pure false
  | some (outcome, recorded) => do
      let refusalOk ← match outcome with
        | .ok (.error refusal) =>
            checkEq failures s!"{label}: refusal" expected refusal
        | .ok (.ok _) => do
            fail failures s!"{label}: refusal"
              "the call returned a handle instead of the typed refusal"
            pure false
        | .error error => do
            fail failures s!"{label}: refusal" s!"the call failed with {reprStr error}"
            pure false
      let logOk ← checkEq failures s!"{label}: resolver host log"
        (#[] : Array String) recorded
      pure (refusalOk && logOk)

def pn8ControlRow {α : Type} (failures : Failures) (label : String)
    (lp : LeanIn.Runtime.Io.CarrierLoop) (e : CheckExecutor)
    (call : TransportLeanin.Config → TransportLeanin.Controls →
      LeanIn.Task.EAsync TransportLeanin.Error (Except Http.Protocol.Refusal α)) : IO Bool := do
  match ← leaninProbe failures label lp e .http1 call with
  | none => pure false
  | some (outcome, recorded) => do
      let errorOk ← match outcome with
        | .error error =>
            checkEq failures s!"{label}: control error"
              (TransportLeanin.Error.resolveFailed
                "the resolver returned no addresses for negotiation-probe.invalid") error
        | .ok (.error refusal) => do
            fail failures s!"{label}: control error"
              s!"the call returned the refusal {repr refusal} instead of entering the resolver"
            pure false
        | .ok (.ok _) => do
            fail failures s!"{label}: control error"
              "the call returned a handle instead of the resolver failure"
            pure false
      let logOk ← checkEq failures s!"{label}: resolver host log"
        #["negotiation-probe.invalid"] recorded
      pure (errorOk && logOk)

def checkPN8 (failures : Failures) : IO Bool := do
  let e ← LeanIn.Sched.Executor.new LeanIn.Task.Item 256 1
  LeanIn.Runtime.withCarrierLoop fun lp => do
    let streamHttp2 := leaninProbeRequest "http" "/stream-http2"
    let exchangeHttp2 := leaninProbeRequest "http" "/exchange-http2"
    let streamHttp2Tls := leaninProbeRequest "https" "/stream-http2-tls"
    let exchangeHttp2Tls := leaninProbeRequest "https" "/exchange-http2-tls"
    let streamHttp3 := leaninProbeRequest "http" "/stream-http3"
    let exchangeHttp3 := leaninProbeRequest "http" "/exchange-http3"
    let streamFtp := leaninProbeRequest "ftp" "/stream-ftp"
    let exchangeFtp := leaninProbeRequest "ftp" "/exchange-ftp"
    let streamControl := leaninProbeRequest "http" "/stream-control"
    let exchangeControl := leaninProbeRequest "http" "/exchange-control"
    let mut ok := true
    ok := (← pn8RefusalRow failures "openStream http2 http"
      lp e .http2 (.unsupported .http2 .cleartext)
      (fun config controls =>
        TransportLeanin.Negotiation.openStream config streamHttp2 controls)) && ok
    ok := (← pn8RefusalRow failures "openExchange http2 http"
      lp e .http2 (.unsupported .http2 .cleartext)
      (fun config controls =>
        TransportLeanin.Negotiation.openExchange config exchangeHttp2 controls)) && ok
    ok := (← pn8RefusalRow failures "openStream http2 https"
      lp e .http2 (.unsupported .http2 .tls)
      (fun config controls =>
        TransportLeanin.Negotiation.openStream config streamHttp2Tls controls)) && ok
    ok := (← pn8RefusalRow failures "openExchange http2 https"
      lp e .http2 (.unsupported .http2 .tls)
      (fun config controls =>
        TransportLeanin.Negotiation.openExchange config exchangeHttp2Tls controls)) && ok
    ok := (← pn8RefusalRow failures "openStream http3 http"
      lp e .http3 (.reserved .http3)
      (fun config controls =>
        TransportLeanin.Negotiation.openStream config streamHttp3 controls)) && ok
    ok := (← pn8RefusalRow failures "openExchange http3 http"
      lp e .http3 (.reserved .http3)
      (fun config controls =>
        TransportLeanin.Negotiation.openExchange config exchangeHttp3 controls)) && ok
    ok := (← pn8RefusalRow failures "openStream negotiate ftp"
      lp e .negotiate (.unsupportedScheme "ftp")
      (fun config controls =>
        TransportLeanin.Negotiation.openStream config streamFtp controls)) && ok
    ok := (← pn8RefusalRow failures "openExchange negotiate ftp"
      lp e .negotiate (.unsupportedScheme "ftp")
      (fun config controls =>
        TransportLeanin.Negotiation.openExchange config exchangeFtp controls)) && ok
    ok := (← pn8ControlRow failures "openStream http1 control"
      lp e
      (fun config controls =>
        TransportLeanin.Negotiation.openStream config streamControl controls)) && ok
    ok := (← pn8ControlRow failures "openExchange http1 control"
      lp e
      (fun config controls =>
        TransportLeanin.Negotiation.openExchange config exchangeControl controls)) && ok
    pure ok

end ProtocolNegotiationCheck

open ProtocolNegotiationCheck

/-! ## Entry point -/

def main : IO UInt32 := do
  let pn1 ← runRow "PN1" "pure securityOfUrl and decide decision table"
    checkPN1
  let pn2 ← runRow "PN2" "Std defaults, capabilities, plan and configure rows"
    checkPN2
  let pn3 ← runRow "PN3" "cleartext negotiate falls back to HTTP/1.1"
    (responseRowBody "PN3" 0 "/negotiate" (configWithProtocol .negotiate))
  let pn4 ← runRow "PN4" "cleartext explicit http1 override"
    (responseRowBody "PN4" 1 "/http1-override" (configWithProtocol .http1))
  let pn5 ← runRow "PN5" "cleartext explicit http2 refusal with same-peer http1 control"
    (refusalControlRowBody "PN5" 2 "/refused-http2" "/http2-control"
      .http2 (.unsupported .http2 .cleartext))
  let pn6 ← runRow "PN6" "explicit http3 refusal with same-peer http1 control"
    (refusalControlRowBody "PN6" 3 "/refused-http3" "/http3-control"
      .http3 (.reserved .http3))
  let pn7 ← runRow "PN7" "Leanin defaults, capabilities, plan, configure and prepare rows"
    checkPN7
  let pn8 ← runRow "PN8"
    "Leanin openStream and openExchange typed refusals with resolver control"
    checkPN8
  let ok := [pn1, pn2, pn3, pn4, pn5, pn6, pn7, pn8].all fun row => row
  LeanIn.Runtime.Io.stop
  pure (if ok then 0 else 1)
