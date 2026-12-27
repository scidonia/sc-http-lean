/-
  Contract: deferred `Http.BodySource` HTTPS uploads cross the 16 KiB TLS record boundary.

  Actor: a Lean caller using the public `TransportStd.openExchange` +
  `TransportStd.Exchange.nextEventWhileSending` route with a known-length `Http.BodySource`
  (`Request.bodySource`), and the public `TransportStd.exchange` + `Exchange.nextEvent`
  whole-body control.

  Boundary: those public calls against a check-owned loopback capture peer
  (`check/BodySourcePeer.c`) bound only to `127.0.0.1` on an ephemeral port, in generated-CA
  HTTPS mode (`https://localhost:<port>/upload`) or plain HTTP mode
  (`http://127.0.0.1:<port>/upload`), together with the peer's exact observed request head,
  body byte count, body FNV-1a 64 digest and completion report.

  Given: fresh CA and leaf credentials generated with OpenSSL under a fresh temporary
  directory outside the repository, the peer compiled there with `cc`, and one fresh peer
  process per row. Each row's configuration carries a relative 5000 ms deadline
  (production adds it to the current monotonic time).

  When: send `POST /upload` with no caller headers and a deterministic pattern body, either
  through `openExchange` + `nextEventWhileSending` or through the whole-body `exchange` route,
  drain the response, close the exchange, and read the peer's `REPORT` line.

  Then: the response stream yields exactly one head with status 200, the body `body-ok`, no
  nonempty trailers and `.complete`; the peer observed exactly the row's expected request head
  bytes, exactly the declared body byte count, the contract-computed FNV-1a 64 digest, and
  `complete=1`, then exited 0. Each row prints one `PASS <id>: <summary>` or
  `FAIL <id>: <details>` line; any failure makes the process exit nonzero.

  Rows:
    bs-tls-16384-boundary             TLS deferred, one 16384-byte piece
    bs-tls-16385-first-over-threshold TLS deferred, one 16385-byte piece
    bs-tls-32768                      TLS deferred, one 32768-byte piece
    bs-tls-16m-one-piece              TLS deferred, one 16777216-byte piece
    bs-tls-16m-split-16k              TLS deferred, 1024 x 16384-byte pieces
    bs-tls-16m-split-64k              TLS deferred, 256 x 65536-byte pieces
    bs-tls-16m-whole-body             TLS whole-body `Request.body` 16777216 bytes
    bs-plain-32768                    plain HTTP deferred, one 32768-byte piece

  Run from the package directory:
    lake build transport-std-bodysource-contract && lake exe transport-std-bodysource-contract
-/
import Std.Async
import Std.Time
import Http.Value
import TransportStd
import TransportStd.Error

open Http
open TransportStd

namespace BodySourceContract

/-! ## Reporting helpers -/

def finishRow (id : String) (failures : Array String) (summary : String) : IO Bool := do
  if failures.isEmpty then do
    IO.println s!"PASS {id}: {summary}"
    pure true
  else do
    IO.println s!"FAIL {id}: {String.intercalate "; " failures.toList}"
    pure false

def checkTrue (failures : Array String) (label : String) (condition : Bool) :
    Array String :=
  if condition then failures else failures.push s!"{label}: condition was false"

def checkEq {α : Type} [BEq α] [Repr α] (failures : Array String) (label : String)
    (expected actual : α) : Array String :=
  if expected == actual then failures
  else failures.push s!"{label}: expected {repr expected}, got {repr actual}"

def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none => s!"<{bytes.size} octets>"

def describeExit : Option UInt32 → String
  | some code => toString code
  | none => "none"

/-! ## Hex and FNV-1a 64 helpers -/

def hexValue? (character : Char) : Option UInt8 :=
  let value := character.toNat
  if 48 ≤ value && value ≤ 57 then some (UInt8.ofNat (value - 48))
  else if 97 ≤ value && value ≤ 102 then some (UInt8.ofNat (value - 87))
  else if 65 ≤ value && value ≤ 70 then some (UInt8.ofNat (value - 55))
  else none

def decodeHex (text : String) : Option ByteArray :=
  let rec go (characters : List Char) (bytes : ByteArray) : Option ByteArray :=
    match characters with
    | [] => some bytes
    | high :: low :: rest => do
        let high ← hexValue? high
        let low ← hexValue? low
        go rest (bytes.push (high * 16 + low))
    | _ => none
  go text.toList ByteArray.empty

def hexDigitChar (value : Nat) : Char :=
  if value < 10 then Char.ofNat (48 + value)
  else Char.ofNat (87 + value)

def formatFnv (value : UInt64) : String :=
  let number := value.toNat
  let characters := (List.range 16).map fun index =>
    let shift := (15 - index) * 4
    hexDigitChar ((number / 2 ^ shift) % 16)
  String.ofList characters

def fnvOffset : UInt64 := UInt64.ofNat 0xcbf29ce484222325

def fnvPrime : UInt64 := UInt64.ofNat 0x100000001b3

def fnvByte (accumulator : UInt64) (byte : UInt8) : UInt64 :=
  (UInt64.xor accumulator (UInt64.ofNat byte.toNat)) * fnvPrime

def fnvBytes (bytes : ByteArray) : UInt64 :=
  bytes.foldl fnvByte fnvOffset

def patternByte (pieceIndex offset : Nat) : UInt8 :=
  UInt8.ofNat ((offset * 31 + (offset / 64) * 17 + pieceIndex * 53 + 90) % 256)

/-- Streaming FNV-1a 64 over one piece generated by the pattern formula, without holding it. -/
def fnvPiece (accumulator : UInt64) (pieceIndex length : Nat) : UInt64 :=
  let rec go (offset remaining : Nat) (current : UInt64) : UInt64 :=
    match remaining with
    | 0 => current
    | r + 1 => go (offset + 1) r (fnvByte current (patternByte pieceIndex offset))
  go 0 length accumulator

/-- Streaming FNV-1a 64 over a sequence of pieces with `pieceIndex` from 0. -/
def fnvSplit (accumulator : UInt64) (pieceCount pieceSize : Nat) : UInt64 :=
  let rec go (pieceIndex remaining : Nat) (current : UInt64) : UInt64 :=
    match remaining with
    | 0 => current
    | r + 1 => go (pieceIndex + 1) r (fnvPiece current pieceIndex pieceSize)
  go 0 pieceCount accumulator

def makePiece (pieceIndex length : Nat) : ByteArray :=
  let rec go (offset remaining : Nat) (bytes : ByteArray) : ByteArray :=
    match remaining with
    | 0 => bytes
    | r + 1 => go (offset + 1) r (bytes.push (patternByte pieceIndex offset))
  go 0 length (ByteArray.emptyWithCapacity length)

/-! ## Body sources -/

def onePieceSource (length : Nat) : BodySource :=
  { length := some length
    openReader := do
      let delivered ← IO.mkRef false
      pure { next := do
        if ← delivered.get then
          pure BodyRead.end
        else do
          delivered.set true
          pure (BodyRead.piece (makePiece 0 length)) } }

def splitSource (pieceCount pieceSize : Nat) : BodySource :=
  { length := some (pieceCount * pieceSize)
    openReader := do
      let cursor ← IO.mkRef 0
      pure { next := do
        let index ← cursor.get
        if index ≥ pieceCount then
          pure BodyRead.end
        else do
          cursor.set (index + 1)
          pure (BodyRead.piece (makePiece index pieceSize)) } }

/-! ## Bounded clock and line reads -/

def awaitTask {α : Type} (millis : Nat) (label : String)
    (task : Task (Except IO.Error α)) : IO α := do
  let deadline := (← IO.monoMsNow) + millis
  let mut finished := false
  let mut expired := false
  while !finished && !expired do
    match ← IO.getTaskState task with
    | .finished => finished := true
    | _ =>
        if (← IO.monoMsNow) ≥ deadline then
          expired := true
        else do
          IO.sleep 10
          pure ()
  if !(← IO.hasFinished task) then
    throw (IO.userError s!"{label}: did not finish within {millis} ms")
  match ← IO.wait task with
  | .ok value => pure value
  | .error error => throw error

/-- Read one line, returning `none` only on EOF before any octet. -/
def readLineOpt (handle : IO.FS.Handle) (limit : Nat) : IO (Option String) := do
  let mut bytes : Array UInt8 := #[]
  let mut newline := false
  let mut eof := false
  while !newline && !eof && bytes.size < limit do
    let chunk ← handle.read 1
    if chunk.size == 0 then
      eof := true
    else
      let byte := chunk.get! 0
      if byte == 10 then
        newline := true
      else
        bytes := bytes.push byte
  if bytes.size == 0 && eof && !newline then
    pure none
  else
    let text := (String.fromUTF8? (ByteArray.mk bytes) |>.getD "").trimAscii.toString
    pure (some text)

def readLineWithin (handle : IO.FS.Handle) (millis : Nat) (label : String) :
    IO (Option String) := do
  let task ← IO.asTask (readLineOpt handle 131072)
  try
    awaitTask millis label task
  catch _ => pure none

def findReportLine (handle : IO.FS.Handle) (remaining : Nat) : IO (Option String) := do
  match remaining with
  | 0 => pure none
  | n + 1 =>
      match ← readLineOpt handle 131072 with
      | none => pure none
      | some line =>
          if line.startsWith "REPORT " then pure (some line)
          else findReportLine handle n

/-! ## Loopback peer process -/

structure Peer where
  port : Nat
  readReport : Nat → IO (Option String)
  waitExit : Nat → IO (Option UInt32)
  stop : IO Unit

def startPeer (executable certDir : System.FilePath) (tls : Bool) : IO Peer := do
  let args :=
    if tls then
      #["--tls", (certDir / "server.crt").toString, (certDir / "server.key").toString]
    else
      #["--plain"]
  let child ← IO.Process.spawn {
    cmd := executable.toString
    args := args
    stdin := .null
    stdout := .piped
    stderr := .inherit }
  let exited ← IO.mkRef (none : Option UInt32)
  let waitExit : Nat → IO (Option UInt32) := fun millis => do
    match ← exited.get with
    | some status => pure (some status)
    | none =>
        let deadline := (← IO.monoMsNow) + millis
        let rec loop (fuel : Nat) : IO (Option UInt32) := do
          match fuel with
          | 0 => pure none
          | f + 1 =>
              match ← child.tryWait with
              | some status => do
                  exited.set (some status)
                  pure (some status)
              | none =>
                  if (← IO.monoMsNow) ≥ deadline then
                    pure none
                  else do
                    IO.sleep 20
                    loop f
        loop (millis / 20 + 2)
  let stop : IO Unit := do
    match ← exited.get with
    | some _ => pure ()
    | none => do
        try child.kill catch _ => pure ()
        let _ ← waitExit 3000
        pure ()
  let readReport : Nat → IO (Option String) := fun millis => do
    let task ← IO.asTask (findReportLine child.stdout 32)
    try
      awaitTask millis "the peer report line" task
    catch _ => pure none
  let port? ←
    try
      let line? ← readLineWithin child.stdout 3000 "the peer readiness line"
      match line? with
      | none => throw (IO.userError "the peer closed stdout before its readiness line")
      | some text =>
          match text.dropPrefix? "PORT " with
          | some portText =>
              match portText.toString.toNat? with
              | some port =>
                  if port == 0 then
                    throw (IO.userError s!"the peer reported port zero: {reprStr text}")
                  else pure (some port)
              | none =>
                  throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")
          | none =>
              throw (IO.userError s!"the peer printed {reprStr text} instead of a port line")
    catch error => do
      stop
      throw error
  match port? with
  | some port => pure { port, readReport, waitExit, stop }
  | none =>
      stop
      throw (IO.userError "the peer readiness line did not name a port")

/-! ## Peer report -/

structure PeerReport where
  raw : String
  head : ByteArray
  bodyBytes : Nat
  bodyFnv : String
  complete : Bool

def parsePeerReport (line : String) : Option PeerReport := do
  let tokens := (line.splitOn " ").filter fun token => !token.isEmpty
  match tokens with
  | "REPORT" :: fields =>
      let extract (key : String) : Option String :=
        fields.findSome? fun token =>
          match token.dropPrefix? (key ++ "=") with
          | some value => some value.toString
          | none => none
      let headHex ← extract "head_hex"
      let bodyBytesText ← extract "body_bytes"
      let bodyBytes ← bodyBytesText.toNat?
      let bodyFnv ← extract "body_fnv"
      if bodyFnv.length != 16 then
        none
      else do
        let completeText ← extract "complete"
        let complete ←
          match completeText with
          | "0" => some false
          | "1" => some true
          | _ => none
        let head ← decodeHex headHex
        pure { raw := line, head, bodyBytes, bodyFnv, complete }
  | _ => none

/-! ## Exchanges and response drain -/

structure Drain where
  status : Option Nat := none
  headCount : Nat := 0
  body : ByteArray := ByteArray.empty
  trailerFields : Array Header := #[]
  complete : Bool := false
  failure : Option TransportStd.Error := none
  endedWhileOpen : Bool := false

partial def drainExchange (exchange : Exchange)
    (step : Exchange → IO (Except Error (Option Event)))
    (fuel : Nat) (acc : Drain) : IO Drain := do
  if fuel == 0 then
    pure { acc with endedWhileOpen := true }
  else
    match ← step exchange with
    | .error error => pure { acc with failure := some error }
    | .ok none => pure { acc with endedWhileOpen := true }
    | .ok (some event) =>
        match event with
        | .head head =>
            drainExchange exchange step (fuel - 1)
              { acc with status := some head.status.code, headCount := acc.headCount + 1 }
        | .body bytes =>
            drainExchange exchange step (fuel - 1)
              { acc with body := acc.body ++ bytes }
        | .trailers fields =>
            drainExchange exchange step (fuel - 1)
              { acc with trailerFields := acc.trailerFields ++ fields }
        | .complete =>
            pure { acc with complete := true }

def checkDrain (failures : Array String) (drain : Drain) : Array String :=
  let failures :=
    match drain.failure with
    | some error =>
        failures.push
          s!"response ended with typed error {reprStr error} ({toString error})"
    | none => failures
  let failures :=
    if drain.headCount == 1 then failures
    else failures.push s!"expected exactly one response head, got {drain.headCount}"
  let failures :=
    match drain.status with
    | some 200 => failures
    | some code => failures.push s!"expected status 200, got {code}"
    | none => failures.push "no response head arrived"
  let failures :=
    if drain.body == String.toUTF8 "body-ok" then failures
    else failures.push s!"expected response body body-ok, got {describeBytes drain.body}"
  let failures :=
    if drain.trailerFields.isEmpty then failures
    else failures.push s!"unexpected response trailers: {reprStr drain.trailerFields}"
  let failures :=
    if drain.complete then failures
    else if drain.endedWhileOpen then
      failures.push "response stream ended without a complete event"
    else
      failures.push "response did not complete"
  failures

/-! ## Rows -/

inductive BodyShape where
  | onePiece (length : Nat)
  | split (pieceCount : Nat) (pieceSize : Nat)

structure RowSpec where
  id : String
  tls : Bool
  wholeBody : Bool
  shape : BodyShape

def totalLength : BodyShape → Nat
  | .onePiece length => length
  | .split pieceCount pieceSize => pieceCount * pieceSize

def expectedDigest (shape : BodyShape) : UInt64 :=
  match shape with
  | .onePiece length => fnvPiece fnvOffset 0 length
  | .split pieceCount pieceSize => fnvSplit fnvOffset pieceCount pieceSize

def rowSpecs : Array RowSpec := #[
  { id := "bs-tls-16384-boundary", tls := true, wholeBody := false,
    shape := .onePiece 16384 },
  { id := "bs-tls-16385-first-over-threshold", tls := true, wholeBody := false,
    shape := .onePiece 16385 },
  { id := "bs-tls-32768", tls := true, wholeBody := false,
    shape := .onePiece 32768 },
  { id := "bs-tls-16m-one-piece", tls := true, wholeBody := false,
    shape := .onePiece 16777216 },
  { id := "bs-tls-16m-split-16k", tls := true, wholeBody := false,
    shape := .split 1024 16384 },
  { id := "bs-tls-16m-split-64k", tls := true, wholeBody := false,
    shape := .split 256 65536 },
  { id := "bs-tls-16m-whole-body", tls := true, wholeBody := true,
    shape := .onePiece 16777216 },
  { id := "bs-plain-32768", tls := false, wholeBody := false,
    shape := .onePiece 32768 }
]

structure Env where
  peerExecutable : System.FilePath
  certDir : System.FilePath

def runRow (env : Env) (spec : RowSpec) : IO (Array String × String) := do
  let total := totalLength spec.shape
  let (wholeBytes?, expectedFnv) : Option ByteArray × UInt64 ←
    if spec.wholeBody then do
      let bytes := makePiece 0 total
      pure (some bytes, fnvBytes bytes)
    else
      pure (none, expectedDigest spec.shape)
  let expectedFnvHex := formatFnv expectedFnv
  let peer ← startPeer env.peerExecutable env.certDir spec.tls
  try
    let port := peer.port
    let scheme := if spec.tls then "https" else "http"
    let host := if spec.tls then "localhost" else "127.0.0.1"
    let authority := s!"{host}:{port}"
    let url : Url := { scheme := scheme, host := host, port := some port, path := "/upload" }
    let expectedHead := String.toUTF8
      s!"POST /upload HTTP/1.1\r\nHost: {authority}\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
    let deadline := Std.Time.Millisecond.Offset.ofNat 5000
    let config : Config :=
      if spec.tls then
        { tlsCaFile := some (env.certDir / "ca.crt").toString, deadline := some deadline }
      else
        { deadline := some deadline }
    let requestBase : Request := { method := .post, url := url }
    let request : Request :=
      if spec.wholeBody then
        match wholeBytes? with
        | some bytes => { requestBase with body := bytes }
        | none => requestBase
      else
        match spec.shape with
        | .onePiece length => { requestBase with bodySource := some (onePieceSource length) }
        | .split pieceCount pieceSize =>
            { requestBase with bodySource := some (splitSource pieceCount pieceSize) }
    let mut failures : Array String := #[]
    let mut exchangeError? : Option TransportStd.Error := none
    let mut drain : Drain := {}
    let mut opened? : Option Exchange := none
    if spec.wholeBody then do
      match ← TransportStd.exchange config request with
      | .error error => exchangeError? := some error
      | .ok exchange => do
          opened? := some exchange
          drain ← drainExchange exchange TransportStd.nextEvent 100000 {}
    else do
      match ← TransportStd.openExchange config request with
      | .error error => exchangeError? := some error
      | .ok exchange => do
          opened? := some exchange
          drain ← drainExchange exchange TransportStd.nextEventWhileSending 100000 {}
    match opened? with
    | some exchange =>
        let _ ← TransportStd.Exchange.close exchange
        pure ()
    | none => pure ()
    match exchangeError? with
    | some error =>
        failures := failures.push
          s!"exchange failed with typed error {reprStr error} ({toString error})"
    | none =>
        failures := checkDrain failures drain
    let reportLine? ← peer.readReport 3000
    let exit? ← peer.waitExit 3000
    match reportLine? with
    | none =>
        failures := failures.push
          s!"peer report missing (exit={describeExit exit?})"
    | some line =>
        match parsePeerReport line with
        | none =>
            failures := failures.push
              s!"malformed peer report {reprStr line} (exit={describeExit exit?})"
        | some report =>
            let reportDetail := s!"report [{report.raw}] exit={describeExit exit?}"
            failures :=
              if report.head == expectedHead then failures
              else failures.push
                s!"peer head mismatch: expected {describeBytes expectedHead}, got {describeBytes report.head} ({reportDetail})"
            failures :=
              if report.bodyBytes == total then failures
              else failures.push
                s!"peer body_bytes: expected {total}, got {report.bodyBytes} ({reportDetail})"
            failures :=
              if report.bodyFnv == expectedFnvHex then failures
              else failures.push
                s!"peer body_fnv: expected {expectedFnvHex}, got {report.bodyFnv} ({reportDetail})"
            failures :=
              if report.complete then failures
              else failures.push s!"peer did not complete the request body ({reportDetail})"
            if report.complete then
              failures :=
                match exit? with
                | some 0 => failures
                | some code =>
                    failures.push s!"peer exited {code} after a complete report ({reportDetail})"
                | none =>
                    failures.push s!"peer did not exit after its report ({reportDetail})"
            else pure ()
    let summary :=
      s!"head exact ({total} body bytes, fnv {expectedFnvHex}), status 200 body-ok, peer complete=1 exit=0 on port {port}"
    pure (failures, summary)
  finally
    peer.stop

/-! ## Temporary setup -/

def runTool (cmd : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := cmd, args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{cmd} exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def locatePeerSource : IO System.FilePath := do
  let cwd ← IO.currentDir
  let candidates : Array System.FilePath := #[
    cwd / "check" / "BodySourcePeer.c",
    cwd / "packages" / "transport-std" / "check" / "BodySourcePeer.c",
    cwd / ".." / ".." / "packages" / "transport-std" / "check" / "BodySourcePeer.c"]
  for candidate in candidates do
    if ← System.FilePath.pathExists candidate then
      return candidate
  throw (IO.userError s!"check/BodySourcePeer.c was not found from {cwd}")

def setupEnv (dir : System.FilePath) (source : System.FilePath) : IO Env := do
  let caKey := dir / "ca.key"
  let caCert := dir / "ca.crt"
  let caSerial := dir / "ca.srl"
  let serverKey := dir / "server.key"
  let serverCsr := dir / "server.csr"
  let serverCert := dir / "server.crt"
  let extension := dir / "localhost.ext"
  runTool "openssl" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey.toString, "-out", caCert.toString, "-days", "2",
    "-subj", "/CN=transport-std bodysource contract CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile extension
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n"
      ++ "subjectAltName=DNS:localhost\n")
  runTool "openssl" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey.toString, "-out", serverCsr.toString,
    "-subj", "/CN=localhost"]
  runTool "openssl" #[
    "x509", "-req", "-in", serverCsr.toString,
    "-CA", caCert.toString, "-CAkey", caKey.toString,
    "-CAserial", caSerial.toString, "-CAcreateserial",
    "-out", serverCert.toString, "-days", "2", "-sha256",
    "-extfile", extension.toString]
  let peerExecutable := dir / "BodySourcePeer"
  runTool "cc" #[
    "-O2", "-std=c11", "-Wall", "-Wextra", "-pthread",
    "-o", peerExecutable.toString, source.toString, "-lssl", "-lcrypto"]
  pure { peerExecutable, certDir := dir }

def runAll : IO UInt32 := do
  let dir ← IO.FS.createTempDir
  let ok ←
    try
      let source ← locatePeerSource
      let env ← setupEnv dir source
      let mut allPassed := true
      for spec in rowSpecs do
        let passed ←
          try
            let (failures, summary) ← runRow env spec
            finishRow spec.id failures summary
          catch error => do
            IO.println s!"FAIL {spec.id}: {error}"
            pure false
        allPassed := passed && allPassed
      pure allPassed
    catch error => do
      IO.println s!"FAIL setup: {error}"
      pure false
    finally
      try IO.FS.removeDirAll dir catch _ => pure ()
  pure (if ok then 0 else 1)

end BodySourceContract

def main : IO UInt32 := BodySourceContract.runAll
