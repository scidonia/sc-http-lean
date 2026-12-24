/-
  Server TLS context validation, setup refusals, read-only accessors, and free idempotence.

  The check builds `ServerTlsContext` values through the public `HttpServerLeanin.Tls` surface
  (`ServerTlsConfig`, `ServerTlsContext.new`, `ServerTlsContext.free`, `ServerTlsContext.isReleased`,
  `ServerTlsContext.alpn`, `ServerTlsContext.alpnPolicy`, `ServerTlsContext.handshakeDeadline?`, and
  `ServerTlsContext.config`) with no HTTP route and no socket. It generates temporary certificate,
  key, and CA material with the local `openssl` CLI under `n238-server-tls-context-<pid>` in
  `${TMPDIR}` when set and `/tmp` otherwise, and removes that directory on exit, including on
  failure.

  Run from the repository root:
    nix develop "path:$PWD" -c bash -c 'cd packages/http-server-leanin && lake build http-server-leanin-server-tls-context-contract && lake exe http-server-leanin-server-tls-context-contract'
-/
import HttpServerLeanin.Tls
import Tls

open HttpServerLeanin

namespace ServerTlsContextContract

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

def Reporter.check (reporter : Reporter) (label : String) (condition : Bool)
    (detail : String) : IO Bool := do
  if condition then do
    reporter.pass label
    pure true
  else do
    reporter.fail label detail
    pure false

def validConfig (dir : String) : ServerTlsConfig :=
  { serverCertFile := dir ++ "/server.crt"
    serverKeyFile := dir ++ "/server.key"
    alpn := #["h2"]
    alpnPolicy := .require }

def tryFree (ctx : ServerTlsContext) : IO (Option String) := do
  try
    ServerTlsContext.free ctx
    pure none
  catch error =>
    pure (some s!"{error}")

def validStandard (reporter : Reporter) (dir : String) : IO Unit := do
  let deadline := Std.Time.Millisecond.Offset.ofNat 1500
  let cfg : ServerTlsConfig :=
    { serverCertFile := dir ++ "/server.crt"
      serverKeyFile := dir ++ "/server.key"
      caFile := none
      requireClientCert := false
      alpn := #["h2", "http/1.1"]
      alpnPolicy := .require
      handshakeDeadline? := some deadline }
  match ← ServerTlsContext.new cfg with
  | .error error =>
      reporter.fail "valid-standard" s!"expected an accepted context, got error {repr error}"
  | .ok ctx => do
      let released ← ServerTlsContext.isReleased ctx
      let alpn := ServerTlsContext.alpn ctx
      let policy := ServerTlsContext.alpnPolicy ctx
      let actualDeadline := ServerTlsContext.handshakeDeadline? ctx
      let actualConfig := ServerTlsContext.config ctx
      let ok :=
        released == false
          && alpn == #["h2", "http/1.1"]
          && policy == Tls.Server.AlpnPolicy.require
          && actualDeadline == some deadline
          && actualConfig.serverCertFile == cfg.serverCertFile
          && actualConfig.serverKeyFile == cfg.serverKeyFile
          && actualConfig.caFile == cfg.caFile
          && actualConfig.requireClientCert == cfg.requireClientCert
          && actualConfig.alpn == cfg.alpn
          && actualConfig.alpnPolicy == cfg.alpnPolicy
          && actualConfig.handshakeDeadline? == cfg.handshakeDeadline?
      ServerTlsContext.free ctx
      let _ ← reporter.check "valid-standard" ok
        s!"isReleased={released}, alpn={reprStr alpn}, alpnPolicy={reprStr policy}, handshakeDeadline?={reprStr actualDeadline}, config={reprStr actualConfig}"
      pure ()

def validAllowNoneEmptyAlpn (reporter : Reporter) (dir : String) : IO Unit := do
  let cfg : ServerTlsConfig :=
    { serverCertFile := dir ++ "/server.crt"
      serverKeyFile := dir ++ "/server.key"
      caFile := none
      requireClientCert := false
      alpn := #[]
      alpnPolicy := .allowNone
      handshakeDeadline? := none }
  match ← ServerTlsContext.new cfg with
  | .error error =>
      reporter.fail "valid-allow-none-empty-alpn"
        s!"expected an accepted context, got error {repr error}"
  | .ok ctx => do
      let released ← ServerTlsContext.isReleased ctx
      let alpn := ServerTlsContext.alpn ctx
      let policy := ServerTlsContext.alpnPolicy ctx
      let deadline := ServerTlsContext.handshakeDeadline? ctx
      let ok :=
        released == false
          && alpn == #[]
          && policy == Tls.Server.AlpnPolicy.allowNone
          && deadline == none
      ServerTlsContext.free ctx
      let _ ← reporter.check "valid-allow-none-empty-alpn" ok
        s!"isReleased={released}, alpn={reprStr alpn}, alpnPolicy={reprStr policy}, handshakeDeadline?={reprStr deadline}"
      pure ()

def validMtlsCa (reporter : Reporter) (dir : String) : IO Unit := do
  let caPath := dir ++ "/client-ca.crt"
  let cfg : ServerTlsConfig :=
    { serverCertFile := dir ++ "/server.crt"
      serverKeyFile := dir ++ "/server.key"
      caFile := some caPath
      requireClientCert := true
      alpn := #["h2"]
      alpnPolicy := .require }
  match ← ServerTlsContext.new cfg with
  | .error error =>
      reporter.fail "valid-mtls-ca" s!"expected an accepted context, got error {repr error}"
  | .ok ctx => do
      let released ← ServerTlsContext.isReleased ctx
      let actualConfig := ServerTlsContext.config ctx
      let alpn := ServerTlsContext.alpn ctx
      let policy := ServerTlsContext.alpnPolicy ctx
      let ok :=
        released == false
          && actualConfig.caFile == some caPath
          && actualConfig.requireClientCert == true
          && alpn == #["h2"]
          && policy == Tls.Server.AlpnPolicy.require
      ServerTlsContext.free ctx
      let _ ← reporter.check "valid-mtls-ca" ok
        s!"isReleased={released}, caFile={reprStr actualConfig.caFile}, requireClientCert={actualConfig.requireClientCert}, alpn={reprStr alpn}, alpnPolicy={reprStr policy}"
      pure ()

def refusalRow (reporter : Reporter) (label : String) (cfg : ServerTlsConfig)
    (expected : Tls.Server.Error) : IO Unit := do
  match ← ServerTlsContext.new cfg with
  | .error error =>
      let _ ← reporter.check label (error == expected)
        s!"expected {repr expected}, got {repr error}"
      pure ()
  | .ok ctx => do
      ServerTlsContext.free ctx
      reporter.fail label s!"expected refusal {repr expected}, got an accepted context"

def setupRefusalRows (reporter : Reporter) (dir : String) : IO Unit := do
  let base := validConfig dir
  let setupNone : Tls.Server.Error := .refused Tls.Error.setup none
  let caFileError : Tls.Server.Error := .refused Tls.Error.caFile none
  refusalRow reporter "refuse-absent-server-cert"
    { base with serverCertFile := dir ++ "/absent.crt" } .serverCertificate
  refusalRow reporter "refuse-unparseable-server-cert"
    { base with serverCertFile := dir ++ "/bad-cert.crt" } .serverCertificate
  refusalRow reporter "refuse-absent-server-key"
    { base with serverKeyFile := dir ++ "/absent.key" } .serverKey
  refusalRow reporter "refuse-unparseable-server-key"
    { base with serverKeyFile := dir ++ "/bad-key.key" } .serverKey
  refusalRow reporter "refuse-mismatched-key"
    { base with serverKeyFile := dir ++ "/other.key" } .serverKeyCheck
  refusalRow reporter "refuse-unsupported-alpn-http10"
    { base with alpn := #["http/1.0"] } setupNone
  refusalRow reporter "refuse-unsupported-alpn-among-supported"
    { base with alpn := #["h2", "spdy/3"] } setupNone
  refusalRow reporter "refuse-alpn-comma"
    { base with alpn := #["h2,http/1.1"] } setupNone
  refusalRow reporter "refuse-alpn-overlong"
    { base with alpn := #[String.ofList (List.replicate 256 'a')] } setupNone
  refusalRow reporter "refuse-alpn-empty-entry"
    { base with alpn := #[""] } setupNone
  refusalRow reporter "refuse-alpn-nul-entry"
    { base with alpn := #["h2\u0000x"] } setupNone
  refusalRow reporter "refuse-empty-alpn-require"
    { base with alpn := #[], alpnPolicy := .require } setupNone
  refusalRow reporter "refuse-ca-without-require"
    { base with caFile := some (dir ++ "/client-ca.crt"), requireClientCert := false } setupNone
  refusalRow reporter "refuse-mtls-ca-absent"
    { base with caFile := some (dir ++ "/absent-ca.crt"), requireClientCert := true } setupNone
  refusalRow reporter "refuse-mtls-ca-unparseable"
    { base with caFile := some (dir ++ "/bad-ca.crt"), requireClientCert := true } caFileError
  refusalRow reporter "refuse-empty-cert-path"
    { base with serverCertFile := "" } setupNone
  refusalRow reporter "refuse-nul-cert-path"
    { base with serverCertFile := "srv\u0000.crt" } setupNone
  refusalRow reporter "refuse-empty-key-path"
    { base with serverKeyFile := "" } setupNone
  refusalRow reporter "refuse-nul-key-path"
    { base with serverKeyFile := "srv\u0000.key" } setupNone
  refusalRow reporter "refuse-empty-ca-path"
    { base with caFile := some "", requireClientCert := true } setupNone
  refusalRow reporter "refuse-nul-ca-path"
    { base with caFile := some "ca\u0000.crt", requireClientCert := true } setupNone

def freeIdempotent (reporter : Reporter) (dir : String) : IO Unit := do
  match ← ServerTlsContext.new (validConfig dir) with
  | .error error =>
      reporter.fail "free-idempotent" s!"expected an accepted context, got error {repr error}"
  | .ok ctx => do
      let before ← ServerTlsContext.isReleased ctx
      let firstError ← tryFree ctx
      let afterFirst ← ServerTlsContext.isReleased ctx
      let secondError ← tryFree ctx
      let afterSecond ← ServerTlsContext.isReleased ctx
      let ok :=
        before == false
          && afterFirst == true
          && afterSecond == true
          && firstError.isNone
          && secondError.isNone
      let _ ← reporter.check "free-idempotent" ok
        s!"expected unreleased then released then released with no exception; got before={before}, afterFirst={afterFirst}, afterSecond={afterSecond}, firstError={reprStr firstError}, secondError={reprStr secondError}"
      pure ()

def accessorsAfterFree (reporter : Reporter) (dir : String) : IO Unit := do
  let deadline := Std.Time.Millisecond.Offset.ofNat 1500
  let cfg : ServerTlsConfig :=
    { serverCertFile := dir ++ "/server.crt"
      serverKeyFile := dir ++ "/server.key"
      caFile := none
      requireClientCert := false
      alpn := #["h2", "http/1.1"]
      alpnPolicy := .require
      handshakeDeadline? := some deadline }
  match ← ServerTlsContext.new cfg with
  | .error error =>
      reporter.fail "accessors-after-free"
        s!"expected an accepted context, got error {repr error}"
  | .ok ctx => do
      let freeError ← tryFree ctx
      let alpn := ServerTlsContext.alpn ctx
      let policy := ServerTlsContext.alpnPolicy ctx
      let actualDeadline := ServerTlsContext.handshakeDeadline? ctx
      let actualConfig := ServerTlsContext.config ctx
      let ok :=
        freeError.isNone
          && alpn == cfg.alpn
          && policy == cfg.alpnPolicy
          && actualDeadline == cfg.handshakeDeadline?
          && actualConfig.serverCertFile == cfg.serverCertFile
          && actualConfig.serverKeyFile == cfg.serverKeyFile
          && actualConfig.caFile == cfg.caFile
          && actualConfig.requireClientCert == cfg.requireClientCert
          && actualConfig.alpn == cfg.alpn
          && actualConfig.alpnPolicy == cfg.alpnPolicy
          && actualConfig.handshakeDeadline? == cfg.handshakeDeadline?
      let _ ← reporter.check "accessors-after-free" ok
        s!"freeError={reprStr freeError}, alpn={reprStr alpn}, alpnPolicy={reprStr policy}, handshakeDeadline?={reprStr actualDeadline}, config={reprStr actualConfig}"
      pure ()

def freeCycles (reporter : Reporter) (dir : String) : IO Unit := do
  let cfg := validConfig dir
  let mut ok := true
  let mut detail := ""
  for cycle in #[1, 2, 3] do
    if ok then
      match ← ServerTlsContext.new cfg with
      | .error error =>
          ok := false
          detail := s!"cycle {cycle}: new returned error {repr error}"
      | .ok ctx => do
          let before ← ServerTlsContext.isReleased ctx
          let freeError ← tryFree ctx
          let after ← ServerTlsContext.isReleased ctx
          if before != false then
            ok := false
            detail := s!"cycle {cycle}: isReleased before free was {before}"
          else if !freeError.isNone then
            ok := false
            detail := s!"cycle {cycle}: free threw {reprStr freeError}"
          else if after != true then
            ok := false
            detail := s!"cycle {cycle}: isReleased after free was {after}"
  let _ ← reporter.check "free-cycles" ok detail
  pure ()

def runOpenSsl (label : String) (args : Array String) : IO Unit := do
  let output ← IO.Process.output { cmd := "openssl", args := args }
  if output.exitCode != 0 then
    throw (IO.userError
      s!"{label}: openssl exited {output.exitCode}: {output.stderr.trimAscii.toString}")

def generateFixtures (dir : String) : IO Unit := do
  let caCert := dir ++ "/ca.crt"
  let caKey := dir ++ "/ca.key"
  let clientCaCert := dir ++ "/client-ca.crt"
  let clientCaKey := dir ++ "/client-ca.key"
  let serverKey := dir ++ "/server.key"
  let serverCsr := dir ++ "/server.csr"
  let serverExt := dir ++ "/server.ext"
  let serverCert := dir ++ "/server.crt"
  let otherKey := dir ++ "/other.key"
  runOpenSsl "server CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", caKey, "-out", caCert, "-days", "2",
    "-subj", "/CN=server-tls-context contract CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  runOpenSsl "client CA" #[
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", clientCaKey, "-out", clientCaCert, "-days", "2",
    "-subj", "/CN=server-tls-context contract client CA",
    "-addext", "basicConstraints=critical,CA:TRUE",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
  IO.FS.writeFile serverExt
    ("basicConstraints=critical,CA:FALSE\n"
      ++ "keyUsage=critical,digitalSignature,keyEncipherment\n"
      ++ "extendedKeyUsage=serverAuth\n"
      ++ "subjectAltName=DNS:localhost\n")
  runOpenSsl "server key and request" #[
    "req", "-newkey", "rsa:2048", "-nodes", "-sha256",
    "-keyout", serverKey, "-out", serverCsr, "-subj", "/CN=localhost"]
  runOpenSsl "server certificate signing" #[
    "x509", "-req", "-in", serverCsr, "-CA", caCert, "-CAkey", caKey,
    "-CAcreateserial", "-out", serverCert, "-days", "2", "-sha256",
    "-extfile", serverExt]
  runOpenSsl "other key" #[
    "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048",
    "-out", otherKey]
  IO.FS.writeFile (dir ++ "/bad-cert.crt") "this is not a PEM certificate\n"
  IO.FS.writeFile (dir ++ "/bad-key.key") "this is not a PEM private key\n"
  IO.FS.writeFile (dir ++ "/bad-ca.crt") "this is not a PEM certificate authority\n"

def runAll (reporter : Reporter) (dir : String) : IO Unit := do
  validStandard reporter dir
  validAllowNoneEmptyAlpn reporter dir
  validMtlsCa reporter dir
  setupRefusalRows reporter dir
  freeIdempotent reporter dir
  accessorsAfterFree reporter dir
  freeCycles reporter dir

end ServerTlsContextContract

open ServerTlsContextContract

def main : IO UInt32 := do
  let tmpBase ← match ← IO.getEnv "TMPDIR" with
    | some value => if value.isEmpty then pure "/tmp" else pure value
    | none => pure "/tmp"
  let pid ← IO.Process.getPID
  let dir := tmpBase ++ "/n238-server-tls-context-" ++ toString pid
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
    runAll reporter dir
    let passed ← reporter.passed.get
    let failed ← reporter.failed.get
    cleanup
    IO.println s!"SUMMARY: {passed} passed, {failed} failed"
    if failed == 0 && passed > 0 then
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
