/-
  Strict client-identity interop against nginx.

  Actor: a client application calling the public one-shot `TransportStd.exchange` and the public
  `Http.Session.Session.run` boundary through `TransportStd.pooledPool`. Boundary: real exchanges
  over `127.0.0.1` with the strict nginx instance `run.sh` starts, which requires a client
  certificate verified against one client authority. No host HTTP tool, no public network, no
  language model.

  `all` runs the four client cases in order. The trusted identity completes one full one-shot
  exchange and two sequential pooled exchanges with the exact expected status and body. A session
  presenting no identity against the strict TLS 1.3 listener, and a session presenting an identity
  signed by a separate untrusted client authority, each complete the TLS handshake: nginx verifies
  the presented identity and refuses the request at the HTTP layer with status 400. This check
  asserts that observed status, not a typed TLS refusal, and `run.sh` binds the server's recorded
  `$ssl_client_verify` result. The typed `Tls.Error.clientIdentityRequired` refusal and the
  handshake or record-layer TLS refusals of a strict peer are covered by the packages' strict-peer
  runtime checks; nginx is not claimed to produce them here. Every assertion prints one `PASS` or
  `FAIL` line, and this check exits nonzero when any assertion failed.
-/
import TransportStd
import TransportStd.Pool
import Http.Session

open Http TransportStd

namespace MtlsInterop

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion reports its own
outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-- A readable rendering of bytes for failure messages. `ByteArray` carries no `Repr` instance in
this toolchain, so byte comparisons report their content through this function. -/
def describeBytes (bytes : ByteArray) : String :=
  match String.fromUTF8? bytes with
  | some text => reprStr text
  | none =>
    s!"<{bytes.size} octets: "
      ++ String.intercalate " " (bytes.toList.map fun b => toString b.toNat) ++ ">"

def checkEqBytes (label : String) (expected actual : ByteArray) : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {describeBytes expected}, got {describeBytes actual}"
    pure false

/-! ## Fixtures -/

abbrev Error := TransportStd.Error

abbrev Session := Http.Session.Session Error

/-- The URL of the suite's one document on the nginx listener at `port`. The IP literal is what
the generated server leaf names, so the session verifies the server as an address. -/
def urlOf (port : Nat) : IO Url := do
  match Url.parse? s!"https://127.0.0.1:{port}/mtls" with
  | some url => pure url
  | none => throw (IO.userError s!"the loopback URL for port {port} is not representable")

/-! ## One-shot exchange -/

/-- Drain one one-shot exchange to its completed response. The body is joined from the delivered
pieces, so the exact body comparison binds what the peer sent. -/
def drainExchange (exchange : Exchange) : IO (Except Error (Nat × ByteArray)) := do
  let mut status : Option Nat := none
  let mut body := ByteArray.empty
  let mut outcome : Except Error (Nat × ByteArray) :=
    .error (.receiveFailed "the response head was never delivered")
  let mut finished := false
  while !finished do
    match ← nextEvent exchange with
    | .error error =>
        outcome := .error error
        finished := true
    | .ok none =>
        outcome := .error (.receiveFailed "the exchange ended without a completed response")
        finished := true
    | .ok (some event) =>
        match event with
        | .head head => status := some head.status.code
        | .body bytes => body := body ++ bytes
        | .trailers _ => pure ()
        | .complete =>
            match status with
            | some code => outcome := .ok (code, body)
            | none => outcome := .error (.receiveFailed "the exchange completed without a head")
            finished := true
  pure outcome

/-! ## C1: the trusted identity completes one one-shot exchange -/

def caseTrustedOneShot (port : Nat) (ca cert key : String) : IO Bool := do
  let url ← urlOf port
  match ← exchange
      { tlsCaFile := some ca, tlsClientCertFile := some cert, tlsClientKeyFile := some key }
      { method := .get, url := url } with
  | .error error => do
      reportFailure "trusted one-shot" s!"the exchange reported {repr error} at its boundary"
      pure false
  | .ok handle =>
      match ← drainExchange handle with
      | .error error => do
          reportFailure "trusted one-shot" s!"the exchange failed: {repr error}"
          pure false
      | .ok (status, body) => do
          let statusOk ← checkEq "trusted one-shot: status" 200 status
          let bodyOk ← checkEqBytes "trusted one-shot: body" "mtls-body".toUTF8 body
          pure (statusOk && bodyOk)

/-! ## C2 and C3: a rejected client identity is answered 400 after TLS -/

/-- Present a client identity, or none, to the strict listener and require nginx's HTTP-layer
refusal. The strict configuration completes the TLS handshake before it verifies the presented
identity, so a missing or untrusted certificate reaches the request as a 400 response. The
`$ssl_client_verify` result that distinguishes the two cases is asserted from the access log by
`run.sh`. -/
def caseRejectedIdentity (label : String) (port : Nat) (ca : String)
    (cert key : Option String) : IO Bool := do
  let url ← urlOf port
  let config : Config := {
    tlsCaFile := some ca
    tlsClientCertFile := cert
    tlsClientKeyFile := key }
  match ← exchange config { method := .get, url := url } with
  | .error error => do
      reportFailure label s!"the exchange reported {repr error} at its boundary"
      pure false
  | .ok handle =>
      match ← drainExchange handle with
      | .error error => do
          reportFailure label s!"the exchange failed: {repr error}"
          pure false
      | .ok (status, _body) =>
          checkEq (label ++ ": nginx answered 400 after TLS") 400 status

/-! ## C4: two sequential pooled requests with the trusted identity -/

/-- A fresh pooled session over the adapter configuration that carries the trusted identity. The
retry classifier is `.permanent`, so an exchange is never replayed and the observed outcome is the
first attempt's. -/
def makeSession (ca cert key : String) : IO Session := do
  let poolConfig : Http.Session.Pool.Config Error := { maxIdlePerOrigin := 4 }
  let pool ← TransportStd.pooledPool poolConfig
    { tlsCaFile := some ca, tlsClientCertFile := some cert, tlsClientKeyFile := some key }
  pure {
    config := { classify := fun _ => .permanent }
    transport := Http.Session.Pool.toTransport pool }

def expectOk (label : String) (session : Session) (port : Nat) : IO Bool := do
  let url ← urlOf port
  match ← Http.Session.Session.run session { method := .get, url := url } with
  | .error failure => do
      reportFailure label s!"the session reported {repr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq (label ++ ": status") 200 response.status.code
      let bodyOk ← checkEqBytes (label ++ ": body") "mtls-body".toUTF8 response.body
      pure (statusOk && bodyOk)

/-- Both requests share one session, so the second is carried by the pooled connection the first
released; `run.sh` binds that reuse through the server's own access log. -/
def casePooledRequests (port : Nat) (ca cert key : String) : IO Bool := do
  let session ← makeSession ca cert key
  let first ← expectOk "pooled first" session port
  let second ← expectOk "pooled second" session port
  pure (first && second)

/-! ## Entry point -/

def parsePort (text : String) : IO Nat :=
  match text.toNat? with
  | some port => pure port
  | none => throw (IO.userError s!"{reprStr text} is not a port number")

def runAll (port : Nat) (ca cert key untrustedCert untrustedKey : String) : IO Bool := do
  let trusted ← caseTrustedOneShot port ca cert key
  let missing ← caseRejectedIdentity "missing identity" port ca none none
  let untrusted ← caseRejectedIdentity "untrusted identity" port ca (some untrustedCert) (some untrustedKey)
  let pooled ← casePooledRequests port ca cert key
  pure (trusted && missing && untrusted && pooled)

def main (args : List String) : IO UInt32 := do
  let ok ←
    match args with
    | ["all", portText, ca, cert, key, untrustedCert, untrustedKey] => do
        let port ← parsePort portText
        runAll port ca cert key untrustedCert untrustedKey
    | _ => do
        reportFailure "arguments"
          "expected 'all <port> <server-ca> <trusted-cert> <trusted-key> <untrusted-cert> <untrusted-key>'"
        pure false
  pure (if ok then 0 else 1)

end MtlsInterop

def main (args : List String) : IO UInt32 := MtlsInterop.main args
