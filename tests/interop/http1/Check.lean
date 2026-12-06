/-
  HTTP/1.1 interop against nginx.

  Actor: a client application calling the public `Http.Session.Session.run` boundary, with its
  transport built by `Http.Session.Pool.toTransport` over `TransportStd.pooledPool`. Boundary: one
  real exchange over `127.0.0.1` with the nginx instance `run.sh` starts. No host HTTP tool, no
  public network, no language model.

  The cases are selected by the first argument. `all` runs the request/response cases against the
  main listener and the duplicate-`Content-Length` listener: the five methods with their request
  bodies, the SSI chunked and close-delimited responses, two sequential requests that share one
  connection, a followed redirect, HEAD, 204, and 304, and a malformed response paired with a
  valid control. `deadline` runs the single real-clock case against the stalling upstream: a
  1-second deadline on `/stall` must report the exact typed `deadlineExpired` failure. `run.sh`
  invokes that case alone as a child under `timeout --kill-after=1s 10s`.

  Each case builds its own pool, so a case's connection state is never inherited from the one
  before it. Every assertion prints one `PASS` or `FAIL` line, and this check exits nonzero when
  any assertion failed. The nginx access log is the server-side observation, and `run.sh` asserts
  it; this check asserts only what the client observes.
-/
import TransportStd.Pool
import Http.Session

open Http

namespace Http1Interop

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

/-! ## Session fixtures -/

abbrev Error := TransportStd.Error

abbrev Session := Http.Session.Session Error

/-- The URL of `path` on the nginx listener at `port`. -/
def urlOf (port : Nat) (path : String) : IO Url := do
  match Url.parse? s!"http://127.0.0.1:{port}{path}" with
  | some url => pure url
  | none => throw (IO.userError s!"the loopback URL for {path} is not representable")

/-- A fresh pooled session. The retry classifier is `.permanent`, so an exchange is never replayed
and the observed outcome is the first attempt's. -/
def makeSession (idle : Nat := 4) (adapterConfig : TransportStd.Config := {}) : IO Session := do
  let poolConfig : Http.Session.Pool.Config Error := { maxIdlePerOrigin := idle }
  let pool ← TransportStd.pooledPool poolConfig adapterConfig
  pure {
    config := { classify := fun _ => .permanent }
    transport := Http.Session.Pool.toTransport pool }

/-- One `Session.run` call. -/
def runRequest (session : Session) (method : Method) (port : Nat) (path : String)
    (body : ByteArray := .empty) :
    IO (Except (Http.Session.Failure Error) Response) := do
  let url ← urlOf port path
  Http.Session.Session.run session { method := method, url := url, body := body }

/-- Assert a successful response's exact status and body. A body that is empty is asserted through
the same comparison a nonempty body is, so an empty-body assertion is backed by the nonempty
bodies the other cases bind. -/
def expectOk (label : String) (session : Session) (method : Method) (port : Nat)
    (path : String) (body : ByteArray) (status : Nat) (expectedBody : String) : IO Bool := do
  match ← runRequest session method port path body with
  | .error failure => do
      reportFailure label s!"the session reported {repr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq (label ++ ": status") status response.status.code
      let bodyOk ← checkEqBytes (label ++ ": body") expectedBody.toUTF8 response.body
      pure (statusOk && bodyOk)

/-! ## C1: the five methods reach nginx -/

/-- GET, POST, PUT, PATCH and DELETE against their own nginx targets. The two POSTs carry 4 and 8
octets, so the access log's request-byte growth binds the body nginx received to the body the
client supplied; `run.sh` compares the two rows. -/
def caseMethods (port : Nat) : IO Bool := do
  let session ← makeSession
  let getOk ← expectOk "methods get" session .get port "/method-get" .empty 200 "get-ok"
  let postSmall ←
    expectOk "methods post (4 octets)" session .post port "/method-post" "aaaa".toUTF8 200
      "post-ok"
  let postLarge ←
    expectOk "methods post (8 octets)" session .post port "/method-post" "aaaaaaaa".toUTF8 200
      "post-ok"
  let putOk ←
    expectOk "methods put" session .put port "/method-put" "putok".toUTF8 200 "put-ok"
  let patchOk ←
    expectOk "methods patch" session .patch port "/method-patch" "patchok".toUTF8 200 "patch-ok"
  let deleteOk ←
    expectOk "methods delete" session .delete port "/method-delete" "delok".toUTF8 200
      "delete-ok"
  pure (getOk && postSmall && postLarge && putOk && patchOk && deleteOk)

/-! ## C2: an SSI response nginx frames with chunked transfer coding -/

def caseChunked (port : Nat) : IO Bool := do
  let session ← makeSession
  match ← runRequest session .get port "/chunked" with
  | .error failure => do
      reportFailure "chunked" s!"the session reported {repr failure}"
      pure false
  | .ok response => do
      let statusOk ← checkEq "chunked: status" 200 response.status.code
      let bodyOk ←
        checkEqBytes "chunked: body" "chunked-/chunked-end".toUTF8 response.body
      let codingOk ←
        checkEq "chunked: transfer-encoding" (response.header? "Transfer-Encoding")
          (some "chunked")
      pure (statusOk && bodyOk && codingOk)

/-! ## C3: an SSI response nginx delimits by closing the connection -/

/-- The close-delimited response is read to the end of the connection, and the following request
must open a new connection; `run.sh` binds the two logged connection numbers. -/
def caseCloseDelimited (port : Nat) : IO Bool := do
  let session ← makeSession
  let firstOk ←
    match ← runRequest session .get port "/close" with
    | .error failure => do
        reportFailure "close" s!"the session reported {repr failure}"
        pure false
    | .ok response => do
        let statusOk ← checkEq "close: status" 200 response.status.code
        let bodyOk ← checkEqBytes "close: body" "close-/close-end".toUTF8 response.body
        let connectionOk ←
          checkEq "close: connection" (response.header? "Connection") (some "close")
        let lengthOk ←
          checkEq "close: no content-length" (response.header? "Content-Length")
            (none : Option String)
        let codingOk ←
          checkEq "close: no transfer-encoding" (response.header? "Transfer-Encoding")
            (none : Option String)
        pure (statusOk && bodyOk && connectionOk && lengthOk && codingOk)
  let secondOk ← expectOk "close: following request" session .get port "/plain" .empty 200
    "plain-body"
  pure (firstOk && secondOk)

/-! ## C4: two sequential requests share one pooled connection -/

def caseReuse (port : Nat) : IO Bool := do
  let session ← makeSession
  let firstOk ← expectOk "reuse first" session .get port "/plain" .empty 200 "plain-body"
  let secondOk ← expectOk "reuse second" session .get port "/plain" .empty 200 "plain-body"
  pure (firstOk && secondOk)

/-! ## C5: the session follows a redirect -/

def caseRedirect (port : Nat) : IO Bool := do
  let session ← makeSession
  expectOk "redirect final response" session .get port "/redirect" .empty 200 "redirect-target"

/-! ## C6: HEAD carries no body -/

/-- The status is bound and the body must be empty. `run.sh` pairs this with the nonempty GET body
of C1, which the same body comparison accepts. -/
def caseHead (port : Nat) : IO Bool := do
  let session ← makeSession
  expectOk "head" session .head port "/head" .empty 200 ""

/-! ## C7 and C8: the statuses that never carry a body -/

def caseNoContent (port : Nat) : IO Bool := do
  let session ← makeSession
  expectOk "no-content" session .get port "/no-content" .empty 204 ""

def caseNotModified (port : Nat) : IO Bool := do
  let session ← makeSession
  expectOk "not-modified" session .get port "/not-modified" .empty 304 ""

/-! ## C9: a duplicate `Content-Length` from nginx is a typed failure -/

/-- A valid response on the same transport is the control; then the dedicated listener's response
carries two `Content-Length` fields and must be refused as the exact typed wire failure rather
than assembled into a plausible body. -/
def caseDuplicateContentLength (port dupPort : Nat) : IO Bool := do
  let session ← makeSession
  let controlOk ← expectOk "duplicate control" session .get port "/plain" .empty 200 "plain-body"
  let refusedOk ←
    match ← runRequest session .get dupPort "/duplicate" with
    | .ok response => do
        reportFailure "duplicate content-length"
          s!"the session assembled a response with status {response.status.code}"
        pure false
    | .error failure => do
        let expected : Http.Session.Failure Error :=
          .transport (.protocolFailed (.wire .duplicateContentLength))
        checkEq "duplicate content-length is the typed wire failure" expected failure
  pure (controlOk && refusedOk)

/-! ## C10: a stalled upstream reaches the exchange deadline -/

/-- One GET to the nginx `/stall` target, whose upstream records the request and never responds.
The 1-second deadline must surface the adapter's typed `deadlineExpired` through the session, not
a status, a body, or an untyped exception. -/
def caseDeadline (port : Nat) : IO Bool := do
  let session ← makeSession (idle := 1)
    { deadline := some (Std.Time.Millisecond.Offset.ofNat 1000) }
  match ← runRequest session .get port "/stall" with
  | .ok response => do
      reportFailure "deadline"
        s!"the stalled exchange returned status {response.status.code}"
      pure false
  | .error failure => do
      let expected : Http.Session.Failure Error := .transport .deadlineExpired
      checkEq "deadline is the typed adapter failure" expected failure

/-! ## Entry point -/

def parsePort (label text : String) : IO Nat :=
  match text.toNat? with
  | some port => pure port
  | none => throw (IO.userError s!"{label} {reprStr text} is not a port number")

def runAll (port dupPort : Nat) : IO Bool := do
  let methods ← caseMethods port
  let chunked ← caseChunked port
  let closeDelimited ← caseCloseDelimited port
  let reuse ← caseReuse port
  let redirect ← caseRedirect port
  let head ← caseHead port
  let noContent ← caseNoContent port
  let notModified ← caseNotModified port
  let duplicate ← caseDuplicateContentLength port dupPort
  pure (methods && chunked && closeDelimited && reuse && redirect && head && noContent
    && notModified && duplicate)

def main (args : List String) : IO UInt32 := do
  let ok ←
    match args with
    | ["all", portText, dupText] => do
        let port ← parsePort "the main port" portText
        let dupPort ← parsePort "the duplicate-response port" dupText
        runAll port dupPort
    | ["deadline", portText] => do
        let port ← parsePort "the main port" portText
        caseDeadline port
    | _ => do
        reportFailure "arguments"
          "expected 'all <port> <duplicate-port>' or 'deadline <port>'"
        pure false
  pure (if ok then 0 else 1)

end Http1Interop

def main (args : List String) : IO UInt32 := Http1Interop.main args
