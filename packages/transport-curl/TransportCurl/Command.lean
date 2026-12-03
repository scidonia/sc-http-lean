/-
  The curl invocation: its argv, and the meaning of its exit status.

  One exchange is one process whose parts arrive through files: `-D` writes the response head,
  `-o` the body, and `--data-binary @` reads the request body. Files keep binary request and
  response bytes intact and make the boundary between the parts explicit. This invocation does
  not request `--no-buffer`, so curl may buffer writes to its body file; regardless, this engine
  waits for the process to exit and reads files afterwards, exposing one whole response rather
  than body pieces. That is this adapter's process lifecycle, not a curl limitation.

  The argv is the same instruction this engine has always written: `--proto =https,http` so a
  redirect or a scheme rewrite cannot become a `file:` read, `--tlsv1.2` as the TLS floor, the
  caller's protocol flag, deadline and connection timeout in curl's seconds spelling, TLS
  verification on unless the caller turned it off, the request body staged with
  `--data-binary @`, and an empty `Expect:` and `Content-Type:` so curl does not add its own
  expectation or form content type.

  The exit status is read before the header dump, so a failed exchange never manufactures a
  response. Codes 6 and 7 are resolution and connection refusal; 28 is the deadline; 35 and the
  SSL family are a failed TLS exchange; every other non-zero status is an exchange failure
  carrying the last 400 characters curl wrote to stderr.
-/
import Http.Value
import TransportCurl.Config
import TransportCurl.Error

namespace TransportCurl

open Http

/-- Where one curl process writes the parts of an exchange. `headFile` receives the `-D` header
dump and `bodyFile` the `-o` body; `uploadFile` is the staged request body `--data-binary` reads.
`exchange` creates temporary paths for these and removes them afterwards. -/
structure Paths where
  /-- The path curl's `-D` header dump is written to. -/
  headFile : String
  /-- The path curl's `-o` response body is written to. -/
  bodyFile : String
  /-- The staged request body, when the request carries one. -/
  uploadFile : Option String := none
deriving Repr, BEq

/-- One curl invocation: the program and its complete argv. -/
structure Command where
  /-- The program to run. -/
  executable : String
  /-- The complete argument vector, in order. -/
  args : Array String
deriving Repr, BEq

/-- One millisecond count as the seconds argument curl's `--max-time` and `--connect-timeout`
take: whole seconds, a dot, and three fraction digits. Zero renders `0.000`, which curl reads as
no limit, so a caller that means no deadline uses `none` rather than `some 0`. -/
def deadlineSeconds (ms : Nat) : String :=
  let pad3 (n : Nat) : String :=
    let text := toString n
    match text.toList.length with
    | 1 => "00" ++ text
    | 2 => "0" ++ text
    | _ => text
  s!"{ms / 1000}.{pad3 (ms % 1000)}"

/-- A URL curl can be handed: it has a host, and the rendered form carries no space or control
character that would become an extra argument byte or a second request line. -/
private def validateUrl (url : Url) : Except Error Unit := do
  if url.host.isEmpty then
    throw (.invalidRequest "the URL has no host")
  let rendered := url.render
  for c in rendered.toList do
    let n := c.toNat
    if n ≤ 32 || n == 127 then
      throw (.invalidRequest s!"the URL carries a control character or space: {reprStr rendered}")

/-- Re-check one field at the point it would become an argv element. A `Header` is already safe
by construction; the check keeps the refusal at the boundary where curl receives it. -/
private def validateHeader (header : Header) : Except Error Unit :=
  match header.validate with
  | .ok () => .ok ()
  | .error .emptyName => .error (.invalidRequest "a header has an empty name")
  | .error (.nonTokenName name) =>
    .error (.invalidRequest s!"header name {reprStr name} is not a token")
  | .error (.controlInValue name) =>
    .error (.invalidRequest s!"header {name} carries a control character in its value")

/-- Everything this engine refuses before starting a process: an unrenderable URL, a request that
names two body forms, an incremental body source this whole-response engine cannot stage, a HEAD
request with a body, a header that fails its re-check, and a chunked request body, which curl is
not told to encode. -/
def validate (request : Request) : Except Error Unit := do
  validateUrl request.url
  match request.bodyConflict? with
  | some detail => throw (.invalidRequest detail)
  | none => pure ()
  if request.bodySource.isSome then
    throw (.invalidRequest
      "the curl engine cannot carry an incremental request body source; use a native transport")
  if request.method == .head && request.body.size > 0 then
    throw (.invalidRequest "a HEAD request carries no body")
  for header in request.headers do
    validateHeader header
  if request.headers.any (fun header => header.nameEq "transfer-encoding") then
    throw (.invalidRequest
      "the curl engine does not send chunked request bodies; remove Transfer-Encoding")

/-- The command one exchange runs, or why the request cannot be carried. This is the inspection
entry point: it writes no bytes and starts no process, so a caller can render and assert the
argv against paths it supplies. `exchange` supplies staged temporary paths instead. -/
def command? (cfg : Config) (request : Request) (paths : Paths) :
    Except Error Command := do
  validate request
  let mut args : Array String :=
    #["-sS", "-D", paths.headFile, "--proto", "=https,http", "--tlsv1.2"]
  -- `-I` prints the head block on curl's standard output, which `-o` would capture as a body. A
  -- HEAD response has no body, so it is not redirected to the body file.
  if request.method != .head then
    args := (args.push "-o").push paths.bodyFile
  match cfg.protocol with
  | .auto => pure ()
  | .http1_1 => args := args.push "--http1.1"
  | .http2 => args := args.push "--http2"
  | .http2PriorKnowledge => args := args.push "--http2-prior-knowledge"
  match cfg.deadlineMs with
  | some ms => args := (args.push "--max-time").push (deadlineSeconds ms)
  | none => pure ()
  match cfg.connectTimeoutMs with
  | some ms => args := (args.push "--connect-timeout").push (deadlineSeconds ms)
  | none => pure ()
  if cfg.insecureSkipVerify then
    args := args.push "-k"
  if request.method == .head then
    args := args.push "-I"
  else
    args := (args.push "-X").push request.method.toString
  let callerContentType := request.headers.any (fun header => header.nameEq "content-type")
  for header in request.headers do
    if header.nameEq "content-length" || header.nameEq "transfer-encoding"
        || header.nameEq "expect" || header.nameEq "connection" then
      pure ()
    else
      args := (args.push "-H").push s!"{header.name}: {header.value}"
  -- curl adds `Expect: 100-continue` for bodies over a kilobyte, and a form content type of its
  -- own for `--data-binary`; neither is this adapter's decision to make. The empty value removes
  -- the field curl would otherwise add.
  args := (args.push "-H").push "Expect:"
  if paths.uploadFile.isSome && !callerContentType then
    args := (args.push "-H").push "Content-Type:"
  match paths.uploadFile with
  | some path => args := (args.push "--data-binary").push ("@" ++ path)
  | none => pure ()
  args := (args.push "--url").push request.url.render
  pure { executable := cfg.curlExecutable, args }

/-- The failure a curl exit code stands for. The diagnostic is curl's own stderr, cut to its
last 400 characters when longer. -/
def classifyExit (code : Nat) (stderr : String) : Error :=
  let tail :=
    if stderr.length ≤ 400 then stderr
    else "…" ++ (stderr.drop (stderr.length - 400)).toString
  match code with
  | 28 => .deadlineExceeded
  | 6 | 7 => .connectionFailed s!"curl exit {code}: {tail}"
  | 35 | 51 | 53 | 54 | 58 | 59 | 60 | 64 | 66 | 77 | 80 | 82 | 83 | 90 | 91 =>
    .exchangeFailed s!"TLS failure (curl exit {code}): {tail}"
  | _ => .exchangeFailed s!"curl exit {code}: {tail}"

end TransportCurl
