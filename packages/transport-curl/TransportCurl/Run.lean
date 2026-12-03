/-
  One whole response, carried by one curl process.

  The engine creates a private temporary directory for the request body and two output paths,
  runs the command `TransportCurl.command?` renders, waits for the process to exit, and only then
  reads the parts back. `exchange` takes a `Http.Request` and returns one `Http.Response`; it has
  no stream type, so there is nowhere to deliver a body increment or a trailing-fields event.

  Waiting before reading is this adapter's process lifecycle, not an inherent curl limitation. The
  invocation does not request `--no-buffer`, so curl may buffer writes to its `-o` file; in any
  case, this engine does not open it until `child.wait` returns.
  A caller that needs the native `Http.StreamResponse`/`Http.StreamPiece` shape uses a native
  adapter; supporting it here would be a separate streaming entry point with its own process
  lifecycle.

  Every staged path is recorded before anything can fail, so a failure while staging, spawning,
  or reading still removes what was created. A path that cannot be removed is reported: the
  exchange's own failure is returned unchanged (and the leftover path is printed), while a
  successful exchange whose temporary files remain becomes `cleanupFailed` rather than a success
  that hides bytes on disk.
-/
import Http.Value
import Http.Wire.Types
import Http.Wire.Body
import TransportCurl.Command
import TransportCurl.Config
import TransportCurl.Dump
import TransportCurl.Error

namespace TransportCurl

open Http

/-- Read to the end through a `read` function, keeping at most `limit` bytes. The read runs to
end-of-stream even past the limit, so a process cannot block on a full pipe because the
diagnostic stopped being drained. -/
private def readAllUpTo (read : USize → IO ByteArray) (limit : Nat) : IO ByteArray := do
  let mut acc : ByteArray := .empty
  let mut go := true
  while go do
    let chunk ← read 65536
    if chunk.size == 0 then
      go := false
    else if acc.size < limit then
      acc := acc ++ chunk.extract 0 (min (limit - acc.size) chunk.size)
  return acc

/-- Remove a staged file. An already-absent file is not a failure; anything else is returned as
the reason the file remains. -/
private def removeStaged (path : System.FilePath) : IO (Option String) := do
  try
    IO.FS.removeFile path
    pure none
  catch
    | .noFileOrDirectory .. => pure none
    | e => pure (some s!"{path}: {e}")

/-- Run one exchange through a validated request. -/
private def exchangeValidated (cfg : Config) (request : Request) :
    IO (Except Error Response) := do
  let mut staged : Array System.FilePath := #[]
  let mut tempDirectory? : Option System.FilePath := none
  let result ←
    try
      let tempDirectory ← IO.FS.createTempDir
      tempDirectory? := some tempDirectory
      let uploadPath? : Option String ←
        if request.body.size == 0 then
          pure none
        else do
          let path := tempDirectory / "upload"
          staged := staged.push path
          IO.FS.writeBinFile path request.body
          pure (some path.toString)
      let headPath := tempDirectory / "head"
      let bodyPath := tempDirectory / "body"
      staged := (staged.push headPath).push bodyPath
      let paths : Paths := {
        headFile := headPath.toString
        bodyFile := bodyPath.toString
        uploadFile := uploadPath? }
      match command? cfg request paths with
      | .error error => pure (.error error)
      | .ok command =>
        let child ← IO.Process.spawn {
          cmd := command.executable
          args := command.args
          stdin := .null
          stdout := .null
          stderr := .piped }
        let stderrRef ← IO.mkRef (ByteArray.empty)
        let stderrTask ← IO.asTask (prio := .default) (do
          stderrRef.set (← readAllUpTo child.stderr.read 65536))
        let code ← child.wait
        match ← IO.wait stderrTask with
        | .error e =>
          pure (.error (.exchangeFailed s!"reading curl's diagnostic: {e}"))
        | .ok () =>
          let stderrText := String.fromUTF8? (← stderrRef.get) |>.getD ""
          if code != 0 then
            pure (.error (classifyExit code.toNat stderrText))
          else do
            let dump ← IO.FS.readBinFile headPath
            match parseDump dump with
            | .error error => pure (.error error)
            | .ok head =>
              match Http.Wire.framingFor request.method head.status head.headers with
              | .error wireError =>
                pure (.error (.protocolError
                  s!"the response framing is not valid: {reprStr wireError}"))
              | .ok framing =>
                -- curl writes no `-o` file when the response has no body (HEAD, 204, 304), so the
                -- absence of the file is the correct outcome there rather than a failure.
                let body ←
                  if request.method == .head || framing == .noBody then
                    pure ByteArray.empty
                  else
                    IO.FS.readBinFile bodyPath
                pure (.ok {
                  version := head.version
                  status := head.status
                  headers := head.headers
                  body := body })
    catch e =>
      pure (.error (.exchangeFailed s!"running {cfg.curlExecutable}: {e}"))
  let mut cleanupFailures : Array String := #[]
  for path in staged do
    match ← removeStaged path with
    | some reason => cleanupFailures := cleanupFailures.push reason
    | none => pure ()
  match tempDirectory? with
  | none => pure ()
  | some path =>
    try
      IO.FS.removeDir path
    catch
      | .noFileOrDirectory .. => pure ()
      | e => cleanupFailures := cleanupFailures.push s!"{path}: {e}"
  if cleanupFailures.isEmpty then
    pure result
  else
    let detail := String.intercalate "; " cleanupFailures.toList
    match result with
    | .error error =>
      -- The exchange's own failure is what the caller classifies; the leftover file is
      -- reported where a caller running the program sees it rather than replacing that failure.
      IO.eprintln s!"transport-curl: a temporary file remains after a failed exchange: {detail}"
      pure (.error error)
    | .ok _ => pure (.error (.cleanupFailed detail))

/-- Carry one request as one curl process and return the complete response.

The response arrives after the process has exited: this entry point waits for curl, then reads
the `-o` file, and returns one `Http.Response`. This invocation does not request `--no-buffer`,
so curl may buffer writes; regardless, it does not read the file while curl is alive and has no
incremental or cancellation surface; a native transport is the route to `Http.StreamPiece`
delivery.

A request whose body is an incremental source is refused with `Error.invalidRequest` before a
temporary path is made or a process is started: this adapter materialises a whole upload file, and
an empty upload would silently send a different request. -/
def exchange (cfg : Config) (request : Request) : IO (Except Error Response) := do
  match validate request with
  | .error error => pure (.error error)
  | .ok () => exchangeValidated cfg request

end TransportCurl
