/-
  One whole response, carried by one curl process.

  The engine creates a private temporary directory for the request body and two output paths,
  runs the command `TransportCurl.command?` renders, and reads the parts back after the process
  exits.
  Because the body file is only complete when the process has exited, the response arrives as one
  piece: `exchange` takes a `Http.Request` and returns a complete `Http.Response`. A caller that
  needs incremental delivery uses a native adapter; this one has no incremental surface to offer.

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

The body arrives whole: curl writes it to the `-o` file, so it is only complete once the process
has exited. There is no incremental read and no cancellation surface on this entry point; an
adapter that needs either uses a native transport. -/
def exchange (cfg : Config) (request : Request) : IO (Except Error Response) := do
  match validate request with
  | .error error => pure (.error error)
  | .ok () => exchangeValidated cfg request

end TransportCurl
