/-
  Why a curl exchange did not produce a response.

  The engine is a process adapter: it can refuse a request before starting curl, the peer can
  be unreachable, curl can exceed the deadline the engine passed it, curl can report a failed
  TLS exchange, or the header dump and body files can carry something other than one response.
  Each is a distinct constructor, so a caller selects retry behaviour from the failure's class
  rather than from prose.
-/

namespace TransportCurl

/-- Why one curl exchange did not produce a response. -/
inductive Error where
  /-- The request itself cannot be handed to curl: an unrenderable URL, a HEAD request with a
  body, a header that could not be re-checked, or a chunked request body this engine does not
  encode. Nothing was started. -/
  | invalidRequest (detail : String)
  /-- The peer could not be reached: name resolution failed, or the connection was refused.
  These are curl's exit codes 6 and 7. -/
  | connectionFailed (detail : String)
  /-- The request was sent and the exchange failed: a TLS failure, another non-zero curl exit
  that is not the deadline, or curl itself could not be run. -/
  | exchangeFailed (detail : String)
  /-- The exchange exceeded the deadline the engine passed as `--max-time` (curl exit 28). -/
  | deadlineExceeded
  /-- The header dump is not one HTTP response, or its body framing is ambiguous. -/
  | protocolError (detail : String)
  /-- A temporary file the engine staged could not be removed, so request or response bytes
  may remain on disk. -/
  | cleanupFailed (detail : String)
deriving Repr, BEq

/-- The error as one line, naming its class and detail. -/
def Error.toString : Error → String
  | .invalidRequest detail => s!"invalid request: {detail}"
  | .connectionFailed detail => s!"connection failed: {detail}"
  | .exchangeFailed detail => s!"exchange failed: {detail}"
  | .deadlineExceeded => "deadline exceeded"
  | .protocolError detail => s!"protocol error: {detail}"
  | .cleanupFailed detail => s!"cleanup failed: {detail}"

instance : ToString Error := ⟨Error.toString⟩

end TransportCurl
