/-
  Per-connection admission facts for the Unix-domain serving route and the mapping from a typed
  LeanIn peer-credential error to the route's `IO.Error` connection failure.
-/
import LeanIn.Net.Unix

namespace HttpServerLeanin.Admission

/-- What the Unix route knows about one accepted connection at connection-body entry: the exact
bound filesystem path bytes and the connection's owner-lane peer-credential snapshot. Immutable
data: no handle, mutex, or capability token lives here. -/
structure ConnectionFacts where
  /-- The exact bytes of the bound Unix-domain socket path. -/
  path : ByteArray
  /-- The peer identity captured by the kernel at accept and read on the owner lane. -/
  peerCredentials : LeanIn.Net.Unix.PeerCredentials
deriving BEq, DecidableEq

private def reprPathBytes (path : ByteArray) : String :=
  match String.fromUTF8? path with
  | some text => reprStr text
  | none => s!"<{path.size} bytes>"

instance : Repr ConnectionFacts where
  reprPrec facts _ :=
    s!"ConnectionFacts(path := {reprPathBytes facts.path}, peerCredentials := {reprStr facts.peerCredentials})"

/-- Map a typed LeanIn peer-credential failure to the exact `IO.Error` the Unix route reports to
`onConnectionFailure` before failing the connection closed. -/
def peerCredentialsError : LeanIn.Net.Unix.PeerCredentialsError → IO.Error
  | .unsupported =>
      IO.userError "Unix peer credentials are unsupported on this host"
  | .unavailable cause =>
      IO.userError s!"Unix peer credentials are unavailable: {cause}"

end HttpServerLeanin.Admission
