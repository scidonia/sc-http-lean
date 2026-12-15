/-
  C4: the message-level error taxonomy maps onto the byte-stream view's error channel as a stated,
  typed mapping, with no failure crossing as a string.

  Actor: the `websocket-leanin` check, as a caller of the public pure mapping entry points
  `Error.toStreamError` and `StreamError.toNetError` (pure values are exercised through their
  public entry points).

  Boundary: the public mapping entry points in `WebSocketLeanin.Error` — a pure boundary; no
  carrier, network, peer, or clock is involved.

  Given: one value of each `Error` class — `.busy`; `.protocol msg`; `.messageLimit n`;
  `.fragmentLimit n`; `.transport` with a cancelled cause; `.transport` with a deadlineExpired
  cause; `.transport` with a further cause; and `.cleanupFailed` whose operation is in each of
  those classes — plus StreamError values for every constructor, including values whose payloads
  or renderings look like another class's.

  When: apply `Error.toStreamError` to each `Error` value, and `StreamError.toNetError` to each
  StreamError value.

  Then: the stated mapping holds exactly, asserting the result's constructor and payload, never a
  rendered string: `.busy`→`.busy`; `.protocol`→`.protocol`; `.messageLimit`→`.messageLimit`;
  `.fragmentLimit`→`.fragmentLimit`; cancelled cause→`.cancelled`; deadlineExpired cause→`.deadline`;
  any other transport cause→`.transport cause`; `.cleanupFailed` maps its operation cause per that
  operation's class, and its release failure appears in no StreamError. The fold:
  `.deadline`/`.cancelled`/`.busy` and the other plain carriers pass verbatim; `.protocol m`→`.io m`;
  `.messageLimit n`→`.io "message limit: <n>"`; `.fragmentLimit n`→`.io "fragment limit: <n>"`;
  `.transport cause`→`.io` with the transport cause's rendered detail.

  Why: consumers receive Net.Error-shaped typed failures from the byte-stream view rather than
  prose, and the mapping from the message-level taxonomy is stated rather than incidental.

  Run from the package directory after building the library:
    lake build WebSocketLeanin
    lake env lean \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libnetuv.so \
      --load-dynlib=.lake/packages/leanin/.lake/build/lib/libpinned_cell.so \
      --run check/StreamErrorMappingContract.lean

  The plain `lake env lean --run` shape fails before the check starts for this package with the
  missing native implementation of `LeanIn.Runtime.AtomicUInt64.new`; the loader flags above
  supply the already-built LeanIn libraries the interpreter needs.
-/
import WebSocketLeanin
import LeanIn.Net.Error

open WebSocketLeanin

namespace StreamErrorMappingContract

/-! ## Reporting and constructor-wise comparison -/

def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

/-- Compare two StreamErrors by constructor and payload. StreamError's constructors are matched
structurally; no rendered string is consulted, so a payload that happens to spell another class's
rendering cannot satisfy a different constructor. -/
def sameStreamError (expected actual : StreamError) : Bool :=
  match expected, actual with
  | .connect a, .connect b => a == b
  | .dns a, .dns b => a == b
  | .deadline, .deadline => true
  | .cancelled, .cancelled => true
  | .busy, .busy => true
  | .closed, .closed => true
  | .io a, .io b => a == b
  | .protocol a, .protocol b => a == b
  | .messageLimit a, .messageLimit b => a == b
  | .fragmentLimit a, .fragmentLimit b => a == b
  | .transport a, .transport b => a == b
  | _, _ => false

/-- Compare two LeanIn.Net.Error values by constructor and payload, matching `LeanIn.Net.Error`
structurally because it carries no `BEq` and its rendering is not an identity. -/
def sameNetError (expected actual : LeanIn.Net.Error) : Bool :=
  match expected, actual with
  | .connect a, .connect b => a == b
  | .dns a, .dns b => a == b
  | .deadline, .deadline => true
  | .cancelled, .cancelled => true
  | .busy, .busy => true
  | .closed, .closed => true
  | .io a, .io b => a == b
  | _, _ => false

def describeStreamError : StreamError → String
  | .connect message => s!"connect {reprStr message}"
  | .dns message => s!"dns {reprStr message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io {reprStr message}"
  | .protocol message => s!"protocol {reprStr message}"
  | .messageLimit bound => s!"messageLimit {bound}"
  | .fragmentLimit bound => s!"fragmentLimit {bound}"
  | .transport cause => s!"transport {reprStr cause}"

def describeNetError : LeanIn.Net.Error → String
  | .connect message => s!"connect {reprStr message}"
  | .dns message => s!"dns {reprStr message}"
  | .deadline => "deadline"
  | .cancelled => "cancelled"
  | .busy => "busy"
  | .closed => "closed"
  | .io message => s!"io {reprStr message}"

def checkStream (label : String) (expected actual : StreamError) : IO Bool :=
  if sameStreamError expected actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected constructor+payload {describeStreamError expected}, got {describeStreamError actual}"
    pure false

def checkNet (label : String) (expected actual : LeanIn.Net.Error) : IO Bool :=
  if sameNetError expected actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label
      s!"expected constructor+payload {describeNetError expected}, got {describeNetError actual}"
    pure false

def checkMapsTo (label : String) (input : Error) (expected : StreamError) : IO Bool :=
  checkStream label expected (Error.toStreamError input)

def checkFoldsTo (label : String) (input : StreamError) (expected : LeanIn.Net.Error) : IO Bool :=
  checkNet label expected (StreamError.toNetError input)

/-! ## Fixture values -/

/-- A transport cause with a distinctive detail, neither a cancellation nor an expired deadline. -/
def transportCause : TransportLeanin.Error := .receiveFailed "carrier read failed"

/-- A transport cause whose detail mentions a deadline in prose; it is not the engine's typed
deadline cause. -/
def proseDeadlineCause : TransportLeanin.Error := .receiveFailed "deadline expired"

/-- The release failure of a compound message-level error. It must not appear on the stream channel. -/
def releaseFailure : TransportLeanin.Error := .sendFailed "release failure appears nowhere"

def cancelledCause : TransportLeanin.Error := .protocolFailed .cancelled

def deadlineCause : TransportLeanin.Error := .protocolFailed .deadlineExpired

/-- Whether a StreamError carries `cause` at its transport constructor. -/
def carriesTransportCause (error : StreamError) (cause : TransportLeanin.Error) : Bool :=
  match error with
  | .transport observed => observed == cause
  | _ => false

/-- A compound message-level error maps its operation alone, and its release cause is absent from
the stream channel. -/
def checkCleanup (label : String) (operation : Error) (expected : StreamError) : IO Bool := do
  let actual := Error.toStreamError (.cleanupFailed operation releaseFailure)
  let mappedOk ← checkStream label expected actual
  if carriesTransportCause actual releaseFailure then do
    reportFailure s!"{label}: the release failure appears in no StreamError"
      "the release cause was carried into the stream error"
    pure false
  else do
    IO.println s!"PASS {label}: the release failure appears in no StreamError"
    pure mappedOk

/-! ## Error.toStreamError -/

def runMessageMapping : IO Bool := do
  let mut ok := true
  ok := (← checkMapsTo "Error.toStreamError: .busy maps to .busy" .busy .busy) && ok
  ok := (← checkMapsTo "Error.toStreamError: .protocol keeps its constructor and message"
    (.protocol "malformed frame") (.protocol "malformed frame")) && ok
  ok := (← checkMapsTo "Error.toStreamError: .messageLimit keeps its constructor and bound"
    (.messageLimit 17) (.messageLimit 17)) && ok
  ok := (← checkMapsTo "Error.toStreamError: .fragmentLimit keeps its constructor and bound"
    (.fragmentLimit 9) (.fragmentLimit 9)) && ok
  ok := (← checkMapsTo "Error.toStreamError: a cancelled transport cause maps to .cancelled"
    (.transport cancelledCause) .cancelled) && ok
  ok := (← checkMapsTo "Error.toStreamError: a deadlineExpired transport cause maps to .deadline"
    (.transport deadlineCause) .deadline) && ok
  ok := (← checkMapsTo "Error.toStreamError: another transport cause maps to .transport with that cause"
    (.transport transportCause) (.transport transportCause)) && ok
  ok := (← checkMapsTo
    "Error.toStreamError: a transport cause mentioning a deadline in prose stays .transport"
    (.transport proseDeadlineCause) (.transport proseDeadlineCause)) && ok
  -- No string round-trip: payloads that render like another class stay under their own constructor.
  ok := (← checkMapsTo
    "Error.toStreamError: .protocol with a messageLimit-shaped message stays .protocol"
    (.protocol "message limit: 7") (.protocol "message limit: 7")) && ok
  ok := (← checkMapsTo
    "Error.toStreamError: .protocol with a busy-shaped message stays .protocol"
    (.protocol "busy") (.protocol "busy")) && ok
  ok := (← checkMapsTo
    "Error.toStreamError: .protocol with a deadline-shaped message stays .protocol"
    (.protocol "deadline") (.protocol "deadline")) && ok
  ok := (← checkMapsTo
    "Error.toStreamError: .messageLimit with bound 7 stays .messageLimit 7"
    (.messageLimit 7) (.messageLimit 7)) && ok
  ok := (← checkCleanup "Error.toStreamError: .cleanupFailed with a .busy operation maps .busy"
    .busy .busy) && ok
  ok := (← checkCleanup
    "Error.toStreamError: .cleanupFailed with a .protocol operation maps .protocol"
    (.protocol "frame rejected") (.protocol "frame rejected")) && ok
  ok := (← checkCleanup
    "Error.toStreamError: .cleanupFailed with a .messageLimit operation maps .messageLimit"
    (.messageLimit 23) (.messageLimit 23)) && ok
  ok := (← checkCleanup
    "Error.toStreamError: .cleanupFailed with a .fragmentLimit operation maps .fragmentLimit"
    (.fragmentLimit 11) (.fragmentLimit 11)) && ok
  ok := (← checkCleanup
    "Error.toStreamError: .cleanupFailed with a cancelled transport operation maps .cancelled"
    (.transport cancelledCause) .cancelled) && ok
  ok := (← checkCleanup
    "Error.toStreamError: .cleanupFailed with a deadlineExpired transport operation maps .deadline"
    (.transport deadlineCause) .deadline) && ok
  ok := (← checkCleanup
    "Error.toStreamError: .cleanupFailed with another transport operation maps .transport with that operation cause"
    (.transport transportCause) (.transport transportCause)) && ok
  -- Affirmative control for the release-failure absence detector: a mapped result that carries a
  -- transport cause makes the detector true.
  let controlActual := Error.toStreamError (.transport transportCause)
  if carriesTransportCause controlActual transportCause then do
    IO.println "PASS Error.toStreamError: release-failure detector control: a carried transport cause is detected"
    ok := ok
  else do
    reportFailure
      "Error.toStreamError: release-failure detector control: a carried transport cause is detected"
      "the detector missed a transport cause the mapped result carries"
    ok := false
  pure ok

/-! ## StreamError.toNetError -/

def runFold : IO Bool := do
  let mut ok := true
  ok := (← checkFoldsTo "StreamError.toNetError: .connect passes through verbatim"
    (.connect "connect refused") (.connect "connect refused")) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .dns passes through verbatim"
    (.dns "no address") (.dns "no address")) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .deadline passes through verbatim"
    .deadline .deadline) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .cancelled passes through verbatim"
    .cancelled .cancelled) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .busy passes through verbatim"
    .busy .busy) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .closed passes through verbatim"
    .closed .closed) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .io passes through verbatim"
    (.io "carrier io failed") (.io "carrier io failed")) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .protocol m folds to .io m"
    (.protocol "malformed frame") (.io "malformed frame")) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .messageLimit n folds to .io with the message-limit detail"
    (.messageLimit 7) (.io "message limit: 7")) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .fragmentLimit n folds to .io with the fragment-limit detail"
    (.fragmentLimit 9) (.io "fragment limit: 9")) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .transport cause folds to .io with the transport cause's rendered detail"
    (.transport transportCause) (.io (TransportLeanin.Error.toString transportCause))) && ok
  ok := (← checkFoldsTo "StreamError.toNetError: .transport with a release-failure cause folds to .io with that cause's rendered detail"
    (.transport releaseFailure) (.io (TransportLeanin.Error.toString releaseFailure))) && ok
  -- No string round-trip: a .protocol payload equal to another constructor's name stays .io.
  ok := (← checkFoldsTo
    "StreamError.toNetError: .protocol with a deadline payload folds to .io, not .deadline"
    (.protocol "deadline") (.io "deadline")) && ok
  ok := (← checkFoldsTo
    "StreamError.toNetError: .protocol with a cancelled payload folds to .io, not .cancelled"
    (.protocol "cancelled") (.io "cancelled")) && ok
  ok := (← checkFoldsTo
    "StreamError.toNetError: .protocol with a busy payload folds to .io, not .busy"
    (.protocol "busy") (.io "busy")) && ok
  ok := (← checkFoldsTo
    "StreamError.toNetError: .connect with a deadline payload stays .connect, not .deadline"
    (.connect "deadline") (.connect "deadline")) && ok
  ok := (← checkFoldsTo
    "StreamError.toNetError: .io with a deadline payload stays .io, not .deadline"
    (.io "deadline") (.io "deadline")) && ok
  pure ok

end StreamErrorMappingContract

open StreamErrorMappingContract

def main : IO UInt32 := do
  let mappingOk ← runMessageMapping
  let foldOk ← runFold
  if mappingOk && foldOk then do
    IO.println "StreamErrorMapping contract: all assertions passed"
    pure 0
  else do
    IO.println "StreamErrorMapping contract: at least one assertion failed"
    pure 1
