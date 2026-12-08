/-
  A pure retry decision.

  Retrying is a property of the call, not of the failure alone: a request that is not
  idempotent must not be replayed, however transient the failure looked. `decide` therefore
  takes whether the call is idempotent as an argument and refuses every non-idempotent replay,
  transport failures included.

  The policy is generic over the caller's failure-code type: this module names no provider's
  status vocabulary. A caller supplies the codes it treats as transient, and a decoded code is
  classified by membership even when the attempt also reports a transport failure. The
  transport flag classifies only a failure that arrives with no decoded code.

  The delay is computed from the failed attempt count, and jitter is supplied by the caller as
  pure data. The configured maximum caps the total delay, jitter included, so a jittered retry
  never waits longer than `maxDelayMs`. Nothing here reads a clock or a random source, so the
  same inputs give the same decision.
-/
import Http.Value

namespace Http.Policy.Retry

open Http

/-- Retry policy. `maxAttempts` counts the first attempt, so the default of three allows the
first call and at most two replays.

`maxDelayMs` caps the delay before a retry, jitter included. Jitter is drawn by the caller from
`[0, jitterCapMs]`; a zero cap disables it and the decision ignores the caller's jitter value. -/
structure Policy (Code : Type) where
  /-- The most attempts a call may make, the first call included. -/
  maxAttempts : Nat := 3
  /-- The delay before the second attempt. -/
  initialDelayMs : Nat := 200
  /-- The largest delay this policy ever returns. -/
  maxDelayMs : Nat := 20_000
  /-- The factor each later attempt's base delay grows by. -/
  multiplier : Nat := 2
  /-- The inclusive upper bound on caller-supplied jitter; zero disables jitter. -/
  jitterCapMs : Nat := 0
  /-- The failure codes the caller treats as transient. -/
  retryableCodes : List Code := []
deriving Repr, BEq

/-- The failure that just happened. `attempt` is one-based: the first call is attempt 1. -/
structure Attempt (Code : Type) where
  /-- The number of this failed attempt, counting the first call as 1. -/
  attempt : Nat
  /-- The decoded failure code, when the failure carried one. -/
  code : Option Code := none
  /-- Whether the failure was below HTTP: a refused connection, a reset, a timeout while
  reading. -/
  transportFailure : Bool := false
deriving Repr, BEq

/-- What to do next. A retry carries the delay to wait first, as data. -/
inductive Decision where
  /-- Wait `delayMs` and replay the call. -/
  | retry (delayMs : Nat)
  /-- Do not replay the call. -/
  | stop
deriving Repr, BEq, DecidableEq

/-- Whether a method is idempotent under RFC 9110: replaying it has the same effect as sending
it once. `POST` and `PATCH` are not idempotent, so a caller derives the argument of `decide`
from the request method with this function. An extension method's semantics are unknown to this
policy, so it is treated as non-idempotent: a method not explicitly known to be safe to replay is
never replayed. -/
def isIdempotent : Method → Bool
  | .get => true
  | .head => true
  | .put => true
  | .delete => true
  | .post => false
  | .patch => false
  | .extension _ => false

namespace Policy

/-- The delay before retrying after `attempt` failed attempts: exponential, capped, and never
above `maxDelayMs`. The first failed attempt waits `initialDelayMs`; each later one multiplies
the base by `multiplier`. -/
def delayFor (p : Policy Code) (attempt : Nat) : Nat :=
  let rec grow (steps current : Nat) : Nat :=
    match steps with
    | 0 => current
    | steps + 1 => grow steps (min (current * p.multiplier) p.maxDelayMs)
  grow (attempt - 1) (min p.initialDelayMs p.maxDelayMs)

/-- Decide whether to retry. A non-idempotent call stops unconditionally. A decoded failure is
retryable when its code is in the policy's set, even when the attempt also flags a transport
failure; the transport flag classifies only a failure that carries no decoded code. The retry
delay is `delayFor` after the failed attempt plus the caller's normalized jitter, capped at
`maxDelayMs`. -/
def decide [BEq Code] (p : Policy Code) (idempotent : Bool)
    (a : Attempt Code) (jitter : Nat) : Decision :=
  if a.attempt >= p.maxAttempts then .stop
  else if !idempotent then .stop
  else
    let retryable :=
      match a.code with
      | some code => p.retryableCodes.contains code
      | none => a.transportFailure
    if !retryable then .stop
    else
      let jitter :=
        if p.jitterCapMs == 0 then 0 else jitter % (p.jitterCapMs + 1)
      .retry (min (p.delayFor a.attempt + jitter) p.maxDelayMs)

end Policy

namespace Attempt

/-- The failure of the first attempt. -/
def first (Code : Type) (code : Option Code := none)
    (transportFailure : Bool := false) : Attempt Code :=
  { attempt := 1, code, transportFailure }

/-- The next attempt after `a`, for a caller that decided to retry. -/
def next (Code : Type) (a : Attempt Code) (code : Option Code := none)
    (transportFailure : Bool := false) : Attempt Code :=
  { attempt := a.attempt + 1, code, transportFailure }

end Attempt

end Http.Policy.Retry
