/-
  Date and time formatting checks for the UTC forms, through the public `Http.Time` entry points
  only.

  Actor: an HTTP package consumer holding an instant as an epoch-second `Nat`. Boundary: the
  returned `Option String` from `Http.Time.rfc1123`, `Http.Time.iso8601Basic`, or
  `Http.Time.iso8601BasicDate`. Each assertion compares the complete returned option, so a
  missing, altered, or extra character fails, and every accepted instant is supplied as a literal
  to all three formatters.

  The checks bind the RFC 1123 IMF-fixdate, ISO 8601 basic date and time, and ISO 8601 basic
  calendar date forms at the epoch, the 2000 leap day, the 2038 second, a date after the
  non-leap century year 2100, and the accepted maximum `253402300799`. They bind the first
  instant outside the four-digit-year range, `253402300800`, to `none` in every form, including
  the shared inclusive bound. No check opens a socket, reads a clock, writes a file, or uses
  another external system.

  Run from the repository root:
    nix develop "path:$PWD" -c lake env lean --run tests/time/Check.lean
-/
import Http.Time

namespace TimeCheck

/-! ## Reporting -/

/-- Report one failed assertion without stopping the run, so every assertion in this invocation
reports its own outcome. -/
def reportFailure (label detail : String) : IO Unit :=
  IO.println s!"FAIL {label}: {detail}"

/-- Compare a complete value. The expected and actual renderings are both reported, so an
assertion names the value it received rather than only that it differed. -/
def checkEq {α : Type} (label : String) (expected actual : α) [BEq α] [Repr α] : IO Bool :=
  if expected == actual then do
    IO.println s!"PASS {label}"
    pure true
  else do
    reportFailure label s!"expected {repr expected}, got {repr actual}"
    pure false

/-! ## Epoch-second inputs -/

def epochSecond : Nat := 0
def leapDaySecond : Nat := 951782400
def second2038 : Nat := 2147483647
def dayAfterCentury : Nat := 4107542400
def lastSecond : Nat := 253402300799
def firstOutsideRange : Nat := 253402300800

/-! ## RFC 1123 -/

def checkRfc1123 : IO Bool := do
  let a ← checkEq "T1-R0: the epoch renders its RFC 1123 UTC fields"
    (some "Thu, 01 Jan 1970 00:00:00 GMT") (Http.Time.rfc1123 epochSecond)
  let b ← checkEq "T1-R1: the 2000 leap day renders its RFC 1123 UTC fields"
    (some "Tue, 29 Feb 2000 00:00:00 GMT") (Http.Time.rfc1123 leapDaySecond)
  let c ← checkEq "T1-R2: the 2038 second renders its RFC 1123 UTC fields"
    (some "Tue, 19 Jan 2038 03:14:07 GMT") (Http.Time.rfc1123 second2038)
  let d ← checkEq "T1-R3: the day after the non-leap century year renders its RFC 1123 weekday"
    (some "Mon, 01 Mar 2100 00:00:00 GMT") (Http.Time.rfc1123 dayAfterCentury)
  let e ← checkEq "T1-R4: the accepted maximum renders its RFC 1123 UTC fields"
    (some "Fri, 31 Dec 9999 23:59:59 GMT") (Http.Time.rfc1123 lastSecond)
  let f ← checkEq "T1-R5: the first out-of-range second is refused"
    none (Http.Time.rfc1123 firstOutsideRange)
  pure (a && b && c && d && e && f)

/-! ## ISO 8601 basic date and time -/

def checkIso8601Basic : IO Bool := do
  let a ← checkEq "T1-B0: the epoch renders its ISO basic date and time"
    (some "19700101T000000Z") (Http.Time.iso8601Basic epochSecond)
  let b ← checkEq "T1-B1: the 2000 leap day renders its ISO basic date and time"
    (some "20000229T000000Z") (Http.Time.iso8601Basic leapDaySecond)
  let c ← checkEq "T1-B2: the 2038 second renders its ISO basic date and time"
    (some "20380119T031407Z") (Http.Time.iso8601Basic second2038)
  let d ← checkEq "T1-B3: the day after the non-leap century year renders its ISO basic date"
    (some "21000301T000000Z") (Http.Time.iso8601Basic dayAfterCentury)
  let e ← checkEq "T1-B4: the accepted maximum renders its ISO basic date and time"
    (some "99991231T235959Z") (Http.Time.iso8601Basic lastSecond)
  let f ← checkEq "T1-B5: the first out-of-range second is refused"
    none (Http.Time.iso8601Basic firstOutsideRange)
  pure (a && b && c && d && e && f)

/-! ## ISO 8601 basic date -/

def checkIso8601BasicDate : IO Bool := do
  let a ← checkEq "T1-D0: the epoch renders its ISO basic date"
    (some "19700101") (Http.Time.iso8601BasicDate epochSecond)
  let b ← checkEq "T1-D1: the 2000 leap day renders its ISO basic date"
    (some "20000229") (Http.Time.iso8601BasicDate leapDaySecond)
  let c ← checkEq "T1-D2: the 2038 second renders its ISO basic date"
    (some "20380119") (Http.Time.iso8601BasicDate second2038)
  let d ← checkEq "T1-D3: the day after the non-leap century year renders its ISO basic date"
    (some "21000301") (Http.Time.iso8601BasicDate dayAfterCentury)
  let e ← checkEq "T1-D4: the accepted maximum renders its ISO basic date"
    (some "99991231") (Http.Time.iso8601BasicDate lastSecond)
  let f ← checkEq "T1-D5: the first out-of-range second is refused"
    none (Http.Time.iso8601BasicDate firstOutsideRange)
  pure (a && b && c && d && e && f)

/-! ## Shared range contract -/

/-- The inclusive upper bound and the immediate refusal are one policy shared by every formatter,
so each public entry point is bound independently at both ends. -/
def checkSharedRange : IO Bool := do
  let a ← checkEq "T1-S0: RFC 1123 accepts the inclusive maximum"
    (some "Fri, 31 Dec 9999 23:59:59 GMT") (Http.Time.rfc1123 lastSecond)
  let b ← checkEq "T1-S1: RFC 1123 refuses the first second past the maximum"
    none (Http.Time.rfc1123 firstOutsideRange)
  let c ← checkEq "T1-S2: ISO basic date and time accepts the inclusive maximum"
    (some "99991231T235959Z") (Http.Time.iso8601Basic lastSecond)
  let d ← checkEq "T1-S3: ISO basic date and time refuses the first second past the maximum"
    none (Http.Time.iso8601Basic firstOutsideRange)
  let e ← checkEq "T1-S4: ISO basic date accepts the inclusive maximum"
    (some "99991231") (Http.Time.iso8601BasicDate lastSecond)
  let f ← checkEq "T1-S5: ISO basic date refuses the first second past the maximum"
    none (Http.Time.iso8601BasicDate firstOutsideRange)
  pure (a && b && c && d && e && f)

end TimeCheck

open TimeCheck

/-! ## Public signatures the checks rest on -/

#check @Http.Time.rfc1123
#check @Http.Time.iso8601Basic
#check @Http.Time.iso8601BasicDate

def main : IO Unit := do
  let mut allOk := true
  allOk := (← checkRfc1123) && allOk
  allOk := (← checkIso8601Basic) && allOk
  allOk := (← checkIso8601BasicDate) && allOk
  allOk := (← checkSharedRange) && allOk
  if allOk then
    IO.println "time check: all assertions passed"
  else
    throw (IO.userError "time check: at least one assertion failed")
