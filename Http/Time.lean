/-
  Pure UTC formatting of an epoch-second instant.

  A caller that already holds an instant as seconds since `1970-01-01T00:00:00Z` can render it as
  an RFC 1123 IMF-fixdate, an ISO 8601 basic date and time, or an ISO 8601 basic calendar date.
  Nothing here reads a clock: every field comes from the number the caller passes.

  The Gregorian calendar conversion comes from `Std.Time.PlainDate`, so the proleptic Gregorian
  rules, including the century leap-year rule, are the toolchain's rather than a second
  implementation in this package. The text is rendered locally: the RFC 1123 forms use the
  English weekday and month abbreviations, and every numeric field is zero-padded.

  All three functions accept `0` through `253402300799`, the UTC instants from
  `1970-01-01T00:00:00Z` through `9999-12-31T23:59:59Z`. These forms write a four-digit year, so
  a larger instant lies outside their range and is refused with `none`; `Nat` carries no negative
  instant.
-/
import Std.Time.Date

namespace Http.Time

/-- `253402300799` seconds is `9999-12-31T23:59:59Z`, the last instant the written forms can
represent. -/
private def lastEpochSecond : Nat := 253402300799

/-- The number of seconds in one UTC day. Epoch seconds do not represent leap seconds, so every
day here is 86400 seconds long. -/
private def secondsPerDay : Nat := 86400

/-- The UTC fields of one instant, with the weekday the Gregorian calendar assigns. -/
private structure Instant where
  year : Nat
  month : Nat
  day : Nat
  hour : Nat
  minute : Nat
  second : Nat
  weekday : Std.Time.Weekday

/-- Decompose an epoch second into UTC fields, or report that the instant is outside the
representable four-digit-year range. The calendar fields come from the epoch day, and the time
of day is the remainder within that day. -/
private def instant? (epoch : Nat) : Option Instant :=
  if epoch ≤ lastEpochSecond then
    let dayNumber := epoch / secondsPerDay
    let secondOfDay := epoch % secondsPerDay
    let date := Std.Time.PlainDate.ofEpochDay (Std.Time.Day.Offset.ofNat dayNumber)
    some
      { year := (Std.Time.Year.Offset.toInt date.year).toNat
        month := Std.Time.Month.Ordinal.toNat date.month
        day := date.day.val.toNat
        hour := secondOfDay / 3600
        minute := secondOfDay % 3600 / 60
        second := secondOfDay % 60
        weekday := Std.Time.PlainDate.weekday date }
  else
    none

/-- An English three-letter weekday abbreviation for an RFC 1123 date. -/
private def weekdayAbbrev : Std.Time.Weekday → String
  | .monday => "Mon"
  | .tuesday => "Tue"
  | .wednesday => "Wed"
  | .thursday => "Thu"
  | .friday => "Fri"
  | .saturday => "Sat"
  | .sunday => "Sun"

/-- An English three-letter month abbreviation for an RFC 1123 date. The calendar supplies a
month in `1…12`; the final branch keeps the function total. -/
private def monthAbbrev (month : Nat) : String :=
  match month with
  | 1 => "Jan"
  | 2 => "Feb"
  | 3 => "Mar"
  | 4 => "Apr"
  | 5 => "May"
  | 6 => "Jun"
  | 7 => "Jul"
  | 8 => "Aug"
  | 9 => "Sep"
  | 10 => "Oct"
  | 11 => "Nov"
  | 12 => "Dec"
  | _ => "Jan"

/-- A decimal field padded to two digits. The callers pass values below 100. -/
private def pad2 (n : Nat) : String :=
  if n < 10 then s!"0{n}" else toString n

/-- A decimal field padded to four digits. The supported years are always four digits. -/
private def pad4 (n : Nat) : String :=
  if n < 10 then s!"000{n}"
  else if n < 100 then s!"00{n}"
  else if n < 1000 then s!"0{n}"
  else toString n

/-- Format an epoch second as an RFC 1123 IMF-fixdate in UTC, for example
`Thu, 01 Jan 1970 00:00:00 GMT`. Values through `253402300799` are accepted; a larger value is
outside the four-digit-year range and yields `none`. -/
def rfc1123 (epoch : Nat) : Option String :=
  (instant? epoch).map fun i =>
    let year := pad4 i.year
    let time := pad2 i.hour ++ ":" ++ pad2 i.minute ++ ":" ++ pad2 i.second
    s!"{weekdayAbbrev i.weekday}, {pad2 i.day} {monthAbbrev i.month} {year} {time} GMT"

/-- Format an epoch second as an ISO 8601 basic date and time in UTC, for example
`19700101T000000Z`. Values through `253402300799` are accepted; a larger value is outside the
four-digit-year range and yields `none`. -/
def iso8601Basic (epoch : Nat) : Option String :=
  (instant? epoch).map fun i =>
    let date := pad4 i.year ++ pad2 i.month ++ pad2 i.day
    let time := pad2 i.hour ++ pad2 i.minute ++ pad2 i.second
    date ++ "T" ++ time ++ "Z"

/-- Format an epoch second as an ISO 8601 basic calendar date in UTC, for example `19700101`.
Values through `253402300799` are accepted; a larger value is outside the four-digit-year range
and yields `none`. -/
def iso8601BasicDate (epoch : Nat) : Option String :=
  (instant? epoch).map fun i => pad4 i.year ++ pad2 i.month ++ pad2 i.day

end Http.Time
