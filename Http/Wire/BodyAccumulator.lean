/-
  A shared accumulator for a whole response body assembled from the pieces a carrier delivers.

  The whole-response adapters receive body bytes as pieces and join them into one `Response.body`.
  A bounded whole-response call assembles those pieces through this accumulator, which refuses a
  piece that would take the retained body past the selected bound before it is retained. The
  bytes counted are the pieces as delivered, including content-encoded bytes; this module never
  decodes a content coding, so a compressed body is bounded by its assembled size exactly like an
  identity body.

  The legacy whole-response route keeps its unbounded behaviour: `BodyAccumulator.unbounded`
  counts without a bound and is what a legacy send uses. Only `BodyAccumulator.bounded` enforces
  a limit, and it reports the wire's typed `WireError.bodyTooLarge`.
-/
import Http.Value
import Http.Wire.Types

namespace Http.Wire

open Http

/-- A response body assembled from the pieces a carrier delivered, under an optional finite bound.
`add` retains a piece only when the assembled size stays at or below the bound; `body` joins the
retained pieces once the carrier has delivered the whole body. -/
structure BodyAccumulator where
  private mk ::
  /-- The selected finite bound, or `none` on the legacy unbounded route. -/
  limit : Option Nat := none
  /-- The assembled octet count of the retained pieces. -/
  size : Nat := 0
  private chunks : Array ByteArray := #[]

/-- An accumulator under the finite `limit`: `add` refuses a piece that would exceed it. -/
def BodyAccumulator.bounded (limit : Nat) : BodyAccumulator :=
  { limit := some limit }

/-- An accumulating counter with no bound, used by the legacy whole-response route. -/
def BodyAccumulator.unbounded : BodyAccumulator := {}

/-- Retain `piece` in arrival order and return the updated accumulator. Under a finite bound, a
piece that would take the assembled size past it is refused with `bodyTooLarge limit` and is not
retained, so an over-limit body is never joined; without a bound, every piece is retained. -/
def BodyAccumulator.add (accumulator : BodyAccumulator) (piece : ByteArray) :
    Except WireError BodyAccumulator :=
  match accumulator.limit with
  | some limit =>
      if accumulator.size + piece.size > limit then
        .error (.bodyTooLarge limit)
      else
        .ok { accumulator with
                size := accumulator.size + piece.size
                chunks := accumulator.chunks.push piece }
  | none =>
      .ok { accumulator with
              size := accumulator.size + piece.size
              chunks := accumulator.chunks.push piece }

/-- Join the retained pieces in arrival order into the assembled body. Under a finite bound the
result is at most `limit` octets, because every retained piece was accepted by `add`. -/
def BodyAccumulator.body (accumulator : BodyAccumulator) : ByteArray :=
  accumulator.chunks.foldl (fun body chunk => body ++ chunk) .empty

end Http.Wire
