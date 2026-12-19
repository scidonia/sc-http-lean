/-
  Deterministic header merging and credential stripping.

  Defaults and request headers combine by name: a request field overrides every default field
  with the same ASCII-case-insensitive name, while unrelated defaults survive. The final order is
  ascending by the lowercased field name and stable among equal names, so the result does not
  depend on the order of distinct-name inputs.

  `headersForHop` applies `Http.Policy.Redirect.sameOrigin` to the merged set: a cross-origin hop
  strips the credential fields (`Authorization`, `Cookie`, `Proxy-Authorization`), including
  defaults, while non-credential defaults remain. A same-origin hop keeps the merged set. Host
  removal stays in the redirect decision, not here.
-/
import Http.Value
import Http.Policy.Redirect

namespace Http.Client.HeaderPolicy

/-- A field whose value is an origin credential: `Authorization`, `Cookie`, or
`Proxy-Authorization`, matched through `Header.nameEq`. Same set as
`Http.Policy.Redirect`'s private credential predicate. -/
def isCredentialField (h : Header) : Bool :=
  h.nameEq "Authorization" || h.nameEq "Cookie" || h.nameEq "Proxy-Authorization"

/-- Remove credential fields, preserving the relative order of the rest. -/
def stripCredentials (headers : Array Header) : Array Header :=
  headers.filter fun h => !isCredentialField h

/-- Compare two lowercased field names ascending by character code. Field names are ASCII
tokens, so character-code order is ASCII order. -/
private def nameLess : List Char → List Char → Bool
  | [], [] => false
  | [], _ :: _ => true
  | _ :: _, [] => false
  | a :: as, b :: bs => if a == b then nameLess as bs else a.toNat < b.toNat

/-- Insert one header into a list already sorted by lowercased name, keeping equal names in
their combined order. -/
private def insertSorted (entry : Header × List Char) : List (Header × List Char) →
    List (Header × List Char)
  | [] => [entry]
  | other :: rest =>
      if nameLess entry.2 other.2 then entry :: other :: rest
      else other :: insertSorted entry rest

/-- Merge defaults with request headers: request headers override defaults
case-insensitively and the final order is deterministic. -/
def merge (defaults request : Array Header) : Array Header :=
  let keptDefaults := defaults.filter fun d => !request.any fun r => r.nameEq d.name
  let combined := keptDefaults ++ request
  let entries := combined.toList.map fun h => (h, h.name.toLower.toList)
  ((entries.foldl (fun acc entry => insertSorted entry acc) []).map Prod.fst).toArray

/-- Merge defaults and request headers for a hop from `source` to `destination`: a
cross-origin hop strips credentials from the merged set (including defaults); a same-origin
hop keeps the merged set. Uses `Http.Policy.Redirect.sameOrigin`. -/
def headersForHop (defaults request : Array Header) (source destination : Url) : Array Header :=
  let merged := merge defaults request
  if Http.Policy.Redirect.sameOrigin source destination then merged
  else stripCredentials merged

end Http.Client.HeaderPolicy
