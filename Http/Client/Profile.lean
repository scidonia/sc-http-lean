/-
  A lightweight defaults/profile view.

  A profile layers default headers, optional basic or bearer authorization, and overrides; request
  headers override all of them. Auth headers are constructed through `Header.of?` and `Http.WebSocket.Base64`
  encodes basic credentials over the UTF-8 bytes of `username:password`.

  `Signer` is a pure hook bound to one canonical origin. It receives the destination request after
  default merge and redirect stripping, refuses an unparsable or foreign destination without
  calling `sign`, and merges the headers it returns over the request deterministically. A profile
  holds no connection or lifecycle state, and `prepareHop` is the single pure composition of
  defaults, merge, cross-origin stripping, and per-hop signing.
-/
import Http.Value
import Http.Client.Config
import Http.Client.HeaderPolicy
import Http.Policy.Redirect
import Http.WebSocket.Base64

namespace Http.Client

/-- Request authorization credentials. `bearer` carries the token; `basic` carries the username
and password that are base64-encoded over `username:password` when the header is built. -/
inductive Auth where
  | bearer (token : String)
  | basic (username : String) (password : String)
deriving Repr, BEq, DecidableEq

namespace Auth

/-- The `Authorization` header for this auth: `Bearer <token>` for `.bearer`;
`Basic <base64(username:password)>` using `Http.WebSocket.Base64.encode` for `.basic`.
Returns `Header.of?`'s typed refusal for an invalid token/username/password. -/
def header? (auth : Auth) : Except HeaderError Header :=
  match auth with
  | .bearer token => Header.of? "Authorization" ("Bearer " ++ token)
  | .basic username password =>
      let encoded := Http.WebSocket.Base64.encode (username ++ ":" ++ password).toUTF8
      Header.of? "Authorization" ("Basic " ++ encoded)

end Auth

/-- Why a signer did not produce a signed request. -/
inductive SignerError where
  /-- The request URL has no accepted canonical origin. -/
  | unresolvedDestination (url : Url)
  /-- The request's canonical origin differs from the signer's bound origin. -/
  | wrongOrigin (expected actual : Origin)
  /-- The signer refused with a detail string. -/
  | refused (detail : String)
deriving Repr, BEq

/-- A pure signer hook bound to one canonical origin. `sign` receives the destination request
after default merge and redirect stripping and returns the headers to merge into it. No
`Repr`/`BEq` instance: `sign` is a function. -/
structure Signer where
  origin : Origin
  sign : Request → Except String (Array Header)

namespace Signer

/-- Apply a signer to a request. Resolve the request's canonical origin first: refuse
`.unresolvedDestination` when none; refuse `.wrongOrigin` when it differs from the signer's
bound origin without calling `sign`; otherwise call `sign`, map refusal to `.refused`, and
merge returned headers over `request.headers` through `HeaderPolicy.merge` (signer headers
override same-name request headers deterministically). -/
def apply (signer : Signer) (request : Request) : Except SignerError Request :=
  match Origin.ofUrl? request.url with
  | none => .error (.unresolvedDestination request.url)
  | some actual =>
      if actual != signer.origin then
        .error (.wrongOrigin signer.origin actual)
      else
        match signer.sign request with
        | .error detail => .error (.refused detail)
        | .ok headers =>
            .ok { request with headers := HeaderPolicy.merge request.headers headers }

end Signer

/-- A lightweight defaults/profile view: no connection ownership, no lifecycle. Layers are
`defaultHeaders`, then optional `auth`, then `overrides`; request headers override all of them. -/
structure Profile where
  defaultHeaders : Array Header := #[]
  auth : Option Auth := none
  signer : Option Signer := none
  overrides : Array Header := #[]

/-- Why a profile could not resolve or prepare a request. -/
inductive ProfileError where
  | header (error : HeaderError)
  | signer (error : SignerError)
deriving Repr, BEq

namespace Profile

/-- Resolve effective default headers: `merge (merge defaultHeaders authHeader?)
overrides`, where `authHeader?` is `AUTH.header?` when `auth` is present and no layer is added
when absent. Returns `HeaderError` from auth header construction. -/
def resolvedDefaults? (profile : Profile) : Except HeaderError (Array Header) :=
  match profile.auth with
  | none => .ok (HeaderPolicy.merge profile.defaultHeaders profile.overrides)
  | some auth =>
      match auth.header? with
      | .error error => .error error
      | .ok authHeader =>
          .ok (HeaderPolicy.merge (HeaderPolicy.merge profile.defaultHeaders #[authHeader])
            profile.overrides)

/-- Prepare one attempt or hop. Resolve defaults; merge defaults with `request.headers` when
`source? = none`, or call `HeaderPolicy.headersForHop` when `source? = some source` so a
cross-origin hop strips credentials from the merged set before signing; then, when
`profile.signer = some signer`, apply `Signer.apply` to the resulting request. The signer
therefore runs per attempt/hop after redirect resolution and stripping. Header errors map to
`.header`, signer errors map to `.signer`. -/
def prepareHop (profile : Profile) (request : Request) (source? : Option Url := none)
    : Except ProfileError Request :=
  match profile.resolvedDefaults? with
  | .error error => .error (.header error)
  | .ok defaults =>
      let headers := match source? with
        | none => HeaderPolicy.merge defaults request.headers
        | some source =>
            HeaderPolicy.headersForHop defaults request.headers source request.url
      let request := { request with headers := headers }
      match profile.signer with
      | none => .ok request
      | some signer =>
          match Signer.apply signer request with
          | .error error => .error (.signer error)
          | .ok signed => .ok signed

end Profile

end Http.Client
