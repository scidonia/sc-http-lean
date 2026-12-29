/-
Validated route-template mapping for the HTTP telemetry seam.

The seam's `Http.Telemetry.RouteTemplate` carries application-supplied template text without
validation; the observer API accepts only a proof-bearing route template. This module is the
adapter boundary between the two: a raw path, query, identifier or overlong text fails the
observer's validation and becomes `none`, so it is never forwarded as a route attribute.
-/
import Http.Telemetry
import Otel.Observer

namespace HttpOtel

/-- Parse and validate route-template text with the observer package's validator. Raw paths,
queries, identifiers, UUIDs, double slashes and overlong text yield `none`. -/
def parseRouteTemplate? (text : String) : Option Otel.Observer.RouteTemplate :=
  Otel.Observer.RouteTemplate.parse? text

/-- Validate an application-supplied seam route template. An absent template stays absent, and
invalid or raw text yields `none` instead of being forwarded. -/
def validateRoute? (route? : Option Http.Telemetry.RouteTemplate) :
    Option Otel.Observer.RouteTemplate :=
  match route? with
  | none => none
  | some route => parseRouteTemplate? route.text

end HttpOtel
