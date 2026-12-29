/-
The no-telemetry HTTP stack build. It imports only non-Otel HTTP modules and exercises the inert
`Http.Telemetry.Observer` seam, with no observer wiring and no external I/O.
-/
import Http.Session
import Http.Telemetry
import Http.Value

def main : IO Unit := do
  let observer : Http.Telemetry.Observer := .inert
  let url : Http.Url := { scheme := "http", host := "example.invalid", port := some 80 }
  let request : Http.Request := { method := .get, url := url }
  let hopHeaders ← observer.prepareHop { hop := 0 } request
  let attemptHeaders ← observer.prepareAttempt { hop := 0, attempt := 1 } request
  if !hopHeaders.isEmpty || !attemptHeaders.isEmpty then
    throw (IO.userError "inert observer injected headers")
  observer.onClientStart { method := .get, url := url, protocol := none }
  observer.onPayload { hop := 0, attempt := 1, direction := .request, bytes := 1 }
  observer.onAttempt
    { hop := 0, attempt := 1, outcome := .failure .other, bytes := { requestBytes := 1 } }
  observer.onRetry
    { hop := 0, attempt := 1, delayMs := 0, outcome := .failure .other }
  observer.onRedirect { hop := 0, status := { code := 302 }, kind := .notFollowed }
  observer.onClientComplete
    { method := .get, url := url, outcome := .failure .other, retries := 0,
      redirects := 0, bytes := { requestBytes := 1 } }
  observer.onServerComplete
    { method := none, routeTemplate := none, outcome := .failure .other,
      bytes := {} }
  IO.println "no-telemetry: inert HTTP telemetry seam exercised"
