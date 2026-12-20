/-
  The orthogonal route-matrix public API contract.

  Actor: a downstream Lean consumer of the `http-server-leanin` package that imports the
  `HttpServerLeanin` module environment and resolves the package's public route functions,
  handler/control types and legacy aliases.

  Boundary: the exported Lean module environment and the public constants' types and binder
  telescopes (`HttpServerLeanin`, `HttpServerLeanin.Dispatch`, `HttpServerLeanin.StdHandler`,
  `HttpServerLeanin.Compat`). No internals, network, clock or file write is involved.

  Given: the compiled `HttpServerLeanin` library modules loaded through `Lean.importModules`,
  with no contract-side static reference to the canonical names, so the contract builds against
  an environment that still carries only the legacy route and type names.

  When: the consumer inspects the library environment for every canonical route name in the
  route matrix and every canonical handler/control type, compares each canonical route
  telescope and type alias against its legacy counterpart, and checks every legacy name is
  present.

  Then:
    1. Every canonical route name exists in its namespace, and when its legacy alias exists the
       canonical route's public telescope (implicit/explicit binders, binder names, defaults and
       return type) is definitionally the legacy route's telescope.
    2. Every canonical handler/control type exists; every renamed type's underlying type is
       definitionally the legacy alias's underlying type, and `ReadControls` carries the
       `clock?`, `stop?` and `readDeadline?` fields; every unchanged type keeps its name.
    3. Every legacy route and handler/control name remains present, and the legacy alias
       elaborates to the same type as its canonical counterpart; static `#check` pins hold the
       legacy telescopes and the legacy handler/control types at build time.

  Why: the route matrix names and their compatibility aliases are the package's public API
  surface; a consumer must be able to address every serving shape by its canonical name while
  existing callers keep compiling through the aliases.

  Run from `packages/http-server-leanin/check/contracts`:
    lake build http-server-leanin-route-matrix-api-contract &&
      timeout --kill-after=1s 40s lake exe http-server-leanin-route-matrix-api-contract
-/
import Lean
import HttpServerLeanin

/-! ## Compile-time legacy pins

  These pins hold the legacy names' public signatures and handler/control type shapes at build
  time. They reference only names that exist at the base revision, so the contract module builds
  while the canonical names are still absent. -/

example (Context : Type) :
    HttpServerLeanin.SharedHandler Context =
      (Context → Http.Server.Request → LeanIn.Task.EAsync IO.Error Http.Server.Response) := rfl

example (Context : Type) :
    HttpServerLeanin.PinnedHandler Context =
      (Context → HttpServerLeanin.PinnedRequest →
        LeanIn.Runtime.Pinned Http.Server.Response) := rfl

example (Context Channel : Type) :
    HttpServerLeanin.PinnedUpgradeHandler Context Channel =
      (Context → HttpServerLeanin.PinnedRequest →
        LeanIn.Runtime.Pinned (HttpServerLeanin.PinnedHandlerResult Channel)) := rfl

example (Context : Type) :
    HttpServerLeanin.H2Handler Context =
      (Context → HttpServerLeanin.H2Request →
        LeanIn.Task.EAsync IO.Error Http.Server.Response) := rfl

example (controls : HttpServerLeanin.PinnedReadControls) :
    Option LeanIn.Runtime.Clock := controls.clock?

example (controls : HttpServerLeanin.PinnedReadControls) :
    Option (LeanIn.Task.Task Unit) := controls.stop?

example (controls : HttpServerLeanin.PinnedReadControls) :
    Option Std.Time.Millisecond.Offset := controls.readDeadline?

example : ({} : HttpServerLeanin.PinnedReadControls).clock? = none := rfl
example : ({} : HttpServerLeanin.PinnedReadControls).stop? = none := rfl
example : ({} : HttpServerLeanin.PinnedReadControls).readDeadline? = none := rfl

#check (@HttpServerLeanin.serveUpgrade :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    (Context → HttpServerLeanin.PinnedRequest →
      LeanIn.Runtime.Pinned
        (HttpServerLeanin.PinnedHandlerResult (HttpServerLeanin.UpgradeChannel cap))) →
    (HttpServerLeanin.HandoverRefusal → IO Unit) →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.PinnedReadControls {} →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serve :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    (Context → HttpServerLeanin.PinnedRequest →
      LeanIn.Runtime.Pinned Http.Server.Response) →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.PinnedReadControls {} →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveShared :
  {cap : Nat} → HttpServerLeanin.ServerContext cap → Std.Net.SocketAddress →
    optParam (Option Nat) none →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    (HttpServerLeanin.ServerContext cap → Http.Server.Request →
      LeanIn.Task.EAsync IO.Error Http.Server.Response) →
    optParam HttpServerLeanin.RequestLimits {} →
    (IO.Error → IO Unit) →
    IO (Except IO.Error Unit))

#check (@HttpServerLeanin.StdHandler.serve :
  {cap : Nat} → HttpServerLeanin.ServerContext cap → LeanIn.Runtime.Listener →
    HttpServerLeanin.StdHandler.Handler →
    optParam HttpServerLeanin.StdHandler.Config {} → LeanIn.Task.EAsync IO.Error Unit)

#check (@HttpServerLeanin.Compat.serve :
  {cap : Nat} → {σ : Type} → [Std.Http.Server.Handler σ] →
    HttpServerLeanin.ServerContext cap → LeanIn.Runtime.Listener → σ →
    optParam HttpServerLeanin.Compat.Config {} → LeanIn.Task.EAsync IO.Error Unit)

#check (@HttpServerLeanin.serveDispatched :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    HttpServerLeanin.Dispatch.DispatchSelection Context →
    optParam HttpServerLeanin.Dispatch.DispatchOptions {} →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.PinnedReadControls {} →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.servePinned :
  {cap : Nat} → LeanIn.Runtime.Executor cap → Nat → Std.Net.SocketAddress →
    Option Nat → Bool →
    (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit) →
    (LeanIn.Runtime.BlockingPool → LeanIn.Runtime.PinnedConn →
      LeanIn.Runtime.Pinned Unit) →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveSharedGroup :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress → HttpServerLeanin.SharedHandler Context →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    (IO.Error → IO Unit) →
    optParam (Option (Option Nat → IO Unit)) none →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveSingleQueuedBuffered :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Io.CarrierLoop →
    LeanIn.Runtime.Executor cap → Context → Nat → Std.Net.SocketAddress →
    HttpServerLeanin.SharedHandler Context →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    (IO.Error → IO Unit) →
    optParam (Option (Option Nat → IO Unit)) none →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveSinglePinnedStreaming :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Io.CarrierLoop →
    LeanIn.Runtime.Executor cap → Context → Std.Net.SocketAddress →
    HttpServerLeanin.PinnedHandler Context →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    (IO.Error → IO Unit) →
    optParam (Option (Option Nat → IO Unit)) none →
    optParam HttpServerLeanin.PinnedReadControls {} →
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit))

#check (@HttpServerLeanin.servePinnedBufferedGroup :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress → HttpServerLeanin.SharedHandler Context →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    (IO.Error → IO Unit) →
    optParam (Option (Option Nat → IO Unit)) none →
    optParam HttpServerLeanin.PinnedReadControls {} →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveDispatchedWithReport :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress →
    HttpServerLeanin.Dispatch.DispatchSelection Context →
    optParam HttpServerLeanin.Dispatch.DispatchOptions {} →
    optParam HttpServerLeanin.RequestLimits {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam HttpServerLeanin.PinnedReadControls {} →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit ×
      HttpServerLeanin.Dispatch.DispatchReport))

#check (@HttpServerLeanin.serveH2 :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress → HttpServerLeanin.H2Handler Context →
    (HttpServerLeanin.H2Failure → IO Unit) →
    optParam HttpServerLeanin.H2Options {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam (Option (Option Nat → IO Unit)) none →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveH2Inline :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Executor cap → Context → Nat →
    Std.Net.SocketAddress → HttpServerLeanin.H2Handler Context →
    (HttpServerLeanin.H2Failure → IO Unit) →
    optParam HttpServerLeanin.H2InlineOptions {} →
    optParam (Option Nat) none → optParam Bool false →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    optParam (Option (Option Nat → IO Unit)) none →
    IO (LeanIn.Runtime.Carriers cap × Except IO.Error Unit))

#check (@HttpServerLeanin.serveH2Shared :
  {cap : Nat} → {Context : Type} → LeanIn.Runtime.Io.CarrierLoop →
    LeanIn.Runtime.Executor cap → Context → Std.Net.SocketAddress →
    HttpServerLeanin.H2Handler Context → (HttpServerLeanin.H2Failure → IO Unit) →
    optParam HttpServerLeanin.H2InlineOptions {} →
    optParam (Option Nat) none →
    optParam (Std.Net.SocketAddress → LeanIn.Runtime.ListenerRoute → IO Unit)
      (fun _ _ => pure ()) →
    IO (Except LeanIn.Runtime.PinnedServeFailure Unit))

namespace RouteMatrixApiContract

open Lean Meta

structure ReportState where
  passed : Nat := 0
  failed : Nat := 0

private def report (state : IO.Ref ReportState) (label : String) (ok : Bool)
    (detail : String := "") : IO Bool := do
  if ok then
    IO.println s!"PASS {label}"
  else if detail.isEmpty then
    IO.println s!"FAIL {label}"
  else
    IO.println s!"FAIL {label}: {detail}"
  state.modify fun current =>
    if ok then { current with passed := current.passed + 1 }
    else { current with failed := current.failed + 1 }
  pure ok

private def nameOf (full : String) : Name := full.toName

private def routePairs : List (String × String) := [
  ("HttpServerLeanin.serveH1CarrierGroupPinnedStreaming", "HttpServerLeanin.serve"),
  ("HttpServerLeanin.serveH1CarrierGroupPinnedStreamingUpgrade", "HttpServerLeanin.serveUpgrade"),
  ("HttpServerLeanin.serveH1CarrierGroupPinnedBuffered",
    "HttpServerLeanin.servePinnedBufferedGroup"),
  ("HttpServerLeanin.serveH1CarrierGroupQueuedBuffered", "HttpServerLeanin.serveSharedGroup"),
  ("HttpServerLeanin.serveH1CarrierGroupPinnedDispatch", "HttpServerLeanin.serveDispatched"),
  ("HttpServerLeanin.serveH1CarrierGroupPinnedDispatchWithReport",
    "HttpServerLeanin.serveDispatchedWithReport"),
  ("HttpServerLeanin.serveH1SinglePinnedBuffered", "HttpServerLeanin.serveShared"),
  ("HttpServerLeanin.serveH1SinglePinnedStreaming",
    "HttpServerLeanin.serveSinglePinnedStreaming"),
  ("HttpServerLeanin.serveH1SingleQueuedBuffered", "HttpServerLeanin.serveSingleQueuedBuffered"),
  ("HttpServerLeanin.serveH2CarrierGroupPinnedStreaming", "HttpServerLeanin.serveH2"),
  ("HttpServerLeanin.serveH2CarrierGroupPinnedStreamingInline", "HttpServerLeanin.serveH2Inline"),
  ("HttpServerLeanin.serveH2SinglePinnedStreaming", "HttpServerLeanin.serveH2Shared"),
  ("HttpServerLeanin.StdHandler.serveH1SinglePinnedStreaming",
    "HttpServerLeanin.StdHandler.serve"),
  ("HttpServerLeanin.Compat.serveH1SinglePinnedBuffered", "HttpServerLeanin.Compat.serve"),
  ("HttpServerLeanin.serveGroupCarriersPinned", "HttpServerLeanin.servePinned")
]

/-- Canonical handler/control type name, legacy name, and the number of `Type` arguments the
type alias takes before its underlying type is reached. -/
private def typePairs : List (String × String × Nat) := [
  ("HttpServerLeanin.BufferedHandler", "HttpServerLeanin.SharedHandler", 1),
  ("HttpServerLeanin.PinnedStreamingHandler", "HttpServerLeanin.PinnedHandler", 1),
  ("HttpServerLeanin.PinnedStreamingUpgradeHandler",
    "HttpServerLeanin.PinnedUpgradeHandler", 2),
  ("HttpServerLeanin.H2StreamingHandler", "HttpServerLeanin.H2Handler", 1),
  ("HttpServerLeanin.ReadControls", "HttpServerLeanin.PinnedReadControls", 0)
]

/-- Public names the route matrix leaves unchanged; each keeps its name and constant. -/
private def unchangedNames : List String := [
  "HttpServerLeanin.RequestLimits",
  "HttpServerLeanin.Dispatch.DispatchSelection",
  "HttpServerLeanin.Dispatch.DispatchOptions",
  "HttpServerLeanin.Dispatch.DispatchRequest",
  "HttpServerLeanin.Dispatch.DispatchBody",
  "HttpServerLeanin.Dispatch.DispatchHandler",
  "HttpServerLeanin.Dispatch.MailboxHandler",
  "HttpServerLeanin.Dispatch.RequestMailbox",
  "HttpServerLeanin.Dispatch.RequestMailbox.new",
  "HttpServerLeanin.Dispatch.DispatchReport",
  "HttpServerLeanin.Dispatch.Mailbox",
  "HttpServerLeanin.Dispatch.Mailbox.new",
  "HttpServerLeanin.Dispatch.MailboxJob",
  "HttpServerLeanin.Dispatch.OfferOutcome",
  "HttpServerLeanin.Dispatch.HandlerOutcome",
  "HttpServerLeanin.Dispatch.CloseOutcome",
  "HttpServerLeanin.Dispatch.BufferedRequest",
  "HttpServerLeanin.Dispatch.TeardownStep",
  "HttpServerLeanin.Dispatch.StepStatus",
  "HttpServerLeanin.Dispatch.StepRecord",
  "HttpServerLeanin.Dispatch.HandlerCounts",
  "HttpServerLeanin.Dispatch.MailboxCloseReport",
  "HttpServerLeanin.Dispatch.MailboxCounts",
  "HttpServerLeanin.H2Dispatch",
  "HttpServerLeanin.H2Options",
  "HttpServerLeanin.H2InlineOptions",
  "HttpServerLeanin.H2Failure",
  "HttpServerLeanin.H2Request",
  "HttpServerLeanin.H2BodyReader",
  "HttpServerLeanin.H2BodyRead",
  "HttpServerLeanin.H2WorkItem",
  "HttpServerLeanin.h2InlineResponseBufferLimit",
  "HttpServerLeanin.PinnedRequest",
  "HttpServerLeanin.PinnedBodyReader",
  "HttpServerLeanin.PinnedHandover",
  "HttpServerLeanin.PinnedHandlerResult",
  "HttpServerLeanin.UpgradeChannel",
  "HttpServerLeanin.HandoverRefusal",
  "HttpServerLeanin.handoverRefusal?",
  "HttpServerLeanin.UpgradeChannel.recv",
  "HttpServerLeanin.UpgradeChannel.recvWith?",
  "HttpServerLeanin.UpgradeChannel.send",
  "HttpServerLeanin.StdHandler.Handler",
  "HttpServerLeanin.StdHandler.ResponseBody",
  "HttpServerLeanin.StdHandler.Config",
  "HttpServerLeanin.StdHandler.headToStock",
  "HttpServerLeanin.Compat.Config",
  "HttpServerLeanin.Compat.runStockHandlerVm",
  "HttpServerLeanin.Compat.ofStockVm",
  "HttpServerLeanin.ServerContext",
  "HttpServerLeanin.ClientPool",
  "HttpServerLeanin.ServerContext.create"
]

private def readControlFieldNames : List String := ["clock?", "stop?", "readDeadline?"]

private def coreContext : Core.Context :=
  { fileName := "<route-matrix-api-contract>"
    fileMap := default
    options := {} }

private def runMetaM {α : Type} (env : Environment) (action : MetaM α) : IO α := do
  let (result, _, _) ← MetaM.toIO action coreContext { env := env }
  pure result

private def placeholderLevels (count : Nat) : List Level :=
  (List.range count).map fun index => Level.param ("u" ++ toString index).toName

private def instantiateType (info : ConstantInfo) (levels : List Level) : Expr :=
  info.type.instantiateLevelParams info.levelParams levels

/-- Split a binder type that carries a default (`optParam α default`) into its inner type and
the default value. -/
private def optParamSplit (type : Expr) : Expr × Option Expr :=
  match type.getAppFn.constName? with
  | some `optParam =>
      match type.getAppArgs with
      | #[inner, default] => (inner, some default)
      | _ => (type, none)
  | _ => (type, none)

private partial def compareTelescopes (typeA typeB : Expr) :
    MetaM (Except String Unit) := do
  match typeA, typeB with
  | .forallE nameA domA bodyA infoA, .forallE nameB domB bodyB infoB =>
      if nameA != nameB then
        return .error s!"binder name mismatch: {nameA} vs {nameB}"
      if infoA != infoB then
        return .error s!"binder info mismatch at {nameA}"
      let (domA', defA?) := optParamSplit domA
      let (domB', defB?) := optParamSplit domB
      match defA?, defB? with
      | none, none => pure ()
      | some defaultA, some defaultB =>
          if !(← withTransparency .all (isDefEq defaultA defaultB)) then
            return .error s!"default value mismatch at binder {nameA}"
      | _, _ =>
          return .error s!"default presence mismatch at binder {nameA}"
      if !(← withTransparency .all (isDefEq domA' domB')) then
        return .error s!"binder type mismatch at {nameA}"
      withLocalDeclD nameA domA' fun fvar => do
        compareTelescopes (bodyA.instantiate1 fvar) (bodyB.instantiate1 fvar)
  | .forallE .., _ =>
      return .error "telescope length mismatch: left type has an extra binder"
  | _, .forallE .. =>
      return .error "telescope length mismatch: right type has an extra binder"
  | _, _ =>
      if ← withTransparency .all (isDefEq typeA typeB) then
        return .ok ()
      else
        return .error "result type mismatch"

/-- Compare the applied underlying types of a type alias pair, after checking their own
telescopes. For a zero-argument type the constants themselves are compared. -/
private partial def compareAppliedAlias (typeA typeB : Expr) (remaining : Nat)
    (appA appB : Expr) : MetaM (Except String Unit) := do
  match remaining with
  | 0 =>
      if ← withTransparency .all (isDefEq appA appB) then
        return .ok ()
      else
        return .error "underlying type mismatch"
  | n + 1 =>
      match typeA, typeB with
      | .forallE nameA domA bodyA infoA, .forallE nameB domB bodyB infoB =>
          if nameA != nameB then
            return .error s!"type argument binder name mismatch: {nameA} vs {nameB}"
          if infoA != infoB then
            return .error s!"type argument binder info mismatch at {nameA}"
          let (domA', _) := optParamSplit domA
          let (domB', _) := optParamSplit domB
          if !(← withTransparency .all (isDefEq domA' domB')) then
            return .error s!"type argument mismatch at {nameA}"
          withLocalDeclD nameA domA' fun fvar => do
            compareAppliedAlias (bodyA.instantiate1 fvar) (bodyB.instantiate1 fvar) n
              (appA.app fvar) (appB.app fvar)
      | _, _ =>
          return .error "type alias has fewer type arguments than expected"

private def compareConstantTypes (env : Environment) (first second : Name) :
    IO (Except String Unit) := do
  match env.find? first, env.find? second with
  | some infoFirst, some infoSecond =>
      if infoFirst.levelParams.length != infoSecond.levelParams.length then
        pure (.error s!"universe parameter count mismatch: {first} vs {second}")
      else
        let levels := placeholderLevels infoFirst.levelParams.length
        let typeFirst := instantiateType infoFirst levels
        let typeSecond := instantiateType infoSecond levels
        runMetaM env (compareTelescopes typeFirst typeSecond)
  | none, _ => pure (.error s!"constant {first} missing")
  | _, none => pure (.error s!"constant {second} missing")

private def compareTypeAliases (env : Environment) (canonical old : Name) (arity : Nat) :
    IO (Except String Unit) := do
  match env.find? canonical, env.find? old with
  | some infoCanonical, some infoOld =>
      if infoCanonical.levelParams.length != infoOld.levelParams.length then
        pure (.error s!"universe parameter count mismatch: {canonical} vs {old}")
      else
        let levels := placeholderLevels infoCanonical.levelParams.length
        let typeCanonical := instantiateType infoCanonical levels
        let typeOld := instantiateType infoOld levels
        runMetaM env do
          match ← compareTelescopes typeCanonical typeOld with
          | .error detail => return .error detail
          | .ok () =>
              compareAppliedAlias typeCanonical typeOld arity
                (mkConst canonical levels) (mkConst old levels)
  | none, _ => pure (.error s!"constant {canonical} missing")
  | _, none => pure (.error s!"constant {old} missing")

private def checkReadControlFields (env : Environment) : Except String Unit :=
  let missing := readControlFieldNames.filter fun field =>
    (env.find? (s!"HttpServerLeanin.ReadControls.{field}").toName).isNone
  if missing.isEmpty then
    if (env.find? (nameOf "HttpServerLeanin.ReadControls.mk")).isSome then
      .ok ()
    else
      .error "structure constructor missing: HttpServerLeanin.ReadControls.mk"
  else
    .error s!"missing field projections: {String.intercalate ", " missing}"

unsafe def run : IO UInt32 := do
  initSearchPath (← findSysroot)
  let envResult : Except String Environment ←
    try
      let env ← importModules #[({ module := `HttpServerLeanin } : Import)] {} (loadExts := false)
      pure (Except.ok env : Except String Environment)
    catch error =>
      pure (Except.error (toString error) : Except String Environment)
  match envResult with
  | .error detail =>
      IO.eprintln s!"FAIL environment setup: could not load HttpServerLeanin: {detail}"
      IO.println "http-server-leanin route-matrix API contract: 0 passed, 1 failed"
      pure 1
  | .ok env =>
      let state ← IO.mkRef ({} : ReportState)
      -- API3: legacy names remain present. These rows are the detector-validity control: the
      -- environment lookup sees existing library constants.
      for ((_canonical, old), index) in routePairs.zipIdx do
        let oldName := nameOf old
        let _ ← report state
          s!"API3.R{index + 1} legacy route name exists: {old}"
          (env.find? oldName).isSome
          s!"legacy route name missing: {old}"
      for ((_canonical, old, _arity), index) in typePairs.zipIdx do
        let oldName := nameOf old
        let _ ← report state
          s!"API3.T{index + 1} legacy handler/control name exists: {old}"
          (env.find? oldName).isSome
          s!"legacy handler/control name missing: {old}"
      -- API1: canonical route names exist and match the legacy route telescope when both exist.
      for ((canonical, old), index) in routePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        let canonicalExists := (env.find? canonicalName).isSome
        let _ ← report state
          s!"API1.{index + 1} canonical route name exists: {canonical}"
          canonicalExists
          s!"canonical name missing: {canonical}"
        if canonicalExists then
          if (env.find? oldName).isSome then
            let signatureResult ← compareConstantTypes env canonicalName oldName
            match signatureResult with
            | .ok () =>
                let _ ← report state
                  s!"API1.{index + 1} canonical route telescope matches legacy alias: {canonical}"
                  true
                pure ()
            | .error detail =>
                let _ ← report state
                  s!"API1.{index + 1} canonical route telescope matches legacy alias: {canonical}"
                  false
                  s!"{detail} (comparing {canonical} with {old})"
                pure ()
          else
            let _ ← report state
              s!"API1.{index + 1} canonical route telescope matches legacy alias: {canonical}"
              false
              s!"legacy alias missing: {old}"
            pure ()
      -- API2: canonical handler/control type names, underlying type relations, fields and
      -- unchanged names.
      for ((canonical, old, arity), index) in typePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        let canonicalExists := (env.find? canonicalName).isSome
        let _ ← report state
          s!"API2.{index + 1} canonical handler/control name exists: {canonical}"
          canonicalExists
          s!"canonical name missing: {canonical}"
        if canonicalExists then
          if (env.find? oldName).isSome then
            let aliasResult ← compareTypeAliases env canonicalName oldName arity
            match aliasResult with
            | .ok () =>
                let _ ← report state
                  s!"API2.{index + 1} canonical underlying type matches legacy alias: {canonical}"
                  true
                pure ()
            | .error detail =>
                let _ ← report state
                  s!"API2.{index + 1} canonical underlying type matches legacy alias: {canonical}"
                  false
                  s!"{detail} (comparing {canonical} with {old})"
                pure ()
          else
            let _ ← report state
              s!"API2.{index + 1} canonical underlying type matches legacy alias: {canonical}"
              false
              s!"legacy alias missing: {old}"
            pure ()
          if canonical == "HttpServerLeanin.ReadControls" then
            match checkReadControlFields env with
            | .ok () =>
                let _ ← report state
                  "API2.F1 ReadControls structure fields exist: clock?, stop?, readDeadline?"
                  true
                pure ()
            | .error detail =>
                let _ ← report state
                  "API2.F1 ReadControls structure fields exist: clock?, stop?, readDeadline?"
                  false
                  detail
                pure ()
      for (name, index) in unchangedNames.zipIdx do
        let constantName := nameOf name
        let _ ← report state
          s!"API2.U{index + 1} unchanged public name exists: {name}"
          (env.find? constantName).isSome
          s!"public name missing: {name}"
      -- API3: when the canonical name exists, the legacy alias elaborates to the same
      -- underlying type/signature.
      for ((canonical, old), index) in routePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        if (env.find? canonicalName).isSome && (env.find? oldName).isSome then
          let aliasResult ← compareConstantTypes env oldName canonicalName
          match aliasResult with
          | .ok () =>
              let _ ← report state
                s!"API3.R{index + 1} legacy route alias matches canonical signature: {old}"
                true
              pure ()
          | .error detail =>
              let _ ← report state
                s!"API3.R{index + 1} legacy route alias matches canonical signature: {old}"
                false
                s!"{detail} (comparing {old} with {canonical})"
              pure ()
      for ((canonical, old, arity), index) in typePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        if (env.find? canonicalName).isSome && (env.find? oldName).isSome then
          let aliasResult ← compareTypeAliases env canonicalName oldName arity
          match aliasResult with
          | .ok () =>
              let _ ← report state
                s!"API3.T{index + 1} legacy handler/control alias matches canonical type: {old}"
                true
              pure ()
          | .error detail =>
              let _ ← report state
                s!"API3.T{index + 1} legacy handler/control alias matches canonical type: {old}"
                false
                s!"{detail} (comparing {old} with {canonical})"
              pure ()
      let summary ← state.get
      IO.println s!"http-server-leanin route-matrix API contract: {summary.passed} passed, {summary.failed} failed"
      pure (if summary.failed == 0 then 0 else 1)

end RouteMatrixApiContract

unsafe def main : IO UInt32 :=
  RouteMatrixApiContract.run
