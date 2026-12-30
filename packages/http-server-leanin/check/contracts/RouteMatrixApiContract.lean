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
    4. Every legacy alias is deprecated, every canonical name is not deprecated, and each alias
       pair is definitionally equal as a full applied constant expression (and, for type
       aliases, as full unapplied constant expressions), with same-run detector controls.
    5. Every public structure/inductive, handler/control type and named public constant matches
       its literal shape descriptor: kind, universe level count, binders, constructors, fields,
       projections, defaults, value and extension metadata; mutated descriptors are rejected.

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

/-- Whether the expression is `Option HttpServerLeanin.ServerTelemetry`. -/
private def isOptionServerTelemetry (e : Expr) : Bool :=
  match e.consumeMData with
  | .app fn arg =>
      (match fn.consumeMData with
        | .const n _ => n == ``Option
        | _ => false) &&
      (match arg.consumeMData with
        | .const n _ => n == `HttpServerLeanin.ServerTelemetry
        | _ => false)
  | _ => false

/-- If a binder is the trailing optional `telemetry? : Option ServerTelemetry := none`
parameter, return its default value. -/
private def telemetryBinderDefault? (name : Name) (dom : Expr) : Option Expr :=
  if name.toString == "telemetry?" &&
      (dom.getAppFn.constName?.map Name.toString) == some "optParam" then
    match dom.getAppArgs with
    | #[inner, dflt] => if isOptionServerTelemetry inner then some dflt else none
    | _ => none
  else none

/-- The default argument of a route telescope's trailing optional telemetry parameter, if the
telescope has one. -/
private partial def trailingTelemetryDefault? (type : Expr) : Option Expr :=
  match type.consumeMData with
  | .forallE name dom body _bi =>
      match body.consumeMData with
      | .forallE .. => trailingTelemetryDefault? body
      | _ => telemetryBinderDefault? name dom
  | _ => none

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
  | .forallE nameA domA bodyA infoA, other =>
      match telemetryBinderDefault? nameA domA with
      | some _ =>
          if infoA != .default then
            return .error s!"binder info mismatch at {nameA}"
          else
            let (innerA, _) := optParamSplit domA
            withLocalDeclD nameA innerA fun fvar =>
              compareTelescopes (bodyA.instantiate1 fvar) other
      | none => return .error "telescope length mismatch: left type has an extra binder"
  | other, .forallE nameB domB bodyB infoB =>
      match telemetryBinderDefault? nameB domB with
      | some _ =>
          if infoB != .default then
            return .error s!"binder info mismatch at {nameB}"
          else
            let (innerB, _) := optParamSplit domB
            withLocalDeclD nameB innerB fun fvar =>
              compareTelescopes other (bodyB.instantiate1 fvar)
      | none => return .error "telescope length mismatch: right type has an extra binder"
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

/-! ## Full alias definitional equivalence -/

private partial def compareAliasTelescopes (canonical old : Name) (levels : List Level)
    (typeA typeB : Expr) (fvarsRev : List Expr) (typeAlias : Bool)
    (canonicalExtra : List Expr := []) :
    MetaM (Except String Unit) := do
  let typeA := typeA.consumeMData
  let typeB := typeB.consumeMData
  match typeA, typeB with
  | .forallE nameA domA bodyA infoA, .forallE nameB domB bodyB infoB =>
      if nameA != nameB then
        return .error s!"alias binder name mismatch: {nameA} vs {nameB}"
      if infoA != infoB then
        return .error s!"alias binder info mismatch at {nameA}: {repr infoA} vs {repr infoB}"
      let (innerA, defA?) := optParamSplit domA
      let (innerB, defB?) := optParamSplit domB
      match defA?, defB? with
      | none, none => pure ()
      | some defaultA, some defaultB =>
          if !(← withTransparency .all (isDefEq defaultA defaultB)) then
            return .error s!"alias binder default mismatch at {nameA}"
      | _, _ =>
          return .error s!"alias binder default presence mismatch at {nameA}"
      if !(← withTransparency .all (isDefEq domA domB)) then
        return .error s!"alias binder domain mismatch at {nameA}"
      if !(← withTransparency .all (isDefEq innerA innerB)) then
        return .error s!"alias binder type mismatch at {nameA}"
      withLocalDecl nameA infoA domA fun fvar =>
        compareAliasTelescopes canonical old levels
          (bodyA.instantiate1 fvar) (bodyB.instantiate1 fvar) (fvar :: fvarsRev) typeAlias
          canonicalExtra
  | .forallE nameA domA bodyA infoA, other =>
      match telemetryBinderDefault? nameA domA with
      | some _ =>
          if infoA != .default then
            return .error s!"alias binder info mismatch at {nameA}: {repr infoA}"
          else
            withLocalDecl nameA infoA domA fun fvar =>
              compareAliasTelescopes canonical old levels
                (bodyA.instantiate1 fvar) other fvarsRev typeAlias canonicalExtra
      | none => return .error "alias telescope length mismatch: left type has an extra binder"
  | other, .forallE nameB domB bodyB infoB =>
      match telemetryBinderDefault? nameB domB with
      | some _ =>
          if infoB != .default then
            return .error s!"alias binder info mismatch at {nameB}: {repr infoB}"
          else
            withLocalDecl nameB infoB domB fun fvar =>
              compareAliasTelescopes canonical old levels
                other (bodyB.instantiate1 fvar) fvarsRev typeAlias canonicalExtra
      | none => return .error "alias telescope length mismatch: right type has an extra binder"
  | _, _ =>
      if !(← withTransparency .all (isDefEq typeA typeB)) then
        return .error "alias result type mismatch"
      let fvars := fvarsRev.reverse.toArray
      let appliedCanonical := mkAppN (mkConst canonical levels) (fvars ++ canonicalExtra.toArray)
      let appliedOld := mkAppN (mkConst old levels) fvars
      if !(← withTransparency .all (isDefEq appliedCanonical appliedOld)) then
        return .error s!"alias applied expression mismatch: {canonical} vs {old}"
      if typeAlias then
        if !(← withTransparency .all
            (isDefEq (mkConst canonical levels) (mkConst old levels))) then
          return .error s!"alias constant expression mismatch: {canonical} vs {old}"
      return .ok ()

private def compareAliasDefinitional (env : Environment) (canonical old : Name)
    (typeAlias : Bool) : IO (Except String Unit) := do
  match env.find? canonical, env.find? old with
  | some infoCanonical, some infoOld =>
      if infoCanonical.levelParams.length != infoOld.levelParams.length then
        pure (.error s!"alias universe parameter count mismatch: {canonical} vs {old}")
      else
        let levels := placeholderLevels infoCanonical.levelParams.length
        let typeCanonical := instantiateType infoCanonical levels
        let typeOld := instantiateType infoOld levels
        let canonicalExtra :=
          (trailingTelemetryDefault? typeCanonical).toList
        runMetaM env (compareAliasTelescopes canonical old levels typeCanonical typeOld []
          typeAlias canonicalExtra)
  | none, _ => pure (.error s!"constant {canonical} missing")
  | _, none => pure (.error s!"constant {old} missing")

/-! ## Public shape descriptors and validator -/

private def binderInfoText : BinderInfo → String
  | .default => "default"
  | .implicit => "implicit"
  | .strictImplicit => "strictImplicit"
  | .instImplicit => "instImplicit"

private structure BinderDesc where
  name : String
  info : String
  typeExpr : String
  default? : Option String
  deriving Repr, BEq, Inhabited

private structure TelescopeDesc where
  binders : List BinderDesc
  result : String
  deriving Repr, BEq, Inhabited

private structure CtorDesc where
  name? : Option String
  telescope : TelescopeDesc
  deriving Repr, BEq, Inhabited

private structure ProjDesc where
  name : String
  info : String
  telescope : TelescopeDesc
  default? : Option String
  deriving Repr, BEq, Inhabited

private structure ShapeDesc where
  name : String
  kind : String
  levels : Nat
  numParams : Nat := 0
  numIndices : Nat := 0
  telescope : TelescopeDesc
  ctors : List CtorDesc := []
  projections : List ProjDesc := []
  value? : Option String := none
  deriving Repr, BEq, Inhabited

private partial def normLevel : Level → String
  | .zero => "0"
  | .succ l => s!"(succ {normLevel l})"
  | .max a b => s!"(max {normLevel a} {normLevel b})"
  | .imax a b => s!"(imax {normLevel a} {normLevel b})"
  | .param n => s!"u:{n}"
  | .mvar _ => "u:mvar"

private partial def normExpr (e : Expr) : String :=
  let e := e.consumeMData
  match e with
  | .bvar i => s!"#{i}"
  | .fvar id => s!"fv:{id.name}"
  | .mvar id => s!"mv:{id.name}"
  | .sort l => s!"(sort {normLevel l})"
  | .const n ls =>
      if ls.isEmpty then s!"c:{n}"
      else s!"(c:{n} @[{",".intercalate (ls.map normLevel)}])"
  | .app _ _ =>
      let rec collect (expr : Expr) (args : List Expr) : Expr × List Expr :=
        match expr.consumeMData with
        | .app fn arg => collect fn (arg :: args)
        | fn => (fn, args)
      let (fn, args) := collect e []
      s!"(app {normExpr fn}{"".intercalate (args.map fun arg => " " ++ normExpr arg)})"
  | .lam n d b bi => s!"(lam [{n} {binderInfoText bi}] {normExpr d} {normExpr b})"
  | .forallE n d b bi => s!"(forall [{n} {binderInfoText bi}] {normExpr d} {normExpr b})"
  | .letE n t v b nd => s!"(let [{n} {nd}] {normExpr t} {normExpr v} {normExpr b})"
  | .lit (.natVal n) => s!"(nat {n})"
  | .lit (.strVal s) => s!"(str {reprStr s})"
  | .mdata _ _ => "mdata?"
  | .proj n i x => s!"(proj {n} {i} {normExpr x})"

private partial def collectBinders (e : Expr) (acc : List BinderDesc) :
    List BinderDesc × Expr :=
  match e.consumeMData with
  | .forallE n d b bi =>
      let (inner, def?) :=
        match d.getAppFn.constName?, d.getAppArgs with
        | some ``optParam, #[inner, dflt] => (normExpr inner, some (normExpr dflt))
        | _, _ => (normExpr d, none)
      let desc : BinderDesc :=
        { name := n.toString, info := binderInfoText bi, typeExpr := inner, default? := def? }
      collectBinders b (desc :: acc)
  | _ => (acc.reverse, e)

private def telescopeDesc (e : Expr) : TelescopeDesc :=
  let (binders, result) := collectBinders e []
  { binders := binders, result := normExpr result }

private def classifyConstant (env : Environment) (name : Name) : Except String String :=
  match env.find? name with
  | none => .error s!"missing constant: {name}"
  | some info =>
      match info with
      | .axiomInfo _ => .ok "axiom"
      | .defnInfo v =>
          match v.hints with
          | .abbrev => .ok "abbrev"
          | .opaque => .ok "def-opaque-hint"
          | .regular _ =>
              if v.safety == .unsafe then .ok "unsafe-def"
              else if v.safety == .partial then .ok "partial-def"
              else .ok "def"
      | .thmInfo _ => .ok "thm"
      | .opaqueInfo _ => .ok "opaque"
      | .quotInfo _ => .ok "quot"
      | .inductInfo _ =>
          if (getStructureInfo? env name).isSome then .ok "structure" else .ok "inductive"
      | .ctorInfo _ => .ok "ctor"
      | .recInfo _ => .ok "rec"

private def extractShape (env : Environment) (name : Name) (includeValue : Bool) :
    Except String ShapeDesc := do
  let info ← match env.find? name with
    | some info => pure info
    | none => throw s!"missing constant: {name}"
  let kind ← classifyConstant env name
  let base : ShapeDesc := { name := name.toString, kind := kind, levels := info.levelParams.length, telescope := telescopeDesc info.type }
  match info with
  | .inductInfo v =>
      let mut ctors : List CtorDesc := []
      for ctor in v.ctors do
        match env.find? ctor with
        | some (.ctorInfo cv) =>
            let ctorName? : Option String :=
              if cv.name.isInternal || cv.name.toString.startsWith "_private" then none
              else some cv.name.toString
            ctors := ctors ++ [{ name? := ctorName?, telescope := telescopeDesc cv.type }]
        | _ => throw s!"constructor missing: {ctor}"
      let mut projections : List ProjDesc := []
      if let some structureInfo := getStructureInfo? env name then
        for fieldName in structureInfo.fieldNames do
          let projectionName := name ++ fieldName
          match env.find? projectionName with
          | some projectionInfo =>
              let fieldInfoStr ← match getFieldInfo? env name fieldName with
                | some fieldInfo => pure (binderInfoText fieldInfo.binderInfo)
                | none => throw s!"field info missing: {projectionName}"
              let default? ← match getEffectiveDefaultFnForField? env name fieldName with
                | some defFn =>
                    match env.find? defFn with
                    | some defInfo =>
                        match defInfo.value? with
                        | some value => pure (some (normExpr value))
                        | none => throw s!"default function without value: {defFn}"
                    | none => throw s!"default function missing: {defFn}"
                | none => pure none
              projections := projections ++ [{ name := projectionName.toString, info := fieldInfoStr, telescope := telescopeDesc projectionInfo.type, default? := default? }]
          | none => throw s!"projection missing: {projectionName}"
      pure { base with numParams := v.numParams, numIndices := v.numIndices, ctors := ctors, projections := projections }
  | _ =>
      let value? := if includeValue then
        match info.value? with
        | some value => some (normExpr value)
        | none => none
      else none
      pure { base with value? := value? }

private def compareBinderLists (path : String) (expected actual : List BinderDesc) :
    Except String Unit :=
  if expected.length != actual.length then
    .error s!"{path} binder count mismatch: expected {expected.length}, found {actual.length}"
  else
    let rec go (index : Nat) (left right : List BinderDesc) : Except String Unit :=
      match left, right with
      | [], [] => .ok ()
      | e :: es, a :: as =>
          if e.name != a.name then
            .error s!"{path} binder name mismatch at position {index}: expected {e.name}, found {a.name}"
          else if e.info != a.info then
            .error s!"{path} binder info mismatch at {e.name}: expected {e.info}, found {a.info}"
          else if e.typeExpr != a.typeExpr then
            .error s!"{path} binder type mismatch at {e.name}: expected {e.typeExpr}, found {a.typeExpr}"
          else if e.default? != a.default? then
            .error s!"{path} binder default mismatch at {e.name}: expected {e.default?}, found {a.default?}"
          else
            go (index + 1) es as
      | _, _ => .error s!"{path} binder count changed during comparison"
    go 0 expected actual

private def compareTelescopesDesc (path : String) (expected actual : TelescopeDesc) :
    Except String Unit :=
  match compareBinderLists path expected.binders actual.binders with
  | .error detail => .error detail
  | .ok () =>
      if expected.result != actual.result then
        .error s!"{path} result type mismatch: expected {expected.result}, found {actual.result}"
      else .ok ()

private def ctorLabel (ctor : CtorDesc) (index : Nat) : String :=
  match ctor.name? with
  | some name => name
  | none => s!"<private ctor {index}>"

private def compareCtorDescs (shapeName : String) (expected actual : List CtorDesc) :
    Except String Unit :=
  if expected.length != actual.length then
    .error s!"constructor count mismatch for {shapeName}: expected {expected.length}, found {actual.length}"
  else
    let rec go (index : Nat) (left right : List CtorDesc) : Except String Unit :=
      match left, right with
      | [], [] => .ok ()
      | e :: es, a :: as =>
          let nameResult : Except String Unit :=
            match e.name?, a.name? with
            | some en, some an =>
                if en != an then
                  .error s!"constructor name mismatch at constructor index {index}: expected {en}, found {an}"
                else .ok ()
            | none, none => .ok ()
            | some en, none =>
                .error s!"constructor name mismatch at constructor index {index}: expected {en}, found private constructor"
            | none, some an =>
                .error s!"constructor name mismatch at constructor index {index}: expected private constructor, found {an}"
          match nameResult with
          | .error detail => .error detail
          | .ok () =>
              match compareTelescopesDesc s!"constructor {ctorLabel e index}" e.telescope a.telescope with
              | .error detail => .error detail
              | .ok () => go (index + 1) es as
      | _, _ => .error "constructor count changed during comparison"
    go 0 expected actual

private def compareProjectionDescs (shapeName : String)
    (expected actual : List ProjDesc) : Except String Unit :=
  if expected.length != actual.length then
    .error s!"projection count mismatch for {shapeName}: expected {expected.length}, found {actual.length}"
  else
    let rec go (index : Nat) (left right : List ProjDesc) : Except String Unit :=
      match left, right with
      | [], [] => .ok ()
      | e :: es, a :: as =>
          if e.name != a.name then
            .error s!"projection name mismatch at position {index}: expected {e.name}, found {a.name}"
          else if e.info != a.info then
            .error s!"projection info mismatch at {e.name}: expected {e.info}, found {a.info}"
          else if e.default? != a.default? then
            .error s!"projection default mismatch at {e.name}: expected {e.default?}, found {a.default?}"
          else
            match compareTelescopesDesc s!"projection {e.name}" e.telescope a.telescope with
            | .error detail => .error detail
            | .ok () => go (index + 1) es as
      | _, _ => .error "projection count changed during comparison"
    go 0 expected actual

private def compareShapes (expected actual : ShapeDesc) : Except String Unit :=
  if expected.kind != actual.kind then
    .error s!"constant kind mismatch for {expected.name}: expected {expected.kind}, found {actual.kind}"
  else if expected.levels != actual.levels then
    .error s!"universe level count mismatch for {expected.name}: expected {expected.levels}, found {actual.levels}"
  else if expected.numParams != actual.numParams || expected.numIndices != actual.numIndices then
    .error s!"inductive parameter count mismatch for {expected.name}: expected ({expected.numParams}, {expected.numIndices}), found ({actual.numParams}, {actual.numIndices})"
  else
    match compareTelescopesDesc "type" expected.telescope actual.telescope with
    | .error detail => .error detail
    | .ok () =>
        match compareCtorDescs expected.name expected.ctors actual.ctors with
        | .error detail => .error detail
        | .ok () =>
            match compareProjectionDescs expected.name expected.projections actual.projections with
            | .error detail => .error detail
            | .ok () =>
                match expected.value?, actual.value? with
                | none, _ => .ok ()
                | some expectedValue, some actualValue =>
                    if expectedValue != actualValue then
                      .error s!"constant value mismatch for {expected.name}: expected {expectedValue}, found {actualValue}"
                    else .ok ()
                | some _, none =>
                    .error s!"constant value missing for {expected.name}"

private def validateShape (env : Environment) (expected : ShapeDesc) :
    Except String Unit :=
  match env.find? expected.name.toName with
  | none => .error s!"missing constant: {expected.name}"
  | some _ =>
      match extractShape env expected.name.toName expected.value?.isSome with
      | .error detail => .error detail
      | .ok actual => compareShapes expected actual

private def publicEliminatorSuffixes : List String :=
  ["mk", "rec", "casesOn", "recOn", "noConfusion", "noConfusionType", "below", "brecOn",
    "binductionOn"]

private def validateNoPublicEliminators (env : Environment) (root : String) :
    Except String Unit := do
  let rootName := root.toName
  match env.find? rootName with
  | none => throw s!"missing constant: {root}"
  | some _ =>
      if (getStructureInfo? env rootName).isSome then
        throw s!"unexpected structure metadata for {root}"
      let kind ← classifyConstant env rootName
      if kind == "inductive" || kind == "structure" || kind == "ctor" || kind == "rec" then
        throw s!"unexpected inductive-like constant {root}: {kind}"
  for suffix in publicEliminatorSuffixes do
    let candidate := nameOf s!"{root}.{suffix}"
    if (env.find? candidate).isSome then
      throw s!"unexpected public constructor, projection or eliminator: {candidate}"
  let prefixStr := root ++ "."
  for (candidate, _info) in env.constants.toList do
    if candidate.toString.startsWith prefixStr then
      let kind ← classifyConstant env candidate
      if kind == "inductive" || kind == "structure" || kind == "ctor" || kind == "rec" then
        throw s!"unexpected public inductive declaration under {root}: {candidate} ({kind})"
  pure ()

private def updateAt {α : Type} (items : List α) (index : Nat) (f : α → α) : List α :=
  match items, index with
  | item :: rest, 0 => f item :: rest
  | item :: rest, n + 1 => item :: updateAt rest n f
  | [], _ => []

private def dropLastOne {α : Type} : List α → List α
  | [] => []
  | [_] => []
  | item :: rest => item :: dropLastOne rest

private def publicShapeDescriptors : List ShapeDesc := [
  { name := "HttpServerLeanin.ReadControls", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.ReadControls.mk", telescope := { binders := [{ name := "clock?", info := "default", typeExpr := "(app (c:Option @[0]) c:LeanIn.Runtime.Clock)", default? := none }, { name := "stop?", info := "default", typeExpr := "(app (c:Option @[0]) (app c:LeanIn.Task.Task c:Unit))", default? := none }, { name := "readDeadline?", info := "default", typeExpr := "(app (c:Option @[0]) c:Std.Time.Millisecond.Offset)", default? := none }], result := "c:HttpServerLeanin.ReadControls" } }], projections := [{ name := "HttpServerLeanin.ReadControls.clock?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.ReadControls", default? := none }], result := "(app (c:Option @[0]) c:LeanIn.Runtime.Clock)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:LeanIn.Runtime.Clock) (app (c:Option.none @[0]) c:LeanIn.Runtime.Clock))" }, { name := "HttpServerLeanin.ReadControls.stop?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.ReadControls", default? := none }], result := "(app (c:Option @[0]) (app c:LeanIn.Task.Task c:Unit))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (app c:LeanIn.Task.Task c:Unit)) (app (c:Option.none @[0]) (app c:LeanIn.Task.Task c:Unit)))" }, { name := "HttpServerLeanin.ReadControls.readDeadline?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.ReadControls", default? := none }], result := "(app (c:Option @[0]) c:Std.Time.Millisecond.Offset)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Std.Time.Millisecond.Offset) (app (c:Option.none @[0]) c:Std.Time.Millisecond.Offset))" }], value? := none },
  { name := "HttpServerLeanin.RequestLimits", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.RequestLimits.mk", telescope := { binders := [{ name := "maxHeadBytes", info := "default", typeExpr := "c:Nat", default? := none }, { name := "maxHeaderFields", info := "default", typeExpr := "c:Nat", default? := none }, { name := "maxBodyBytes", info := "default", typeExpr := "(app (c:Option @[0]) c:Nat)", default? := none }], result := "c:HttpServerLeanin.RequestLimits" } }], projections := [{ name := "HttpServerLeanin.RequestLimits.maxHeadBytes", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.RequestLimits", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app c:Http.Wire.Limits.maxHeadBytes (app c:Http.Wire.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 128) (app c:instOfNatNat (nat 128))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))))))" }, { name := "HttpServerLeanin.RequestLimits.maxHeaderFields", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.RequestLimits", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app c:Http.Wire.Limits.maxHeaderFields (app c:Http.Wire.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 128) (app c:instOfNatNat (nat 128))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))))))" }, { name := "HttpServerLeanin.RequestLimits.maxBodyBytes", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.RequestLimits", default? := none }], result := "(app (c:Option @[0]) c:Nat)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Nat) (app (c:Option.none @[0]) c:Nat))" }], value? := none },
  { name := "HttpServerLeanin.PinnedRequest", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.PinnedRequest.mk", telescope := { binders := [{ name := "head", info := "default", typeExpr := "c:Http.H1.RequestHead", default? := none }, { name := "body", info := "default", typeExpr := "c:HttpServerLeanin.PinnedBodyReader", default? := none }], result := "c:HttpServerLeanin.PinnedRequest" } }], projections := [{ name := "HttpServerLeanin.PinnedRequest.head", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.PinnedRequest", default? := none }], result := "c:Http.H1.RequestHead" }, default? := none }, { name := "HttpServerLeanin.PinnedRequest.body", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.PinnedRequest", default? := none }], result := "c:HttpServerLeanin.PinnedBodyReader" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.PinnedBodyReader", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.PinnedBodyReader.mk", telescope := { binders := [{ name := "next", info := "default", typeExpr := "(app c:LeanIn.Runtime.Pinned c:Http.BodyRead)", default? := none }], result := "c:HttpServerLeanin.PinnedBodyReader" } }], projections := [{ name := "HttpServerLeanin.PinnedBodyReader.next", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.PinnedBodyReader", default? := none }], result := "(app c:LeanIn.Runtime.Pinned c:Http.BodyRead)" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.PinnedHandover", kind := "structure", levels := 0, numParams := 1, numIndices := 0, telescope := { binders := [{ name := "Channel", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.PinnedHandover.mk", telescope := { binders := [{ name := "Channel", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "response", info := "default", typeExpr := "c:Http.Server.Response", default? := none }, { name := "continuation", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:ByteArray (forall [a._@._internal._hyg.0 default] #2 (app c:LeanIn.Runtime.Pinned c:Unit)))", default? := none }], result := "(app c:HttpServerLeanin.PinnedHandover #2)" } }], projections := [{ name := "HttpServerLeanin.PinnedHandover.response", info := "default", telescope := { binders := [{ name := "Channel", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.PinnedHandover #0)", default? := none }], result := "c:Http.Server.Response" }, default? := none }, { name := "HttpServerLeanin.PinnedHandover.continuation", info := "default", telescope := { binders := [{ name := "Channel", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.PinnedHandover #0)", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "c:ByteArray", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "#2", default? := none }], result := "(app c:LeanIn.Runtime.Pinned c:Unit)" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.PinnedHandlerResult", kind := "inductive", levels := 0, numParams := 1, numIndices := 0, telescope := { binders := [{ name := "Channel", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.PinnedHandlerResult.response", telescope := { binders := [{ name := "Channel", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "response", info := "default", typeExpr := "c:Http.Server.Response", default? := none }], result := "(app c:HttpServerLeanin.PinnedHandlerResult #1)" } }, { name? := some "HttpServerLeanin.PinnedHandlerResult.handover", telescope := { binders := [{ name := "Channel", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "handover", info := "default", typeExpr := "(app c:HttpServerLeanin.PinnedHandover #0)", default? := none }], result := "(app c:HttpServerLeanin.PinnedHandlerResult #1)" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.H2Options", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2Options.mk", telescope := { binders := [{ name := "serverSettings", info := "default", typeExpr := "c:Http.H2.ServerSettings", default? := none }, { name := "dispatch", info := "default", typeExpr := "c:HttpServerLeanin.H2Dispatch", default? := none }, { name := "readControls", info := "default", typeExpr := "c:HttpServerLeanin.ReadControls", default? := none }, { name := "inlineResponsePrefetch", info := "default", typeExpr := "c:Bool", default? := none }, { name := "telemetry", info := "default", typeExpr := "c:Http.Telemetry.Observer", default? := none }, { name := "routeTemplate", info := "default", typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)))", default? := none }, { name := "streamLocal", info := "default", typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))))", default? := none }, { name := "serverTelemetry", info := "default", typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.H2ServerTelemetry)", default? := none }], result := "c:HttpServerLeanin.H2Options" } }], projections := [{ name := "HttpServerLeanin.H2Options.serverSettings", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "c:Http.H2.ServerSettings" }, default? := some "(app (c:id @[(succ 0)]) c:Http.H2.ServerSettings (app c:Http.H2.ServerSettings.mk c:Http.H2.Codec.defaultMaxFrameSize c:Http.H2.defaultInitialWindowSize (app (c:Option.none @[0]) c:Nat)))" }, { name := "HttpServerLeanin.H2Options.dispatch", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "c:HttpServerLeanin.H2Dispatch" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.H2Dispatch c:HttpServerLeanin.H2Dispatch.mailbox)" }, { name := "HttpServerLeanin.H2Options.readControls", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "c:HttpServerLeanin.ReadControls" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.ReadControls (app c:HttpServerLeanin.ReadControls.mk (app (c:Option.none @[0]) c:LeanIn.Runtime.Clock) (app (c:Option.none @[0]) (app c:LeanIn.Task.Task c:Unit)) (app (c:Option.none @[0]) c:Std.Time.Millisecond.Offset)))" }, { name := "HttpServerLeanin.H2Options.inlineResponsePrefetch", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "c:Bool" }, default? := some "(app (c:id @[(succ 0)]) c:Bool c:Bool.false)" }, { name := "HttpServerLeanin.H2Options.telemetry", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "c:Http.Telemetry.Observer" }, default? := some "(app (c:id @[(succ 0)]) c:Http.Telemetry.Observer c:Http.Telemetry.Observer.inert)" }, { name := "HttpServerLeanin.H2Options.routeTemplate", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate))) (app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate))))" }, { name := "HttpServerLeanin.H2Options.streamLocal", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))) (app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))))" }, { name := "HttpServerLeanin.H2Options.serverTelemetry", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Options", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.H2ServerTelemetry)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:HttpServerLeanin.H2ServerTelemetry) (app (c:Option.none @[0]) c:HttpServerLeanin.H2ServerTelemetry))" }], value? := none },
  { name := "HttpServerLeanin.H2InlineOptions", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2InlineOptions.mk", telescope := { binders := [{ name := "serverSettings", info := "default", typeExpr := "c:Http.H2.ServerSettings", default? := none }, { name := "readControls", info := "default", typeExpr := "c:HttpServerLeanin.ReadControls", default? := none }, { name := "inlineResponsePrefetch", info := "default", typeExpr := "c:Bool", default? := none }, { name := "telemetry", info := "default", typeExpr := "c:Http.Telemetry.Observer", default? := none }, { name := "routeTemplate", info := "default", typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)))", default? := none }, { name := "streamLocal", info := "default", typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))))", default? := none }, { name := "serverTelemetry", info := "default", typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.H2ServerTelemetry)", default? := none }], result := "c:HttpServerLeanin.H2InlineOptions" } }], projections := [{ name := "HttpServerLeanin.H2InlineOptions.serverSettings", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "c:Http.H2.ServerSettings" }, default? := some "(app (c:id @[(succ 0)]) c:Http.H2.ServerSettings (app c:Http.H2.ServerSettings.mk c:Http.H2.Codec.defaultMaxFrameSize c:Http.H2.defaultInitialWindowSize (app (c:Option.none @[0]) c:Nat)))" }, { name := "HttpServerLeanin.H2InlineOptions.readControls", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "c:HttpServerLeanin.ReadControls" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.ReadControls (app c:HttpServerLeanin.ReadControls.mk (app (c:Option.none @[0]) c:LeanIn.Runtime.Clock) (app (c:Option.none @[0]) (app c:LeanIn.Task.Task c:Unit)) (app (c:Option.none @[0]) c:Std.Time.Millisecond.Offset)))" }, { name := "HttpServerLeanin.H2InlineOptions.inlineResponsePrefetch", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "c:Bool" }, default? := some "(app (c:id @[(succ 0)]) c:Bool c:Bool.false)" }, { name := "HttpServerLeanin.H2InlineOptions.telemetry", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "c:Http.Telemetry.Observer" }, default? := some "(app (c:id @[(succ 0)]) c:Http.Telemetry.Observer c:Http.Telemetry.Observer.inert)" }, { name := "HttpServerLeanin.H2InlineOptions.routeTemplate", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate))) (app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:Http.H2.Server.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate))))" }, { name := "HttpServerLeanin.H2InlineOptions.streamLocal", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))) (app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2StreamTelemetry (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))))" }, { name := "HttpServerLeanin.H2InlineOptions.serverTelemetry", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2InlineOptions", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.H2ServerTelemetry)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:HttpServerLeanin.H2ServerTelemetry) (app (c:Option.none @[0]) c:HttpServerLeanin.H2ServerTelemetry))" }], value? := none },
  { name := "HttpServerLeanin.H2Dispatch", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2Dispatch.mailbox", telescope := { binders := [], result := "c:HttpServerLeanin.H2Dispatch" } }, { name? := some "HttpServerLeanin.H2Dispatch.inline", telescope := { binders := [], result := "c:HttpServerLeanin.H2Dispatch" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.H2Failure", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2Failure.stream", telescope := { binders := [{ name := "streamId", info := "default", typeExpr := "c:UInt32", default? := none }, { name := "detail", info := "default", typeExpr := "c:String", default? := none }], result := "c:HttpServerLeanin.H2Failure" } }, { name? := some "HttpServerLeanin.H2Failure.connection", telescope := { binders := [{ name := "detail", info := "default", typeExpr := "c:String", default? := none }], result := "c:HttpServerLeanin.H2Failure" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.H2Request", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2Request.mk", telescope := { binders := [{ name := "streamId", info := "default", typeExpr := "c:UInt32", default? := none }, { name := "head", info := "default", typeExpr := "c:Http.H2.Server.RequestHead", default? := none }, { name := "body", info := "default", typeExpr := "c:HttpServerLeanin.H2BodyReader", default? := none }], result := "c:HttpServerLeanin.H2Request" } }], projections := [{ name := "HttpServerLeanin.H2Request.streamId", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Request", default? := none }], result := "c:UInt32" }, default? := none }, { name := "HttpServerLeanin.H2Request.head", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Request", default? := none }], result := "c:Http.H2.Server.RequestHead" }, default? := none }, { name := "HttpServerLeanin.H2Request.body", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2Request", default? := none }], result := "c:HttpServerLeanin.H2BodyReader" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.H2BodyReader", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2BodyReader.mk", telescope := { binders := [{ name := "next", info := "default", typeExpr := "(app c:LeanIn.Task.EAsync c:IO.Error c:HttpServerLeanin.H2BodyRead)", default? := none }], result := "c:HttpServerLeanin.H2BodyReader" } }], projections := [{ name := "HttpServerLeanin.H2BodyReader.next", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2BodyReader", default? := none }], result := "(app c:LeanIn.Task.EAsync c:IO.Error c:HttpServerLeanin.H2BodyRead)" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.H2BodyRead", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2BodyRead.piece", telescope := { binders := [{ name := "offset", info := "default", typeExpr := "c:Nat", default? := none }, { name := "bytes", info := "default", typeExpr := "c:ByteArray", default? := none }, { name := "endStream", info := "default", typeExpr := "c:Bool", default? := none }], result := "c:HttpServerLeanin.H2BodyRead" } }, { name? := some "HttpServerLeanin.H2BodyRead.trailers", telescope := { binders := [{ name := "trailers", info := "default", typeExpr := "(app (c:Array @[0]) c:Http.Header)", default? := none }], result := "c:HttpServerLeanin.H2BodyRead" } }, { name? := some "HttpServerLeanin.H2BodyRead.end", telescope := { binders := [], result := "c:HttpServerLeanin.H2BodyRead" } }, { name? := some "HttpServerLeanin.H2BodyRead.error", telescope := { binders := [{ name := "detail", info := "default", typeExpr := "c:String", default? := none }], result := "c:HttpServerLeanin.H2BodyRead" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.H2WorkItem", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H2WorkItem.mk", telescope := { binders := [{ name := "streamId", info := "default", typeExpr := "c:UInt32", default? := none }, { name := "head", info := "default", typeExpr := "c:Http.H2.Server.RequestHead", default? := none }, { name := "run", info := "default", typeExpr := "(app c:LeanIn.Task.Async c:Unit)", default? := none }], result := "c:HttpServerLeanin.H2WorkItem" } }], projections := [{ name := "HttpServerLeanin.H2WorkItem.streamId", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2WorkItem", default? := none }], result := "c:UInt32" }, default? := none }, { name := "HttpServerLeanin.H2WorkItem.head", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2WorkItem", default? := none }], result := "c:Http.H2.Server.RequestHead" }, default? := none }, { name := "HttpServerLeanin.H2WorkItem.run", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H2WorkItem", default? := none }], result := "(app c:LeanIn.Task.Async c:Unit)" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.Dispatch.DispatchSelection", kind := "inductive", levels := 0, numParams := 1, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.DispatchSelection.inline", telescope := { binders := [{ name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "handler", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.DispatchHandler #0)", default? := none }], result := "(app c:HttpServerLeanin.Dispatch.DispatchSelection #1)" } }, { name? := some "HttpServerLeanin.Dispatch.DispatchSelection.mailbox", telescope := { binders := [{ name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "mailbox", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.RequestMailbox #0)", default? := none }], result := "(app c:HttpServerLeanin.Dispatch.DispatchSelection #1)" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.DispatchOptions", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.DispatchOptions.mk", telescope := { binders := [{ name := "admission?", info := "default", typeExpr := "(app (c:Option @[0]) c:Nat)", default? := none }, { name := "teardown", info := "default", typeExpr := "c:LeanIn.Runtime.Drain.Policy", default? := none }, { name := "stop?", info := "default", typeExpr := "(app (c:Option @[0]) c:LeanIn.Task.Cancel)", default? := none }, { name := "telemetry?", info := "default", typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)", default? := none }], result := "c:HttpServerLeanin.Dispatch.DispatchOptions" } }], projections := [{ name := "HttpServerLeanin.Dispatch.DispatchOptions.admission?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchOptions", default? := none }], result := "(app (c:Option @[0]) c:Nat)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Nat) (app (c:Option.none @[0]) c:Nat))" }, { name := "HttpServerLeanin.Dispatch.DispatchOptions.teardown", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchOptions", default? := none }], result := "c:LeanIn.Runtime.Drain.Policy" }, default? := some "(app (c:id @[(succ 0)]) c:LeanIn.Runtime.Drain.Policy c:LeanIn.Runtime.Drain.Policy.settle)" }, { name := "HttpServerLeanin.Dispatch.DispatchOptions.stop?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchOptions", default? := none }], result := "(app (c:Option @[0]) c:LeanIn.Task.Cancel)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:LeanIn.Task.Cancel) (app (c:Option.none @[0]) c:LeanIn.Task.Cancel))" }, { name := "HttpServerLeanin.Dispatch.DispatchOptions.telemetry?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchOptions", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry) (app (c:Option.none @[0]) c:HttpServerLeanin.ServerTelemetry))" }], value? := none },
  { name := "HttpServerLeanin.Dispatch.DispatchRequest", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.DispatchRequest.mk", telescope := { binders := [{ name := "head", info := "default", typeExpr := "c:Http.H1.RequestHead", default? := none }, { name := "lane?", info := "default", typeExpr := "(app (c:Option @[0]) c:Nat)", default? := none }, { name := "body", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchBody", default? := none }, { name := "cancel?", info := "default", typeExpr := "(app (c:Option @[0]) c:LeanIn.Task.Cancel)", default? := none }], result := "c:HttpServerLeanin.Dispatch.DispatchRequest" } }], projections := [{ name := "HttpServerLeanin.Dispatch.DispatchRequest.head", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchRequest", default? := none }], result := "c:Http.H1.RequestHead" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchRequest.lane?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchRequest", default? := none }], result := "(app (c:Option @[0]) c:Nat)" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchRequest.body", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchRequest", default? := none }], result := "c:HttpServerLeanin.Dispatch.DispatchBody" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchRequest.cancel?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchRequest", default? := none }], result := "(app (c:Option @[0]) c:LeanIn.Task.Cancel)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:LeanIn.Task.Cancel) (app (c:Option.none @[0]) c:LeanIn.Task.Cancel))" }], value? := none },
  { name := "HttpServerLeanin.Dispatch.DispatchBody", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.DispatchBody.live", telescope := { binders := [{ name := "next", info := "default", typeExpr := "(app c:LeanIn.Runtime.Pinned c:Http.BodyRead)", default? := none }], result := "c:HttpServerLeanin.Dispatch.DispatchBody" } }, { name? := some "HttpServerLeanin.Dispatch.DispatchBody.buffered", telescope := { binders := [{ name := "bytes", info := "default", typeExpr := "c:ByteArray", default? := none }], result := "c:HttpServerLeanin.Dispatch.DispatchBody" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.RequestMailbox", kind := "structure", levels := 0, numParams := 1, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [{ name? := none, telescope := { binders := [{ name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "mailbox", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.Mailbox (app c:LeanIn.Task.Async c:Unit))", default? := none }, { name := "handler", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.MailboxHandler #1)", default? := none }, { name := "onHandlerFailure", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:IO.Error (app c:IO c:Unit))", default? := none }], result := "(app c:HttpServerLeanin.Dispatch.RequestMailbox #3)" } }], projections := [{ name := "HttpServerLeanin.Dispatch.RequestMailbox.mailbox", info := "default", telescope := { binders := [{ name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.RequestMailbox #0)", default? := none }], result := "(app c:HttpServerLeanin.Dispatch.Mailbox (app c:LeanIn.Task.Async c:Unit))" }, default? := none }, { name := "HttpServerLeanin.Dispatch.RequestMailbox.handler", info := "default", telescope := { binders := [{ name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.RequestMailbox #0)", default? := none }], result := "(app c:HttpServerLeanin.Dispatch.MailboxHandler #1)" }, default? := none }, { name := "HttpServerLeanin.Dispatch.RequestMailbox.onHandlerFailure", info := "default", telescope := { binders := [{ name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.RequestMailbox #0)", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "c:IO.Error", default? := none }], result := "(app c:IO c:Unit)" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.Dispatch.DispatchReport", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.DispatchReport.mk", telescope := { binders := [{ name := "outcome", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.CloseOutcome", default? := none }, { name := "steps", info := "default", typeExpr := "(app (c:List @[0]) c:HttpServerLeanin.Dispatch.StepRecord)", default? := none }, { name := "group", info := "default", typeExpr := "c:LeanIn.Runtime.Drain.Report", default? := none }, { name := "handlers", info := "default", typeExpr := "c:LeanIn.Runtime.Drain.Report", default? := none }, { name := "handlerOutcomes", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.HandlerCounts", default? := none }, { name := "refusedConnections", info := "default", typeExpr := "c:Nat", default? := none }, { name := "mailbox?", info := "default", typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.Dispatch.MailboxCloseReport)", default? := none }], result := "c:HttpServerLeanin.Dispatch.DispatchReport" } }], projections := [{ name := "HttpServerLeanin.Dispatch.DispatchReport.outcome", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "c:HttpServerLeanin.Dispatch.CloseOutcome" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchReport.steps", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "(app (c:List @[0]) c:HttpServerLeanin.Dispatch.StepRecord)" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchReport.group", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "c:LeanIn.Runtime.Drain.Report" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchReport.handlers", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "c:LeanIn.Runtime.Drain.Report" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchReport.handlerOutcomes", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "c:HttpServerLeanin.Dispatch.HandlerCounts" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchReport.refusedConnections", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "c:Nat" }, default? := none }, { name := "HttpServerLeanin.Dispatch.DispatchReport.mailbox?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.DispatchReport", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.Dispatch.MailboxCloseReport)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:HttpServerLeanin.Dispatch.MailboxCloseReport) (app (c:Option.none @[0]) c:HttpServerLeanin.Dispatch.MailboxCloseReport))" }], value? := none },
  { name := "HttpServerLeanin.Dispatch.OfferOutcome", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.OfferOutcome.admitted", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.OfferOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.OfferOutcome.withheld", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.OfferOutcome" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.TeardownStep", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.TeardownStep.stopAccepting", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.TeardownStep" } }, { name? := some "HttpServerLeanin.Dispatch.TeardownStep.drainHandlers", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.TeardownStep" } }, { name? := some "HttpServerLeanin.Dispatch.TeardownStep.closeMailboxes", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.TeardownStep" } }, { name? := some "HttpServerLeanin.Dispatch.TeardownStep.closeBlockingPool", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.TeardownStep" } }, { name? := some "HttpServerLeanin.Dispatch.TeardownStep.waitConnections", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.TeardownStep" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.StepStatus", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.StepStatus.clean", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.StepStatus" } }, { name? := some "HttpServerLeanin.Dispatch.StepStatus.failed", telescope := { binders := [{ name := "error", info := "default", typeExpr := "c:IO.Error", default? := none }], result := "c:HttpServerLeanin.Dispatch.StepStatus" } }, { name? := some "HttpServerLeanin.Dispatch.StepStatus.notNeeded", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.StepStatus" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.StepRecord", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.StepRecord.mk", telescope := { binders := [{ name := "step", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.TeardownStep", default? := none }, { name := "status", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.StepStatus", default? := none }], result := "c:HttpServerLeanin.Dispatch.StepRecord" } }], projections := [{ name := "HttpServerLeanin.Dispatch.StepRecord.step", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.StepRecord", default? := none }], result := "c:HttpServerLeanin.Dispatch.TeardownStep" }, default? := none }, { name := "HttpServerLeanin.Dispatch.StepRecord.status", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.StepRecord", default? := none }], result := "c:HttpServerLeanin.Dispatch.StepStatus" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.Dispatch.HandlerOutcome", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.HandlerOutcome.completed", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.HandlerOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.HandlerOutcome.handlerFailed", telescope := { binders := [{ name := "error", info := "default", typeExpr := "c:IO.Error", default? := none }], result := "c:HttpServerLeanin.Dispatch.HandlerOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.HandlerOutcome.cancelledBeforeStart", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.HandlerOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.HandlerOutcome.cancelledRunning", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.HandlerOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.HandlerOutcome.refused", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.HandlerOutcome" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.HandlerCounts", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.HandlerCounts.mk", telescope := { binders := [{ name := "completed", info := "default", typeExpr := "c:Nat", default? := none }, { name := "failed", info := "default", typeExpr := "c:Nat", default? := none }, { name := "cancelledBeforeStart", info := "default", typeExpr := "c:Nat", default? := none }, { name := "cancelledRunning", info := "default", typeExpr := "c:Nat", default? := none }, { name := "refused", info := "default", typeExpr := "c:Nat", default? := none }], result := "c:HttpServerLeanin.Dispatch.HandlerCounts" } }], projections := [{ name := "HttpServerLeanin.Dispatch.HandlerCounts.completed", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.HandlerCounts", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app (c:OfNat.ofNat @[0]) c:Nat (nat 0) (app c:instOfNatNat (nat 0))))" }, { name := "HttpServerLeanin.Dispatch.HandlerCounts.failed", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.HandlerCounts", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app (c:OfNat.ofNat @[0]) c:Nat (nat 0) (app c:instOfNatNat (nat 0))))" }, { name := "HttpServerLeanin.Dispatch.HandlerCounts.cancelledBeforeStart", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.HandlerCounts", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app (c:OfNat.ofNat @[0]) c:Nat (nat 0) (app c:instOfNatNat (nat 0))))" }, { name := "HttpServerLeanin.Dispatch.HandlerCounts.cancelledRunning", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.HandlerCounts", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app (c:OfNat.ofNat @[0]) c:Nat (nat 0) (app c:instOfNatNat (nat 0))))" }, { name := "HttpServerLeanin.Dispatch.HandlerCounts.refused", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.HandlerCounts", default? := none }], result := "c:Nat" }, default? := some "(app (c:id @[(succ 0)]) c:Nat (app (c:OfNat.ofNat @[0]) c:Nat (nat 0) (app c:instOfNatNat (nat 0))))" }], value? := none },
  { name := "HttpServerLeanin.Dispatch.CloseOutcome", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.CloseOutcome.closed", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.CloseOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.CloseOutcome.handlerFailed", telescope := { binders := [{ name := "error", info := "default", typeExpr := "c:IO.Error", default? := none }], result := "c:HttpServerLeanin.Dispatch.CloseOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.CloseOutcome.timedOut", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.CloseOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.CloseOutcome.aborted", telescope := { binders := [], result := "c:HttpServerLeanin.Dispatch.CloseOutcome" } }, { name? := some "HttpServerLeanin.Dispatch.CloseOutcome.stepFailed", telescope := { binders := [{ name := "step", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.TeardownStep", default? := none }, { name := "error", info := "default", typeExpr := "c:IO.Error", default? := none }], result := "c:HttpServerLeanin.Dispatch.CloseOutcome" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.BufferedRequest", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.BufferedRequest.mk", telescope := { binders := [{ name := "head", info := "default", typeExpr := "c:Http.H1.RequestHead", default? := none }, { name := "lane?", info := "default", typeExpr := "(app (c:Option @[0]) c:Nat)", default? := none }, { name := "body", info := "default", typeExpr := "c:ByteArray", default? := none }, { name := "cancel?", info := "default", typeExpr := "(app (c:Option @[0]) c:LeanIn.Task.Cancel)", default? := none }], result := "c:HttpServerLeanin.Dispatch.BufferedRequest" } }], projections := [{ name := "HttpServerLeanin.Dispatch.BufferedRequest.head", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.BufferedRequest", default? := none }], result := "c:Http.H1.RequestHead" }, default? := none }, { name := "HttpServerLeanin.Dispatch.BufferedRequest.lane?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.BufferedRequest", default? := none }], result := "(app (c:Option @[0]) c:Nat)" }, default? := none }, { name := "HttpServerLeanin.Dispatch.BufferedRequest.body", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.BufferedRequest", default? := none }], result := "c:ByteArray" }, default? := none }, { name := "HttpServerLeanin.Dispatch.BufferedRequest.cancel?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.BufferedRequest", default? := none }], result := "(app (c:Option @[0]) c:LeanIn.Task.Cancel)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:LeanIn.Task.Cancel) (app (c:Option.none @[0]) c:LeanIn.Task.Cancel))" }], value? := none },
  { name := "HttpServerLeanin.Dispatch.MailboxCloseReport", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.MailboxCloseReport.mk", telescope := { binders := [{ name := "loopsStopped", info := "default", typeExpr := "c:Nat", default? := none }, { name := "withheldDrained", info := "default", typeExpr := "c:Nat", default? := none }], result := "c:HttpServerLeanin.Dispatch.MailboxCloseReport" } }], projections := [{ name := "HttpServerLeanin.Dispatch.MailboxCloseReport.loopsStopped", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.MailboxCloseReport", default? := none }], result := "c:Nat" }, default? := none }, { name := "HttpServerLeanin.Dispatch.MailboxCloseReport.withheldDrained", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.MailboxCloseReport", default? := none }], result := "c:Nat" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.Dispatch.MailboxCounts", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.MailboxCounts.mk", telescope := { binders := [{ name := "admitted", info := "default", typeExpr := "c:Nat", default? := none }, { name := "withheld", info := "default", typeExpr := "c:Nat", default? := none }, { name := "running", info := "default", typeExpr := "c:Nat", default? := none }, { name := "completed", info := "default", typeExpr := "c:Nat", default? := none }], result := "c:HttpServerLeanin.Dispatch.MailboxCounts" } }], projections := [{ name := "HttpServerLeanin.Dispatch.MailboxCounts.admitted", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.MailboxCounts", default? := none }], result := "c:Nat" }, default? := none }, { name := "HttpServerLeanin.Dispatch.MailboxCounts.withheld", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.MailboxCounts", default? := none }], result := "c:Nat" }, default? := none }, { name := "HttpServerLeanin.Dispatch.MailboxCounts.running", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.MailboxCounts", default? := none }], result := "c:Nat" }, default? := none }, { name := "HttpServerLeanin.Dispatch.MailboxCounts.completed", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Dispatch.MailboxCounts", default? := none }], result := "c:Nat" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.Dispatch.MailboxJob", kind := "structure", levels := 0, numParams := 1, numIndices := 0, telescope := { binders := [{ name := "Job", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Dispatch.MailboxJob.mk", telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "run", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] #0 (app c:LeanIn.Task.Async c:Unit))", default? := none }], result := "(app c:HttpServerLeanin.Dispatch.MailboxJob #1)" } }], projections := [{ name := "HttpServerLeanin.Dispatch.MailboxJob.run", info := "default", telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "self", info := "instImplicit", typeExpr := "(app c:HttpServerLeanin.Dispatch.MailboxJob #0)", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "#1", default? := none }], result := "(app c:LeanIn.Task.Async c:Unit)" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.ServerContext", kind := "structure", levels := 0, numParams := 1, numIndices := 0, telescope := { binders := [{ name := "cap", info := "default", typeExpr := "c:Nat", default? := none }], result := "(sort (succ 0))" }, ctors := [{ name? := none, telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "loop", info := "default", typeExpr := "c:LeanIn.Runtime.Io.CarrierLoop", default? := none }, { name := "executor", info := "default", typeExpr := "(app c:LeanIn.Runtime.Executor #1)", default? := none }, { name := "pool", info := "default", typeExpr := "c:HttpServerLeanin.ClientPool", default? := none }], result := "(app c:HttpServerLeanin.ServerContext #3)" } }], projections := [{ name := "HttpServerLeanin.ServerContext.loop", info := "default", telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.ServerContext #0)", default? := none }], result := "c:LeanIn.Runtime.Io.CarrierLoop" }, default? := none }, { name := "HttpServerLeanin.ServerContext.executor", info := "default", telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.ServerContext #0)", default? := none }], result := "(app c:LeanIn.Runtime.Executor #1)" }, default? := none }, { name := "HttpServerLeanin.ServerContext.pool", info := "default", telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "self", info := "default", typeExpr := "(app c:HttpServerLeanin.ServerContext #0)", default? := none }], result := "c:HttpServerLeanin.ClientPool" }, default? := none }], value? := none },
  { name := "HttpServerLeanin.HandoverRefusal", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.HandoverRefusal.statusNotSwitching", telescope := { binders := [{ name := "status", info := "default", typeExpr := "c:Http.Status", default? := none }], result := "c:HttpServerLeanin.HandoverRefusal" } }, { name? := some "HttpServerLeanin.HandoverRefusal.responseCarriesBody", telescope := { binders := [], result := "c:HttpServerLeanin.HandoverRefusal" } }, { name? := some "HttpServerLeanin.HandoverRefusal.responseCarriesForbiddenFraming", telescope := { binders := [], result := "c:HttpServerLeanin.HandoverRefusal" } }, { name? := some "HttpServerLeanin.HandoverRefusal.requestCarriesEntity", telescope := { binders := [{ name := "framing", info := "default", typeExpr := "c:Http.Wire.RequestFraming", default? := none }], result := "c:HttpServerLeanin.HandoverRefusal" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.StdHandler.Handler", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.StdHandler.Handler.mk", telescope := { binders := [{ name := "onRequest", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] (app c:Std.Http.Request c:HttpServerLeanin.H1.BodyReader) (app c:LeanIn.Runtime.VM (app c:Std.Http.Response c:HttpServerLeanin.StdHandler.ResponseBody)))", default? := none }, { name := "onContinue", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:Std.Http.Request.Head (app c:LeanIn.Runtime.VM c:Bool))", default? := none }, { name := "onFailure", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:IO.Error (app c:LeanIn.Runtime.VM c:Unit))", default? := none }, { name := "onRequestWithLocal", info := "default", typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:LeanIn.Task.Local (forall [a._@._internal._hyg.0 default] (app c:Std.Http.Request c:HttpServerLeanin.H1.BodyReader) (app c:LeanIn.Runtime.VM (app c:Std.Http.Response c:HttpServerLeanin.StdHandler.ResponseBody)))))", default? := none }], result := "c:HttpServerLeanin.StdHandler.Handler" } }], projections := [{ name := "HttpServerLeanin.StdHandler.Handler.onRequest", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Handler", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "(app c:Std.Http.Request c:HttpServerLeanin.H1.BodyReader)", default? := none }], result := "(app c:LeanIn.Runtime.VM (app c:Std.Http.Response c:HttpServerLeanin.StdHandler.ResponseBody))" }, default? := none }, { name := "HttpServerLeanin.StdHandler.Handler.onContinue", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Handler", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "c:Std.Http.Request.Head", default? := none }], result := "(app c:LeanIn.Runtime.VM c:Bool)" }, default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.StdHandler.746052071._hygCtx._hyg.34 default] c:Std.Http.Request.Head (app c:LeanIn.Runtime.VM c:Bool)) (lam [x._@.HttpServerLeanin.StdHandler.746052071._hygCtx._hyg.34 default] c:Std.Http.Request.Head (app (c:Pure.pure @[0,0]) c:LeanIn.Runtime.VM (app (c:Applicative.toPure @[0,0]) c:LeanIn.Runtime.VM (app (c:Monad.toApplicative @[0,0]) c:LeanIn.Runtime.VM (app c:LeanIn.Runtime.VMOf.instMonadOfIntoRaise c:IO.Error c:LeanIn.Runtime.instIntoRaiseError))) c:Bool c:Bool.true)))" }, { name := "HttpServerLeanin.StdHandler.Handler.onFailure", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Handler", default? := none }, { name := "a._@._internal._hyg.0", info := "default", typeExpr := "c:IO.Error", default? := none }], result := "(app c:LeanIn.Runtime.VM c:Unit)" }, default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.StdHandler.746052071._hygCtx._hyg.40 default] c:IO.Error (app c:LeanIn.Runtime.VM c:Unit)) (lam [x._@.HttpServerLeanin.StdHandler.746052071._hygCtx._hyg.40 default] c:IO.Error (app (c:Pure.pure @[0,0]) c:LeanIn.Runtime.VM (app (c:Applicative.toPure @[0,0]) c:LeanIn.Runtime.VM (app (c:Monad.toApplicative @[0,0]) c:LeanIn.Runtime.VM (app c:LeanIn.Runtime.VMOf.instMonadOfIntoRaise c:IO.Error c:LeanIn.Runtime.instIntoRaiseError))) c:Unit c:Unit.unit)))" }, { name := "HttpServerLeanin.StdHandler.Handler.onRequestWithLocal", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Handler", default? := none }], result := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:LeanIn.Task.Local (forall [a._@._internal._hyg.0 default] (app c:Std.Http.Request c:HttpServerLeanin.H1.BodyReader) (app c:LeanIn.Runtime.VM (app c:Std.Http.Response c:HttpServerLeanin.StdHandler.ResponseBody)))))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:LeanIn.Task.Local (forall [a._@._internal._hyg.0 default] (app c:Std.Http.Request c:HttpServerLeanin.H1.BodyReader) (app c:LeanIn.Runtime.VM (app c:Std.Http.Response c:HttpServerLeanin.StdHandler.ResponseBody))))) (app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:LeanIn.Task.Local (forall [a._@._internal._hyg.0 default] (app c:Std.Http.Request c:HttpServerLeanin.H1.BodyReader) (app c:LeanIn.Runtime.VM (app c:Std.Http.Response c:HttpServerLeanin.StdHandler.ResponseBody))))))" }], value? := none },
  { name := "HttpServerLeanin.StdHandler.ResponseBody", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.StdHandler.ResponseBody.bytes", telescope := { binders := [{ name := "data", info := "default", typeExpr := "c:ByteArray", default? := none }], result := "c:HttpServerLeanin.StdHandler.ResponseBody" } }, { name? := some "HttpServerLeanin.StdHandler.ResponseBody.stream", telescope := { binders := [{ name := "length?", info := "default", typeExpr := "(app (c:Option @[0]) c:Nat)", default? := none }, { name := "write", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] (forall [a._@._internal._hyg.0 default] c:ByteArray (app c:LeanIn.Runtime.VM c:Unit)) (app c:LeanIn.Runtime.VM c:Unit))", default? := none }], result := "c:HttpServerLeanin.StdHandler.ResponseBody" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.StdHandler.Config", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.StdHandler.Config.mk", telescope := { binders := [{ name := "limits", info := "default", typeExpr := "c:HttpServerLeanin.H1.Limits", default? := none }, { name := "stallTimeout", info := "default", typeExpr := "c:Std.Time.Millisecond.Offset", default? := none }, { name := "date?", info := "default", typeExpr := "(app (c:Option @[0]) (app c:IO c:Int))", default? := none }, { name := "telemetry?", info := "default", typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)", default? := none }], result := "c:HttpServerLeanin.StdHandler.Config" } }], projections := [{ name := "HttpServerLeanin.StdHandler.Config.limits", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Config", default? := none }], result := "c:HttpServerLeanin.H1.Limits" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.H1.Limits (app c:HttpServerLeanin.H1.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 100) (app c:instOfNatNat (nat 100))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 100) (app c:instOfNatNat (nat 100))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) c:Bool.true))" }, { name := "HttpServerLeanin.StdHandler.Config.stallTimeout", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Config", default? := none }], result := "c:Std.Time.Millisecond.Offset" }, default? := some "(app (c:id @[(succ 0)]) c:Std.Time.Millisecond.Offset (app (c:OfNat.ofNat @[0]) c:Std.Time.Millisecond.Offset (nat 12000) (app c:Std.Time.Millisecond.instOfNatOffset (nat 12000))))" }, { name := "HttpServerLeanin.StdHandler.Config.date?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Config", default? := none }], result := "(app (c:Option @[0]) (app c:IO c:Int))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (app c:IO c:Int)) (app (c:Option.some @[0]) (app c:IO c:Int) (app (c:Bind.bind @[0,0]) c:IO (app (c:Monad.toBind @[0,0]) c:IO (app c:instMonadEIO c:IO.Error)) c:Std.Time.Timestamp c:Int c:Std.Time.Timestamp.now (lam [__do_lift._@.HttpServerLeanin.StdHandler.3081449384._hygCtx._hyg.27.0 default] c:Std.Time.Timestamp (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Int (app c:Std.Time.Internal.UnitVal.val (app (c:OfNat.ofNat @[0]) c:Rat (nat 1) (app c:Rat.instOfNat (nat 1))) (app c:Std.Time.Timestamp.toSecondsSinceUnixEpoch #0)))))))" }, { name := "HttpServerLeanin.StdHandler.Config.telemetry?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.StdHandler.Config", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry) (app (c:Option.none @[0]) c:HttpServerLeanin.ServerTelemetry))" }], value? := none },
  { name := "HttpServerLeanin.Compat.Config", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.Compat.Config.mk", telescope := { binders := [{ name := "limits", info := "default", typeExpr := "c:HttpServerLeanin.H1.Limits", default? := none }, { name := "stallTimeout", info := "default", typeExpr := "c:Std.Time.Millisecond.Offset", default? := none }, { name := "telemetry?", info := "default", typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)", default? := none }], result := "c:HttpServerLeanin.Compat.Config" } }], projections := [{ name := "HttpServerLeanin.Compat.Config.limits", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Compat.Config", default? := none }], result := "c:HttpServerLeanin.H1.Limits" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.H1.Limits (app c:HttpServerLeanin.H1.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 100) (app c:instOfNatNat (nat 100))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 100) (app c:instOfNatNat (nat 100))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) c:Bool.true))" }, { name := "HttpServerLeanin.Compat.Config.stallTimeout", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Compat.Config", default? := none }], result := "c:Std.Time.Millisecond.Offset" }, default? := some "(app (c:id @[(succ 0)]) c:Std.Time.Millisecond.Offset (app (c:OfNat.ofNat @[0]) c:Std.Time.Millisecond.Offset (nat 12000) (app c:Std.Time.Millisecond.instOfNatOffset (nat 12000))))" }, { name := "HttpServerLeanin.Compat.Config.telemetry?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.Compat.Config", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry) (app (c:Option.none @[0]) c:HttpServerLeanin.ServerTelemetry))" }], value? := none },
  { name := "HttpServerLeanin.BufferedHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (forall [a._@._internal._hyg.0 default] #0 (forall [a._@._internal._hyg.0 default] c:Http.Server.Request (app c:LeanIn.Task.EAsync c:IO.Error c:Http.Server.Response))))" },
  { name := "HttpServerLeanin.SharedHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (app c:HttpServerLeanin.BufferedHandler #0))" },
  { name := "HttpServerLeanin.PinnedStreamingHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (forall [a._@._internal._hyg.0 default] #0 (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.PinnedRequest (app c:LeanIn.Runtime.Pinned c:Http.Server.Response))))" },
  { name := "HttpServerLeanin.PinnedHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (app c:HttpServerLeanin.PinnedStreamingHandler #0))" },
  { name := "HttpServerLeanin.PinnedStreamingUpgradeHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }, { name := "Channel", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (lam [Channel default] (sort (succ 0)) (forall [a._@._internal._hyg.0 default] #1 (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.PinnedRequest (app c:LeanIn.Runtime.Pinned (app c:HttpServerLeanin.PinnedHandlerResult #2))))))" },
  { name := "HttpServerLeanin.PinnedUpgradeHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }, { name := "Channel", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (lam [Channel default] (sort (succ 0)) (app c:HttpServerLeanin.PinnedStreamingUpgradeHandler #1 #0)))" },
  { name := "HttpServerLeanin.H2StreamingHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (forall [a._@._internal._hyg.0 default] #0 (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2Request (app c:LeanIn.Task.EAsync c:IO.Error c:Http.Server.Response))))" },
  { name := "HttpServerLeanin.H2Handler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (app c:HttpServerLeanin.H2StreamingHandler #0))" },
  { name := "HttpServerLeanin.PinnedReadControls", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "c:HttpServerLeanin.ReadControls" },
  { name := "HttpServerLeanin.Dispatch.DispatchHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (forall [a._@._internal._hyg.0 default] #0 (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.Dispatch.DispatchRequest (app c:LeanIn.Runtime.Pinned c:Http.Server.Response))))" },
  { name := "HttpServerLeanin.Dispatch.MailboxHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Context default] (sort (succ 0)) (forall [a._@._internal._hyg.0 default] #0 (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.Dispatch.BufferedRequest (app c:LeanIn.Task.EAsync c:IO.Error c:Http.Server.Response))))" },
  { name := "HttpServerLeanin.Dispatch.Mailbox", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "default", typeExpr := "(sort (succ 0))", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [Job default] (sort (succ 0)) (app c:_private.HttpServerLeanin.Dispatch.0.HttpServerLeanin.Dispatch.MailboxSpec.ty c:_private.HttpServerLeanin.Dispatch.0.HttpServerLeanin.Dispatch.mailboxSpec #0))" },
  { name := "HttpServerLeanin.ClientPool", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(app c:Http.Session.Pool c:TransportLeanin.Connection c:TransportLeanin.Error)" },
  { name := "HttpServerLeanin.UpgradeChannel", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "cap", info := "default", typeExpr := "c:Nat", default? := none }], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(lam [cap default] c:Nat (app c:_private.HttpServerLeanin.Server.0.HttpServerLeanin.UpgradeChannel.Spec.ty #0 (app c:_private.HttpServerLeanin.Server.0.HttpServerLeanin.UpgradeChannel.spec #0)))" },
  { name := "HttpServerLeanin.h2InlineResponseBufferLimit", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "c:Nat" }, ctors := [], projections := [], value? := some "(app (c:OfNat.ofNat @[0]) c:Nat (nat 4096) (app c:instOfNatNat (nat 4096)))" },
  { name := "HttpServerLeanin.handoverRefusal?", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "framing", info := "default", typeExpr := "c:Http.Wire.RequestFraming", default? := none }, { name := "response", info := "default", typeExpr := "c:Http.Server.Response", default? := none }], result := "(app (c:Option @[0]) c:HttpServerLeanin.HandoverRefusal)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.StdHandler.headToStock", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "h", info := "default", typeExpr := "c:HttpServerLeanin.H1.RequestHead", default? := none }], result := "(app (c:Except @[0,0]) c:IO.Error c:Std.Http.Request.Head)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Compat.runStockHandlerVm", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "σ", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "inst._@.HttpServerLeanin.Compat.2574868776._hygCtx._hyg.3", info := "instImplicit", typeExpr := "(app c:Std.Http.Server.Handler #0)", default? := none }, { name := "state", info := "default", typeExpr := "#1", default? := none }, { name := "line", info := "default", typeExpr := "c:Std.Http.Request.Head", default? := none }, { name := "body", info := "default", typeExpr := "c:ByteArray", default? := none }], result := "(app c:LeanIn.Runtime.VM (app (c:Prod @[0,0]) c:HttpServerLeanin.H1.ResponseHead c:ByteArray))" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Compat.ofStockVm", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "σ", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "inst._@.HttpServerLeanin.Compat.1167594222._hygCtx._hyg.3", info := "instImplicit", typeExpr := "(app c:Std.Http.Server.Handler #0)", default? := none }, { name := "state", info := "default", typeExpr := "#1", default? := none }], result := "c:HttpServerLeanin.H1.StreamHandler" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.ServerContext.create", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "loop", info := "default", typeExpr := "c:LeanIn.Runtime.Io.CarrierLoop", default? := none }, { name := "executor", info := "default", typeExpr := "(app c:LeanIn.Runtime.Executor #1)", default? := none }, { name := "poolConfig", info := "default", typeExpr := "(app c:Http.Session.Pool.Config c:TransportLeanin.Error)", default? := none }, { name := "config", info := "default", typeExpr := "c:TransportLeanin.Config", default? := none }, { name := "controls", info := "default", typeExpr := "(app c:IO c:TransportLeanin.Controls)", default? := none }], result := "(app c:IO (app c:HttpServerLeanin.ServerContext #5))" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.RequestMailbox.new", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "Context", info := "default", typeExpr := "(sort (succ 0))", default? := none }, { name := "executor", info := "default", typeExpr := "(app c:LeanIn.Runtime.Executor #1)", default? := none }, { name := "handler", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.MailboxHandler #1)", default? := none }, { name := "onHandlerFailure", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:IO.Error (app c:IO c:Unit))", default? := none }, { name := "mailboxes", info := "default", typeExpr := "c:Nat", default? := some "(app (c:OfNat.ofNat @[0]) c:Nat (nat 1) (app c:instOfNatNat (nat 1)))" }, { name := "capacity", info := "default", typeExpr := "c:Nat", default? := some "(app (c:OfNat.ofNat @[0]) c:Nat (nat 64) (app c:instOfNatNat (nat 64)))" }], result := "(app c:IO (app c:HttpServerLeanin.Dispatch.RequestMailbox #5))" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.Mailbox.new", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "default", typeExpr := "(sort (succ 0))", default? := none }, { name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "inst._@.HttpServerLeanin.Dispatch.64347732._hygCtx._hyg.4", info := "instImplicit", typeExpr := "(app c:HttpServerLeanin.Dispatch.MailboxJob #1)", default? := none }, { name := "executor", info := "default", typeExpr := "(app c:LeanIn.Runtime.Executor #1)", default? := none }, { name := "mailboxes", info := "default", typeExpr := "c:Nat", default? := none }, { name := "capacity", info := "default", typeExpr := "c:Nat", default? := none }], result := "(app c:IO (app c:HttpServerLeanin.Dispatch.Mailbox #5))" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.Mailbox.offer", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "m", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.Mailbox #0)", default? := none }, { name := "job", info := "default", typeExpr := "#1", default? := none }], result := "(app c:IO c:HttpServerLeanin.Dispatch.OfferOutcome)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.Mailbox.counts", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "m", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.Mailbox #0)", default? := none }], result := "(app c:IO c:HttpServerLeanin.Dispatch.MailboxCounts)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.Mailbox.waitFor", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "m", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.Mailbox #0)", default? := none }, { name := "predicate", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.Dispatch.MailboxCounts c:Bool)", default? := none }], result := "(app c:IO c:HttpServerLeanin.Dispatch.MailboxCounts)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.Mailbox.shutdown", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "m", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.Mailbox #0)", default? := none }], result := "(app c:IO c:HttpServerLeanin.Dispatch.MailboxCloseReport)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.Dispatch.Mailbox.closeChannels", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "Job", info := "implicit", typeExpr := "(sort (succ 0))", default? := none }, { name := "m", info := "default", typeExpr := "(app c:HttpServerLeanin.Dispatch.Mailbox #0)", default? := none }], result := "(app c:IO c:Unit)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.UpgradeChannel.recv", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "channel", info := "default", typeExpr := "(app c:HttpServerLeanin.UpgradeChannel #0)", default? := none }, { name := "size", info := "default", typeExpr := "c:UInt64", default? := some "(app (c:OfNat.ofNat @[0]) c:UInt64 (nat 65536) (app c:UInt64.instOfNat (nat 65536)))" }], result := "(app c:LeanIn.Runtime.Pinned (app (c:Option @[0]) c:ByteArray))" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.UpgradeChannel.recvWith?", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "channel", info := "default", typeExpr := "(app c:HttpServerLeanin.UpgradeChannel #0)", default? := none }, { name := "controls", info := "default", typeExpr := "c:LeanIn.Runtime.PinnedRecvControls", default? := some "(app c:LeanIn.Runtime.PinnedRecvControls.mk (app (c:OfNat.ofNat @[0]) c:UInt64 (nat 65536) (app c:UInt64.instOfNat (nat 65536))) (app (c:Option.none @[0]) c:Std.Time.Millisecond.Offset) (app (c:Option.none @[0]) (app c:LeanIn.Task.Task c:Unit)))" }], result := "(app c:LeanIn.Runtime.Pinned (app (c:Except @[0,0]) c:LeanIn.Net.Error (app (c:Option @[0]) (app (c:Option @[0]) c:ByteArray))))" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.UpgradeChannel.send", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none }, { name := "channel", info := "default", typeExpr := "(app c:HttpServerLeanin.UpgradeChannel #0)", default? := none }, { name := "bytes", info := "default", typeExpr := "c:ByteArray", default? := none }], result := "(app c:LeanIn.Runtime.Pinned c:Unit)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.H1.Config", kind := "structure", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H1.Config.mk", telescope := { binders := [{ name := "limits", info := "default", typeExpr := "c:HttpServerLeanin.H1.Limits", default? := none }, { name := "stallTimeout", info := "default", typeExpr := "c:Std.Time.Millisecond.Offset", default? := none }, { name := "continuePolicy", info := "default", typeExpr := "c:HttpServerLeanin.H1.ContinuePolicy", default? := none }, { name := "headRefusal?", info := "default", typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.HeadRefusal (app c:IO c:Unit)))", default? := none }], result := "c:HttpServerLeanin.H1.Config" } }], projections := [{ name := "HttpServerLeanin.H1.Config.limits", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H1.Config", default? := none }], result := "c:HttpServerLeanin.H1.Limits" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.H1.Limits (app c:HttpServerLeanin.H1.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 100) (app c:instOfNatNat (nat 100))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 100) (app c:instOfNatNat (nat 100))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) c:Bool.true))" }, { name := "HttpServerLeanin.H1.Config.stallTimeout", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H1.Config", default? := none }], result := "c:Std.Time.Millisecond.Offset" }, default? := some "(app (c:id @[(succ 0)]) c:Std.Time.Millisecond.Offset (app (c:OfNat.ofNat @[0]) c:Std.Time.Millisecond.Offset (nat 12000) (app c:Std.Time.Millisecond.instOfNatOffset (nat 12000))))" }, { name := "HttpServerLeanin.H1.Config.continuePolicy", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H1.Config", default? := none }], result := "c:HttpServerLeanin.H1.ContinuePolicy" }, default? := some "(app (c:id @[(succ 0)]) c:HttpServerLeanin.H1.ContinuePolicy c:HttpServerLeanin.H1.ContinuePolicy.automatic)" }, { name := "HttpServerLeanin.H1.Config.headRefusal?", info := "default", telescope := { binders := [{ name := "self", info := "default", typeExpr := "c:HttpServerLeanin.H1.Config", default? := none }], result := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.HeadRefusal (app c:IO c:Unit)))" }, default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.HeadRefusal (app c:IO c:Unit))) (app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.HeadRefusal (app c:IO c:Unit))))" }], value? := none },
  { name := "HttpServerLeanin.H1.HeadRefusal", kind := "inductive", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [{ name? := some "HttpServerLeanin.H1.HeadRefusal.malformed", telescope := { binders := [], result := "c:HttpServerLeanin.H1.HeadRefusal" } }, { name? := some "HttpServerLeanin.H1.HeadRefusal.headersTooLarge", telescope := { binders := [], result := "c:HttpServerLeanin.H1.HeadRefusal" } }, { name? := some "HttpServerLeanin.H1.HeadRefusal.bodyTooLarge", telescope := { binders := [], result := "c:HttpServerLeanin.H1.HeadRefusal" } }], projections := [], value? := none },
  { name := "HttpServerLeanin.H1.LocalStreamHandler", kind := "abbrev", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [], result := "(sort (succ 0))" }, ctors := [], projections := [], value? := some "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.RequestHead (forall [a._@._internal._hyg.0 default] c:LeanIn.Task.Local (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.BodyReader (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.ResponseWriter (app c:LeanIn.Runtime.VM c:Unit)))))" },
  { name := "HttpServerLeanin.H1.serveConnWithLocal", kind := "def", levels := 0, numParams := 0, numIndices := 0, telescope := { binders := [{ name := "config", info := "default", typeExpr := "c:HttpServerLeanin.H1.Config", default? := none }, { name := "clock", info := "default", typeExpr := "c:LeanIn.Runtime.Clock", default? := none }, { name := "conn", info := "default", typeExpr := "c:LeanIn.Runtime.Conn", default? := none }, { name := "localFor", info := "default", typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H1.RequestHead (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))", default? := none }, { name := "handler", info := "default", typeExpr := "c:HttpServerLeanin.H1.LocalStreamHandler", default? := none }], result := "(app c:LeanIn.Task.EAsync c:IO.Error c:Unit)" }, ctors := [], projections := [], value? := none },
  { name := "HttpServerLeanin.ServerStart",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.ServerStart.mk",
                telescope := { binders := [{ name := "requestId",
                                             info := "default",
                                             typeExpr := "c:Nat",
                                             default? := none },
                                           { name := "parseRefusal",
                                             info := "default",
                                             typeExpr := "c:Bool",
                                             default? := none },
                                           { name := "method",
                                             info := "default",
                                             typeExpr := "(app (c:Option @[0]) c:Http.Method)",
                                             default? := none },
                                           { name := "routeTemplate",
                                             info := "default",
                                             typeExpr := "(app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)",
                                             default? := none },
                                           { name := "headers",
                                             info := "default",
                                             typeExpr := "(app (c:Array @[0]) (app (c:Prod @[0,0]) c:String c:String))",
                                             default? := none }],
                               result := "c:HttpServerLeanin.ServerStart" } }],
    projections := [{ name := "HttpServerLeanin.ServerStart.requestId",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "c:Nat" },
                      default? := none },
                    { name := "HttpServerLeanin.ServerStart.parseRefusal",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "c:Bool" },
                      default? := none },
                    { name := "HttpServerLeanin.ServerStart.method",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "(app (c:Option @[0]) c:Http.Method)" },
                      default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Http.Method) (app (c:Option.none @[0]) c:Http.Method))" },
                    { name := "HttpServerLeanin.ServerStart.routeTemplate",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "(app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)" },
                      default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate) (app (c:Option.none @[0]) c:Http.Telemetry.RouteTemplate))" },
                    { name := "HttpServerLeanin.ServerStart.headers",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "(app (c:Array @[0]) (app (c:Prod @[0,0]) c:String c:String))" },
                      default? := some "(app (c:id @[(succ 0)]) (app (c:Array @[0]) (app (c:Prod @[0,0]) c:String c:String)) (app (c:List.toArray @[0]) (app (c:Prod @[0,0]) c:String c:String) (app (c:List.nil @[0]) (app (c:Prod @[0,0]) c:String c:String))))" }],
    value? := none },
  { name := "HttpServerLeanin.ServerComplete",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.ServerComplete.mk",
                telescope := { binders := [{ name := "start",
                                             info := "default",
                                             typeExpr := "c:HttpServerLeanin.ServerStart",
                                             default? := none },
                                           { name := "lifecycle",
                                             info := "default",
                                             typeExpr := "c:Http.Telemetry.ServerLifecycle",
                                             default? := none }],
                               result := "c:HttpServerLeanin.ServerComplete" } }],
    projections := [{ name := "HttpServerLeanin.ServerComplete.start",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerComplete",
                                                   default? := none }],
                                     result := "c:HttpServerLeanin.ServerStart" },
                      default? := none },
                    { name := "HttpServerLeanin.ServerComplete.lifecycle",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerComplete",
                                                   default? := none }],
                                     result := "c:Http.Telemetry.ServerLifecycle" },
                      default? := none }],
    value? := none },
  { name := "HttpServerLeanin.ServerTelemetry",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.ServerTelemetry.mk",
                telescope := { binders := [{ name := "observer",
                                             info := "default",
                                             typeExpr := "c:Http.Telemetry.Observer",
                                             default? := none },
                                           { name := "routeTemplate",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:Http.H1.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate))",
                                             default? := none },
                                           { name := "onStart",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.ServerStart (app c:IO c:Unit))",
                                             default? := none },
                                           { name := "onComplete",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.ServerComplete (app c:IO c:Unit))",
                                             default? := none },
                                           { name := "localContext",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.ServerStart (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))",
                                             default? := none },
                                           { name := "nowMs",
                                             info := "default",
                                             typeExpr := "(app c:IO c:Nat)",
                                             default? := none }],
                               result := "c:HttpServerLeanin.ServerTelemetry" } }],
    projections := [{ name := "HttpServerLeanin.ServerTelemetry.observer",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerTelemetry",
                                                   default? := none }],
                                     result := "c:Http.Telemetry.Observer" },
                      default? := some "(app (c:id @[(succ 0)]) c:Http.Telemetry.Observer (app c:Http.Telemetry.Observer.mk (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.51 default] c:Http.Telemetry.HopContext (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.53 default] c:Http.Request (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) (app (c:Array @[0]) c:Http.Header) (app (c:List.toArray @[0]) c:Http.Header (app (c:List.nil @[0]) c:Http.Header))))) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.64 default] c:Http.Telemetry.AttemptContext (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.66 default] c:Http.Request (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) (app (c:Array @[0]) c:Http.Header) (app (c:List.toArray @[0]) c:Http.Header (app (c:List.nil @[0]) c:Http.Header))))) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.77 default] c:Http.Telemetry.ClientStart (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.85 default] c:Http.Telemetry.AttemptObservation (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.93 default] c:Http.Telemetry.PayloadObservation (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.101 default] c:Http.Telemetry.RetryObservation (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.109 default] c:Http.Telemetry.RedirectObservation (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.117 default] c:Http.Telemetry.ClientLifecycle (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)) (lam [x._@.Http.Telemetry.2165596117._hygCtx._hyg.125 default] c:Http.Telemetry.ServerLifecycle (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit))))" },
                    { name := "HttpServerLeanin.ServerTelemetry.routeTemplate",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:Http.H1.RequestHead",
                                                   default? := none }],
                                     result := "(app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.34 default] c:Http.H1.RequestHead (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)) (lam [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.34 default] c:Http.H1.RequestHead (app (c:Option.none @[0]) c:Http.Telemetry.RouteTemplate)))" },
                    { name := "HttpServerLeanin.ServerTelemetry.onStart",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "(app c:IO c:Unit)" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.39 default] c:HttpServerLeanin.ServerStart (app c:IO c:Unit)) (lam [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.39 default] c:HttpServerLeanin.ServerStart (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)))" },
                    { name := "HttpServerLeanin.ServerTelemetry.onComplete",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerComplete",
                                                   default? := none }],
                                     result := "(app c:IO c:Unit)" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.47 default] c:HttpServerLeanin.ServerComplete (app c:IO c:Unit)) (lam [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.47 default] c:HttpServerLeanin.ServerComplete (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)))" },
                    { name := "HttpServerLeanin.ServerTelemetry.localContext",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerStart",
                                                   default? := none }],
                                     result := "(app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.55 default] c:HttpServerLeanin.ServerStart (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))) (lam [x._@.HttpServerLeanin.Dispatch.1500657849._hygCtx._hyg.55 default] c:HttpServerLeanin.ServerStart (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) (app (c:Option @[0]) c:LeanIn.Task.Local) (app (c:Option.none @[0]) c:LeanIn.Task.Local))))" },
                    { name := "HttpServerLeanin.ServerTelemetry.nowMs",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.ServerTelemetry",
                                                   default? := none }],
                                     result := "(app c:IO c:Nat)" },
                      default? := some "(app (c:id @[(succ 0)]) (app c:EIO c:IO.Error c:Nat) (app (c:liftM @[0,0,0]) c:BaseIO (app c:EIO c:IO.Error) (app (c:instMonadLiftTOfMonadLift @[0,0,0,0]) c:BaseIO c:BaseIO (app c:EIO c:IO.Error) (app c:instMonadLiftBaseIOEIO c:IO.Error) (app (c:instMonadLiftT @[0,0]) c:BaseIO)) c:Nat c:IO.monoMsNow))" }],
    value? := none },
  { name := "HttpServerLeanin.H2ServerStart",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.H2ServerStart.mk",
                telescope := { binders := [{ name := "streamId",
                                             info := "default",
                                             typeExpr := "c:UInt32",
                                             default? := none },
                                           { name := "parseRefusal",
                                             info := "default",
                                             typeExpr := "c:Bool",
                                             default? := none },
                                           { name := "method?",
                                             info := "default",
                                             typeExpr := "(app (c:Option @[0]) c:Http.Method)",
                                             default? := none },
                                           { name := "routeTemplate?",
                                             info := "default",
                                             typeExpr := "(app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)",
                                             default? := none },
                                           { name := "headers",
                                             info := "default",
                                             typeExpr := "(app (c:Array @[0]) (app (c:Prod @[0,0]) c:String c:String))",
                                             default? := none }],
                               result := "c:HttpServerLeanin.H2ServerStart" } }],
    projections := [{ name := "HttpServerLeanin.H2ServerStart.streamId",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "c:UInt32" },
                      default? := none },
                    { name := "HttpServerLeanin.H2ServerStart.parseRefusal",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "c:Bool" },
                      default? := none },
                    { name := "HttpServerLeanin.H2ServerStart.method?",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "(app (c:Option @[0]) c:Http.Method)" },
                      default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Http.Method) (app (c:Option.none @[0]) c:Http.Method))" },
                    { name := "HttpServerLeanin.H2ServerStart.routeTemplate?",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "(app (c:Option @[0]) c:Http.Telemetry.RouteTemplate)" },
                      default? := some "(app (c:id @[(succ 0)]) (app (c:Option @[0]) c:Http.Telemetry.RouteTemplate) (app (c:Option.none @[0]) c:Http.Telemetry.RouteTemplate))" },
                    { name := "HttpServerLeanin.H2ServerStart.headers",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "(app (c:Array @[0]) (app (c:Prod @[0,0]) c:String c:String))" },
                      default? := some "(app (c:id @[(succ 0)]) (app (c:Array @[0]) (app (c:Prod @[0,0]) c:String c:String)) (app (c:List.toArray @[0]) (app (c:Prod @[0,0]) c:String c:String) (app (c:List.nil @[0]) (app (c:Prod @[0,0]) c:String c:String))))" }],
    value? := none },
  { name := "HttpServerLeanin.H2ServerComplete",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.H2ServerComplete.mk",
                telescope := { binders := [{ name := "start",
                                             info := "default",
                                             typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                             default? := none },
                                           { name := "lifecycle",
                                             info := "default",
                                             typeExpr := "c:Http.Telemetry.ServerLifecycle",
                                             default? := none }],
                               result := "c:HttpServerLeanin.H2ServerComplete" } }],
    projections := [{ name := "HttpServerLeanin.H2ServerComplete.start",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerComplete",
                                                   default? := none }],
                                     result := "c:HttpServerLeanin.H2ServerStart" },
                      default? := none },
                    { name := "HttpServerLeanin.H2ServerComplete.lifecycle",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerComplete",
                                                   default? := none }],
                                     result := "c:Http.Telemetry.ServerLifecycle" },
                      default? := none }],
    value? := none },
  { name := "HttpServerLeanin.H2ServerTelemetry",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.H2ServerTelemetry.mk",
                telescope := { binders := [{ name := "onStart",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2ServerStart (app c:IO c:Unit))",
                                             default? := none },
                                           { name := "onComplete",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2ServerComplete (app c:IO c:Unit))",
                                             default? := none },
                                           { name := "localContext",
                                             info := "default",
                                             typeExpr := "(forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.H2ServerStart (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local)))",
                                             default? := none }],
                               result := "c:HttpServerLeanin.H2ServerTelemetry" } }],
    projections := [{ name := "HttpServerLeanin.H2ServerTelemetry.onStart",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "(app c:IO c:Unit)" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.H2.3540783221._hygCtx._hyg.20 default] c:HttpServerLeanin.H2ServerStart (app c:IO c:Unit)) (lam [x._@.HttpServerLeanin.H2.3540783221._hygCtx._hyg.20 default] c:HttpServerLeanin.H2ServerStart (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)))" },
                    { name := "HttpServerLeanin.H2ServerTelemetry.onComplete",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerComplete",
                                                   default? := none }],
                                     result := "(app c:IO c:Unit)" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.H2.3540783221._hygCtx._hyg.28 default] c:HttpServerLeanin.H2ServerComplete (app c:IO c:Unit)) (lam [x._@.HttpServerLeanin.H2.3540783221._hygCtx._hyg.28 default] c:HttpServerLeanin.H2ServerComplete (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)))" },
                    { name := "HttpServerLeanin.H2ServerTelemetry.localContext",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerTelemetry",
                                                   default? := none },
                                                 { name := "a._@._internal._hyg.0",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.H2ServerStart",
                                                   default? := none }],
                                     result := "(app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))" },
                      default? := some "(app (c:id @[(succ 0)]) (forall [x._@.HttpServerLeanin.H2.3540783221._hygCtx._hyg.36 default] c:HttpServerLeanin.H2ServerStart (app c:IO (app (c:Option @[0]) c:LeanIn.Task.Local))) (lam [x._@.HttpServerLeanin.H2.3540783221._hygCtx._hyg.36 default] c:HttpServerLeanin.H2ServerStart (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) (app (c:Option @[0]) c:LeanIn.Task.Local) (app (c:Option.none @[0]) c:LeanIn.Task.Local))))" }],
    value? := none },
  { name := "HttpServerLeanin.Admission.ConnectionFacts",
    kind := "structure",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [], result := "(sort (succ 0))" },
    ctors := [{ name? := some "HttpServerLeanin.Admission.ConnectionFacts.mk",
                telescope := { binders := [{ name := "path",
                                             info := "default",
                                             typeExpr := "c:ByteArray",
                                             default? := none },
                                           { name := "peerCredentials",
                                             info := "default",
                                             typeExpr := "c:LeanIn.Net.Unix.PeerCredentials",
                                             default? := none }],
                               result := "c:HttpServerLeanin.Admission.ConnectionFacts" } }],
    projections := [{ name := "HttpServerLeanin.Admission.ConnectionFacts.path",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.Admission.ConnectionFacts",
                                                   default? := none }],
                                     result := "c:ByteArray" },
                      default? := none },
                    { name := "HttpServerLeanin.Admission.ConnectionFacts.peerCredentials",
                      info := "default",
                      telescope := { binders := [{ name := "self",
                                                   info := "default",
                                                   typeExpr := "c:HttpServerLeanin.Admission.ConnectionFacts",
                                                   default? := none }],
                                     result := "c:LeanIn.Net.Unix.PeerCredentials" },
                      default? := none }],
    value? := none },
  { name := "HttpServerLeanin.Admission.peerCredentialsError",
    kind := "def",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [{ name := "a._@._internal._hyg.0",
                                 info := "default",
                                 typeExpr := "c:LeanIn.Net.Unix.PeerCredentialsError",
                                 default? := none }],
                   result := "c:IO.Error" },
    ctors := [],
    projections := [],
    value? := none },
  { name := "HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix",
    kind := "def",
    levels := 0,
    numParams := 0,
    numIndices := 0,
    telescope := { binders := [{ name := "cap", info := "implicit", typeExpr := "c:Nat", default? := none },
                               { name := "Context", info := "implicit", typeExpr := "(sort (succ 0))", default? := none },
                               { name := "loop",
                                 info := "default",
                                 typeExpr := "c:LeanIn.Runtime.Io.CarrierLoop",
                                 default? := none },
                               { name := "executor",
                                 info := "default",
                                 typeExpr := "(app c:LeanIn.Runtime.Executor #2)",
                                 default? := none },
                               { name := "handlerContext", info := "default", typeExpr := "#2", default? := none },
                               { name := "path", info := "default", typeExpr := "c:ByteArray", default? := none },
                               { name := "handler",
                                 info := "default",
                                 typeExpr := "(app c:HttpServerLeanin.PinnedResponsePlanHandler #4)",
                                 default? := none },
                               { name := "requestLimits",
                                 info := "default",
                                 typeExpr := "c:HttpServerLeanin.RequestLimits",
                                 default? := some "(app c:HttpServerLeanin.RequestLimits.mk (app c:Http.Wire.Limits.maxHeadBytes (app c:Http.Wire.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 128) (app c:instOfNatNat (nat 128))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))))) (app c:Http.Wire.Limits.maxHeaderFields (app c:Http.Wire.Limits.mk (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 128) (app c:instOfNatNat (nat 128))) (app (c:OfNat.ofNat @[0]) c:Nat (nat 1048576) (app c:instOfNatNat (nat 1048576))))) (app (c:Option.none @[0]) c:Nat))" },
                               { name := "count?",
                                 info := "default",
                                 typeExpr := "(app (c:Option @[0]) c:Nat)",
                                 default? := some "(app (c:Option.none @[0]) c:Nat)" },
                               { name := "announce",
                                 info := "default",
                                 typeExpr := "(forall [a._@._internal._hyg.0 default] c:ByteArray (forall [a._@._internal._hyg.0 default] c:LeanIn.Runtime.ListenerRoute (app c:IO c:Unit)))",
                                 default? := some "(lam [x._@.HttpServerLeanin.Server.179221943._hygCtx._hyg.33 default] c:ByteArray (lam [x._@.HttpServerLeanin.Server.179221943._hygCtx._hyg.35 default] c:LeanIn.Runtime.ListenerRoute (app (c:Pure.pure @[0,0]) c:IO (app (c:Applicative.toPure @[0,0]) c:IO (app (c:Monad.toApplicative @[0,0]) c:IO (app c:instMonadEIO c:IO.Error))) c:Unit c:Unit.unit)))" },
                               { name := "onBodyFailure",
                                 info := "default",
                                 typeExpr := "(forall [a._@._internal._hyg.0 default] c:IO.Error (app c:IO c:Unit))",
                                 default? := none },
                               { name := "onAccepted?",
                                 info := "default",
                                 typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] (app (c:Option @[0]) c:Nat) (app c:IO c:Unit)))",
                                 default? := some "(app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] (app (c:Option @[0]) c:Nat) (app c:IO c:Unit)))" },
                               { name := "readControls",
                                 info := "default",
                                 typeExpr := "c:HttpServerLeanin.ReadControls",
                                 default? := some "(app c:HttpServerLeanin.ReadControls.mk (app (c:Option.none @[0]) c:LeanIn.Runtime.Clock) (app (c:Option.none @[0]) (app c:LeanIn.Task.Task c:Unit)) (app (c:Option.none @[0]) c:Std.Time.Millisecond.Offset))" },
                               { name := "autoContinue",
                                 info := "default",
                                 typeExpr := "c:Bool",
                                 default? := some "c:Bool.true" },
                               { name := "connectionContext?",
                                 info := "default",
                                 typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.Admission.ConnectionFacts (forall [a._@._internal._hyg.0 default] #13 (app c:IO #14))))",
                                 default? := some "(app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:HttpServerLeanin.Admission.ConnectionFacts (forall [a._@._internal._hyg.0 default] #13 (app c:IO #14))))" },
                               { name := "onConnectionFailure",
                                 info := "default",
                                 typeExpr := "(forall [a._@._internal._hyg.0 default] c:IO.Error (app c:IO c:Unit))",
                                 default? := none },
                               { name := "telemetry?",
                                 info := "default",
                                 typeExpr := "(app (c:Option @[0]) c:HttpServerLeanin.ServerTelemetry)",
                                 default? := some "(app (c:Option.none @[0]) c:HttpServerLeanin.ServerTelemetry)" },
                               { name := "credentialReader?",
                                 info := "default",
                                 typeExpr := "(app (c:Option @[0]) (forall [a._@._internal._hyg.0 default] c:LeanIn.Runtime.PinnedConn (app c:LeanIn.Runtime.Pinned (app (c:Except @[0,0]) c:LeanIn.Net.Unix.PeerCredentialsError c:LeanIn.Net.Unix.PeerCredentials))))",
                                 default? := some "(app (c:Option.none @[0]) (forall [a._@._internal._hyg.0 default] c:LeanIn.Runtime.PinnedConn (app c:LeanIn.Runtime.Pinned (app (c:Except @[0,0]) c:LeanIn.Net.Unix.PeerCredentialsError c:LeanIn.Net.Unix.PeerCredentials))))" }],
                   result := "(app c:IO (app (c:Except @[0,0]) c:LeanIn.Runtime.PinnedServeFailure c:Unit))" },
    ctors := [],
    projections := [],
    value? := none }
]

private def descriptorFor (name : String) : Option ShapeDesc :=
  publicShapeDescriptors.find? fun descriptor => descriptor.name == name

private def mutatedReadControlFieldType : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.ReadControls" |>.map fun descriptor =>
    { descriptor with ctors := updateAt descriptor.ctors 0 fun ctor => { ctor with telescope := { ctor.telescope with binders := updateAt ctor.telescope.binders 0 fun binder => { binder with typeExpr := binder.typeExpr ++ "-mutated" } } } }

private def mutatedReadControlCtorBinderInfo : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.ReadControls" |>.map fun descriptor =>
    { descriptor with ctors := updateAt descriptor.ctors 0 fun ctor => { ctor with telescope := { ctor.telescope with binders := updateAt ctor.telescope.binders 0 fun binder => { binder with info := "implicit" } } } }

private def mutatedPinnedHandlerResultCtorFieldType : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.PinnedHandlerResult" |>.map fun descriptor =>
    { descriptor with ctors := updateAt descriptor.ctors 0 fun ctor => { ctor with telescope := { ctor.telescope with binders := updateAt ctor.telescope.binders 1 fun binder => { binder with typeExpr := binder.typeExpr ++ "-mutated" } } } }

private def mutatedRequestLimitsProjectionDefault : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.RequestLimits" |>.map fun descriptor =>
    { descriptor with projections := updateAt descriptor.projections 2 fun projection => { projection with default? := none } }

private def mutatedUpgradeRecvBinderDefault : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.UpgradeChannel.recv" |>.map fun descriptor =>
    { descriptor with telescope := { descriptor.telescope with binders := updateAt descriptor.telescope.binders 2 fun binder => { binder with default? := none } } }

private def mutatedReadControlProjectionName : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.ReadControls" |>.map fun descriptor =>
    { descriptor with projections := updateAt descriptor.projections 0 fun projection => { projection with name := projection.name ++ "-renamed" } }

private def mutatedReadControlDropProjection : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.ReadControls" |>.map fun descriptor =>
    { descriptor with projections := dropLastOne descriptor.projections }

private def mutatedPinnedHandlerResultCtorName : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.PinnedHandlerResult" |>.map fun descriptor =>
    { descriptor with ctors := updateAt descriptor.ctors 0 fun ctor => { ctor with name? := some "HttpServerLeanin.PinnedHandlerResult.renamed" } }

private def mutatedPinnedHandlerResultDropCtor : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.PinnedHandlerResult" |>.map fun descriptor =>
    { descriptor with ctors := dropLastOne descriptor.ctors }

private def mutatedH2InlineResponseBufferLimitValue : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.h2InlineResponseBufferLimit" |>.map fun descriptor =>
    { descriptor with value? := some "(nat 4095)" }

private def mutatedConnectionFactsCtorPathType : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.Admission.ConnectionFacts" |>.map fun descriptor =>
    { descriptor with ctors := updateAt descriptor.ctors 0 fun ctor =>
        { ctor with telescope := { ctor.telescope with
            binders := updateAt ctor.telescope.binders 0 fun binder =>
              { binder with typeExpr := binder.typeExpr ++ "-mutated" } } } }

private def mutatedUnixRouteConnectionContextDefault : Option ShapeDesc :=
  descriptorFor "HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix" |>.map fun descriptor =>
    { descriptor with telescope := { descriptor.telescope with
        binders := descriptor.telescope.binders.map fun binder =>
          if binder.name == "connectionContext?" then { binder with default? := none }
          else binder } }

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
      -- API1/API2 deprecation: every legacy alias is deprecated, every canonical name is not,
      -- and an unchanged public name is a non-deprecated negative control.
      let unchangedRequestLimits := nameOf "HttpServerLeanin.RequestLimits"
      let _ ← report state
        "API1.D0 unchanged public name reports not deprecated: HttpServerLeanin.RequestLimits"
        ((env.find? unchangedRequestLimits).isSome &&
          !(Lean.Linter.isDeprecated env unchangedRequestLimits))
        "unchanged public name missing or unexpectedly deprecated"
      for ((canonical, old), index) in routePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        let _ ← report state
          s!"API1.D{index + 1} legacy route alias is deprecated: {old}"
          (Lean.Linter.isDeprecated env oldName)
          s!"not deprecated: {old} (canonical alias {canonical})"
        let canonicalNotDeprecated :=
          (env.find? canonicalName).isSome &&
            !(Lean.Linter.isDeprecated env canonicalName)
        let canonicalDetail :=
          if (env.find? canonicalName).isNone then
            s!"canonical name missing: {canonical} (alias partner {old})"
          else
            s!"unexpectedly deprecated: {canonical} (alias partner {old})"
        let _ ← report state
          s!"API1.N{index + 1} canonical route name is not deprecated: {canonical}"
          canonicalNotDeprecated canonicalDetail
      for ((canonical, old, _arity), index) in typePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        let _ ← report state
          s!"API2.D{index + 1} legacy handler/control alias is deprecated: {old}"
          (Lean.Linter.isDeprecated env oldName)
          s!"not deprecated: {old} (canonical alias {canonical})"
        let canonicalNotDeprecated :=
          (env.find? canonicalName).isSome &&
            !(Lean.Linter.isDeprecated env canonicalName)
        let canonicalDetail :=
          if (env.find? canonicalName).isNone then
            s!"canonical name missing: {canonical} (alias partner {old})"
          else
            s!"unexpectedly deprecated: {canonical} (alias partner {old})"
        let _ ← report state
          s!"API2.N{index + 1} canonical handler/control name is not deprecated: {canonical}"
          canonicalNotDeprecated canonicalDetail
      -- Full definitional alias equivalence over instantiated telescopes and applied expressions.
      for ((canonical, old), index) in routePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        if (env.find? canonicalName).isSome && (env.find? oldName).isSome then
          match ← compareAliasDefinitional env canonicalName oldName false with
          | .ok () =>
              let _ ← report state
                s!"API1.E{index + 1} canonical route definitionally equals legacy alias: {canonical}"
                true
              pure ()
          | .error detail =>
              let _ ← report state
                s!"API1.E{index + 1} canonical route definitionally equals legacy alias: {canonical}"
                false
                s!"{detail} (comparing {canonical} with {old})"
              pure ()
        else
          let _ ← report state
            s!"API1.E{index + 1} canonical route definitionally equals legacy alias: {canonical}"
            false
            s!"missing constant in pair {canonical} / {old}"
      for ((canonical, old, _arity), index) in typePairs.zipIdx do
        let canonicalName := nameOf canonical
        let oldName := nameOf old
        if (env.find? canonicalName).isSome && (env.find? oldName).isSome then
          match ← compareAliasDefinitional env canonicalName oldName true with
          | .ok () =>
              let _ ← report state
                s!"API2.E{index + 1} canonical type definitionally equals legacy alias: {canonical}"
                true
              pure ()
          | .error detail =>
              let _ ← report state
                s!"API2.E{index + 1} canonical type definitionally equals legacy alias: {canonical}"
                false
                s!"{detail} (comparing {canonical} with {old})"
              pure ()
        else
          let _ ← report state
            s!"API2.E{index + 1} canonical type definitionally equals legacy alias: {canonical}"
            false
            s!"missing constant in pair {canonical} / {old}"
      let mismatchResult ← compareAliasDefinitional env
        (nameOf "HttpServerLeanin.SharedHandler")
        (nameOf "HttpServerLeanin.PinnedHandler") true
      let mismatchOk := match mismatchResult with
        | .error detail => !detail.isEmpty
        | .ok () => false
      let mismatchDetail := match mismatchResult with
        | .error detail => detail
        | .ok () =>
            "comparator accepted distinct declarations HttpServerLeanin.SharedHandler and HttpServerLeanin.PinnedHandler"
      let _ ← report state
        "API1.C0 alias-equivalence comparator rejects a mismatched pair"
        mismatchOk mismatchDetail
      -- API4: public shapes match literal descriptors.
      for (descriptor, index) in publicShapeDescriptors.zipIdx do
        match validateShape env descriptor with
        | .ok () =>
            let _ ← report state
              s!"API4.S{index + 1} public shape matches descriptor: {descriptor.name}"
              true
            pure ()
        | .error detail =>
            let _ ← report state
              s!"API4.S{index + 1} public shape matches descriptor: {descriptor.name}"
              false detail
            pure ()
      match validateNoPublicEliminators env "HttpServerLeanin.Dispatch.Mailbox" with
      | .ok () =>
          let _ ← report state
            "API4.M1 Mailbox exposes no public constructor, projection or eliminator" true
          pure ()
      | .error detail =>
          let _ ← report state
            "API4.M1 Mailbox exposes no public constructor, projection or eliminator"
            false detail
          pure ()
      match validateNoPublicEliminators env "HttpServerLeanin.UpgradeChannel" with
      | .ok () =>
          let _ ← report state
            "API4.U1 UpgradeChannel exposes no public constructor, projection or eliminator" true
          pure ()
      | .error detail =>
          let _ ← report state
            "API4.U1 UpgradeChannel exposes no public constructor, projection or eliminator"
            false detail
          pure ()
      -- Same-run shape-validator controls: clean descriptors pass and mutated descriptors fail
      -- at the intended detail.
      match descriptorFor "HttpServerLeanin.ReadControls" with
      | none =>
          let _ ← report state "API4.C0 clean shape descriptor validates" false
            "descriptor not found in literal list"
          pure ()
      | some descriptor =>
          match validateShape env descriptor with
          | .ok () =>
              let _ ← report state "API4.C0 clean shape descriptor validates" true
              pure ()
          | .error detail =>
              let _ ← report state "API4.C0 clean shape descriptor validates" false detail
              pure ()
      let checkMutation (label : String) (descriptor? : Option ShapeDesc)
          (fragment : String) : IO Unit := do
        match descriptor? with
        | none =>
            let _ ← report state label false "mutated descriptor not found in literal list"
            pure ()
        | some descriptor =>
            match validateShape env descriptor with
            | .ok () =>
                let _ ← report state label false "validator accepted mutated descriptor"
                pure ()
            | .error detail =>
                let ok := detail.contains fragment
                let reportDetail :=
                  if ok then "" else s!"expected detail containing '{fragment}', found '{detail}'"
                let _ ← report state label ok reportDetail
                pure ()
      checkMutation "API4.C1 mutated field type descriptor rejected"
        mutatedReadControlFieldType "binder type mismatch at clock?"
      checkMutation "API4.C2 mutated constructor binder info descriptor rejected"
        mutatedReadControlCtorBinderInfo "binder info mismatch at clock?"
      checkMutation "API4.C3 mutated constructor field type descriptor rejected"
        mutatedPinnedHandlerResultCtorFieldType
        "constructor HttpServerLeanin.PinnedHandlerResult.response binder type mismatch at response"
      checkMutation "API4.C4 mutated structure field default descriptor rejected"
        mutatedRequestLimitsProjectionDefault
        "projection default mismatch at HttpServerLeanin.RequestLimits.maxBodyBytes"
      checkMutation "API4.C5 mutated binder default descriptor rejected"
        mutatedUpgradeRecvBinderDefault "binder default mismatch at size"
      checkMutation "API4.C6 changed projection descriptor rejected"
        mutatedReadControlProjectionName "projection name mismatch at position 0"
      checkMutation "API4.C7 missing projection descriptor rejected"
        mutatedReadControlDropProjection "projection count mismatch for HttpServerLeanin.ReadControls"
      checkMutation "API4.C8 changed constructor name descriptor rejected"
        mutatedPinnedHandlerResultCtorName
        "constructor name mismatch at constructor index 0"
      checkMutation "API4.C9 missing constructor descriptor rejected"
        mutatedPinnedHandlerResultDropCtor
        "constructor count mismatch for HttpServerLeanin.PinnedHandlerResult"
      checkMutation "API4.C10 mutated constant value descriptor rejected"
        mutatedH2InlineResponseBufferLimitValue
        "constant value mismatch for HttpServerLeanin.h2InlineResponseBufferLimit"
      checkMutation "API4.C11 mutated ConnectionFacts constructor path binder type rejected"
        mutatedConnectionFactsCtorPathType
        "constructor HttpServerLeanin.Admission.ConnectionFacts.mk binder type mismatch at path"
      checkMutation "API4.C12 removed Unix route connectionContext? default rejected"
        mutatedUnixRouteConnectionContextDefault
        "type binder default mismatch at connectionContext?"
      -- API5: the Unix-domain sibling route and admission surface, read from the module
      -- environment without a static contract-side reference to the new names.
      let unixPublicNames := [
        ("HttpServerLeanin.serveH1SinglePinnedStreamingSinkUnix",
          "public Unix route entry exists"),
        ("HttpServerLeanin.Admission.ConnectionFacts",
          "public admission facts structure exists"),
        ("HttpServerLeanin.Admission.peerCredentialsError",
          "public typed credential error mapping exists")]
      for ((full, description), index) in unixPublicNames.zipIdx do
        let _ ← report state s!"API5.N{index + 1} {description}: {full}"
          ((env.find? (nameOf full)).isSome) s!"public name missing: {full}"
      let unixControl :=
        (env.find? (nameOf "HttpServerLeanin.serveH1SinglePinnedStreamingSink")).isSome
      let _ ← report state
        "API5.C0 existing sink route name detector control: HttpServerLeanin.serveH1SinglePinnedStreamingSink"
        unixControl "existing control name missing"
      let summary ← state.get
      IO.println s!"http-server-leanin route-matrix API contract: {summary.passed} passed, {summary.failed} failed"
      pure (if summary.failed == 0 then 0 else 1)

end RouteMatrixApiContract

unsafe def main : IO UInt32 :=
  RouteMatrixApiContract.run
