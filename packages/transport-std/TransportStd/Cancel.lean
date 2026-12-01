/-
  A one-shot cancellation handle an exchange can park its reads against.

  `Std.Async` cancels a parked socket read only through a selector race:
  `TCP.Socket.Client.recvSelector` is the one operation a deadline or cancellation selector can win.
  This module provides the cancellation side of that race as a value a caller owns: `new` makes a
  handle, `signal` fires it once, and `selector` is the `Std.Async` selector an exchange adds to its
  parked read. A second `signal` is a no-op, so the handle has one observable edge no matter how
  many callers signal it.

  The handle carries no timer and no thread: it is a flag plus the waiters currently parked on it.
  Signalling from another thread or task is safe.
-/
import Std.Async

namespace TransportStd

/-- The token's shared state: the one edge, the waiters parked on it, and the next registration id.
Every transition is one `IO.Ref.modifyGet`, so a registration and the flag it observes are read
together. -/
private structure CancelState where
  signalled : Bool := false
  registered : Array (Nat × Std.Async.Waiter Unit) := #[]
  nextId : Nat := 0

/-- A one-shot cancellation signal. The state is private: a caller fires the handle with `signal`
and the adapter observes it through `selector`, so the two sides cannot disagree about whether
cancellation happened. -/
structure Cancel where
  private mk ::
  private state : IO.Ref CancelState

namespace Cancel

open Std.Async

/-- A fresh, unsignalled handle. -/
def new : IO Cancel := do
  let state ← IO.mkRef ({} : CancelState)
  pure { state }

/-- Signal cancellation. The first call sets the edge and drains the registered waiters, then races
each one; every later call does nothing, so the handle has one edge. -/
def signal (cancel : Cancel) : IO Unit := do
  let waiters : Array (Nat × Waiter Unit) ← cancel.state.modifyGet fun s =>
    if s.signalled then
      (#[], s)
    else
      (s.registered, { s with signalled := true, registered := #[] })
  for (_, waiter) in waiters do
    let lose := return ()
    let win promise := promise.resolve (.ok ())
    waiter.race lose win

/-- Whether this handle has been signalled. This is the check an exchange makes at a phase boundary
where it cannot park a read, such as before connecting or between parked reads; it observes the
same state the selector does. -/
def signalled? (cancel : Cancel) : IO Bool :=
  return (← cancel.state.get).signalled

/-- The selector an exchange races against its parked read. `tryFn` reports an already-fired signal
without waiting; `registerFn` parks the waiter on the handle, and `signal` races it, so a signal
that arrives while a read is parked wakes it without polling. `unregisterFn` withdraws this
selector's registrations: a read won by the peer or the deadline leaves no waiter on the handle for
a later signal to wake, and a signal never fabricates a wake for a read that already won. Each call
makes a selector with its own registration set, so several exchanges can park on one handle. -/
def selector (cancel : Cancel) : IO (Selector Unit) := do
  let registered ← IO.mkRef (#[] : Array Nat)
  return {
    tryFn := do
      if ← cancel.signalled? then return some () else return none
    registerFn := fun waiter => do
      -- Add the waiter and read the edge in one step, so an already-fired signal is never lost.
      let (signalled, id) ← cancel.state.modifyGet fun s =>
        let id := s.nextId
        ((s.signalled, id),
         { s with nextId := id + 1, registered := s.registered.push (id, waiter) })
      registered.modify fun ids => ids.push id
      if signalled then
        let lose := return ()
        let win promise := promise.resolve (.ok ())
        waiter.race lose win
    unregisterFn := do
      let ids ← registered.modifyGet fun ids => (ids, #[])
      if !ids.isEmpty then
        cancel.state.modify fun s =>
          { s with registered := s.registered.filter fun (id, _) => !ids.contains id } }

end Cancel

end TransportStd
