import Http.Engine
import Http.Value

namespace TransportLeanin

inductive ReadSignal where
  | bytes (bytes : ByteArray)
  | peerClosed
  | deadline
  | cancelled

def ReadSignal.toEngineInput : ReadSignal → Http.Engine.Input
  | .bytes payload => .received payload
  | .peerClosed => .endOfInput
  | .deadline => .deadline
  | .cancelled => .cancel

theorem ReadSignal.endOfInput_iff_peerClosed (signal : ReadSignal) :
    signal.toEngineInput = Http.Engine.Input.endOfInput ↔
      signal = .peerClosed := by
  cases signal <;> simp [ReadSignal.toEngineInput]

def visiblePieces (actions : Array Http.Engine.Action) : List Http.StreamPiece :=
  actions.toList.filterMap fun action =>
    match action with
    | .bodyChunk payload => some (.data payload)
    | .trailers fields => some (.trailers fields)
    | _ => none

theorem visiblePieces_append (left right : Array Http.Engine.Action) :
    visiblePieces (left ++ right) =
      visiblePieces left ++ visiblePieces right := by
  simp [visiblePieces]

example :
    ReadSignal.peerClosed.toEngineInput = Http.Engine.Input.endOfInput ∧
    ReadSignal.cancelled.toEngineInput = Http.Engine.Input.cancel ∧
    visiblePieces #[.bodyChunk (ByteArray.mk #[0x41]), .trailers #[]] =
      [.data (ByteArray.mk #[0x41]), .trailers #[]] := by
  exact ⟨rfl, rfl, rfl⟩

#print axioms ReadSignal.endOfInput_iff_peerClosed
#print axioms visiblePieces_append

end TransportLeanin
