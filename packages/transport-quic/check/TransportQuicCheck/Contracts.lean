import TransportQuicCheck
import TransportQuicCheck.Contracts.Baseline
import TransportQuicCheck.Contracts.Extended
import TransportQuicCheck.Contracts.Congestion

/-!
# Public-API behavior groups

`Contracts.groups` collects the loopback TransportQuic behavior groups in order; the registry
order is the executable's `--list-groups` order.
-/

namespace TransportQuicCheck
namespace Contracts

def groups : List CheckGroup :=
  [ Baseline.connectGroup, Baseline.requestGroup ] ++ Extended.groups ++ [ Congestion.group ]

end Contracts
end TransportQuicCheck
