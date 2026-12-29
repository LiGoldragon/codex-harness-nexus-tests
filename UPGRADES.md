# Upgrades

## 0.7.0 — qualify the Codex Harness pair on Flow 1.10.5

The tests use the public and meta contracts of the same packaged Nexus
that they start. They follow the runtime to Flow 1.10.5 (`af54f9b`) and
use the current `signal-flow::FlowId`. The store fixture and its 0.6.1
writer are historical and unchanged. The pair tests start their own
processes with temporary sockets and stores.

The independent public-socket scenario greets the packaged Nexus directly
with the matching wire contract, sends a session-start Report and expects
Reported, then opens Subscribe and checks that its first frame contains
the session just reported. The rollout scenario also verifies the
subsequent streamed changes. No fixtures or tests are rewritten in this
repin.

On the same synthetic 0.7.0 working store that the exact 0.8.2 pair
had refused for an unsupported hook name, the exact 0.7.0 pair
reopened the archive without restoring it from a copy. Its readout
matched the original, including the unsupported name and capacity
256. The old open and shutdown changed the working archive again.
This one result does not change the rollback procedure: keep and
return from the separately sealed closed 0.7.0 store.
