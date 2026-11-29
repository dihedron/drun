# drun: fixes from the 2026-11-29 code audit

Version 0.2.0 (2026-11-29): A-1 revised, the stress and lab checks.
Version 0.1.0, approved by the user on 2026-11-29 ("proceed to fix these
findings"), released in v0.3.0. The revision of A-1 (the gate checks the
header's server ID only) was chosen by the user on 2026-11-29.

A whole-repo audit found the defects below. Each fix is small and keeps
the specification's contracts; the numbers are the audit's.

## Fixes

| # | Defect | Fix | Test |
| :- | :--- | :--- | :--- |
| A-1 | The Raft gate maps addresses to IDs from a map that only grows; followers learn new members only at start. A member added at a removed member's address is refused by stale followers as an impersonation (SEC-2), so it can never win an election. | v0.3.0: resolve an address from the live Raft configuration. Not enough: the stress test below found that a node catching up replays old configurations, in which the leader's address was a removed member's, and refuses the leader. **Revised:** the gate checks the request's server ID against the certificate (SEC-2) and not the header's address; dialling resolves the address from the latest configuration, or the configured voters while there is none. The address map, the peer observer and its goroutine go. | `TestResolveFollowsTheConfiguration`, `TestGateIgnoresTheAddress`; `TestStressAddressReuse` (below). |
| A-2 | A planned stop (hold) during the takeover delay leaves the new incarnation's epoch committed but never released: the next leader waits the takeover delay again (FR-12, FR-13). | Commit `Release` for that epoch before holding. | `TestHoldDuringTakeoverDelayReleases`. |
| A-3 | `pluginSession.serve` waits for in-flight host requests before cancelling their context: a request blocked on it keeps `Done` open after the plugin is gone (FW-11 candidate). | Cancel first, then wait. | `TestSessionEndsWithBlockedRequest`. |
| A-4 | Every TLS handshake and dial on the cluster port reads the recorded peer identities under the FSM's lock, which `Apply` and `Restore` hold for a whole store batch or snapshot install: new Raft connections wait for them. | The FSM keeps its peers in an atomic copy-on-write map; `Peers()` takes no lock. | `TestPeersDoNotWaitForApply`. |
| A-5 | `store show` asks each member for its digest within the call's whole deadline: one unreachable member uses it all, and the command returns nothing. `member show` bounds each member with `checkTimeout`. | The same per-member bound in `StoreShow`. | (two lines, the pattern of `health`) |
| A-7 | `Node.TransferLeadership` and the remove-self branch of `Node.Remove` are used only by tests, and skip the release of the runnables (an unplanned handover). | Deleted; the tests use raft directly. | existing membership test |
| A-8 | Hand-written `contains` and newline search; `Resume` only wraps `resume`. | `slices.Contains`, `bytes.IndexByte`, one `Resume`. | existing tests |

## Threat model

* **T-A-1 (A-1):** a request in another server's name is refused as
  before: the certificate binds the header's server ID. A certified voter
  can put a wrong address in its header; the receivers then believe the
  leader is elsewhere, and forwarded admin calls go to the server at that
  address, which must present its own identity (the dial checks it): a
  misdirection by a member that can already vote and lead, no
  impersonation. A dialling node pairs an address with the ID of one
  configuration, so it never expects one server's identity at another's
  address.
* **T-A-2 (A-2):** releasing an epoch that never ran cannot let two
  incarnations act: no runnable was started for it.
* **T-A-4 (A-4):** the peers map is replaced whole under the FSM's write
  lock; readers see the old or the new map, never a partial one.

## Stress and lab checks

The audit's conditions also run under random faults:

| # | Where | Check |
| :- | :--- | :--- |
| A-1 | `make stress` and `make soak`: `TestStressAddressReuse` (`internal/raftnode`), real TLS transport and gate | each round removes a follower, adds a member of a new ID at its address and transfers leadership to it; the nodes keep the first configuration's voters, stale after the first round. On the v0.3.0 gate it failed at round 0 or 14; on the revised gate, 389 rounds in 2 minutes |
| A-2 | `make stress` and `make soak`: `TestStress` (`internal/supervisor`), a fault of its own | isolate the leader; while its successor waits out the takeover delay with a new epoch, hold the runnable: the epoch must end up released. Without the fix: a violation within 15 s |
| A-4 | `TestStress`, throughout | every node's peers are read every 5 ms; a read longer than 100 ms is a violation |
| A-5 | the lab's chaos campaign: `isolate-leader` | while the old leader is cut off, `store show` on the new leader must answer within 15 s (`store-show-cut`, a liveness failure otherwise) |
| A-3 | the lab's chaos campaign | a stop that waits on a blocked request is slow: `restart-stop` and the `slow-stop` evidence (FW-11) |
