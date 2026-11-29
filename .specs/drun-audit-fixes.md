# drun: fixes from the 2026-11-29 code audit

Version 0.1.0, approved by the user on 2026-11-29 ("proceed to fix these
findings"), for release v0.3.0.

A whole-repo audit found the defects below. Each fix is small and keeps
the specification's contracts; the numbers are the audit's.

## Fixes

| # | Defect | Fix | Test |
| :- | :--- | :--- | :--- |
| A-1 | The Raft gate maps addresses to IDs from a map that only grows; followers learn new members only at start. A member added at a removed member's address is refused by stale followers as an impersonation (SEC-2), so it can never win an election. | Resolve an address from the live Raft configuration; the configured voters only while the node knows no configuration (a wiped node, §SEC-2). The address map, the peer observer and its goroutine go. | `TestResolveFollowsTheConfiguration`: remove a voter, add a new ID at its address; a follower that never restarted resolves the address to the new ID. |
| A-2 | A planned stop (hold) during the takeover delay leaves the new incarnation's epoch committed but never released: the next leader waits the takeover delay again (FR-12, FR-13). | Commit `Release` for that epoch before holding. | `TestHoldDuringTakeoverDelayReleases`. |
| A-3 | `pluginSession.serve` waits for in-flight host requests before cancelling their context: a request blocked on it keeps `Done` open after the plugin is gone (FW-11 candidate). | Cancel first, then wait. | `TestSessionEndsWithBlockedRequest`. |
| A-4 | Every TLS handshake and dial on the cluster port reads the recorded peer identities under the FSM's lock, which `Apply` and `Restore` hold for a whole store batch or snapshot install: new Raft connections wait for them. | The FSM keeps its peers in an atomic copy-on-write map; `Peers()` takes no lock. | `TestPeersDoNotWaitForApply`. |
| A-5 | `store show` asks each member for its digest within the call's whole deadline: one unreachable member uses it all, and the command returns nothing. `member show` bounds each member with `checkTimeout`. | The same per-member bound in `StoreShow`. | (two lines, the pattern of `health`) |
| A-7 | `Node.TransferLeadership` and the remove-self branch of `Node.Remove` are used only by tests, and skip the release of the runnables (an unplanned handover). | Deleted; the tests use raft directly. | existing membership test |
| A-8 | Hand-written `contains` and newline search; `Resume` only wraps `resume`. | `slices.Contains`, `bytes.IndexByte`, one `Resume`. | existing tests |

## Threat model

* **T-A-1 (A-1):** resolving from the live configuration must not let a
  peer claim another's address: an address held by a server in the
  configuration still resolves to that server only, and a request in its
  name from another certificate is refused as before. An address no
  server holds still passes (the v0.2.1 decision), and the certificate
  still binds the request's ID.
* **T-A-2 (A-2):** releasing an epoch that never ran cannot let two
  incarnations act: no runnable was started for it.
* **T-A-4 (A-4):** the peers map is replaced whole under the FSM's write
  lock; readers see the old or the new map, never a partial one.
