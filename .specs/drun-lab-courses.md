# drun: the lab built by sidereal courses

**Status:** proposed 2026-12-23, for review. Requirements: `drun-lab.md` (the lab and `lab.sh`). References: veho's and ligo's labs, which made the same move first (veho and ligo `.specs/*-lab-courses.md`); the LXD plugin (sidereal `.specs/sidereal-lxd-plugin.md`).

## 1. Purpose and scope

`lab.sh up` built the lab with `lxc` commands and shell run in the containers through `lxc exec`. It now runs sidereal courses: a course says what the lab is, applies only the differences and shows them as diffs, and a second `up` changes nothing. The lab is also a test of sidereal: where a step needs something sidereal or its LXD plugin lacks, they get it, not a workaround in the course.

The courses cover three layers:

1. **The host's LXD:** the storage pool, the network, the project and the VM `lxd`, through the LXD plugin on the local socket.
2. **The inner LXD, in the VM:** the three region bridges and profiles and the containers `pg-b`, `drun-a1` … `drun-c1` and the spare `drun-x`, through the LXD plugin over HTTPS (a client certificate the inner LXD trusts, its server certificate pinned).
3. **The servers, in the containers:** PostgreSQL and the drun nodes, over SSH as `deploy` with the VM as jump host.

**Stays in shell:** `lab.sh` as the interface, and every action on a lab that exists: the WAN (`wan`, `cut`, applied again by `start` and `reset`), `node`, `profile`, `drun`, `binary`, `pg`, `ssh`, `status`. The chaos campaign drives those, often to break the lab on purpose. The PKI, the password of the database, the SSH key and the inner LXD's client certificate are made by `lab.sh` into `.state`, since courses see no randomness; the courses read them as files or `secret("file:...")`.

## 2. Decisions

| Decision | Choice | Why |
| --- | --- | --- |
| Tool | sidereal 0.3.0 or later and its LXD plugin 0.1.4, pinned by hash in `test/lab/sidereal.lock` | As ligo's lab |
| Project | `test/lab/` (`sidereal.yaml`, `sidereal.lock`), courses in `courses/`, the text they render in `templates/` | As veho's and ligo's |
| Settings | `lab.sh` passes those of `lab.env` as parameters; `courses/settings.star` declares them with the same defaults | `lab.env` and `lab.local.env` stay the only place to change the lab |
| Tags | `owner = "user.drun-lab"` on the host's LXD; none inside | The inner LXD belongs to the lab VM |
| The inner LXD's listener | `core.https_address` on the VM's lab address, port `LAB_INNER_LXD_PORT` (8400) | Reachable from the host only |
| Baseline | A snapshot `baseline` of each inner container, taken stopped, instead of one of the lab VM | In a `dir` pool a snapshot and a restore of the VM copy its whole disk |
| Pool on the host | `LAB_STORAGE_SOURCE` names the pool's directory; on this host a dataset of the ZFS pool of `/data` (`LAB_STORAGE_DRIVER=zfs`, `data/drun-lab`), through `lab.local.env`; `size` goes only to a pool in a loop file | The host's root file system is nearly full |
| Packages | `file.download` of the release's two `.deb` on each node, checked against the SHA-256 of the release's checksums file (read with `http.get`), then installed when the version differs | As `release_fetch`, without a cache on the controller |
| Secrets | The database password through `secret_env` (`pg.sh`) and `file.content(secret_data = ...)` (the DSN) | No password in events or on a command line |

## 3. The courses

| Course | Does | Replaces |
| --- | --- | --- |
| `up.star` | Layer 1, the inner LXD's bootstrap (preseed, trust, listener), the regions, the NAT of the regions, `pg-b` with PostgreSQL and the database `drun`, the nodes with the release, their certificates, DSN and `drun.yaml`; `drun` enabled and started on the voters | `lxd_up`, `lxd_vm_up`, `pg_up`, `nodes_up` |
| `snapshot.star` | Each inner container stopped and its `baseline` replaced; a baseline of the VM from before removed | `cmd_snapshot` |
| `reset.star` | Each inner container stopped and restored | `cmd_reset` |
| `start.star`, `stop.star` | The VM and the containers started (with the settings' size) or stopped | new commands |
| `down.star` | The VM, the project, the network and the pool absent; only with `-p destroy=` the project's name | `cmd_down`, `lxd_down` |

## 4. Requirements

- **R1.** `lab.sh up` on a host without the lab builds it: five voters with a leader, the spare idle, the WAN applied.
- **R2.** A second `lab.sh up` reports no change.
- **R3.** `down` without `-p destroy=` the project's name removes nothing; with it, only tagged objects of the host's LXD.
- **R4.** No password or key appears in a course's output, its events or the logbook.
- **R5.** `snapshot` and `reset` return the containers, not the VM's disk; the WAN is applied again after both.
- **R6.** The chaos campaign runs on the lab as before.

## 5. Threat model

| Threat | Mitigation | Residual risk |
| --- | --- | --- |
| A course removes something of the host's that is not the lab's | The outer endpoint changes and deletes only objects tagged `user.drun-lab=yes`; `down.star` needs the project's name | A tag is a config key anyone with access to LXD can set |
| The inner LXD's listener is reached by someone else | It listens on the host-local lab subnet and trusts only the courses' certificate; the plugin pins its server certificate | Anyone with this host's account can read `.state` |
| The database password leaks | `secret_env` and `secret_data`; `pg.sh` passes it to `psql` on stdin and keeps only its SHA-256 as a marker | The lab's PostgreSQL is a test server |
| A package is replaced | `file.download` checks the SHA-256 from the release's checksums, fetched over HTTPS | The same trust in GitHub's TLS as before; the checksums' signature is not checked, as before |
| SSH accepts a host it should not | Host keys come from the instances through LXD's API | The LXD API is the root of trust, as `lxc exec` was |

## 6. What the rebuild changed in sidereal

Nothing: the gaps that veho's and ligo's rebuilds found were already fixed (sidereal 0.3.1, LXD plugin 0.1.4).
