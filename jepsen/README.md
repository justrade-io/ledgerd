# LEDGERD Jepsen

Distributed-systems verification for LEDGERD using [Jepsen](https://jepsen.io).
This is a standalone Leiningen project; it is not part of the Gradle build.

Milestone 3 / Sprint 5 (J1) is a no-nemesis smoke test: Jepsen workers credit a
single account through the real Aeron cluster and a conservation checker confirms
the history is well-formed and value is conserved. Sprint 6 (J2) adds network
partitions: a partition that splits the cluster must force a leader change
without losing an acknowledged command or applying one twice. Sprint 7 (J3) adds
process crashes (SIGKILL then restart, recovering from the archive and snapshot)
and pauses (SIGSTOP/SIGCONT, simulating a long GC). Clock and disk nemeses arrive
in J4 (see `docs/ROADMAP.md`).

## How it works

- `ledgerd.db` installs and runs one LEDGERD node per DB node from the launcher
  distribution, over SSH, and waits for `/healthz`. Nodes run with lowered
  election and heartbeat timeouts (the launcher M6 knobs) so failover is fast
  enough for a nemesis cycle.
- `ledgerd.client` drives the real `write-client` over Java interop. Each worker
  owns a WriteClient with a unique `clientId`. The credit workload runs in raw
  single-shot mode so an unacknowledged command surfaces as indeterminate
  (`:info`); the transfer workload runs in retrying mode, where per-client dedup
  makes each command apply exactly once, so the final balance snapshot is
  reliable.
- `ledgerd.checker` asserts value conservation: a bounded check on the credit
  counter, and an exact engine-wide balance sum for the transfer workload.

## Workloads

Select with `--workload` (default `credit`).

- `credit` (J1-J4): every worker credits a single account; a bounded checker
  confirms the final balance lies within `[sum(:ok), sum(:ok) + sum(:info)]`, so
  no acknowledged credit is lost and none is applied twice across induced faults.
- `transfer`: funds `--accounts` accounts with `--seed` each (engine total
  `accounts * seed`), then moves value between them with atomic `TRANSFER`
  commands. Transfers conserve the total whatever their outcome, so after the
  load stops and faults heal an active settle phase drains the in-flight retries
  and a final balance snapshot must sum to exactly the funded total - no
  tolerance window. The snapshot needs no separate read path: a `CREDIT` of 0 is
  a committed no-op whose ack returns the account's post-apply balance in
  consensus-log order, a linearizable balance read. Flags: `--accounts`
  (default 100), `--seed` (1000), `--max-transfer` (100), `--settle` seconds
  (20).

Keep `--concurrency` at or below 5: Aeron Cluster defaults to a 10-session
limit, and the headroom avoids transient session rejections.

## Prerequisites

- A Jepsen control node (this machine) with Leiningen and a JDK.
- A set of DB nodes reachable over SSH, each with a JDK on `PATH`, `curl`, and
  `iptables` (`iptables` is only needed once partition nemeses land). Jepsen
  needs root on the DB nodes for process and (later) network control.
- The LEDGERD artifacts built from the repository root:

  ```bash
  ./gradlew :launcher:distTar :write-client:jar :protocol:jar
  ```

  `ledgerd.db` uploads `launcher/build/distributions/launcher.tar` to each node;
  `project.clj` puts the write-client and protocol jars on the classpath.

## Running

From this directory, with a nodes file listing the DB hostnames (one per line):

```bash
lein run test \
  --nodes-file nodes.txt \
  --username root \
  --ssh-private-key ~/.ssh/id_rsa \
  --workload transfer \
  --concurrency 5 \
  --time-limit 300 \
  --nemesis partition
```

`--nemesis` accepts `none`, `partition`, `kill`, `pause`, `clock`, `corrupt`, or
`all`. Crash, pause, and clock faults require root on the DB nodes; partitions
additionally require `iptables`; `corrupt` flips bytes in a node's newest
snapshot recording and expects LEDGERD to reject it by checksum on recovery.

A nightly GitHub Actions workflow (`.github/workflows/jepsen-nightly.yml`) builds
the artifacts and compiles this harness against the real client jars on a
schedule, so the Clojure harness stays valid. The full fault run needs
provisioned DB nodes and is triggered manually (workflow_dispatch) or run from
here per the steps above.

Results, histories, and the checker report are written under `store/`. Launch
the built-in web viewer with:

```bash
lein run serve
```
