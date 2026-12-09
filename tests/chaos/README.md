# Chaos tests

Scripts that run a three-node cluster in Docker, restart or replace nodes
while publishers and stream consumers run, and check that no confirmed
message is lost. They need Docker with Compose, Go, `curl` and `python3`,
and take 10–25 minutes each, so they run by hand or nightly on a test host
(below), not in CI.

| Script                                   | What it does                                                                                     | Fails when                                                                 |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| `rolling-upgrade.sh OLD NEW [out]`       | Replaces node3, node2, node1 from OLD to NEW keeping data, with traffic running throughout.     | a confirmed message is missing at any consumer; panic/ERROR on a node      |
| `node-restart.sh IMAGE [cycles] [out]`   | Stops and starts node3 (graceful, 10s) `cycles` times; both consumers sit on node3.              | a confirmed message is missing; panic/ERROR                                |
| `upgrade-rollback.sh OLD NEW [out]`      | Upgrade with backup, rollback with restore, restart, upgrade again (`initdata/` steps).          | a phase misses its batch or gets an older batch again; panic/ERROR         |

`upgrade-rollback.sh` only means something when OLD and NEW use different
data layouts: with the same layout no backup is taken and the restore step
fails by design. Run it across a layout change, for example 0af40d6 (layout
1) and any later build.

Each script prints one line per consumer and ends with `RESULT PASS` or
`RESULT FAIL` (exit status 1). Duplicates are reported but do not fail a
run: redelivery around a restart is expected today.

Traffic uses two stream queues from `config/node*.yaml`: `events`, kept per
node, and `replication`, replicated through Raft to all three nodes. Both are
streams on purpose: consumers run in auto-commit mode, and a classic queue
redelivers every unacknowledged message after a reconnect. Earlier runs of
these tests on an auto-created classic `replication` queue counted that
redelivery as duplicates. Publishers wait for a publisher confirm
per message and redial after a failure; only confirmed messages are
expected.

The cluster is the `fluxmq-chaos` Compose project on 172.27.0.0/24 with AMQP
on host ports 51672–53672 and the admin API on 51072–53072. `make chaos` builds the
current tree as `CHAOS_IMAGE` and runs `node-restart.sh`; with
`CHAOS_OLD=<image>` it also runs the two upgrade scripts. By hand:

```sh
docker build -f deployments/docker/Dockerfile -t fluxmq-broker:new .
tests/chaos/node-restart.sh fluxmq-broker:new 8
tests/chaos/rolling-upgrade.sh fluxmq-broker:old fluxmq-broker:new
```

`fqtest/` is the publisher/consumer they use; the scripts build it into
`.bin/`. Output goes to `out/<script>/`.

## Nightly runs

`nightly.sh` fetches a ref (default `origin/main`), builds it, runs
`node-restart.sh` and, with `CHAOS_OLD` set to the image in production,
`rolling-upgrade.sh`. It skips a commit that already passed and a night when a
chaos cluster is already up, and keeps results under
`~/chaos-nightly/results/` (`LAST`, `history.tsv`, one directory per run).
Settings are environment variables listed at the top of the script.

It runs from cron on a dedicated test host rather than on a GitHub runner: a
self-hosted runner on a public repository would run code from pull requests.

```cron
0 1 * * * PATH=/usr/local/go/bin:/usr/bin:/bin CHAOS_REPO=https://github.com/<owner>/fluxmq.git CHAOS_OLD=fluxmq-broker:<prod> $HOME/chaos-nightly/src/tests/chaos/nightly.sh >>$HOME/chaos-nightly/cron.log 2>&1
```

Before tagging a release, check the commit on that host:

```sh
tests/chaos/passed.sh <commit>
```
