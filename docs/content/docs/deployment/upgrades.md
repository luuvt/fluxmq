---
title: Upgrades & Data Format
description: How FluxMQ records its on-disk layout and what that means for upgrades and rollbacks
---

# Upgrades & Data Format

FluxMQ writes a `FORMAT` file into `storage.badger_dir`. It names the layout of
everything under that directory, including the queue log in `queue/`:

```
fluxmq-data-format 2
```

## At startup

| `FORMAT` says           | What the broker does                                                                 |
| ----------------------- | ------------------------------------------------------------------------------------ |
| missing                 | Opens the data, migrating an older layout if it finds one, then writes the file.     |
| older than this release | Migrates while opening the queue log, then rewrites the file.                        |
| this release's layout   | Opens normally.                                                                      |
| newer than this release | Exits before touching the data, logging the layout it found and the one it supports. |
| unreadable              | Exits. Fix or remove the file by hand only if you know which layout the data has.    |

The file is written after the queue log has opened, so an interrupted
migration runs again on the next start.

## Layout history

| Layout | Introduced by          | Change                                                                                                     | Reversible |
| ------ | ---------------------- | ---------------------------------------------------------------------------------------------------------- | ---------- |
| 1      | —                      | Queues in `queue/queues/<name>`, consumer groups in `queue/consumers/<queue>/<group>`.                     | —          |
| 2      | `83b95a737`            | One encoded directory per queue in `queue/queue-logs/`, per group in `queue/consumer-groups/`.             | No         |

Builds older than the `FORMAT` check do not read the file. Running one of them
on layout 2 data starts without error but no longer sees the migrated queues.
Roll back across a one-way change only by restoring a backup taken before the
upgrade.

## Rules for layout changes

- Bump `dataformat.Current` with every change an older release cannot read,
  and add a row to the table above.
- Migrate forward when the store opens, idempotently, so a crash mid-migration
  resumes.
- If the change cannot be undone by a downgrade command, mark it one-way here
  and in the release notes, and back up `storage.badger_dir` before upgrading.

## Kubernetes: back up before a one-way upgrade

A StatefulSet can take the backup itself, while the broker is stopped, with
an init container on the same volume. It copies the data only while it is
still in the old layout, so restarts after the upgrade keep the first copy
and a retry after a rollback takes a fresh one. Set `MARK` to a path that
exists only in the new layout (for layout 2, `data/queue/queue-logs`):

```yaml
initContainers:
  - name: backup-before-upgrade
    image: alpine:3.22
    env:
      - name: MARK
        value: /var/lib/fluxmq/data/queue/queue-logs
    command: ["/bin/sh", "-c"]
    args:
      - |
        set -e
        D=/var/lib/fluxmq/data; B=/var/lib/fluxmq/backup-before-upgrade
        if [ -e "$MARK" ]; then echo "already migrated, keeping $B"; exit 0; fi
        rm -rf "$B"; mkdir -p "$B"
        [ -d "$D" ] && cp -a "$D" "$B/data"
        date -u +%FT%TZ > "$B/DONE"
    volumeMounts:
      - name: data
        mountPath: /var/lib/fluxmq
```

The volume needs room for a second copy of the data. To roll back, run the
reverse step before the older release starts: move the migrated `data/`
aside and copy `backup-before-upgrade/data` back, refusing to start if
`DONE` is missing. `tests/chaos/initdata/` has both steps as scripts, and
`tests/chaos/upgrade-rollback.sh` exercises them across a rolling upgrade
and rollback. Remove the init container and the backup once a rollback is
no longer wanted.
