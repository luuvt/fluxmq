# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# Init step before starting the older release again: puts back the backup
# taken by backup.sh if the data was migrated, keeping the migrated copy.
set -e
D=/tmp/fluxmq/data
B=/tmp/fluxmq/backup-before-upgrade
MARK=${MARK:-$D/queue/queue-logs}
if [ ! -e "$MARK" ]; then
	echo "data in the old layout, nothing to restore"
	exit 0
fi
if [ ! -e "$B/DONE" ]; then
	echo "no backup at $B: refusing to start the older release on migrated data"
	exit 1
fi
T=/tmp/fluxmq/data.migrated-$(date -u +%Y%m%dT%H%M%SZ)
mv "$D" "$T"
if [ -d "$B/data" ]; then cp -a "$B/data" "$D"; fi
echo "restored backup from $(cat "$B/DONE"); migrated data kept at $T"
