# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# Init step before starting a release that migrates the data layout one way.
# Copies the data while it is still in the old layout; MARK is a path that
# exists only in the new layout. A retry after a rollback takes a fresh copy.
set -e
D=/tmp/fluxmq/data
B=/tmp/fluxmq/backup-before-upgrade
MARK=${MARK:-$D/queue/queue-logs}
if [ -e "$MARK" ]; then
	echo "data already in the new layout, keeping backup ($(cat "$B/DONE" 2>/dev/null || echo none))"
	exit 0
fi
rm -rf "$B"
mkdir -p "$B"
[ -d "$D" ] && cp -a "$D" "$B/data"
date -u +%FT%TZ >"$B/DONE"
du -sh "$B"
