#!/bin/bash
# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# upgrade-rollback.sh <OLD image> <NEW image> [outdir]
#
# On-disk upgrade and rollback, one node at a time, with the init steps in
# initdata/ run between stop and start (as a Kubernetes initContainer would):
#   r1 OLD; backup + upgrade -> r2 NEW; restore + rollback -> r3 OLD;
#   restart OLD (restore is a no-op) -> r4; upgrade again -> r5 NEW.
# Each phase starts consumers, publishes 300 confirmed messages per queue and
# waits until consumers go idle.
# Pass: every phase gets all of its own batch and no older batch again, no
# panic/ERROR. MARK (default data/queue/queue-logs) names a path that exists
# only in NEW's layout.
source "$(dirname "$0")/lib.sh"
OLD=${1:?OLD image}; NEW=${2:?NEW image}; O=${3:-$CHAOS_DIR/out/upgrade-rollback}
MARK=${MARK:-/tmp/fluxmq/data/queue/queue-logs}
rm -rf "$O"; mkdir -p "$O"; build_fqtest

init() {
	docker run --rm -e MARK="$MARK" -v "${PROJECT}_d$1:/tmp/fluxmq" -v "$CHAOS_DIR/initdata/$2:/s.sh:ro" \
		alpine:latest sh /s.sh 2>&1 | sed "s/^/  node$1 $2: /"
	return "${PIPESTATUS[0]}"
}

# swap <image> <init script>: stop, run the init step, start on image; node3 first.
swap() {
	for n in 3 2 1; do
		docker stop -t 30 "$(container "$n")" >/dev/null
		init "$n" "$2" || fail "node$n $2 failed"
		replace_node "$n" "$1"; sleep 15
	done
}

phase() {
	local p=$1 s=$2 c
	log "phase $p (seq from $s)"
	for c in "1 events jA A" "2 events jB B" "1 replication rR1 R1" "3 replication rR3 R3"; do
		set -- $c
		sub "$1" "$2" "$3" "${p}_$4" "$O" -idle 20s
	done
	sleep 6
	"$FQTEST" pub -addr "$(amqp_addr 1)" -topic '$queue/events/group/create' -n 300 -start "$s" -interval 10ms -confirm -tag e -q >"$O/${p}_pub_e.txt" 2>&1 &
	"$FQTEST" pub -addr "$(amqp_addr 2)" -topic '$queue/replication/group/create' -n 300 -start "$s" -interval 10ms -confirm -tag r -q >"$O/${p}_pub_r.txt" 2>&1 &
	wait
	for _ in $(seq 60); do pgrep -f "[f]qtest sub -addr 127.0.0.1:5[123]672" >/dev/null || break; sleep 2; done
	stop_subs
	grep -h PUB "$O/${p}"_pub_*.txt
	for c in A:e B:e R1:r R3:r; do
		"$CHAOS_DIR/check.py" "$O/${p}_pub_${c#*:}.txt" "$O/${p}_${c%:*}.jsonl" --start "$s" --no-older || FAILED=1
	done
}

down; up "$OLD" || exit 1; sleep 8
phase r1-old 1
log "backup + upgrade"; swap "$NEW" backup.sh; phase r2-new 301
log "restore + rollback"; swap "$OLD" restore.sh; phase r3-rolledback 601
log "restart OLD (restore must be a no-op)"
for n in 3 2 1; do docker stop -t 30 "$(container "$n")" >/dev/null; init "$n" restore.sh || fail "node$n restore failed"; docker start "$(container "$n")" >/dev/null; done
healthy; sleep 10; phase r4-old-again 901
log "upgrade again (fresh backup expected)"; swap "$NEW" backup.sh; phase r5-new-again 1201
check_logs
down
[ "$FAILED" = 0 ] && echo "RESULT PASS" || { echo "RESULT FAIL"; exit 1; }
