#!/bin/bash
# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# node-restart.sh <image> [cycles] [outdir]
#
# Stops node3 gracefully (docker stop -t 10) and starts it again `cycles`
# times while two publishers run; both consumers sit on node3:
#   events      (per-node stream) published on node1 -> E3 via the forward path
#   replication (raft)            published on node2 -> R3
# Pass: no confirmed message lost, no panic/ERROR.
source "$(dirname "$0")/lib.sh"
IMG=${1:?image}; CYC=${2:-5}; O=${3:-$CHAOS_DIR/out/node-restart}
rm -rf "$O"; mkdir -p "$O"; build_fqtest

down; up "$IMG" || exit 1; sleep 8
sub 3 events jE3 E3 "$O"; sub 3 replication rR3 R3 "$O"; sleep 6
N=$(((CYC * 30 + 40) * 10))
"$FQTEST" pub -addr "$(amqp_addr 1)" -topic '$queue/events/group/create' -n "$N" -interval 100ms -confirm -tag e -q >"$O/pub_e.txt" 2>"$O/pub_e.err" &
"$FQTEST" pub -addr "$(amqp_addr 2)" -topic '$queue/replication/group/create' -n "$N" -interval 100ms -confirm -tag r -q >"$O/pub_r.txt" 2>"$O/pub_r.err" &
sleep 15
for c in $(seq "$CYC"); do
	log "stop node3 #$c"; docker stop -t 10 "$(container 3)" >/dev/null; sleep 5
	docker start "$(container 3)" >/dev/null; healthy; sleep 20
done
wait; sleep 20; stop_subs

grep -h PUB "$O"/pub_*.txt
"$CHAOS_DIR/check.py" "$O/pub_e.txt" "$O/E3.jsonl" || FAILED=1
"$CHAOS_DIR/check.py" "$O/pub_r.txt" "$O/R3.jsonl" || FAILED=1
check_logs
down
[ "$FAILED" = 0 ] && echo "RESULT PASS" || { echo "RESULT FAIL"; exit 1; }
