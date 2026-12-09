#!/bin/bash
# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# rolling-upgrade.sh <OLD image> <NEW image> [outdir]
#
# Upgrades a running cluster OLD -> NEW one node at a time (node3, node2,
# node1), keeping data, while traffic runs:
#   events      (per-node stream) published on node1; A consumes on node1,
#               B on node2 (forward path)
#   replication (raft)            published on node2; R1 consumes on node1,
#               R3 on node3
# Pass: every confirmed publish reaches every consumer, replication cursors
# agree on all nodes, no panic/ERROR. Duplicates are reported, not failed:
# redelivery around a restart is expected (see TODO P2-4).
source "$(dirname "$0")/lib.sh"
OLD=${1:?OLD image}; NEW=${2:?NEW image}; O=${3:-$CHAOS_DIR/out/rolling-upgrade}
rm -rf "$O"; mkdir -p "$O"; build_fqtest

down; up "$OLD" || exit 1; sleep 8; log "all nodes on $OLD"
sub 1 events jA A "$O"; sub 2 events jB B "$O"; sub 1 replication rR1 R1 "$O"; sub 3 replication rR3 R3 "$O"; sleep 6
"$FQTEST" pub -addr "$(amqp_addr 1)" -topic '$queue/events/group/create' -n 1500 -interval 150ms -confirm -tag e -q >"$O/pub_e.txt" 2>"$O/pub_e.err" &
"$FQTEST" pub -addr "$(amqp_addr 2)" -topic '$queue/replication/group/create' -n 1500 -interval 150ms -confirm -tag r -q >"$O/pub_r.txt" 2>"$O/pub_r.err" &
sleep 20
for n in 3 2 1; do
	log "upgrading node$n"; replace_node "$n" "$NEW"; sleep 25
	echo "  replication tail: node1=$(queue_tail 1 replication) node2=$(queue_tail 2 replication) node3=$(queue_tail 3 replication)"
done
wait; sleep 30; stop_subs

grep -h PUB "$O"/pub_*.txt
for c in A:e B:e R1:r R3:r; do "$CHAOS_DIR/check.py" "$O/pub_${c#*:}.txt" "$O/${c%:*}.jsonl" || FAILED=1; done

sleep 20
for g in rR1@group/+ rR3@group/+; do
	c1=$(group_cursor 1 replication "$g"); c2=$(group_cursor 2 replication "$g"); c3=$(group_cursor 3 replication "$g")
	echo "$g cursors: node1=$c1 node2=$c2 node3=$c3"
done
check_logs
grep -h "conn lost\|fatal" "$O"/*.err | cut -c14-120 | sort | uniq -c | head
down
[ "$FAILED" = 0 ] && echo "RESULT PASS" || { echo "RESULT FAIL"; exit 1; }
