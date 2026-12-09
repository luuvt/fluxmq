#!/bin/bash
# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# nightly.sh: build one ref and run the chaos scripts on it; meant for a cron
# job on a dedicated test host, not for CI runners shared with untrusted PRs.
#
# Environment (all optional):
#   CHAOS_SRC      clone to build from        ($HOME/chaos-nightly/src)
#   CHAOS_REPO     URL cloned when CHAOS_SRC is missing
#   CHAOS_RESULTS  results directory           ($HOME/chaos-nightly/results)
#   CHAOS_REF      ref to test                 (origin/main)
#   CHAOS_OLD      image the build must upgrade from, e.g. the release in
#                  production; unset skips rolling-upgrade.sh
#   CHAOS_CYCLES   node-restart.sh cycles      (5)
#   CHAOS_KEEP     result directories kept     (14)
#   CHAOS_FORCE=1  test a commit that already passed
#
# Each run writes <results>/<date>-<sha12>/ (build and script logs, summary.txt)
# and appends "time sha result detail" to <results>/history.tsv. passed.sh
# reads that file.
set -u
SRC=${CHAOS_SRC:-$HOME/chaos-nightly/src}
RESULTS=${CHAOS_RESULTS:-$HOME/chaos-nightly/results}
REF=${CHAOS_REF:-origin/main}
OLD=${CHAOS_OLD:-}
CYCLES=${CHAOS_CYCLES:-5}
KEEP=${CHAOS_KEEP:-14}
FORCE=${CHAOS_FORCE:-0}
STEP_TIMEOUT=${CHAOS_STEP_TIMEOUT:-90m}

mkdir -p "$RESULTS"
# Run from a copy: the checkout below rewrites this file while bash still reads it.
if [ "${CHAOS_NIGHTLY_COPY:-}" != 1 ]; then
	cp "$0" "$RESULTS/.nightly.sh" && CHAOS_NIGHTLY_COPY=1 exec bash "$RESULTS/.nightly.sh" "$@"
	exit 1
fi
exec 9>"$RESULTS/.lock"
flock -n 9 || { echo "another nightly run holds $RESULTS/.lock"; exit 0; }

record() { printf '%s\t%s\t%s\t%s\n' "$(date -u +%FT%TZ)" "$1" "$2" "$3" >>"$RESULTS/history.tsv"; }

if [ ! -d "$SRC/.git" ]; then
	git clone -q "${CHAOS_REPO:?CHAOS_REPO is needed to create $SRC}" "$SRC" || exit 1
fi
git -C "$SRC" fetch -q --prune origin || exit 1
SHA=$(git -C "$SRC" rev-parse --verify "$REF^{commit}") || exit 1
SHORT=${SHA:0:12}

if [ "$FORCE" != 1 ] && [ -f "$RESULTS/history.tsv" ] &&
	awk -F'\t' -v s="$SHA" '$2 == s && $3 == "PASS" { f = 1 } END { exit !f }' "$RESULTS/history.tsv"; then
	echo "$SHORT already passed"
	exit 0
fi
# A cluster left up by a manual run shares the project name and host ports.
if [ -n "$(docker ps -q --filter name=fluxmq-chaos-node)" ]; then
	record "$SHA" SKIP "chaos cluster already running"
	exit 0
fi

git -C "$SRC" checkout -q --detach "$SHA" && git -C "$SRC" clean -qfdx || exit 1
OUT=$RESULTS/$(date +%F)-$SHORT
rm -rf "$OUT"; mkdir -p "$OUT"
IMG=fluxmq-broker:chaos-$SHORT
CHAOS=$SRC/tests/chaos
RESULT=PASS
STEPS=()

# step <name> <command...>: run one script under a timeout and note its result.
step() {
	local name=$1 rc
	shift
	timeout "$STEP_TIMEOUT" "$@" >"$OUT/$name.log" 2>&1
	rc=$?
	if [ "$rc" = 0 ]; then
		STEPS+=("$name=ok")
	else
		STEPS+=("$name=fail($rc)")
		RESULT=FAIL
	fi
	return "$rc"
}

if step build docker build -f "$SRC/deployments/docker/Dockerfile" --build-arg VERSION="$SHORT" -t "$IMG" "$SRC"; then
	step node-restart "$CHAOS/node-restart.sh" "$IMG" "$CYCLES" "$OUT/node-restart"
	if [ -z "$OLD" ]; then
		STEPS+=("rolling-upgrade=skipped(no CHAOS_OLD)")
	elif ! docker image inspect "$OLD" >/dev/null 2>&1; then
		STEPS+=("rolling-upgrade=fail(image $OLD missing)")
		RESULT=FAIL
	else
		step rolling-upgrade "$CHAOS/rolling-upgrade.sh" "$OLD" "$IMG" "$OUT/rolling-upgrade"
	fi
fi
# A timed-out script leaves its cluster and consumers behind.
(cd "$CHAOS" && IMAGE=x docker compose down -v >/dev/null 2>&1)
pkill -f "[f]qtest (sub|pub) -addr 127.0.0.1:5[123]672" 2>/dev/null

{
	echo "commit $SHA ($REF)"
	echo "old    ${OLD:-none}"
	echo "result $RESULT: ${STEPS[*]}"
	grep -hE "^(ok  |FAIL) |^node[123] panic|^RESULT" "$OUT"/*.log 2>/dev/null
} >"$OUT/summary.txt"
cat "$OUT/summary.txt"
record "$SHA" "$RESULT" "${STEPS[*]}"
cp "$OUT/summary.txt" "$RESULTS/LAST"

# Retention: old result directories and every chaos image but this one.
ls -1d "$RESULTS"/20??-??-??-* 2>/dev/null | head -n -"$KEEP" | xargs -r rm -rf
docker images --format '{{.Repository}}:{{.Tag}}' fluxmq-broker | grep ':chaos-' | grep -vx "$IMG" | xargs -r docker rmi -f >/dev/null 2>&1
docker image prune -f >/dev/null 2>&1

[ "$RESULT" = PASS ]
