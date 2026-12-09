#!/bin/bash
# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# passed.sh <commit> [results dir]: exit 0 when nightly.sh recorded a PASS for
# the commit; run it on the test host before tagging a release.
set -u
REV=${1:?commit}
RESULTS=${2:-${CHAOS_RESULTS:-$HOME/chaos-nightly/results}}
SHA=$(git rev-parse --verify -q "$REV^{commit}" 2>/dev/null || echo "$REV")
H=$RESULTS/history.tsv
[ -f "$H" ] || { echo "no history at $H"; exit 1; }
awk -F'\t' -v s="$SHA" 'index($2, s) == 1' "$H" | tail -3
if awk -F'\t' -v s="$SHA" 'index($2, s) == 1 && $3 == "PASS" { f = 1 } END { exit !f }' "$H"; then
	echo "chaos PASS recorded for $SHA"
else
	echo "no chaos PASS for $SHA"
	exit 1
fi
