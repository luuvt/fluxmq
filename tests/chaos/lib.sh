# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
#
# Shared helpers for the chaos scripts; sourced, not run.

set -u
CHAOS_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PROJECT=fluxmq-chaos
FQTEST=${FQTEST:-$CHAOS_DIR/.bin/fqtest}
FAILED=0

amqp_addr() { echo "127.0.0.1:5${1}672"; }
container() { echo "$PROJECT-node$1-1"; }

log() { echo "[$(date +%T)] $*"; }
fail() { echo "FAIL: $*"; FAILED=1; }

build_fqtest() {
	[ -n "${FQTEST_PREBUILT:-}" ] && return
	mkdir -p "$CHAOS_DIR/.bin"
	(cd "$CHAOS_DIR/../.." && go build -o "$FQTEST" ./tests/chaos/fqtest) || exit 1
}

compose() { (cd "$CHAOS_DIR" && docker compose "$@"); }

down() { IMAGE=x compose down -v >/dev/null 2>&1; }

up() { IMAGE=$1 compose up -d >/dev/null 2>&1 && healthy; }

# healthy waits until all three nodes pass the image healthcheck.
healthy() {
	for _ in $(seq 120); do
		[ "$(docker ps --filter "name=$PROJECT-node" --filter health=healthy -q | wc -l)" = 3 ] && return 0
		sleep 2
	done
	fail "cluster not healthy"
	docker ps -a --filter "name=$PROJECT-node" --format "{{.Names}} {{.Status}}"
	return 1
}

# replace_node <n> <image>: recreate one node on another image, keeping its data.
replace_node() {
	IMAGE=$2 compose up -d --no-deps --force-recreate "node$1" >/dev/null 2>&1
	healthy
	log "node$1 -> $(docker inspect -f '{{.Config.Image}}' "$(container "$1")")"
}

# q <node> <Method> [json]: queue admin API of a node.
q() {
	curl -s -X POST -H "Content-Type: application/json" -d "${3:-{\}}" \
		"http://127.0.0.1:5${1}072/fluxmq.queue.v1.QueueService/$2"
}

field() { python3 -c "import sys,json
try: d=json.load(sys.stdin)
except Exception: print('ERR'); sys.exit()
for k in sys.argv[1].split('.'): d=d.get(k,'ERR') if isinstance(d,dict) else 'ERR'
print(d)" "$1"; }

queue_tail() { q "$1" GetQueueInfo "{\"queue_name\":\"$2\"}" | field tailOffset; }
group_cursor() { q "$1" GetConsumerGroup "{\"queue_name\":\"$2\",\"group_id\":\"$3\"}" | field cursor.cursor; }

# sub <node> <queue> <group> <name> <outdir> [extra flags]: background stream consumer.
sub() {
	local n=$1 queue=$2 group=$3 name=$4 out=$5
	shift 5
	(nohup "$FQTEST" sub -addr "$(amqp_addr "$n")" -queue "$queue" -filter "group/+" -group "$group" \
		-dur 0 -name "$name" "$@" >"$out/$name.jsonl" 2>"$out/$name.err" &)
}

stop_subs() {
	for p in $(pgrep -f "[f]qtest sub -addr 127.0.0.1:5[123]672"); do kill "$p"; done
	sleep 2
}

# check_logs: no panic and no ERROR line on any node.
check_logs() {
	local n c
	for n in 1 2 3; do
		c=$(docker logs "$(container "$n")" 2>&1 | grep -ciE "panic|level=ERROR")
		echo "node$n panic/ERROR: $c"
		if [ "$c" != 0 ]; then
			fail "node$n logged $c panic/ERROR lines"
			docker logs "$(container "$n")" 2>&1 | grep -E "panic|level=ERROR" | cut -c1-250 | sort | uniq -c | sort -rn | head -4
		fi
	done
}
