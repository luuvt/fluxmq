#!/usr/bin/env python3
# Copyright (c) Abstract Machines
# SPDX-License-Identifier: Apache-2.0
"""check.py <pub.txt> <consumer.jsonl> [--start S] [--max-dups N] [--no-older]

Compares what a consumer received with what fqtest pub had confirmed. Exits 1
when a confirmed message is missing, when more than --max-dups duplicates
arrived (default: no limit), or with --no-older when sequences from before
--start were delivered again.
"""
import argparse
import collections
import json
import re
import sys

ap = argparse.ArgumentParser()
ap.add_argument("pub")
ap.add_argument("consumer")
ap.add_argument("--start", type=int, default=1)
ap.add_argument("--max-dups", type=int, default=-1)
ap.add_argument("--no-older", action="store_true")
a = ap.parse_args()

m = re.search(r"PUB ok=(\d+) fail=(\d+) failed=\[([\d ]*)\]", open(a.pub).read())
if not m:
    print(f"FAIL {a.consumer}: no PUB summary in {a.pub}")
    sys.exit(1)
ok, nfail = int(m.group(1)), int(m.group(2))
failed = {int(x) for x in m.group(3).split()}
confirmed = set(range(a.start, a.start + ok + nfail)) - failed

seqs = [json.loads(line).get("seq") for line in open(a.consumer) if line.strip()]
got = collections.Counter(s for s in seqs if s is not None and s >= a.start)
older = sum(1 for s in seqs if s is not None and s < a.start)
missing = sorted(confirmed - set(got))
dups = sum(v - 1 for v in got.values() if v > 1)

bad = []
if missing:
    bad.append(f"missing {len(missing)} {missing[:12]}")
if 0 <= a.max_dups < dups:
    bad.append(f"dups {dups} > {a.max_dups}")
if a.no_older and older:
    bad.append(f"older batches redelivered {older}")
name = a.consumer.rsplit("/", 1)[-1].rsplit(".", 1)[0]
print(f"{'FAIL' if bad else 'ok  '} {name}: confirmed {len(confirmed)} (publish failed {nfail}); "
      f"got {len(got)} unique / {len(seqs)} total; missing {len(missing)}; dups {dups}; older {older}"
      + (f"  <- {'; '.join(bad)}" if bad else ""))
sys.exit(1 if bad else 0)
