// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

// Package memlimit sets the Go memory limit from the container's cgroup when
// GOMEMLIMIT is not given, so GC and the memory watermark work without it.
package memlimit

import (
	"errors"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
)

// DefaultRatio leaves headroom for memory the Go runtime does not count (cgo, mapped files).
const DefaultRatio = 0.85

// cgroup v1 reports "no limit" as a huge page-aligned number.
const unlimitedV1 = 1 << 62

var (
	cgroupV2 = "/sys/fs/cgroup/memory.max"
	cgroupV1 = "/sys/fs/cgroup/memory/memory.limit_in_bytes"
)

// errNoLimit means the cgroup sets no memory limit.
var errNoLimit = errors.New("memlimit: cgroup has no memory limit")

// Apply sets the runtime memory limit to ratio × cgroup limit unless GOMEMLIMIT is set.
// It returns the limit applied (0 when unchanged) and the cgroup limit read.
func Apply(ratio float64) (applied, cgroup int64, err error) {
	if os.Getenv("GOMEMLIMIT") != "" {
		return 0, 0, nil
	}
	if ratio <= 0 || ratio > 1 {
		ratio = DefaultRatio
	}
	cgroup, err = read()
	if err != nil {
		return 0, 0, err
	}
	applied = int64(float64(cgroup) * ratio)
	debug.SetMemoryLimit(applied)
	return applied, cgroup, nil
}

func read() (int64, error) {
	if b, err := os.ReadFile(filepath.Clean(cgroupV2)); err == nil {
		s := strings.TrimSpace(string(b))
		if s == "max" {
			return 0, errNoLimit
		}
		return parse(s)
	}
	b, err := os.ReadFile(filepath.Clean(cgroupV1))
	if err != nil {
		return 0, err
	}
	n, err := parse(strings.TrimSpace(string(b)))
	if err != nil {
		return 0, err
	}
	if n >= unlimitedV1 {
		return 0, errNoLimit
	}
	return n, nil
}

func parse(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, err
	}
	if n <= 0 {
		return 0, errNoLimit
	}
	return n, nil
}

// IsNoLimit reports whether err means the cgroup sets no limit.
func IsNoLimit(err error) bool { return errors.Is(err, errNoLimit) }
