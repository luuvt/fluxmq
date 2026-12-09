// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package memlimit

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"
)

func withFiles(t *testing.T, v2, v1 string) {
	t.Helper()
	dir := t.TempDir()
	oldV2, oldV1 := cgroupV2, cgroupV1
	cgroupV2, cgroupV1 = filepath.Join(dir, "v2"), filepath.Join(dir, "v1")
	t.Cleanup(func() { cgroupV2, cgroupV1 = oldV2, oldV1 })
	if v2 != "" {
		if err := os.WriteFile(cgroupV2, []byte(v2), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if v1 != "" {
		if err := os.WriteFile(cgroupV1, []byte(v1), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })
}

func TestApplyFromCgroupV2(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	withFiles(t, "3221225472\n", "")
	applied, cg, err := Apply(0.85)
	if err != nil {
		t.Fatal(err)
	}
	ratio := 0.85
	if cg != 3221225472 || applied != int64(float64(cg)*ratio) {
		t.Fatalf("got applied=%d cgroup=%d", applied, cg)
	}
	if got := debug.SetMemoryLimit(-1); got != applied {
		t.Fatalf("runtime limit %d, want %d", got, applied)
	}
}

func TestApplyFromCgroupV1(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	withFiles(t, "", "1073741824")
	applied, _, err := Apply(0.5)
	if err != nil || applied != 1<<29 {
		t.Fatalf("applied=%d err=%v", applied, err)
	}
}

func TestApplyNoLimit(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	for name, files := range map[string][2]string{"v2 max": {"max\n", ""}, "v1 unlimited": {"", "9223372036854771712"}} {
		withFiles(t, files[0], files[1])
		before := debug.SetMemoryLimit(-1)
		if _, _, err := Apply(0.85); !IsNoLimit(err) {
			t.Fatalf("%s: err=%v, want no limit", name, err)
		}
		if debug.SetMemoryLimit(-1) != before {
			t.Fatalf("%s: runtime limit changed", name)
		}
	}
}

func TestApplyKeepsExplicitGOMEMLIMIT(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "2GiB")
	withFiles(t, "3221225472", "")
	before := debug.SetMemoryLimit(-1)
	if applied, _, err := Apply(0.85); err != nil || applied != 0 {
		t.Fatalf("applied=%d err=%v", applied, err)
	}
	if debug.SetMemoryLimit(-1) != before {
		t.Fatal("explicit GOMEMLIMIT must win")
	}
}
