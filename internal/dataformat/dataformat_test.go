// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package dataformat

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMissingMarker(t *testing.T) {
	for _, dir := range []string{t.TempDir(), filepath.Join(t.TempDir(), "absent")} {
		v, err := Check(dir)
		if err != nil || v != 0 {
			t.Fatalf("%s: got %d, %v", dir, v, err)
		}
	}
}

func TestWriteThenCheck(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := Write(dir, Current); err != nil {
		t.Fatal(err)
	}
	if err := Write(dir, Current); err != nil { // replacing is fine
		t.Fatal(err)
	}
	v, err := Check(dir)
	if err != nil || v != Current {
		t.Fatalf("got %d, %v", v, err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("leftover files: %v", entries)
	}
}

func TestOlderLayoutAccepted(t *testing.T) {
	dir := t.TempDir()
	if err := Write(dir, V1); err != nil {
		t.Fatal(err)
	}
	if v, err := Check(dir); err != nil || v != V1 {
		t.Fatalf("got %d, %v", v, err)
	}
}

func TestNewerLayoutRefused(t *testing.T) {
	dir := t.TempDir()
	if err := Write(dir, Current+1); err != nil {
		t.Fatal(err)
	}
	v, err := Check(dir)
	if !errors.Is(err, ErrNewer) || v != Current+1 {
		t.Fatalf("got %d, %v", v, err)
	}
}

func TestBadMarkerRefused(t *testing.T) {
	for _, content := range []string{"", "2\n", "fluxmq-data-format x\n", "fluxmq-data-format 0\n", "fluxmq-data-format -1\n"} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, FileName), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Check(dir); err == nil {
			t.Fatalf("%q accepted", content)
		}
	}
}

func TestStatus(t *testing.T) {
	mk := func(t *testing.T, format int, data bool) string {
		dir := filepath.Join(t.TempDir(), "data")
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatal(err)
		}
		if format > 0 {
			if err := Write(dir, format); err != nil {
				t.Fatal(err)
			}
		}
		if data {
			if err := os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	for _, tc := range []struct {
		name   string
		dir    func(t *testing.T) string
		want   string
		errNew bool
	}{
		{"absent dir", func(t *testing.T) string { return filepath.Join(t.TempDir(), "absent") }, StatusEmpty, false},
		{"empty dir", func(t *testing.T) string { return mk(t, 0, false) }, StatusEmpty, false},
		{"marker only", func(t *testing.T) string { return mk(t, Current, false) }, StatusEmpty, false},
		{"current", func(t *testing.T) string { return mk(t, Current, true) }, StatusCurrent, false},
		{"unrecorded data", func(t *testing.T) string { return mk(t, 0, true) }, StatusUpgrade, false},
		{"older layout", func(t *testing.T) string { return mk(t, Current-1, true) }, StatusUpgrade, false},
		{"newer layout", func(t *testing.T) string { return mk(t, Current+1, true) }, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Status(tc.dir(t))
			if tc.errNew {
				if !errors.Is(err, ErrNewer) {
					t.Fatalf("want ErrNewer, got %q, %v", got, err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}
