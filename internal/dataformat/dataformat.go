// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

// Package dataformat records which on-disk layout a data directory holds, so
// a binary refuses to open data written by a newer layout instead of
// misreading it.
package dataformat

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Layout versions. Bump Current with every change an older binary cannot read,
// and describe it in docs/data-format.md.
const (
	// V1 kept queues under queues/ and consumer groups under consumers/.
	V1 = 1
	// V2 keeps them under queue/queue-logs/ and queue/consumer-groups/.
	V2 = 2

	Current = V2
)

// FileName is the marker file in the data directory.
const FileName = "FORMAT"

const prefix = "fluxmq-data-format "

// ErrNewer reports data written by a layout this binary does not know.
var ErrNewer = errors.New("data directory has a newer layout than this binary supports")

// Read returns the layout recorded in dir, or 0 when there is no marker.
func Read(dir string) (int, error) {
	b, err := os.ReadFile(filepath.Join(dir, FileName))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	s, ok := strings.CutPrefix(strings.TrimSpace(string(b)), prefix)
	if !ok {
		return 0, fmt.Errorf("%s: unrecognised content %q", filepath.Join(dir, FileName), b)
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 1 {
		return 0, fmt.Errorf("%s: bad version %q", filepath.Join(dir, FileName), s)
	}
	return v, nil
}

// Check refuses a data directory whose recorded layout is newer than Current.
// It returns the recorded layout, or 0 when there is none.
func Check(dir string) (int, error) {
	v, err := Read(dir)
	if err != nil {
		return 0, err
	}
	if v > Current {
		return v, fmt.Errorf("%w: %s records layout %d, this binary reads up to %d; run a release that supports layout %d or restore a backup taken before the upgrade",
			ErrNewer, dir, v, Current, v)
	}
	return v, nil
}

// Write records layout v in dir, replacing the marker atomically.
func Write(dir string, v int) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, FileName+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := fmt.Fprintf(tmp, "%s%d\n", prefix, v); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, FileName)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Status values reported by Status.
const (
	StatusEmpty   = "empty"   // no data yet
	StatusCurrent = "current" // data already in this binary's layout
	StatusUpgrade = "upgrade" // data in an older or unrecorded layout that this binary will migrate
)

// Status reports what this binary would do with dir at startup, for pre-upgrade backup hooks.
func Status(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return StatusEmpty, nil
	}
	if err != nil {
		return "", err
	}
	hasData := false
	for _, e := range entries {
		if e.Name() != FileName && !strings.HasPrefix(e.Name(), FileName+".tmp-") {
			hasData = true
			break
		}
	}
	v, err := Check(dir)
	if err != nil {
		return "", err
	}
	switch {
	case !hasData:
		return StatusEmpty, nil
	case v == Current:
		return StatusCurrent, nil
	default:
		return StatusUpgrade, nil
	}
}
