package main

import (
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sinkRec(id string) *callRecord {
	return &callRecord{
		ID: id, TS: "2026-11-29T14:00:00Z", Path: "/v1/chat/completions", Method: "POST",
		Kind: "gen", Key: "h:probe-sush", KeySource: "header", Backend: "sushi",
		Model: "beamster/Qwen3.8-Flash-Next-Sushi-2.6bpw",
	}
}

func sinkLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out []string
	for _, line := range strings.Split(strings.TrimRight(string(b), "\n"), "\n") {
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

// The bar is not "bytes appeared" but "a consumer that parses /rooter/events can
// read this file", because surviving the process is the whole point.
func TestEventSinkAppendsOneParsableLinePerCall(t *testing.T) {
	dir := t.TempDir()
	s, err := newEventSink(dir, 32<<20, "boot-test", log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatalf("newEventSink: %v", err)
	}
	ids := []string{"boot-test/1", "boot-test/2", "boot-test/3"}
	for i, id := range ids {
		s.submit(sinkLine{Seq: int64(i + 1), BootID: "boot-test", Rec: sinkRec(id)})
	}
	s.Close(2 * time.Second)

	files, _ := filepath.Glob(filepath.Join(dir, "rooter-events-*.jsonl"))
	if len(files) != 1 {
		t.Fatalf("expected one sink file, got %d: %v", len(files), files)
	}
	lines := sinkLines(t, files[0])
	if len(lines) != len(ids) {
		t.Fatalf("expected %d lines, got %d", len(ids), len(lines))
	}
	for i, line := range lines {
		var got sinkLine
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatalf("line %d does not parse: %v", i, err)
		}
		if got.Seq != int64(i+1) || got.BootID != "boot-test" || got.Rec.ID != ids[i] {
			t.Errorf("line %d: seq=%d boot=%q id=%q", i, got.Seq, got.BootID, got.Rec.ID)
		}
		if got.Rec.Backend != "sushi" || got.Rec.Key != "h:probe-sush" {
			t.Errorf("line %d lost the fields a consumer reads: %+v", i, got.Rec)
		}
	}
	if st := s.status(); st["writes"] != int64(len(ids)) || st["drops"].(int64) != 0 {
		t.Errorf("status after clean run: %+v", st)
	}
}

// Rotation and the cap are the only reason this file is not infinite. The writer
// owns those fields, so the test sets them rather than asking for a 32 MiB run.
func TestEventSinkRotatesAndStaysInsideItsCap(t *testing.T) {
	dir := t.TempDir()
	s, err := newEventSink(dir, 32<<20, "boot-cap", log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatalf("newEventSink: %v", err)
	}
	// A sink record is ~415 bytes, so the rotation point has to sit above one
	// record: below it, every file holds exactly one oversized line and the
	// "file stayed inside the rotation point" assertion measures record size
	// rather than rotation behaviour.
	s.rotateAt, s.maxBytes = 1200, 3000

	const n = 40
	for i := 0; i < n; i++ {
		s.submit(sinkLine{Seq: int64(i + 1), BootID: "boot-cap", Rec: sinkRec("boot-cap/x")})
	}
	s.Close(2 * time.Second)

	files, _ := filepath.Glob(filepath.Join(dir, "rooter-events-*.jsonl"))
	if len(files) < 2 {
		t.Fatalf("expected rotation into several files, got %d (same-name rotations collapse into one file)", len(files))
	}
	var total int64
	var seen int
	for _, f := range files {
		fi, err := os.Stat(f)
		if err != nil {
			t.Fatalf("stat %s: %v", f, err)
		}
		total += fi.Size()
		if fi.Size() > s.rotateAt {
			t.Errorf("%s is %d bytes, past the %d byte rotation point", f, fi.Size(), s.rotateAt)
		}
		seen += len(sinkLines(t, f))
	}
	if seen >= n {
		t.Fatalf("prune deleted nothing: %d lines still on disk", seen)
	}
	// Prune runs at rotation, so the file being written can take the run past the
	// cap by up to one rotation.
	if total > s.maxBytes+s.rotateAt {
		t.Errorf("%d bytes on disk, cap was %d (+%d rotation)", total, s.maxBytes, s.rotateAt)
	}
	if last := sinkLines(t, files[len(files)-1]); len(last) == 0 {
		t.Error("newest sink file is empty")
	}
}

// A sink that is not asked for must cost nothing and change nothing.
func TestEventsDirDefaultsToNoSink(t *testing.T) {
	c, err := parseFlags([]string{"-backend", "a=http://127.0.0.1:1/v1"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if c.EventsDir != "" {
		t.Errorf("EventsDir should default to unset, got %q", c.EventsDir)
	}
	if c.EventsMaxMB != 900 {
		t.Errorf("EventsMaxMB default drifted: %d", c.EventsMaxMB)
	}
}
