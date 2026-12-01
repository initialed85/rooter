package main

// The event ring is per-process, so every push that rolls the pod throws away
// whatever a harvester had not pulled yet. That is not hypothetical: on
// 2026-11-29 a roll took the rows of an in-flight prefix-lifetime attempt, and
// the measurement survived only because the probe kept its own log.
//
// The sink is the durable copy. One JSON line per finished call, appended to a
// file on a volume that outlives the container, holding exactly the callRecord a
// ring consumer already parses. It is not a second source of truth: /rooter/events
// still answers live cursor reads, and the sink is what you fall back to when the
// answer arrived after the process had not.
//
// Writes happen on their own goroutine. The alternative is a synchronous append
// into the settle path, which would put NFS latency behind a response the client
// has already received - and a storage stall would then hold request goroutines
// hostage. So the queue is bounded, and when it fills the sink counts the loss
// instead of slowing down the router.

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// sinkQueue is deep enough that a harvester-sized stall on the volume costs
// nothing: at the fleet's busiest observed rate this is minutes of buffering.
const sinkQueue = 4096

// sinkLine is one line of the sink file. `rec` is the same object /rooter/events
// serves, so one parser reads both; seq and boot_id ride along because a file
// spans several boots while a ring holds exactly one.
type sinkLine struct {
	Seq    int64       `json:"seq"`
	BootID string      `json:"boot_id"`
	Rec    *callRecord `json:"rec"`
}

type eventSink struct {
	dir      string
	rotateAt int64
	maxBytes int64
	bootID   string
	log      *log.Logger

	in   chan sinkLine
	quit chan struct{}
	wg   sync.WaitGroup
	once sync.Once

	mu        sync.Mutex // file handle and counters
	f         *os.File
	name      string
	size      int64
	writes    int64
	rot       int64 // bumped per rotation so names stay unique
	bytes     int64
	drops     int64
	space     int64
	dropTold  bool
	lastErr   string
	lastErrAt time.Time
}

func newEventSink(dir string, maxBytes int64, bootID string, logger *log.Logger) (*eventSink, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("events dir %s: %w", dir, err)
	}
	if maxBytes < 32<<20 {
		maxBytes = 32 << 20
	}
	rotateAt := maxBytes / 4
	if rotateAt < 8<<20 {
		rotateAt = 8 << 20
	}
	s := &eventSink{
		dir: dir, rotateAt: rotateAt, maxBytes: maxBytes, bootID: bootID, log: logger,
		in: make(chan sinkLine, sinkQueue), quit: make(chan struct{}),
	}
	s.wg.Add(1)
	go s.loop()
	return s, nil
}

// submit runs on the request path, so it never blocks: a full queue means the
// volume is not keeping up, and a counted gap is better than a stalled router.
func (s *eventSink) submit(line sinkLine) {
	select {
	case s.in <- line:
	default:
		s.mu.Lock()
		s.drops++
		s.mu.Unlock()
	}
}

func (s *eventSink) loop() {
	defer s.wg.Done()
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case line := <-s.in:
			s.append(line)
		case <-t.C:
			// Buffered so a consumer tailing the file sees records within a couple
			// of seconds instead of at rotation. There is no fsync, because the
			// failure being survived is a pod restart, not a dead node.
			s.mu.Lock()
			f := s.f
			s.mu.Unlock()
			if f != nil {
				if err := f.Sync(); err != nil {
					s.noteErr("sync", err)
				}
			}
			s.reportDrops()
		case <-s.quit:
			for {
				select {
				case line := <-s.in:
					s.append(line)
				default:
					s.mu.Lock()
					s.closeFileLocked()
					s.mu.Unlock()
					return
				}
			}
		}
	}
}

// append is only ever called from loop(), which is why the file handle needs no
// lock against a second writer; the mutex is for the readers of status().
func (s *eventSink) append(line sinkLine) {
	buf, err := json.Marshal(line)
	if err != nil {
		s.noteErr("marshal", err)
		return
	}
	buf = append(buf, '\n')

	s.mu.Lock()
	if s.f == nil || s.size+int64(len(buf)) > s.rotateAt {
		if err := s.rotateLocked(); err != nil {
			s.mu.Unlock()
			s.noteErr("open", err)
			return
		}
	}
	n, err := s.f.Write(buf)
	if err != nil {
		// The offset is now unknown, so close rather than risk tearing a record
		// across two writes. The next line reopens.
		s.closeFileLocked()
		s.mu.Unlock()
		s.noteErr("write", err)
		return
	}
	s.size += int64(n)
	s.writes++
	s.bytes += int64(n)
	s.mu.Unlock()
}

func (s *eventSink) rotateLocked() error {
	s.closeFileLocked()
	name, err := s.nextNameLocked()
	if err != nil {
		return err
	}
	f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.f, s.name, s.size = f, name, 0
	s.log.Printf("events sink: writing %s", name)
	s.pruneLocked()
	return nil
}

// nextNameLocked picks the next sink filename. The name is a UTC timestamp so the
// directory sorts chronologically, and the counter on the end is what makes that
// safe: rotations are triggered by size, so a burst can produce several files
// inside one second. Two rotations sharing a name would reopen the same file while
// resetting the size counter, which quietly defeats the cap rotation exists to
// enforce - and reads back as one file holding events the cap says were pruned.
func (s *eventSink) nextNameLocked() (string, error) {
	stamp := time.Now().UTC().Format("20060102T150405Z")
	for {
		s.rot++
		name := filepath.Join(s.dir, fmt.Sprintf("rooter-events-%s.%04d.jsonl", stamp, s.rot))
		switch _, err := os.Stat(name); {
		case errors.Is(err, os.ErrNotExist):
			return name, nil
		case err != nil:
			return "", err
		}
	}
}

func (s *eventSink) closeFileLocked() {
	if s.f != nil {
		_ = s.f.Sync()
		_ = s.f.Close()
		s.f = nil
	}
}

// pruneLocked keeps the directory inside -events-max-mb by deleting whole oldest
// files. Never part of one, and never the file being written: a reader mid-scan
// of the newest file is the normal case, and a truncated live file reads exactly
// like lost events.
func (s *eventSink) pruneLocked() {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		s.noteErr("prune", err)
		return
	}
	var files []string
	var total int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "rooter-events-") ||
			!strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		files = append(files, filepath.Join(s.dir, e.Name()))
		total += fi.Size()
	}
	if total <= s.maxBytes {
		s.space = total
		return
	}
	// The name is a UTC timestamp, so lexicographic order is chronological.
	sort.Strings(files)
	removed := 0
	for _, candidate := range files {
		if total <= s.maxBytes {
			break
		}
		if candidate == s.name {
			break
		}
		sz := fileSize(candidate)
		if err := os.Remove(candidate); err != nil {
			s.noteErr("prune", err)
			break
		}
		total -= sz
		removed++
	}
	if removed > 0 {
		s.log.Printf("events sink: past %d bytes, removed %d oldest file(s), now %d",
			s.maxBytes, removed, total)
	}
	s.space = total
}

func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// noteErr logs a failure once per distinct message rather than once per call: a
// dead volume would otherwise put a line in the log for every generation.
func (s *eventSink) noteErr(what string, err error) {
	msg := fmt.Sprintf("%s: %v", what, err)
	s.mu.Lock()
	if s.lastErr == msg && time.Since(s.lastErrAt) < time.Hour {
		s.mu.Unlock()
		return
	}
	s.lastErr, s.lastErrAt = msg, time.Now()
	s.mu.Unlock()
	s.log.Printf("events sink %s", msg)
}

func (s *eventSink) status() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return map[string]any{
		"dir":          s.dir,
		"file":         s.name,
		"writes":       s.writes,
		"bytes":        s.bytes,
		"drops":        s.drops,
		"disk_bytes":   s.space,
		"max_bytes":    s.maxBytes,
		"rotate_bytes": s.rotateAt,
		"queued":       len(s.in),
		"last_error":   s.lastErr,
	}
}

// Close drains what is already queued, with a deadline so a hung volume cannot
// hold the process past its termination grace.
func (s *eventSink) Close(d time.Duration) {
	s.once.Do(func() { close(s.quit) })
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		s.log.Printf("events sink: shutdown deadline reached with %d call(s) queued", len(s.in))
	}
}

func (r *Router) closeSink(d time.Duration) {
	if r.sink != nil {
		r.sink.Close(d)
	}
}

// reportDrops says the quiet part out loud, once: an overflowing queue means the
// volume is slower than the traffic, and a counter nobody reads is no different
// from silence.
func (s *eventSink) reportDrops() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.drops > 0 && !s.dropTold {
		s.dropTold = true
		s.log.Printf("events sink: %d line(s) dropped - the queue is full, so the volume is slower than the traffic", s.drops)
	}
}
