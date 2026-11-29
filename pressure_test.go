package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// pressureFake answers health, models and a generation request immediately. The
// queue in these tests is built by hand, so the only thing worth measuring is what
// rooter believed the box was doing when it admitted the request.
func pressureFake(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/health"):
			io.WriteString(w, "ok")
		case strings.HasSuffix(r.URL.Path, "/models"):
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"data":[{"id":"m1"}]}`)
		default:
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"id":"c1","model":"m1","choices":[{"index":0,"message":{"role":"assistant","content":"done"}}],"usage":{"prompt_tokens":10,"completion_tokens":3,"total_tokens":13}}`)
		}
	}))
}

func TestPressureAtCountsOthersNotTheAsker(t *testing.T) {
	s := pressureFake(t)
	e := newEnv(t, []string{"solo=" + s.URL}, nil)
	e.pool.CheckAll()
	b := e.pool.Lookup("solo")
	if b == nil {
		t.Fatal("Lookup(solo) found nothing")
	}
	before := e.pool.AdmissionsSnapshot()
	if inflight, ahead := e.pool.PressureAt(b, before); inflight != 0 || ahead != 0 {
		t.Errorf("unused box: inflight=%d ahead=%d, want 0 0", inflight, ahead)
	}
	// The shape of a real call: Acquire has already counted us, two other callers
	// were handed this same box, and one still holds a body.
	e.pool.touch(b, 0)
	e.pool.touch(b, 0)
	e.pool.touch(b, 0)
	id := e.pool.BeginFlight(b, 40500)
	inflight, ahead := e.pool.PressureAt(b, before)
	if inflight != 1 {
		t.Errorf("inflight = %d, want the one body resident at admission", inflight)
	}
	if ahead != 2 {
		t.Errorf("ahead = %d, want 2 not 3: our own admission is already counted", ahead)
	}
	e.pool.EndFlight(b, id)
	if inflight, _ := e.pool.PressureAt(b, before); inflight != 0 {
		t.Errorf("inflight = %d after the only body left, want 0", inflight)
	}
	if inflight, ahead := e.pool.PressureAt(nil, before); inflight != 0 || ahead != 0 {
		t.Errorf("PressureAt(nil) = %d %d, want 0 0", inflight, ahead)
	}
}

func TestPressureHeadersOnAnEmptyBoxAreZerosNotAbsences(t *testing.T) {
	s := pressureFake(t)
	e := newEnv(t, []string{"solo=" + s.URL}, nil)
	e.pool.CheckAll()
	res, _ := e.do(withSession(postJSON("/v1/chat/completions",
		`{"model":"auto","stream":true,"messages":[{"role":"user","content":"hi"}]}`), "pressure-empty"))
	if got := res.Header.Get("X-Rooter-Pressure-Inflight"); got != "0" {
		t.Fatalf("inflight header = %q, want 0: a caller cannot tell an absent header from an empty box", got)
	}
	if got := res.Header.Get("X-Rooter-Pressure-Queue-Ahead"); got != "0" {
		t.Fatalf("queue-ahead header = %q, want 0", got)
	}
	// The ring carries the same numbers: a warm aborted mid-stream never sees its
	// own headers, and warm accounting reads the ring.
	recs, _, _ := e.router.events.since(0, 10)
	var seen bool
	for _, rec := range recs {
		if rec.Kind != "gen" {
			continue
		}
		seen = true
		if rec.PressureInflight != 0 || rec.PressureQueueAhead != 0 {
			t.Errorf("ring row on an empty box: inflight=%d ahead=%d", rec.PressureInflight, rec.PressureQueueAhead)
		}
	}
	if !seen {
		t.Fatal("no gen row in the ring to check against")
	}
}

// A box whose only slot is held, that caller's body still resident, must tell the
// next caller both facts: it went behind existing work, and it was overtaken while
// it waited.
func TestPressureHeadersReportTheBoxAtAdmission(t *testing.T) {
	s := pressureFake(t)
	e := newEnv(t, []string{"solo=" + s.URL}, nil)
	e.pool.CheckAll()
	b := e.pool.Lookup("solo")
	if b == nil {
		t.Fatal("Lookup(solo) found nothing")
	}
	e.pool.mu.Lock()
	b.sem <- struct{}{}
	b.inFlight = append(b.inFlight, inFlightReq{ID: 9001, Bytes: 40500, Since: time.Now()})
	e.pool.mu.Unlock()
	// The overtaking has to happen *after* our caller has already taken its
	// before-snapshot, otherwise it is not something that happened during the wait
	// and ahead is correctly zero.
	go func() {
		time.Sleep(150 * time.Millisecond)
		e.pool.mu.Lock()
		b.Admissions++
		e.pool.mu.Unlock()
		e.pool.Release(b)
	}()
	start := time.Now()
	res, _ := e.do(withSession(postJSON("/v1/chat/completions",
		`{"model":"auto","stream":true,"messages":[{"role":"user","content":"hi"}]}`), "pressure-queue"))
	if got := res.Header.Get("X-Rooter-Wait-Ms"); got == "" || got == "0.000" {
		t.Errorf("wait_ms = %q, want a real wait behind a held slot", got)
	}
	if got := res.Header.Get("X-Rooter-Pressure-Inflight"); got != "1" {
		t.Errorf("inflight header = %q, want 1: another body was resident at admission", got)
	}
	if got := res.Header.Get("X-Rooter-Pressure-Queue-Ahead"); got != "1" {
		t.Errorf("queue-ahead header = %q, want 1: one caller was served while we waited", got)
	}
	if time.Since(start) < 100*time.Millisecond {
		t.Errorf("returned in %v, so it never queued behind the held slot", time.Since(start))
	}
	e.pool.mu.Lock()
	b.inFlight = nil
	e.pool.mu.Unlock()
}
