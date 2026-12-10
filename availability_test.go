package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Everything here is about what rooter says when a box is not answering, because a
// router is judged entirely by that case. Both came out of the live icarus outage on
// 2026-11-09: a Mac that refused connections for five minutes produced one log line,
// a `/rooter/backends` timestamp that had stopped moving, and a 404 telling the client
// its configuration named a model that does not exist. Two of those three were lies
// about rooter's own knowledge, and one of them cost a session nothing.

// eventually waits for an asynchronous thing to happen. The health loop is a ticker,
// so a test that asserts on what it logged has to give it a chance to log it.
func eventually(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", within, what)
}

func TestADownBackendKeepsSayingSo(t *testing.T) {
	var broken atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/models") {
			http.NotFound(w, r)
			return
		}
		if broken.Load() {
			http.Error(w, `{"error":{"message":"there is no llama.cpp here"}}`, http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"object":"list","data":[{"id":"qwen-tiny"}]}`)
	}))
	defer srv.Close()
	broken.Store(true)

	b, err := parseBackend("grumpy="+srv.URL, 1)
	if err != nil {
		t.Fatalf("parseBackend: %v", err)
	}
	lb := &safeBuf{}
	p := NewPool([]*Backend{b}, PoolOpts{
		HealthInterval: 10 * time.Millisecond,
		HealthTimeout:  2 * time.Second,
	}, srv.Client(), log.New(lb, "", 0))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.HealthLoop(ctx)

	// The first failure has to be reported at all.
	eventually(t, 3*time.Second, "the first failed probe to be logged", func() bool {
		return strings.Contains(lb.String(), "grumpy unhealthy")
	})
	// And a box that stays down has to keep reporting itself. Silence while a backend
	// fails every probe for five minutes is what made the live outage invisible.
	eventually(t, 5*time.Second, "a repeat line about a box that stayed down", func() bool {
		return strings.Contains(lb.String(), "still unhealthy (10 consecutive checks")
	})

	// `checked` used to move only when a probe passed, so a backend failing
	// continuously looked like a backend nobody was polling. It has to mean "the last
	// time rooter looked", pass or fail.
	before, ok := p.Stats()[0]["checked"].(time.Time)
	if !ok || before.IsZero() {
		t.Fatalf("checked = %v after a failed probe, want a timestamp", p.Stats()[0]["checked"])
	}
	time.Sleep(60 * time.Millisecond)
	after, _ := p.Stats()[0]["checked"].(time.Time)
	if !after.After(before) {
		t.Errorf("checked is %v after more failures and %v before: a failed probe still has to count as a check", after, before)
	}

	st := p.Stats()[0]
	if fails, _ := st["healthFails"].(int); fails < 10 {
		t.Errorf("healthFails = %d, want the consecutive failures counted", fails)
	}
	if ds, ok := st["downSince"].(time.Time); !ok || ds.IsZero() {
		t.Errorf("downSince = %v: an outage has to have a start, or no one can tell how long it has lasted", st["downSince"])
	}
	if st["healthy"].(bool) {
		t.Errorf("a backend failing every probe reports itself healthy")
	}
	if errs, _ := st["errors"].(int64); errs > 2 {
		t.Errorf("errors_total = %d after %v failed probes: an outage counter belongs to healthFails, not to the metric that means failed round trips",
			errs, st["healthFails"])
	}

	// The outage has to be visible in the JSON an operator actually reads.
	snap, err := p.SnapshotJSON()
	if err != nil {
		t.Fatalf("SnapshotJSON: %v", err)
	}
	if !strings.Contains(string(snap), `"healthFails"`) || !strings.Contains(string(snap), `"downSince"`) {
		t.Errorf("/rooter/backends hides the outage: %s", snap)
	}

	// Recovery clears the streak, so the two counters mean "how long has this box been
	// down" rather than "how many things have ever gone wrong anywhere".
	broken.Store(false)
	eventually(t, 3*time.Second, "the recovery to be logged", func() bool {
		return strings.Contains(lb.String(), "grumpy healthy again")
	})
	// An outage should end with a line that says how long it lasted, not just a line
	// saying it stopped.
	if !strings.Contains(lb.String(), "failed check(s), down") {
		t.Errorf("the recovery line does not say how long the box was gone: %s", lb.String())
	}
	st = p.Stats()[0]
	if !st["healthy"].(bool) {
		t.Errorf("healthy = false after probes started passing")
	}
	if fails, _ := st["healthFails"].(int); fails != 0 {
		t.Errorf("healthFails = %d after recovery, want the streak cleared", fails)
	}
	if ds, ok := st["downSince"].(time.Time); ok && !ds.IsZero() {
		t.Errorf("downSince = %v after recovery, want it cleared", ds)
	}
	snap, _ = p.SnapshotJSON()
	if strings.Contains(string(snap), `"healthFails"`) {
		t.Errorf("a healthy backend still carries an outage streak in /rooter/backends: %s", snap)
	}
}

func TestNamingADownBoxIsAnOutageNotAMissingModel(t *testing.T) {
	live := newFake(t, "strata", "qwen-tiny", "")
	gone := newFake(t, "icarus", "qwen-tiny", "")
	goneURL := gone.url()

	e := newEnv(t, []string{"strata=" + live.url(), "icarus=" + goneURL}, func(c *Config) {
		c.RenamedSpecs = []string{"sushi=icarus"}
	})
	e.pool.CheckAll()
	// The box dies *after* it was known, which is the shape of a real outage: rooter
	// already has its model list and keeps it, because a list from a box that is down
	// is still the truth about what that box serves.
	gone.srv.Close()
	e.pool.CheckAll()

	if b := e.pool.Lookup("icarus"); b == nil || b.Healthy {
		t.Fatal("a backend nobody can connect to reports itself healthy")
	}

	ask := func(model, session string) (*http.Response, string) {
		return e.do(withSession(postJSON("/v1/chat/completions", fmt.Sprintf(
			`{"model":%q,"messages":[{"role":"user","content":"x"}]}`, model)), session))
	}

	// Asking for a box by name, while that box is down.
	res, body := ask("icarus", "named-down")
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("asking for a box that is down got %d: %s; a 404 here reads as a client naming a model that does not exist",
			res.StatusCode, body)
	}
	if !strings.Contains(body, "unhealthy") || !strings.Contains(body, "icarus") {
		t.Errorf("the answer does not name the box that is down: %s", body)
	}
	if strings.Contains(body, "no backend serves model") {
		t.Errorf("a box outage was reported as a missing model: %s", body)
	}
	if res.Header.Get("Retry-After") == "" {
		t.Errorf("an outage answer with no Retry-After invites a client to give up instead of back off")
	}
	if n := live.genCounts(); n != 0 {
		t.Errorf("strata served %d generations for a request that named icarus; a box name is a pin, not a preference", n)
	}

	// The same truth through a retired name, which is where the confusion would be
	// worst: the client's configuration is not wrong, the machine is.
	res, body = ask("sushi", "retired-down")
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("a retired name for a down box got %d: %s", res.StatusCode, body)
	}
	if !strings.Contains(body, `asked for as`) || !strings.Contains(body, "sushi") || !strings.Contains(body, "icarus") {
		t.Errorf("the answer does not say the retired name means the box that is down: %s", body)
	}

	// The guard rail: a model that genuinely is not here is still a 404. Making every
	// failure a 503 would teach clients to retry a mistake forever.
	res, body = ask("qwen-not-a-model", "unknown-model")
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("an unknown model got %d: %s; only the named-box outage was supposed to change status", res.StatusCode, body)
	}
	if !strings.Contains(body, "no backend serves model") {
		t.Errorf("an unknown model stopped being described as one: %s", body)
	}

	// A model both boxes serve is served by the box that is up, and nothing about the
	// outage gets to refuse it.
	res, body = ask("qwen-tiny", "shared-model")
	if res.StatusCode != 200 {
		t.Fatalf("a real model got %d: %s", res.StatusCode, body)
	}
	if n := live.genCounts(); n == 0 {
		t.Errorf("the healthy box refused a model it serves because another box was down")
	}

	// Visibility, in all three places a person might look.
	time.Sleep(150 * time.Millisecond) // long enough that "how long has it been down" is not zero
	_, backends := e.do(get("/rooter/backends"))
	if !strings.Contains(backends, `"healthFails"`) || !strings.Contains(backends, `"downSince"`) {
		t.Errorf("/rooter/backends hides the outage: %s", backends)
	}
	_, index := e.do(get("/rooter"))
	if !strings.Contains(index, "failed check") {
		t.Errorf("the admin index does not mention how long icarus has been failing: %s", index)
	}
	_, metrics := e.do(get("/rooter/metrics"))
	if v := promLine(t, metrics, `rooter_backend_health_fails{backend="icarus"}`); v < 1 {
		t.Errorf("rooter_backend_health_fails for the down box is %v, want at least one failed probe", v)
	}
	if v := promLine(t, metrics, `rooter_backend_down_seconds{backend="icarus"}`); v <= 0 {
		t.Errorf("rooter_backend_down_seconds for the down box is %v, want a duration an alert can threshold", v)
	}
	if v := promLine(t, metrics, `rooter_backend_health_fails{backend="strata"}`); v != 0 {
		t.Errorf("rooter_backend_health_fails for the healthy box is %v, want 0", v)
	}
	if v := promLine(t, metrics, `rooter_backend_down_seconds{backend="strata"}`); v != 0 {
		t.Errorf("rooter_backend_down_seconds for the healthy box is %v, want 0", v)
	}
}

func TestABoxThatNeverAnsweredDoesNotBlindTheModelFilter(t *testing.T) {
	live := newFake(t, "strata", "qwen-tiny", "")
	// A backend nobody has ever reached: its inventory is unknown because it has
	// never told rooter anything, as opposed to a box that died after reporting one.
	e := newEnv(t, []string{"strata=" + live.url(), "phantom=http://127.0.0.1:9/v1"}, nil)
	e.pool.CheckAll()

	b := e.pool.Lookup("phantom")
	if b == nil || b.Healthy {
		t.Fatal("a backend that has never answered reports itself healthy")
	}
	if up := e.pool.Lookup("strata"); len(up.Models) == 0 {
		t.Fatal("the live backend has no model list, so the filter has nothing to work with")
	}

	ask := func(model, session string) (*http.Response, string) {
		return e.do(withSession(postJSON("/v1/chat/completions", fmt.Sprintf(
			`{"model":%q,"messages":[{"role":"user","content":"x"}]}`, model)), session))
	}

	// The trap this pins: an unknown inventory used to count as a reason to stay
	// lenient for everyone, so a dead box made every mistyped model id routable and
	// the live box answered it with whatever it had loaded. That is the silent model
	// swap the filter exists to prevent, arrived at through an outage.
	res, body := ask("qwen-not-a-model", "unknown-while-dead")
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("an unknown model got %d: %s while a backend was down; a live box answered a model it does not serve",
			res.StatusCode, body)
	}
	if n := live.genCounts(); n != 0 {
		t.Errorf("strata served %d generations for a model it does not list, excused by a dead box's unknown inventory", n)
	}

	// Naming the box that has never answered is still an outage answer, not a
	// missing-model answer: rooter configured it, it is simply not talking.
	res, body = ask("phantom", "named-never-answer")
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("naming a configured backend that has never answered got %d: %s", res.StatusCode, body)
	}
	if !strings.Contains(body, "unhealthy") {
		t.Errorf("the answer does not say the box is down: %s", body)
	}

	// And the model the live box really serves still works, outage or no outage.
	res, body = ask("qwen-tiny", "real-while-dead")
	if res.StatusCode != 200 {
		t.Fatalf("the model a live box serves got %d: %s", res.StatusCode, body)
	}
}

// promLine reads one sample out of the /rooter/metrics text.
func promLine(t *testing.T, metrics, sample string) float64 {
	t.Helper()
	for _, line := range strings.Split(metrics, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, sample+" ") {
			v, err := strconv.ParseFloat(strings.TrimPrefix(line, sample+" "), 64)
			if err != nil {
				t.Fatalf("sample %q has an unparseable value: %q", sample, line)
			}
			return v
		}
	}
	t.Fatalf("metrics do not contain the sample %q:\n%s", sample, metrics)
	return 0
}

// The other way a pool goes empty is a router that believes a hangup is an outage.
// Both boxes were healthy, neither had failed a probe, and rooter still answered
// "no healthy backend serves model auto" — seen live on 2026-11-11, with the fleet's
// Graphiti extraction queue draining into dropped memories behind it. The log that
// gave it away was two `marked unhealthy: context canceled` lines seconds apart, one
// per backend: clients abandoning long generations on a saturated box, and the retry
// replaying the same dead context onto the other box and marking that one too.
func TestAHungUpClientDoesNotTakeThePoolDownWithIt(t *testing.T) {
	slow := newFake(t, "strata", "qwen-tiny", "")
	slow.setLatency(3 * time.Second)
	other := newFake(t, "icarus", "qwen-tiny", "")
	e := newEnv(t, []string{"strata=" + slow.url(), "icarus=" + other.url()}, nil)
	e.pool.CheckAll()

	ctx, cancel := context.WithCancel(context.Background())
	// Named at the slow box, so the attempt is deterministic: "auto" would happily be
	// answered by the fast one and the test would cancel nothing.
	req := postJSON("/v1/chat/completions", `{"model":"strata","messages":[{"role":"user","content":"x"}]}`)
	req = req.WithContext(ctx)
	req.URL.Scheme = "http"
	req.URL.Host = e.addr()
	go func() {
		time.Sleep(250 * time.Millisecond)
		cancel()
	}()
	if _, err := e.srv.Client().Do(req); err == nil {
		t.Error("the hung-up request completed, so the test never exercised a cancellation")
	}
	// The round trip has to have actually reached the slow box first, or this proves
	// nothing about what a cancellation does to the pool.
	eventually(t, 2*time.Second, "the slow backend to have been asked", func() bool {
		return slow.genCounts() > 0
	})

	// The accounting for an abandonment happens when the handler unwinds, which is a
	// moment after the client's Do returns - and it happens *after* any decision to mark
	// the backend, so waiting for it is what makes the assertions below deterministic
	// rather than a race against the handler goroutine.
	eventually(t, 2*time.Second, "the hangup to be recorded as an abandonment (499), which is what proves rooter blamed the client and not the box", func() bool {
		n, _ := e.router.Stats()["aborted"].(int64)
		return n > 0
	})

	for _, name := range []string{"strata", "icarus"} {
		if b := e.pool.Lookup(name); b == nil || !b.Healthy {
			t.Errorf("%s is marked unhealthy because a client stopped listening: healthy=%v", name, b != nil && b.Healthy)
		}
	}
	if n := other.genCounts(); n > 0 {
		t.Errorf("a cancelled request was retried onto the second backend %d time(s); the context is already dead, so the retry buys nothing and marks a healthy box for it", n)
	}

	// And the pool has to still be able to answer somebody else.
	res, body := e.do(withSession(postJSON("/v1/chat/completions",
		`{"model":"auto","messages":[{"role":"user","content":"x"}]}`), "after-hangup"))
	if res.StatusCode != 200 {
		t.Fatalf("the request after a hangup got %d: %s", res.StatusCode, body)
	}
	if strings.Contains(body, "no healthy backend") {
		t.Errorf("one hung-up client emptied the pool: %s", body)
	}
}

// The guard rail on the guard rail: a box that actually dies mid-request still gets
// marked. Softening the cancellation case must not turn into rooter shrugging at real
// failures, because then a dead box keeps being picked and every client pays for it.
func TestABackendThatReallyDiesIsStillMarked(t *testing.T) {
	bad := newFake(t, "strata", "qwen-tiny", "")
	good := newFake(t, "icarus", "qwen-tiny", "")
	e := newEnv(t, []string{"strata=" + bad.url(), "icarus=" + good.url()}, nil)
	e.pool.CheckAll()
	bad.setBreak(true)

	// Named at the dying box, so the attempt is deterministic. A box name is a pin,
	// so there is nothing to retry onto and the client is told the truth.
	res, body := e.do(withSession(postJSON("/v1/chat/completions",
		`{"model":"strata","messages":[{"role":"user","content":"x"}]}`), "dying-box"))
	if res.StatusCode == 200 {
		t.Fatalf("a backend that closed the connection without answering returned 200: %s", body)
	}
	if b := e.pool.Lookup("strata"); b == nil || b.Healthy {
		t.Error("a backend that dropped the connection stayed marked healthy; a dead box must leave the rotation")
	}
	if b := e.pool.Lookup("icarus"); b == nil || !b.Healthy {
		t.Error("the box that was never asked anything got marked too, which is the cascade this change is about")
	}

	// And the survivor still answers.
	res, body = e.do(withSession(postJSON("/v1/chat/completions",
		`{"model":"icarus","messages":[{"role":"user","content":"x"}]}`), "survivor"))
	if res.StatusCode != 200 {
		t.Fatalf("the healthy backend got %d: %s", res.StatusCode, body)
	}
}

func TestRetryAfterBacksOffWithAProbeStreak(t *testing.T) {
	// A lone failed probe stays at 1s: one probe is not a pattern.
	if got := retryAfterSeconds(1, 15*time.Second); got != 1 {
		t.Errorf("retryAfterSeconds(1, 15s) = %d, want 1", got)
	}
	// A streak backs off to one probe interval, not the 1s a blip earns.
	if got := retryAfterSeconds(2, 15*time.Second); got != 15 {
		t.Errorf("retryAfterSeconds(2, 15s) = %d, want 15", got)
	}
	if got := retryAfterSeconds(9, 15*time.Second); got != 15 {
		t.Errorf("retryAfterSeconds(9, 15s) = %d, want 15 (interval, not the sum)", got)
	}
	// A large interval is capped so a permanently down box never asks to wait minutes.
	if got := retryAfterSeconds(3, 90*time.Second); got != 60 {
		t.Errorf("retryAfterSeconds(3, 90s) = %d, want 60", got)
	}
	// No probe cadence configured: the honest answer is 1.
	if got := retryAfterSeconds(3, 0); got != 1 {
		t.Errorf("retryAfterSeconds(3, 0) = %d, want 1", got)
	}
}

func TestNamedBoxOutageAdvertisesBackoff(t *testing.T) {
	live := newFake(t, "strata", "qwen-tiny", "")
	gone := newFake(t, "icarus", "qwen-tiny", "")
	e := newEnv(t, []string{"strata=" + live.url(), "icarus=" + gone.url()}, nil)
	e.pool.opts.HealthInterval = 7 * time.Second
	// Healthy baseline, then the box dies after rooter has seen it.
	e.pool.CheckAll()
	gone.srv.Close()
	for i := 0; i < 3; i++ {
		e.pool.CheckAll()
	}
	if b := e.pool.Lookup("icarus"); b == nil || b.HealthFails != 3 {
		t.Fatalf("expected HealthFails=3 after three failed rounds, got %+v", b)
	}
	res, body := e.do(withSession(postJSON("/v1/chat/completions",
		`{"model":"icarus","messages":[{"role":"user","content":"x"}]}`), "streak"))
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("asking for a box with a 3-probe streak got %d: %s", res.StatusCode, body)
	}
	if ra := res.Header.Get("Retry-After"); ra != "7" {
		t.Errorf("Retry-After = %q, want 7 (one probe interval for a 3-probe streak): %s", ra, body)
	}
	if v := live.genCounts(); v != 0 {
		t.Errorf("strata served %d generations for a request naming icarus", v)
	}
}

// A health check that answers is evidence a box is answering, not a verdict that it is
// well. Everything below is about that gap: a box flapping back on one good probe hurts,
// because rooter then hands a session to a llama.cpp still loading weights.
// -recover-passes and -recover-dwell close it; both default off, so nobody's behaviour
// changes unless they ask.

// dwellBox is a /models endpoint whose availability flips on demand, so probes can be
// driven by hand. HealthInterval stays zero everywhere below: no ticker, so a test that
// calls CheckAll has made exactly the probes it says it made.
type dwellBox struct {
	srv    *httptest.Server
	broken atomic.Bool
}

func newDwellBox(t *testing.T) *dwellBox {
	t.Helper()
	d := &dwellBox{}
	d.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/models") {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, "{\"backend\":\"box\"}")
			return
		}
		if d.broken.Load() {
			http.Error(w, "{\"error\":{\"message\":\"no llama.cpp here\"}}", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, "{\"object\":\"list\",\"data\":[{\"id\":\"qwen-tiny\"}]}")
	}))
	t.Cleanup(d.srv.Close)
	return d
}

func dwellPool(t *testing.T, d *dwellBox, opts PoolOpts) (*Pool, *safeBuf) {
	t.Helper()
	b, err := parseBackend("box="+d.srv.URL, 1)
	if err != nil {
		t.Fatalf("parseBackend: %v", err)
	}
	if opts.HealthTimeout == 0 {
		opts.HealthTimeout = 2 * time.Second
	}
	lb := &safeBuf{}
	return NewPool([]*Backend{b}, opts, d.srv.Client(), log.New(lb, "", 0)), lb
}

func boxHealthy(t *testing.T, p *Pool) bool {
	t.Helper()
	b := p.Lookup("box")
	if b == nil {
		t.Fatal("no backend named box")
	}
	return b.Healthy
}

// TestNoDwellByDefault is the promise that nothing changed for anyone who did not ask:
// one passing probe gives a box back, which is what every release before this did.
func TestNoDwellByDefault(t *testing.T) {
	d := newDwellBox(t)
	p, _ := dwellPool(t, d, PoolOpts{})
	d.broken.Store(true)
	p.CheckAll()
	if boxHealthy(t, p) {
		t.Fatal("a refused probe should have marked the box down")
	}
	d.broken.Store(false)
	p.CheckAll()
	if !boxHealthy(t, p) {
		t.Fatal("the first passing probe should restore a box when no dwell is configured")
	}
}

// TestRecoverPassesHoldTheBoxBack is the other side: rooter wants N consecutive passes
// before it believes a box.
func TestRecoverPassesHoldTheBoxBack(t *testing.T) {
	d := newDwellBox(t)
	p, lb := dwellPool(t, d, PoolOpts{RecoverPasses: 3})
	d.broken.Store(true)
	p.CheckAll()
	d.broken.Store(false)
	for i := 1; i <= 2; i++ {
		p.CheckAll()
		if boxHealthy(t, p) {
			t.Fatalf("box came back after %d passing probe(s); -recover-passes is 3", i)
		}
	}
	p.CheckAll()
	if !boxHealthy(t, p) {
		t.Fatal("box did not come back on the third passing probe")
	}
	// An operator has to be able to see why a live box is getting no traffic.
	if !strings.Contains(lb.String(), "stays out for 2 more pass(es)") {
		t.Errorf("no hold note logged; got: %s", lb.String())
	}
}

// TestRecoverDwellHoldsEvenAfterEnoughPasses separates the clock from the counter: with
// one pass allowed, dwell alone has to keep the box out. If this fails while the passes
// test passes, the two knobs have been collapsed into one.
func TestRecoverDwellHoldsEvenAfterEnoughPasses(t *testing.T) {
	d := newDwellBox(t)
	p, _ := dwellPool(t, d, PoolOpts{RecoverPasses: 1, RecoverDwell: time.Second})
	d.broken.Store(true)
	p.CheckAll()
	d.broken.Store(false)
	p.CheckAll() // the streak starts here; not a second has passed yet
	if boxHealthy(t, p) {
		t.Fatal("a 1s -recover-dwell was ignored: the first passing probe restored the box")
	}
	time.Sleep(1200 * time.Millisecond)
	p.CheckAll()
	if !boxHealthy(t, p) {
		t.Fatal("box did not come back once the dwell had elapsed")
	}
}

// TestAFailedProbeRestartsTheRecoveryStreak is the word "consecutive" earning its place:
// a box that answers every other probe must never be handed back.
func TestAFailedProbeRestartsTheRecoveryStreak(t *testing.T) {
	d := newDwellBox(t)
	p, _ := dwellPool(t, d, PoolOpts{RecoverPasses: 3})
	d.broken.Store(true)
	p.CheckAll()
	d.broken.Store(false)
	p.CheckAll() // streak 1 of 3
	d.broken.Store(true)
	p.CheckAll() // a failure starts the count again from zero
	for i := 1; i <= 2; i++ {
		d.broken.Store(false)
		p.CheckAll()
		if boxHealthy(t, p) {
			t.Fatalf("flapping box came back after %d pass(es) since the failure", i)
		}
	}
	d.broken.Store(false)
	p.CheckAll() // third consecutive pass since that failure
	if !boxHealthy(t, p) {
		t.Fatal("box did not come back on the third consecutive pass after a failed probe")
	}
}

// TestHealthyAgainNamesItsCause is about the last line of an outage. Two different restores
// used to print the same sentence: a box handed back on the first passing probe, and a box
// handed back only once rooter's own recovery evidence was satisfied. An operator reading
// the log could not tell whether -recover-passes and -recover-dwell had done anything at all.
func TestHealthyAgainNamesItsCause(t *testing.T) {
	cases := []struct {
		name string
		opts PoolOpts
		want string // substring the recovery line must carry; "" means it must carry none
	}{
		{"no dwell configured", PoolOpts{}, ""},
		// Not an exact count: the streak is bounded below by RecoverPasses but grows for as
		// long as the dwell keeps the box out (the exact number depends on wall-clock timing,
		// so asserting it would make the test timing-dependent). We only require the cause
		// clause to be present when dwell is configured.
		{"dwell configured", PoolOpts{RecoverPasses: 2, RecoverDwell: 300 * time.Millisecond}, "passing probe(s)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := newDwellBox(t)
			tc.opts.HealthInterval = 20 * time.Millisecond
			p, lb := dwellPool(t, d, tc.opts)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go p.HealthLoop(ctx)

			d.broken.Store(true)
			eventually(t, 2*time.Second, "the box to be marked down", func() bool { return !boxHealthy(t, p) })
			d.broken.Store(false)
			eventually(t, 3*time.Second, "the box to come back", func() bool { return boxHealthy(t, p) })
			line := recoveryLine(t, lb.String())
			if tc.want == "" {
				if strings.Contains(line, "evidence") {
					t.Errorf("recovery line claims evidence nobody asked for: %q", line)
				}
				return
			}
			if !strings.Contains(line, tc.want) {
				t.Errorf("recovery line does not name its cause; want %q in %q", tc.want, line)
			}
		})
	}
}

// recoveryLine pulls the one line out of a buffer that also holds probe chatter.
func recoveryLine(t *testing.T, log string) string {
	t.Helper()
	for _, l := range strings.Split(log, "\n") {
		if strings.Contains(l, "healthy again") {
			return l
		}
	}
	t.Fatalf("no recovery line in log: %s", log)
	return ""
}
