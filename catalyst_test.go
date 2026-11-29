package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// A catalyst is why a turn happened, and rooter is the last place that can be told
// about it. Human chat, a team-room custom_message, a scheduled job, an autoresume
// and a cache warm refresh all reach the proxy as the same POST under the same
// session header, so the only honest thing rooter can do is carry the runner's own
// statement without editing it. Most of what these tests check is what this change
// is not allowed to do: invent a value, invent a meaning, or move a request
// somewhere it would not otherwise have gone.

// catalystChat is the request every one of these tests sends: a plain generation
// on the "auto" alias, because the only thing that varies between them is the
// catalyst. chatBody belongs to the routing tests and asks for a named model.
const catalystChat = `{"model":"auto","messages":[{"role":"user","content":"x"}]}`

func chatTurn(session string) *http.Request {
	return withSession(postJSON("/v1/chat/completions", catalystChat), session)
}

func withCatalyst(r *http.Request, v string) *http.Request {
	r.Header.Set("X-Turn-Catalyst", v)
	return r
}

// Pulls the whole ring as generic maps, because the point of several of these
// tests is whether a key appears in the JSON at all.
func eventRecords(t *testing.T, e *testEnv) []map[string]any {
	t.Helper()
	res, page := e.do(get("/rooter/events"))
	if res.StatusCode != 200 {
		t.Fatalf("events status %d %s", res.StatusCode, page)
	}
	var out struct {
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal([]byte(page), &out); err != nil {
		t.Fatalf("events page: %v\n%s", err, page)
	}
	return out.Events
}

// Values are copied, not interpreted: a catalyst rooter has never seen is stored
// exactly as it was sent, including punctuation and spacing a validator would have
// rejected.
func TestCatalystIsCopiedVerbatimIncludingValuesRooterDoesNotKnow(t *testing.T) {
	s := richFake(t, "strata", "qwen-model")
	e := newEnv(t, []string{"strata=" + s.URL}, nil)
	e.pool.CheckAll()

	want := []string{
		"human_chat",
		"custom_message",
		"schedule",
		"autoresume",
		"warm_refresh",
		"something nobody has named: with spaces and :colon:",
		"пшениça",
	}
	for i, c := range want {
		res, out := e.do(withCatalyst(chatTurn("cat"+itoa(int64(i))), c))
		if res.StatusCode != 200 {
			t.Fatalf("status %d %s", res.StatusCode, out)
		}
	}

	recs := eventRecords(t, e)
	if len(recs) != len(want) {
		t.Fatalf("ring holds %d records, want %d", len(recs), len(want))
	}
	for i, c := range want {
		got, ok := recs[i]["catalyst"]
		if !ok {
			t.Errorf("record %d has no catalyst field at all", i)
			continue
		}
		if got != c {
			t.Errorf("catalyst = %q, want the value as sent %q", got, c)
		}
		if trunc, _ := recs[i]["catalyst_truncated"].(bool); trunc {
			t.Errorf("catalyst %q was marked truncated", c)
		}
	}
}

// An absent header is recorded as nothing, not as "unknown" and not as "human": a
// logger has to be able to tell a runner that knows its catalyst from one that
// does not, and a default string would erase that difference permanently.
func TestAbsentCatalystStaysAbsent(t *testing.T) {
	s := richFake(t, "strata", "qwen-model")
	e := newEnv(t, []string{"strata=" + s.URL}, nil)
	e.pool.CheckAll()

	_, out := e.do(chatTurn("none"))
	// Same rule on the body rooter injects, since it is the same record.
	if strings.Contains(out, "catalyst") {
		t.Errorf("the injected rooter object invented a catalyst: %s", out)
	}
	for _, rec := range eventRecords(t, e) {
		if _, ok := rec["catalyst"]; ok {
			t.Errorf("record carries a catalyst for a request that sent none: %v", rec["catalyst"])
		}
		if _, ok := rec["catalyst_truncated"]; ok {
			t.Errorf("record carries catalyst_truncated for a request that sent none")
		}
	}

	// An empty value is the same statement as no header at all. It is recorded as
	// absent rather than as "", because two spellings of "did not say" would hand
	// a consumer a distinction that does not exist.
	e.do(withCatalyst(chatTurn("empty"), ""))
	for _, rec := range eventRecords(t, e) {
		if v, ok := rec["catalyst"]; ok {
			t.Errorf("an empty catalyst was recorded as %v, want the field absent", v)
		}
	}
}

// The header must not move a request. Catalyst is attribution, so the same call
// with and without it has to take the same slot on the same backend and produce the
// same session binding.
func TestCatalystChangesNothingAboutWhereACallGoes(t *testing.T) {
	s := richFake(t, "strata", "qwen-model")
	other := richFake(t, "sushi", "qwen-model")
	e := newEnv(t, []string{"strata=" + s.URL, "sushi=" + other.URL}, nil)
	e.pool.CheckAll()

	plain, _ := e.do(chatTurn("route"))
	labelled, _ := e.do(withCatalyst(chatTurn("route"), "custom_message"))

	for _, name := range []string{"X-Rooter-Backend", "X-Rooter-Route", "X-Rooter-Model"} {
		want, got := plain.Header.Get(name), labelled.Header.Get(name)
		if got != want {
			t.Errorf("%s = %q with a catalyst, %q without: attribution moved a request", name, got, want)
		}
	}

	recs := eventRecords(t, e)
	if len(recs) != 2 {
		t.Fatalf("ring holds %d records, want 2", len(recs))
	}
	if recs[0]["key"] != recs[1]["key"] || recs[0]["key_source"] != recs[1]["key_source"] {
		t.Errorf("session binding changed with a catalyst: %v/%v vs %v/%v",
			recs[0]["key"], recs[0]["key_source"], recs[1]["key"], recs[1]["key_source"])
	}
	if recs[0]["backend"] != recs[1]["backend"] {
		t.Errorf("backend changed: %v vs %v", recs[0]["backend"], recs[1]["backend"])
	}
}

// A header is the cheapest way for a client to make a proxy hold a gigabyte, so the
// one thing rooter does edit is length - and the edit is announced rather than
// passed off as the value that was sent.
func TestLongCatalystIsTruncatedAndSaysSo(t *testing.T) {
	s := richFake(t, "strata", "qwen-model")
	e := newEnv(t, []string{"strata=" + s.URL}, nil)
	e.pool.CheckAll()

	e.do(withCatalyst(chatTurn("long"), strings.Repeat("a", 4000)))
	// Rune-bounded, not byte-bounded: cutting a UTF-8 value mid-rune would hand a
	// consumer a string no JSON reader can print.
	e.do(withCatalyst(chatTurn("long2"), strings.Repeat("пшениçaé", 200)))

	recs := eventRecords(t, e)
	if len(recs) != 2 {
		t.Fatalf("ring holds %d records, want 2", len(recs))
	}
	for _, rec := range recs {
		v, ok := rec["catalyst"].(string)
		if !ok {
			t.Fatalf("no catalyst recorded: %v", rec)
		}
		if n := len([]rune(v)); n != catalystMaxLen {
			t.Errorf("catalyst kept %d runes, want the bound %d", n, catalystMaxLen)
		}
		if trunc, _ := rec["catalyst_truncated"].(bool); !trunc {
			t.Errorf("a truncated catalyst did not say it was truncated")
		}
		if _, err := json.Marshal(v); err != nil {
			t.Errorf("truncation produced something that is not a valid JSON string: %v", err)
		}
	}
}

// Catalyst is deliberately not a metric label. The field is open to any value a
// runner invents, and every distinct value a Prometheus label has ever seen is a
// series that lives forever: a decision logger reads this off /rooter/events, and a
// cardinality blowout would be paid for by everyone using /rooter/metrics.
func TestCatalystIsNotPrometheusLabelCardinality(t *testing.T) {
	s := richFake(t, "strata", "qwen-model")
	e := newEnv(t, []string{"strata=" + s.URL}, nil)
	e.pool.CheckAll()

	for _, c := range []string{"human_chat", "custom_message", "schedule", "invented-value-1", "invented-value-2"} {
		e.do(withCatalyst(chatTurn("lbl"), c))
	}
	res, m := e.do(get("/rooter/metrics"))
	if res.StatusCode != 200 {
		t.Fatalf("metrics status %d", res.StatusCode)
	}
	if strings.Contains(m, "catalyst") {
		t.Errorf("catalyst leaked into the metrics as a label:\n%s", m)
	}
}
