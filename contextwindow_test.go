package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

// The failure this whole file exists for: a consumer had no way to learn a box's
// context window before sending a near-window prompt, so the first evidence it would
// ever get was a 400 from the runner. Rooter already fetches /models on every health
// check and can ask the box for /props, so the answer should be published - as the
// claim it is, with its source attached.

// winFake is a backend that answers /models, and optionally /props, the way one of
// the real boxes does. propsHits counts every /props request so a test can prove the
// probe is cached rather than run on every check.
type winFake struct {
	srv        *httptest.Server
	models     string // the whole /models body; "" means 404
	props      string // the whole /props body; "" means 404
	propsAuth  string // when set, /props demands this bearer token
	mu         sync.Mutex
	propsHits  int
	modelsHits int
}

func (f *winFake) hits() (props, models int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.propsHits, f.modelsHits
}

func newWinFake(t *testing.T, models, props, propsAuth string) *winFake {
	t.Helper()
	f := &winFake{models: models, props: props, propsAuth: propsAuth}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(path, "/models"):
			f.modelsHits++
			if f.models == "" {
				http.Error(w, `{"error":"no model list"}`, http.StatusNotFound)
				return
			}
			io.WriteString(w, f.models)
		case strings.HasSuffix(path, "/props"):
			f.propsHits++
			if f.propsAuth != "" && r.Header.Get("Authorization") != "Bearer "+f.propsAuth {
				http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
				return
			}
			if f.props == "" {
				http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
				return
			}
			io.WriteString(w, f.props)
		default:
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func TestContextWindowFieldsReadsBothPropsShapes(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
		src  string
	}{
		// The shape llama.cpp documents today: the running defaults, nested.
		{"nested under default_generation_settings",
			`{"default_generation_settings":{"n_ctx":131072,"n_parallel":4,"model":"m"}}`,
			131072, CtxSrcPropsNested},
		// The shape older builds and their derivatives use: flat at the top.
		{"top level",
			`{"n_ctx":131072,"n_parallel":4,"generation_settings":{"temp":0.7}}`,
			131072, CtxSrcProps},
		{"both, and the top-level one is the box's own headline number",
			`{"n_ctx":32768,"default_generation_settings":{"n_ctx":131072}}`,
			32768, CtxSrcProps},
		{"quoted, because some builds quote it",
			`{"n_ctx":"16384"}`, 16384, CtxSrcProps},
		{"a real MLX-scale window survives the read",
			`{"models":[{"model":"m","max_model_len":16777216}]}`, 0, ""},
		// Unknown has to stay unknown. Every one of these is a document rooter cannot
		// read a window out of, and each must come back as (0, "") rather than a guess.
		{"no n_ctx anywhere", `{"default_generation_settings":{"n_parallel":1},"model":"m"}`, 0, ""},
		{"n_ctx null", `{"n_ctx":null}`, 0, ""},
		{"n_ctx zero is not a window", `{"n_ctx":0}`, 0, ""},
		{"nested n_ctx zero is not a window", `{"default_generation_settings":{"n_ctx":0}}`, 0, ""},
		{"n_ctx is a string that is not a number", `{"n_ctx":"lots"}`, 0, ""},
		{"n_ctx is an object", `{"n_ctx":{"per_slot":4096}}`, 0, ""},
		{"n_ctx too large to be a token count", `{"n_ctx":9223372036854775807}`, 0, ""},
		{"malformed json", `{"default_generation_settings":`, 0, ""},
		{"not an object at all", `["n_ctx"]`, 0, ""},
		{"empty body", ``, 0, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, src := contextWindowFields([]byte(c.body))
			if got != c.want || src != c.src {
				t.Errorf("contextWindowFields(%s) = (%d, %q), want (%d, %q)", c.body, got, src, c.want, c.src)
			}
		})
	}
}

func TestPropsURLStripsTheAPIPrefix(t *testing.T) {
	cases := []struct{ base, want string }{
		{"http://strata.local:8088/v1", "http://strata.local:8088/props"},
		{"http://strata.local:8088/v1/", "http://strata.local:8088/props"},
		{"http://eddie.local:8080", "http://eddie.local:8080/props"},
		{"http://host:9000/openai/v1", "http://host:9000/openai/props"},
		{"http://host:9000/llama", "http://host:9000/llama/props"},
	}
	for _, c := range cases {
		u, err := url.Parse(c.base)
		if err != nil {
			t.Fatal(err)
		}
		if got := propsURL(u); got != c.want {
			t.Errorf("propsURL(%s) = %q, want %q: /v1/props is a 404 on every llama.cpp box", c.base, got, c.want)
		}
	}
}

// The two publication points a consumer reads, on the MLX-shaped box: no /props at
// all, but max_model_len on every entry of the model list rooter fetches anyway.
func TestMLXWindowComesFromTheModelsListItAlreadyFetches(t *testing.T) {
	f := newWinFake(t, `{"object":"list","data":[{"id":"mlx-model","max_model_len":16777216}]}`, "", "")
	e := newEnv(t, []string{"sushi=" + f.srv.URL}, nil)
	e.pool.CheckAll()

	if props, _ := f.hits(); props != 0 {
		t.Errorf("/props was probed %d time(s) on a box whose models list already advertised a window: an extra probe is a probe that buys nothing", props)
	}

	_, body := e.do(get("/v1/models"))
	info := catalogInfo(t, body, "mlx-model")
	if got := info["context_window"]; got != float64(16777216) {
		t.Errorf("context_window = %v, want the 16777216 the box advertises; body: %s", got, body)
	}
	if got := info["context_window_source"]; got != CtxSrcModels {
		t.Errorf("context_window_source = %v, want %q: an advertised number is not the same claim as a configured n_ctx", got, CtxSrcModels)
	}

	_, stats := e.do(get("/rooter/stats"))
	doc := map[string]any{}
	if err := json.Unmarshal([]byte(stats), &doc); err != nil {
		t.Fatal(err)
	}
	entries, _ := doc["backends"].([]any)
	if len(entries) != 1 {
		t.Fatalf("expected one backend entry in /rooter/stats, got %s", stats)
	}
	row := entries[0].(map[string]any)
	if row["contextWindow"] != float64(16777216) {
		t.Errorf("/rooter/stats contextWindow = %v, want 16777216", row["contextWindow"])
	}
	if row["contextWindowSource"] != CtxSrcModels {
		t.Errorf("/rooter/stats contextWindowSource = %v, want %q", row["contextWindowSource"], CtxSrcModels)
	}
}

// The strata shape: /props at the box root, behind a token, and a /v1-prefixed Base
// that must not turn into /v1/props. The window comes from the server's own config,
// so it outranks anything the models list could advertise.
func TestPropsWindowIsReadAtTheBoxRootAndOutranksTheAdvertisement(t *testing.T) {
	// The box answers /props only at its root and only with the configured token, which
	// is exactly how the real llama.cpp box behaves behind an /v1-prefixed Base.
	f := newWinFake(t, `{"object":"list","data":[{"id":"qwen-model"}]}`,
		`{"default_generation_settings":{"n_ctx":131072,"n_parallel":4}}`, "sekrit")
	e := newEnv(t, []string{"strata=http://" + f.srv.Listener.Addr().String() + "/v1,token=sekrit"}, nil)
	e.pool.CheckAll()

	if props, _ := f.hits(); props != 1 {
		t.Errorf("/props was asked for %d time(s), want exactly 1: the answer has to be cached per backend", props)
	}

	b := e.pool.Lookup("strata")
	if b == nil {
		t.Fatal("Lookup(strata) found nothing")
	}
	if b.ContextWindow != 131072 {
		t.Errorf("ContextWindow = %d, want the 131072 from default_generation_settings.n_ctx", b.ContextWindow)
	}
	if b.CtxSource != CtxSrcPropsNested {
		t.Errorf("CtxSource = %q, want %q", b.CtxSource, CtxSrcPropsNested)
	}

	_, body := e.do(get("/v1/models"))
	info := catalogInfo(t, body, "qwen-model")
	if info["context_window"] != float64(131072) {
		t.Errorf("context_window = %v, want 131072; body: %s", info["context_window"], body)
	}
	if info["context_window_source"] != CtxSrcPropsNested {
		t.Errorf("context_window_source = %v, want %q", info["context_window_source"], CtxSrcPropsNested)
	}

}

// A box that publishes neither shape gets no field at all. This is the rule that
// keeps rooter from being the thing that invents a 131072.
func TestUnknownWindowIsPublishedAsNothing(t *testing.T) {
	f := newWinFake(t, `{"object":"list","data":[{"id":"silent-model"}]}`, ``, "")
	e := newEnv(t, []string{"quiet=" + f.srv.URL}, nil)
	e.pool.CheckAll()

	_, body := e.do(get("/v1/models"))
	info := catalogInfo(t, body, "silent-model")
	if _, ok := info["context_window"]; ok {
		t.Errorf("context_window was published for a box that reports none: %s", body)
	}
	if _, ok := info["context_window_source"]; ok {
		t.Errorf("context_window_source was published with no window behind it: %s", body)
	}

	_, stats := e.do(get("/rooter/stats"))
	doc := map[string]any{}
	if err := json.Unmarshal([]byte(stats), &doc); err != nil {
		t.Fatal(err)
	}
	row := doc["backends"].([]any)[0].(map[string]any)
	if _, ok := row["contextWindow"]; ok {
		t.Errorf("/rooter/stats published a context window for a box that reports none: %s", stats)
	}

	// A 404 on /props is a negative result worth caching, not a probe to repeat.
	before := f.propsHits
	e.pool.CheckAll()
	e.pool.CheckAll()
	if after := f.propsHits; after != before {
		t.Errorf("/props was probed %d more time(s) by two later checks after a 404, want 0: the failure has to be cached too", after-before)
	}
}

// One probe per backend for a whole ctxProbeInterval, no matter how many health
// checks run: the loop must not turn a 404 into a permanent tax on every box.
func TestPropsProbeIsCachedPerBackend(t *testing.T) {
	f := newWinFake(t, `{"object":"list","data":[{"id":"m"}]}`,
		`{"n_ctx":8192}`, "")
	e := newEnv(t, []string{"box=" + f.srv.URL}, nil)
	for i := 0; i < 5; i++ {
		e.pool.CheckAll()
	}
	if props, models := f.hits(); props != 1 || models != 5 {
		t.Errorf("after 5 checks: %d /props probe(s) and %d /models fetch(es), want 1 and 5 - the window is asked for once and then read from the cache", props, models)
	}
	b := e.pool.Lookup("box")
	if b.ContextWindow != 8192 || b.CtxSource != CtxSrcProps {
		t.Errorf("ContextWindow/CtxSource = %d/%q, want 8192/%q", b.ContextWindow, b.CtxSource, CtxSrcProps)
	}
}

// The strictness of windowOf: rooter picks the box, so a number that is only true of
// some of them must not be published on their behalf.
func TestSharedModelPublishesAWindowOnlyWhenEveryBoxAgrees(t *testing.T) {
	cases := []struct {
		name string
		bs   []*Backend
		want int
		src  string
	}{
		{"one box with a props window", []*Backend{{Name: "a", ContextWindow: 131072, CtxSource: CtxSrcPropsNested}}, 131072, CtxSrcPropsNested},
		{"two boxes advertising the same number", []*Backend{
			{Name: "a", ModelCtx: map[string]int{"m": 16384}, CtxSource: CtxSrcModels},
			{Name: "b", ModelCtx: map[string]int{"m": 16384}, CtxSource: CtxSrcModels},
		}, 16384, CtxSrcModels},
		{"a per-model advertisement wins over the box-level number", []*Backend{
			{Name: "a", ModelCtx: map[string]int{"m": 32768}, ContextWindow: 131072, CtxSource: CtxSrcPropsNested},
		}, 32768, CtxSrcModels},
		{"disagreement is withheld", []*Backend{
			{Name: "a", ContextWindow: 131072, CtxSource: CtxSrcPropsNested},
			{Name: "b", ContextWindow: 16384, CtxSource: CtxSrcPropsNested},
		}, 0, ""},
		{"a box that says nothing is not covered by the others", []*Backend{
			{Name: "a", ContextWindow: 131072, CtxSource: CtxSrcPropsNested},
			{Name: "b"},
		}, 0, ""},
		{"an advertised number and a configured one are different claims", []*Backend{
			{Name: "a", ContextWindow: 131072, CtxSource: CtxSrcPropsNested},
			{Name: "b", ModelCtx: map[string]int{"m": 131072}, CtxSource: CtxSrcModels},
		}, 0, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, src := windowOf(c.bs, "m")
			if got != c.want || src != c.src {
				t.Errorf("windowOf = (%d, %q), want (%d, %q)", got, src, c.want, c.src)
			}
		})
	}
}

// The per-backend number is the window a caller gets by accident when it names the
// box, which is the default model's; when that one advertises nothing, the smallest
// advertised window on the box is the only bound that is true of all of them.
func TestBackendWindowIsTheDefaultModelsThenTheTightest(t *testing.T) {
	b := &Backend{ModelCtx: map[string]int{"wide": 16777216, "narrow": 32768}, DefaultModel: "wide"}
	if n, src := windowFor(b); n != 16777216 || src != CtxSrcModels {
		t.Errorf("windowFor = (%d, %q), want the default model's 16777216", n, src)
	}
	b.DefaultModel = "unnamed"
	if n, _ := windowFor(b); n != 32768 {
		t.Errorf("windowFor = %d, want the tightest advertised window (32768) when the default model advertises none", n)
	}
	if n, src := windowFor(&Backend{}); n != 0 || src != "" {
		t.Errorf("windowFor on a box with no advertisement = (%d, %q), want (0, \"\")", n, src)
	}
}

// catalogInfo digs one model's rooter block out of a /v1/models answer.
func catalogInfo(t *testing.T, body, id string) map[string]any {
	t.Helper()
	var doc struct {
		Data []struct {
			ID     string         `json:"id"`
			Rooter map[string]any `json:"rooter"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatalf("bad /v1/models json: %v\n%s", err, body)
	}
	for _, e := range doc.Data {
		if e.ID == id {
			return e.Rooter
		}
	}
	t.Fatalf("model %q is not in the catalog: %s", id, body)
	return nil
}

// A box that advertises different windows per model must publish the one that belongs
// to each id, not one number for all of them.
func TestPerModelAdvertisementsStayAttachedToTheirOwnModel(t *testing.T) {
	f := newWinFake(t, `{"object":"list","data":[`+
		`{"id":"wide-model","max_model_len":16777216},{"id":"narrow-model","max_model_len":32768}]}`, "", "")
	e := newEnv(t, []string{"mlx=" + f.srv.URL}, nil)
	e.pool.CheckAll()

	_, body := e.do(get("/v1/models"))
	if got := catalogInfo(t, body, "wide-model")["context_window"]; got != float64(16777216) {
		t.Errorf("wide-model context_window = %v, want 16777216; body: %s", got, body)
	}
	if got := catalogInfo(t, body, "narrow-model")["context_window"]; got != float64(32768) {
		t.Errorf("narrow-model context_window = %v, want the 32768 it advertises itself: body: %s", got, body)
	}
	b := e.pool.Lookup("mlx")
	if b.DefaultModel != "wide-model" {
		t.Fatalf("DefaultModel = %q, want the first id in document order", b.DefaultModel)
	}
}
