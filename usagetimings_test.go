package main

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
)

// omlx reports its timings inside `usage`, in seconds, and sends no top-level
// `timings` object at all. rooter used to read only the llama.cpp shape, so every
// sushi call arrived with no prefill_ms, no decode_ms, no prefill_tok_s and no
// cache_hit_rate - and the load model then priced a warm cache restore as though it
// were fresh prefill, which is how a box ended up publishing absurd tok/s.
//
// These fixtures are the captures that started it, taken from sushi (omlx) on
// 2026-12-11 through the same prompt three times: the first call cold, the next two
// warm off the same prefix. The prompt is 27,385 tokens and 27,381 of it came back
// out of the KV cache on the warm calls, so the whole point of the pair is visible
// in one number: 34.05 s of real evaluation against 0.57 s of restore.
const (
	omlxColdBody = `{"id":"chatcmpl-4ac2e04d","object":"chat.completion","created":1796953824,
		"model":"mtplx-inkling-2-mini-optimized-quality-fp16",
		"choices":[{"index":0,"message":{"role":"assistant"},"finish_reason":"length"}],
		"usage":{"prompt_tokens":27385,"completion_tokens":8,"total_tokens":27393,
			"input_tokens":27385,"output_tokens":8,
			"prompt_tokens_details":{"cached_tokens":0},
			"completion_tokens_details":{"reasoning_tokens":8},
			"time_to_first_token":34.05,"total_time":34.23,
			"prompt_eval_duration":34.05,"generation_duration":0.18,
			"prompt_tokens_per_second":804.27,"generation_tokens_per_second":45.4}}`

	omlxWarmBody = `{"id":"chatcmpl-8f2b7c9d","object":"chat.completion","created":1796953831,
		"model":"mtplx-inkling-2-mini-optimized-quality-fp16",
		"choices":[{"index":0,"message":{"role":"assistant"},"finish_reason":"length"}],
		"usage":{"prompt_tokens":27385,"completion_tokens":8,"total_tokens":27393,
			"input_tokens":27385,"output_tokens":8,
			"prompt_tokens_details":{"cached_tokens":27381},
			"completion_tokens_details":{"reasoning_tokens":8},
			"time_to_first_token":0.57,"total_time":0.69,
			"prompt_eval_duration":0.57,"generation_duration":0.12,
			"prompt_tokens_per_second":7.05,"generation_tokens_per_second":65.71}}`
)

// absorbed runs one body through the ingest path and hands back the record, with the
// backend and id ObserveLoad and the event ring would need.
func absorbed(t *testing.T, body string) *callRecord {
	t.Helper()
	c := &callRecord{ID: "ingest", Backend: "sushi", Status: 200}
	c.absorbJSON([]byte(body))
	return c
}

func TestOmlxColdCallIsPricedByTheWorkItDid(t *testing.T) {
	c := absorbed(t, omlxColdBody)

	// 34.05 seconds, not 0.034 and not 34. The field is named duration and omlx
	// states it in seconds; every other *_ms on this record is milliseconds, so the
	// conversion is a multiplication and getting it backwards is a factor of 10^6.
	if c.PrefillMs == nil {
		t.Fatal("prefill_ms is absent on a cold omlx call: rooter read no timings at all")
	}
	if got := *c.PrefillMs; got != 34050 {
		t.Errorf("prefill_ms = %v, want 34050 (34.05 s)", got)
	}
	if got := *c.DecodeMs; got != 180 {
		t.Errorf("decode_ms = %v, want 180 (0.18 s)", got)
	}
	if got := *c.PrefillTokS; !near(got, 804.27, 0.001) {
		t.Errorf("prefill_tok_s = %v, want the 804.27 omlx stated", got)
	}
	if got := *c.DecodeTokS; !near(got, 45.4, 0.001) {
		t.Errorf("decode_tok_s = %v, want the 45.4 omlx stated", got)
	}
	if got := *c.PromptTokensComputed; got != 27385 {
		t.Errorf("prompt_tokens_computed = %d, want 27385: nothing was cached", got)
	}
	if c.PromptTokensDerived {
		t.Error("prompt_tokens was published by omlx itself, so nothing was reconstructed")
	}
	if c.TimingSource != "usage" {
		t.Errorf("timing_source = %q, want \"usage\"", c.TimingSource)
	}
	// A cold call cached nothing, and a cache hit rate of zero has to be published
	// as a zero: a gate reading a missing key as "fast" would mis-arm on exactly
	// this call.
	if c.CacheHitRate == nil {
		t.Fatal("cache_hit_rate is absent on a cold call; a zero must still be published")
	}
	if got := *c.CacheHitRate; got != 0 {
		t.Errorf("cache_hit_rate = %v, want 0", got)
	}
}

// TestOmlxWarmCallIsNotPricedAsFreshWork is the case that produced the bogus tok/s:
// 27,381 of a 27,385 token prompt came back out of the KV cache in 0.57 s. Priced
// against the prompt it looks like 48,036 tok/s; priced against the tokens actually
// evaluated it is the 7.05 omlx itself states.
func TestOmlxWarmCallIsNotPricedAsFreshWork(t *testing.T) {
	c := absorbed(t, omlxWarmBody)

	if c.PrefillMs == nil || *c.PrefillMs != 570 {
		t.Fatalf("prefill_ms = %v, want 570 (0.57 s)", c.PrefillMs)
	}
	if got := *c.PromptTokensComputed; got != 4 {
		t.Errorf("prompt_tokens_computed = %d, want 4 (27385 prompt - 27381 cached)", got)
	}
	if got := *c.PrefillTokS; !near(got, 7.05, 0.001) {
		t.Errorf("prefill_tok_s = %v, want the 7.05 omlx stated", got)
	}
	// The number this bug invented: cached tokens divided by the restore window.
	// 27381/0.57 = 48,036 tok/s, which is what a warm call looked like when rooter
	// had no timing for it and fell back to its own clock.
	if near(*c.PrefillTokS, 27381.0/0.57, 0.5) {
		t.Errorf("prefill_tok_s = %v is the cached/window figure rooter must never publish", *c.PrefillTokS)
	}
	if c.CacheHitRate == nil {
		t.Fatal("cache_hit_rate is absent on a warm omlx call: the derivation is still behind a timings gate")
	}
	if got, want := *c.CacheHitRate, 27381.0/27385.0; math.Abs(got-want) > 1e-9 {
		t.Errorf("cache_hit_rate = %v, want %v", got, want)
	}
	if c.TimingSource != "usage" {
		t.Errorf("timing_source = %q, want \"usage\"", c.TimingSource)
	}
	// The prompt total omlx sent is left exactly as sent. Nothing here reconstructs a
	// third number from two measurements.
	if got := *c.PromptTokens; got != 27385 {
		t.Errorf("prompt_tokens = %d, want the 27385 omlx sent unchanged", got)
	}
	if c.PromptTokensDerived {
		t.Error("prompt_tokens_derived is set on a row where rooter invented nothing")
	}
}

// TestUsageTimingsAreMillisecondsNotSeconds pins the unit conversion itself, with
// values chosen so that every wrong reading of the field lands on a different number
// and none of them is accidentally right.
func TestUsageTimingsAreMillisecondsNotSeconds(t *testing.T) {
	c := absorbed(t, `{"usage":{"prompt_tokens":1000,"completion_tokens":10,
		"prompt_tokens_details":{"cached_tokens":0},
		"prompt_eval_duration":34.05,"generation_duration":12.5,
		"prompt_tokens_per_second":29.37,"generation_tokens_per_second":0.8}}`)

	cases := []struct {
		name  string
		got   float64
		want  float64
		wrong []float64
	}{
		{"prefill_ms", *c.PrefillMs, 34050, []float64{0.034, 34, 34050000, 3405}},
		{"decode_ms", *c.DecodeMs, 12500, []float64{0.0125, 12.5, 12500000, 1250}},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want exactly %v", tc.name, tc.got, tc.want)
		}
		for _, wrong := range tc.wrong {
			if tc.got == wrong {
				t.Errorf("%s = %v is a misreading of a second-denominated field", tc.name, wrong)
			}
		}
	}
	// Stated rates are published as stated: rooter carries omlx's arithmetic rather
	// than recomputing it from a denominator it may disagree with.
	if got := *c.PrefillTokS; got != 29.37 {
		t.Errorf("prefill_tok_s = %v, want the stated 29.37", got)
	}
	if got := *c.DecodeTokS; got != 0.8 {
		t.Errorf("decode_tok_s = %v, want the stated 0.8", got)
	}
}

// TestUsageTimingsRejectWhatIsNotAMeasurement covers the values that would otherwise
// be published as though a runner had measured them. Each field is judged on its own:
// a duration rooter will not publish does not drag a separately-stated rate down with
// it, and a rate rooter will not publish does not make the durations unreadable.
func TestUsageTimingsRejectWhatIsNotAMeasurement(t *testing.T) {
	c := absorbed(t, `{"usage":{"prompt_tokens":100,"prompt_eval_duration":-1,
		"prompt_tokens_per_second":10}}`)
	if c.PrefillMs != nil {
		t.Errorf("prefill_ms = %v from a negative duration, want nothing published", *c.PrefillMs)
	}
	if c.PrefillTokS == nil || *c.PrefillTokS != 10 {
		t.Errorf("prefill_tok_s = %v, want the stated 10: the bad duration is its own field", c.PrefillTokS)
	}

	c = absorbed(t, `{"usage":{"prompt_tokens":100,"prompt_eval_duration":34.05,
		"prompt_tokens_per_second":-10}}`)
	if c.PrefillTokS != nil {
		t.Errorf("prefill_tok_s = %v from a negative rate, want nothing published", *c.PrefillTokS)
	}
	if c.PrefillMs == nil || *c.PrefillMs != 34050 {
		t.Errorf("prefill_ms = %v, want 34050: the bad rate is its own field", c.PrefillMs)
	}

	// A body with counts and no timing at all is not an omlx timings report, and the
	// row must stay as unreadable as it was before this support existed rather than
	// claiming a source it did not have.
	c = absorbed(t, `{"usage":{"prompt_tokens":100,"completion_tokens":5,
		"prompt_tokens_details":{"cached_tokens":10}}}`)
	if c.TimingSource != "" {
		t.Errorf("timing_source = %q on a row with no timing of any shape", c.TimingSource)
	}
	if c.PrefillMs != nil || c.PrefillTokS != nil || c.PromptTokensComputed != nil {
		t.Error("a usage block with no timing published numbers rooter did not read")
	}
}

// TestTimingSourceSaysWhichShapeWasRead puts the answer on the /rooter/events wire.
// Two runners on this fleet publish timings in two places in two units, and a row
// that cannot say which produced it cannot be audited - or trusted after one of the
// two changes underneath rooter.
func TestTimingSourceSaysWhichShapeWasRead(t *testing.T) {
	r := newRingRouter(t, 16)
	r.events.push(absorbed(t, omlxWarmBody))

	llama := &callRecord{ID: "llama", Backend: "strata", Status: 200}
	llama.absorbJSON([]byte(`{"timings":{"prompt_n":93857,"cache_n":0,"prompt_ms":62011.7,
		"prompt_per_second":1513.5,"predicted_n":1689,"predicted_ms":27010.5}}`))
	r.events.push(llama)

	unmeasured := &callRecord{ID: "unmeasured", Backend: "strata", Status: 200}
	r.events.push(unmeasured)

	rows := rawEvents(t, r)
	byID := map[string]map[string]any{}
	for _, row := range rows {
		if id, _ := row["id"].(string); id != "" {
			byID[id] = row
		}
	}
	if got, _ := byID["ingest"]["timing_source"].(string); got != "usage" {
		t.Errorf("timing_source on the omlx row = %q, want \"usage\"", got)
	}
	if got, _ := byID["llama"]["timing_source"].(string); got != "timings" {
		t.Errorf("timing_source on the llama.cpp row = %q, want \"timings\"", got)
	}
	if _, ok := byID["unmeasured"]["timing_source"]; ok {
		t.Error("timing_source is published on a row where no runner reported a timing")
	}
}

// TestTheTimingsBlockWinsWhenBothShapesArrive: a runner that grows a `usage` block
// full of omlx-style fields while still sending llama.cpp's `timings` must not have
// its established numbers replaced by the ones beside them.
func TestTheTimingsBlockWinsWhenBothShapesArrive(t *testing.T) {
	c := &callRecord{ID: "both", Backend: "strata", Status: 200}
	c.absorbJSON([]byte(`{"usage":{"prompt_tokens":93857,"completion_tokens":1689,
		"prompt_tokens_details":{"cached_tokens":0},
		"prompt_eval_duration":0.034,"generation_duration":0.001,
		"prompt_tokens_per_second":99999,"generation_tokens_per_second":99999},
		"timings":{"prompt_n":93857,"cache_n":0,"prompt_ms":62011.7,
			"prompt_per_second":1513.5,"predicted_n":1689,"predicted_ms":27010.5}}`))

	if got := *c.PrefillMs; got != 62011.7 {
		t.Errorf("prefill_ms = %v, want the timings block's 62011.7", got)
	}
	if got := *c.PrefillTokS; !near(got, 1513.5, 0.001) {
		t.Errorf("prefill_tok_s = %v, want the timings block's 1513.5", got)
	}
	if got := *c.PromptTokensComputed; got != 93857 {
		t.Errorf("prompt_tokens_computed = %d, want 93857 from prompt_n", got)
	}
	if c.TimingSource != "timings" {
		t.Errorf("timing_source = %q, want \"timings\": the usage block was not read", c.TimingSource)
	}
}

// TestWarmRestorePublishesMeasurementsAndNoRate is the load-model half: a warm call
// says what it restored and how long the caller waited, and rooter stops turning that
// pair into a tokens-per-second figure.
func TestWarmRestorePublishesMeasurementsAndNoRate(t *testing.T) {
	a := newFake(t, "a", "test-model", "")
	e := newEnv(t, []string{"a=" + a.url()}, nil)

	// Two warm captures of the same prefix, with rooter's own observed clocks.
	for _, ttft := range []float64{404.149, 250.0} {
		c := absorbed(t, omlxWarmBody)
		c.Backend = "a"
		c.TTFTMs, c.WaitMs = ttft, 0.005
		e.pool.ObserveLoad(c)
	}

	raw, err := e.pool.SnapshotJSON()
	if err != nil {
		t.Fatal(err)
	}
	doc := docByName(backendsDoc(t, string(raw)), "a")
	if doc == nil {
		t.Fatalf("no backend a in %s", raw)
	}
	if _, ok := doc["restoreTokS"]; ok {
		t.Error("restoreTokS is published again: a restore is not a prefill rate")
	}
	if got, _ := field(t, doc, "restoreSamples"); got != 2 {
		t.Errorf("restoreSamples = %v, want 2", got)
	}
	if got, _ := field(t, doc, "restoreCachedTok"); !near(got, 27381, 0.01) {
		t.Errorf("restoreCachedTok = %v, want 27381 (both samples restored the same prefix)", got)
	}
	wantWindow := (404.149 - 0.005) + 0.25*((250.0-0.005)-(404.149-0.005))
	if got, _ := field(t, doc, "restoreTtftMs"); !near(got, wantWindow, 0.01) {
		t.Errorf("restoreTtftMs = %v, want the EWMA %v of the post-handoff window", got, wantWindow)
	}
	if got, _ := field(t, doc, "coldSamples"); got != 0 {
		t.Errorf("coldSamples = %v, want 0: a restore is not fresh work", got)
	}
	if _, ok := doc["coldPrefillTokS"]; ok {
		t.Error("coldPrefillTokS is published off warm samples alone")
	}

	// The cold capture, through the same path, still prices the box.
	cold := absorbed(t, omlxColdBody)
	cold.Backend = "a"
	cold.TTFTMs, cold.WaitMs = 34230, 0.005
	e.pool.ObserveLoad(cold)
	raw, _ = e.pool.SnapshotJSON()
	doc = docByName(backendsDoc(t, string(raw)), "a")
	// 27,385 tokens over the 34.05 s the runner measured around its own evaluation,
	// not over rooter's end-to-end clock: this is the figure the fix was for.
	if got, _ := field(t, doc, "coldPrefillTokS"); !near(got, 27385/34.05, 0.05) {
		t.Errorf("coldPrefillTokS = %v, want %v (27385 tokens / 34.05 s)", got, 27385/34.05)
	}
	if got, _ := field(t, doc, "coldSamples"); got != 1 {
		t.Errorf("coldSamples = %v, want 1", got)
	}
}

// TestAStreamedTailIsReadTheSameWay covers the other way a response arrives. A
// stream's interesting chunk is the last one, and rooter folds it in through the same
// absorb, so a runner that reports its timings inside usage on a stream is read
// exactly as it is on a plain answer. Nothing here special-cases the two shapes by
// transport.
func TestAStreamedTailIsReadTheSameWay(t *testing.T) {
	c := &callRecord{ID: "stream", Backend: "sushi", Status: 200}
	// One SSE frame per line, so the captured body has to be collapsed onto one: the
	// const is laid out for reading and real frames are not.
	var one bytes.Buffer
	if err := json.Compact(&one, []byte(omlxWarmBody)); err != nil {
		t.Fatal(err)
	}
	tail := "data: {\"choices\":[{\"delta\":{\"content\":\"o\"}}]}\n" +
		"data: " + one.String() + "\n" +
		"data: [DONE]\n"
	c.absorbSSETail([]byte(tail))

	if c.PrefillMs == nil || *c.PrefillMs != 570 {
		t.Errorf("prefill_ms = %v from a streamed tail, want 570", c.PrefillMs)
	}
	if c.CacheHitRate == nil {
		t.Fatal("cache_hit_rate is absent after a streamed tail")
	}
	if c.TimingSource != "usage" {
		t.Errorf("timing_source = %q, want \"usage\"", c.TimingSource)
	}
}

// TestTheCapturedResponseCarriesTheNumbersThrough is the end-to-end check against a
// real body: what rooter published for this call, as a consumer reads it.
func TestTheCapturedResponseCarriesTheNumbersThrough(t *testing.T) {
	var doc map[string]any
	if err := json.Unmarshal([]byte(omlxWarmBody), &doc); err != nil {
		t.Fatal(err)
	}
	usage, _ := doc["usage"].(map[string]any)
	if _, ok := usage["prompt_eval_duration"]; !ok {
		t.Fatal("the fixture stopped being the payload omlx sends")
	}
	c := absorbed(t, omlxWarmBody)
	out, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var row map[string]any
	if err := json.Unmarshal(out, &row); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]float64{
		"prefill_ms":             570,
		"decode_ms":              120,
		"prefill_tok_s":          7.05,
		"decode_tok_s":           65.71,
		"prompt_tokens_computed": 4,
	} {
		got, ok := row[key].(float64)
		if !ok {
			t.Errorf("%s is not on the row: %s", key, out)
			continue
		}
		if math.Abs(got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", key, got, want)
		}
	}
}
