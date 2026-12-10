package main

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// The question this file answers: how large a prompt will this box actually take?
// Nothing in the OpenAI shape says it, so the only way to find out used to be to
// send a near-window prompt and read the 400. Rooter can do better because it
// already talks to every box: a llama.cpp server publishes its configured window at
// /props, and an MLX/omlx server advertises max_model_len on every entry of the
// /v1/models list rooter fetches anyway.
//
// Two rules hold throughout, and they are the whole reason this is worth having:
//
//   - Nothing is invented. A box that reports no window gets no field, never a
//     default of 131072 and never "most boxes are 128k". An advertised number and a
//     server's configured n_ctx are different kinds of claim, so the source travels
//     with the number and a consumer can tell them apart.
//   - No generation probe. Measuring the window by burning a token is out of scope:
//     it costs real latency on the box and still only proves the window is at least
//     as large as the prompt that was tried.

// Where a reported window came from. The label is part of the published record, so
// it stays stable: a consumer that sees models.max_model_len knows it is reading an
// advertisement, and props.n_ctx knows it is reading the server's own setting.
const (
	CtxSrcProps       = "props.n_ctx"
	CtxSrcPropsNested = "props.default_generation_settings.n_ctx"
	CtxSrcModels      = "models.max_model_len"
)

// ctxProbeInterval is how often rooter may re-probe one box's /props. A window is a
// property of how the runner was launched, not of its mood: it changes when somebody
// restarts the box with a different -c, which is also when its model list changes.
// So a negative result is cached just as hard as a positive one - the boxes that
// answer no /props at all (MLX) would otherwise be re-probed on every health check
// forever, which is a permanent 404 tax on the one thing that learned nothing.
const ctxProbeInterval = 6 * time.Hour

// contextWindowFields reads a token count out of a /props document.
//
// Both shapes are accepted, because both occur in the wild: current llama.cpp nests
// the running defaults under default_generation_settings, older builds and the
// runners derived from them put n_ctx at the top level. A top-level value wins when
// a document carries both, since that is the box's own headline number.
//
// Missing, unreadable or non-positive means (0, "") - unknown, which is a different
// answer from zero and must never be printed as one.
func contextWindowFields(body []byte) (tokens int, source string) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return 0, ""
	}
	if n, ok := ctxNumber(doc["n_ctx"]); ok {
		return n, CtxSrcProps
	}
	if nested, ok := doc["default_generation_settings"]; ok {
		var sub map[string]json.RawMessage
		if json.Unmarshal(nested, &sub) == nil {
			if n, ok := ctxNumber(sub["n_ctx"]); ok {
				return n, CtxSrcPropsNested
			}
		}
	}
	return 0, ""
}

// ctxNumber reads one token count. llama.cpp writes these as JSON numbers and some
// builds quote them, so both spellings are read; anything else - null, a bool, an
// object, a string that is not a number - is not a window.
func ctxNumber(raw json.RawMessage) (int, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return 0, false
		}
		n = json.Number(strings.TrimSpace(s))
	}
	v, err := n.Int64()
	if err != nil || v <= 0 || v > math.MaxInt32 {
		return 0, false
	}
	return int(v), true
}

// advertisedWindows reads max_model_len off a /models document, keyed by model id.
// MLX and omlx expose no /props at all, but every entry of their model list carries
// the context length the server was launched with - and rooter already reads that
// document on every health check, so the window costs nothing extra. A box whose
// entries omit the field gets an empty map and no claim.
func advertisedWindows(doc modelsDoc) map[string]int {
	out := map[string]int{}
	for _, m := range doc.Data {
		if m.ID == "" || len(m.MaxModelLen) == 0 {
			continue
		}
		if n, ok := ctxNumber(m.MaxModelLen); ok {
			out[m.ID] = n
		}
	}
	return out
}

// windowFor picks the number to publish for one backend. The model rooter would hand
// over when a client names the box (DefaultModel) decides it, since that is the
// request a caller gets by accident; when that model advertises nothing but others
// do, the smallest advertised window is used, because it is the only bound that is
// true of every model on the box. Returns (0, "") when nothing advertises.
func windowFor(b *Backend) (int, string) {
	if len(b.ModelCtx) == 0 {
		return 0, ""
	}
	if n, ok := b.ModelCtx[b.DefaultModel]; ok {
		return n, CtxSrcModels
	}
	min := 0
	for _, n := range b.ModelCtx {
		if min == 0 || n < min {
			min = n
		}
	}
	return min, CtxSrcModels
}

// propsURL is where this box keeps /props. b.Base carries whatever path prefix the
// operator configured, usually /v1, and llama.cpp serves /props at the box root - so
// concatenating gives /v1/props and a 404. A trailing version-ish segment is dropped
// first; anything else is appended as-is, because a box mounted behind /openai still
// serves its own props under that mount.
func propsURL(base *url.URL) string {
	u := *base
	p := strings.TrimSuffix(u.Path, "/")
	if i := strings.LastIndexByte(p, '/'); i >= 0 && isVersionSeg(p[i+1:]) {
		p = p[:i]
	}
	u.Path = strings.TrimSuffix(p, "/") + "/props"
	u.RawPath = ""
	return u.String()
}

func isVersionSeg(s string) bool {
	if len(s) < 2 || s[0] != 'v' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// probeContextWindow asks one backend for its configured window, at most once per
// ctxProbeInterval and never when the models list already supplied one. A failure of
// any kind is silent: a missing window costs rooter a published field, and must not
// cost the box its health.
func (p *Pool) probeContextWindow(b *Backend) {
	p.mu.Lock()
	if b.ContextWindow > 0 || time.Since(b.ctxProbed) < ctxProbeInterval {
		p.mu.Unlock()
		return
	}
	// Stamped before the round trip, not after: a box with no /props would otherwise
	// be re-probed by every check for as long as it stays up.
	b.ctxProbed = time.Now()
	p.mu.Unlock()

	target := propsURL(b.Base)
	ctx, cancel := context.WithTimeout(context.Background(), p.opts.HealthTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return
	}
	if b.Token != "" {
		req.Header.Set("Authorization", "Bearer "+b.Token)
	}
	res, err := p.client.Do(req)
	if err != nil {
		return
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil || res.StatusCode != http.StatusOK {
		return
	}
	tokens, source := contextWindowFields(body)
	if tokens == 0 {
		return
	}
	p.mu.Lock()
	// The server's own setting outranks an advertised max_model_len, so a props answer
	// replaces one even when the two disagree.
	b.ContextWindow, b.CtxSource = tokens, source
	p.mu.Unlock()
}

// windowOf is the number rooter publishes for one model id across the backends that
// serve it. A per-model max_model_len speaks for exactly that id and wins over the
// box-level number, which is /props's configured n_ctx or an advertised value read
// off whichever model the box lists first.
//
// Strict on purpose: rooter chooses the box, not the caller, so a published number
// has to hold for every backend that can be handed this id. One box advertising a
// window and another saying nothing means the answer is withheld rather than taken on
// behalf of the silent one - an advertised number is not a guarantee anyway, and a
// wrong one is worse than none.
func windowOf(bs []*Backend, id string) (int, string) {
	tokens, source := 0, ""
	for _, b := range bs {
		n, src := 0, ""
		if v, ok := b.ModelCtx[id]; ok {
			n, src = v, CtxSrcModels
		} else if b.ContextWindow > 0 {
			n, src = b.ContextWindow, b.CtxSource
		}
		if n == 0 {
			return 0, ""
		}
		if tokens == 0 {
			tokens, source = n, src
			continue
		}
		if tokens != n || source != src {
			return 0, ""
		}
	}
	return tokens, source
}
