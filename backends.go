package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Backend is one upstream LLM server. Fields other than the immutable config
// are guarded by Pool.mu.
type Backend struct {
	Name        string
	Base        *url.URL // includes any path prefix, e.g. /v1
	Token       string
	Concurrency int

	// sem holds one token per in-flight request that is using a slot.
	sem chan struct{}

	// mutable state, Pool.mu
	Healthy      bool
	Models       map[string]bool // nil => unknown, treat as serving anything
	ModelIDs     []string        // same ids in /models document order, which is meaningful
	DefaultModel string          // ModelIDs[0]: what this box is actually serving
	Checked      time.Time
	// ContextWindow is the largest prompt this box will take, in tokens, and
	// CtxSource says which kind of claim it is: the runner's configured n_ctx (from
	// /props) or a max_model_len the models list advertises. Zero with an empty source
	// means rooter never learned one, and no field is published - the number is never
	// guessed.
	ContextWindow int
	CtxSource     string
	ModelCtx      map[string]int // advertised max_model_len per model id, nil if none
	// ctxProbed is when /props was last asked for. Stamped whether or not the box
	// answered, so a box with no /props is probed once and not on every check.
	ctxProbed time.Time
	// HealthFails counts consecutive failed health probes and DownSince is when the
	// streak began. Without them a box that stays down is invisible: `checked` was
	// only ever advanced by a probe that passed, so during a live outage it sat still
	// and looked like a backend nobody was polling.
	HealthFails int
	DownSince   time.Time
	// RecoverStreak counts consecutive probes that passed while rooter still had this
	// box marked unhealthy, and RecoverSince is when that streak began. One answered
	// /models is not a recovered server: a box in a restart loop answers exactly one
	// probe per boot, and restoring on the first is how it gets traffic back a second
	// before it dies again.
	RecoverStreak int
	RecoverSince  time.Time
	// RecoveredAfter names how much evidence it took to give this box back; set only
	// when a probe restored a box rooter had already marked unhealthy.
	RecoveredAfter string
	LastUsed       time.Time
	Requests       int64
	Errors         int64
	TotalWait      time.Duration

	// Admissions counts every handoff rooter made to this backend. A counter and
	// not a gauge because the useful question is about a window, not an instant:
	// how many requests did this box serve while I was waiting for a slot on it.
	// That is a difference between two samples, and no gauge answers it.
	Admissions int64

	// Load, as opposed to health. Health says a box answers probes; load says what
	// it is holding right now and how fast it has been turning fresh prompt tokens
	// into a first byte. Both are needed before a caller commits a big request: a
	// 100k-token prompt on an idle box and the same prompt behind two others on the
	// same box are 40 s and 160 s apart, and nothing in a health check separates them.
	inFlight []inFlightReq

	// ColdTokS is an EWMA of prompt_tokens_computed per second of post-handoff time
	// for calls that were genuinely cold (the runner evaluated most of the prompt).
	// It is the rate a fresh prompt will be charged at, and it is the only rate rooter
	// publishes.
	//
	// What a warm call says is published as the two things it actually measured, not
	// as a rate: how much of the prompt came back out of the KV cache, and how long
	// the caller waited for its first byte after handoff. Deriving a tokens-per-second
	// figure from those two - which is what the retired restore_tok_s was - produced a
	// number that described neither kind of work: a warm call's duration is bounded by
	// memory bandwidth and cache residency rather than by prefill, so its quotient says
	// nothing about the prompt rooter will evaluate next, and it landed one to two
	// orders of magnitude away from ColdTokS for that reason alone. Two measurements
	// that can be read side by side beat one that has to be reverse-engineered.
	ColdTokS    float64
	ColdSamples int
	// RestoreCachedTok is an EWMA of cached_tokens on warm calls, and RestoreTtftMs
	// an EWMA of the post-handoff first-byte window (ttft_ms - wait_ms) on the same
	// calls. Both move together, so RestoreSamples counts pairs and never more than
	// one of the two on its own.
	RestoreCachedTok float64
	RestoreTtftMs    float64
	RestoreSamples   int
}

// inFlightReq is one body rooter has handed to a backend and not yet taken back.
type inFlightReq struct {
	ID    int64
	Bytes int64
	Since time.Time
}

func (b *Backend) busy() int { return len(b.sem) }

func (b *Backend) free() int { return cap(b.sem) - len(b.sem) }

func (b *Backend) tryAcquire() bool {
	select {
	case b.sem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (b *Backend) releaseSlot() {
	select {
	case <-b.sem:
	default:
	}
}

func (b *Backend) MarshalJSON() ([]byte, error) {
	models := make([]string, 0, len(b.Models))
	for m := range b.Models {
		models = append(models, m)
	}
	sortStrings(models)
	out := map[string]any{
		"name":        b.Name,
		"url":         b.Base.String(),
		"concurrency": b.Concurrency,
		"busy":        b.busy(),
		"slotsFree":   b.free(),
		"healthy":     b.Healthy,
		"models":      models,
		"lastUsed":    b.LastUsed,
		"requests":    b.Requests,
		"errors":      b.Errors,
		"totalWait":   b.TotalWait.String(),
		"checked":     b.Checked,
	}
	// Only when there is an outage to describe: a zero time reads as a date nobody
	// chose and a zero count reads like a bug in the thing reporting it.
	if b.HealthFails > 0 {
		out["healthFails"] = b.HealthFails
	}
	if !b.DownSince.IsZero() {
		out["downSince"] = b.DownSince
	}
	// Load is reported as what is there now, so an idle box says 0 rather than
	// omitting the field: "nothing queued" is the answer a caller is looking for.
	out["inflight"] = len(b.inFlight)
	var sum, max int64
	oldest := time.Time{}
	for _, f := range b.inFlight {
		sum += f.Bytes
		if f.Bytes > max {
			max = f.Bytes
		}
		if oldest.IsZero() || f.Since.Before(oldest) {
			oldest = f.Since
		}
	}
	out["inflightBytes"] = sum
	out["maxInflightBytes"] = max
	if !oldest.IsZero() {
		out["oldestInflightMs"] = time.Since(oldest).Milliseconds()
	}
	if b.ColdSamples > 0 {
		out["coldPrefillTokS"] = round1(b.ColdTokS)
		out["coldSamples"] = b.ColdSamples
	}
	if b.RestoreSamples > 0 {
		out["restoreCachedTok"] = round1(b.RestoreCachedTok)
		out["restoreTtftMs"] = round1(b.RestoreTtftMs)
		out["restoreSamples"] = b.RestoreSamples
	}
	// The window is published with its source, because "131072" out of a server's own
	// config and "131072" a models list advertises are different claims. Absent means
	// unknown; a zero here would read as a box that takes no prompt at all.
	if b.ContextWindow > 0 {
		out["contextWindow"] = b.ContextWindow
		out["contextWindowSource"] = b.CtxSource
	}
	return json.Marshal(out)
}

// parseBackends turns -backend flag values into Backends.
//
// Accepted shapes:
//
//	http://host:8088/v1
//	myname=http://host:8088/v1
//	name=myname,url=http://host:8088/v1,token=sekrit,concurrency=4
//
// Keys: name, url|base|endpoint, token|key|api-key|apikey,
// concurrency|slots|parallel, priority (unused for now).
// Values containing , or = need to be escaped as \, and \=.
func parseBackends(specs []string, defaultConcurrency int) ([]*Backend, error) {
	out := make([]*Backend, 0, len(specs))
	seen := map[string]bool{}
	for _, spec := range specs {
		b, err := parseBackend(spec, defaultConcurrency)
		if err != nil {
			return nil, err
		}
		if seen[b.Name] {
			return nil, fmt.Errorf("duplicate backend name %q in %q", b.Name, spec)
		}
		seen[b.Name] = true
		out = append(out, b)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no backends configured (use -backend at least once)")
	}
	return out, nil
}

func parseBackend(spec string, defaultConcurrency int) (*Backend, error) {
	fields := map[string]string{}
	positional := []string{}
	rest := spec
	for rest != "" {
		var piece, after string
		var found bool
		piece, after, found = cutUnescaped(rest, ',')
		rest = after
		if strings.TrimSpace(piece) == "" {
			continue
		}
		if piece == "" {
			continue
		}
		k, v, found := cutUnescaped(piece, '=')
		if !found {
			positional = append(positional, unescape(k))
			continue
		}
		fields[normalizeKey(unescape(k))] = unescape(v)
	}

	var b Backend
	b.Token = fields["token"]
	b.Concurrency = defaultConcurrency
	if v := fields["concurrency"]; v != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 1 {
			return nil, fmt.Errorf("bad concurrency %q in %q", v, spec)
		}
		b.Concurrency = n
	}

	rawURL := fields["url"]
	name := fields["name"]
	for _, p := range positional {
		if strings.Contains(p, "://") {
			rawURL = p
		} else if name == "" {
			name = p
		} else {
			return nil, fmt.Errorf("unexpected token %q in backend spec %q", p, spec)
		}
	}
	// "icarus=http://host:8088/v1" - an unrecognised key whose value is a URL is
	// read as name=url. An explicit name= still wins.
	if rawURL == "" {
		keys := make([]string, 0, len(fields))
		for k := range fields {
			keys = append(keys, k)
		}
		sortStrings(keys)
		for _, k := range keys {
			v := fields[k]
			if knownKey(k) || !strings.Contains(v, "://") {
				continue
			}
			rawURL = v
			if name == "" {
				name = k
			}
			break
		}
	}
	if rawURL == "" && name != "" && strings.Contains(name, "://") {
		rawURL, name = name, ""
	}
	if rawURL == "" {
		return nil, fmt.Errorf("backend %q has no url", spec)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("bad url in %q: %w", spec, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("backend %q: scheme must be http or https", spec)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("backend %q: missing host", spec)
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	b.Base = u
	if name == "" {
		name = uHostname(u)
	}
	b.Name = name
	b.sem = make(chan struct{}, b.Concurrency)
	return &b, nil
}

// normalizeKey maps the accepted spec keys onto a canonical set, and keeps
// unknown keys as-is so that "NAME=http://..." style can be detected.
func normalizeKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	switch k {
	case "url", "base", "endpoint", "uri":
		return "url"
	case "token", "key", "apikey", "api-key", "authorization":
		return "token"
	case "concurrency", "slots", "slot", "parallel", "parallelism", "max-concurrency":
		return "concurrency"
	case "name", "id":
		return "name"
	}
	return k
}

func knownKey(k string) bool {
	switch k {
	case "url", "token", "concurrency", "name":
		return true
	}
	return false
}

func uHostname(u *url.URL) string {
	h := u.Hostname()
	if h == "" {
		return u.Host
	}
	return h
}

// cutUnescaped splits s on the first unescaped instance of sep, without
// touching escapes: a backslash hides the character after it, so a URL that
// contains a comma can be written as \,. The winning token is unescaped by the
// caller once it is final, otherwise \, in a later field would be eaten by an
// earlier split.
func cutUnescaped(s string, sep byte) (before, after string, found bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' {
			i++
			continue
		}
		if s[i] == sep {
			return s[:i], s[i+1:], true
		}
	}
	return s, "", false
}

func unescape(s string) string {
	if !strings.Contains(s, "\\") {
		return s
	}
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
		}
		sb.WriteByte(s[i])
	}
	return sb.String()
}

func sortStrings(s []string) {
	sort.Strings(s)
}

// Renaming is a backend name that no longer names a box, plus the box it should
// now resolve to.
//
// It exists because a name outlives the thing it named. models.json entries,
// saved /model picks, bookmarks and rooter's own session bindings all keep saying
// the old name long after the box has been renamed, and a router that has simply
// forgotten it answers every one of them with a 404. That looks exactly like an
// outage and is really a rename, which is the worst kind of outage to debug.
//
// The mapping is configuration, not source: rooter carries no fossil box names in
// its code, and taking the flag away is what finally retires a name.
type Renaming struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// parseRenamed reads -renamed 'old=new' specs against the backends that actually
// exist. The checking matters more here than it does for -backend: a renamed name
// that resolves to nothing is indistinguishable from a name nobody configured, so
// a typo would fail as a mystery rather than as an error.
func parseRenamed(specs []string, backends []*Backend) ([]Renaming, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	live := make(map[string]string, len(backends)) // lowercased -> the real name
	for _, b := range backends {
		live[strings.ToLower(strings.TrimSpace(b.Name))] = b.Name
	}
	out := make([]Renaming, 0, len(specs))
	seen := map[string]bool{}
	for _, spec := range specs {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}
		i := strings.IndexByte(spec, '=')
		if i <= 0 || i == len(spec)-1 {
			return nil, fmt.Errorf("bad -renamed %q: want OLD=NEW", spec)
		}
		from, to := strings.TrimSpace(spec[:i]), strings.TrimSpace(spec[i+1:])
		canon, ok := live[strings.ToLower(to)]
		if !ok {
			return nil, fmt.Errorf("-renamed %q: no backend named %q (known: %s)",
				spec, to, strings.Join(backendNames(backends), ", "))
		}
		if _, taken := live[strings.ToLower(from)]; taken {
			return nil, fmt.Errorf("-renamed %q: %q is a backend today, so it cannot also be a retired name", spec, from)
		}
		if seen[strings.ToLower(from)] {
			return nil, fmt.Errorf("-renamed %q: %q is already renamed", spec, from)
		}
		seen[strings.ToLower(from)] = true
		out = append(out, Renaming{From: from, To: canon})
	}
	return out, nil
}
