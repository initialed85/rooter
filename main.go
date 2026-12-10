package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const version = "0.1.0"

type Config struct {
	Listen         string
	MetricsListen  string
	BackendSpecs   []string
	RenamedSpecs   []string
	backends       []*Backend
	SessionTTL     time.Duration
	MaxSessions    int
	MaxWait        time.Duration
	StickyGrace    time.Duration
	Retries        int
	RetryWait      time.Duration
	HealthInterval time.Duration
	HealthTimeout  time.Duration
	RecoverPasses  int
	RecoverDwell   time.Duration
	RequestTimeout time.Duration
	MetaModels     []string
	SpillAfter     time.Duration
	ScanWindow     int
	MaxBody        int64
	FreePaths      []string
	APIKeys        []string
	PublicPaths    []string
	XForwarded     bool
	Verbose        bool
	Quiet          bool
	NoCatalog      bool
	NoMeta         bool
	MetaTail       int
	EventRing      int
	// EventsDir, when set, gets one JSONL line per finished call so the record
	// outlives the process; empty means the memory ring is the only copy.
	EventsDir   string
	EventsMaxMB int64
	Version     bool
}

// defaultFreePaths never occupy a concurrency slot (matched as a suffix).
var defaultFreePaths = []string{
	"/models", "/health", "/healthz", "/props", "/tokenize", "/detokenize",
	"/apply-template", "/version", "/metrics",
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	for _, piece := range strings.Split(v, "\n") {
		if t := strings.TrimSpace(piece); t != "" {
			*s = append(*s, t)
		}
	}
	return nil
}

func parseFlags(args []string) (*Config, error) {
	c := &Config{}
	fs := flag.NewFlagSet("rooter", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, `rooter %s - a transparent local LLM router

Usage:
  rooter [flags] -backend NAME=URL[,token=TOKEN][,concurrency=N] -backend ...
         [-renamed OLD=NEW]

Flags:
`, version)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, `
Backend spec keys: name, url (or base), token (or api-key), concurrency (or slots).
Shorthand: -backend 'strata=http://192.168.11.128:8088/v1,token=Password1,concurrency=4'

Every response carries X-Rooter-* headers naming the backend, the model that
actually answered, and the route taken; a non-streaming JSON body also gets a
rooter object with the per-token numbers. -no-meta turns all of that off.

A -meta-model name is not a model: a request for it may go to any healthy backend
(auto and default are built in). Everything else is matched against each
backend's /models, and a name no backend claims is a 404 rather than an answer
from another model.

By default rooter answers /v1/models itself, with the union of every backend's
models plus one entry per backend name ("strata", "icarus") that pins to that box
and lets it pick its own loaded model. -no-catalog restores the old behaviour,
where the list came from whichever backend happened to be free.

A -renamed OLD=NEW keeps answering for a backend name that has been retired, and
routes it to the box named on the right. Names outlive the machines they were
written for - client configs, saved /model picks, and rooter's own session
bindings - and a router that has forgotten one answers all of them with a 404.
The old name is still advertised in /v1/models, marked with rooter.alias_of so it
can be seen for what it is. Drop the flag and the name is gone for good.

With -api-key set, every request must carry that key (Authorization: Bearer or
x-api-key) except the health probes in -public-path. That is what makes it safe to
publish rooter on a routable address; the backends' own tokens stay in here.

-metrics-listen opens a second listener that serves nothing but /rooter/metrics,
with no key, so a scraper does not have to hold the front-door key: a scrape that
must be re-fed a rotating secret is a scrape that breaks twice. Only the metrics
path answers there, which is why that port can be left off the ingress entirely.

-recover-passes and -recover-dwell decide how much evidence rooter wants before it
gives a box back the traffic it took away. By default one passing probe restores a
backend, which is right for a box that was briefly unreachable and wrong for one in a
restart loop: it answers exactly one probe per boot and gets live requests on the
strength of that one answer. Three passes over five minutes means a recovery has to be
boring before anyone depends on it. The dwell clock runs from the first passing probe
and not from the outage, so a long outage does not buy an early return. Both default to
no dwell, which is what every release before this one did.

-events-dir makes the per-call record durable: every finished call is appended as
one JSON line carrying exactly what /rooter/events would have served, and whole
oldest files are deleted past -events-max-mb. Without it the record lives in
memory and a restart is a silent gap - which is how a 2026-11-29 pod roll lost the
rows of an in-flight measurement. Writes happen on their own goroutine, so a slow
volume costs a counted drop, never a request.
`)
	}
	fs.StringVar(&c.Listen, "listen", ":8089", "address for rooter to listen on")
	fs.StringVar(&c.MetricsListen, "metrics-listen", "", "address for a second, keyless listener serving only /rooter/metrics (empty = no separate listener)")
	fs.Var((*stringList)(&c.BackendSpecs), "backend", "backend spec, repeat once per backend")
	fs.Var((*stringList)(&c.RenamedSpecs), "renamed", "retired backend name that should still resolve, as OLD=NEW (repeatable)")
	fs.DurationVar(&c.SessionTTL, "session-ttl", 6*time.Hour, "forget a session after this long idle (0 = never)")
	fs.IntVar(&c.MaxSessions, "max-sessions", 20000, "cap on tracked sessions (LRU evicted)")
	fs.DurationVar(&c.MaxWait, "max-wait", 0, "how long to block for a free slot before 503 (0 = block forever)")
	fs.DurationVar(&c.StickyGrace, "sticky-grace", 20*time.Second, "keep waiting on an unusable sticky backend this long before rebinding")
	fs.IntVar(&c.Retries, "retries", 1, "extra attempts on other backends when one dies before responding (0 = never)")
	fs.DurationVar(&c.RetryWait, "retry-wait", 5*time.Second, "max wait for an alternative backend when retrying")
	fs.DurationVar(&c.HealthInterval, "health-interval", 15*time.Second, "how often to poll backend /models (0 = only at start)")
	fs.DurationVar(&c.HealthTimeout, "health-timeout", 10*time.Second, "per-backend health check timeout")
	fs.IntVar(&c.RecoverPasses, "recover-passes", 1, "consecutive passing health probes before rooter gives back a backend it has marked unhealthy (1 = restore on the first)")
	fs.DurationVar(&c.RecoverDwell, "recover-dwell", 0, "how long that streak of passing probes must have been running before the backend returns; the clock starts at the first passing probe (0 = no wait)")
	fs.DurationVar(&c.RequestTimeout, "request-timeout", 0, "hard cap on a generation request, queue included (0 = none)")
	fs.Var((*stringList)(&c.MetaModels), "meta-model", "extra model name that means \"whichever backend is freest\" (repeatable; auto and default are built in)")
	fs.DurationVar(&c.SpillAfter, "spill-after", 0, "stop waiting on a busy sticky backend after this long and take another eligible one (0 = never)")
	fs.IntVar(&c.ScanWindow, "scan-window", 1<<20, "leading body bytes always read to classify the session")
	fs.Int64Var(&c.MaxBody, "max-body", 64<<20, "buffer bodies up to this many bytes so they can be replayed")
	fs.Var((*stringList)(&c.FreePaths), "free-path", "path suffix that never needs a slot (repeatable)")
	fs.Var((*stringList)(&c.APIKeys), "api-key", "key clients must present (Authorization: Bearer or x-api-key); repeat for more than one; empty = no front-door auth")
	fs.Var((*stringList)(&c.PublicPaths), "public-path", "path suffix reachable without -api-key (repeatable)")
	fs.BoolVar(&c.NoCatalog, "no-catalog", false, "answer /v1/models by proxying to one backend, instead of serving the merged catalog")
	fs.BoolVar(&c.NoMeta, "no-meta", false, "emit no X-Rooter-* headers, add no rooter object to responses, and do not read response tails")
	fs.IntVar(&c.MetaTail, "meta-tail", 16384, "how many trailing bytes of a response rooter keeps in order to read usage and timings from")
	fs.IntVar(&c.EventRing, "event-ring", 2048, "how many recent calls /rooter/events keeps in memory; 0 keeps the default")
	fs.StringVar(&c.EventsDir, "events-dir", "", "append one JSONL line per finished call here so events survive a restart (empty = the memory ring is the only copy)")
	fs.Int64Var(&c.EventsMaxMB, "events-max-mb", 900, "cap on the -events-dir log in MiB; whole oldest files are deleted past it")
	fs.BoolVar(&c.XForwarded, "xff", false, "let X-Forwarded-For be added to upstream requests")
	fs.BoolVar(&c.Verbose, "verbose", false, "log retries, queue detail and more")
	fs.BoolVar(&c.Quiet, "quiet", false, "only log requests that failed")
	fs.BoolVar(&c.Version, "version", false, "print version and exit")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if c.Version {
		return c, nil
	}
	if len(c.FreePaths) == 0 {
		c.FreePaths = defaultFreePaths
	}
	if len(c.PublicPaths) == 0 {
		c.PublicPaths = defaultPublicPaths
	}
	if len(c.MetaModels) == 0 {
		c.MetaModels = []string{modelAuto}
	}
	if c.Version {
		return c, nil
	}
	if len(c.BackendSpecs) == 0 {
		fs.Usage()
		return nil, fmt.Errorf("no -backend given")
	}
	return c, nil
}

func main() {
	args := os.Args[1:]
	cfg, err := parseFlags(args)
	if err != nil {
		if err == flag.ErrHelp {
			return
		}
		log.Fatalf("rooter: %v", err)
	}
	if cfg.Version {
		fmt.Printf("rooter %s\n", version)
		return
	}
	backends, err := parseBackends(cfg.BackendSpecs, 1)
	if err != nil {
		log.Fatalf("rooter: %v", err)
	}
	renamed, err := parseRenamed(cfg.RenamedSpecs, backends)
	if err != nil {
		log.Fatalf("rooter: %v", err)
	}
	cfg.backends = backends

	logger := log.New(os.Stderr, "", log.LstdFlags|log.Lmsgprefix)
	logger.SetPrefix("rooter ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool := NewPool(backends, PoolOpts{
		Poll:           time.Second,
		HealthInterval: cfg.HealthInterval,
		HealthTimeout:  cfg.HealthTimeout,
		RecoverPasses:  cfg.RecoverPasses,
		RecoverDwell:   cfg.RecoverDwell,
		MetaModels:     cfg.MetaModels,
		Renamed:        renamed,
		Verbose:        cfg.Verbose,
	}, &http.Client{Timeout: cfg.HealthTimeout}, logger)
	pool.CheckAll()
	go pool.HealthLoop(ctx)

	sessions := NewSessionStore(cfg.SessionTTL, cfg.MaxSessions, logger)
	go sessions.Janitor(ctx, time.Minute)

	router := NewRouter(pool, sessions, cfg, logger)

	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		log.Fatalf("rooter: listen %s: %v", cfg.Listen, err)
	}
	var metricsLn net.Listener
	if cfg.MetricsListen != "" {
		metricsLn, err = net.Listen("tcp", cfg.MetricsListen)
		if err != nil {
			// A scraper with no listener loses its data silently, so a bad
			// -metrics-listen is worth failing loudly on at startup rather than
			// discovering at 3am from an empty dashboard.
			log.Fatalf("rooter: metrics listen %s: %v", cfg.MetricsListen, err)
		}
	}
	srv := &http.Server{
		Handler:           router,
		ReadHeaderTimeout: 60 * time.Second,
		IdleTimeout:       5 * time.Minute,
		MaxHeaderBytes:    1 << 20,
	}
	var metricsSrv *http.Server
	if metricsLn != nil {
		metricsSrv = &http.Server{
			Handler:           http.HandlerFunc(router.metricsOnly),
			ReadHeaderTimeout: 30 * time.Second,
			IdleTimeout:       2 * time.Minute,
			MaxHeaderBytes:    1 << 20,
		}
		go func() {
			if err := metricsSrv.Serve(metricsLn); err != nil && err != http.ErrServerClosed {
				logger.Printf("rooter: metrics serve: %v", err)
			}
		}()
	}
	go func() {
		<-ctx.Done()
		logger.Printf("shutting down (in-flight requests are not drained)")
		srv.Close()
		if metricsSrv != nil {
			metricsSrv.Close()
		}
		// Last, and on a deadline: the queued calls are worth writing down, but
		// not worth staying alive for once nothing can be served any more.
		router.closeSink(5 * time.Second)
	}()
	names := make([]string, 0, len(backends))
	for _, b := range backends {
		names = append(names, fmt.Sprintf("%s(%d)", b.Name, b.Concurrency))
	}
	logger.Printf("listening on %s -> %s", ln.Addr(), strings.Join(names, " "))
	if router.sink != nil {
		logger.Printf("calls recorded durably in %s, one file per %d MiB, directory capped at %d MiB",
			cfg.EventsDir, cfg.EventsMaxMB/4, cfg.EventsMaxMB)
	}
	if metricsLn != nil {
		logger.Printf("metrics without a key on %s - only /rooter/metrics answers there; keep it off the ingress",
			metricsLn.Addr())
	}
	if len(renamed) > 0 {
		pairs := make([]string, 0, len(renamed))
		for _, rn := range renamed {
			pairs = append(pairs, fmt.Sprintf("%s -> %s", rn.From, rn.To))
		}
		logger.Printf("retired names still routed: %s", strings.Join(pairs, ", "))
	}
	switch auth := newAuthGuard(cfg); {
	case auth.enabled():
		logger.Printf("api key required on the front door: %d key(s), %s reachable without one",
			auth.keyCount(), strings.Join(cfg.PublicPaths, " "))
	case !listenIsLoopback(cfg.Listen):
		// The point of this line is that nobody has to discover it later.
		logger.Printf("WARNING: no -api-key and %s is reachable beyond this host; anyone who can route to it can use your backends and read /rooter/stats", cfg.Listen)
	}
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("rooter: serve: %v", err)
	}
}
