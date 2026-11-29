# sushi prefix lifetime, measured on a 33,761-token prefix

Measured 2026-11-27 on `sushi` (`192.168.137.111:8088`) between **12:07:08Z and 14:12Z**, the first
two hours after the prefix-cache sizing change went live (entry cap 4 → 12, SSD budget 4 GiB → 8
GiB, `mem_bytes` unchanged at 4 GiB — `docs/sushi-prefix-cache-applied-20261127.md`). The question
this answers is pi-ed's: **how long does a large post-compaction prefix stay cache-hit on the box
that serves it**, because a compaction deadline and a `promptCache.short` window both have to be
sized from the answer, not from a configured TTL sushi does not expose.

Script: `.notes/prefix-ttl-probe-40k.sh` and `.notes/prefix-ttl-extension.sh`. Raw log:
`.notes/prefix-ttl-40k-20261127T1221Z.log`. Requests went **directly to sushi**, not through
`rooter`, so rooter's routing and retries cannot contaminate the usage fields.

## Method

- One synthetic prompt, 121,609 bytes, **33,761 prompt tokens**, re-sent **byte-identical** at each
  attempt. Written cold once at 12:09:50Z (74 s wall) so the write itself was observed, then read at
  increasing age. Nothing was done to quiet the box: the fleet kept using it the whole time (226
  queries served by 13:50, request-level hit rate 95%).
- Each attempt records, from the response body: `prompt_tokens`, `prompt_tokens_details.cached_tokens`,
  `prompt_tokens_computed` (rooter's own name for `prompt_n - cached_n`, which sushi reports only on
  the wire and not in `/metrics` — `docs/sushi-cache-write-tokens.md`), and `prompt_ms`. Around each
  attempt it samples `sushi:prefix_cache_tier_hits_total{tier="hot"|"ssd"}`,
  `sushi:prefix_cache_evictions_total{tier=…}`, `sushi:prefix_cache_tokens_total`, and `/props`
  (`disk_used_bytes`, `disk_written_bytes`, `disk_entries`) — so **the tier a read came from is
  attributed by which counter moved during the request**, not guessed.
- Offsets are computed from the cold-write timestamp, not from the script's labels. The first
  version of the script labelled waits `+30/+50/+75` from the *request start* and slept 1080/1800/2700 s
  from a different anchor, which made two of its labels wrong by 15 and 18 minutes. Every elapsed
  figure below was re-derived from the attempt timestamp; the label column is kept only to show
  where the mislabelling was.

## Result

`age@w` is elapsed time since the prefix was last **written** (cold prefill), which is the only age
the cache itself can see.

| attempt | elapsed from cold write | age@w | result | cached | prompt_ms | tier that moved | wall |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `+12min` | 12:22:11Z (742 s) | 12.4 min | **hit** | 33,730 | 584.997 | hot + ssd (promoted) | 97 s |
| `+30min` | 12:40:13Z (1,823 s) | 30.4 min | **hit** | 33,730 | 575.504 | hot | 1 s |
| `+45min` | 12:54:33Z (2,683 s) | 44.7 min | **hit** | 33,730 | 671.881 | hot | 139 s |
| `+57min` | 13:06:35Z (3,405 s) | 56.7 min | **hit** | 33,730 | 871.164 | **ssd** | 1 s |
| `+75min` | 13:26:49Z (4,619 s) | 77.0 min | **MISS** | 0 | **80,544.063** | none (`ssdEvict` 21 → 22) | 119 s |
| `+99min` | 13:50:59Z (6,069 s) | 101.2 min (24.2 min from the rewrite) | **hit** | 33,730 | 898.687 | **ssd** | 129 s |
| `+120min` | — | — | **not run** — the run ended after `+75min`/`+99min`; nothing was measured at +120 | — | — | — | — |

Every hit restored `cached_tokens=33,730` of `prompt_tokens=33,761` — 31 tokens of my synthetic tail
recomputed, never more. `prefix_cache_tokens_total` rose by exactly 33,730 on the `+99min` hit
(14,777,676 → 14,811,406) and by **nothing** on the miss, which is the independent confirmation that
the miss restored no prefix at all and paid full prefill.

## What the data says

1. **A large prefix survives at least 57 minutes from its cold write under ordinary fleet pressure,
   and was gone by 77.** pi-ed's 3,325-token prefix hit at +50 and missed at +75; this one hit at +57
   and missed at +77. Ten times the size, the same interval — so at this box and this traffic
   **lifetime is capacity-driven, not size-driven**, and there is no observable age timer.
2. **Age is measured from the last write, not the first one, and a miss re-writes.** The `+99min`
   attempt hit at 101.2 minutes from the original cold write, which *looks* like a 99-minute lifetime
   and is not one: the `+75min` miss re-prefilled and re-cached the prefix 24.2 minutes earlier. Both
   results are consistent with a single model — an entry recently written or re-read is alive, a
   prefix untouched for over an hour is a coin flip. Any window sized as "a prefix this old is surely
   gone" has to count from the last write.
3. **Demotion to SSD is much faster than eviction.** The `+57min` read came from SSD because the hot
   entry had already been evicted between +45 and +57; after the rewrite the entry was already back on
   SSD at 24.2 minutes (`hotHits` did not move, `ssdHits` 2 → 3). With `disk_used_bytes` oscillating
   5.2–8.6 GB against the 8 GiB ceiling and `disk_entries` 5–10 the whole time, hot is a
   **minutes-scale** tier under this load and SSD is where lifetime actually lives. The `+57min` hit is
   the first observed case of the enlarged SSD budget saving a prefix the old 4 GiB budget would have
   lost, and it is one event, not a rate.
4. **The price of a miss is 80.5 seconds of prefill work, not 179–248.** `prompt_ms=80,544.063` for
   33,761 tokens is **419.2 tok/s** of real cold-prefill throughput; the wall time around it was 119 s
   and 129 s, so queueing and overhead add ~40–50 s. The earlier projection came from rooter's
   `coldPrefillTokS` (242 tok/s then, 199.7 tok/s over 2 samples at 14:03Z), which charges queueing to
   the rate. Consequence for deadline sizing: `estFirstByteQueuedMs` is roughly **2× the true work
   time** — conservative in the direction a gate needs, and no additional margin should be stacked on
   top of it.
5. **A hit is 37,500–58,600 tok/s.** Restore times 575–899 ms for 33,730 tokens. The box reports
   776,756 tok/s as its restore EWMA, which is the same order; the difference between a 1 s wall and a
   139 s wall on identical hits is entirely queue position, which is why `wall` in the table above is
   not a latency column and must not be read as one.

## What it does not say

- **It is not a session TTL.** The body was byte-identical, which is the best case an LRU can be
  given. A real post-compaction session's prefix changes every turn and its own writes compete for the
  same 12 entries, so a session's observable hit window will be shorter than 57 minutes, not longer.
- **It is n=2 lifetimes on one box under one traffic pattern.** Fleet traffic during the window was
  ~226 queries in 103 minutes with a 95% request-level hit rate; a peak hour with more concurrent
  large prompts will evict sooner.
- **The wear cost is real and is not offset by a measured benefit yet.** Sustained `disk_written_bytes`
  over the window was 46.15 GB in 103 minutes ≈ **645 GB/day**, against ~268 GB/day before the change;
  fleet-only SSD restores across the whole window were 3, one of which was this probe. See
  `docs/sushi-prefix-cache-applied-20261127.md` before calling the change profitable.
- **`prefix_cache_evictions_total` behaves monotonically on both tiers and the two are very uneven:**
  over the window `hot` went 0 → 7 and `ssd` went 0 → 25. The churn is in the enlarged SSD tier, not in
  hot, which is the mechanism behind the ~645 GB/day write rate above. `hotHits` rose 132 → 169 in the
  20 minutes around the miss, so the box was serving normally, not idling.

## Recommendation handed to pi-ed

`promptCache.short` at **45–50 minutes** sits inside what has been measured at both 3.3k and 33.7k.
**99 minutes does not survive as a lifetime claim**: the one hit at 101 minutes was 24 minutes old at
the last write, and the first untouched-aging miss landed at 77 minutes. Size compaction deadlines
from `estFirstByteQueuedMs` plus ~50 s of queue slack, and treat a request whose `cached_tokens` comes
back 0 on a large prefix as the normal signal that the window has passed — it costs 80 s of prefill and
re-arms the cache for another ~57 minutes.

## Through-rooter re-run, 2026-11-29

Everything above measured the box directly: curl against `192.168.137.111:8088`, which bypasses
rooter's front door. A re-run now goes **through rooter**, because that is the path real turns take.

- Cold write completed **2026-11-29T07:53:05Z** (`model:"sushi"`, `X-Pi-Session-Id: probe-sushi-v2`,
  `X-Turn-Catalyst: probe`): `prompt_tokens=57,166`, `cached_tokens=0`,
  `cache_write_tokens=57,166` (= `prompt_tokens_computed`), `prompt_ms=127,792.7` → **447.3 tok/s**,
  **127.8 s** of GPU work for one fleet-typical prefix. Fleet traffic continued during the write
  (`served 1087→1088`, `hotEvict 37→38`, `ssdEvict 157→160`), so it is a pressured measurement.
- Restores scheduled at **+30 / +50 / +75 / +99 min** from that write, each bracketed by sushi
  `prefix_cache_tier_hits_total`, `prefix_cache_evictions_total` and `prefix_cache_tokens_total`
  samples, so the tier that served a read is attributed to the counter that moved.
  Harness: `.notes/prefix-ttl-rooter-v2.sh`, `.notes/probe-attempt.sh`,
  log `.notes/prefix-ttl-rooter-v2.log`.
### Restores measured on the 57,166-token prefix

| age from last write | result | cached | computed | prompt_ms | tier that moved | wall |
| --- | --- | --- | --- | --- | --- | --- |
| 32.7 min | **hit** | 57,135 | 31 | 1,226.257 | hot + ssd | 2 s |
| 52.8 min | **hit** | 57,135 | 31 | 1,153.873 | **ssd only** (no hot promotion) | 2 s |
| 105.5 min | **MISS** | 0 | **57,166** | **128,995.243** | none (`ssdEvict` 190 → 192) | 137 s |

`+75min` was never attempted: that leg stopped writing to the log at 09:07:07Z, inside the
`k3s-ocnus` kubelet/kube-proxy outage home-ops later confirmed (`k3s` on ocnus exited
status=1 at 08:55:30Z; `k3s-bee-2` had frozen 07:12–07:14Z behind a 9.4 GiB host java
process). Leg 2 (`.notes/prefix-ttl-rooter-v2-sushi-leg2.sh`) wraps every `kubectl` call in
`--request-timeout`, caps the inner request at 15 min, and logs each attempt's start to
stdout, so the same failure mode is loud instead of silent.

**The cost asymmetry is the decision-relevant number.** A hit at this size costs 1.2 s of
prompt time (57,135 tokens read back at ~47,000 tok/s); a miss costs 129 s of prefill at
443 tok/s — **105× the GPU work** — paid in full, because nothing partial is kept.
`prefix_cache_tokens_total` moved +57,135 on each hit and **+0** on the miss, so the box's
own accounting agrees that a missed prefix restores nothing.

**It aged out between 53 and 105 minutes, and eviction removed it rather than a timer.**
In the 40 minutes before the miss the box ran `ssdEvict 174 → 190` and `hotEvict 44 → 46`
while serving `1183 → 1267` requests, so the prefix was pushed out by other traffic. That
brackets the same way the 33,761-token prefix did (hit at 56.7 min, miss at 77.0 min), so
`promptCache.short` at 45–50 minutes stays defensible at both sizes, and a large prefix
coming back `cached_tokens: 0` is the normal signal that the window has passed.

Aged attempts after the miss are measured from the rewrite the miss itself performed
(**2026-11-29T09:38:32Z**, `cache_write_tokens=57,166`), because a miss re-arms the cache.
That second instance came back **gone at 59.4 minutes** — see below. Leg 2 then died silently
(last sampler line 09:58:33Z) when the agent pod that hosted it was recreated at 09:59:02Z by a
fleet-wide agent-manifest change (home-ops `ca90033`); the
ladder is now three scheduled one-shot attempts (`.notes/prefix-ttl-attempt.sh`, anchor in
`.notes/probe-anchor.txt`) so a pod roll cannot eat a measurement.

### Two traps in the fleet event data

> **Superseded at 10:50Z.** The figures under this heading are a 07:15–08:30 window
> slice. The whole-harvest version (706 rows, both boots) is the section at the end of this
> document, and it reverses the direction of the bias: filtering on 200 *raises* the measured
> hit rate while throwing away almost half the work.

**Filtering events on `status == 200` throws away half the cache work.** Over 351 harvested
events (`07:15:36Z–08:30:16Z`, boot `eb484c9b9713`), 174 are 499 and they carry
10,529,030 of 20,701,338 restored prefix tokens:

| window 07:15:36Z–08:30:16Z (277 rows, 142 of them 499) | all statuses | `status == 200` only |
| --- | --- | --- |
| prefix hit rate | 92.6% | 88.7% |
| `peer`-labelled hit rate | 97.0% | 94.6% |
| unlabelled hit rate | 87.3% | 83.9% |
| calls with `prompt_tokens >= 40,000` | 251 | 121 |
| of those, prefix hits | 237 | 111 |
| prefix tokens restored | **16,376,652** | 7,742,182 |

A 499 here means the client hung up *after* the exchange: 171 of 174 aborted rows carry
`prompt_tokens`, `cached_tokens` and `completion_tokens`, and 159 carry the timing fields
too. Rooter's own accounting has no status filter (`observeCall` → `ObserveLoad`, called
from `settle` including the panic path, `events.go`); an early version of this document did.

**strata reports no timings at all.** Its streaming responses carry the usage block but no
`timings`, so across 131 harvested strata rows rooter recorded `cached_tokens` for 128 of
them and **nothing** for `prompt_tokens_computed`, `prefill_ms`, `prefill_tok_s`,
`decode_ms`, `decode_tok_s` or `cache_hit_rate` (sushi supplies all six on 142 of 144 rows,
aborted ones included). strata's cold-prefill rate can therefore only ever be inferred from
`ttft_ms - wait_ms`, never measured — the same confusion `ObserveLoad` documents in its own
comment (`coldPrefillTokS: 793590.6` off a single sample). Any deadline costed on strata is
weaker than the sushi equivalent for that reason.

- **strata is unmeasured.** Its T0 (identical 57k body, `model:"strata"`) returned 503 with the
  engine's own failure relayed by rooter: `SIGABRT`, `51,052 MiB resident`, `9,725 MiB RAM available`,
  `300,852 major page faults`, `GPU work paused by the graphics driver: 299,853 ms since the engine
  started, 7 ms in this request`. The leg was stopped rather than push four more large prefills into a
  box that had just aborted; strata restarted healthy on the next request (`/health` `status ok`,
  `max_context 131072`). Do not read sushi's numbers as strata's.

### Why the first through-rooter attempt returned nothing

The 2026-11-29 01:55–03:31Z run logged **no measurements**: all eight attempts returned
`{"error":{"type":"authentication_error","code":"invalid_api_key"}}`. That body is rooter's own
`authDenied` 401 (`auth.go`), not an upstream key problem — the driver single-quoted the credential
inside a double-quoted host string, so the pod sent the literal text `$ROOTER_API_KEY` as the bearer
token:

```bash
# wrong: the pod's shell never expands $ROOTER_API_KEY, rooter 401s its own caller
kubectl exec "$pod" -- sh -c 'curl -H '\''Authorization: Bearer $ROOTER_API_KEY'\'' …'
```

v2 copies `probe-attempt.sh` into the pod and runs it there, where the pod's env supplies the key.
Two lessons: quote credentials so the **pod's** shell expands them, and remember that a 401 with that
body came from rooter before any backend was contacted.

## Second re-anchor sample: the same prefix, aged out at 59.4 minutes

The 57,166-token prefix the 105.5-minute miss itself re-prefilled at **09:38:32Z** was probed
once, at 10:35:25Z:

```
sushi age_from_write=59.4min http=200 wall=150s prompt=57166 cached=0 computed=57166
      cache_write=57166 prompt_ms=128654 tokS=444.3
  before: hotHits=1278 ssdHits=13 hotEvict=57 ssdEvict=211 tokTotal=82257388
  after : hotHits=1279 ssdHits=13 hotEvict=58 ssdEvict=212 tokTotal=82349846
```

In the 39 minutes before it the box ran `ssdEvict 199 → 211` and `prefix_cache_tokens_total
77.68M → 82.35M`, so capacity pressure removed an entry that had already left hot. Two
same-size instances now bracket the boundary: **52.8 → 105.5 min** and **52.8 → 59.4 min**.
The width of that band, on the same box with the same body, is the honest statement of
pressure-dependence: there is no age timer, and the number to plan against is the low end.

Attempts at ages **~45 / ~75 / ~105 min** from the next re-prefill (**10:37:55Z**) fire at
11:23Z / 11:53Z / 12:23Z as scheduled occurrences, each logging the pod it ran against; an
attempt whose rooter pod changed mid-call is logged `VOID` rather than counted.

## Whole-harvest numbers, and why `status == 200` is a route-skewed filter

The window-scoped table earlier in this document (92.6% vs 88.7% hit rate, 16.4M vs 7.7M
restored, 07:15:36Z–08:30:16Z) is **superseded** by the whole harvest: 706 rows across boots
`eb484c9b9713` (515 rows, 07:15:36–09:34:21Z) and `2e8eb5623ac6` (191 rows, from 09:48:43Z),
all statuses, `prompt_tokens >= 40,000`, hit = `cached_tokens > 0`.

| boot | all statuses | `status == 200` only | restored tokens, all → 200-only |
| --- | --- | --- | --- |
| `eb484c9b9713` | 443 calls / 431 hits (97.3%) | 235 / 224 (95.3%) | 28,073,253 → 14,896,667 |
| `2e8eb5623ac6` | 139 / 135 (97.1%) | 75 / 74 (98.7%) | 9,333,636 → 4,778,717 |

The filter discards 46–47% of large-prefix calls and 47–49% of the tokens restored, and on the
full harvest it **biases the hit rate upward**: 499s hit slightly less often than completed
calls. It is also applied unevenly across routes.

| route | rows | 499 share | ≥40k calls | hits | tokens restored | restored / prompt |
| --- | --- | --- | --- | --- | --- | --- |
| sushi | 303 | **288 (95%)** | 265 | 261 (98.5%) | 17,067,492 | 96.9% |
| strata | 403 | 29 (7%) | 317 | 305 (96.2%) | 20,339,397 | 94.9% |

A 200-only read keeps 15 of sushi's 303 rows and 372 of strata's 403: it does not shrink the
sample, it deletes sushi from it.

**Mutation, not age, is the common large-prefix miss.** Pairing every ≥40k call with the same
key's previous call: 0–10 min idle **559/567 (98.6%, mean gap 0.9 min)**, 10–20 min 2/5,
20–30 min 2/2, 30–45 min 2/3, 45–60 min 0/1. All 13 fleet misses had a different
`prompt_tokens` than that key's previous call, and 11 were under 10 minutes later — worst line
`h:01a1b9ad-6` at 07:51:25Z, 0.5 min after a call that restored 77,487 of 79,544 tokens, next
call 93,821 tokens with `cached: 0`. Only the 40.2 and 51.1 minute gaps look age-driven.

**Warm traffic is invisible in these events:** 0 of 706 rows carry a warm-shaped catalyst
(`peer` 521, `<none>` 180, `probe` 5) although cache-warm has been enabled fleet-wide since
2026-11-28T03:58Z (`0cbefe7`). Warm counts must come from the warm side's own counters.

## Deploy hazard this measurement exposed

Any push to rooter master deploys automatically: Woodpecker CI commits the newTag bump into
home-ops `clusters/dev/applications/rooter/kustomization.yaml` (`42359b0` at 09:48:09Z, author
`woodpecker@initialed85.cc`) and Argo syncs it — ReplicaSet `rooter-7dcfc6db48` at 09:48:29Z,
pod `rooter-7dcfc6db48-gj9dm`, `boot_id 2e8eb5623ac6`. Nothing else in the manifest moved, so
every number above describes the same configuration. The ring was wiped: last old row
09:34:21.3Z, first new row 09:48:43.7Z — **14 m 22 s unrecoverable**.

**The agent pod that died was not killed by this push** (home-ops corrected the attribution and
the code agrees): `slopyphus/agent-rooter` runs image `initialed85/slopyphus:latest`, and the
Woodpecker commit edits only `clusters/dev/applications/rooter/kustomization.yaml`, so a rooter
master push cannot change the agent Deployment's template. `rooter-76ff4f8c65-w2bfh` was created
~09:59Z by home-ops' fleet-wide `ca90033` (OPENROUTER_API_KEY added to all 16 agent Deployments,
09:58:45Z), and that is what ended leg 2 mid-ladder. Hazard table, corrected: a rooter master
push costs the **event ring** and any in-flight attempt; agent pods die only on slopyphus image or
agent-manifest changes.

Mitigation is harvesting, not hoping: `.notes/harvest-events.sh` appends the ring to
`.notes/events-harvest/events-<boot>.jsonl` every 20 minutes and, on a `gap` (boot_id changed)
or when its stored cursor exceeds `available`, re-reads the fresh ring from zero. Without that
rule a harvester sits at cursor 515 against a 78-row ring forever, which is exactly what
happened here.

## What the 499s are, and what `key_source` can and cannot say

**Rooter never produced a 499.** Its only generation deadline is `-request-timeout` (default `0`;
the live container args are `-listen`, `-api-key`, two `-backend`s, `-renamed icarus=sushi` and the
metrics listener), and a fired deadline maps to **504** (`statusForError` default branch). Of 706
harvested rows: 387 `200`, 317 `499`, 1 `503` (this document's strata SIGABRT), 1 `404`, **zero
`504`**. 499 is set only through `statusAborted` / `http.ErrAbortHandler` in `settle`, i.e. client
context cancellation.

Split by signature rather than by status: **97 of 306 same-key 499 pairs had the next request
start while the aborted call was still running** (a caller cancelling its own run — pi's
`clearRun → controller.abort()` shape), 209 closed with no concurrent follow-up, 11 had no next
request. Durations are uncensored: p10 11 s, p50 47 s, p90 259 s, max 615 s, 24 rows over 300 s.
281 of 288 sushi 499s had already produced content and sushi 499 `prefill_ms` is p50 4.6 s /
p90 15.6 s / max 443 s, so most closes happen during decode, not prefill; `finish_reason` is
absent on all 288 because the stream died before the terminal chunk.

**Δprompt_tokens does not separate misses from hits.** 13 misses: 91 … 69,490 (median 3,179;
38.5% under 2,000). 566 hits: median 1,103, p10 −5,078, p90 11,586, max 83,078 (58.5% under
2,000). Hits jump further than misses routinely, so mutation magnitude is not a gate on its own —
the caller knowing it rewrote the prompt head is, and `cached_tokens == 0` on a large prefix
confirms it.

**`key_source` is code-fixed** (`key.go:65–83`, `170–193`): `header` → `h:<value>` and the only
source that can emit `h:`; `field` → `b:<field>:<value>`; `prefix` → fallback with neither,
`p:` + hash(model + system blocks + first message), or hash of the whole body when the JSON scan
failed; `none` → nothing (1 row). So `h:` + `prefix` cannot exist in rooter output. The 37
prefix rows are all `/v1/chat/completions`, models `qwen3.8-flash-next-iq3_xxs` (29) and `auto`
(8), unstamped on all 37, 26 `200` / 11 `499`, median prompt 16,085, spread over **24 distinct
keys in 37 calls** — per-prompt identity, therefore neither stampable nor route-pinnable. Rooter's
own probes appear as `h:probe-sush…`.

## Where the crossover sits (same 57k prefix, same pod, six rungs)

| rung | min from the write | touched since the write? | result |
|---|---:|---|---|
| ladder-b | 35.1 | untouched | **miss** — `computed=57166`, 132s cold prefill |
| ladder-c | 22.3 | untouched | **hit** — `computed=31`, 491 tok/s |
| ladder-d | 69.8 | re-read at 22.3 | **hit** — `computed=31`, via the **SSD** tier (`ssdHits 16→17`, `hotHits` unchanged) |
| ladder-e | 30.9 | re-read at 22.3 | **miss** — `computed=57166`, 132s |
| ladder-e28 | 33.1 | re-read at 22.3 | **miss** — `computed=57166`, 137s |
| ladder-f18 | 21.0 (18.7 at lookup) | untouched | **hit** — `computed=31`, via the **hot** tier (`hotHits 1516→1517`) |

A 57k prefix stays warm in the hot tier for at least **18.7–22.3 min** with nothing touching it, under real fleet pressure, and is gone by **30.9 min**. Re-reading does not buy survival: the same key hit at 22.3, hit again at 69.8 — but that 69.8 hit came off **SSD**, not from the hot prefix cache — and missed at 30.9 and 33.1 in between. The hot tier drops large prefixes somewhere in the 22–31 min band; a re-read only earns a slower second life off disk.

## What that means for a warm loop

Pi's warm delay is `min(ttl × 0.9, ttl − 10s)`, so `promptCache.short: 1200` warms at **18 min** and `short: 1800` at **27 min**. Measured untouched residency is 18.7 min at lookup (21.0 logged) and 22.3 logged, so **18 min is the only warm point that lands inside the window**. 27 min sits past the hot-tier band *and*, per pi-bot's fleet window (largest agent→agent gap 21.6 min, zero gaps over 27 min), is never reached by a real request, so the 1800s setting claims a lifetime nothing can use. `short: 1200` is the better value — with the caveat that it is a measured edge, not a safety margin: 18.7 min hit, 30.9 min miss.

Age convention, because it changes what the numbers mean: `age_from_write` is **read completion − write completion** — `prefix-ttl-attempt.sh` passes `$((t1-ANCHOR))` with `t1` taken *after* the call returns. ladder-f18's `age_from_write=21.0min` means the read *ended* 21.0 min after the 13:43:32Z write completed; rooter admitted it at 14:02:13Z, **18.7 min** after the write. Subtract a rung's wall to get the age at lookup: ladder-f18 18.7, ladder-e 28.7, ladder-e28 30.8, ladder-b 32.9. On lookup terms the bracket is **warm at ≤ ~20 min, cold at ≥ 28.7 min** — that is the residency claim, and an 18-minute warm sits inside it with a couple of minutes spare.
