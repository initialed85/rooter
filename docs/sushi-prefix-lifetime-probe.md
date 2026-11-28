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
| `+120min` | 14:11:5xZ (7,32x s) | 120 min (45 min from the rewrite) | pending | — | — | — | — |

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
