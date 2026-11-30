# Findings

Three experiments, each run three times, each reported with its spread and
the command that reproduces it. A single run is not a result, so no number
here comes from one.

Two further experiments are implemented and not yet run: the worker-count
throughput sweep (`bench/experiments/throughput.py`) and the crash-recovery
measurement (`bench/experiments/recovery.py`). They are listed under
[not yet measured](#not-yet-measured) with what they will report, and
nothing in this document or the README depends on them.

Everything runs against the fake provider in `bench/fake_provider/`, whose
latency, error rate and rate limit are set by the experiment. Reliability
cannot be measured against an upstream whose failures you do not control.

Measured on one machine: Windows 11, Python 3.13, Postgres 17 and Redis 7
in Docker. Absolute throughput and latency are machine-specific. The
ratios between the with and without arms are the result; the absolute
numbers are context for them.

Reproduce everything with:

```bash
docker compose up -d postgres redis
python -m bench.run_all --reps 3
```

---

## 1. Idempotency keys stop client duplication completely, and retry duplication not at all

`python -m bench.experiments.idempotency`

100 logical operations, each submitted 3 times, the way an agent that
times out and retries would. The fake provider counts every side effect
it applies, and it counts *before* deciding whether to fail, because a
real API that charges a card and then times out has still charged the
card. That counter is the oracle. The gateway's own bookkeeping is never
asked to grade itself.

| Scenario | Side effects | Duplicate rate | Spread across 3 runs |
| --- | ---: | ---: | --- |
| No idempotency key, healthy upstream | 300 | **66.7%** | 0.667 to 0.667 |
| Idempotency key, healthy upstream | 100 | **0%** | 0.000 to 0.000 |
| Idempotency key, upstream failing 50% of calls | 188 | **46.8%** | 0.438 to 0.503 |

**The first two rows are the expected result.** Without a key, three
submissions of the same operation are three executions and three side
effects: two out of every three are waste, and against a real API that
sends money or messages, two out of three are a bug. With a key the
partial unique index on `(caller_id, idempotency_key)` refuses the
duplicate at insert time, and 300 submissions become exactly 100 side
effects.

**The third row is the one worth reading.** The key is still doing its
job: 100 submissions, 100 executions. But the upstream is failing half
its calls after it has already applied the effect, so the gateway's own
retries re-apply it, and the duplicate rate climbs back to 46.8%.

An idempotency key at the gateway solves *client* duplication. It does
nothing about *retry* duplication, because the gateway cannot make a
non-idempotent upstream idempotent by wanting it to. That requires the
provider to accept an idempotency key of its own and honour it, which is
exactly why Stripe and others publish one. A gateway that advertises
exactly-once without saying which half it means is advertising the easy
half.

---

## 2. The cache removes 91% of upstream calls and most of the latency

`python -m bench.experiments.cache`

300 invocations drawn from a Zipf distribution (s = 1.2) over 20 distinct
resources, which is the shape of real agent polling: a few things are
checked constantly and the long tail is touched once. The upstream takes
25ms. Four workers run continuously, so latency is what a caller actually
waits, not what a cold pool costs.

| | Upstream calls | Hit rate | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cache on | **20** | 93.3% | **16.8ms** | 99.0ms | 137.6ms |
| Cache off | 300 | 0% | 111.5ms | 167.7ms | 199.4ms |
| | **-93.3%** | | **-85%** | -41% | -31% |

Spread across three runs: upstream calls 19 to 20 with the cache on, 300
exactly with it off; p50 16.8ms to 23.1ms against 111.4ms to 130.6ms.

The p50 improvement is larger than the p95 and p99 improvements, and that
is the interesting part. A cache hit is answered on the request path and
costs about 10ms. A miss costs a full queue round trip: insert, claim,
upstream call, settle, poll. The tail is made of misses, and misses are
not faster for having a cache in front of them. What the cache changes is
how many requests are in the tail at all.

This is also why the cache sits in front of the queue rather than inside
the worker. A hit never creates an execution row, so it costs no queue
depth, no worker time and no database write. Caching inside the worker
would have saved the upstream call and none of the rest.

---

## 3. Without a rate budget, 44% of the work never completes at all

`python -m bench.experiments.ratelimit`

The upstream is capped at 20 requests a second and the gateway is handed
200 jobs across 8 workers, which is several times the budget. Each job
retries up to 5 times before it is dead-lettered. The only difference
between the two arms is whether the gateway spends a token before calling.

| | Upstream attempts | 429s | Wasted attempts | Completed | Dead-lettered |
| --- | ---: | ---: | ---: | ---: | ---: |
| Token bucket on | **202** | **2** | **1.0%** | **200 / 200** | **0** |
| Token bucket off | 691 | 566 | 81.9% | 125 / 200 | 75 |

Spread across three runs: 429s were 2 with the bucket on and 508 to 575
with it off; completions were 200/200 against 122, 125 and 150; dead
letters were 0 against 50 to 78.

Without the bucket, 82% of everything the gateway sent was refused. Each
refusal is a retry, each retry competes with work that has not been tried
yet, and a job that loses that competition five times is dead-lettered.
**75 of 200 jobs failed permanently without the upstream ever being
unavailable.** It was merely busy, and the gateway turned busy into
broken by arguing with it.

The goodput numbers are the part that looks wrong and is not. The
unlimited arm finished its run *faster* in wall-clock terms, 11.5s
against 15.4s, and its goodput per second is only 9% lower. It finished
faster because it gave up on 37% of the work. Measuring requests per
second here would have scored the broken configuration as nearly as good
as the correct one. Completion rate is the metric that tells the truth,
which is the argument for choosing the metric before running the
experiment rather than after.

The cost of the correct configuration is about 34% more wall-clock time.
That is what backpressure costs, and it is the right trade: 15 seconds
and everything succeeds, or 11 seconds and 75 jobs are gone.


---

## Not yet measured

Two experiments are written and runnable but have no numbers here yet, so
neither is cited anywhere in this repository.

### 4. Where a Postgres queue stops scaling

`python -m bench.experiments.throughput`

Sweeps workers from 1 to 16 against a zero-latency upstream and reports
executions per second and speedup against a single worker. Putting the
queue in Postgres instead of a broker is a trade, and the cost side of
that trade is a throughput ceiling. The claim in
[SCHEMA.md](SCHEMA.md#the-queue-lives-in-postgres) that the ceiling is
acceptable is currently an assertion, which is exactly the kind of claim
this repository exists to avoid making.

### 5. Crash recovery

`python -m bench.experiments.recovery`

Kills a worker subprocess mid-execution and reports time-to-reclaim
against the lease duration, plus whether any work was lost or duplicated.

The *behaviour* is already covered by tests, which do pass:
`test_expired_lease_is_reclaimable` in
`tests/integration/test_queries.py` shows a dead worker's row being
reclaimed by another worker and completing exactly once. What is missing
is the timing number, not the correctness guarantee.
