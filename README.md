# toolgate: a tool-execution gateway for AI agents

**An agent that retries a call it never got an answer to applies the same
side effect three times out of three. Idempotency keys take that to zero.
They do nothing about the 47% duplication that the gateway's own retries
cause against an upstream that is not idempotent, and most of the systems
that advertise exactly-once do not say which half they mean.**

An autonomous agent working in the background calls third-party APIs on
someone's behalf. Those calls are the part most likely to go wrong:
upstreams are slow, rate-limited, intermittently broken, and not
idempotent. `toolgate` is the service between the agent and those APIs.
It takes a tool invocation, returns immediately, runs the call durably on
a worker pool, and reports back by polling or signed webhook.

The repository exists to answer one question with measurements:

> Which reliability mechanism actually buys the most, and what does each cost?

Full numbers, with the command that reproduces each, are in
[docs/FINDINGS.md](docs/FINDINGS.md).

## Headline results

Three runs of each experiment against a fake provider whose latency,
error rate and rate limit the benchmark controls.

| Mechanism | Without | With | What it buys |
| --- | ---: | ---: | --- |
| Idempotency keys | 66.7% duplicate side effects | **0%** | Client retries stop duplicating |
| Read-through cache | 300 upstream calls, 111ms p50 | **20 calls, 17ms p50** | 93% fewer calls, 85% lower median |
| Provider token bucket | 125 of 200 jobs complete | **200 of 200** | 82% of attempts stop being wasted |

The result that changed how I would build this again is in
[experiment 1](docs/FINDINGS.md#1-idempotency-keys-stop-client-duplication-completely-and-retry-duplication-not-at-all):
an idempotency key at the gateway solves *client* duplication and does
nothing about *retry* duplication, because a gateway cannot make a
non-idempotent upstream idempotent. Against a provider failing half its
calls after already applying the effect, the duplicate rate climbs back
to 46.8% with keys fully working.

## What it does

```
  agent  --POST /v1/tools/{tool}/invoke-->  API  --> Postgres (queue + records)
                                             |            ^
                      202 + execution id  <--+            | FOR UPDATE SKIP LOCKED
                                                          |
                             Redis <---------------->  Workers  ---> third-party API
                        (cache, token buckets)            |
                                                          v
                                                   outbox --> HMAC-signed webhook
```

- **Durable execution.** A submitted call survives an API restart, a
  worker crash, and a provider outage. State lives in Postgres, not in
  memory.
- **Exactly-once submission.** A partial unique index on
  `(caller_id, idempotency_key)` refuses the duplicate at insert time,
  rather than application code hoping to win a race.
- **Backpressure before the call.** A per-provider token bucket, as one
  atomic Redis Lua script so concurrent workers cannot overdraw. The
  request you do not send is the one that does not get rejected.
- **Classified failures.** 5xx, 429, timeouts and connection errors
  retry with exponential backoff and full jitter. Other 4xx and malformed
  bodies fail terminally without consuming the retry budget, because
  retrying a 401 forever is how one broken credential becomes a
  provider-wide outage.
- **Transactional outbox.** The event and the state change are written in
  one transaction, so a webhook can never fire for work that rolled back
  and a crash before delivery leaves a pending row rather than a lost
  notification.
- **No SSRF.** Callback URLs are resolved and rejected if they point at
  loopback, private, link-local or reserved space, at submission and
  again at delivery.

The data model and the reasoning behind it are in
[docs/SCHEMA.md](docs/SCHEMA.md).

## Running it

Needs Docker and Python 3.13.

```bash
docker compose up -d                       # postgres, redis, api, workers, dispatcher
curl -s localhost:8000/readyz
```

Or run the pieces directly:

```bash
pip install -e ".[dev]"
docker compose up -d postgres redis
python -m toolgate              # API on :8000, applies migrations on boot
python -m toolgate.worker       # a worker
python -m toolgate.dispatcher   # the outbox dispatcher
```

Invoking a tool:

```bash
curl -X POST localhost:8000/v1/tools/hn.get_item/invoke \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOOLGATE_API_KEY" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"args": {"id": 8863}}'
# 202 {"id": "925e4f6d-...", "state": "queued", "attempts": 0, ...}

curl localhost:8000/v1/executions/$ID -H "Authorization: Bearer $TOOLGATE_API_KEY"
# 200 {"state": "succeeded", "attempts": 1,
#      "result": {"title": "My YC app: Dropbox - Throw away your USB drive", ...},
#      "attempt_history": [{"attempt_no": 1, "outcome": "success",
#                           "status_code": 200, "duration_ms": 929}]}
```

Call it again with the same arguments and the cache answers on the request
path, with no execution row created at all: `200 {"cached": true, ...}`.

Reuse an `Idempotency-Key` with *different* arguments and it is a conflict
rather than a convenience, because returning the first call's result would
be a silent correctness bug:
`409 {"detail": "Idempotency-Key was already used with different arguments"}`.

## Providers

Two real ones and one that lies on command:

- **GitHub REST API**, which has genuine rate limits, `ETag` support and
  secondary-limit behaviour. Works unauthenticated at 60 requests an hour.
- **Hacker News Firebase API**, keyless and read-heavy.
- **A fake provider** in `bench/fake_provider/` with configurable latency,
  error rate and 429 behaviour, and a side-effect counter. Every
  controlled measurement runs against it, because you cannot ask GitHub
  for a 7% error rate at 40ms and then ask for it again next week.

Adding a provider is a migration, not a module: a tool is a method, a
path template and a JSON Schema for its arguments.

## Tests

```bash
docker compose up -d postgres redis
pytest -v
```

Unit tests cover the token bucket, the backoff schedule, cache key
canonicalization, failure classification, credential encryption and the
SSRF guard. Integration tests run against real Postgres and Redis and
cover the parts that only break under concurrency: 20 simultaneous
submissions of one idempotency key creating exactly one row, a claimed
row being invisible to a second worker, an expired lease being reclaimed,
a terminal failure not consuming retries, and the outbox surviving a
restart mid-batch.

The idempotency tests assert against the fake provider's own side-effect
counter rather than the gateway's bookkeeping, so the gateway cannot mark
its own homework.

## What is deliberately not here

No OAuth authorization-code flow: credentials are stored encrypted and
injected as headers. No Kubernetes. No web UI. No multi-tenancy beyond a
scoped caller key. Each of those is a real thing a production version
would need and none of them would demonstrate anything the rest of the
system does not already demonstrate.
