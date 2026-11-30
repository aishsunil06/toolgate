"""Prometheus metrics.

Named for the questions an on-call engineer actually asks: is work piling
up, which tool is failing, is the cache doing anything, are we waiting on
a provider.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

INVOCATIONS = Counter(
    "toolgate_invocations_total",
    "Tool invocations accepted by the API, by outcome at submission time.",
    ["tool", "outcome"],
)

EXECUTION_DURATION = Histogram(
    "toolgate_execution_duration_seconds",
    "Wall time of a single upstream call.",
    ["tool"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0),
)

ATTEMPTS = Counter(
    "toolgate_attempts_total",
    "Upstream attempts, by classified outcome.",
    ["tool", "outcome"],
)

CACHE_EVENTS = Counter(
    "toolgate_cache_events_total",
    "Read-through cache hits and misses.",
    ["tool", "event"],
)

RATE_LIMIT_WAITS = Counter(
    "toolgate_rate_limit_waits_total",
    "Times a worker was told to wait by a provider's token bucket.",
    ["provider"],
)

QUEUE_DEPTH = Gauge(
    "toolgate_queue_depth",
    "Executions currently in each state.",
    ["state"],
)

WEBHOOK_DELIVERIES = Counter(
    "toolgate_webhook_deliveries_total",
    "Outbox webhook delivery attempts, by outcome.",
    ["outcome"],
)
