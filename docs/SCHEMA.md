# The data model, and why it is shaped this way

Six tables. Three of the decisions behind them do most of the work, and
each one is a trade rather than a best practice.

## The queue lives in Postgres

`executions` is both the system of record and the job queue. Workers claim
rows with a single statement:

```sql
UPDATE executions e
SET state = 'running', locked_by = $1, lease_expires_at = now() + ...
FROM (
    SELECT id FROM executions
    WHERE next_attempt_at <= now()
      AND (state = 'queued' OR (state = 'running' AND lease_expires_at < now()))
    ORDER BY next_attempt_at
    FOR UPDATE SKIP LOCKED
    LIMIT $3
) due
WHERE e.id = due.id
RETURNING e.*;
```

`SKIP LOCKED` is what lets N workers poll one table without serialising:
a row another worker is mid-claim on is passed over rather than waited
for.

**What this buys.** No broker to deploy, monitor or lose messages in.
Queue depth is `SELECT state, count(*) FROM executions GROUP BY 1`. A job
and its result live in one row, so there is no window where the queue and
the database disagree about what happened.

**What it costs.** A throughput ceiling well below a dedicated broker, and
it is measured rather than asserted: see experiment 4 in
[FINDINGS.md](FINDINGS.md), which sweeps workers from 1 to 16 and reports
where the curve flattens.

**When this would be the wrong call.** Past the measured ceiling, or if
the queue needed fan-out to multiple independent consumer groups. Neither
is true here.

## Idempotency is an index, not a check

```sql
CREATE UNIQUE INDEX executions_idem_uniq
    ON executions (caller_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
```

The obvious implementation is to look for an existing row and insert if
there is none. That is a race with a comfortable-looking shape: two
concurrent submissions both read nothing and both insert.

Here the insert is `ON CONFLICT ... DO NOTHING RETURNING *`. Both requests
reach the database, one gets a row back and is told it created it, and the
other gets nothing back and re-reads the winner. Correctness comes from
the index rather than from application code winning a race.

The index is partial because most executions have no key, and `NULL` is
not equal to `NULL`, so unkeyed submissions never collide with each other.

## Attempts are rows, not log lines

`execution_attempts` records every single try: which worker, when, what
status, how long, and how the failure was classified. Nothing in the
service needs this to run.

It exists because retry behaviour is otherwise unobservable. "Did the
backoff work" and "how often does a 429 turn into a dead letter" are SQL
queries against this table rather than a grep through logs that have since
rotated. Every number in experiment 1 and experiment 3 is computed from
it.

It also makes crash recovery honest: the attempt row is written before the
settle transaction, so a worker that dies mid-flight leaves evidence of
what it was doing rather than a row that silently reverts to `queued`.

## The outbox

`outbox` rows are written **in the same transaction as the state change**
that produced them. That single fact is the reason the table exists:

- A webhook can never fire for work that rolled back.
- A crash between "job succeeded" and "webhook sent" leaves a pending row,
  not a lost notification.

Delivery is at-least-once. The receiver is expected to dedupe on
`execution_id`, which is why the HMAC signature covers the body that
carries it.

`next_attempt_at` doubles as a lease on the `sending` state. Claiming a
row pushes it forward; `claim_outbox` will re-claim a `sending` row whose
lease has passed. Without that, a dispatcher killed mid-batch leaves its
claimed rows stranded in `sending` with nothing in the system that ever
looks at them again, which turns the table that exists to prevent lost
webhooks into the thing that loses them.

## Leases are per row, not per batch

A worker claims a batch and processes it one row at a time, so a single
`now() + lease` stamped across the batch gives the last row the lease
minus everything before it. Each row therefore gets its lease refreshed
immediately before its own upstream call, sized to at least twice that
tool's timeout, and the worker re-checks that it still owns the row at
the same moment. If it does not, it skips the row rather than calling
the upstream, because the other worker is already doing so.

Every state transition a worker makes carries `locked_by` in its `WHERE`
clause. Without that guard a worker whose lease expired mid-call can
return and move a row another worker already settled, taking a terminal
execution backwards into the queue to be run a second time.

## State machine

```
            +-----------+
            |  queued   |<-------------------+
            +-----------+                    |
                  | claim                    | retryable failure,
                  v                          | attempts < max
            +-----------+                    |
            |  running  |--------------------+
            +-----------+
              |   |    |
    success   |   |    | retryable failure, attempts >= max
              |   |    +-------------------> dead_letter
              |   |
              |   +--> terminal failure ---> failed
              v
          succeeded
```

`failed` and `dead_letter` are deliberately different states. `failed`
means the upstream gave a definite answer and it was no: a 404, a 401, a
malformed body. `dead_letter` means the upstream never gave a usable
answer and the retry budget ran out. The first is a bug in the request,
the second is a problem with the provider, and an operator looking at a
dashboard needs to tell them apart.
