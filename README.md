# skip-locked

[![CI](https://github.com/DuranEmilio/skip-locked/actions/workflows/ci.yml/badge.svg)](https://github.com/DuranEmilio/skip-locked/actions/workflows/ci.yml)

A job queue for [Bun](https://bun.com) that lives in your PostgreSQL database. No Redis and no
dependencies: it uses the PostgreSQL client built into Bun.

> **Status: v0.1, not on npm yet.** Tested with Bun 1.4.4 and PostgreSQL 18.

```sh
bun add github:DuranEmilio/skip-locked
```

```ts
import { SQL } from "bun";
import { Queue } from "skip-locked";

const sql = new SQL(process.env.DATABASE_URL!);
const queue = new Queue(sql);
await queue.migrate();

const sendWelcome = queue.define<{ email: string }>(
  "send-welcome",
  async ({ email }) => {
    await mailer.send(email, "Welcome!");
  },
);

// The user and the job are saved together, or neither is
await sql.begin(async (tx) => {
  const [user] = await tx`insert into users ${tx(data)} returning email`;
  await sendWelcome.enqueue({ email: user.email }, { tx });
});

const worker = queue.work({ concurrency: 10 });
process.on("SIGTERM", () => worker.stop());
```

## Why a queue in PostgreSQL

With a queue in Redis, saving a row and enqueueing its job are two writes to two systems. One
can succeed and the other fail: a welcome email for a user that was rolled back, or a user
that never gets one. Here the job is a row in the same database, written in the same
transaction.

It is also one service less to run, and the jobs are a table you can query.

## What it guarantees

Each of these has a test in [`test/queue.test.ts`](test/queue.test.ts) that runs against a real
PostgreSQL, including two that kill a worker process with `SIGKILL` in the middle of a job.

[`test/chaos.test.ts`](test/chaos.test.ts) checks them together: 6,000 jobs are enqueued, one
in ten in a transaction that rolls back, while four worker processes run them and one of the
four is killed and replaced every 150 to 400 ms. Every committed job must run and no
rolled-back job may.
A typical run kills about 45 workers, loses no job, and runs between 2 and 20 jobs twice.

The tests are checked too: [`test/mutate.ts`](test/mutate.ts) breaks the library in 15 ways,
one at a time (no row locks, no lease renewal, no check of the reservation...), and expects a
test to fail each time.

1. **Transactional enqueue.** A job enqueued with `{ tx }` exists only if that transaction
   commits.
2. **At-least-once delivery.** A committed job is never lost. It finishes, or it ends in the
   `failed` state with its last error after using all its attempts.
3. **One worker at a time.** A job is reserved by one worker for as long as that worker keeps
   renewing its lease.
4. **Crash recovery.** If a worker dies, its jobs go back to the queue once their lease
   expires (30 seconds by default).
5. **Graceful shutdown.** `stop()` takes no more jobs and waits for the running ones.

## What it does not guarantee

- **Exactly-once.** A job can run more than once: when a worker dies after doing the work and
  before recording it, or when it stops renewing its lease and another worker takes over.
  Write handlers that are safe to repeat. `job.id` is the same on every attempt, so it works
  as an idempotency key.
- **Order.** Jobs start roughly oldest first. With several workers or retries, not strictly.
- **A time limit for handlers.** A handler that never returns keeps its slot. The lease
  proves that the worker process is alive, not that the job is making progress.

Out of scope: rate limits, workflows, a dashboard, other databases, Node.js. If you need those
today, [pg-boss](https://github.com/timgit/pg-boss) and
[Graphile Worker](https://worker.graphile.org) are mature. This library is for Bun projects
that want no dependencies, and it is small enough to read: one file.

## API

### `new Queue(sql, { schema })`

`sql` is your `Bun.SQL` client. `schema` (default `skip_locked`) holds the queue's tables.

### `queue.migrate()`

Creates or updates the tables. Call it on every start: instances that start at the same time
wait for each other.

### `queue.define(name, handler, { maxAttempts, backoff })`

Registers a kind of job and returns an object with `enqueue`. The handler receives the payload
and a `job` with `id`, `name`, `attempt`, `maxAttempts` and `signal`.

- `maxAttempts`: times a job may start before it is marked `failed`. Default 5.
- `backoff(attempt)`: milliseconds to wait after a failed attempt. Default: 15 s, 1 min,
  4 min, 16 min, up to 1 h, with ±25% jitter.

A process that only enqueues defines the job too and never calls `work()`.

### `job.enqueue(payload, { tx, runAt })`

Adds a job and resolves with its id. The payload is anything JSON can hold.

- `tx`: a transaction from `sql.begin()`.
- `runAt`: a `Date`. The job does not start before it.

### `queue.work({ concurrency, lease, pollInterval, onError })`

Starts running jobs and returns a worker.

- `concurrency`: jobs at the same time. Default 10.
- `lease`: milliseconds a job stays reserved without being renewed. Default 30 000.
- `pollInterval`: milliseconds between checks for jobs that no notification announced
  (delayed jobs, retries). Default 1000.
- `onError(error, job?)`: called for every handler failure and every internal error. Default
  `console.error`.

### `worker.stop({ timeout })`

Waits for the running jobs. After `timeout` ms (default 30 000) it aborts their `signal` and
hands them back to the queue.

### Failed jobs

They stay in the table with their error:

```sql
select id, name, payload, attempts, last_error from skip_locked.jobs where state = 'failed';

-- give them one more attempt
update skip_locked.jobs set state = 'pending', run_at = now() where state = 'failed';
```

Never lower `attempts`: the library uses it to tell reservations apart.

## How it works

**One table.** A job is a row that is `pending`, `running` or `failed`. A finished job is
deleted, so the table holds only work that is still to be done.

**One statement per turn.** A worker's loop sends a single statement that deletes the jobs it
has finished and claims the next ones:

```sql
with done as (
  delete from skip_locked.jobs j using unnest($1, $2) as mine (id, attempts)
  where j.id = mine.id and j.attempts = mine.attempts and j.state = 'running'
),
next as materialized (
  select id from skip_locked.jobs
  where state = 'pending' and run_at <= now() and name = any($3)
  order by run_at, id
  limit $4 -- free slots
  for update skip locked
)
update skip_locked.jobs j
set state = 'running', attempts = attempts + 1, locked_until = now() + $5
from next where j.id = next.id
returning j.*;
```

`for update skip locked` is what lets many workers claim at the same moment: each one skips
the rows another is taking instead of waiting for them.

Jobs that finish while the statement is on its way go in the next one. An idle worker acts
at once, and a busy one pays one round trip and one commit for many jobs.

**Leases, not open transactions.** The reservation is a timestamp in the row
(`locked_until`), not a lock held by an open transaction. Transactions stay short, a running
job uses no connection, and a dead worker needs no detection: its lease is not renewed and
expires. Every worker renews its leases three times per lease, and puts expired ones back in
the queue, or marks them `failed` when no attempts are left, so a job that crashes its worker
cannot loop forever.

**Late workers change nothing.** `attempts` grows on every claim and never shrinks, so
`(id, attempts)` names one reservation. Every write a worker makes checks it. A worker that
lost its lease and finishes late finds that its reservation is gone, and its result is
discarded.

**Waking up.** `enqueue` sends a `NOTIFY` in the same statement as the insert. PostgreSQL
delivers it at commit and drops it on rollback, so workers wake up exactly when a job becomes
visible. Polling covers everything a notification cannot: delayed jobs, retries, and
notifications missed while reconnecting.

**One clock.** Every comparison of time uses the database's `now()`. Workers on machines with
different clocks agree on when a job is due and when a lease has expired.

## Performance

One laptop, everything in Docker, a handler that does nothing. The method, the raw rounds and
the limits of these numbers are in [`bench/`](bench/README.md).

|                                                  | Enqueue (jobs/s) | Process (jobs/s) | Wait p50 (ms) | Wait p99 (ms) |
| ------------------------------------------------ | ---------------: | ---------------: | ------------: | ------------: |
| skip-locked · PostgreSQL, default                |            5,730 |           14,496 |           1.4 |           7.2 |
| skip-locked · PostgreSQL, synchronous_commit off |           17,547 |           14,688 |           1.4 |           4.6 |
| BullMQ · Redis, default                          |           44,327 |           31,848 |           1.1 |           4.4 |
| BullMQ · Redis, appendfsync always               |           20,674 |           14,185 |           1.6 |           9.5 |

- **Redis is faster with its defaults**: about 2× at running jobs and 8× at enqueueing them.
  With those defaults Redis does not write each job to disk before answering, and PostgreSQL
  does.
- **When both write every job to disk first** (rows 1 and 4), running jobs costs the same and
  enqueueing is about 3.5× slower.
- **A job starts just as soon**: an idle worker has it about 1 ms after the call to
  `enqueue()`.
- **The cost of enqueueing is the commit.** Alone, each job is a transaction. Inside a
  transaction your app was already making, it is one more insert.

## Development

```sh
bun install
bun run db        # PostgreSQL 18 in Docker on 127.0.0.1:54329, removed when stopped
bun test          # about 20 seconds, the chaos test included
bun run mutate    # about 3 minutes: breaks the library on purpose, the tests must notice
bun check         # types
bun fmt           # format
docker stop skip-locked-pg
```

Tests read `DATABASE_URL` if you prefer another server. Each test creates and drops its own
schema.

## Roadmap

- **v0.2**: deduplication keys, priorities, recurring jobs, enqueueing many jobs in one
  statement, retention of finished jobs, `stats()`.
- **v1.0**: design notes, an example app, npm.

## License

[MIT](LICENSE)
