# skip-locked

[![CI](https://github.com/DuranEmilio/skip-locked/actions/workflows/ci.yml/badge.svg)](https://github.com/DuranEmilio/skip-locked/actions/workflows/ci.yml)

A job queue for [Bun](https://bun.com) that lives in your PostgreSQL database. No Redis and no
dependencies: it uses the PostgreSQL client built into Bun.

> **Status: v0.2.** Tested with Bun 1.4.4 and PostgreSQL 18.

```sh
bun add skip-locked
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

The tests are checked too: [`test/mutate.ts`](test/mutate.ts) breaks the library in 28 ways,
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
6. **One job per key.** With a `key`, at most one job of its kind is waiting or running,
   even when many processes enqueue it at the same moment.
7. **One run per interval.** A recurring job is enqueued once per interval, however many
   workers are running.

## What it does not guarantee

- **Exactly-once.** A job can run more than once: when a worker dies after doing the work and
  before recording it, or when it stops renewing its lease and another worker takes over.
  Write handlers that are safe to repeat. `job.id` is the same on every attempt, so it works
  as an idempotency key.
- **Order.** Jobs start by priority and then oldest first, but only roughly: with several
  workers or retries, not strictly.
- **Every run of a recurring job.** Intervals that pass while no worker is running are
  skipped, not caught up.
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

### `queue.define(name, handler, { maxAttempts, backoff, priority, every })`

Registers a kind of job and returns an object with `enqueue` and `enqueueMany`. The handler
receives the payload and a `job` with `id`, `name`, `attempt`, `maxAttempts` and `signal`.

- `maxAttempts`: times a job may start before it is marked `failed`. Default 5.
- `backoff(attempt)`: milliseconds to wait after a failed attempt. Default: 15 s, 1 min,
  4 min, 16 min, up to 1 h, with ±25% jitter.
- `priority`: the priority of the jobs enqueued without one. Default 0.
- `every`: milliseconds. Makes the job [recurring](#recurring-jobs).

A process that only enqueues defines the job too and never calls `work()`.

### `job.enqueue(payload, { tx, runAt, priority, key })`

Adds a job and resolves with its id. The payload is anything JSON can hold.

- `tx`: a transaction from `sql.begin()`.
- `runAt`: a `Date`. The job does not start before it.
- `priority`: an integer. Among the jobs that are due, the highest starts first, and the
  oldest among equals.
- `key`: a string, for work that should not pile up. At most one job of this kind with this
  key is waiting or running. While there is one, enqueueing again adds nothing and resolves
  with the id of that job, which is not changed. The key is free again when the job finishes
  or ends as `failed`.

```ts
// Many changes to the same account: one sync waiting, not one per change
await syncAccount.enqueue({ accountId }, { key: accountId });
```

The job that holds the key may already be running, and may have read your data before the
latest change. If that matters, have the handler check for newer data before it ends.

### `job.enqueueMany(payloads, { tx, runAt, priority })`

Adds one job per payload in a single statement and resolves with their ids, in the same
order. The options apply to all of them. There is no `key`.

```ts
await sendWelcome.enqueueMany(
  users.map(({ email }) => ({ email })),
  { tx },
);
```

### `queue.work({ concurrency, lease, pollInterval, keepCompleted, keepFailed, onError })`

Starts running jobs and returns a worker.

- `concurrency`: jobs at the same time. Default 10.
- `lease`: milliseconds a job stays reserved without being renewed. Default 30 000.
- `pollInterval`: milliseconds between checks for jobs that no notification announced
  (delayed jobs, retries). Default 1000.
- `keepCompleted`: milliseconds a finished job stays in the table, in the `completed` state.
  Default 0: it is deleted the moment it finishes. `Infinity` keeps it forever.
- `keepFailed`: milliseconds a `failed` job stays in the table. Default `Infinity`.
- `onError(error, job?)`: called for every handler failure and every internal error. Default
  `console.error`.

Every worker deletes the kept jobs that are older than its own two values, so give all your
workers the same ones.

### `worker.stop({ timeout })`

Waits for the running jobs. After `timeout` ms (default 30 000) it aborts their `signal` and
hands them back to the queue.

### `queue.stats()`

Resolves with the number of jobs of each kind, by state:

```ts
await queue.stats();
// [{ name: "send-welcome", pending: 12, scheduled: 3, running: 10, completed: 0, failed: 1, wait: 840 }]
```

- `pending`: due, and waiting for a worker to be free.
- `scheduled`: not due yet. Delayed jobs, and failed attempts waiting for the next one.
- `completed`: finished and kept, see `keepCompleted`.
- `wait`: milliseconds the longest-waiting pending job has been due, or `null` when none is
  pending. It grows when the workers cannot keep up.

A kind with no job in the table is not in the list. The query reads the whole table.

### Recurring jobs

```ts
queue.define("send-digest", () => sendDigest(), { every: 60 * 60 * 1000 });
```

The workers enqueue the job themselves, once per interval however many of them are running.
The handler receives `null` as its payload.

- Intervals follow the clock, not the moment a worker started: every hour means at :00,
  every 24 hours means at 00:00 UTC.
- A run starts within `pollInterval` of its time, and is retried like any other job.
- A run does not wait for the previous one: if a run takes longer than the interval, two of
  them overlap.
- Intervals that pass while no worker is running are skipped.
- `every` is 1000 or more.

### Failed jobs

They stay in the table with their error, forever unless the workers set `keepFailed`:

```sql
select id, name, payload, attempts, last_error from skip_locked.jobs where state = 'failed';

-- give them one more attempt
update skip_locked.jobs set state = 'pending', run_at = now() where state = 'failed';
```

Never lower `attempts`: the library uses it to tell reservations apart. If a failed job has
a `key` that a newer job now holds, the update fails with a unique violation: delete the
failed job instead.

### Upgrading

`migrate()` brings the tables of an earlier version up to date and keeps the jobs in them.
Processes still on v0.1 work against the upgraded tables, so v0.2 can be deployed one process
at a time.

## How it works

**One table.** A job is a row that is `pending`, `running` or `failed`. A finished job is
deleted unless the worker is told to keep it, so by default the table holds only work that is
still to be done.

**One statement per turn.** A worker's loop sends a single statement that deletes the jobs it
has finished (or marks them `completed`) and claims the next ones:

```sql
with done as (
  delete from skip_locked.jobs j using unnest($1, $2) as mine (id, attempts)
  where j.id = mine.id and j.attempts = mine.attempts and j.state = 'running'
),
next as materialized (
  select id from skip_locked.due($3, $4) as id -- the kinds of job, the free slots
)
update skip_locked.jobs j
set state = 'running', attempts = attempts + 1, locked_until = now() + $5
from next where j.id = next.id
returning j.*;
```

Jobs that finish while the statement is on its way go in the next one. An idle worker acts
at once, and a busy one pays one round trip and one commit for many jobs.

`due` is the function that picks the jobs and locks them:

```sql
create function skip_locked.due(names text[], slots int) returns setof bigint
language sql rows 10 set enable_sort = off as $$
  select id from skip_locked.jobs
  where state = 'pending' and run_at <= now() and name = any(names)
  order by priority desc, run_at, id
  limit slots
  for update skip locked
$$;
```

`for update skip locked` is what lets many workers claim at the same moment: each one skips
the rows another is taking instead of waiting for them.

**A claim that does not depend on statistics.** The jobs to claim are the first entries of
an index, already in order. PostgreSQL does not always read them that way. When it believes
that few rows match, it reads every job that is due and sorts them, and it believes so when
the table's statistics are missing or out of date, which is usual in a table that fills and
empties. `due` is a function so that it can turn sorting off for that one query: the planner
has to walk the index and stop at the limit. With 20,000 jobs waiting in a new table, a
claim of 50 went from reading 20,000 index entries to reading about 100.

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

**Keys are a unique index.** `key` is a column with a unique index over the jobs that are
waiting or running. The insert that finds the key taken adds nothing, and the statement
returns the job already there. No lock is held, and two processes that enqueue the same key
at the same moment cannot both add a job.

**A recurring job is a row that only moves forward.** Time is cut into intervals counted
from 1970, the same for every worker. A second table holds, for each recurring job, the last
interval whose job was enqueued. Twice per interval each worker asks for the next one: the
first to ask moves the row forward and enqueues the job in the same statement, and the
others find the row already moved.

**One clock.** Every comparison of time uses the database's `now()`. Workers on machines with
different clocks agree on when a job is due, when a lease has expired and when an interval
begins.

## Performance

One laptop, everything in Docker, a handler that does nothing. The method, the raw rounds and
the limits of these numbers are in [`bench/`](bench/README.md).

|                                                  | Enqueue (jobs/s) | Process (jobs/s) | Wait p50 (ms) | Wait p99 (ms) |
| ------------------------------------------------ | ---------------: | ---------------: | ------------: | ------------: |
| skip-locked · PostgreSQL, default                |            5,411 |           31,621 |           1.3 |           9.5 |
| skip-locked · PostgreSQL, synchronous_commit off |           12,806 |           44,217 |           1.1 |           6.0 |
| BullMQ · Redis, default                          |           35,773 |           30,461 |           1.3 |           8.2 |
| BullMQ · Redis, appendfsync always               |           13,941 |           10,836 |           2.1 |          75.9 |

- **Against Redis with its defaults**, running jobs costs the same and enqueueing them is
  about 7× slower. With those defaults Redis does not write each job to disk before
  answering, and PostgreSQL does.
- **When both write every job to disk first** (rows 1 and 4), skip-locked runs jobs about 3×
  faster and enqueues them about 2.5× slower. A worker records the jobs it finished and
  claims the next ones in one statement, so many jobs share one write to disk.
- **A job starts just as soon**: an idle worker has it about 1 ms after the call to
  `enqueue()`.
- **The cost of enqueueing is the commit.** Alone, each job is a transaction. Inside a
  transaction your app was already making, it is one more insert.

## Development

```sh
bun install
bun run db        # PostgreSQL 18 in Docker on 127.0.0.1:54329, removed when stopped
bun test          # about 25 seconds, the chaos test included
bun run mutate    # about 7 minutes: breaks the library on purpose, the tests must notice
bun run mutate lease   # only the mutations with "lease" in their name
bun check         # types
bun fmt           # format
docker stop skip-locked-pg
```

Tests read `DATABASE_URL` if you prefer another server. Each test creates and drops its own
schema.

## Roadmap

- **Next**: cron expressions and time zones for recurring jobs.
- **v1.0**: design notes, an example app.

## License

[MIT](LICENSE)
