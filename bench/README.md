# Benchmark

skip-locked against [BullMQ](https://bullmq.io) on the same machine. The goal is to know the
order of magnitude and where the time goes, not to pick a winner: the two store jobs in
different kinds of database.

## Results

7 December 2026, version 0.2. Median of 3 rounds.

|                                                  | Enqueue (jobs/s) | Process (jobs/s) | Wait p50 (ms) | Wait p99 (ms) |
| ------------------------------------------------ | ---------------: | ---------------: | ------------: | ------------: |
| skip-locked · PostgreSQL, default                |            5,411 |           31,621 |           1.3 |           9.5 |
| skip-locked · PostgreSQL, synchronous_commit off |           12,806 |           44,217 |           1.1 |           6.0 |
| BullMQ · Redis, default                          |           35,773 |           30,461 |           1.3 |           8.2 |
| BullMQ · Redis, appendfsync always               |           13,941 |           10,836 |           2.1 |          75.9 |

Every round:

| Round | Configuration                       | Enqueue | Process | p50 |   p99 |
| ----: | ----------------------------------- | ------: | ------: | --: | ----: |
|     1 | skip-locked, default                |   4,606 |  31,621 | 1.4 |  22.2 |
|     1 | skip-locked, synchronous_commit off |  12,806 |  30,212 | 1.1 |  13.3 |
|     1 | BullMQ, default                     |  35,773 |  23,608 | 1.3 |   8.2 |
|     1 | BullMQ, appendfsync always          |  13,941 |   9,180 | 1.9 |  23.7 |
|     2 | skip-locked, default                |   5,411 |  28,643 | 1.3 |   8.6 |
|     2 | skip-locked, synchronous_commit off |  15,435 |  48,983 | 1.1 |   6.0 |
|     2 | BullMQ, default                     |  29,274 |  32,135 | 1.3 |   7.4 |
|     2 | BullMQ, appendfsync always          |  15,136 |  11,412 | 2.1 |  75.9 |
|     3 | skip-locked, default                |   5,502 |  32,965 | 1.3 |   9.5 |
|     3 | skip-locked, synchronous_commit off |  11,333 |  44,217 | 1.1 |   5.7 |
|     3 | BullMQ, default                     |  44,259 |  30,461 | 1.2 |  10.0 |
|     3 | BullMQ, appendfsync always          |  11,474 |  10,836 | 3.0 | 121.9 |

Rounds differ. BullMQ with its defaults enqueued between 29,274 and 44,259 jobs/s,
skip-locked without `synchronous_commit` processed between 30,212 and 48,983, and the p99 of
BullMQ with `appendfsync always` went from 24 ms to 122 ms. Read the table as "about
30,000", not "31,621".

## What is measured

One Bun process is both the producer and the worker. Each round starts from an empty queue
and has three phases:

1. **Enqueue.** 20,000 jobs, 50 calls in flight at a time, no worker running. One job per
   call: `enqueue(n)` and `queue.add("bench", n)`.
2. **Process.** One worker with concurrency 50 runs the 20,000 jobs. The handler does
   nothing, so this is the cost of the queue itself: claiming a job and recording that it
   finished.
3. **Wait.** With the worker idle, 1,000 jobs are enqueued one every 5 ms. The wait is the
   time from the call to `enqueue()` or `add()` until the handler starts.

The four configurations run one after another inside each round, so a slow moment of the
machine does not fall on only one of them. Finished jobs are removed in both libraries
(`removeOnComplete` in BullMQ; the default in skip-locked).

## The two pairs to compare

How much a queue can lose in a crash changes how fast it can be, so the configurations come
in pairs:

- **Every job on disk before the call returns**: PostgreSQL with its defaults, and Redis with
  `appendonly yes` and `appendfsync always`.
- **The last moments can be lost in a crash**: PostgreSQL with `synchronous_commit = off`
  (it can lose the commits of about the last 0.6 seconds), and Redis with its defaults (it can
  lose everything since the last snapshot: up to a minute under heavy writes, more when it
  is quiet).

Comparing PostgreSQL's defaults with Redis's defaults compares two different promises.

## What the numbers say

- With Redis's defaults BullMQ enqueues about 7× faster than skip-locked on PostgreSQL's
  defaults, and both run jobs at the same rate.
- With every job on disk first, skip-locked runs jobs about 3× faster and BullMQ enqueues
  about 2.5× faster. A skip-locked worker records the jobs it finished and claims the next
  ones in one statement, so many jobs share one write to disk.
- The wait is the same: about 1 ms. `LISTEN`/`NOTIFY` wakes a worker as fast as Redis does.
- Enqueueing in skip-locked costs a commit per job: turning off `synchronous_commit` more
  than doubles it. An app that enqueues inside a transaction it was already making adds an
  insert to that transaction, not a commit.

## What the benchmark changed

The first run measured 5,810 jobs/s in the process phase. The worker deleted each finished job
with a statement of its own, and claimed new ones with another. The loop now sends one
statement that deletes what finished and claims the next jobs, and the same phase measured
14,496 jobs/s on the same machine on the same day. That is the figure of version 0.1.

One of the three rounds of that run measured 24,774. Looking for the reason led to the query
plan. Each round starts with a new table, and a new table has no statistics. Without them
PostgreSQL planned every claim as "read all the jobs that are due, sort them, keep the first
50": 20,000 index entries read to claim 50 jobs. A table that fills and empties has poor
statistics often, so this was not only a problem of the benchmark.

The claim now runs in a function that forbids sorting. PostgreSQL has to walk the index in
order whatever its statistics say, and it reads about 100 entries per claim. The phase
measures 31,621 jobs/s. BullMQ, whose code did not change, measured 31,848 then and 30,461
now.

## Limits

- **One laptop.** Apple M2, 8 cores, macOS 26.5. PostgreSQL 18.7 and Redis 8.12 run in Docker
  Desktop, in a virtual machine with 8 CPUs and 3.8 GiB of memory, with the settings of the
  official images. Bun 1.4.4, BullMQ 6.7.12 with ioredis 5.11.1.
- **A virtual disk.** Docker Desktop's disk does not flush like a server's, so the figures of
  the configurations that write every job to disk will not hold elsewhere.
- **No network.** Client and databases share a machine. With a network between them every
  round trip costs more.
- **One worker process, one kind of job.** The payload is a number and the handler is empty.
  Nothing here says how either library scales across processes or behaves with large
  payloads, failures or delayed jobs.
- **Not alone.** An idle SQL Server container was running in the same virtual machine.

## Running it

```sh
bun run db                  # in the project root: PostgreSQL on 127.0.0.1:54329
cd bench
bun install
bun run redis               # two Redis containers on 127.0.0.1:63790 and :63791
bun run bench               # about 3 minutes
docker stop skip-locked-redis skip-locked-redis-aof
```

`JOBS`, `PACED` and `ROUNDS` change the sizes, for example `JOBS=2000 ROUNDS=1 bun run bench`.
