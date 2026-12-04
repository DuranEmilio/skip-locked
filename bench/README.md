# Benchmark

skip-locked against [BullMQ](https://bullmq.io) on the same machine. The goal is to know the
order of magnitude and where the time goes, not to pick a winner: the two store jobs in
different kinds of database.

## Results

3 December 2026. Median of 3 rounds.

|                                                  | Enqueue (jobs/s) | Process (jobs/s) | Wait p50 (ms) | Wait p99 (ms) |
| ------------------------------------------------ | ---------------: | ---------------: | ------------: | ------------: |
| skip-locked · PostgreSQL, default                |            5,730 |           14,496 |           1.4 |           7.2 |
| skip-locked · PostgreSQL, synchronous_commit off |           17,547 |           14,688 |           1.4 |           4.6 |
| BullMQ · Redis, default                          |           44,327 |           31,848 |           1.1 |           4.4 |
| BullMQ · Redis, appendfsync always               |           20,674 |           14,185 |           1.6 |           9.5 |

Every round:

| Round | Configuration                       | Enqueue | Process | p50 |   p99 |
| ----: | ----------------------------------- | ------: | ------: | --: | ----: |
|     1 | skip-locked, default                |   5,520 |  14,283 | 1.4 |   7.3 |
|     1 | skip-locked, synchronous_commit off |  17,015 |  14,688 | 1.4 |   4.7 |
|     1 | BullMQ, default                     |  43,267 |  30,324 | 1.1 |   4.4 |
|     1 | BullMQ, appendfsync always          |  20,158 |  14,625 | 1.5 |   6.0 |
|     2 | skip-locked, default                |   5,730 |  14,496 | 1.4 |   7.2 |
|     2 | skip-locked, synchronous_commit off |  17,547 |  13,812 | 1.4 |   4.6 |
|     2 | BullMQ, default                     |  48,754 |  33,320 | 1.1 |   6.1 |
|     2 | BullMQ, appendfsync always          |  20,674 |  14,185 | 1.6 | 223.1 |
|     3 | skip-locked, default                |   6,457 |  15,151 | 1.4 |   4.6 |
|     3 | skip-locked, synchronous_commit off |  18,450 |  24,774 | 1.1 |   3.2 |
|     3 | BullMQ, default                     |  44,327 |  31,848 | 1.1 |   3.2 |
|     3 | BullMQ, appendfsync always          |  23,137 |  13,866 | 1.6 |   9.5 |

Rounds differ. One skip-locked round processed 24,774 jobs/s where the other two did about
14,000, and one BullMQ round had a p99 of 223 ms where the others had under 10. Read the
table as "about 14,000", not "14,496".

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
(`removeOnComplete` in BullMQ; skip-locked always does).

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

- With Redis's defaults BullMQ runs jobs about 2× faster and enqueues them about 8× faster
  than skip-locked on PostgreSQL's defaults.
- With every job on disk first, both run jobs at the same rate, and BullMQ enqueues about
  3.5× faster.
- The wait is the same: about 1 ms. `LISTEN`/`NOTIFY` wakes a worker as fast as Redis does.
- Enqueueing in skip-locked costs a commit per job: turning off `synchronous_commit`
  triples it and does not change the processing rate. An app that enqueues inside a
  transaction it was already making adds an insert to that transaction, not a commit.

## What the benchmark changed

The first run measured 5,810 jobs/s in the process phase. The worker deleted each finished job
with a statement of its own, and claimed new ones with another. The loop now sends one
statement that deletes what finished and claims the next jobs, and the same phase measures
14,496 jobs/s on the same machine on the same day.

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
