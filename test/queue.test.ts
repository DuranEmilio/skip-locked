// One test per promise the README makes. They need a real PostgreSQL: `bun run db`.
import { SQL } from "bun";
import { afterAll, afterEach, expect, test } from "bun:test";
import { type Job, Queue, type WorkerOptions } from "../src/index.ts";

const url =
  process.env.DATABASE_URL ?? "postgres://postgres@127.0.0.1:54329/postgres";
const sql = new SQL(url, { max: 10 });

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function until<T>(what: string, check: () => T | Promise<T>, ms = 4000) {
  const deadline = Date.now() + ms;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(15);
  }
}

/** A promise and the function that resolves it, to hold a handler until the test says so. */
function gate() {
  let open!: () => void;
  const closed = new Promise<void>((resolve) => (open = resolve));
  return { closed, open };
}

// Every test gets a schema of its own, so they cannot see each other's jobs
let schemas = 0;
const cleanup: (() => Promise<unknown>)[] = [];

async function setup() {
  const schema = `test_${process.pid}_${++schemas}`;
  const queue = new Queue(sql, { schema });
  await queue.migrate();
  cleanup.push(() => sql.unsafe(`drop schema "${schema}" cascade`));
  const jobs = sql(`${schema}.jobs`);
  return {
    schema,
    queue,
    jobs,
    /** Another process's view of the same queue: its own definitions and connections. */
    another() {
      const pool = new SQL(url, { max: 4 });
      cleanup.push(() => pool.close());
      return new Queue(pool, { schema });
    },
    work(target: Queue = queue, options: WorkerOptions = {}) {
      const worker = target.work({
        pollInterval: 50,
        onError: () => {},
        ...options,
      });
      cleanup.unshift(() => worker.stop({ timeout: 0 })); // workers stop before anything is dropped
      return worker;
    },
    // A plain array: the client's result is an Array subclass, which toMatchObject() refuses
    rows: async () => [...(await sql`select * from ${jobs} order by id`)],
  };
}

afterEach(async () => {
  for (const undo of cleanup.splice(0)) await undo();
});
afterAll(() => sql.close());

test("runs a job with its payload and removes it", async () => {
  const { queue, work, rows } = await setup();
  const seen: unknown[] = [];
  const job = queue.define("echo", (payload) => void seen.push(payload));
  work();

  const payloads = [
    { to: "a@example.com", tags: ["x"] },
    "text",
    42,
    null,
    [1, 2],
  ];
  for (const payload of payloads) await job.enqueue(payload);

  await until("all jobs", () => seen.length === payloads.length);
  expect(seen).toEqual(expect.arrayContaining(payloads));
  await until("empty table", async () => (await rows()).length === 0);
});

test("a job enqueued in a transaction exists only if the transaction commits", async () => {
  const { queue, work, rows } = await setup();
  const seen: string[] = [];
  const job = queue.define<string>("tx", (payload) => void seen.push(payload));
  work();

  const rolledBack = sql.begin(async (tx) => {
    await job.enqueue("rolled back", { tx });
    throw new Error("the business logic failed");
  });
  await expect(rolledBack).rejects.toThrow("the business logic failed");
  await sleep(300);
  expect(seen).toEqual([]);
  expect(await rows()).toEqual([]);

  let seenBeforeCommit = -1;
  await sql.begin(async (tx) => {
    await job.enqueue("committed", { tx });
    await sleep(300);
    seenBeforeCommit = seen.length;
  });
  await until("the committed job", () => seen.length === 1);
  expect(seenBeforeCommit).toBe(0);
  expect(seen).toEqual(["committed"]);
});

test("several workers share the jobs and each job runs once", async () => {
  const { another, work, rows } = await setup();
  const total = 600;
  const runs = new Map<number, number>();
  const byWorker = [0, 0, 0];
  const queues = byWorker.map((_, worker) => {
    const queue = another();
    const job = queue.define<number>("count", async (n) => {
      runs.set(n, (runs.get(n) ?? 0) + 1);
      byWorker[worker]!++;
      await sleep(1);
    });
    return { queue, job };
  });
  for (const { queue } of queues) work(queue, { concurrency: 5 });

  const { job } = queues[0]!;
  await Promise.all(Array.from({ length: total }, (_, n) => job.enqueue(n)));

  await until(
    "every job",
    async () => runs.size === total && (await rows()).length === 0,
    20_000,
  );
  expect([...runs.values()].filter((count) => count !== 1)).toEqual([]);
  expect(byWorker.filter((count) => count > 0).length).toBeGreaterThan(1);
}, 30_000);

test("a failing job is retried after its backoff until it succeeds", async () => {
  const { queue, work, rows } = await setup();
  const attempts: number[] = [];
  const startedAt: number[] = [];
  const backedOff: number[] = [];
  const job = queue.define(
    "flaky",
    (_payload, { attempt }) => {
      attempts.push(attempt);
      startedAt.push(performance.now());
      if (attempt < 3) throw new Error(`attempt ${attempt} failed`);
    },
    { backoff: (attempt) => (backedOff.push(attempt), 250) },
  );
  work();
  await job.enqueue(null);

  await until("three attempts and an empty table", async () => {
    return attempts.length === 3 && (await rows()).length === 0;
  });
  expect(attempts).toEqual([1, 2, 3]);
  expect(backedOff).toEqual([1, 2]);
  expect(startedAt[1]! - startedAt[0]!).toBeGreaterThanOrEqual(240);
  expect(startedAt[2]! - startedAt[1]!).toBeGreaterThanOrEqual(240);
});

test("a job that keeps failing ends as failed, with its last error", async () => {
  const { queue, jobs, work, rows } = await setup();
  let calls = 0;
  const job = queue.define(
    "doomed",
    () => {
      throw new Error(`nope ${++calls}`);
    },
    { maxAttempts: 3, backoff: () => 10 },
  );
  const reported: [unknown, Job | undefined][] = [];
  work(queue, { onError: (error, failed) => reported.push([error, failed]) });
  await job.enqueue({ important: true });

  const [row] = await until("the failed state", async () => {
    const all = await rows();
    return all[0]?.state === "failed" ? all : undefined;
  });
  expect(row).toMatchObject({
    attempts: 3,
    locked_until: null,
    payload: { important: true },
  });
  expect(row.last_error).toContain("nope 3");
  expect(reported.map(([, failed]) => failed?.attempt)).toEqual([1, 2, 3]);

  await sleep(300);
  expect(calls).toBe(3); // a failed job is never picked up again

  // The README's way to retry failed jobs by hand: each one gets one more attempt
  await sql`update ${jobs} set state = 'pending', run_at = now() where state = 'failed'`;
  await until("the extra attempt to fail", async () => {
    const [retried] = await rows();
    return retried?.attempts === 4 && retried.state === "failed";
  });
  expect(calls).toBe(4);
});

test("a delayed job does not start before its time", async () => {
  const { queue, work } = await setup();
  let startedAt: Date | undefined;
  const job = queue.define("later", async () => {
    [{ now: startedAt }] = await sql`select now()`;
  });
  work();
  // The database clock decides, so the test reads the time from it too
  const [{ run_at }] =
    await sql`select now() + interval '500 milliseconds' as run_at`;
  await job.enqueue(null, { runAt: run_at });

  await sleep(250);
  expect(startedAt).toBeUndefined();
  await until("the delayed job", () => startedAt);
  expect(startedAt!.getTime()).toBeGreaterThanOrEqual(run_at.getTime());
});

test("jobs with a higher priority start first, and the oldest among equals", async () => {
  const { queue, work } = await setup();
  const order: string[] = [];
  const job = queue.define<string>("ranked", (label) => void order.push(label));
  const urgent = queue.define<string>(
    "urgent",
    (label) => void order.push(label),
    { priority: 9 },
  );
  await job.enqueue("normal 1");
  await job.enqueue("high 1", { priority: 5 });
  await job.enqueue("low", { priority: -1 });
  await urgent.enqueue("urgent by default");
  await job.enqueue("high 2", { priority: 5 });
  await job.enqueue("normal 2");

  work(queue, { concurrency: 1 });
  await until("every job", () => order.length === 6);
  expect(order).toEqual([
    "urgent by default",
    "high 1",
    "high 2",
    "normal 1",
    "normal 2",
    "low",
  ]);
});

test("a key holds at most one job of its kind, waiting or running", async () => {
  const { queue, another, work, rows } = await setup();
  const hold = gate();
  const runs: string[] = [];
  const sync = queue.define<string>("sync", async (payload) => {
    runs.push(payload);
    await hold.closed;
  });
  const other = queue.define("other", () => {});

  const first = await sync.enqueue("first", { key: "user-1" });
  expect(await sync.enqueue("again", { key: "user-1" })).toBe(first);
  expect(await sync.enqueue("someone else", { key: "user-2" })).not.toBe(first);
  expect(await other.enqueue(null, { key: "user-1" })).not.toBe(first); // keys belong to a kind
  expect(await rows()).toMatchObject([
    { name: "sync", key: "user-1", payload: "first" },
    { name: "sync", key: "user-2" },
    { name: "other", key: "user-1" },
  ]);

  // Many processes at the same moment: one of them adds the job and all get its id
  const processes = [another(), another(), another()].map((process) =>
    process.define("sync", () => {}),
  );
  const sameMoment = await Promise.all(
    Array.from({ length: 30 }, (_, n) =>
      processes[n % 3]!.enqueue("raced", { key: "user-3" }),
    ),
  );
  expect(new Set(sameMoment).size).toBe(1);
  expect((await rows()).filter((row) => row.key === "user-3")).toHaveLength(1);

  // The second of two transactions waits for the first to commit, and then finds its job
  let second: Promise<string> | undefined;
  const committed = await sql.begin(async (tx) => {
    const id = await sync.enqueue("in a transaction", { tx, key: "user-5" });
    second = processes[0]!.enqueue("meanwhile", { key: "user-5" });
    await sleep(200);
    return id;
  });
  expect(await second).toBe(committed);

  // A transaction that rolls back does not keep the key
  const rolledBack = sql.begin(async (tx) => {
    await sync.enqueue("rolled back", { tx, key: "user-4" });
    throw new Error("the business logic failed");
  });
  await expect(rolledBack).rejects.toThrow("the business logic failed");
  expect((await rows()).filter((row) => row.key === "user-4")).toEqual([]);

  work(queue, { concurrency: 1 });
  await until("the first job to start", () => runs.length === 1);
  expect(await sync.enqueue("while it runs", { key: "user-1" })).toBe(first);

  hold.open();
  await until("the kept jobs to finish", async () => {
    return (await rows()).length === 0;
  });
  expect(runs).toEqual(["first", "someone else", "raced", "in a transaction"]);
  // The job finished, so the key is free again
  expect(await sync.enqueue("later", { key: "user-1" })).not.toBe(first);
});

test("enqueueMany() adds a job per payload, in order, or none if its transaction rolls back", async () => {
  const { queue, work, rows } = await setup();
  const seen: unknown[] = [];
  const job = queue.define<unknown>(
    "bulk",
    (payload) => void seen.push(payload),
    { maxAttempts: 2 },
  );
  expect(await job.enqueueMany([])).toEqual([]);

  const payloads = [...Array.from({ length: 500 }, (_, n) => n), null, "text"];
  const ids = await job.enqueueMany(payloads, { priority: 3 });
  const saved = await rows();
  expect(saved.map((row) => String(row.id))).toEqual(ids);
  expect(saved.map((row) => row.payload)).toEqual(payloads);
  expect(
    saved.filter((row) => row.priority !== 3 || row.max_attempts !== 2),
  ).toEqual([]);

  const rolledBack = sql.begin(async (tx) => {
    await job.enqueueMany([1, 2, 3], { tx });
    throw new Error("the business logic failed");
  });
  await expect(rolledBack).rejects.toThrow("the business logic failed");
  expect(await rows()).toHaveLength(payloads.length);

  work();
  await until("every job", async () => {
    return seen.length === payloads.length && (await rows()).length === 0;
  });
});

test("finished and failed jobs stay for as long as the worker keeps them", async () => {
  const { queue, work, rows } = await setup();
  const fine = queue.define("fine", () => {});
  const doomed = queue.define(
    "doomed",
    () => {
      throw new Error("nope");
    },
    { maxAttempts: 1 },
  );
  work(queue, { lease: 150, keepCompleted: 700, keepFailed: 1500 });
  await fine.enqueue({ n: 1 });
  await doomed.enqueue(null);

  const kept = await until("both jobs to end", async () => {
    const all = await rows();
    return all.every((row) => row.finished_at) ? all : undefined;
  });
  expect(kept).toMatchObject([
    {
      name: "fine",
      state: "completed",
      attempts: 1,
      locked_until: null,
      payload: { n: 1 },
    },
    { name: "doomed", state: "failed", attempts: 1 },
  ]);
  await sleep(350);
  expect(await rows()).toHaveLength(2);

  await until("the completed job to be deleted", async () => {
    return (await rows()).length === 1;
  });
  expect(await rows()).toMatchObject([{ name: "doomed" }]);
  await until("the failed job to be deleted", async () => {
    return (await rows()).length === 0;
  });
});

test("stats() counts the jobs of each kind by state", async () => {
  const { queue, work } = await setup();
  const hold = gate();
  const fast = queue.define("fast", () => {});
  const slow = queue.define("slow", () => hold.closed);
  const doomed = queue.define(
    "doomed",
    () => {
      throw new Error("nope");
    },
    { maxAttempts: 1 },
  );
  expect(await queue.stats()).toEqual([]);

  await fast.enqueueMany([null, null]);
  await fast.enqueue(null, { runAt: new Date(Date.now() + 60_000) });
  await sleep(50);
  const [waiting] = await queue.stats();
  expect(waiting).toEqual({
    name: "fast",
    pending: 2,
    scheduled: 1,
    running: 0,
    completed: 0,
    failed: 0,
    wait: expect.any(Number),
  });
  expect(waiting!.wait).toBeGreaterThanOrEqual(50);
  expect(waiting!.wait).toBeLessThan(5000);

  // Kept forever. The lease is short so that the worker's housekeeping runs during the test
  const errors: unknown[] = [];
  work(queue, {
    keepCompleted: Infinity,
    lease: 150,
    onError: (error, job) => job || errors.push(error),
  });
  await slow.enqueue(null);
  await doomed.enqueue(null);
  const none = {
    pending: 0,
    scheduled: 0,
    running: 0,
    completed: 0,
    failed: 0,
  };
  const after = [
    { ...none, name: "doomed", failed: 1, wait: null },
    { ...none, name: "fast", scheduled: 1, completed: 2, wait: null },
    { ...none, name: "slow", running: 1, wait: null },
  ];
  await until("the counts after the jobs ran", async () => {
    return Bun.deepEquals(await queue.stats(), after);
  }).catch(() => {});
  expect(await queue.stats()).toEqual(after);
  await sleep(200);
  expect(await queue.stats()).toEqual(after);
  expect(errors).toEqual([]);
  hold.open();
});

test("a recurring job is enqueued once per interval, however many workers there are", async () => {
  const { queue, jobs, another, work } = await setup();
  expect(() => queue.define("too often", () => {}, { every: 10 })).toThrow(
    '"every" must be 1000 ms or more',
  );

  let runs = 0;
  for (const process of [another(), another(), another()]) {
    process.define("report", () => void runs++, { every: 1000, priority: 2 });
    work(process, { keepCompleted: 60_000 });
  }
  await until("three runs", () => runs >= 3, 6000);

  const enqueued =
    await sql`select * from ${jobs} where name = 'report' order by run_at`;
  const slots = enqueued.map((row: { run_at: Date }) => row.run_at.getTime());
  expect(slots.length).toBeGreaterThanOrEqual(3);
  // Each job is on a second of its own: no worker enqueued a run another had enqueued
  expect(slots.filter((slot: number) => slot % 1000 !== 0)).toEqual([]);
  expect(new Set(slots).size).toBe(slots.length);
  expect(enqueued[0]).toMatchObject({ payload: null, priority: 2 });
}, 10_000);

test("a claim reads a few jobs from the index, not every job that is due", async () => {
  const { schema, work } = await setup();
  // Connections of its own: PostgreSQL publishes what they read when they close
  const pool = new SQL(url, { max: 4 });
  cleanup.push(() => pool.close());
  const queue = new Queue(pool, { schema });
  let runs = 0;
  const job = queue.define("many", () => void runs++);
  // A new table has no statistics, which is when the planner would rather sort all of it
  const total = 20_000;
  await job.enqueueMany(Array.from({ length: total }, () => null));

  const worker = work(queue, { concurrency: 10 });
  await until("the first 2000 jobs", () => runs >= 2000, 20_000);
  await worker.stop();
  await pool.close();

  const [index] = await until(
    "the counters of the closed connections",
    async () => {
      const counters = await sql`
      select idx_scan::int as scans, idx_tup_read::float8 as read from pg_stat_user_indexes
      where schemaname = ${schema} and indexrelname = 'jobs_pending'`;
      return counters[0]?.scans >= 200 ? counters : undefined;
    },
  );
  expect(index.read / index.scans).toBeLessThan(200);
  // Nor does joining the claimed jobs back to the table read all of it
  const [table] = await sql`
    select seq_tup_read::float8 as read from pg_stat_user_tables
    where schemaname = ${schema} and relname = 'jobs'`;
  expect(table.read).toBeLessThan(total);
}, 30_000);

test("a job longer than the lease runs once, because its worker keeps renewing it", async () => {
  const { another, work, rows } = await setup();
  let runs = 0;
  const [first, second] = [another(), another()].map((queue) => ({
    queue,
    job: queue.define("slow", async () => {
      runs++;
      await sleep(1200);
    }),
  }));
  work(first!.queue, { lease: 300 });
  work(second!.queue, { lease: 300 });
  await first!.job.enqueue(null);

  await until(
    "the slow job",
    async () => runs > 0 && (await rows()).length === 0,
    6000,
  );
  expect(runs).toBe(1);
}, 10_000);

/** Starts a worker in another process and kills it once it has started the job. */
async function crashMidJob(schema: string) {
  const worker = Bun.spawn(["bun", `${import.meta.dir}/crashing-worker.ts`], {
    env: { ...process.env, DATABASE_URL: url, SCHEMA: schema },
    stdout: "pipe",
    stderr: "inherit",
  });
  let output = "";
  for await (const chunk of worker.stdout) {
    output += new TextDecoder().decode(chunk);
    if (output.includes("started")) break;
  }
  expect(output).toContain("started");
  worker.kill("SIGKILL");
  await worker.exited;
}

test("a job whose worker is killed runs again on another worker", async () => {
  const { schema, queue, work, rows } = await setup();
  const attempts: number[] = [];
  const job = queue.define(
    "crash",
    (_payload, { attempt }) => void attempts.push(attempt),
  );
  await job.enqueue(null);
  await crashMidJob(schema);
  expect(await rows()).toMatchObject([{ state: "running", attempts: 1 }]);

  work(queue, { lease: 400 });
  await until(
    "the second attempt",
    async () => attempts.length > 0 && (await rows()).length === 0,
  );
  expect(attempts).toEqual([2]);
}, 15_000);

test("a job that kills its worker on its last attempt ends as failed", async () => {
  const { schema, queue, work, rows } = await setup();
  let calls = 0;
  const job = queue.define("crash", () => void calls++, { maxAttempts: 1 });
  await job.enqueue(null);
  await crashMidJob(schema);

  work(queue, { lease: 400 });
  const [row] = await until("the failed state", async () => {
    const all = await rows();
    return all[0]?.state === "failed" ? all : undefined;
  });
  expect(row).toMatchObject({ attempts: 1, locked_until: null });
  expect(row.last_error).toContain("lease expired");
  expect(calls).toBe(0);
}, 15_000);

test("a worker that lost its lease is told so and cannot overwrite the job", async () => {
  const { another, jobs, work, rows } = await setup();
  const stale = {
    queue: another(),
    hold: gate(),
    signal: undefined as AbortSignal | undefined,
  };
  const fresh = { queue: another(), hold: gate(), started: false };
  const staleJob = stale.queue.define(
    "contested",
    async (_payload, { signal }) => {
      stale.signal = signal;
      await stale.hold.closed;
    },
  );
  fresh.queue.define("contested", async () => {
    fresh.started = true;
    await fresh.hold.closed;
  });

  work(stale.queue, { lease: 300, concurrency: 1 });
  await staleJob.enqueue(null);
  await until("the first attempt", () => stale.signal);

  // What a rescue does when a worker stops renewing: the job goes back to the queue
  await sql`update ${jobs} set state = 'pending', locked_until = null`;
  work(fresh.queue, { lease: 300 });
  await until("the second attempt", () => fresh.started);
  await until("the abort signal", () => stale.signal!.aborted);

  // The first worker finishes late. Its "done" must not remove the job the second one holds
  stale.hold.open();
  await sleep(300);
  expect(await rows()).toMatchObject([{ state: "running", attempts: 2 }]);

  fresh.hold.open();
  await until("the job to be removed", async () => (await rows()).length === 0);
});

test("stop() waits for the running job and leaves the rest pending", async () => {
  const { queue, work, rows } = await setup();
  const hold = gate();
  const started: number[] = [];
  const job = queue.define<number>("slow", async (n) => {
    started.push(n);
    await hold.closed;
  });
  const worker = work(queue, { concurrency: 1 });
  await job.enqueue(1);
  await job.enqueue(2);
  await until("the first job", () => started.length === 1);

  let stopped = false;
  const stopping = worker.stop().then(() => (stopped = true));
  await sleep(200);
  expect(stopped).toBe(false);

  hold.open();
  await stopping;
  expect(started).toEqual([1]);
  expect(await rows()).toMatchObject([
    { payload: 2, state: "pending", attempts: 0 },
  ]);
});

test("stop() past its timeout aborts the job and hands it back", async () => {
  const { queue, work, rows } = await setup();
  let signal: AbortSignal | undefined;
  const job = queue.define("stuck", (_payload, context) => {
    signal = context.signal;
    return new Promise(() => {});
  });
  const worker = work();
  await job.enqueue(null);
  await until("the job to start", () => signal);

  await worker.stop({ timeout: 100 });
  expect(signal!.aborted).toBe(true);
  expect(await rows()).toMatchObject([
    { state: "pending", attempts: 1, locked_until: null },
  ]);
});

test("a notification wakes the worker without waiting for the poll", async () => {
  const { schema, queue, work } = await setup();
  let ran = 0;
  const job = queue.define("urgent", () => void ran++);
  work(queue, { pollInterval: 60_000 });
  await until("the worker to listen", async () => {
    const listening =
      await sql`select 1 from pg_stat_activity where query ilike ${`listen%${schema}%`}`;
    return listening.length > 0;
  });
  await sleep(100); // lets the worker's first claim, which finds nothing, finish

  await job.enqueue(null);
  await until("the job", () => ran === 1, 1500);
  await job.enqueueMany([null, null]);
  await until("the jobs enqueued together", () => ran === 3, 1500);
});

test("polling finds a job that no notification announced", async () => {
  const { queue, jobs, work } = await setup();
  let ran = false;
  queue.define("quiet", () => void (ran = true));
  work(queue, { pollInterval: 50 });
  await sleep(200);

  await sql`insert into ${jobs} (name, payload, max_attempts) values ('quiet', 'null', 1)`;
  await until("the job", () => ran);
});

test("a worker keeps going after the database drops all its connections", async () => {
  const { schema, work } = await setup();
  const pool = new SQL(url, {
    max: 4,
    connection: { application_name: schema },
  });
  cleanup.push(() => pool.close());
  const queue = new Queue(pool, { schema });
  const seen: number[] = [];
  const job = queue.define<number>("resilient", (n) => void seen.push(n));
  work(queue, { pollInterval: 60_000 }); // so only a notification can deliver the second job
  await job.enqueue(1);
  await until("the first job", () => seen.includes(1));

  const dropped = await sql`
    select pg_terminate_backend(pid) from pg_stat_activity where application_name = ${schema}`;
  expect(dropped.length).toBeGreaterThan(1); // the pool's connections and the one that listens

  // The same pool enqueues, so the first tries may land on a dead connection
  await until("an enqueue to go through", () =>
    job.enqueue(2).then(
      () => true,
      () => false,
    ),
  );
  await until("the second job", () => seen.includes(2), 10_000);
}, 15_000);

test("migrate() can run from many instances at once, and again later", async () => {
  const { schema, another } = await setup();
  await Promise.all(Array.from({ length: 5 }, () => another().migrate()));
  await another().migrate();
  const versions = await sql.unsafe(
    `select version from "${schema}".migrations`,
  );
  expect(versions.map((row: { version: number }) => row.version)).toEqual([
    1, 2, 3, 4, 5, 6,
  ]);
});

// The tables as the first release created them, with the jobs an upgrade finds there
const RELEASED_0_1 = `
  create table $schema.migrations (
    version int primary key,
    applied_at timestamptz not null default now()
  );
  insert into $schema.migrations (version) values (1);
  create table $schema.jobs (
    id bigint generated always as identity primary key,
    name text not null,
    payload jsonb not null,
    state text not null default 'pending' check (state in ('pending', 'running', 'failed')),
    run_at timestamptz not null default now(),
    attempts int not null default 0,
    max_attempts int not null,
    locked_until timestamptz,
    last_error text,
    created_at timestamptz not null default now()
  );
  create index jobs_pending on $schema.jobs (run_at, id) where state = 'pending';
  create index jobs_running on $schema.jobs (locked_until) where state = 'running';
  insert into $schema.jobs (name, payload, max_attempts) values ('old', '"waiting"', 5);
  insert into $schema.jobs (name, payload, max_attempts, state, attempts, last_error)
  values ('old', '"failed"', 5, 'failed', 5, 'it broke');`;

test("migrate() upgrades the tables of the first release and keeps their jobs", async () => {
  const schema = `test_${process.pid}_${++schemas}`;
  await sql.unsafe(`create schema "${schema}"`);
  cleanup.push(() => sql.unsafe(`drop schema "${schema}" cascade`));
  await sql.unsafe(RELEASED_0_1.replaceAll("$schema", `"${schema}"`));

  const queue = new Queue(sql, { schema });
  await queue.migrate();
  const seen: string[] = [];
  queue.define<string>("old", (payload) => void seen.push(payload));
  const worker = queue.work({ pollInterval: 50, onError: () => {} });
  cleanup.unshift(() => worker.stop({ timeout: 0 }));

  await until("the job enqueued before the upgrade", () => seen.length === 1);
  expect(seen).toEqual(["waiting"]);
  const rows = await until("the finished job to be removed", async () => {
    const all = [...(await sql.unsafe(`select * from "${schema}".jobs`))];
    return all.length === 1 ? all : undefined;
  });
  expect(rows).toMatchObject([
    { payload: "failed", state: "failed", attempts: 5, last_error: "it broke" },
  ]);
  expect(rows[0].finished_at).toBeInstanceOf(Date); // so that keepFailed applies to it too
});

test("rejects a schema name that is not a plain identifier", () => {
  expect(
    () => new Queue(sql, { schema: 'x"; drop schema public cascade; --' }),
  ).toThrow("invalid schema name");
  expect(() => new Queue(sql, { schema: "Jobs" })).toThrow(
    "invalid schema name",
  );
});
