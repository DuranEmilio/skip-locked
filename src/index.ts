import type { SQL } from "bun";

export type JobOptions = {
  /** How many times a job may start before it is marked `failed`. Default 5. */
  maxAttempts?: number;
  /**
   * Milliseconds to wait before the next attempt, given the attempt that just failed (1 for
   * the first). Default: 15 s, 1 min, 4 min, 16 min… capped at 1 h, with ±25% jitter.
   */
  backoff?: (attempt: number) => number;
  /** The priority of jobs enqueued without one. Default 0. */
  priority?: number;
  /**
   * Makes the job recurring: the workers enqueue it themselves, with a `null` payload, once
   * every this many milliseconds (1000 or more). Runs follow the clock, not the moment the
   * worker started: every hour means at :00, every 24 hours means at 00:00 UTC.
   */
  every?: number;
};

export type EnqueueOptions = {
  /** A transaction from `sql.begin()`. The job exists only if that transaction commits. */
  tx?: SQL;
  /** Don't start before this moment. Default: as soon as a worker is free. */
  runAt?: Date;
  /** An integer. Among the jobs that are due, the highest starts first; ties go to the oldest. */
  priority?: number;
  /**
   * At most one job of this kind with this key is waiting or running. While there is one,
   * enqueueing again adds nothing and resolves with the id of that job, which is not changed.
   */
  key?: string;
};

/** What a handler knows about the run it is part of. */
export type Job = {
  id: string;
  name: string;
  /** 1 on the first run. */
  attempt: number;
  maxAttempts: number;
  /** Aborted when this worker no longer owns the job: it lost the lease, or `stop()` timed out. */
  signal: AbortSignal;
};

export type WorkerOptions = {
  /** Jobs this worker runs at the same time. Default 10. */
  concurrency?: number;
  /**
   * Milliseconds a job stays reserved without being renewed. The worker renews every third
   * of it, so this is how long a job waits after its worker dies. Default 30 000.
   */
  lease?: number;
  /** Milliseconds between checks for jobs no notification announced. Default 1000. */
  pollInterval?: number;
  /**
   * Milliseconds a finished job stays in the table, as `completed`. Default 0: it is deleted
   * the moment it finishes. `Infinity` keeps it forever.
   */
  keepCompleted?: number;
  /** Milliseconds a `failed` job stays in the table. Default `Infinity`: forever. */
  keepFailed?: number;
  /** Called with every handler failure (with its job) and every internal error. Default `console.error`. */
  onError?: (error: unknown, job?: Job) => void;
};

export type Worker = {
  /**
   * Stops taking jobs and waits for the running ones. After `timeout` ms (default 30 000)
   * it aborts their signals and hands them back to the queue.
   */
  stop(options?: { timeout?: number }): Promise<void>;
};

/** The jobs of one kind, counted by state. */
export type Stats = {
  name: string;
  /** Due, and waiting for a worker to be free. */
  pending: number;
  /** Not due yet: delayed, or waiting for the next attempt. */
  scheduled: number;
  running: number;
  /** Finished, and kept because of `keepCompleted`. */
  completed: number;
  failed: number;
  /** Milliseconds the longest-waiting pending job has been due. `null` when none is pending. */
  wait: number | null;
};

type Definition = {
  handler: (payload: any, job: Job) => unknown;
  maxAttempts: number;
  backoff: (attempt: number) => number;
  priority: number;
  every?: number;
};

// Applied in order by migrate(), each one once. A released migration is never edited:
// changes go in a new one.
const MIGRATIONS = [
  `create table $schema.jobs (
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
   create index jobs_running on $schema.jobs (locked_until) where state = 'running';`,
  // ponytail: a claim walks this index in order and steps over the jobs that are not due
  // yet, so an idle worker's poll costs more the more jobs are scheduled: about 3 ms with
  // 60,000 of them. If that ever matters, claim one priority at a time.
  `alter table $schema.jobs add column priority int not null default 0;
   drop index $schema.jobs_pending;
   create index jobs_pending on $schema.jobs (priority desc, run_at, id) where state = 'pending';`,
  `alter table $schema.jobs add column key text;
   create unique index jobs_key on $schema.jobs (name, key)
   where key is not null and state in ('pending', 'running');`,
  `alter table $schema.jobs add column finished_at timestamptz;
   update $schema.jobs set finished_at = now() where state = 'failed';
   alter table $schema.jobs drop constraint jobs_state_check;
   alter table $schema.jobs add constraint jobs_state_check
     check (state in ('pending', 'running', 'failed', 'completed'));
   create index jobs_finished on $schema.jobs (state, finished_at)
   where state in ('completed', 'failed');`,
  // The latest run of each recurring job that has been enqueued
  `create table $schema.schedules (
     name text primary key,
     slot timestamptz not null
   );`,
  // The jobs a worker may claim, locked. SKIP LOCKED: workers claiming at the same moment
  // take different rows instead of waiting for each other.
  // It is a function so that it can forbid sorting. The planner then has to walk
  // jobs_pending in order and stop at the limit. Left to choose, it reads and sorts every
  // due job whenever the table's statistics are missing or out of date, and a table that
  // fills and empties has such statistics often.
  // `rows 10` because the planner otherwise assumes that a function returns 1000 rows,
  // and joins them to the table by reading all of it.
  `create function $schema.due(names text[], slots int) returns setof bigint
   language sql rows 10 set enable_sort = off as $$
     select id from $schema.jobs
     where state = 'pending' and run_at <= now() and name = any(names)
     order by priority desc, run_at, id
     limit slots
     for update skip locked
   $$;`,
];

const defaultBackoff = (attempt: number) =>
  Math.min(3_600_000, 15_000 * 4 ** (attempt - 1)) * (0.75 + Math.random() / 2);

const sleep = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));

/**
 * A job queue stored in PostgreSQL. Every comparison of time uses the database clock, so
 * workers on machines with different clocks agree on when a job is due and when a lease
 * has expired.
 */
export class Queue {
  readonly #sql: SQL;
  readonly #schema: string;
  readonly #jobs: SQL.Query<unknown>; // the quoted name of the jobs table, to put in queries
  readonly #schedules: SQL.Query<unknown>;
  readonly #due: SQL.Query<unknown>; // the function that picks the jobs to claim
  readonly #definitions = new Map<string, Definition>();

  /** `schema` holds the queue's tables and names its notification channel. */
  constructor(sql: SQL, { schema = "skip_locked" }: { schema?: string } = {}) {
    // The name goes into DDL as text, so only a plain identifier is accepted
    if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) {
      throw new Error(
        `skip-locked: invalid schema name ${JSON.stringify(schema)}`,
      );
    }
    this.#sql = sql;
    this.#schema = schema;
    this.#jobs = sql(`${schema}.jobs`);
    this.#schedules = sql(`${schema}.schedules`);
    this.#due = sql(`${schema}.due`);
  }

  /** Creates or updates the queue's tables. Safe to call on every start, from every instance at once. */
  async migrate(): Promise<void> {
    const schema = `"${this.#schema}"`;
    await this.#sql.begin(async (tx) => {
      // One instance migrates at a time; the others wait here and then find nothing to do
      await tx`select pg_advisory_xact_lock(hashtext(${`skip-locked:${this.#schema}`}))`;
      await tx.unsafe(`create schema if not exists ${schema}`);
      await tx.unsafe(
        `create table if not exists ${schema}.migrations (
           version int primary key,
           applied_at timestamptz not null default now()
         )`,
      );
      const [row] = await tx.unsafe(
        `select coalesce(max(version), 0) as version from ${schema}.migrations`,
      );
      for (
        let version: number = row.version;
        version < MIGRATIONS.length;
        version++
      ) {
        await tx.unsafe(MIGRATIONS[version]!.replaceAll("$schema", schema));
        await tx.unsafe(
          `insert into ${schema}.migrations (version) values (${version + 1})`,
        );
      }
    });
  }

  /**
   * Registers a kind of job. A process that only enqueues defines it too, and never calls
   * `work()`. Jobs whose name no running worker has defined stay pending.
   */
  define<T = unknown>(
    name: string,
    handler: (payload: T, job: Job) => unknown,
    options: JobOptions = {},
  ) {
    if (this.#definitions.has(name)) {
      throw new Error(`skip-locked: job "${name}" is already defined`);
    }
    const { every } = options;
    if (every !== undefined && !(every >= 1000 && every < Infinity)) {
      throw new Error(
        `skip-locked: "every" must be 1000 ms or more, got ${every}`,
      );
    }
    const maxAttempts = options.maxAttempts ?? 5;
    const usual = options.priority ?? 0;
    this.#definitions.set(name, {
      handler,
      maxAttempts,
      backoff: options.backoff ?? defaultBackoff,
      priority: usual,
      every,
    });

    return {
      name,
      /** Adds a job and resolves with its id. */
      enqueue: async (
        payload: T,
        { tx = this.#sql, runAt, priority = usual, key }: EnqueueOptions = {},
      ) => {
        // The notification is part of the same statement, so PostgreSQL delivers it when
        // the job becomes visible: at commit, and never after a rollback.
        const insert = () => tx`
          insert into ${this.#jobs} (name, payload, max_attempts, run_at, priority, key)
          values (${name}, ${tx.json(payload ?? null)}, ${maxAttempts}, coalesce(${runAt ?? null}, now()), ${priority}, ${key ?? null})`;
        const notify = () =>
          tx`case when run_at <= now() then pg_notify(${this.#schema}, ${name}) end`;

        if (key === undefined) {
          const [row] = await tx`
            with job as (${insert()} returning id, run_at)
            select id, ${notify()} from job`;
          return String(row.id);
        }
        for (;;) {
          // The unique index on (name, key) decides whether the job is new. When it is
          // not, the second select returns the job that holds the key.
          const [row] = await tx`
            with job as (
              ${insert()}
              on conflict (name, key) where key is not null and state in ('pending', 'running') do nothing
              returning id, run_at
            )
            select id, ${notify()} from job
            union all
            select id, null from ${this.#jobs}
            where name = ${name} and key = ${key} and state in ('pending', 'running')
              and not exists (select from job)`;
          if (row) return String(row.id);
          // No row: another transaction committed this key after this statement began, so
          // the insert met its job and the select, which reads older data, did not. The
          // next try sees it.
        }
      },
      /** Adds one job per payload in a single statement. Resolves with their ids, in the same order. */
      enqueueMany: async (
        payloads: T[],
        {
          tx = this.#sql,
          runAt,
          priority = usual,
        }: Omit<EnqueueOptions, "key"> = {},
      ): Promise<string[]> => {
        if (payloads.length === 0) return [];
        // The payloads travel as one JSON array, so the statement is the same for any number
        const rows = await tx`
          with job as (
            insert into ${this.#jobs} (name, payload, max_attempts, run_at, priority)
            select ${name}::text, payload, ${maxAttempts}::int, coalesce(${runAt ?? null}::timestamptz, now()), ${priority}::int
            from jsonb_array_elements(${tx.json(payloads)}::jsonb) with ordinality as item (payload, n)
            order by n
            returning id
          )
          select id, (select pg_notify(${this.#schema}, ${name}) where coalesce(${runAt ?? null}::timestamptz, now()) <= now())
          from job`;
        return rows.map((row: { id: unknown }) => String(row.id));
      },
    };
  }

  /** Counts the jobs of each kind. A kind with no job in the table is not in the list. */
  async stats(): Promise<Stats[]> {
    // ponytail: reads the whole table. With millions of kept jobs, call it less often.
    const rows = await this.#sql`
      select name,
        count(*) filter (where state = 'pending' and run_at <= now())::int as pending,
        count(*) filter (where state = 'pending' and run_at > now())::int as scheduled,
        count(*) filter (where state = 'running')::int as running,
        count(*) filter (where state = 'completed')::int as completed,
        count(*) filter (where state = 'failed')::int as failed,
        (extract(epoch from now() - min(run_at) filter (where state = 'pending' and run_at <= now())) * 1000)::float8 as wait
      from ${this.#jobs}
      group by name
      order by name`;
    return [...rows];
  }

  /** Starts running the jobs defined so far, and those defined later. */
  work({
    concurrency = 10,
    lease = 30_000,
    pollInterval = 1000,
    keepCompleted = 0,
    keepFailed = Infinity,
    onError = console.error,
  }: WorkerOptions = {}): Worker {
    const sql = this.#sql;
    const jobs = this.#jobs;
    const schedules = this.#schedules;
    const due = this.#due;
    const definitions = this.#definitions;
    // What this worker holds: job id → the attempt it is running. `attempts` only ever
    // grows, so (id, attempt) names one reservation, and every write below checks it. A
    // worker that lost its job and comes back late changes nothing.
    const running = new Map<
      string,
      { attempt: number; abort: AbortController }
    >();
    let stopping = false;

    // The loop sleeps in idle() until the poll interval passes or someone pokes it:
    // a notification, a finished job, a rescue, stop().
    let poked = false;
    let wake: (() => void) | undefined;
    const poke = () => {
      poked = true;
      wake?.();
    };
    const idle = async (ms: number) => {
      if (!poked) {
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, ms);
          wake = () => {
            clearTimeout(timer);
            resolve();
          };
        });
      }
      poked = false;
      wake = undefined;
    };

    /** The reservations this worker holds, as rows to join with: all of them, or the ones given. */
    const mine = (ids = [...running.keys()]) =>
      sql`unnest(${ids}::bigint[], ${ids.map((id) => running.get(id)!.attempt)}::int[]) as mine (id, attempts)`;

    // Jobs whose handler finished and whose row still says `running`. The loop saves them
    // in the same statement that claims the next ones: deleted, or kept as `completed`.
    const finished: string[] = [];
    const save = () =>
      keepCompleted > 0
        ? sql`update ${jobs} j set state = 'completed', locked_until = null, finished_at = now() from`
        : sql`delete from ${jobs} j using`;
    let deadline = Infinity; // set by stop(): when to give up on the jobs still running

    const run = async (row: {
      id: unknown;
      name: string;
      payload: unknown;
      attempts: number;
      max_attempts: number;
    }) => {
      const id = String(row.id);
      const { handler, backoff } = definitions.get(row.name)!;
      const abort = new AbortController();
      running.set(id, { attempt: row.attempts, abort });
      const job: Job = {
        id,
        name: row.name,
        attempt: row.attempts,
        maxAttempts: row.max_attempts,
        signal: abort.signal,
      };

      let failure: { error: unknown } | undefined;
      try {
        await handler(row.payload, job);
      } catch (error) {
        failure = { error };
      }

      if (!failure) {
        finished.push(id);
        poke();
        return;
      }

      try {
        onError(failure.error, job);
        const { error } = failure;
        const final = row.attempts >= row.max_attempts;
        const delay = final
          ? 0
          : Math.max(0, Math.round(backoff(row.attempts))) || 0;
        await sql`
          update ${jobs} set
            state = ${final ? "failed" : "pending"},
            run_at = now() + ${delay} * interval '1 millisecond',
            locked_until = null,
            finished_at = case when ${final} then now() end,
            last_error = ${error instanceof Error ? (error.stack ?? error.message) : String(error)}
          where id = ${id} and state = 'running' and attempts = ${row.attempts}`;
      } catch (error) {
        // Same as a result that could not be saved: the lease expires and the job runs again
        onError(error, job);
      } finally {
        running.delete(id);
        poke();
      }
    };

    // Each turn is one statement: it saves the jobs that finished since the last turn and
    // claims as many as there are free slots. Whatever finishes while it is on its way
    // waits for the next turn, so a busy worker pays one round trip and one commit for
    // many jobs, and an idle one still acts at once.
    // After stop() it claims nothing and ends when no job is left running, or at the deadline.
    const loop = (async () => {
      while (!(stopping && (running.size === 0 || Date.now() >= deadline))) {
        const done = finished.splice(0);
        const free = stopping ? 0 : concurrency - running.size + done.length;
        if (done.length > 0 || free > 0) {
          try {
            const rows = await sql`
              with done as (
                ${save()} ${mine(done)}
                where j.id = mine.id and j.attempts = mine.attempts and j.state = 'running'
              ),
              next as materialized (
                select id from ${due}(${[...definitions.keys()]}::text[], ${free}::int) as id
              )
              update ${jobs} j set
                state = 'running',
                attempts = attempts + 1,
                locked_until = now() + ${lease} * interval '1 millisecond'
              from next where j.id = next.id
              returning j.id, j.name, j.payload, j.attempts, j.max_attempts`;
            for (const id of done) running.delete(id);
            for (const row of rows) run(row);
          } catch (error) {
            // Nothing was saved. The finished jobs are still reserved here, so they go in
            // the next try. If this worker dies first their leases expire and they run
            // again: this is why delivery is at-least-once.
            finished.unshift(...done);
            onError(error);
            await sleep(pollInterval);
            continue;
          }
        }
        if (stopping && running.size === 0) break; // the last job was just saved
        await idle(
          stopping ? Math.max(0, deadline - Date.now()) : pollInterval,
        );
      }
    })();

    let beating = false;
    const beat = setInterval(async () => {
      if (beating) return;
      beating = true;
      try {
        // Renew the leases of the jobs still running here
        if (running.size > 0) {
          const held = [...running.keys()];
          const renewed = await sql`
            update ${jobs} j set locked_until = now() + ${lease} * interval '1 millisecond'
            from ${mine()}
            where j.id = mine.id and j.attempts = mine.attempts and j.state = 'running'
            returning j.id`;
          const kept = new Set(
            renewed.map((row: { id: unknown }) => String(row.id)),
          );
          for (const id of held) {
            if (!kept.has(id))
              running
                .get(id)
                ?.abort.abort(new Error("skip-locked: lease lost"));
          }
        }
        // Rescue the jobs of workers that died: back to the queue, or failed when there
        // are no attempts left, so a job that kills its worker cannot loop forever.
        // The same statement deletes the kept jobs whose time is up. A null time never is.
        const rescued = await sql`
          with expired as (
            delete from ${jobs}
            where (state = 'completed' and finished_at < now() - ${keepCompleted === Infinity ? null : keepCompleted} * interval '1 millisecond')
               or (state = 'failed' and finished_at < now() - ${keepFailed === Infinity ? null : keepFailed} * interval '1 millisecond')
          )
          update ${jobs} set
            state = case when attempts >= max_attempts then 'failed' else 'pending' end,
            locked_until = null,
            finished_at = case when attempts >= max_attempts then now() end,
            last_error = 'lease expired: the worker running attempt ' || attempts || ' stopped renewing it'
          where state = 'running' and locked_until < now()
          returning id`;
        if (rescued.length > 0) poke();
      } catch (error) {
        onError(error);
      } finally {
        beating = false;
      }
    }, lease / 3);

    // Recurring jobs. Time is cut into slots of `every` ms counted from 1970, the same for
    // every worker. Twice per slot each worker asks for the job of the next slot to exist.
    // `schedules` holds the last slot that got its job: the first worker to ask moves it
    // forward and enqueues, and the others find it moved and add nothing. Slots that pass
    // while no worker is running are skipped, not caught up.
    // ponytail: the statement takes a row lock and commits even when there is nothing to
    // add. Fine for tens of recurring jobs; with thousands, check with a select first.
    let ticker: ReturnType<typeof setTimeout> | undefined;
    const tick = async () => {
      const recurring = [...definitions].flatMap(
        ([name, { every, maxAttempts, priority }]) =>
          every ? [{ name, every, maxAttempts, priority }] : [],
      );
      if (recurring.length > 0) {
        try {
          await sql`
            with recurring as (
              select * from unnest(
                ${recurring.map((job) => job.name)}::text[],
                ${recurring.map((job) => job.every)}::float8[],
                ${recurring.map((job) => job.maxAttempts)}::int[],
                ${recurring.map((job) => job.priority)}::int[]
              ) as recurring (name, every, max_attempts, priority)
            ),
            next as (
              insert into ${schedules} as s (name, slot)
              select name, date_bin(every * interval '1 millisecond', now(), 'epoch') + every * interval '1 millisecond'
              from recurring
              on conflict (name) do update set slot = excluded.slot
              where s.slot < excluded.slot
              returning name, slot
            )
            insert into ${jobs} (name, payload, max_attempts, run_at, priority)
            select name, 'null', max_attempts, slot, priority
            from next join recurring using (name)`;
        } catch (error) {
          onError(error);
        }
      }
      if (!stopping) {
        ticker = setTimeout(
          tick,
          Math.min(lease / 3, ...recurring.map((job) => job.every / 2)),
        );
      }
    };
    tick();

    // Without LISTEN (a pooler in transaction mode, for example) polling still finds every job
    let subscription: SQL.ListenSubscription | undefined;
    const listening = sql
      .listen(this.#schema, (name) => definitions.has(name) && poke(), poke)
      .then((result) => void (subscription = result), onError);

    let stopped: Promise<void> | undefined;
    return {
      stop: ({ timeout = 30_000 } = {}) =>
        (stopped ??= (async () => {
          deadline = Date.now() + timeout;
          stopping = true;
          poke();
          await loop; // leases keep being renewed while the running jobs finish
          await listening;
          await subscription?.unlisten();
          clearInterval(beat);
          clearTimeout(ticker);

          if (running.size > 0) {
            for (const { abort } of running.values()) {
              abort.abort(new Error("skip-locked: worker stopped"));
            }
            // Hand them back now instead of making them wait for the lease to expire
            await sql`
              update ${jobs} j set state = 'pending', locked_until = null
              from ${mine()}
              where j.id = mine.id and j.attempts = mine.attempts and j.state = 'running'`.catch(
              onError,
            );
          }
        })()),
    };
  }
}
