// Compares skip-locked with BullMQ on one machine. README.md explains the method and its limits.
// Needs `bun run db` in the project root and `bun run redis` here.
import { SQL } from "bun";
import { Queue as Bull, Worker as BullWorker } from "bullmq";
import { cpus } from "node:os";
import { Queue } from "../src/index.ts";

const JOBS = Number(process.env.JOBS ?? 20_000); // per throughput phase
const PACED = Number(process.env.PACED ?? 1000); // jobs in the latency phase, one every 5 ms
const ROUNDS = Number(process.env.ROUNDS ?? 3);
const PRODUCERS = 50; // enqueue calls in flight at once
const CONCURRENCY = 50; // jobs a worker runs at once
const POSTGRES =
  process.env.DATABASE_URL ?? "postgres://postgres@127.0.0.1:54329/postgres";

type System = {
  name: string;
  /** Leaves the queue empty. */
  reset(): Promise<unknown>;
  enqueue(n: number): Promise<unknown>;
  /** Starts a worker and returns the function that stops it. */
  work(handler: (n: number) => void): () => Promise<unknown>;
  close(): Promise<unknown>;
};

function skipLocked(
  name: string,
  connection: Record<string, string> = {},
): System {
  const sql = new SQL(POSTGRES, { max: 20, connection });
  let queue: Queue;
  let job: { enqueue(n: number): Promise<string> };
  let handle = (_n: number) => {};
  return {
    name,
    async reset() {
      await sql`drop schema if exists bench cascade`;
      queue = new Queue(sql, { schema: "bench" });
      await queue.migrate();
      job = queue.define<number>("bench", (n) => handle(n));
    },
    enqueue: (n) => job.enqueue(n),
    work(handler) {
      handle = handler;
      const worker = queue.work({ concurrency: CONCURRENCY });
      return () => worker.stop();
    },
    close: () => sql.close(),
  };
}

function bullmq(name: string, port: number): System {
  const connection = { host: "127.0.0.1", port };
  const queue = new Bull("bench", { connection });
  return {
    name,
    reset: () => queue.obliterate({ force: true }),
    // Finished jobs are removed, as skip-locked does
    enqueue: (n) =>
      queue.add("bench", n, { removeOnComplete: true, removeOnFail: true }),
    work(handler) {
      const worker = new BullWorker("bench", async (job) => handler(job.data), {
        connection,
        concurrency: CONCURRENCY,
      });
      return () => worker.close();
    },
    close: () => queue.close(),
  };
}

const perSecond = (count: number, since: number) =>
  count / ((performance.now() - since) / 1000);
const percentile = (sorted: number[], p: number) =>
  sorted[Math.min(sorted.length - 1, Math.floor((sorted.length * p) / 100))]!;
const median = (values: number[]) =>
  values.toSorted((a, b) => a - b)[values.length >> 1]!;

async function round(system: System) {
  await system.reset();

  // 1. Enqueue with no worker running
  let next = 0;
  let since = performance.now();
  await Promise.all(
    Array.from({ length: PRODUCERS }, async () => {
      while (next < JOBS) await system.enqueue(next++);
    }),
  );
  const enqueued = perSecond(JOBS, since);

  // 2. One worker drains the backlog. The handler does nothing, so this is the queue's own cost
  let done = 0;
  const drained = Promise.withResolvers<void>();
  const sent = new Map<number, number>();
  const waits: number[] = [];
  const answered = Promise.withResolvers<void>();
  since = performance.now();
  const stop = system.work((n) => {
    if (n < JOBS) {
      if (++done === JOBS) drained.resolve();
    } else {
      waits.push(performance.now() - sent.get(n)!);
      if (waits.length === PACED) answered.resolve();
    }
  });
  await drained.promise;
  const processed = perSecond(JOBS, since);

  // 3. The worker is idle and jobs arrive one at a time: how long from the call to
  //    enqueue() until the handler starts
  await Bun.sleep(500);
  for (let n = JOBS; n < JOBS + PACED; n++) {
    sent.set(n, performance.now());
    void system.enqueue(n);
    await Bun.sleep(5);
  }
  await answered.promise;
  await stop();
  waits.sort((a, b) => a - b);
  return {
    enqueued,
    processed,
    p50: percentile(waits, 50),
    p99: percentile(waits, 99),
  };
}

const systems = [
  skipLocked("skip-locked · PostgreSQL, default (commits flushed to disk)"),
  skipLocked("skip-locked · PostgreSQL, synchronous_commit = off", {
    synchronous_commit: "off",
  }),
  bullmq("BullMQ · Redis, default (no append-only file)", 63790),
  bullmq("BullMQ · Redis, appendfsync always", 63791),
];

const results = new Map<System, Awaited<ReturnType<typeof round>>[]>();
for (let i = 0; i < ROUNDS; i++) {
  for (const system of systems) {
    const result = await round(system);
    results.set(system, [...(results.get(system) ?? []), result]);
    console.error(
      `round ${i + 1}  ${system.name}: ${Math.round(result.enqueued)} enq/s, ` +
        `${Math.round(result.processed)} jobs/s, p50 ${result.p50.toFixed(1)} ms, p99 ${result.p99.toFixed(1)} ms`,
    );
  }
}

const sql = new SQL(POSTGRES);
const [{ version: postgres }] =
  await sql`select current_setting('server_version') as version`;
await sql.close();
const bullVersion = (
  await Bun.file(`${import.meta.dir}/node_modules/bullmq/package.json`).json()
).version;
console.log(
  `Bun ${Bun.version} · PostgreSQL ${postgres} · BullMQ ${bullVersion} · ${cpus()[0]!.model}, ${cpus().length} cores`,
);
console.log(
  `${JOBS} jobs per throughput phase · ${PRODUCERS} producers · concurrency ${CONCURRENCY} · ` +
    `${PACED} paced jobs · median of ${ROUNDS} rounds\n`,
);
console.log(
  "| | Enqueue (jobs/s) | Process (jobs/s) | Wait p50 (ms) | Wait p99 (ms) |",
);
console.log("| --- | ---: | ---: | ---: | ---: |");
for (const [system, rounds] of results) {
  const of = (key: keyof (typeof rounds)[number]) =>
    median(rounds.map((r) => r[key]));
  console.log(
    `| ${system.name} | ${Math.round(of("enqueued")).toLocaleString("en")} | ` +
      `${Math.round(of("processed")).toLocaleString("en")} | ${of("p50").toFixed(1)} | ${of("p99").toFixed(1)} |`,
  );
}
for (const system of systems) await system.close();
