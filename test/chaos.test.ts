// The guarantees together, under the worst a deploy or an outage does: worker processes
// are killed with SIGKILL at random while jobs are being enqueued and run.
// Needs a real PostgreSQL: `bun run db`.
import { SQL, type Subprocess } from "bun";
import { expect, test } from "bun:test";
import { Queue } from "../src/index.ts";

const url =
  process.env.DATABASE_URL ?? "postgres://postgres@127.0.0.1:54329/postgres";
const JOBS = 6000;
const WORKERS = 4;
const between = (min: number, max: number) => min + Math.random() * (max - min);

test("no committed job is lost, and no rolled-back job runs, while workers are killed", async () => {
  const sql = new SQL(url, { max: 10 });
  const schema = `chaos_${process.pid}`;
  const queue = new Queue(sql, { schema });
  await queue.migrate();
  await sql.unsafe(`
    create table "${schema}".expected (n int primary key);
    create table "${schema}".done (n int not null, attempt int not null, worker int not null);
  `);
  const expected = sql(`${schema}.expected`);
  const done = sql(`${schema}.done`);
  const jobs = sql(`${schema}.jobs`);
  // Only enqueues here. Attempts are not what is being tested, so they never run out
  const job = queue.define<number>("chaos", () => {}, { maxAttempts: 1000 });

  const spawn = () =>
    Bun.spawn(["bun", `${import.meta.dir}/chaos-worker.ts`], {
      env: { ...process.env, DATABASE_URL: url, SCHEMA: schema },
      stdout: "ignore",
      stderr: "inherit",
    });
  const workers: Subprocess[] = Array.from({ length: WORKERS }, spawn);
  let kills = 0;
  let killing = true;
  const killer = (async () => {
    while (killing) {
      await Bun.sleep(between(150, 400));
      const victim = Math.floor(Math.random() * WORKERS);
      workers[victim]!.kill("SIGKILL");
      await workers[victim]!.exited;
      kills++;
      workers[victim] = spawn();
    }
  })();

  try {
    // Every job is enqueued in a transaction with a row that says it is expected. One
    // transaction in ten fails after enqueueing, so its job must never run.
    let rolledBack = 0;
    const enqueue = (n: number) =>
      sql
        .begin(async (tx) => {
          await tx`insert into ${expected} (n) values (${n})`;
          await job.enqueue(n, { tx });
          if (n % 10 === 9) throw new Error("rolled back on purpose");
        })
        .catch((error) => {
          if (error.message !== "rolled back on purpose") throw error;
          rolledBack++;
        });
    for (let n = 0; n < JOBS; n += 20) {
      await Promise.all(Array.from({ length: 20 }, (_, i) => enqueue(n + i)));
    }

    const started = Date.now();
    for (;;) {
      const [{ left }] = await sql`select count(*)::int as left from ${jobs}`;
      if (left === 0) break;
      if (Date.now() - started > 150_000)
        throw new Error(`${left} jobs never finished`);
      await Bun.sleep(200);
    }
    killing = false;
    await killer;

    const [counts] = await sql`
      select
        (select count(*)::int from ${expected}) as committed,
        (select count(*)::int from (select n from ${expected} except select n from ${done})) as lost,
        (select count(*)::int from (select n from ${done} except select n from ${expected})) as ghosts,
        (select count(*)::int from (select n from ${done} group by n having count(*) > 1)) as repeated,
        (select count(distinct worker)::int from ${done}) as processes`;
    console.log(
      `chaos: ${counts.committed} jobs committed, ${rolledBack} rolled back, ` +
        `${kills} workers killed (${counts.processes} processes ran jobs): ` +
        `${counts.lost} lost, ${counts.repeated} ran more than once`,
    );
    expect(counts.committed).toBe(JOBS - JOBS / 10);
    expect(counts.lost).toBe(0);
    expect(counts.ghosts).toBe(0);
    expect(kills).toBeGreaterThan(10);
  } finally {
    killing = false;
    await killer.catch(() => {});
    for (const worker of workers) worker.kill("SIGKILL");
    await Promise.all(workers.map((worker) => worker.exited));
    await sql.unsafe(`drop schema "${schema}" cascade`);
    await sql.close();
  }
}, 180_000);
