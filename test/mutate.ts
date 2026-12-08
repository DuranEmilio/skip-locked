// Checks the tests: breaks one guarantee at a time in a copy of the library and
// expects test/queue.test.ts to fail. Needs the same PostgreSQL as the tests.
// `bun run mutate lease` runs only the mutations with "lease" in their name.
import { cpSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const project = join(import.meta.dir, "..");
const copy = mkdtempSync(join(tmpdir(), "skip-locked-mutate-"));
for (const item of ["src", "test", "package.json", "tsconfig.json"]) {
  cpSync(join(project, item), join(copy, item), { recursive: true });
}

const original = await Bun.file(join(project, "src/index.ts")).text();
const reservation =
  "where j.id = mine.id and j.attempts = mine.attempts and j.state = 'running'";
// Replaces the nth place where `find` appears
const nth = (text: string, find: string, n: number, to: string) => {
  let at = -1;
  for (let i = 0; i < n; i++) at = text.indexOf(find, at + 1);
  return at < 0 ? text : text.slice(0, at) + to + text.slice(at + find.length);
};

// ponytail: the mutations find their place by exact text, so a change in
// src/index.ts can leave one without a target. It is reported and fails the run.
const mutations: [name: string, mutate: (source: string) => string][] = [
  [
    "enqueue ignores the caller's transaction",
    (s) =>
      s.replace("const [row] = await tx`", "const [row] = await this.#sql`"),
  ],
  [
    "no notification on enqueue",
    (s) =>
      s.replace(
        "case when run_at <= now() then pg_notify(${this.#schema}, ${name}) end",
        "null",
      ),
  ],
  ["claim without row locks", (s) => s.replace("for update skip locked", "")],
  [
    "finished job deleted without checking the reservation",
    (s) => nth(s, reservation, 1, "where j.id = mine.id"),
  ],
  [
    "finished jobs are never deleted",
    (s) => nth(s, reservation, 1, "where false"),
  ],
  [
    "a failing job never becomes failed",
    (s) =>
      s.replace(
        "const final = row.attempts >= row.max_attempts;",
        "const final = false;",
      ),
  ],
  [
    "no backoff",
    (s) =>
      s.replace("Math.max(0, Math.round(backoff(row.attempts))) || 0", "0"),
  ],
  [
    "leases are never renewed",
    (s) =>
      s.replace(
        "if (running.size > 0) {\n          const held",
        "if (false) {\n          const held",
      ),
  ],
  [
    "expired leases are never rescued",
    (s) =>
      s.replace(
        "where state = 'running' and locked_until < now()",
        "where state = 'running' and locked_until < now() and false",
      ),
  ],
  [
    "a rescued job always goes back to the queue",
    (s) =>
      s.replace(
        "state = case when attempts >= max_attempts then 'failed' else 'pending' end,",
        "state = 'pending',",
      ),
  ],
  [
    "stop() does not hand back the jobs it gave up on",
    (s) => nth(s, reservation, 3, "where false"),
  ],
  [
    "stop() does not wait for running jobs",
    (s) =>
      s.replace(
        "while (!(stopping && (running.size === 0 || Date.now() >= deadline))) {",
        "while (!stopping) {",
      ),
  ],
  [
    "stop() keeps claiming jobs",
    (s) =>
      s.replace(
        "const free = stopping ? 0 : concurrency",
        "const free = concurrency",
      ),
  ],
  [
    "delayed jobs start at once",
    (s) =>
      s.replace(
        "where state = 'pending' and run_at <= now() and name",
        "where state = 'pending' and name",
      ),
  ],
  [
    "claims more jobs than free slots",
    (s) => s.replace("${free}::int", "${free + 5}::int"),
  ],
  [
    "priorities are ignored",
    (s) =>
      s.replace("order by priority desc, run_at, id", "order by run_at, id"),
  ],
  [
    "the deduplication key is not saved",
    (s) => s.replace("${priority}, ${key ?? null})", "${priority}, null)"),
  ],
  [
    "a key also counts the jobs of other kinds",
    (s) =>
      s.replace(
        "where name = ${name} and key = ${key} and state in ('pending', 'running')",
        "where key = ${key} and state in ('pending', 'running')",
      ),
  ],
  [
    "enqueue with a key ignores the caller's transaction",
    (s) =>
      nth(s, "const [row] = await tx`", 2, "const [row] = await this.#sql`"),
  ],
  [
    "a key enqueued twice at the same moment is not looked up again",
    (s) =>
      s.replace("if (row) return String(row.id);", "return String(row?.id);"),
  ],
  [
    "enqueueMany ignores the caller's transaction",
    (s) => s.replace("const rows = await tx`", "const rows = await this.#sql`"),
  ],
  [
    "no notification on enqueueMany",
    (s) =>
      s.replace(
        "(select pg_notify(${this.#schema}, ${name}) where coalesce(${runAt ?? null}::timestamptz, now()) <= now())",
        "null",
      ),
  ],
  [
    "kept jobs are deleted at once",
    (s) =>
      s.replace(
        "finished_at < now() - ${keepCompleted === Infinity ? null : keepCompleted} * interval '1 millisecond'",
        "finished_at < now()",
      ),
  ],
  [
    "completed jobs are never deleted",
    (s) =>
      s.replace(
        "(state = 'completed' and finished_at <",
        "(false and finished_at <",
      ),
  ],
  [
    "a failed job does not record when it failed",
    (s) => s.replace("finished_at = case when ${final} then now() end,", ""),
  ],
  [
    "every worker enqueues the recurring job",
    (s) => s.replace("where s.slot < excluded.slot", ""),
  ],
  [
    "the planner may sort every due job to claim a few",
    (s) => s.replace(" set enable_sort = off", ""),
  ],
  [
    "the planner expects a claim to return 1000 jobs",
    (s) => s.replace(" rows 10 ", " "),
  ],
];

const only = process.argv[2] ?? "";
let caught = 0;
let expected = 0;
for (const [name, mutate] of mutations) {
  const mutated = mutate(original);
  if (mutated === original) {
    expected++; // reported whatever the filter says: it means this script is out of date
    console.log(
      `not found  ${name}: the text to replace is not in src/index.ts`,
    );
    continue;
  }
  if (!name.includes(only)) continue;
  expected++;
  await Bun.write(join(copy, "src/index.ts"), mutated);
  const run = Bun.spawnSync(["bun", "test", "test/queue.test.ts"], {
    cwd: copy,
    stdout: "pipe",
    stderr: "pipe",
  });
  const output = run.stdout.toString() + run.stderr.toString();
  const failed = [...output.matchAll(/^\(fail\) (.+?)(?: \[[\d.]+m?s\])?$/gm)];
  if (failed.length > 0) caught++;
  console.log(`${failed.length > 0 ? "caught   " : "SURVIVED "}  ${name}`);
  for (const [, test] of failed) console.log(`             ↳ ${test}`);
  // No failed test and no passed one: the tests did not run at all
  if (failed.length === 0 && !/\d+ pass/.test(output))
    console.log(output.slice(-600));
}
rmSync(copy, { recursive: true, force: true });

console.log(`\n${caught} of ${expected} broken guarantees caught`);
if (caught < expected) process.exitCode = 1;
