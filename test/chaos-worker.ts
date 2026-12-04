// One of the workers that chaos.test.ts keeps killing. Each job takes a while and then
// records that it ran.
import { SQL } from "bun";
import { Queue } from "../src/index.ts";

const schema = process.env.SCHEMA!;
const sql = new SQL(process.env.DATABASE_URL!, { max: 5 });
const queue = new Queue(sql, { schema });
const done = sql(`${schema}.done`);

queue.define<number>("chaos", async (n, { attempt }) => {
  await Bun.sleep(20 + Math.random() * 100);
  await sql`insert into ${done} (n, attempt, worker) values (${n}, ${attempt}, ${process.pid})`;
});

// A killed worker's jobs wait one lease, so a short one keeps the test short
queue.work({
  concurrency: 10,
  lease: 1000,
  pollInterval: 100,
  onError: () => {},
});
