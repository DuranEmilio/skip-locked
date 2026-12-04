// A worker in its own process. queue.test.ts starts it, waits for "started" and kills it
// with SIGKILL, which is what a crash or an out-of-memory kill looks like to the queue.
import { SQL } from "bun";
import { Queue } from "../src/index.ts";

const queue = new Queue(new SQL(process.env.DATABASE_URL!), {
  schema: process.env.SCHEMA!,
});

queue.define("crash", () => {
  console.log("started");
  return new Promise(() => {}); // never finishes
});

queue.work({ lease: 400, pollInterval: 50 });
