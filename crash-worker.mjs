import pg from "pg";
import { Worker } from "bullmq";

const mode = process.argv[2];
const pgConfig = {
  host: process.env.PGHOST || "postgres",
  port: Number(process.env.PGPORT || 5432),
  user: process.env.PGUSER || "benchuser",
  password: process.env.PGPASSWORD || "benchpassword",
  database: process.env.PGDATABASE || "benchdb",
};

const redisConnection = {
  host: process.env.REDIS_HOST || "redis",
  port: Number(process.env.REDIS_PORT || 6379),
  maxRetriesPerRequest: null,
};

if (mode === "pg-tx") {
  const client = new pg.Client(pgConfig);
  await client.connect();
  await client.query("BEGIN");
  const res = await client.query(`
    SELECT id FROM jobs_crash
    WHERE status = 'pending'
    ORDER BY id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
  `);
  if (res.rows.length > 0) {
    process.stdout.write(`CLAIMED:${res.rows[0].id}\n`);
    // Hold transaction open until killed by parent
    await new Promise(() => {});
  }
} else if (mode === "pg-lease") {
  const pool = new pg.Pool(pgConfig);
  const res = await pool.query(`
    UPDATE jobs_crash
    SET status = 'running',
        locked_until = NOW() + INTERVAL '2 seconds',
        attempts = attempts + 1
    WHERE id = (
      SELECT id FROM jobs_crash
      WHERE (status = 'pending' OR (status = 'running' AND locked_until < NOW()))
      ORDER BY id
      FOR UPDATE SKIP LOCKED
      LIMIT 1
    )
    RETURNING id
  `);
  if (res.rows.length > 0) {
    process.stdout.write(`CLAIMED:${res.rows[0].id}\n`);
    // Crash / hang before completing
    await new Promise(() => {});
  }
} else if (mode === "bullmq") {
  const worker = new Worker(
    "crash_test_queue",
    async (job) => {
      process.stdout.write(`CLAIMED:${job.id}\n`);
      await new Promise(() => {});
    },
    {
      connection: redisConnection,
      concurrency: 1,
      lockDuration: 2000,
      stalledInterval: 500,
      maxStalledCount: 2,
    }
  );
  await worker.waitUntilReady();
  process.stdout.write("READY\n");
}
