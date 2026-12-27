import pg from "pg";
import Redis from "ioredis";
import { Queue, Worker } from "bullmq";
import { spawn } from "node:child_process";
import os from "node:os";

const pgConfig = {
  host: process.env.PGHOST || "postgres",
  port: Number(process.env.PGPORT || 5432),
  user: process.env.PGUSER || "benchuser",
  password: process.env.PGPASSWORD || "benchpassword",
  database: process.env.PGDATABASE || "benchdb",
  max: 24,
};

const redisConnection = {
  host: process.env.REDIS_HOST || "redis",
  port: Number(process.env.REDIS_PORT || 6379),
  maxRetriesPerRequest: null,
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const percentile = (arr, p) => {
  if (!arr.length) return 0;
  const sorted = [...arr].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.floor((sorted.length - 1) * p));
  return sorted[idx];
};

async function printEnv(pool, redis) {
  const pgVer = (await pool.query("SHOW server_version")).rows[0].server_version;
  const redisInfo = await redis.info("server");
  const redisVer = redisInfo.match(/redis_version:([^\r\n]+)/)?.[1] ?? "unknown";
  console.log("=== ENVIRONMENT ===");
  console.log({
    node: process.version,
    arch: process.arch,
    cpus: os.cpus().length,
    postgres: pgVer,
    redis: redisVer,
  });
}

async function setupPgSchema(pool) {
  await pool.query(`
    DROP TABLE IF EXISTS jobs CASCADE;
    CREATE TABLE jobs (
      id BIGSERIAL PRIMARY KEY,
      queue_name TEXT NOT NULL DEFAULT 'default',
      payload JSONB NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      claimed_at TIMESTAMPTZ,
      completed_at TIMESTAMPTZ,
      attempts INT NOT NULL DEFAULT 0
    );
    CREATE INDEX idx_jobs_pending ON jobs (run_at, id) WHERE status = 'pending';
  `);
}

async function setupPgFullIndexSchema(pool) {
  await pool.query(`
    DROP TABLE IF EXISTS jobs CASCADE;
    CREATE TABLE jobs (
      id BIGSERIAL PRIMARY KEY,
      queue_name TEXT NOT NULL DEFAULT 'default',
      payload JSONB NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      claimed_at TIMESTAMPTZ,
      completed_at TIMESTAMPTZ,
      attempts INT NOT NULL DEFAULT 0
    );
    CREATE INDEX idx_jobs_status_run ON jobs (status, run_at, id);
  `);
}

async function setupPgNoIndexSchema(pool) {
  await pool.query(`
    DROP TABLE IF EXISTS jobs CASCADE;
    CREATE TABLE jobs (
      id BIGSERIAL PRIMARY KEY,
      queue_name TEXT NOT NULL DEFAULT 'default',
      payload JSONB NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      claimed_at TIMESTAMPTZ,
      completed_at TIMESTAMPTZ,
      attempts INT NOT NULL DEFAULT 0
    );
  `);
}

// Experiment 1: Concurrency & Double-Execution Trap (8 workers on 300 jobs)
async function exp1ConcurrencyTrap(pool, redis) {
  const total = 300;
  const workers = 8;

  // 1A: Naive PostgreSQL SELECT then UPDATE (no FOR UPDATE SKIP LOCKED)
  await setupPgSchema(pool);
  await pool.query(
    `INSERT INTO jobs (payload) SELECT jsonb_build_object('i', g) FROM generate_series(1, $1) AS g`,
    [total]
  );

  const naiveExecutions = [];
  await Promise.all(
    Array.from({ length: workers }, async () => {
      while (true) {
        const sel = await pool.query(
          `SELECT id FROM jobs WHERE status = 'pending' ORDER BY id LIMIT 1`
        );
        if (sel.rows.length === 0) break;
        const id = sel.rows[0].id;
        naiveExecutions.push(id);
        await pool.query(
          `UPDATE jobs SET status = 'completed', completed_at = NOW() WHERE id = $1`,
          [id]
        );
      }
    })
  );
  const naiveUnique = new Set(naiveExecutions).size;
  const naiveDuplicates = naiveExecutions.length - naiveUnique;

  // 1B: PostgreSQL FOR UPDATE SKIP LOCKED
  await setupPgSchema(pool);
  await pool.query(
    `INSERT INTO jobs (payload) SELECT jsonb_build_object('i', g) FROM generate_series(1, $1) AS g`,
    [total]
  );

  const skipExecutions = [];
  await Promise.all(
    Array.from({ length: workers }, async () => {
      while (true) {
        const res = await pool.query(`
          UPDATE jobs
          SET status = 'running', claimed_at = NOW(), attempts = attempts + 1
          WHERE id = (
            SELECT id FROM jobs
            WHERE status = 'pending' AND run_at <= NOW()
            ORDER BY run_at, id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
          )
          RETURNING id
        `);
        if (res.rows.length === 0) break;
        const id = res.rows[0].id;
        skipExecutions.push(id);
        await pool.query(
          `UPDATE jobs SET status = 'completed', completed_at = NOW() WHERE id = $1`,
          [id]
        );
      }
    })
  );
  const skipUnique = new Set(skipExecutions).size;
  const skipDuplicates = skipExecutions.length - skipUnique;

  // 1C: BullMQ
  const queueName = "exp1_concurrency";
  const q = new Queue(queueName, { connection: redisConnection });
  await q.obliterate({ force: true });
  await q.addBulk(
    Array.from({ length: total }, (_, i) => ({ name: "task", data: { i } }))
  );

  const bullExecutions = [];
  await new Promise((resolve) => {
    const worker = new Worker(
      queueName,
      async (job) => {
        bullExecutions.push(job.id);
        if (bullExecutions.length >= total) {
          setTimeout(resolve, 100);
        }
      },
      { connection: redisConnection, concurrency: workers }
    );
    setTimeout(async () => {
      // cleanup handled outside
    }, 10);
    const check = setInterval(async () => {
      const counts = await q.getJobCounts("wait", "active", "completed");
      if (counts.wait === 0 && counts.active === 0 && counts.completed >= total) {
        clearInterval(check);
        await worker.close();
        resolve();
      }
    }, 50);
  });
  await q.obliterate({ force: true });
  await q.close();

  const bullUnique = new Set(bullExecutions).size;
  const bullDuplicates = bullExecutions.length - bullUnique;

  return {
    totalJobs: total,
    workers,
    naiveSelectThenUpdate: {
      totalExecutions: naiveExecutions.length,
      uniqueJobs: naiveUnique,
      duplicateExecutions: naiveDuplicates,
    },
    pgSkipLocked: {
      totalExecutions: skipExecutions.length,
      uniqueJobs: skipUnique,
      duplicateExecutions: skipDuplicates,
    },
    bullmq: {
      totalExecutions: bullExecutions.length,
      uniqueJobs: bullUnique,
      duplicateExecutions: bullDuplicates,
    },
  };
}

// Experiment 2: Enqueue & Drain Throughput (1,000 and 5,000 jobs, 8 workers)
async function exp2Throughput(pool) {
  const results = [];
  for (const total of [1000, 5000]) {
    // 2A: PostgreSQL individual enqueue vs batch enqueue
    await setupPgSchema(pool);
    const tEnqSingleStart = performance.now();
    for (let i = 0; i < total; i++) {
      await pool.query(`INSERT INTO jobs (payload) VALUES ($1)`, [
        JSON.stringify({ orderId: i, kind: "mail" }),
      ]);
    }
    const pgSingleEnqueueMs = performance.now() - tEnqSingleStart;

    // Drain with 8 workers using SKIP LOCKED (Claim + Complete in 2 queries)
    const tDrainStart = performance.now();
    let processed = 0;
    await Promise.all(
      Array.from({ length: 8 }, async () => {
        while (true) {
          const res = await pool.query(`
            UPDATE jobs
            SET status = 'running', claimed_at = NOW()
            WHERE id = (
              SELECT id FROM jobs
              WHERE status = 'pending' AND run_at <= NOW()
              ORDER BY run_at, id
              FOR UPDATE SKIP LOCKED
              LIMIT 1
            )
            RETURNING id
          `);
          if (res.rows.length === 0) break;
          await pool.query(
            `UPDATE jobs SET status = 'completed', completed_at = NOW() WHERE id = $1`,
            [res.rows[0].id]
          );
          processed++;
        }
      })
    );
    const pgDrainMs = performance.now() - tDrainStart;

    // Also measure batch enqueue speed in PG
    await setupPgSchema(pool);
    const tBatchStart = performance.now();
    const payloads = Array.from({ length: total }, (_, i) =>
      JSON.stringify({ orderId: i, kind: "mail" })
    );
    await pool.query(
      `INSERT INTO jobs (payload) SELECT x::jsonb FROM unnest($1::text[]) AS x`,
      [payloads]
    );
    const pgBatchEnqueueMs = performance.now() - tBatchStart;

    // 2B: BullMQ single enqueue & bulk enqueue & drain (8 workers)
    const qName = `exp2_${total}`;
    const q = new Queue(qName, { connection: redisConnection });
    await q.obliterate({ force: true });

    const tBullSingleStart = performance.now();
    for (let i = 0; i < total; i++) {
      await q.add("mail", { orderId: i, kind: "mail" });
    }
    const bullSingleEnqueueMs = performance.now() - tBullSingleStart;

    const tBullDrainStart = performance.now();
    let bullDone = 0;
    await new Promise((resolve) => {
      const worker = new Worker(
        qName,
        async () => {
          bullDone++;
        },
        { connection: redisConnection, concurrency: 8 }
      );
      const iv = setInterval(async () => {
        if (bullDone >= total) {
          clearInterval(iv);
          await worker.close();
          resolve();
        }
      }, 20);
    });
    const bullDrainMs = performance.now() - tBullDrainStart;

    await q.obliterate({ force: true });
    const tBullBulkStart = performance.now();
    await q.addBulk(
      Array.from({ length: total }, (_, i) => ({
        name: "mail",
        data: { orderId: i, kind: "mail" },
      }))
    );
    const bullBulkEnqueueMs = performance.now() - tBullBulkStart;

    await q.obliterate({ force: true });
    await q.close();

    results.push({
      totalJobs: total,
      pgSingleEnqueueMs: Number(pgSingleEnqueueMs.toFixed(1)),
      pgSingleEnqueueRate: Number(((total / pgSingleEnqueueMs) * 1000).toFixed(1)),
      pgBatchEnqueueMs: Number(pgBatchEnqueueMs.toFixed(1)),
      pgDrainMs: Number(pgDrainMs.toFixed(1)),
      pgDrainRate: Number(((total / pgDrainMs) * 1000).toFixed(1)),
      bullSingleEnqueueMs: Number(bullSingleEnqueueMs.toFixed(1)),
      bullSingleEnqueueRate: Number(((total / bullSingleEnqueueMs) * 1000).toFixed(1)),
      bullBulkEnqueueMs: Number(bullBulkEnqueueMs.toFixed(1)),
      bullDrainMs: Number(bullDrainMs.toFixed(1)),
      bullDrainRate: Number(((total / bullDrainMs) * 1000).toFixed(1)),
    });
  }
  return results;
}

// Experiment 3: Completed-Row Bloat (200,000 completed rows + 500 pending jobs)
async function exp3TableBloat(pool) {
  const historyRows = 200000;
  const pendingRows = 500;
  const out = {};

  for (const variant of ["no-index", "full-index", "partial-index"]) {
    if (variant === "no-index") await setupPgNoIndexSchema(pool);
    if (variant === "full-index") await setupPgFullIndexSchema(pool);
    if (variant === "partial-index") await setupPgSchema(pool);

    await pool.query(
      `INSERT INTO jobs (payload, status, completed_at)
       SELECT jsonb_build_object('i', g), 'completed', NOW() - INTERVAL '1 day'
       FROM generate_series(1, $1) AS g`,
      [historyRows]
    );
    await pool.query(
      `INSERT INTO jobs (payload, status)
       SELECT jsonb_build_object('i', g), 'pending'
       FROM generate_series(1, $1) AS g`,
      [pendingRows]
    );
    await pool.query(`ANALYZE jobs`);

    const pickupLatencies = [];
    const tStart = performance.now();
    await Promise.all(
      Array.from({ length: 4 }, async () => {
        while (true) {
          const t0 = performance.now();
          const res = await pool.query(`
            UPDATE jobs
            SET status = 'running', claimed_at = NOW()
            WHERE id = (
              SELECT id FROM jobs
              WHERE status = 'pending' AND run_at <= NOW()
              ORDER BY run_at, id
              FOR UPDATE SKIP LOCKED
              LIMIT 1
            )
            RETURNING id
          `);
          const dt = performance.now() - t0;
          if (res.rows.length === 0) break;
          pickupLatencies.push(dt);
          await pool.query(`UPDATE jobs SET status = 'completed' WHERE id = $1`, [
            res.rows[0].id,
          ]);
        }
      })
    );
    const totalMs = performance.now() - tStart;
    const sizeRes = await pool.query(
      `SELECT pg_size_pretty(pg_relation_size('jobs')) AS table_size,
              pg_size_pretty(pg_indexes_size('jobs')) AS index_size`
    );

    out[variant] = {
      totalMs: Number(totalMs.toFixed(1)),
      pickupP50Ms: Number(percentile(pickupLatencies, 0.5).toFixed(2)),
      pickupP95Ms: Number(percentile(pickupLatencies, 0.95).toFixed(2)),
      tableSize: sizeRes.rows[0].table_size,
      indexSize: sizeRes.rows[0].index_size,
    };
  }
  return out;
}

// Experiment 4: Idle Queue Tax (16 idle workers for 5 seconds) + Wakeup Latency
async function exp4IdleAndLatency(pool, redis) {
  await setupPgSchema(pool);
  const idleMs = 5000;
  const workerCount = 16;

  // 4A: 16 PG polling workers (50ms interval)
  const statBeforePoll = (
    await pool.query(`SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()`)
  ).rows[0].xact_commit;
  let pollQueries = 0;
  let stopPoll = false;
  const pollers = Array.from({ length: workerCount }, async () => {
    while (!stopPoll) {
      pollQueries++;
      await pool.query(`
        UPDATE jobs SET status = 'running'
        WHERE id = (
          SELECT id FROM jobs WHERE status = 'pending' AND run_at <= NOW()
          ORDER BY run_at, id FOR UPDATE SKIP LOCKED LIMIT 1
        ) RETURNING id
      `);
      await sleep(50);
    }
  });
  await sleep(idleMs);
  stopPoll = true;
  await Promise.all(pollers);
  const statAfterPoll = (
    await pool.query(`SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()`)
  ).rows[0].xact_commit;

  // 4B: 16 PG LISTEN/NOTIFY workers (idle for 5s, fallback 30s)
  let listenQueries = 0;
  const listeners = await Promise.all(
    Array.from({ length: workerCount }, async () => {
      const c = new pg.Client(pgConfig);
      await c.connect();
      listenQueries++;
      await c.query("LISTEN jobs_wakeup");
      return c;
    })
  );
  const statBeforeListen = (
    await pool.query(`SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()`)
  ).rows[0].xact_commit;
  await sleep(idleMs);
  const statAfterListen = (
    await pool.query(`SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()`)
  ).rows[0].xact_commit;

  // Measure single-job wakeup latency via LISTEN/NOTIFY (20 trials)
  const notifyLatencies = [];
  let notifyResolver = null;
  listeners[0].on("notification", () => {
    if (notifyResolver) {
      notifyResolver(performance.now());
      notifyResolver = null;
    }
  });
  for (let i = 0; i < 20; i++) {
    const t0 = performance.now();
    const waitP = new Promise((res) => {
      notifyResolver = res;
    });
    await pool.query(`INSERT INTO jobs (payload) VALUES ('{"ping":1}')`);
    await pool.query(`NOTIFY jobs_wakeup, '1'`);
    await waitP;
    const picked = await pool.query(`
      UPDATE jobs SET status = 'completed'
      WHERE id = (
        SELECT id FROM jobs WHERE status = 'pending'
        ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1
      ) RETURNING id
    `);
    const t1 = performance.now();
    if (picked.rows.length > 0) notifyLatencies.push(t1 - t0);
  }
  await Promise.all(listeners.map((c) => c.end()));

  // 4C: 16 BullMQ workers idle for 5s + single-job wakeup latency (20 trials)
  const qName = "exp4_idle";
  const q = new Queue(qName, { connection: redisConnection });
  await q.obliterate({ force: true });
  const infoBefore = await redis.info("stats");
  const cmdsBefore = Number(infoBefore.match(/total_commands_processed:(\d+)/)?.[1] ?? 0);

  const bullLatencies = [];
  let bullJobResolver = null;
  const bullWorkers = Array.from({ length: workerCount }, () => {
    return new Worker(
      qName,
      async (job) => {
        if (bullJobResolver) {
          bullJobResolver(performance.now() - job.data.t0);
          bullJobResolver = null;
        }
      },
      { connection: redisConnection, concurrency: 1 }
    );
  });
  await Promise.all(bullWorkers.map((w) => w.waitUntilReady()));
  const infoReady = await redis.info("stats");
  const cmdsReady = Number(infoReady.match(/total_commands_processed:(\d+)/)?.[1] ?? 0);
  await sleep(idleMs);
  const infoAfterIdle = await redis.info("stats");
  const cmdsAfterIdle = Number(infoAfterIdle.match(/total_commands_processed:(\d+)/)?.[1] ?? 0);

  for (let i = 0; i < 20; i++) {
    const waitP = new Promise((res) => {
      bullJobResolver = res;
    });
    await q.add("ping", { t0: performance.now() });
    const dt = await waitP;
    bullLatencies.push(dt);
  }

  await Promise.all(bullWorkers.map((w) => w.close()));
  await q.obliterate({ force: true });
  await q.close();

  // Also measure 50ms polling pickup latency (20 trials)
  await setupPgSchema(pool);
  const pollLatencies = [];
  for (let i = 0; i < 20; i++) {
    const t0 = performance.now();
    await pool.query(`INSERT INTO jobs (payload) VALUES ('{"ping":1}')`);
    // Simulate average polling wait ~25ms (uniform 0..50ms) + query
    let picked = false;
    while (!picked) {
      const res = await pool.query(`
        UPDATE jobs SET status = 'completed'
        WHERE id = (
          SELECT id FROM jobs WHERE status = 'pending'
          ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1
        ) RETURNING id
      `);
      if (res.rows.length > 0) picked = true;
      else await sleep(50);
    }
    pollLatencies.push(performance.now() - t0);
  }

  return {
    idleWindowSec: idleMs / 1000,
    workers: workerCount,
    pgPolling50ms: {
      queriesExecuted: pollQueries,
      qps: Number((pollQueries / (idleMs / 1000)).toFixed(1)),
      pgStatXactDelta: Number(statAfterPoll) - Number(statBeforePoll),
      singleJobLatencyP50Ms: Number(percentile(pollLatencies, 0.5).toFixed(2)),
    },
    pgListenNotify: {
      idleQueriesExecuted: 0,
      pgStatXactDelta: Number(statAfterListen) - Number(statBeforeListen),
      singleJobLatencyP50Ms: Number(percentile(notifyLatencies, 0.5).toFixed(2)),
      singleJobLatencyP95Ms: Number(percentile(notifyLatencies, 0.95).toFixed(2)),
    },
    bullmq: {
      idleRedisCommandsDelta: cmdsAfterIdle - cmdsReady,
      idleCommandsPerSec: Number(((cmdsAfterIdle - cmdsReady) / (idleMs / 1000)).toFixed(1)),
      singleJobLatencyP50Ms: Number(percentile(bullLatencies, 0.5).toFixed(2)),
      singleJobLatencyP95Ms: Number(percentile(bullLatencies, 0.95).toFixed(2)),
    },
    setupCmdsBefore: cmdsReady - cmdsBefore,
  };
}

// Experiment 5: Worker Crash Recovery (SIGKILL mid-job)
async function exp5CrashRecovery(pool, redis) {
  await pool.query(`
    DROP TABLE IF EXISTS jobs_crash;
    CREATE TABLE jobs_crash (
      id BIGSERIAL PRIMARY KEY,
      status TEXT NOT NULL DEFAULT 'pending',
      locked_until TIMESTAMPTZ,
      attempts INT NOT NULL DEFAULT 0
    );
  `);

  // 5A: PG transaction-held SKIP LOCKED + SIGKILL
  await pool.query(`INSERT INTO jobs_crash (status) VALUES ('pending')`);
  const tTxKill = await new Promise((resolve) => {
    const child = spawn("node", ["crash-worker.mjs", "pg-tx"]);
    child.stdout.on("data", (d) => {
      if (d.toString().includes("CLAIMED:")) {
        const tKill = performance.now();
        child.kill("SIGKILL");
        resolve(tKill);
      }
    });
  });
  let txRecoveredMs = null;
  while (txRecoveredMs === null) {
    const res = await pool.query(`
      UPDATE jobs_crash SET status = 'completed'
      WHERE id = (
        SELECT id FROM jobs_crash WHERE status = 'pending'
        ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1
      ) RETURNING id
    `);
    if (res.rows.length > 0) {
      txRecoveredMs = performance.now() - tTxKill;
    } else {
      await sleep(10);
    }
  }

  // 5B: PG lease-based (2s locked_until) + SIGKILL
  await pool.query(`TRUNCATE jobs_crash RESTART IDENTITY`);
  await pool.query(`INSERT INTO jobs_crash (status) VALUES ('pending')`);
  const tLeaseKill = await new Promise((resolve) => {
    const child = spawn("node", ["crash-worker.mjs", "pg-lease"]);
    child.stdout.on("data", (d) => {
      if (d.toString().includes("CLAIMED:")) {
        const tKill = performance.now();
        child.kill("SIGKILL");
        resolve(tKill);
      }
    });
  });
  let leaseRecoveredMs = null;
  while (leaseRecoveredMs === null) {
    const res = await pool.query(`
      UPDATE jobs_crash
      SET status = 'completed', attempts = attempts + 1
      WHERE id = (
        SELECT id FROM jobs_crash
        WHERE (status = 'pending' OR (status = 'running' AND locked_until < NOW()))
        ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1
      ) RETURNING id, attempts
    `);
    if (res.rows.length > 0) {
      leaseRecoveredMs = performance.now() - tLeaseKill;
    } else {
      await sleep(50);
    }
  }

  // 5C: Redis naive LPOP vs BullMQ stalled recovery (2s lockDuration, 500ms stalledInterval)
  await redis.del("naive_list");
  await redis.rpush("naive_list", JSON.stringify({ orderId: 999 }));
  const popped = await redis.lpop("naive_list");
  const naiveRemaining = await redis.llen("naive_list");

  const qName = "crash_test_queue";
  const q = new Queue(qName, { connection: redisConnection });
  await q.obliterate({ force: true });

  const child = spawn("node", ["crash-worker.mjs", "bullmq"]);
  await new Promise((resolve) => {
    child.stdout.on("data", (d) => {
      if (d.toString().includes("READY")) resolve();
    });
  });
  await q.add("important", { orderId: 777 });
  const tBullKill = await new Promise((resolve) => {
    child.stdout.on("data", (d) => {
      if (d.toString().includes("CLAIMED:")) {
        const tKill = performance.now();
        child.kill("SIGKILL");
        resolve(tKill);
      }
    });
  });

  let bullRecoveredMs = null;
  await new Promise((resolve) => {
    const backupWorker = new Worker(
      qName,
      async () => {
        bullRecoveredMs = performance.now() - tBullKill;
        setTimeout(async () => {
          await backupWorker.close();
          resolve();
        }, 50);
      },
      {
        connection: redisConnection,
        concurrency: 1,
        lockDuration: 2000,
        stalledInterval: 500,
      }
    );
  });

  await q.obliterate({ force: true });
  await q.close();

  return {
    pgTransactionHoldKillRecoveryMs: Number(txRecoveredMs.toFixed(1)),
    pgLease2sKillRecoveryMs: Number(leaseRecoveredMs.toFixed(1)),
    redisNaiveLpopAfterCrash: { popped: Boolean(popped), remainingInQueue: naiveRemaining },
    bullmqStalled2sRecoveryMs: Number(bullRecoveredMs.toFixed(1)),
  };
}

async function main() {
  const pool = new pg.Pool(pgConfig);
  const redis = new Redis(redisConnection);
  try {
    await printEnv(pool, redis);

    console.log("\n=== EXP 1: CONCURRENCY & DOUBLE EXECUTION ===");
    const exp1 = await exp1ConcurrencyTrap(pool, redis);
    console.log(JSON.stringify(exp1, null, 2));

    console.log("\n=== EXP 2: THROUGHPUT (1,000 & 5,000 JOBS, 8 WORKERS) ===");
    const exp2 = await exp2Throughput(pool);
    console.log(JSON.stringify(exp2, null, 2));

    console.log("\n=== EXP 3: 200,000 COMPLETED ROWS BLOAT ===");
    const exp3 = await exp3TableBloat(pool);
    console.log(JSON.stringify(exp3, null, 2));

    console.log("\n=== EXP 4: IDLE QUEUE TAX (16 WORKERS, 5s) & PICKUP LATENCY ===");
    const exp4 = await exp4IdleAndLatency(pool, redis);
    console.log(JSON.stringify(exp4, null, 2));

    console.log("\n=== EXP 5: WORKER CRASH RECOVERY (SIGKILL MID-JOB) ===");
    const exp5 = await exp5CrashRecovery(pool, redis);
    console.log(JSON.stringify(exp5, null, 2));
  } finally {
    await redis.quit();
    await pool.end();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
