# PostgreSQL (`SKIP LOCKED`) vs Redis (`BullMQ`) Job Queue Verification

Reproducible Docker Compose verification comparing a PostgreSQL-backed job queue (`FOR UPDATE SKIP LOCKED`, partial index, `LISTEN/NOTIFY`, and lease recovery) against Redis + BullMQ in Node.js 22.

## What Is Measured

1. **Concurrency & Duplicate Execution (`exp1`)**: 8 concurrent workers processing 300 jobs — naive `SELECT` + `UPDATE` vs PostgreSQL `FOR UPDATE SKIP LOCKED` vs BullMQ.
2. **Enqueue & Drain Throughput (`exp2`)**: 1,000 and 5,000 jobs processed by 8 concurrent workers.
3. **Completed-Row Bloat (`exp3`)**: 500 pending jobs behind 200,000 completed rows comparing no index, full index `(status, run_at, id)`, and partial index `WHERE status = 'pending'`.
4. **Idle Queue Polling Tax & Wakeup Latency (`exp4`)**: 16 idle workers over 5 seconds comparing 50ms polling, `LISTEN/NOTIFY`, and BullMQ.
5. **Worker Crash Recovery (`exp5`)**: Sending `SIGKILL` mid-job across PostgreSQL open transaction, PostgreSQL 2s `locked_until` lease, naive Redis `LPOP`, and BullMQ 2s `lockDuration`.

## Run Inside Isolated Docker Compose

All runtime containers run on an `internal: true` bridge network with no host ports exposed.

```bash
# 1. Install dependencies inside a disposable Node 22 container (--ignore-scripts)
docker run --rm --cap-drop=ALL --security-opt=no-new-privileges \
  -v "$PWD:/work" -w /work \
  node:22-slim npm install --ignore-scripts

# 2. Run the air-gapped benchmark and tear down containers and volumes
docker compose up --abort-on-container-exit --exit-code-from bench
docker compose down -v
```

## License

MIT
