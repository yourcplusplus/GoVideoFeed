# Benchmark harness (HANDOFF §7)

Fixed dataset: 100 users / 1000 videos / 20 follows per user.
Login is not used: the seed tool writes JWTs directly into `accounts.token`.

## Prerequisites

```bash
cd ~/projects/feed-quality
sg docker -c 'docker compose up -d mysql redis rabbitmq'
cd backend
export JWT_SECRET=feedsystem-dev-secret-key      # must match the API process
CONFIG_PATH=configs/config.compose-local.yaml go run ./cmd
```

k6 is installed at `~/.local/bin/k6` (v1.8.3).

## Build the dataset

```bash
cd backend
export JWT_SECRET=feedsystem-dev-secret-key
go run ./bench/seed -reset
cat bench/dataset.sha256
```

`-reset` truncates the benchmark tables. TTLs in the report only compare runs
with the same `dataset.sha256`.

## Refresh tokens

JWTs expire after 15 minutes. Before a new measurement batch:

```bash
JWT_SECRET=feedsystem-dev-secret-key go run ./bench/seed -tokens-only
```

## Run scenarios

```bash
cd backend/bench
./run.sh s1_latest_cold   cold <label>
./run.sh s2_latest_hot    hot  <label>
./run.sh s3_following     hot  <label>
./run.sh s3_following     cold <label>
./run.sh s4_popularity    hot  <label>
./run.sh s5_visibility    cold <label>
./run.sh s7_pagination    cold <label>
```

- `cold` = `FLUSHALL` before the run; `hot` = 10s warm-up with the same script.
- DB QPS is `SHOW GLOBAL STATUS LIKE 'Questions'` delta divided by wall time.
- Raw summary JSON goes to `bench/raw/<label>-<scenario>-<mode>-<timestamp>.json`.
- `s5_visibility` prints one JSON line per track with `visible_ms`; `p95` is the
  acceptance metric. It publishes with author `follower+7`, which the seed makes
  a followed vlogger.
- `s7_pagination` checks 100 pages x limit 10 = 1000 unique videos, no duplicates.

## Baseline comparison

Keep the 24h-TTL baseline build in a separate worktree and point it at the same
database/Redis:

```bash
cd ~/projects/feed-quality
git worktree add ~/projects/feed-quality-baseline 01972a0
cd ~/projects/feed-quality-baseline/backend
CONFIG_PATH=configs/config.compose-local.yaml JWT_SECRET=feedsystem-dev-secret-key go run ./cmd
```

Stop the modified API first: both bind `:8080`. Run baseline scenarios, then
restart the modified build and repeat with the same dataset hash and tokens.
