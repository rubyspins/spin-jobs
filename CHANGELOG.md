# Changelog

## Unreleased

- Partial index `spin_jobs_leases` on `(lease_until, id) WHERE state = 'running'`,
  `UPDATE ... RETURNING` claims on SQLite, single-query `record_failure`, and
  `Queue#claim_batch(limit, lease_ms)` / `Queue#finish_many(jobs)` for bounded batch
  claiming and completion.
- Adaptive polling on SQLite (`min_poll_ms:` backing off up to `poll_ms:`) and
  transactional PostgreSQL `LISTEN`/`NOTIFY` (`spin_jobs_ready`) with `poll_ms` fallback.
- Optional `SpinJobs::Pool` (`require "spin_jobs/pool"`) for bounded multi-worker
  concurrency with a separate database connection per worker.
- Minimum `spin-off` dependency raised to `>= 0.12.0`.

## 0.3.1 (2026-12-25)

- Checked on rubyspins/spinel `7783a8c658`, which has upstream Spinel's latest changes. The code is unchanged.

## 0.3.0 (2026-12-23)

- PostgreSQL, through `Spinoff.postgres`. Workers claim different jobs at the same time there
  (`FOR UPDATE SKIP LOCKED`). Needs spin-off 0.12.0. CI runs the queue on it, on both runtimes.
- SQLite needs spin-off 0.9.0 or later, and SQLite 3.35 (2021) for `RETURNING`.
- Declare the retry delay and cap as Integers in RBS so the shop example builds
  under strict type checking with newer Spinel revisions.

## 0.2.0 (2026-12-21)

- `Worker#drain(limit = 10)` runs up to `limit` due jobs, stopping on `:idle` or `:busy`,
  and returns how many ran.
- `Queue#enqueue_many(handler, keys, payloads, ...)` adds many jobs in a few
  multi-row statements, skipping existing keys, and returns how many it added.
- `Queue#claim` finds the next job with two `LIMIT 1` index seeks instead of sorting every
  due job inside its write transaction. The order is unchanged: by `run_at`, then `id`.
- RBS signatures for the public API in `sig/spin_jobs.rbs`, shipped in the gem. CI
  validates them with `rbs`, and `bin/check` also builds the checks (and the shop example)
  with them under Spinel's `--strict-rbs` and `-DSP_RBS_CHECK`, compared with CRuby byte
  for byte.
- `Queue#claim` hands `Job.new` its id, payload version and attempt as Integers, and
  `Queue#counts` its keys as Strings and counts as Integers, also in native code. Their
  values are unchanged.

## 0.1.0 (2026-12-16)

First release, extracted from the Ruby Spins prototype. Changes from the prototype:

- A busy database no longer stops `Worker#run`. `work_once` returns `:busy`, and a busy
  write after the handler is retried for `settle_ms`, then reported as `:unrecorded`.
- `list` and `info` show only the class of a handler's exception unless `reveal: true`.
- `jobs dismiss ID NOTE` on the Road CLI.
- Optional `correlation_id:` on `Queue#enqueue` (schema v2, automatic idempotent v1 -> v2 upgrade in `SpinJobs.install`), `Job#correlation_id` and `Job#attempt_id`, and optional `on_event:` worker callback.
