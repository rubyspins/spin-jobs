# Changelog

## Unreleased

- `job.keep_alive` lets a handler work longer than `lease_ms`: it keeps the job for another `lease_ms`, and answers false when another
  worker has taken it. `Queue#keep_alive(job, lease_ms)` is the same for your own worker.
- `Queue#list` has pages: `list(state, after: cursor)`, with the `cursor` of the last job you have.
- No database migration is needed.

## 0.4.3 (2026-12-31)

- The gem's files have no `# frozen_string_literal: true`: run Ruby with `--enable-frozen-string-literal` to freeze string literals, as Spinel does.

## 0.4.2 (2026-12-30)

- PostgreSQL claims can read pending jobs and expired leases from the queue index in due order, avoiding a sort of the
  waiting backlog. No database migration is needed.

## 0.4.1 (2026-12-30)

- On PostgreSQL a new job wakes an idle worker at once (`LISTEN`/`NOTIFY`), instead of at its next check up to `poll_ms`
  later. `SpinJobs::Queue.new(db, notify: false)` turns it off.
- On SQLite a worker looks again 10 ms after a job, then 20, 40 and so on up to `poll_ms`, instead of always waiting
  `poll_ms`.

## 0.4.0 (2026-12-29)

- Needs Ruby 3.4 or later. Ruby 3.2 has reached the end of its life, and 3.3 does in March 2027.
- `SpinJobs.install` is safe when several processes boot at once on a new PostgreSQL database. One of them could fail
  with a unique violation.

## 0.3.4 (2026-12-29)

- String literals are frozen in every file on CRuby too, as they always are on Spinel.
- Ctrl-C stops a worker like SIGTERM: it finishes the job it is on. A second Ctrl-C quits at once.
- Checked on rubyspins/spinel `d0ddee02ac`, the revision Road 0.17.1 pins.

## 0.3.3 (2026-12-28)

- The code is formatted with [spin-lint](https://github.com/rubyspins/spin-lint). The gem's behavior does not change.

## 0.3.2 (2026-12-27)

- `require "spin_jobs/road_cli"` works in apps built with `spin build`.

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
