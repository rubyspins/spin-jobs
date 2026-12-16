# Changelog

## 0.1.0 (2026-12-16)

First release, extracted from the Ruby Spins prototype. Changes from the prototype:

- A busy database no longer stops `Worker#run`. `work_once` returns `:busy`, and a busy
  write after the handler is retried for `settle_ms`, then reported as `:unrecorded`.
- `list` and `info` show only the class of a handler's exception unless `reveal: true`.
- `jobs dismiss ID NOTE` on the Road CLI.
- Optional `correlation_id:` on `Queue#enqueue` (schema v2, automatic idempotent v1 -> v2 upgrade in `SpinJobs.install`), `Job#correlation_id` and `Job#attempt_id`, and optional `on_event:` worker callback.
