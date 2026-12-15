# Changelog

## 0.1.0 (unreleased)

First release, extracted from the Ruby Spins prototype. Changes from the prototype:

- A busy database no longer stops `Worker#run`. `work_once` returns `:busy`, and a busy
  write after the handler is retried for `settle_ms`, then reported as `:unrecorded`.
- `list` and `info` show only the class of a handler's exception unless `reveal: true`.
- `jobs dismiss ID NOTE` on the Road CLI.
