# SpinJobs

Durable background jobs in your app's own SQLite database, through
[spin-off](https://github.com/rubyspins/spinoff). The same code runs on CRuby and compiles
to a native binary with [Spinel](https://github.com/matz/spinel).

The app enqueues inside its own transaction, and a separate worker process runs the jobs.

```ruby
# Gemfile: gem "spin-jobs"
require "spin_jobs"

SpinJobs.install(db)                     # idempotent: from a migration or at boot
jobs = SpinJobs::Queue.new(db)

db.transaction do
  booking = db[:bookings].insert(guest: "Ada")
  jobs.enqueue("booking-#{booking}-confirm", "confirm", booking.to_s)
end                                      # a rollback leaves neither

# The worker process, with its own connection:
registry = SpinJobs::Registry.new.register("confirm", ConfirmHandler.new)
SpinJobs::Worker.new(SpinJobs::Queue.new(worker_db), registry).run   # until SIGTERM
```

A handler is any object with `perform(job)`. Returning means done. Raising fails the
attempt, which runs again after a backoff (1 s, 2 s, 4 s … up to 5 min), up to
`max_attempts` (default 5). Raise `SpinJobs::Permanent` to fail the job at once, or
`SpinJobs::RetryLater.new(message, delay_ms)` to wait at least `delay_ms`.

[`examples/plain.rb`](examples/plain.rb) is a complete script.
[`examples/shop.rb`](examples/shop.rb) is a booking app and its worker in one binary,
with operator commands on [Spin Road](https://github.com/rubyspins/spin-road)'s CLI.

## Guarantees

- **The job commits with your data.** `enqueue` is one `INSERT` on your connection.
  SpinJobs never opens a connection of its own.
- **Keys deduplicate.** `enqueue` returns `nil` when a job with that key exists, so a
  retried request queues nothing new.
- **The database is not locked while a handler runs.** A worker claims a job in a short
  transaction with a lease, runs the handler outside it, then finishes with the claim's
  token. A stale token cannot finish or fail a job.
- **A busy database does not stop the worker.** A busy claim is polled again. A busy
  write after the handler is retried for `settle_ms` (default 30 s), and the handler is
  never run again in place.
- **Delivery is at least once.** A handler runs again if its worker died before
  finishing, or if it ran longer than `lease_ms` (default 60 s). Make handlers
  idempotent, and set `lease_ms` well above the slowest one.
- **Operators don't see private data by default.** `list` and `info` redact payloads and
  show only the class of a handler's exception. `reveal: true` shows both.

## Limits

- One job at a time per worker process. Run more processes for more throughput.
- No heartbeat: a handler that overruns its lease is not interrupted and may run twice.
- A key stays unique until `prune_done` deletes its done job. After that the same key
  can be enqueued again.
- No priorities, cron, threads, dashboard or databases other than SQLite.

## Operating

`Queue#counts`, `#list(state)`, `#info(id)`, `#retry_failed(id)`, `#dismiss(id, note)`
and `#prune_done(older_than_ms)`. With Road, `require "spin_jobs/road_cli"` and
`SpinJobs::RoadCLI.register(cli, connector, registry)` add `jobs work`, `once`, `counts`,
`list`, `show`, `retry` and `dismiss`.

### Correlation metadata and schema upgrades

Pass an optional `correlation_id:` to `Queue#enqueue` (1..128 safe ASCII bytes of
`[A-Za-z0-9._:-]`, for example a Road `request_id`). It is stored independently of `payload`
and the deduplication `key`, stays unchanged across retries and stale-lease recoveries, and
is exposed on `Job#correlation_id` and `Info#correlation_id` while `Job#attempt_id`
(`"#{job.id}:#{job.attempt}"`) distinguishes each attempt. Pass `on_event: ->(event, job, detail) { ... }`
to `Worker.new` (or `RoadCLI.register`) to emit lifecycle events (`start`, `done`, `retry`,
`failed`, `stale`, `unrecorded`) with non-sensitive error kinds.

The tables are `spin_jobs` and `spin_jobs_schema`. Your own `schema_info` is untouched.
`SpinJobs.install(db)` is idempotent and upgrades schema v1 to v2 in place by adding the
nullable `correlation_id TEXT` column without rewriting existing rows or legacy payloads
(existing queued jobs read `correlation_id == nil`). To roll back to a v1 binary, restore
the pre-upgrade SQLite backup or (on SQLite 3.35+ when no v2 worker is running) run:

```sql
ALTER TABLE spin_jobs DROP COLUMN correlation_id;
DELETE FROM spin_jobs_schema WHERE version > 1;
```

## Native builds

Point Spinel at the installed gems:

```sh
lib() { ruby -e "print Gem::Specification.find_by_name('$1').full_gem_path"; }
spinel --strict-require -I "$(lib spin-jobs)/lib" -I "$(lib spin-off)/lib" app.rb -o app
```

## Tested with

CRuby 3.3, 3.4 and 4.0. Native on macOS 15 arm64 and Ubuntu 24.04 amd64 with Spinel
[`2cee0d0120`](https://github.com/rubyspins/spinel/commit/2cee0d0120746651d799d2841bee69864037b041)
(the revision Spin Road pins), spin-off 0.8.4 and Spin Road 0.7.0.

```sh
SPINEL_ROOT=… SPINOFF_SRC=… ROAD_SRC=… bin/verify
```

`bin/verify` runs `bin/check` (every check on CRuby and native, outputs compared byte for
byte), then installs the built gems in an empty `GEM_HOME` and runs the examples from
there both ways.

## Licence

MIT
