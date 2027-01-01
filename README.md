# SpinJobs

Durable background jobs in your app's own SQLite or PostgreSQL database, through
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
SpinJobs::Worker.new(SpinJobs::Queue.new(worker_db), registry).run   # until SIGTERM or Ctrl-C
```

`db` is a `Spinoff.sqlite` connection, or a `Spinoff.postgres` one with spin-off 0.12.0 or later.

On PostgreSQL a new job wakes an idle worker at once, through `LISTEN`/`NOTIFY`. Pass `notify: false` to
`SpinJobs::Queue.new` to poll instead, for example behind a pooler that doesn't keep a session. On SQLite an idle worker
looks again after 10 ms, then ever later up to `poll_ms` (default 1000). Delayed jobs and retries are always found by
polling.

Inside a periodic supervisor pass (such as `Road::Server#every`), `worker.drain(10)` runs
up to that many due jobs, stops on `:idle` or `:busy`, and returns how many ran.

To add many jobs at once, such as one per recipient, `jobs.enqueue_many("push", keys,
payloads)` takes the same options as `enqueue`, inserts the jobs in a few statements and
returns how many were new.

A handler is any object with `perform(job)`. Returning means done. Raising fails the
attempt, which runs again after a backoff (1 s, 2 s, 4 s … up to 5 min), up to
`max_attempts` (default 5). Raise `SpinJobs::Permanent` to fail the job at once, or
`SpinJobs::RetryLater.new(message, delay_ms)` to wait at least `delay_ms`.

A handler that can take longer than `lease_ms` says now and then that it is still at work:

```ruby
def perform(job)
  rows.each_slice(500) do |slice|
    return unless job.keep_alive   # another worker has the job now: leave it to that one
    import(slice)
  end
end
```

Each call keeps the job for another `lease_ms`. Call it outside a transaction.

[`examples/plain.rb`](examples/plain.rb) is a complete script.
[`examples/shop.rb`](examples/shop.rb) is a booking app and its worker in one binary,
with operator commands on [Spin Road](https://github.com/rubyspins/spin-road)'s CLI.
[`examples/recurring.rb`](examples/recurring.rb) enqueues a job every so many milliseconds:
copy it into your app and call `tick` from any number of processes. Each slot is enqueued
at most once, and downtime is made up with one job. It is tested on SQLite.

## Guarantees

- **The job commits with your data.** `enqueue` is one `INSERT` on your connection.
  SpinJobs never opens a connection of its own.
- **Keys deduplicate.** `enqueue` returns `nil` when a job with that key exists, so a
  retried request queues nothing new.
- **The database is not locked while a handler runs.** A worker claims a job in a short
  transaction with a lease, runs the handler outside it, then finishes with the claim's
  token. A stale token cannot finish or fail a job. SQLite and PostgreSQL can use
  the queue index to find the next pending job or expired lease in due order without
  sorting the backlog. PostgreSQL workers skip rows another worker has locked.
- **A busy database does not stop the worker.** A busy claim is polled again. A busy
  write after the handler is retried for `settle_ms` (default 30 s), and the handler is
  never run again in place.
- **Delivery is at least once.** A handler runs again if its worker died before
  finishing, or if it went longer than `lease_ms` (default 60 s) without `job.keep_alive`.
  Make handlers idempotent, and set `lease_ms` well above the longest time between two calls.
- **Operators don't see private data by default.** `list` and `info` redact payloads and
  show only the class of a handler's exception. `reveal: true` shows both.

## Limits

- One job at a time per worker process. Run more processes for more throughput.
- Leases are extended only when a handler asks. One that overruns its lease is not interrupted and may run twice.
- A key stays unique until `prune_done` deletes its done job. After that the same key
  can be enqueued again.
- SpinJobs supports SQLite and PostgreSQL. Priorities, cron and threaded workers are outside its scope.

## Operating

`Queue#counts`, `#list(state)`, `#info(id)`, `#retry_failed(id)`, `#dismiss(id, note)`
and `#prune_done(older_than_ms)`. `list` answers 50 jobs: for the next ones, pass the last one's
`cursor`, as in `list("failed", after: jobs.last.cursor)`. It is safe in a URL. With Road, `require "spin_jobs/road_cli"` and
`SpinJobs::RoadCLI.register(cli, connector, registry)` add `jobs work`, `once`, `counts`,
`list`, `show`, `retry` and `dismiss`.

For a web dashboard, mount [SpinDash](https://github.com/rubyspins/spin-dash) behind
your Road app's login to inspect jobs and retry or dismiss failures.

### Correlation IDs

`enqueue(..., correlation_id: request_id)` stores an optional ID (1–128 bytes of
`[A-Za-z0-9._:-]`) apart from the payload and key. Jobs keep it across retries;
`Job#attempt_id` (`"id:attempt"`) tells attempts apart. `Worker.new(..., on_event: ->(event, job, kind) {})`
reports `start`, `done`, `retry`, `failed`, `stale` and `unrecorded`, never payloads or messages.

The tables are `spin_jobs` and `spin_jobs_schema`. Your own `schema_info` is untouched.
`SpinJobs.install` upgrades schema 1 to 2 in place by adding a nullable `correlation_id`
column. To go back, restore a backup, or with no new worker running (SQLite 3.35+):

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

## Type signatures

The gem ships RBS signatures for its public API in `sig/spin_jobs.rbs`: `SpinJobs.install`,
`Queue`, `Job`, `Info`, `Registry`, `Worker`, `Backoff`, the two clocks, the errors and
`RoadCLI.register`. Editors and type checkers that read RBS pick them up from the
installed gem, and `rbs -I sig validate` checks them.

Spinel can take them too (`--rbs`). It trusts a signature and emits native code from it,
so `--strict-rbs` is worth passing with it: it refuses a build where the code contradicts
or silently drops a signature.

```sh
spinel --strict-require --rbs "$(lib spin-jobs)/sig" --strict-rbs \
  -I "$(lib spin-jobs)/lib" -I "$(lib spin-off)/lib" app.rb -o app
```

With `--rbs`, a call that passes a statically wrong type is a compile error instead of an
error at run time. Under `--strict-rbs` that includes a value read from the database and
passed on as it is, such as `queue.info(db.single_value(sql, []))`: its type is known
only at run time, so convert it first (`.to_i`). `Queue#counts` is typed as a Hash with
untyped keys and values, the form Spinel builds for it.

The database is typed by the methods SpinJobs calls on it (`SpinJobs::_Database`), and
handlers, clocks and `on_event:` by theirs, so a connection of your own kind works too. Keep
`sig/` in step with the code: a wrong signature is a wrong native program.

## Tested with

CRuby 3.4, 4.0 and 4.1, and native builds on macOS arm64 and Ubuntu 24.04 amd64, on SQLite and on
PostgreSQL 16 (`bin/check_postgres`). [CI](.github/workflows/ci.yml) names the revisions of Spinel, spin-off and Road.

```sh
SPINEL_ROOT=… SPINOFF_SRC=… ROAD_SRC=… bin/verify
```

`bin/verify` runs `bin/check` (every check on CRuby and natively twice, without signatures
and with `sig/` under `--strict-rbs` and `-DSP_RBS_CHECK`, outputs compared byte for
byte), then installs the built gems in an empty `GEM_HOME`, checks the gem ships `sig/`,
and runs the examples from there on CRuby and natively, without signatures and with the
gem's own.

`rdoc --server` previews the API reference at http://localhost:4000 (RDoc 8.1 or later). The released one is at https://rubyspins.org/api/spin-jobs/.

## Licence

MIT
