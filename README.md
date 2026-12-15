# SpinJobs: durable jobs in the app's SQLite database

A job queue in the app's own SQLite file, through spin-off (v0.8.1 or later), for
CRuby and Spinel native binaries alike. The app enqueues inside its own transaction,
and a separate worker process runs the jobs. `Road::Server#every` stays as it is, for
in-process periodic work; SpinJobs is for work that must survive a crash or a deploy.

```ruby
require "spin_jobs"

SpinJobs.install(db)                     # once: a migration, or every boot (idempotent)
jobs = SpinJobs::Queue.new(db)

db.transaction do                        # the app process only enqueues
  booking = db[:bookings].insert(guest: "Ada")
  jobs.enqueue("booking-#{booking}-confirm", "confirm", booking.to_s, version: 1)
end                                      # rolled back: neither the booking nor the job

# The worker process, with its own connection:
registry = SpinJobs::Registry.new.register("confirm", ConfirmHandler.new)
SpinJobs::Worker.new(SpinJobs::Queue.new(worker_db), registry).run   # until SIGTERM
```

`examples/shop.rb` is the complete version: a booking app and its worker in one binary,
with the operator commands on Road::CLI.

## Interfaces (for task 17 and other callers)

- **The transaction is the caller's.** `Queue.new(db)` takes the app's
  `Spinoff::Database`. `enqueue` is one `INSERT`, so it commits or rolls back with
  whatever transaction the caller has open. SpinJobs never opens a connection of its
  own.
- **`enqueue(key, handler, payload, version: 1, run_at_ms: nil, max_attempts: 5)`**
  returns the job id, or `nil` when a job with `key` already exists. The key is unique
  for good, done jobs included until they are pruned. Build it from what the job is
  about (`"booking-42-confirm"`), so a retried request enqueues nothing new. `payload`
  is a String the handler parses. `version` says how to parse it, so a payload format
  can change while old jobs are still queued. Store ids rather than secrets: payloads
  sit in the database.
- **A handler is any object with `perform(job)`.** `job` has `id`, `key`, `handler`,
  `payload`, `version` and `attempt` (1 on the first run).
  - Returning means done.
  - Raising a `StandardError` fails the attempt; it runs again after a backoff, up to
    `max_attempts`.
  - Raising `SpinJobs::Permanent` fails the job at once.
  - Raising `SpinJobs::RetryLater.new(message, delay_ms)` fails the attempt and waits at
    least `delay_ms` (a provider's retry-after) or the backoff, whichever is longer.
- **Handlers are registered by name.** The stored handler name is looked up in a
  `Registry` the binary builds, never turned into a constant, so a native binary links
  only the handlers it registers. An unknown name fails the attempt and retries, which
  covers a deploy where the new worker is not running yet.

## What "durable" means here

**A claim.** A worker claims one due job in a short `BEGIN IMMEDIATE` transaction:
`state = running`, `attempts + 1`, a fresh lease token, and `lease_until = now +
lease_ms`. The handler runs after that transaction has committed, so the database is
not locked while a handler works. `check.rb` writes with `busy_timeout 0` while a
handler is running.

**Finishing.** Finishing, or recording a failure, needs the current token. If a worker
overruns its lease, another worker can claim the job again. The first worker's `finish`
then returns false (`work_once` reports `:stale`), and its result is not recorded.

**Delivery is at least once, never exactly once.** A handler can run more than once
for the same job:

- the worker died, or was killed at a deploy deadline, after the handler's effect but
  before `finish` (the job is claimed again when its lease expires)
- the handler took longer than `lease_ms`, so another worker claimed the job too
- an operator retried a job whose effect had in fact happened

So handlers must be idempotent. Check for the effect before making it, as the shop's
`INSERT ... ON CONFLICT DO NOTHING` into `confirmations` does. Or pass `job.key` to a
provider that deduplicates on it. Set `lease_ms` well above the slowest handler.

**Retries.** A failed attempt is due again after `Backoff#delay_ms(attempt)`:
1 s, 2 s, 4 s … capped at 5 min by default, with no jitter. After `max_attempts`, the
job is `failed` and stays until an operator retries it. A job whose lease expired on
its last attempt is failed rather than claimed again.

**Time.** Time comes from the queue's clock: `SystemClock` (wall time in ms) or
`ManualClock` in tests. A job enqueued with a future `run_at_ms` is not claimed before
then.

## Operations

```sh
shop jobs counts          # pending / running / done / failed
shop jobs list failed     # payloads redacted: "[redacted 40 bytes]"
shop jobs show 12
shop jobs retry 12        # failed -> pending, attempts reset, due now
shop jobs once            # run at most one due job and print the outcome
shop jobs work            # the worker process; SIGTERM lets the running job finish
```

These come from `SpinJobs::RoadCLI.register(cli, connector, registry)`
(`lib/spin_jobs/road_cli.rb`, optional, Road 0.4.3 or later). Without Road, use
`Queue#counts`, `#list(state)`, `#info(id)`, `#retry_failed(id)`, `#dismiss(id, note)` (a failed
job an operator settled: done, with the note as its last error) and `Worker#work_once`
directly. Only `info(id, reveal: true)` shows a payload. `Queue#prune_done(older_than_ms)`
deletes done jobs; run it from a periodic task.

## Schema

`spin_jobs` holds one row per job. It is indexed on `(state, run_at, id)`, and `key`
is unique. `spin_jobs_schema` holds SpinJobs' own version. The host's `schema_info`
sequence is untouched, so SpinJobs installs beside any migrator. `install` refuses a
database whose SpinJobs schema is newer than the code.

## Checks

From a clean checkout, with Spinel built at the revision Road pins (2cee0d0120):

```sh
SPINEL_ROOT=/path/to/spinel SPINOFF_LIB=/path/to/spinoff/lib ROAD_LIB=/path/to/road/lib bin/check
```

`bin/check` runs `check.rb` on CRuby, compiles it with `spinel --strict-require`, runs
the binary and diffs the outputs. Each run also asserts every expected value itself.
With `ROAD_LIB` set, it does the same for the shop example's transcript
(`examples/transcript.sh`). Most cases run against a manual clock; processes are
ordered with pipes, never with sleeps. The worker case in the transcript waits for the
worker by polling, bounded at 10 s. The check covers:

- install is idempotent and leaves the host's `schema_info` alone; a newer schema is refused
- an enqueue commits with the business write, a rollback leaves neither, and a duplicate key returns nil
- a future job stays dormant until its time; backoff is bounded and attempts run out to failed
- a provider's retry-after is honored when longer than the backoff; an operator can dismiss a failed job
- a manual retry runs the job again; a permanent failure uses one attempt; an unknown handler retries
- an old token can neither finish nor fail a job; an expired lease is claimed again, or failed after its last attempt
- after a worker process exits holding a claim, the job is recovered once its lease expires
- two worker processes share 40 jobs: each job is claimed once and run once
- the app writes with `busy_timeout 0` while a handler runs
- pending work survives a restart; done jobs are pruned
- the shop example: book, retry, fail, inspect, retry by id, and a `jobs work` process stopped by SIGTERM

## Limits

- One job at a time per worker process. Run more processes for more throughput.
  Claims are serialized by SQLite's write lock.
- There is no priority, no unique-while-pending (keys are unique for good), and no
  cron. Use `Road::Server#every`, or a periodic task that enqueues with a dated key.
- A handler that blocks past `lease_ms` is not interrupted. Its job may run twice.
