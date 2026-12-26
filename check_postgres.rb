# SpinJobs on PostgreSQL: the same output on CRuby and as a native binary (bin/check_postgres
# compares the two). It drops and creates its own tables in the database at ARGV[0].
#
#   ruby -I lib -I "$SPINOFF_LIB" check_postgres.rb postgres://localhost/spin_jobs_check
require "spinoff/postgres"
require_relative "lib/spin_jobs"

URL = ARGV.fetch(0)
START = 1_800_000_000_000
$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
end

class LogHandler
  def initialize(db, worker)
    @db = db
    @worker = worker
  end

  def perform(job) = @db.write("INSERT INTO work_log (job_id, worker) VALUES (?, ?)", [job.id, @worker])
end

class FlakyHandler
  def initialize = @succeed = false
  def succeed! = @succeed = true

  def perform(_job)
    raise ArgumentError, "provider said 503" unless @succeed
  end
end

class RejectHandler
  def perform(_job) = raise(SpinJobs::Permanent, "address does not exist")
end

db = Spinoff.postgres(URL)
db.run("DROP TABLE IF EXISTS spin_jobs, spin_jobs_schema, bookings, work_log")
db.run("CREATE TABLE bookings (id BIGSERIAL PRIMARY KEY, guest TEXT NOT NULL)")
db.run("CREATE TABLE work_log (job_id BIGINT NOT NULL, worker TEXT NOT NULL)")
2.times { SpinJobs.install(db) }
clock = SpinJobs::ManualClock.new(START)
jobs = SpinJobs::Queue.new(db, clock)

# With the app's own rows, or not at all.
db.transaction do
  booking = db[:bookings].insert(guest: "Ada")
  jobs.enqueue("booking-#{booking}", "log", "Ada", correlation_id: "req-1")
end
begin
  db.transaction do
    db[:bookings].insert(guest: "Bob")
    jobs.enqueue("booking-bob", "log", "Bob")
    raise ArgumentError, "roll back"
  end
rescue ArgumentError
end
check("a rollback leaves neither", "#{db[:bookings].count} booking, #{jobs.counts["pending"]} job", "1 booking, 1 job")
check("a duplicate key", jobs.enqueue("booking-1", "log", "again").inspect, "nil")
check("many at once, one of them there", jobs.enqueue_many("log", Array.new(70) { |i| "booking-#{i + 1}" }, Array.new(70, "x")), 69)

# A worker passes over the job another is claiming, without waiting for it.
other = Spinoff.postgres(URL)
rival = SpinJobs::Queue.new(other, clock)
db.transaction do
  mine = jobs.claim(1000)
  theirs = rival.claim(1000)
  check("claimed", "#{mine.key} #{mine.correlation_id}", "booking-1 req-1")
  check("passed over", theirs.key, "booking-2")
  check("finished", "#{jobs.finish(mine)} #{rival.finish(theirs)}", "true true")
end
other.close
jobs.prune_done(-1)

# Two worker processes empty one queue: every job once.
jobs.enqueue_many("log", Array.new(400) { |i| "bulk-#{i}" }, Array.new(400, "x"))
total = jobs.counts["pending"]
db.close
gate, open_gate = IO.pipe
pids = %w[a b].map do |name|
  fork do
    open_gate.close
    mine = Spinoff.postgres(URL)
    queue = SpinJobs::Queue.new(mine, SpinJobs::ManualClock.new(START))
    worker = SpinJobs::Worker.new(queue, SpinJobs::Registry.new.register("log", LogHandler.new(mine, name)))
    gate.read
    until worker.work_once == :idle
    end
    mine.close
    exit!(0)
  end
end
gate.close
sleep 0.3
open_gate.close
check("workers ended well", pids.map { |pid| Process.wait2(pid)[1].success? }.all?, true)
db = Spinoff.postgres(URL)
jobs = SpinJobs::Queue.new(db, clock)
check("each job ran once", db.single_value("SELECT count(DISTINCT job_id) FROM work_log", []).to_i, total)
check("and no job twice", db.single_value("SELECT count(*) FROM work_log", []).to_i, total)
check("both worked", db.single_value("SELECT count(DISTINCT worker) FROM work_log", []).to_i, 2)
check("counts", jobs.counts.map { |state, count| "#{state}=#{count}" }.join(" "), "pending=0 running=0 done=#{total} failed=0")
check("pruned", jobs.prune_done(-1), total)

# Retries wait for the backoff; a permanent failure does not retry; an operator can.
flaky = FlakyHandler.new
registry = SpinJobs::Registry.new.register("flaky", flaky).register("reject", RejectHandler.new).register("log", LogHandler.new(db, "c"))
worker = SpinJobs::Worker.new(jobs, registry)
id = jobs.enqueue("flaky", "flaky", "secret", max_attempts: 3)
first = worker.work_once
check("a failed attempt", "#{first} then #{worker.work_once}", "retry then idle")
check("what operators see", jobs.info(id).to_s.sub("##{id} ", ""), "flaky flaky pending attempts=1/3 run_at=#{START + 1000} error=ArgumentError payload=[redacted 6 bytes]")
clock.advance(1000)
flaky.succeed!
check("after the backoff", worker.work_once, :done)
bad = jobs.enqueue("bad", "reject", "x")
check("a permanent failure", "#{worker.work_once} #{jobs.list("failed").length}", "failed 1")
check("an operator's retry", "#{jobs.retry_failed(bad)} #{jobs.info(bad).state}", "true pending")
check("fails again, dismissed", "#{worker.work_once} #{jobs.dismiss(bad, "checked")}", "failed true")

# A worker that died: its lease runs out, another takes the job, and the first is too late.
jobs.enqueue("lost", "log", "x")
dead = jobs.claim(500)
check("leased", worker.work_once, :idle)
clock.advance(501)
again = jobs.claim(500)
check("taken over", "#{again.key} attempt #{again.attempt}", "lost attempt 2")
check("the late finish is refused", "#{jobs.finish(dead)} #{jobs.finish(again)}", "false true")

jobs.enqueue_many("log", Array.new(12) { |i| "drain-#{i}" }, Array.new(12, "x"))
check("drain stops at its limit, then when idle", "#{worker.drain(10)} #{worker.drain(10)}", "10 2")

jobs.enqueue_many("log", Array.new(5) { |i| "batch-#{i}" }, Array.new(5, "x"))
batch = jobs.claim_batch(3, 1000)
check("pg claim_batch count", batch.length, 3)
check("pg finish_many", jobs.finish_many(batch).all?, true)
rest = jobs.claim_batch(5, 1000)
check("pg claim_batch remainder", rest.length, 2)
check("pg finish_many remainder", jobs.finish_many(rest).all?, true)

# LISTEN/NOTIFY wakes an idle worker much faster than poll_ms (and rollback sends nothing).
before_done = jobs.counts["done"]
notify_pid = fork do
  wdb = Spinoff.postgres(URL)
  wq = SpinJobs::Queue.new(wdb, SpinJobs::ManualClock.new(START + 10_000))
  wreg = SpinJobs::Registry.new.register("log", LogHandler.new(wdb, "notify"))
  w = SpinJobs::Worker.new(wq, wreg, poll_ms: 5000)
  w.run(trap_term: true)
  wdb.close
  exit!(0)
end
sleep 0.25
t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
# Rolled-back enqueue must not leave a job
begin
  db.transaction do
    jobs.enqueue("notify-rb", "log", "nope")
    raise ArgumentError, "rollback"
  end
rescue ArgumentError
end
# Committed enqueue wakes the worker immediately
jobs.enqueue("notify-ok", "log", "yes")
woke_fast = false
40.times do
  if jobs.counts["done"] == before_done + 1
    woke_fast = true
    break
  end
  sleep 0.025
end
wake_elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
Process.kill("TERM", notify_pid)
Process.wait2(notify_pid)
check("pg notify wakes idle worker under 1s (poll_ms=5000)", woke_fast && wake_elapsed < 1.0, true)
check("pg notify ignored rolled-back job", jobs.counts["pending"], 0)

db.run("DROP TABLE spin_jobs, spin_jobs_schema, bookings, work_log")
db.close
puts $failures.zero? ? "all checks passed" : "#{$failures} checks failed"
exit($failures.zero? ? 0 : 1)
