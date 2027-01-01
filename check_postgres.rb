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
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{" (expected #{expected})" unless ok}"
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

def drop_tables
  db = Spinoff.postgres(URL)
  db.run("DROP TABLE IF EXISTS spin_jobs, spin_jobs_schema, bookings, work_log")
  db.close
end

def install_when_told(start)
  db = Spinoff.postgres(URL)
  start.read(1)
  SpinJobs.install(db)
  db.close
  exit!(0)
end

# Two processes boot at once on a database without the tables. How many of them succeed.
def boot_two
  drop_tables
  start, told = IO.pipe
  pids = Array.new(2) { fork { install_when_told(start) } }
  sleep 0.05 # both connect first
  told.write("gg")
  told.close
  pids.count { |pid| Process.wait2(pid)[1].success? }
end

drop_tables
installed = 0
20.times { installed += boot_two }
check("installs at the same time", installed, 40)

drop_tables
db = Spinoff.postgres(URL)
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
check("what operators see", jobs.info(id).to_s.sub("##{id} ", ""),
  "flaky flaky pending attempts=1/3 run_at=#{START + 1000} error=ArgumentError payload=[redacted 6 bytes]")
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

# A long handler extends its lease, and can't once another worker has the job.
jobs.enqueue("long", "log", "x")
long = jobs.claim(500)
clock.advance(400)
check("extended", long.keep_alive, true)
clock.advance(400)
check("so it is not taken", jobs.claim(500).nil?, true)
clock.advance(101)
taken = jobs.claim(500)
check("taken over after that", "#{taken.key} #{long.keep_alive} #{taken.keep_alive} #{jobs.finish(taken)}", "long false true true")

# Pages, with due times that repeat.
6.times { |i| jobs.enqueue("page-#{i}", "log", "x", run_at_ms: START + 9_000_000 + (i % 2)) }
all = jobs.list("pending", 100).map(&:key)
paged = jobs.list("pending", 4)
paged += jobs.list("pending", 4, after: paged.last.cursor)
check("two pages are the list", paged.map(&:key).join(","), all.join(","))
db.run("DELETE FROM spin_jobs WHERE key LIKE 'page-%'")

# Hold the first claim open while a second connection claims across both states.
jobs.enqueue("expired-tie", "log", "x", run_at_ms: START)
jobs.claim(100)
jobs.enqueue("pending-first", "log", "x", run_at_ms: START - 1)
jobs.enqueue("pending-tie", "log", "x", run_at_ms: START)
clock.advance(100)
other = Spinoff.postgres(URL)
rival = SpinJobs::Queue.new(other, clock)
db.transaction do
  first = jobs.claim(500)
  second = rival.claim(500)
  third = rival.claim(500)
  check("mixed claims by run_at, then id", "#{first&.key},#{second&.key},#{third&.key}", "pending-first,expired-tie,pending-tie")
  check("neither worker can claim a leased or locked job", rival.claim(500).nil?, true)
  jobs.finish(first) unless first.nil?
  rival.finish(second) unless second.nil?
  rival.finish(third) unless third.nil?
end
other.close

jobs.enqueue_many("log", Array.new(12) { |i| "drain-#{i}" }, Array.new(12, "x"))
check("drain stops at its limit, then when idle", "#{worker.drain(10)} #{worker.drain(10)}", "10 2")

# How long the block takes, in milliseconds.
def time_ms
  start = Process.clock_gettime(Process::CLOCK_MONOTONIC, :millisecond)
  yield
  Process.clock_gettime(Process::CLOCK_MONOTONIC, :millisecond) - start
end

def idle_worker
  fork do
    worker_db = Spinoff.postgres(URL)
    registry = SpinJobs::Registry.new.register("log", LogHandler.new(worker_db, "woken"))
    SpinJobs::Worker.new(SpinJobs::Queue.new(worker_db, SpinJobs::ManualClock.new(START + 10_000)), registry, poll_ms: 5000).run
    worker_db.close
    exit!(0)
  end
end

def stop_worker(pid)
  Process.kill("TERM", pid)
  Process.wait(pid)
end

def at_once(took) = took < 500 ? "at once" : "late"

# An idle worker is woken by a new job. Without that it would look again after a second or more.
def woken_after(db, jobs, key)
  before = jobs.counts["done"]
  pid = idle_worker
  sleep 1.5
  took = time_ms do
    db.transaction { yield key }
    sleep 0.01 until jobs.counts["done"] > before || Process.clock_gettime(Process::CLOCK_MONOTONIC) > DEADLINE
  end
  "#{at_once(took)}, stops #{at_once(time_ms { stop_worker(pid) })}"
end

DEADLINE = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30
never = -> { false }
check("a new job wakes a worker", woken_after(db, jobs, "wake-1") { |key| jobs.enqueue(key, "log", "x") }, "at once, stops at once")
check("so does a batch", woken_after(db, jobs, "wake-2") { |key| jobs.enqueue_many("log", [key], ["x"]) }, "at once, stops at once")

took = time_ms { check("nothing new", jobs.wait_for_work(200, never), false) }
check("waits its time", took >= 200 && took < 1000, true)
took = time_ms { check("told to stop", jobs.wait_for_work(5000, -> { true }), false) }
check("without waiting", took < 1000, true)
quiet = SpinJobs::Queue.new(db, clock, notify: false)
check("notify: false", "#{quiet.notify?} #{jobs.notify?}", "false true")
quiet.enqueue("unannounced", "log", "x")
took = time_ms { check("a job from before it listened", jobs.wait_for_work(5000, never), true) }
check("is found soon", took < 1000, true)
check("and runs", worker.work_once, :done)

jobs.enqueue_many("log", Array.new(10_000) { |i| "plan-#{i}" }, Array.new(10_000, "x"))
db.write("UPDATE spin_jobs SET state = 'running', lease_until = ? WHERE state = 'pending' AND id % 2 = 0", [START])
db.run("ANALYZE spin_jobs")
db.run("SET plan_cache_mode = force_generic_plan")
db.run("PREPARE spin_jobs_claim AS #{SpinJobs::Queue::CLAIM_SKIPPING}")
seeks = 0
sorts = 0
db.each_values("EXPLAIN EXECUTE spin_jobs_claim ('plan', #{START + 1500}, #{START + 1000}, #{START + 1000}, #{START + 1000})", []) do |r|
  line = r[0].to_s
  seeks += 1 if line.include?("Scan using spin_jobs_due")
  sorts += 1 if line.include?("Sort  (")
end
check("generic claim plan uses two index scans without a sort", "seeks=#{seeks} sorts=#{sorts}", "seeks=2 sorts=0")

db.run("DROP TABLE spin_jobs, spin_jobs_schema, bookings, work_log")
db.close
puts $failures.zero? ? "all checks passed" : "#{$failures} checks failed"
exit($failures.zero? ? 0 : 1)
