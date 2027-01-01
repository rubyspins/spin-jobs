# Deterministic checks for SpinJobs, the same on CRuby and as a native binary
# (bin/check compares the two). A manual clock drives time; processes are ordered with
# pipes, never with sleeps guessed long enough. Every expected value is asserted here,
# so a wrong result fails on its own runtime too.
#
#   ruby -I "$SPINOFF_LIB" check.rb build/check-ruby
require_relative "lib/spin_jobs"

$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{" (expected #{expected})" unless ok}"
end

DIR = ARGV.length > 0 ? ARGV[0] : "build/check"
Dir.mkdir(DIR) unless Dir.exist?(DIR)
START = 1_800_000_000_000

def fresh(name)
  path = "#{DIR}/#{name}.sqlite3"
  [path, "#{path}-wal", "#{path}-shm"].each { |f| File.delete(f) if File.exist?(f) }
  path
end

def connect(path) = Spinoff.sqlite(path, journal_mode: "wal", synchronous: "normal", foreign_keys: true, busy_timeout: 2000)

def setup(path)
  db = connect(path)
  db.run("CREATE TABLE IF NOT EXISTS bookings (id INTEGER PRIMARY KEY, guest TEXT NOT NULL)")
  db.run("CREATE TABLE IF NOT EXISTS work_log (job_id INTEGER NOT NULL, worker TEXT NOT NULL)")
  SpinJobs.install(db)
  db
end

class Rollback < StandardError; end

# Records each job it runs in work_log, on the worker's own connection.
class LogHandler
  def initialize(db, worker)
    @db = db
    @worker = worker
  end

  def perform(job) = @db.write("INSERT INTO work_log (job_id, worker) VALUES (?, ?)", [job.id, @worker])
end

# Fails until told to succeed.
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

class LeakyHandler
  def perform(_job) = raise(ArgumentError, "failed for ada@example.test")
end

# Tells the parent it started, then waits for the parent's go-ahead.
class SlowHandler
  def initialize(started, go)
    @started = started
    @go = go
  end

  def perform(_job)
    @started.write("s")
    @started.flush
    @go.read(1)
  end
end

def schema_and_enqueue
  path = fresh("basics")
  db = connect(path)
  db.run("CREATE TABLE schema_info (version INTEGER NOT NULL)")
  db.run("INSERT INTO schema_info (version) VALUES (7)")
  SpinJobs.install(db)
  SpinJobs.install(db)
  check "install twice, own schema version", db.single_value("SELECT max(version) FROM spin_jobs_schema", []), SpinJobs::SCHEMA_VERSION
  check "host schema_info untouched", db.single_value("SELECT version FROM schema_info", []), 7
  db.run("CREATE TABLE bookings (id INTEGER PRIMARY KEY, guest TEXT NOT NULL)")
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))

  id = nil
  db.transaction do
    db.write("INSERT INTO bookings (guest) VALUES (?)", ["Ada"])
    id = q.enqueue("booking-1-confirm", "confirm", "{\"booking\":1,\"email\":\"ada@example.test\"}")
  end
  check "enqueue with the business write", "id=#{id} bookings=#{db[:bookings].count} pending=#{q.counts["pending"]}", "id=1 bookings=1 pending=1"
  check "duplicate key", q.enqueue("booking-1-confirm", "confirm", "{}").inspect, "nil"

  begin
    db.transaction do
      db.write("INSERT INTO bookings (guest) VALUES (?)", ["Bob"])
      q.enqueue("booking-2-confirm", "confirm", "{}")
      raise Rollback, "card declined"
    end
  rescue Rollback
    nil
  end
  check "producer rollback leaves neither", "bookings=#{db[:bookings].count} jobs=#{db[:spin_jobs].count}", "bookings=1 jobs=1"

  info = q.info(id)
  check "inspect redacts the payload", info.to_s,
    "#1 booking-1-confirm confirm pending attempts=0/5 run_at=#{START} error=- payload=[redacted 40 bytes]"
  check "inspect can reveal it", q.info(id, reveal: true).payload.include?("ada@example.test"), true
  db.close
end

def dormant_and_retries
  path = fresh("retries")
  db = setup(path)
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock, SpinJobs::Backoff.new(1000, 3000))
  flaky = FlakyHandler.new
  registry = SpinJobs::Registry.new
  registry.register("flaky", flaky).register("reject", RejectHandler.new)
  worker = SpinJobs::Worker.new(q, registry, lease_ms: 10_000)

  q.enqueue("later", "flaky", "{}", run_at_ms: START + 60_000, max_attempts: 4)
  check "future job stays dormant", worker.work_once, :idle
  clock.advance(59_999)
  check "still dormant a millisecond early", worker.work_once, :idle
  clock.advance(1)

  outcomes = []
  delays = []
  4.times do
    before = clock.now_ms
    outcomes << worker.work_once
    due = db.single_value("SELECT run_at FROM spin_jobs WHERE key = 'later'", [])
    delays << due - before
    clock.advance((due - before).to_i) # due is a database value: Integer for the signed build
  end
  check "attempts until exhausted", outcomes.join(","), "retry,retry,retry,failed"
  check "bounded backoff (ms)", delays[0, 3].join(","), "1000,2000,3000"
  info = q.list("failed").first
  check "failed job", "attempts=#{info.attempts}/#{info.max_attempts} error=#{info.last_error}",
    "attempts=4/4 error=ArgumentError"
  check "its message, revealed", q.info(info.id, reveal: true).last_error, "ArgumentError: provider said 503"
  check "nothing more to do", worker.work_once, :idle

  flaky.succeed!
  check "manual retry by id", q.retry_failed(info.id), true
  check "retried job runs", worker.work_once, :done
  check "retry of a job that is not failed", q.retry_failed(info.id), false

  q.enqueue("bad-address", "reject", "{}")
  check "permanent failure", worker.work_once, :failed
  check "permanent failure uses one attempt", q.list("failed").first.attempts, 1
  q.enqueue("nobody", "unknown", "{}")
  check "unknown handler retries", worker.work_once, :retry
  check "its error", q.list("pending").first.last_error, "no handler registered for unknown"
  db.close
end

def stale_tokens
  path = fresh("stale")
  db = setup(path)
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  q.enqueue("one", "log", "{}", max_attempts: 2)
  first = q.claim(1000)
  check "claim", "attempt=#{first.attempt}", "attempt=1"
  check "leased job is not claimed again", q.claim(1000).inspect, "nil"
  clock.advance(1000)
  second = q.claim(1000)
  check "expired lease is claimed again", "same job=#{second.id == first.id} attempt=#{second.attempt}", "same job=true attempt=2"
  check "old token cannot finish", q.finish(first), false
  check "old token cannot fail", q.record_failure(first, "late"), false
  check "current token finishes", q.finish(second), true
  check "finished once", q.counts["done"], 1

  q.enqueue("two", "log", "{}", max_attempts: 1)
  q.claim(1000)
  clock.advance(1000)
  check "expired lease after the last attempt", q.claim(1000).inspect, "nil"
  check "fails it instead", q.list("failed").first.last_error, "lease expired after the last attempt"
  db.close
end

# Works for three leases and says so in between. Another worker looks each time.
class LongHandler
  attr_reader :seen

  def initialize(clock, rival, renew)
    @clock = clock
    @rival = rival
    @renew = renew
    @seen = []
  end

  def perform(job)
    3.times do
      @clock.advance(900)
      held = @renew ? job.keep_alive : true
      @seen << "#{held ? "held" : "lost"}/#{@rival.claim(1000).nil? ? "not taken" : "taken"}"
    end
  end
end

def keep_alive
  path = fresh("keep-alive")
  db = setup(path)
  other = connect(path)
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  rival = SpinJobs::Queue.new(other, clock)
  [true, false].each do |renew|
    handler = LongHandler.new(clock, rival, renew)
    q.enqueue("long-#{renew}", "long", "")
    outcome = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("long", handler), lease_ms: 1000).work_once
    check "a handler of three leases, keep_alive #{renew}", "#{handler.seen.join(", ")}: #{outcome}",
      renew ? "held/not taken, held/not taken, held/not taken: done" : "held/not taken, held/taken, held/not taken: stale"
  end

  clock.advance(10_000)
  q.claim(1000) # the one that was taken above
  q.enqueue("slow", "long", "")
  lost = q.claim(1000)
  clock.advance(1000)
  check "a lease that ran out is extended while nobody took the job", lost.keep_alive, true
  clock.advance(1000)
  rival.claim(1000)
  second = rival.claim(1000)
  check "the job is taken over", second.nil? ? "no" : second.key, "slow"
  check "a lost claim is not extended", lost.keep_alive, false
  check "the new one is", second.nil? ? false : second.keep_alive, true
  check "nor is a finished one", "#{rival.finish(second)} #{second.keep_alive}", "true false" unless second.nil?
  check "a job made for a test", SpinJobs::Job.new(1, "k", "h", "", 1, 1, "t").keep_alive, true
  other.close
  db.close
  keep_alive_while_busy(path, clock)
end

def keep_alive_while_busy(path, clock)
  db = Spinoff.sqlite(path, busy_timeout: 10)
  q = SpinJobs::Queue.new(db, clock)
  q.enqueue("busy", "long", "", run_at_ms: 0)
  job = q.claim(1000)
  holder = connect(path)
  holder.run("BEGIN IMMEDIATE")
  clock.advance(999)
  check "a busy database, with time left", job.keep_alive, true
  clock.advance(1)
  answer = begin
    job.keep_alive.to_s
  rescue Spinoff::DatabaseBusy
    "busy"
  end
  check "a busy database, and the lease ran out", answer, "busy"
  holder.run("COMMIT")
  check "no longer busy", "#{job.keep_alive} #{q.finish(job)}", "true true"
  holder.close
  db.close
end

def pages
  db = setup(fresh("pages"))
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))
  # Due times repeat, and do not follow the ids.
  7.times { |i| q.enqueue("page-#{i}", "log", "", run_at_ms: START - ((i % 3) * 10)) }
  q.enqueue("before-1970", "log", "", run_at_ms: -5)
  seen = []
  sizes = []
  after = nil
  loop do
    page = q.list("pending", 3, after:)
    break if page.empty?

    sizes << page.length
    page.each { |info| seen << info.key }
    after = page[-1].cursor
  end
  check "pages", sizes.join(","), "3,3,2"
  check "each job once, in the order of one list", seen.join(","), q.list("pending", 100).map(&:key).join(",")
  check "a cursor", q.list("pending", 1)[0].cursor, "-5.8"
  ["", "1", "1.2.3", "1.x", "1.1\n", "9999999999999999999.1", "0 OR 1=1.1"].each do |wrong|
    answer = begin
      q.list("pending", 3, after: wrong).length.to_s
    rescue ArgumentError => e
      e.message
    end
    check "after: #{wrong.inspect}", answer, "not a cursor of SpinJobs"
  end
  db.close
end

# A worker process dies with a job claimed: after its lease the job is claimed again.
def process_exit
  path = fresh("exit")
  db = setup(path)
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  q.enqueue("survives", "log", "{}")
  db.close
  reader, writer = IO.pipe
  pid = fork { claim_and_die(path, writer) }
  writer.close
  told = reader.read
  reader.close
  Process.wait(pid)
  check "a worker claimed and exited", "#{told} exit=#{$?.exitstatus}", "claimed exit=3"
  db = connect(path)
  q = SpinJobs::Queue.new(db, clock)
  check "not claimable while its lease runs", q.claim(5000).inspect, "nil"
  clock.advance(5000)
  job = q.claim(5000)
  check "recovered", "attempt=#{job.attempt} finished=#{q.finish(job)}", "attempt=2 finished=true"
  db.close
end

def claim_and_die(path, writer)
  db = connect(path)
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))
  job = q.claim(5000)
  writer.write(job.nil? ? "nothing" : "claimed")
  writer.close
  exit!(3) # no finish, no close
end

# SIGKILL hits a worker in the middle of a handler: the booking stays, the job runs again.
def killed_mid_handler
  path = fresh("killed")
  db = setup(path)
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  db.transaction do
    db.write("INSERT INTO bookings (guest) VALUES (?)", ["Ada"])
    q.enqueue("booking-1-confirm", "slow", "1")
  end
  db.close
  started_r, started_w = IO.pipe
  go_r, go_w = IO.pipe
  pid = fork { run_slow(path, started_w, go_r) }
  started_w.close
  go_r.close
  started = started_r.read(1)
  Process.kill("KILL", pid)
  Process.wait(pid)
  go_w.close
  started_r.close
  check "worker killed in its handler", "started=#{started == "s"} signal=#{$?.termsig}", "started=true signal=9"
  db = connect(path)
  q = SpinJobs::Queue.new(db, clock)
  check "the booking is intact", db.single_value("SELECT guest FROM bookings", []), "Ada"
  check "the job waits for its lease", q.claim(60_000).inspect, "nil"
  clock.advance(60_000)
  registry = SpinJobs::Registry.new.register("slow", LogHandler.new(db, "after"))
  check "then runs again", SpinJobs::Worker.new(q, registry).work_once, :done
  check "on its second attempt", q.info(1).attempts, 2
  db.close
end

# Two worker processes take 40 jobs from one WAL database at the same time.
def competing_workers
  path = fresh("compete")
  db = setup(path)
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))
  40.times { |i| q.enqueue("job-#{i}", "log", "{}") }
  db.close
  go_r, go_w = IO.pipe
  done_r, done_w = IO.pipe
  pids = %w[a b].map do |name|
    fork { compete(path, name, go_r, done_w) }
  end
  go_r.close
  done_w.close
  go_w.write("gg") # both start together
  go_w.close
  reports = done_r.read.split(";").sort
  done_r.close
  pids.each { |pid| Process.wait(pid) }
  db = connect(path)
  check "workers stopped cleanly", reports.map { |r| r.split("=")[0] }.join(","), "a,b"
  check "every job run once", db.single_value("SELECT count(DISTINCT job_id) FROM work_log", []), 40
  check "no job run twice", db.single_value("SELECT count(*) FROM work_log", []), 40
  check "one claim per job", db.single_value("SELECT max(attempts) FROM spin_jobs", []), 1
  check "all done", SpinJobs::Queue.new(db).counts["done"], 40
  db.close
end

def compete(path, name, go, done)
  go.read(1)
  db = connect(path)
  registry = SpinJobs::Registry.new.register("log", LogHandler.new(db, name))
  worker = SpinJobs::Worker.new(SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START)), registry)
  count = 0
  count += 1 while worker.work_once == :done
  done.write("#{name}=#{count};")
  done.close
  db.close
  exit!(0)
end

# While a handler runs, the database is not locked: the app writes with busy_timeout 0.
def slow_handler
  path = fresh("slow")
  db = setup(path)
  SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START)).enqueue("slow", "slow", "{}")
  db.close
  started_r, started_w = IO.pipe
  go_r, go_w = IO.pipe
  pid = fork { run_slow(path, started_w, go_r) }
  started_w.close
  go_r.close
  started = started_r.read(1)
  app = Spinoff.sqlite(path, busy_timeout: 0)
  written = begin
    app.write("INSERT INTO bookings (guest) VALUES (?)", ["during"])
  rescue Spinoff::DatabaseBusy
    "busy"
  end
  go_w.write("g")
  go_w.close
  Process.wait(pid)
  check "app writes while a handler runs", "handler started=#{started == "s"} write=#{written}", "handler started=true write=1"
  check "slow job then finished", "#{SpinJobs::Queue.new(app).counts["done"]} exit=#{$?.exitstatus}", "1 exit=0"
  app.close
end

def run_slow(path, started, go)
  db = connect(path)
  registry = SpinJobs::Registry.new.register("slow", SlowHandler.new(started, go))
  result = SpinJobs::Worker.new(SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START)), registry).work_once
  db.close
  exit!(result == :done ? 0 : 1)
end

def run_until_stopped(path, started, go)
  registry = SpinJobs::Registry.new.register("slow", SlowHandler.new(started, go))
  SpinJobs::Worker.new(SpinJobs::Queue.new(connect(path), SpinJobs::ManualClock.new(START)), registry).run
  exit!(0)
end

# Ctrl-C while a handler runs: once, the job finishes; twice, the worker quits and the job keeps its lease.
def ctrl_c(times)
  path = fresh("ctrl-c-#{times}")
  db = setup(path)
  SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START)).enqueue("c1", "slow", "{}")
  db.close
  started_r, started_w = IO.pipe
  go_r, go_w = IO.pipe
  pid = fork do
    go_w.close
    run_until_stopped(path, started_w, go_r)
  end
  started_w.close
  go_r.close
  started_r.read(1)
  Process.kill("INT", pid)
  sleep 0.2
  # Two signals merge into one if the worker did not run in between, so Ctrl-C again until it quits.
  tries = 0
  while times == 2 && tries < 50 && Process.wait2(pid, Process::WNOHANG).nil?
    Process.kill("INT", pid)
    sleep 0.2
    tries += 1
  end
  go_w.write("g") if times == 1
  go_w.close
  Process.wait(pid) if times == 1 || tries == 50
  started_r.close
  db = connect(path)
  counts = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START)).counts
  db.close
  "exit=#{$?.exitstatus} done=#{counts["done"]} running=#{counts["running"]}"
end

def ctrl_c_stops_like_term
  check "Ctrl-C lets the running job finish", ctrl_c(1), "exit=0 done=1 running=0"
  check "a second Ctrl-C quits at once", ctrl_c(2), "exit=130 done=0 running=1"
end

def restart_and_prune
  path = fresh("restart")
  db = setup(path)
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  q.enqueue("p1", "log", "{}")
  q.enqueue("p2", "log", "{}")
  db.close
  db = connect(path)
  SpinJobs.install(db)
  q = SpinJobs::Queue.new(db, clock)
  check "pending work survives a restart", q.counts["pending"], 2
  worker = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("log", LogHandler.new(db, "r")))
  check "and runs", [worker.work_once, worker.work_once, worker.work_once].join(","), "done,done,idle"
  clock.advance(86_400_000)
  check "prune done jobs older than a day", q.prune_done(3_600_000), 2
  db.close
end

# Raises RetryLater with a provider's wait, then Permanent.
class ThrottledHandler
  def initialize(wait_ms) = @wait_ms = wait_ms.to_i # RetryLater takes an Integer delay

  def perform(job)
    raise SpinJobs::RetryLater.new("throttled", @wait_ms) if job.attempt == 1

    raise SpinJobs::Permanent, "may have been sent; reconcile"
  end
end

def retry_later_and_dismiss
  db = setup(fresh("dismiss"))
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  id = q.enqueue("t1", "throttled", "{}")
  worker = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("throttled", ThrottledHandler.new(30_000)))
  check "retry later", worker.work_once, :retry
  check "waits the provider's 30 s, not the 1 s backoff", q.info(id).run_at - START, 30_000
  clock.advance(29_999)
  check "not before then", worker.work_once, :idle
  clock.advance(1)
  check "then fails for reconciliation", worker.work_once, :failed
  short = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("throttled", ThrottledHandler.new(10)))
  q.enqueue("t2", "throttled", "{}")
  short.work_once
  check "a shorter wait keeps the backoff", q.info(q.list("pending")[0].id).run_at - clock.now_ms, 1000
  check "dismiss a failed job", [q.dismiss(id, "checked: delivered"), q.info(id).state, q.info(id).last_error].join(","),
    "true,done,dismissed"
  check "its note, revealed", q.info(id, reveal: true).last_error, "checked: delivered"
  check "dismiss only a failed job", q.dismiss(id, "again"), false
  db.close
end

# Another connection holds the write lock for the first two claims, then commits.
class LockedClaims < SpinJobs::Queue
  attr_reader :claims

  def initialize(db, clock, holder)
    super(db, clock)
    @holder = holder
    @claims = 0
  end

  def claim(lease_ms)
    @claims += 1
    @holder.run("COMMIT") if @claims == 3
    super
  end
end

# Another connection holds the write lock while the worker settles a job: for the first
# release_after attempts (never, when nil), then commits.
class LockedFinish < SpinJobs::Queue
  attr_reader :finishes

  def initialize(db, clock, holder, release_after)
    super(db, clock)
    @holder = holder
    @release_after = release_after
    @finishes = 0
  end

  def finish(job)
    @finishes += 1
    @holder.run("BEGIN IMMEDIATE") if @finishes == 1
    begin
      super
    ensure
      @holder.run("COMMIT") if @finishes == @release_after
    end
  end
end

class CountHandler
  attr_reader :runs
  attr_accessor :worker

  def initialize = @runs = 0

  def perform(_job)
    @runs += 1
    @worker.stop unless @worker.nil?
  end
end

def busy_database
  path = fresh("busy")
  setup(path).close
  clock = SpinJobs::ManualClock.new(START)
  holder = connect(path)
  db = Spinoff.sqlite(path, journal_mode: "wal", busy_timeout: 20)
  SpinJobs::Queue.new(db, clock).enqueue("b1", "count", "{}")

  holder.run("BEGIN IMMEDIATE")
  handler = CountHandler.new
  q = LockedClaims.new(db, clock, holder)
  worker = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("count", handler), poll_ms: 1)
  handler.worker = worker
  outcome = begin
    worker.work_once
  rescue Spinoff::DatabaseBusy
    "raised"
  end
  check "a busy claim is reported, not raised", outcome, :busy
  result = begin
    worker.run(trap_term: false)
    "kept polling"
  rescue Spinoff::DatabaseBusy
    "stopped by DatabaseBusy"
  end
  check "run outlives a busy database", "#{result} claims=#{q.claims} runs=#{handler.runs}", "kept polling claims=3 runs=1"

  handler = CountHandler.new
  registry = SpinJobs::Registry.new.register("count", handler)
  SpinJobs::Queue.new(db, clock).enqueue("b2", "count", "{}")
  q = LockedFinish.new(db, clock, holder, 1)
  outcome = begin
    SpinJobs::Worker.new(q, registry, settle_ms: 2000).work_once
  rescue Spinoff::DatabaseBusy
    "raised"
  end
  check "a busy finish is retried, the handler runs once", "#{outcome} finishes=#{q.finishes} runs=#{handler.runs}",
    "done finishes=2 runs=1"

  SpinJobs::Queue.new(db, clock).enqueue("b3", "count", "{}")
  q = LockedFinish.new(db, clock, holder, nil)
  outcome = SpinJobs::Worker.new(q, registry, settle_ms: 100).work_once
  holder.run("COMMIT")
  state = SpinJobs::Queue.new(db, clock).info(db.single_value("SELECT id FROM spin_jobs WHERE key = 'b3'", []).to_i).state
  check "a finish busy past settle_ms is left to the lease", "#{outcome} #{state} runs=#{handler.runs}",
    "unrecorded running runs=2"
  db.close
  holder.close
end

# A handler's exception message can hold private data: operators see only its class.
def private_errors
  db = setup(fresh("private"))
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))
  id = q.enqueue("leak", "leaky", "{}", max_attempts: 1)
  SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("leaky", LeakyHandler.new)).work_once
  shown = q.list("failed").map(&:to_s).join + q.info(id).to_s + q.info(id).last_error
  check "list and show hide the message", shown.include?("ada@example.test"), false
  check "they name the class", q.info(id).to_s.include?("error=ArgumentError payload="), true
  check "reveal shows it", q.info(id, reveal: true).last_error, "ArgumentError: failed for ada@example.test"
  db.close
end

def newer_schema
  path = fresh("newer")
  db = setup(path)
  db.write("INSERT INTO spin_jobs_schema (version) VALUES (?)", [SpinJobs::SCHEMA_VERSION + 1])
  message = begin
    SpinJobs.install(db)
    "installed"
  rescue SpinJobs::Error => e
    e.message
  end
  check "refuses a newer schema", message,
    "spin_jobs schema #{SpinJobs::SCHEMA_VERSION + 1} is newer than this SpinJobs (#{SpinJobs::SCHEMA_VERSION})"
  db.close
end

class CorrelationHandler
  attr_reader :seen
  attr_accessor :fail_first

  def initialize
    @seen = []
    @fail_first = false
  end

  def perform(job)
    @seen << "#{job.key}|#{job.payload}|#{job.correlation_id || "-"}|#{job.attempt_id}"
    return unless @fail_first && job.key == "order-1" && job.attempt == 1

    raise ArgumentError, "transient for secret@example.test"
  end
end

def correlation_and_attempts
  db = setup(fresh("correlation"))
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)

  # Validation rejects malformed correlation IDs without writing rows.
  bad_rejected = 0
  ["", "has space", "line\nbreak", "a\rb", "x" * 129, "bad/slash", "a,b"].each do |bad|
    q.enqueue("bad-#{bad_rejected}", "corr", "{}", correlation_id: bad)
  rescue ArgumentError
    bad_rejected += 1
  end
  check "malformed correlation_ids rejected", "#{bad_rejected}/7 jobs=#{db[:spin_jobs].count}", "7/7 jobs=0"

  id1 = q.enqueue("order-1", "corr", "raw-payload-1", max_attempts: 3, correlation_id: "req-0001")
  dup = q.enqueue("order-1", "corr", "other", correlation_id: "req-9999")
  id2 = q.enqueue("order-2", "corr", "raw-payload-2")
  check "dedup key independent of correlation_id", "id1=#{id1} dup=#{dup.inspect} id2=#{id2}", "id1=1 dup=nil id2=2"
  check "info shows correlation_id and redacts payload", q.info(id1).to_s,
    "#1 order-1 corr pending attempts=0/3 run_at=#{START} error=- payload=[redacted 13 bytes] correlation_id=req-0001"
  check "info omits correlation_id when nil", q.info(id2).to_s,
    "#2 order-2 corr pending attempts=0/5 run_at=#{START} error=- payload=[redacted 13 bytes]"

  handler = CorrelationHandler.new
  handler.fail_first = true
  events = []
  on_event = lambda { |ev, job, detail|
    events << "#{ev}:#{job.key}:#{job.correlation_id || "-"}:#{job.attempt_id}:#{detail}"
  }
  registry = SpinJobs::Registry.new.register("corr", handler)
  worker = SpinJobs::Worker.new(q, registry, on_event:)

  o1 = worker.work_once # order-1 attempt 1 fails -> retry
  o2 = worker.work_once # order-2 attempt 1 succeeds (no correlation_id leakage!)
  clock.advance(1000)
  o3 = worker.work_once # order-1 attempt 2 succeeds with same correlation_id and new attempt_id
  check "retry and sequential outcomes", "#{o1},#{o2},#{o3}", "retry,done,done"
  check "handler saw distinct attempt_ids and preserved correlation_id", handler.seen.join(";"),
    "order-1|raw-payload-1|req-0001|1:1;order-2|raw-payload-2|-|2:1;order-1|raw-payload-1|req-0001|1:2"
  check "worker events correlate and hide raw message", events.join(";"),
    "start:order-1:req-0001:1:1:;retry:order-1:req-0001:1:1:ArgumentError;" \
    "start:order-2:-:2:1:;done:order-2:-:2:1:;" \
    "start:order-1:req-0001:1:2:;done:order-1:req-0001:1:2:"

  # A raising on_event callback never breaks job completion.
  q.enqueue("order-3", "corr", "p3", correlation_id: "req-0003")
  broken_worker = SpinJobs::Worker.new(q, registry, on_event: ->(_ev, _job, _detail) { raise "log disk full" })
  check "raising on_event does not fail job", broken_worker.work_once, :done
  db.close
end

def v1_migration_legacy_jobs_and_rollback
  path = fresh("v1_upgrade")
  db = connect(path)
  # Authentic v1 schema (no correlation_id column) with a pre-existing queued job.
  db.run(<<~SQL)
    CREATE TABLE spin_jobs_schema (version INTEGER NOT NULL);
    INSERT INTO spin_jobs_schema (version) VALUES (1);
    CREATE TABLE spin_jobs (
      id INTEGER PRIMARY KEY,
      key TEXT NOT NULL UNIQUE,
      handler TEXT NOT NULL,
      payload TEXT NOT NULL,
      payload_version INTEGER NOT NULL,
      state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'done', 'failed')),
      run_at INTEGER NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0,
      max_attempts INTEGER NOT NULL,
      lease_token TEXT,
      lease_until INTEGER,
      last_error TEXT,
      last_error_kind TEXT,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL
    );
    CREATE INDEX spin_jobs_due ON spin_jobs (state, run_at, id);
  SQL
  db.write(
    "INSERT INTO spin_jobs (key, handler, payload, payload_version, state, run_at, max_attempts, created_at, updated_at) " \
    "VALUES (?, ?, ?, ?, 'pending', ?, ?, ?, ?)",
    ["legacy-1", "corr", "legacy-raw-bytes", 1, START, 3, START, START]
  )

  SpinJobs.install(db)
  SpinJobs.install(db) # idempotent
  check "v1 upgrades to v2", db.single_value("SELECT max(version) FROM spin_jobs_schema", []), 2

  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  q.enqueue("new-2", "corr", "new-raw-bytes", correlation_id: "req-v2-2")
  handler = CorrelationHandler.new
  worker = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("corr", handler))
  worker.work_once
  worker.work_once
  check "legacy and v2 jobs run together", handler.seen.join(";"),
    "legacy-1|legacy-raw-bytes|-|1:1;new-2|new-raw-bytes|req-v2-2|2:1"

  # Documented rollback to v1 preserves rows and payloads; re-running install upgrades again.
  db.transaction(immediate: true) do
    db.run("ALTER TABLE spin_jobs DROP COLUMN correlation_id")
    db.run("DELETE FROM spin_jobs_schema WHERE version > 1")
  end
  v_after = db.single_value("SELECT max(version) FROM spin_jobs_schema", [])
  rows_after = db.single_value("SELECT count(*) FROM spin_jobs WHERE payload = 'legacy-raw-bytes'", [])
  SpinJobs.install(db)
  v_reup = db.single_value("SELECT max(version) FROM spin_jobs_schema", [])
  check "rollback to v1 and re-upgrade", "v=#{v_after} legacy=#{rows_after} reup=#{v_reup}", "v=1 legacy=1 reup=2"
  db.close
end

class CorrLogHandler
  def initialize(db) = @db = db

  def perform(job)
    @db.write("INSERT INTO corr_log (job_key, corr, attempt_id) VALUES (?, ?, ?)",
      [job.key, job.correlation_id || "-", job.attempt_id])
  end
end

def concurrent_workers_correlation
  path = fresh("corr_workers")
  db = setup(path)
  db.run("CREATE TABLE corr_log (job_key TEXT NOT NULL, corr TEXT NOT NULL, attempt_id TEXT NOT NULL)")
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))
  6.times do |i|
    cid = i.even? ? "req-worker-#{i}" : nil
    q.enqueue("cw-#{i}", "record", "p#{i}", correlation_id: cid)
  end
  db.close

  pids = 2.times.map do
    fork do
      wdb = connect(path)
      wq = SpinJobs::Queue.new(wdb, SpinJobs::ManualClock.new(START))
      worker = SpinJobs::Worker.new(wq, SpinJobs::Registry.new.register("record", CorrLogHandler.new(wdb)))
      loop do
        r = worker.work_once
        break if r == :idle
      end
      wdb.close
      exit!(0)
    end
  end
  pids.each { |pid| Process.wait(pid) }

  db = connect(path)
  rows = []
  db.each_values("SELECT job_key, corr, attempt_id FROM corr_log ORDER BY job_key", []) { |r| rows << "#{r[0]}=#{r[1]}" }
  check "concurrent workers preserve correlation without leakage", rows.join(","),
    "cw-0=req-worker-0,cw-1=-,cw-2=req-worker-2,cw-3=-,cw-4=req-worker-4,cw-5=-"
  db.close
end

# enqueue_many: BATCH-row statements plus a remainder, skipping keys that exist.
def enqueue_many_jobs
  db = setup(fresh("enqueue_many"))
  q = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(START))
  q.enqueue("push-1-5", "push", "old")
  keys = []
  payloads = []
  n = 0
  while n < SpinJobs::Queue::BATCH * 2 + 6
    keys << "push-1-#{n}"
    payloads << "message:1:#{n}"
    n += 1
  end
  keys << "push-1-0" # a repeat inside the list
  payloads << "again"
  added = q.enqueue_many("push", keys, payloads, run_at_ms: START + 10, max_attempts: 4, correlation_id: "req-1")
  check "enqueue_many adds each new key once", "added=#{added} pending=#{q.counts["pending"]}", "added=69 pending=70"
  check "an existing key keeps its job", q.info(1, reveal: true).payload, "old"
  last = q.list("pending", 100, reveal: true)[69]
  check "every job gets the options", last.to_s,
    "#70 push-1-69 push pending attempts=0/4 run_at=#{START + 10} error=- payload=message:1:69 correlation_id=req-1"
  ids_in_order = true
  prev = 0
  q.list("pending", 100).each do |info|
    next if info.key == "push-1-5"

    ids_in_order = false if info.id <= prev
    prev = info.id
  end
  check "jobs keep the list's order", ids_in_order, true
  check "nothing to add", q.enqueue_many("push", [], []), 0

  begin
    db.transaction do
      q.enqueue_many("push", ["push-2-0", "push-2-1"], %w[a b])
      raise Rollback, "message not saved"
    end
  rescue Rollback
    nil
  end
  check "a rollback takes the batch with it", q.counts["pending"], 70
  errors = []
  begin
    q.enqueue_many("push", ["push-3-0"], [])
  rescue ArgumentError => e
    errors << e.message
  end
  begin
    q.enqueue_many("push", ["push-3-0"], ["a"], max_attempts: 0)
  rescue ArgumentError => e
    errors << e.message
  end
  check "bad arguments are refused", errors.join("; "), "1 keys but 0 payloads; max_attempts must be at least 1"
  db.close
end

# claim picks the earliest due job by (run_at, id), whether pending or holding an expired
# lease, after failing expired leases with no attempts left; each candidate is one index seek.
def claim_order_and_plan
  db = setup(fresh("claim_order"))
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  spent = q.enqueue("stale-spent", "h", "", run_at_ms: START - 400, max_attempts: 1)
  q.enqueue("stale-early", "h", "", run_at_ms: START - 300)
  first = q.claim(100)
  second = q.claim(100)
  check "claims by run_at", "#{first.key},#{second.key}", "stale-spent,stale-early"
  q.enqueue("pending-mid", "h", "", run_at_ms: START - 200)
  q.enqueue("pending-tie", "h", "", run_at_ms: START - 300) # stale-early's run_at, higher id
  q.enqueue("pending-late", "h", "", run_at_ms: START - 100)
  q.enqueue("pending-future", "h", "", run_at_ms: START + 1000)
  clock.advance(100) # both leases end now
  order = []
  loop do
    job = q.claim(60_000)
    break if job.nil?

    order << job.key
  end
  check "expired leases and pending jobs by run_at, then id", order.join(","),
    "stale-early,pending-tie,pending-mid,pending-late"
  check "an expired lease with no attempts left fails instead", q.info(spent).to_s,
    "##{spent} stale-spent h failed attempts=1/1 run_at=#{START - 400} " \
    "error=lease expired after the last attempt payload=[redacted 0 bytes]"

  check "next due job: two index seeks, no sort", query_plan(db, SpinJobs::Queue::NEXT_DUE), "seeks=2 sorts=0"
  # The single query claim used before: the same check sees its sort.
  check "an OR over both states sorts", query_plan(db, "SELECT id FROM spin_jobs WHERE (state = 'pending' AND run_at <= ?) " \
        "OR (state = 'running' AND lease_until <= ?) ORDER BY run_at, id LIMIT 1"), "seeks=2 sorts=1"
  db.close
end

def query_plan(db, sql)
  seeks = 0
  sorts = 0
  db.each_values("EXPLAIN QUERY PLAN #{sql}", [START, START]) do |r|
    line = r[3].to_s
    seeks += 1 if line.include?("SEARCH") && line.include?("spin_jobs_due")
    sorts += 1 if line.include?("TEMP B-TREE")
  end
  "seeks=#{seeks} sorts=#{sorts}"
end

schema_and_enqueue
dormant_and_retries
stale_tokens
keep_alive
pages
process_exit
killed_mid_handler
ctrl_c_stops_like_term
competing_workers
slow_handler
restart_and_prune
retry_later_and_dismiss
busy_database
private_errors
newer_schema
correlation_and_attempts
v1_migration_legacy_jobs_and_rollback
concurrent_workers_correlation
def worker_drain
  db = setup(fresh("drain"))
  clock = SpinJobs::ManualClock.new(START)
  q = SpinJobs::Queue.new(db, clock)
  reg = SpinJobs::Registry.new.register("echo", LogHandler.new(db, "drain"))
  w = SpinJobs::Worker.new(q, reg, lease_ms: 30_000, poll_ms: 0)
  check "drain: idle returns 0", w.drain(5), 0
  4.times { |i| q.enqueue("d-#{i}", "echo", i.to_s) }
  check "drain: stops at limit", w.drain(2), 2
  check "drain: runs remaining and stops on idle", w.drain(10), 2
  check "drain: ran all four", db.single_value("SELECT count(*) FROM work_log", []), 4
  db.close
end

# Enqueues a job due a little later, then stops the worker when that one runs.
class FollowUpHandler
  def initialize(queue) = @queue = queue

  attr_writer :worker

  def perform(job)
    return @worker.stop if job.payload == "second"

    @queue.enqueue("follow-2", "follow", "second", run_at_ms: @queue.clock.now_ms + 30)
  end
end

def worker_looks_again_soon
  db = setup(fresh("soon"))
  q = SpinJobs::Queue.new(db)
  handler = FollowUpHandler.new(q)
  w = SpinJobs::Worker.new(q, SpinJobs::Registry.new.register("follow", handler), poll_ms: 5000)
  handler.worker = w
  q.enqueue("follow-1", "follow", "first")
  start = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  w.run(trap_term: false)
  took = Process.clock_gettime(Process::CLOCK_MONOTONIC) - start
  check "after a job, run looks again soon", "#{q.counts["done"]} done #{took < 2 ? "soon" : "late"}", "2 done soon"
  db.close
end

claim_order_and_plan
enqueue_many_jobs
worker_drain
worker_looks_again_soon
puts $failures.zero? ? "all checks pass" : "#{$failures} checks failed"
exit($failures.zero? ? 0 : 1)
