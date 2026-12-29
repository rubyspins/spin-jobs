# Scenarios for examples/recurring.rb, the same on CRuby and as a native binary (bin/check
# compares the two). A manual clock drives time; processes are ordered with pipes.
#
#   ruby -I lib -I "$SPINOFF_LIB" check_recurring.rb build/recurring
#
# The argument is a prefix for the names of its database files.
require_relative "lib/spin_jobs"
require_relative "examples/recurring"

PREFIX = ARGV.length > 0 ? ARGV[0] : "build/recurring"
EVERY = 900_000
START = 1_800_000_000_000 # a slot: a multiple of EVERY
ROUNDS = 60
FAILURES = []

def check(label, actual, expected)
  return puts("ok   #{label}: #{actual}") if actual == expected

  FAILURES << label
  puts "FAIL #{label}: #{actual} (expected #{expected})"
end

# One scheduler process: its connection, its clock and the "prune" schedule.
class Scene
  attr_reader :db, :clock, :queue, :recurring

  # A path with empty tables.
  def self.path(name)
    path = "#{PREFIX}-#{name}.sqlite3"
    db = Spinoff.sqlite(path, journal_mode: "wal")
    db.run("DROP TABLE IF EXISTS spin_jobs; DROP TABLE IF EXISTS spin_jobs_schema; DROP TABLE IF EXISTS spin_jobs_recurring")
    SpinJobs.install(db)
    Recurring.install(db)
    db.close
    path
  end

  def initialize(path, now = START, kind = Recurring)
    @db = Spinoff.sqlite(path, journal_mode: "wal", busy_timeout: 2000)
    @clock = SpinJobs::ManualClock.new(now)
    @queue = SpinJobs::Queue.new(@db, @clock)
    @recurring = kind.new(@db, @queue).register("prune", every_ms: EVERY, handler: "prune")
  end

  # Moves the clock, then ticks.
  def after(delay_ms)
    @clock.advance(delay_ms)
    tick
  end

  def tick = @recurring.tick["prune"].to_s
  def jobs = @db[:spin_jobs].count
  def close = @db.close

  # The stored next slot, as milliseconds after START.
  def next_at = @recurring.next_at("prune") - START

  # The slots enqueued so far, as intervals after START.
  def slots
    found = []
    @db.each_values("SELECT key FROM spin_jobs ORDER BY run_at, id", []) do |r|
      found << ((r[0].to_s.split(":")[2].to_i - START) / EVERY)
    end
    found.join(",")
  end
end

def due_interval
  scene = Scene.new(Scene.path("due"), START - 1)
  check "a millisecond early, at the slot, again", "#{scene.tick},#{scene.after(1)},#{scene.tick}", "idle,enqueued,idle"
  check "the same around the next", "#{scene.after(EVERY - 1)},#{scene.after(1)},#{scene.tick}", "idle,enqueued,idle"
  check "a late tick does not shift the slot after it", "#{scene.after(EVERY + 1234)},#{scene.after(EVERY - 1234)}", "enqueued,enqueued"
  check "one job per slot", scene.slots, "0,1,2,3"
  check "the job's key", scene.queue.claim(1000).key, "recurring:prune:#{START}"
  scene.close
end

# What register says to a schedule anchored a minute after the slot.
def register(recurring, id, every_ms)
  recurring.register(id, every_ms:, anchor_ms: 60_000, handler: "h")
  "accepted"
rescue ArgumentError => e
  e.message
end

def definitions
  scene = Scene.new(Scene.path("definitions"), START + 1)
  mine = scene.recurring
  mine.register("future", every_ms: EVERY, anchor_ms: START + 9_000_005, handler: "h")
  register(mine, "offset", EVERY)
  check "its first slot follows the anchor", mine.next_at("offset") - START, 60_000
  check "even one in the future", mine.next_at("future") - START, 5
  check "the same id twice", register(mine, "offset", EVERY), "schedule offset is already registered"
  check "no interval", register(mine, "zero", 0), "every_ms must be at least 1"
  check "another interval in another process", register(Recurring.new(scene.db, scene.queue), "offset", EVERY * 2),
    "schedule offset has another interval or anchor in the database"
  scene.close
end

# The stored slot, not the jobs table, is the memory: pruning every job changes nothing.
def restart_after_pruning
  path = Scene.path("restart")
  scene = Scene.new(path)
  scene.tick
  scene.queue.finish(scene.queue.claim(1000))
  scene.clock.advance(1000)
  check "the done job is pruned", "#{scene.queue.prune_done(0)} left=#{scene.jobs}", "1 left=0"
  scene.close
  scene = Scene.new(path, START + 1000)
  check "a restart does not enqueue the slot again", "#{scene.tick} jobs=#{scene.jobs}", "idle jobs=0"
  check "and goes on with the next", "#{scene.after(EVERY - 1000)} #{scene.slots}", "enqueued 1"
  scene.close
end

def bounded_catch_up
  path = Scene.path("catch_up")
  scene = Scene.new(path)
  scene.tick
  scene.close
  scene = Scene.new(path, START + (EVERY * 1000) + 5)
  check "1000 slots of downtime make one job", "#{scene.tick},#{scene.tick} #{scene.slots}", "enqueued,idle 0,1000"
  check "then back to one per slot", "#{scene.after(EVERY - 5)} #{scene.slots}", "enqueued 0,1000,1001"
  scene.close
end

def clock_steps_back
  scene = Scene.new(Scene.path("steps_back"))
  scene.tick
  check "a small step back repeats nothing", scene.after(-10), "clock_behind"
  check "and the next slot is on time", "#{scene.after(10)},#{scene.after(EVERY)} #{scene.slots}", "idle,enqueued 0,1"
  scene.close
end

# The clock is wrong by years for one tick, then corrected.
def clock_jumps_forward
  scene = Scene.new(Scene.path("jumps"))
  scene.after(EVERY * 100_000)
  check "a corrected jump is reported, not fixed", "#{scene.after(-EVERY * 100_000)},#{scene.after(EVERY)}", "clock_behind,clock_behind"
  scene.recurring.rewind("prune")
  check "until an operator rewinds it", "#{scene.tick},#{scene.tick} #{scene.slots}", "enqueued,idle 1,100000"
  scene.recurring.rewind("prune")
  check "a slot rewound to again is not doubled", "#{scene.tick} #{scene.slots}", "duplicate 1,100000"
  scene.close
end

# A leader reads the timetable, stalls past its lease, and wakes up after another took over.
def stalled_leader
  path = Scene.path("stalled")
  old = Scene.new(path)
  new = Scene.new(path)
  schedule = Recurring::Schedule.new("prune", EVERY, 0, "prune", "")
  seen = old.recurring.next_at("prune")
  check "the new leader takes the slot", new.tick, "enqueued"
  check "the stalled one's write is refused", old.recurring.advance(schedule, seen, START), :lost
  new.after(EVERY * 3)
  check "even slots later, with its old clock", old.recurring.advance(schedule, seen, START + EVERY), :lost
  check "the timetable never moves back", "#{old.next_at / EVERY} #{old.slots}", "4 0,3"
  old.close
  new.close
end

# Exits once its job is inserted, before the transaction commits.
class CrashingRecurring < Recurring
  private

  def enqueue(schedule, slot)
    super
    exit!(9)
  end
end

def crash_before_commit
  path = Scene.path("crash")
  pid = fork do
    Scene.new(path, START, CrashingRecurring).tick
    exit!(0)
  end
  Process.wait(pid)
  status = $?.exitstatus
  scene = Scene.new(path)
  check "a crash after the enqueue leaves neither", "exit=#{status} jobs=#{scene.jobs} next=#{scene.next_at}", "exit=9 jobs=0 next=0"
  check "the next tick enqueues the slot", "#{scene.tick} #{scene.slots}", "enqueued 0"
  scene.close
end

def busy_database
  path = Scene.path("busy")
  holder = Spinoff.sqlite(path)
  scene = Scene.new(path, START - 1)
  scene.db.run("PRAGMA busy_timeout = 20")
  holder.run("BEGIN IMMEDIATE")
  check "a locked database: idle needs no lock, due waits", "#{scene.tick},#{scene.after(1)}", "idle,busy"
  holder.run("COMMIT")
  check "then the slot is enqueued", "#{scene.tick} #{scene.slots}", "enqueued 0"
  scene.close
  holder.close
end

# Ticks once per round, when told to, and answers e for enqueued or - for anything else.
def race(path, start, done)
  scene = Scene.new(path)
  ROUNDS.times do
    start.read(1)
    done.write(scene.tick == "enqueued" ? "e" : "-")
    done.flush
    scene.clock.advance(EVERY)
  end
  scene.close
  exit!(0)
end

# How many rounds had exactly one winner. Both schedulers are told to start each round at once.
def single_winners(starts, done)
  wins = 0
  ROUNDS.times do
    starts.each do |start|
      start.write("g")
      start.flush
    end
    wins += 1 if done.read(2).to_s.count("e") == 1
  end
  wins
end

# Two scheduler processes tick at the same slot, 60 slots in a row. No connection is open
# across the forks: SQLite forbids that.
def two_schedulers
  path = Scene.path("race")
  first, first_start = IO.pipe
  second, second_start = IO.pipe
  done, answer = IO.pipe
  pids = [fork { race(path, first, answer) }, fork { race(path, second, answer) }]
  answer.close # so that schedulers that die end the read
  check "two schedulers, one winner per slot", "#{single_winners([first_start, second_start], done)}/#{ROUNDS}", "#{ROUNDS}/#{ROUNDS}"
  pids.each { |pid| Process.wait(pid) }
  scene = Scene.new(path)
  check "every slot once", scene.slots, (0...ROUNDS).to_a.join(",")
  scene.close
end

# Idempotent: the slot in the key says whether this one is done.
class Prune
  attr_reader :runs, :pruned

  def initialize
    @runs = 0
    @pruned = []
  end

  def perform(job)
    @runs += 1
    @pruned << job.key unless @pruned.include?(job.key)
  end
end

# Enqueued once is not run once: a worker whose lease expires leaves the job to run again.
def at_least_once
  scene = Scene.new(Scene.path("delivery"))
  scene.tick
  handler = Prune.new
  handler.perform(scene.queue.claim(1000)) # then the worker dies before finish
  scene.clock.advance(1000)
  outcome = SpinJobs::Worker.new(scene.queue, SpinJobs::Registry.new.register("prune", handler)).work_once
  check "one job, two runs, one effect", "jobs=#{scene.jobs} #{outcome} runs=#{handler.runs} effects=#{handler.pruned.length}",
    "jobs=1 done runs=2 effects=1"
  scene.close
end

due_interval
definitions
restart_after_pruning
bounded_catch_up
clock_steps_back
clock_jumps_forward
stalled_leader
crash_before_commit
busy_database
two_schedulers
at_least_once
puts FAILURES.empty? ? "all checks pass" : "#{FAILURES.length} checks failed"
exit(FAILURES.empty? ? 0 : 1)
