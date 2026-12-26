# frozen_string_literal: true

# Deterministic checks for SpinJobs::Pool (bounded concurrency, connection per worker,
# overlapping I/O waits, and graceful shutdown).
require "tmpdir"
require "spinoff"
require_relative "lib/spin_jobs/pool"

$failures = 0

def check(label, actual, expected)
  ok = actual == expected
  $failures += 1 unless ok
  puts "#{ok ? "ok  " : "FAIL"} #{label}: #{actual}#{ok ? "" : " (expected #{expected})"}"
end

class ConcurrentSleepHandler
  def initialize(sleep_s)
    @sleep_s = sleep_s
    @mutex = Mutex.new
    @active = 0
    @max_active = 0
    @keys = []
  end

  attr_reader :max_active, :keys

  def perform(job)
    @mutex.synchronize do
      @active += 1
      @max_active = @active if @active > @max_active
    end
    sleep @sleep_s
    @mutex.synchronize do
      @keys << job.key
      @active -= 1
    end
  end
end

Dir.mktmpdir("spin-jobs-pool-") do |dir|
  path = File.join(dir, "pool.sqlite3")
  connect = -> { Spinoff.sqlite(path, journal_mode: "wal", synchronous: "normal", busy_timeout: 5000) }
  db = connect.call
  SpinJobs.install(db)
  q = SpinJobs::Queue.new(db)
  8.times { |i| q.enqueue("p-#{i}", "sleep", i.to_s) }
  db.close

  handler = ConcurrentSleepHandler.new(0.05)
  reg = SpinJobs::Registry.new.register("sleep", handler)
  pool = SpinJobs::Pool.new(reg, concurrency: 4, poll_ms: 20, &connect)

  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  ran = pool.drain(20)
  elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0

  check "pool drained all 8 jobs", ran, 8
  check "every job ran exactly once", handler.keys.uniq.size, 8
  check "handlers overlapped concurrently (max_active >= 2)", handler.max_active >= 2, true
  check "concurrency never exceeded bound (4)", handler.max_active <= 4, true
  check "overlapped 8x50ms jobs completed under 300ms", elapsed < 0.30, true

  # Test run + graceful stop
  db = connect.call
  q = SpinJobs::Queue.new(db)
  4.times { |i| q.enqueue("r-#{i}", "sleep", i.to_s) }
  db.close

  run_thread = Thread.new { pool.run(trap_term: false) }
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2.0
  sleep 0.02 while handler.keys.size < 12 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
  pool.stop
  run_thread.join(2)

  check "pool.run processed all 4 additional jobs", handler.keys.uniq.size, 12
  check "pool.run exited cleanly on stop", run_thread.alive?, false
  # Exercise the actual trap. Calling stop directly would hide a trap-context mutex error.
  pid = fork do
    pool.run
    exit! 0
  end
  begin
    sleep 0.15
    Process.kill("TERM", pid)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 3
    until Process.waitpid(pid, Process::WNOHANG)
      raise "pool did not stop after TERM" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.02
    end
    finished = true
    check "pool handles SIGTERM", $?.success?, true
  ensure
    if !finished && Process.waitpid(pid, Process::WNOHANG).nil?
      Process.kill("KILL", pid)
      Process.wait(pid)
    end
  end
end

puts $failures.zero? ? "all pool checks pass" : "#{$failures} pool checks failed"
exit($failures.zero? ? 0 : 1)
