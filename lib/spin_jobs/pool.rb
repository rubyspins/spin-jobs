# frozen_string_literal: true

require_relative "../spin_jobs"

module SpinJobs
  # Runs a bounded pool of concurrent Worker threads, each with its own database
  # connection opened via the supplied connect block. Overlapping I/O-bound handlers
  # cuts tail latency without sharing database handles across threads.
  #
  #   pool = SpinJobs::Pool.new(registry, concurrency: 4) { Spinoff.postgres(url) }
  #   pool.run # until stop or SIGTERM
  #
  # Require "spin_jobs/pool" explicitly; core "spin_jobs" stays single-threaded so
  # Spinel binaries that do not need threads never link them.
  class Pool
    attr_reader :concurrency

    def initialize(registry, concurrency: 4, clock: SystemClock.new, backoff: Backoff.new,
                   lease_ms: 60_000, poll_ms: 1000, min_poll_ms: nil, settle_ms: 30_000,
                   notify: true, on_event: nil, &connect)
      raise ArgumentError, "concurrency must be at least 1" if concurrency < 1
      raise ArgumentError, "SpinJobs::Pool requires a block that opens a database connection" if connect.nil?

      @registry = registry
      @concurrency = concurrency
      @clock = clock
      @backoff = backoff
      @lease_ms = lease_ms
      @poll_ms = poll_ms
      @min_poll_ms = min_poll_ms
      @settle_ms = settle_ms
      @notify = notify
      @on_event = on_event
      @connect = connect
      @workers = []
      @mutex = Mutex.new
      @stopping = false
    end

    # Runs the worker pool until stop (or SIGTERM when trap_term is true).
    # Each worker finishes its in-flight job and closes its own connection on exit.
    def run(trap_term: true)
      @stopping = false
      # A trap cannot acquire the mutex in stop. Let the coordinator do it.
      terminate = false
      prev_term = Signal.trap("TERM") { terminate = true } if trap_term
      threads = Array.new(@concurrency) do
        Thread.new do
          db = @connect.call
          begin
            queue = Queue.new(db, @clock, @backoff, notify: @notify)
            worker = Worker.new(
              queue, @registry,
              lease_ms: @lease_ms, poll_ms: @poll_ms, min_poll_ms: @min_poll_ms,
              settle_ms: @settle_ms, on_event: @on_event
            )
            @mutex.synchronize do
              @workers << worker
              worker.stop if @stopping
            end
            worker.run(trap_term: false)
          ensure
            db.close if db.respond_to?(:close)
          end
        end
      end
      begin
        while threads.all?(&:alive?)
          break if terminate || @stopping
          sleep 0.02
        end
      ensure
        stop
        threads.each do |thread|
          thread.join
        rescue StandardError
          # Join siblings before re-raising the original error through Thread#value.
          next
        end
      end
      threads.each(&:value)
      nil
    ensure
      Signal.trap("TERM", prev_term) if trap_term
      @mutex.synchronize { @workers.clear }
    end

    # Drains up to limit due jobs concurrently across the pool, stopping once idle.
    # Returns the total number of jobs processed.
    def drain(limit = 100)
      return 0 if limit <= 0

      remaining = limit
      ran = 0
      threads = Array.new(@concurrency) do
        Thread.new do
          db = @connect.call
          begin
            queue = Queue.new(db, @clock, @backoff, notify: @notify)
            worker = Worker.new(
              queue, @registry,
              lease_ms: @lease_ms, poll_ms: @poll_ms, min_poll_ms: @min_poll_ms,
              settle_ms: @settle_ms, on_event: @on_event
            )
            busy_streak = 0
            loop do
              taken = @mutex.synchronize do
                break false if remaining <= 0 || @stopping
                remaining -= 1
                true
              end
              break unless taken

              outcome = worker.work_once
              if outcome == :idle
                @mutex.synchronize { remaining += 1 }
                break
              elsif outcome == :busy
                @mutex.synchronize { remaining += 1 }
                busy_streak += 1
                break if busy_streak >= 20
                sleep 0.005
              else
                busy_streak = 0
                @mutex.synchronize { ran += 1 }
              end
            end
          ensure
            db.close if db.respond_to?(:close)
          end
        end
      end
      threads.each(&:join)
      ran
    end

    # Requests graceful shutdown of all workers in the pool.
    def stop
      @mutex.synchronize do
        @stopping = true
        @workers.each(&:stop)
      end
      true
    end
  end
end
