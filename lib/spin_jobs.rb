# SpinJobs: durable jobs in the app's own SQLite or PostgreSQL database, through spin-off.
# Runs on CRuby and as a Spinel native binary.
#
#   SpinJobs.install(db)                        # once, e.g. from a migration
#   jobs = SpinJobs::Queue.new(db)
#   db.transaction do
#     db[:bookings].insert(...)
#     jobs.enqueue("booking-42-confirm", "confirm", payload, version: 1)
#   end                                         # a rollback leaves neither
#
#   registry = SpinJobs::Registry.new
#   registry.register("confirm", ConfirmHandler.new)   # handler.perform(job) -> anything
#   SpinJobs::Worker.new(SpinJobs::Queue.new(worker_db), registry).run   # another process
#
# Delivery is at least once. A handler can run again after it did its work: a crash or
# a lease that ran out before finish, a lost race to a stale-lease recovery. Handlers
# must be idempotent: check whether their effect exists before making it, or pass the
# job's key to a provider that deduplicates. The README says when each case happens.
require "spinoff"
require_relative "spin_jobs/version"

module SpinJobs
  TABLE = "spin_jobs"
  # This library's own schema version, kept in spin_jobs_schema; the host's schema_info
  # sequence is not touched. Version 2 adds the nullable correlation_id column.
  SCHEMA_VERSION = 2
  CORRELATION_ID_MAX_BYTES = 128

  PENDING = "pending"
  RUNNING = "running"
  DONE = "done"
  FAILED = "failed"
  # On PostgreSQL a new job that is already due is announced here when its transaction commits.
  NOTIFY_CHANNEL = "spin_jobs_ready"

  # Bounded safe ASCII allowlist (1..128 bytes of [A-Za-z0-9._:-]) so correlation IDs
  # are safe in operator views, logs and headers without coupling to any web framework.
  def self.valid_correlation_id?(value)
    return false unless value.is_a?(String)

    len = value.bytesize
    return false if len == 0 || len > CORRELATION_ID_MAX_BYTES

    i = 0
    while i < len
      b = value.getbyte(i)
      ok = (b >= 48 && b <= 57) || (b >= 65 && b <= 90) || (b >= 97 && b <= 122) ||
           b == 45 || b == 46 || b == 58 || b == 95 # - . : _
      return false unless ok

      i += 1
    end
    true
  end

  # Creates the tables when missing and applies forward SpinJobs schema upgrades (v1 -> v2
  # adds the nullable correlation_id column without rewriting existing rows); safe to run
  # on every boot or from a migration. Raises when the database holds a newer SpinJobs
  # schema than this code knows.
  def self.install(db)
    db.transaction(immediate: true) do
      # On PostgreSQL two processes can both find the tables missing, and one of them then fails.
      db.advisory_lock("spin_jobs.install") if db.dialect.name == "postgres"
      db.run(<<~SQL)
        CREATE TABLE IF NOT EXISTS spin_jobs_schema (version INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS spin_jobs (
          #{db.dialect.name == "postgres" ? db.dialect.primary_key_sql(:id) : "id INTEGER PRIMARY KEY"},
          key TEXT NOT NULL UNIQUE,
          handler TEXT NOT NULL,
          payload TEXT NOT NULL,
          payload_version INTEGER NOT NULL,
          state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'done', 'failed')),
          run_at BIGINT NOT NULL,
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL,
          lease_token TEXT,
          lease_until BIGINT,
          last_error TEXT,
          last_error_kind TEXT,
          created_at BIGINT NOT NULL,
          updated_at BIGINT NOT NULL,
          correlation_id TEXT
        );
        CREATE INDEX IF NOT EXISTS spin_jobs_due ON spin_jobs (state, run_at, id);
      SQL
      version = db.single_value("SELECT max(version) FROM spin_jobs_schema", [])
      if version.nil?
        db.write("INSERT INTO spin_jobs_schema (version) VALUES (?)", [SCHEMA_VERSION])
      elsif version < SCHEMA_VERSION
        if version < 2
          has_col = db.dialect.table_columns(db, "spin_jobs").any? { |column| column["name"] == "correlation_id" }
          db.run("ALTER TABLE spin_jobs ADD COLUMN correlation_id TEXT") unless has_col
        end
        db.write("INSERT INTO spin_jobs_schema (version) VALUES (?)", [SCHEMA_VERSION])
      elsif version > SCHEMA_VERSION
        raise Error, "spin_jobs schema #{version} is newer than this SpinJobs (#{SCHEMA_VERSION})"
      end
    end
    nil
  end

  class Error < StandardError; end

  # Wall-clock milliseconds. Tests pass a ManualClock instead.
  class SystemClock
    def now_ms = Process.clock_gettime(Process::CLOCK_REALTIME, :millisecond)
  end

  # A clock that moves only when told to.
  class ManualClock
    def initialize(now_ms) = @now = now_ms
    def now_ms = @now
    def advance(ms) = @now += ms
  end

  # Retry delays: base * 2^(attempt - 1), capped. Deterministic, so tests can step the clock.
  class Backoff
    def initialize(base_ms = 1000, cap_ms = 300_000)
      @base = base_ms
      @cap = cap_ms
    end

    def delay_ms(attempt)
      delay = @base
      (attempt - 1).times do
        delay *= 2
        break if delay >= @cap
      end
      delay < @cap ? delay : @cap
    end
  end

  # One claimed job, as a handler sees it. token proves the claim when finishing;
  # correlation_id (optional) tracks the originating request/operation across attempts,
  # while attempt_id ("#{id}:#{attempt}") distinguishes each attempt.
  class Job
    attr_reader :id, :key, :handler, :payload, :version, :attempt, :token, :correlation_id, :attempt_id

    # queue, lease_ms and lease_until: the claim that keep_alive extends.
    def initialize(id, key, handler, payload, version, attempt, token, correlation_id = nil, queue = nil, lease_ms = 0, lease_until = 0)
      @id = id
      @key = key
      @handler = handler
      @payload = payload
      @version = version
      @attempt = attempt
      @token = token
      @correlation_id = correlation_id
      @attempt_id = "#{id}:#{attempt}"
      @queue = queue
      @lease_ms = lease_ms
      @lease_until = lease_until
    end

    # Call it now and then in a handler that can take longer than the worker's lease_ms: the job
    # stays this worker's for another lease_ms from now. False when another worker has taken it:
    # stop then, for the job runs again there. True for a job that no queue claimed, as in a test.
    # While the database is busy the lease stays as it is, and Spinoff::DatabaseBusy is raised
    # only when it has run out. Call it outside a transaction, or it counts once that commits.
    def keep_alive
      queue = @queue
      return true if queue.nil?

      now = queue.clock.now_ms
      begin
        held = queue.keep_alive(self, @lease_ms)
        @lease_until = now + @lease_ms if held
        held
      rescue Spinoff::DatabaseBusy
        raise if now >= @lease_until

        true
      end
    end
  end

  # A job as an operator sees it. The payload is redacted unless asked for.
  class Info
    attr_reader :id, :key, :handler, :state, :attempts, :max_attempts, :run_at, :last_error, :payload, :correlation_id

    # last_error is the full message only with reveal: a handler's exception message can
    # hold private data. Otherwise it is the kind: the exception's class, the library's
    # own message, or "dismissed".

    def initialize(row, reveal)
      @id = row[0]
      @key = row[1]
      @handler = row[2]
      @state = row[3]
      @attempts = row[4]
      @max_attempts = row[5]
      @run_at = row[6]
      @last_error = reveal || row[7].nil? ? row[7] : row[9]
      raw = row[8].to_s
      @payload = reveal ? raw : "[redacted #{raw.bytesize} bytes]"
      @correlation_id = row[10]
    end

    # Where the next page starts: list(state, after: cursor). Safe in a URL.
    def cursor = "#{@run_at}.#{@id}"

    def to_s
      base = "##{@id} #{@key} #{@handler} #{@state} attempts=#{@attempts}/#{@max_attempts} " \
             "run_at=#{@run_at} error=#{@last_error.nil? ? "-" : @last_error} payload=#{@payload}"
      @correlation_id.nil? ? base : "#{base} correlation_id=#{@correlation_id}"
    end
  end

  # Enqueue, claim, finish and retry on one connection. The connection is the caller's:
  # enqueue inside the app's transaction to commit both together.
  class Queue
    INFO_COLUMNS = "id, key, handler, state, attempts, max_attempts, run_at, last_error, payload, last_error_kind, correlation_id"
    CURSOR = /\A-?\d{1,18}\.\d{1,18}\z/
    # Rows per INSERT statement in enqueue_many.
    BATCH = 32
    INSERT_HEAD = "INSERT INTO spin_jobs (key, handler, payload, payload_version, state, run_at, max_attempts, " \
                  "created_at, updated_at, correlation_id) VALUES "
    INSERT_ROW = "(?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?)"
    INSERT_TAIL = " ON CONFLICT (key) DO NOTHING"
    INSERT_ONE = "#{INSERT_HEAD}#{INSERT_ROW}#{INSERT_TAIL}"
    INSERT_AND_NOTIFY = "WITH added AS (#{INSERT_ONE} RETURNING id) " \
                        "SELECT id, pg_notify('#{NOTIFY_CHANNEL}', '') FROM added"
    INSERT_BATCH = "#{INSERT_HEAD}#{Array.new(BATCH, INSERT_ROW).join(", ")}#{INSERT_TAIL}"
    # On SQLite, find the earliest due pending job and the earliest running
    # job whose lease expired, by (run_at, id). Each side is one LIMIT 1 seek on spin_jobs_due,
    # so claiming never sorts every due job; claim takes the earlier of the two rows.
    NEXT_DUE = "SELECT id, run_at FROM (SELECT id, run_at FROM spin_jobs WHERE state = 'pending' AND run_at <= ? " \
               "ORDER BY run_at, id LIMIT 1) " \
               "UNION ALL SELECT id, run_at FROM (SELECT id, run_at FROM spin_jobs WHERE state = 'running' AND lease_until <= ? " \
               "ORDER BY run_at, id LIMIT 1)"

    # Seek to one candidate per state before comparing them, so even a generic
    # prepared plan can use the index order. Lock only the earlier candidate and
    # recheck it by id. If it was locked or changed, seek past it and try again.
    CLAIM_SKIPPING = <<~SQL
      UPDATE spin_jobs
      SET state = 'running', attempts = attempts + 1, lease_token = $1, lease_until = $2, updated_at = $3
      WHERE id = (
        WITH RECURSIVE claimable(run_at, id, locked_id) AS (
          SELECT '-9223372036854775808'::bigint, NULL::bigint, NULL::bigint
          UNION ALL
          SELECT candidate.run_at, candidate.id, locked.id
          FROM claimable AS previous
          CROSS JOIN LATERAL (
            (SELECT id, run_at FROM spin_jobs
             WHERE state = 'pending' AND run_at <= $4
               AND (run_at, id) >= (previous.run_at, COALESCE(previous.id, '-9223372036854775808'::bigint))
               AND id IS DISTINCT FROM previous.id
             ORDER BY run_at, id LIMIT 1)
            UNION ALL
            (SELECT id, run_at FROM spin_jobs
             WHERE state = 'running' AND lease_until <= $5
               AND (run_at, id) >= (previous.run_at, COALESCE(previous.id, '-9223372036854775808'::bigint))
               AND id IS DISTINCT FROM previous.id
             ORDER BY run_at, id LIMIT 1)
            ORDER BY run_at, id LIMIT 1
          ) AS candidate
          LEFT JOIN LATERAL (
            SELECT id FROM spin_jobs
            WHERE id = candidate.id
              AND ((state = 'pending' AND run_at <= $4) OR (state = 'running' AND lease_until <= $5))
            FOR UPDATE SKIP LOCKED
          ) AS locked ON true
          WHERE previous.locked_id IS NULL
        )
        SELECT locked_id FROM claimable WHERE locked_id IS NOT NULL
        LIMIT 1
      )
      RETURNING id, key, handler, payload, payload_version, attempts, correlation_id
    SQL

    attr_reader :clock

    # notify: false neither announces new jobs nor listens for them (PostgreSQL only).
    # :reek:BooleanParameter
    def initialize(db, clock = SystemClock.new, backoff = Backoff.new, notify: true)
      @db = db
      @postgres = db.dialect.name == "postgres"
      @notify = notify && @postgres
      @clock = clock
      @backoff = backoff
      @serial = 0
    end

    # Whether an idle worker is woken by a new job instead of polling for it.
    def notify? = @notify

    # Waits until a job is announced, timeout_ms pass or stopping answers true. Call it outside a
    # transaction, on a queue with notify?. True when there may be work.
    def wait_for_work(timeout_ms, stopping)
      slice = [timeout_ms, 50].min
      waited = 0
      found = false
      again = lambda do
        # A job committed before this connection listened was not announced to it.
        found = due? if waited.zero? && !found
        waited += slice
        found || waited >= timeout_ms || stopping.call ? :stop : :wait
      end
      @db.listen(NOTIFY_CHANNEL, timeout: slice / 1000.0, loop: again) { found = true }
      found
    end

    # Adds a job unless one with key exists. Returns its id, or nil for a duplicate key.
    # run_at_ms: when it becomes due (default: now). correlation_id: optional bounded
    # ASCII identifier (for example an HTTP X-Request-Id), stored independently of payload
    # and deduplication key. Inside a caller's transaction it commits or rolls back with it.
    def enqueue(key, handler, payload, version: 1, run_at_ms: nil, max_attempts: 5, correlation_id: nil)
      check_options(max_attempts, correlation_id)
      now = @clock.now_ms
      due = run_at_ms.nil? ? now : run_at_ms
      sql = @notify && due <= now ? INSERT_AND_NOTIFY : "#{INSERT_ONE} RETURNING id"
      id = @db.single_value(sql, [key, handler, payload, version, due, max_attempts, now, now, correlation_id])
      id.nil? ? nil : id.to_i
    end

    # Adds one job per key, payloads[i] for keys[i], all with handler and the same options,
    # skipping keys that exist. Returns how many were added. Cheaper than enqueue per job:
    # BATCH rows per statement, in one transaction (a savepoint inside the caller's).
    def enqueue_many(handler, keys, payloads, version: 1, run_at_ms: nil, max_attempts: 5, correlation_id: nil)
      raise ArgumentError, "#{keys.length} keys but #{payloads.length} payloads" if keys.length != payloads.length

      check_options(max_attempts, correlation_id)
      now = @clock.now_ms
      due = run_at_ms.nil? ? now : run_at_ms
      count = keys.length
      added = 0
      @db.transaction do
        i = 0
        while count - i >= BATCH
          binds = []
          stop = i + BATCH
          while i < stop
            binds.concat([keys[i], handler, payloads[i], version, due, max_attempts, now, now, correlation_id])
            i += 1
          end
          added += @db.write(INSERT_BATCH, binds)
        end
        while i < count
          added += @db.write(INSERT_ONE, [keys[i], handler, payloads[i], version, due, max_attempts, now, now, correlation_id])
          i += 1
        end
        @db.notify(NOTIFY_CHANNEL) if @notify && added.positive? && due <= now
      end
      added
    end

    # Claims the next due job in one short IMMEDIATE transaction and returns it, or nil.
    # Due means pending with run_at passed, or running with an expired lease (its worker
    # died or overran). A stale job that has used all its attempts is failed instead.
    # The handler runs after this returns, outside any transaction.
    def claim(lease_ms)
      now = @clock.now_ms
      token = next_token(now)
      job = nil
      @db.transaction(immediate: true) do
        @db.write(
          "UPDATE spin_jobs SET state = 'failed', lease_token = NULL, lease_until = NULL, " \
          "last_error = 'lease expired after the last attempt', last_error_kind = 'lease expired after the last attempt', " \
          "updated_at = ? " \
          "WHERE state = 'running' AND lease_until <= ? AND attempts >= max_attempts",
          [now, now]
        )
        if @postgres
          @db.each_values(CLAIM_SKIPPING, [token, now + lease_ms, now, now, now]) do |r|
            job = Job.new(r[0].to_i, r[1], r[2], r[3], r[4].to_i, r[5].to_i, token, r[6], self, lease_ms, now + lease_ms)
          end
          next
        end
        id = nil
        best_run_at = 0
        @db.each_values(NEXT_DUE, [now, now]) do |r|
          run_at = r[1].to_i
          if id.nil? || run_at < best_run_at || (run_at == best_run_at && r[0].to_i < id)
            id = r[0].to_i
            best_run_at = run_at
          end
        end
        unless id.nil?
          @db.write(
            "UPDATE spin_jobs SET state = 'running', attempts = attempts + 1, lease_token = ?, lease_until = ?, updated_at = ? " \
            "WHERE id = ?",
            [token, now + lease_ms, now, id]
          )
          @db.each_values("SELECT id, key, handler, payload, payload_version, attempts, correlation_id FROM spin_jobs WHERE id = ?", [id]) do |r|
            job = Job.new(r[0].to_i, r[1], r[2], r[3], r[4].to_i, r[5].to_i, token, r[6], self, lease_ms, now + lease_ms)
          end
        end
      end
      job
    end

    # Marks a claimed job done. False when the claim is no longer this one's: its lease
    # ran out and another worker took the job (or an operator changed it).
    def finish(job)
      @db.write(
        "UPDATE spin_jobs SET state = 'done', lease_token = NULL, lease_until = NULL, last_error = NULL, " \
        "last_error_kind = NULL, updated_at = ? " \
        "WHERE id = ? AND state = 'running' AND lease_token = ?",
        [@clock.now_ms, job.id, job.token]
      ) == 1
    end

    # Extends a claim: its lease runs out lease_ms from now. False when the claim is no longer
    # this one's. A handler calls Job#keep_alive, which also copes with a busy database.
    def keep_alive(job, lease_ms)
      now = @clock.now_ms
      @db.write(
        "UPDATE spin_jobs SET lease_until = ?, updated_at = ? WHERE id = ? AND state = 'running' AND lease_token = ?",
        [now + lease_ms, now, job.id, job.token]
      ) == 1
    end

    # Records a failed attempt: due again after the backoff delay, or failed for good after
    # max_attempts (or at once when permanent). False when the claim is stale. Returns the
    # state written otherwise.
    # delay_ms: wait at least this long (a provider's retry-after), when longer than the backoff.
    # kind: what operators see without reveal, such as the exception's class. Leave it nil
    # when message may hold private data and there is nothing safer to show.
    def record_failure(job, message, permanent: false, delay_ms: 0, kind: nil)
      now = @clock.now_ms
      attempts = @db.single_value("SELECT attempts FROM spin_jobs WHERE id = ? AND state = 'running' AND lease_token = ?",
        [job.id, job.token])
      return false if attempts.nil?

      max = @db.single_value("SELECT max_attempts FROM spin_jobs WHERE id = ?", [job.id])
      final = permanent || attempts >= max
      state = final ? FAILED : PENDING
      wait = @backoff.delay_ms(Integer(attempts))
      wait = delay_ms if delay_ms > wait
      due = final ? now : now + wait
      changed = @db.write(
        "UPDATE spin_jobs SET state = ?, run_at = ?, lease_token = NULL, lease_until = NULL, last_error = ?, " \
        "last_error_kind = ?, updated_at = ? WHERE id = ? AND state = 'running' AND lease_token = ?",
        [state, due, message, kind.nil? ? "[hidden]" : kind, now, job.id, job.token]
      )
      changed == 1 ? state : false
    end

    # An operator's retry of a failed job by id: pending now, with its attempts reset.
    # False when the job is not failed.
    def retry_failed(id)
      now = @clock.now_ms
      @db.write(
        "UPDATE spin_jobs SET state = 'pending', attempts = 0, run_at = ?, last_error = NULL, last_error_kind = NULL, " \
        "updated_at = ? " \
        "WHERE id = ? AND state = 'failed'",
        [now, now, id]
      ) == 1
    end

    # An operator's decision that a failed job needs nothing more (its effect was checked
    # and happened, or is no longer wanted): done, with note as its last_error. False when
    # the job is not failed.
    def dismiss(id, note)
      @db.write(
        "UPDATE spin_jobs SET state = 'done', last_error = ?, last_error_kind = 'dismissed', updated_at = ? " \
        "WHERE id = ? AND state = 'failed'",
        [note, @clock.now_ms, id]
      ) == 1
    end

    # One job for an operator, or nil.
    def info(id, reveal: false)
      found = nil
      @db.each_values("SELECT #{INFO_COLUMNS} FROM spin_jobs WHERE id = ?", [id]) { |r| found = Info.new(r, reveal) }
      found
    end

    # Jobs in state, oldest due first, at most limit. after: the cursor of the last job on the
    # page before. Any other text raises ArgumentError.
    def list(state, limit = 50, reveal: false, after: nil)
      found = []
      where = "state = ?"
      binds = [state]
      unless after.nil?
        raise ArgumentError, "not a cursor of SpinJobs" unless after.match?(CURSOR)

        run_at, id = after.split(".")
        where = "state = ? AND (run_at, id) > (?, ?)"
        binds = [state, run_at.to_i, id.to_i]
      end
      @db.each_values("SELECT #{INFO_COLUMNS} FROM spin_jobs WHERE #{where} ORDER BY run_at, id LIMIT ?", binds + [limit]) do |r|
        found << Info.new(r, reveal)
      end
      found
    end

    # Job counts by state, every state listed.
    def counts
      result = { PENDING => 0, RUNNING => 0, DONE => 0, FAILED => 0 }
      @db.each_values("SELECT state, count(*) FROM spin_jobs GROUP BY state", []) { |r| result[r[0].to_s] = r[1].to_i }
      result
    end

    # Deletes done jobs last changed before the cutoff; returns how many.
    def prune_done(older_than_ms) = @db.write("DELETE FROM spin_jobs WHERE state = 'done' AND updated_at < ?", [@clock.now_ms - older_than_ms])

    private

    def due? = !@db.single_value("SELECT 1 FROM spin_jobs WHERE state = 'pending' AND run_at <= ? LIMIT 1", [@clock.now_ms]).nil?

    def check_options(max_attempts, correlation_id)
      raise ArgumentError, "max_attempts must be at least 1" if max_attempts < 1
      return unless !correlation_id.nil? && !SpinJobs.valid_correlation_id?(correlation_id)

      raise ArgumentError, "invalid correlation_id: #{correlation_id.inspect}"
    end

    # Unique enough across processes and claims: pid, time, a per-queue counter, randomness.
    def next_token(now)
      @serial += 1
      "#{Process.pid}-#{now}-#{@serial}-#{rand(1_000_000_000)}"
    end
  end

  # Handlers by name. Names are plain strings stored with the job; the worker never turns
  # one into a constant, so a native binary links only the handlers registered here.
  class Registry
    def initialize = @handlers = {}

    # handler: any object with perform(job). Raise to fail the attempt; raise
    # SpinJobs::Permanent to fail the job without further attempts.
    def register(name, handler)
      raise ArgumentError, "handler #{name} is already registered" if @handlers.key?(name)

      @handlers[name] = handler
      self
    end

    def [](name) = @handlers[name]
    def names = @handlers.keys.sort
  end

  # Raised by a handler for a failure that retrying cannot fix.
  class Permanent < StandardError; end

  # Raised by a handler for a failure worth retrying no sooner than delay_ms from now
  # (a provider's retry-after); the normal backoff applies when it is longer.
  class RetryLater < StandardError
    attr_reader :delay_ms

    def initialize(message, delay_ms)
      super(message)
      @delay_ms = delay_ms
    end
  end

  # Takes jobs from a queue and runs their handlers, one at a time.
  class Worker
    # settle_ms: how long to keep retrying the write that records a job's result while
    # the database is busy. The handler has already run then, so it is never run again
    # in place; past settle_ms (time between retries, each retry also waits the
    # connection's busy_timeout) the job is left to its lease.
    # on_event: optional callable receiving (event_name, job, detail) where event_name is
    # "start", "done", "retry", "failed", "stale", or "unrecorded" and detail is "" or the
    # non-sensitive error kind (never raw payloads or exception messages).
    def initialize(queue, registry, lease_ms: 60_000, poll_ms: 1000, settle_ms: 30_000, on_event: nil)
      @queue = queue
      @registry = registry
      @lease_ms = lease_ms
      @poll_ms = poll_ms
      @settle_ms = settle_ms
      @on_event = on_event
      @stopping = false
    end

    # Claims and runs one job. Returns
    #   :idle        nothing due
    #   :busy        the database was locked, nothing claimed; poll again
    #   :done, :retry, :failed
    #   :stale       the claim was lost before it finished; the result was not recorded
    #   :unrecorded  the database stayed busy for settle_ms after the handler ran; the job
    #                stays running and is claimed again when its lease expires
    def work_once
      job = begin
        @queue.claim(@lease_ms)
      rescue Spinoff::DatabaseBusy
        return :busy
      end
      return :idle if job.nil?

      emit_event("start", job, "")
      handler = @registry[job.handler]
      if handler.nil?
        message = "no handler registered for #{job.handler}"
        return settle_failure(job, message, message, false, 0)
      end
      begin
        handler.perform(job)
      rescue Permanent => e
        return settle_failure(job, "#{e.class.name}: #{e.message}", e.class.name, true, 0)
      rescue RetryLater => e
        return settle_failure(job, "#{e.class.name}: #{e.message}", e.class.name, false, e.delay_ms)
      rescue StandardError => e
        return settle_failure(job, "#{e.class.name}: #{e.message}", e.class.name, false, 0)
      end
      finished = settle { @queue.finish(job) }
      if finished.nil?
        emit_event("unrecorded", job, "")
        return :unrecorded
      end
      outcome = finished ? :done : :stale
      emit_event(finished ? "done" : "stale", job, "")
      outcome
    end

    # Claims and runs up to limit due jobs, stopping on :idle or :busy. Returns how many ran.
    def drain(limit = 10)
      ran = 0
      limit.times do
        outcome = work_once
        break if outcome == :idle || outcome == :busy

        ran += 1
      end
      ran
    end

    # Works until stop (or SIGTERM or Ctrl-C, if trap_term). With nothing due it waits for a new job
    # to be announced on PostgreSQL, and at most poll_ms. Elsewhere it looks again after 10 ms, then
    # 20, 40 and so on up to poll_ms.
    # A job already running when asked to stop finishes first. A second Ctrl-C quits at once.
    def run(trap_term: true)
      if trap_term
        Signal.trap("TERM") { @stopping = true }
        Signal.trap("INT") { @stopping ? exit!(130) : @stopping = true }
      end
      first_pause = [10, @poll_ms].min
      pause = first_pause
      stopping = -> { @stopping }
      until @stopping
        result = work_once
        if result == :idle && @queue.notify?
          @queue.wait_for_work(@poll_ms, stopping)
        elsif result == :idle || result == :busy
          rest(pause)
          pause = [pause * 2, @poll_ms].min
        else
          pause = first_pause
        end
      end
      nil
    end

    def stop = @stopping = true

    private

    # Sleeps in short steps, to notice a stop.
    def rest(pause_ms)
      left = pause_ms
      while left.positive? && !@stopping
        step = [left, 50].min
        sleep(step / 1000.0)
        left -= step
      end
    end

    def settle_failure(job, message, kind, permanent, delay_ms)
      state = settle { @queue.record_failure(job, message, permanent:, delay_ms:, kind:) }
      if state.nil?
        emit_event("unrecorded", job, kind)
        return :unrecorded
      end
      if state == false
        emit_event("stale", job, kind)
        return :stale
      end
      outcome = state == FAILED ? :failed : :retry
      emit_event(state == FAILED ? "failed" : "retry", job, kind)
      outcome
    end

    def emit_event(event, job, detail)
      cb = @on_event
      return if cb.nil?

      cb.call(event, job, detail)
    rescue StandardError
      nil
    end

    # Runs the block until it gets past a busy database, for at most settle_ms. Returns
    # its result, or nil when the database stayed busy.
    def settle
      waited = 0
      loop do
        return yield
      rescue Spinoff::DatabaseBusy
        return nil if waited >= @settle_ms

        sleep 0.05
        waited += 50
      end
    end
  end
end
