# Recurring jobs over SpinJobs: one job per interval, whatever restarts or races. Copy it
# into your app; it is a recipe, not part of the gem.
#
#   Recurring.install(db)
#   recurring = Recurring.new(db, SpinJobs::Queue.new(db))
#   recurring.register("prune-cache", every_ms: 900_000, handler: "prune_cache")
#   recurring.tick     # call it often, from any number of processes: a worker's loop, a timer
#
# Slots are anchor_ms + n * every_ms in UTC epoch milliseconds. The next one is a row in
# spin_jobs_recurring, moved in the transaction that enqueues the job, so each slot is
# enqueued at most once. After downtime only the latest missed slot is. The job itself
# still runs at least once, so its handler must be idempotent.
require "spin_jobs"

class Recurring
  # One registered schedule.
  class Schedule
    attr_reader :id, :every_ms, :anchor_ms, :handler, :payload

    def initialize(id, every_ms, anchor_ms, handler, payload)
      @id = id
      @every_ms = every_ms
      @anchor_ms = anchor_ms
      @handler = handler
      @payload = payload
    end

    # The latest slot at or before now, and the first one at or after it.
    def latest(now) = now - ((now - @anchor_ms) % @every_ms)
    def upcoming(now) = latest(now + @every_ms - 1)
  end

  def self.install(db)
    db.run(<<~SQL)
      CREATE TABLE IF NOT EXISTS spin_jobs_recurring (
        id TEXT PRIMARY KEY,
        every_ms BIGINT NOT NULL,
        anchor_ms BIGINT NOT NULL,
        next_at BIGINT NOT NULL
      )
    SQL
  end

  def initialize(db, queue)
    @db = db
    @queue = queue
    @schedules = []
  end

  # Adds a schedule; its first slot is the first at or after now. The id names it for good:
  # another interval or anchor under a known id is refused, so give a changed one a new id.
  # The handler and payload may change.
  def register(id, every_ms:, handler:, anchor_ms: 0, payload: "")
    raise ArgumentError, "every_ms must be at least 1" if every_ms < 1
    raise ArgumentError, "schedule #{id} is already registered" if @schedules.any? { |known| known.id == id }

    schedule = Schedule.new(id, every_ms, anchor_ms, handler, payload)
    @db.write("INSERT INTO spin_jobs_recurring (id, every_ms, anchor_ms, next_at) VALUES (?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
      [id, every_ms, anchor_ms, schedule.upcoming(@queue.clock.now_ms)])
    same = @db.single_value("SELECT count(*) FROM spin_jobs_recurring WHERE id = ? AND every_ms = ? AND anchor_ms = ?",
      [id, every_ms, anchor_ms]).to_i
    raise ArgumentError, "schedule #{id} has another interval or anchor in the database" if same == 0

    @schedules << schedule
    self
  end

  # Enqueues what is due. Returns each schedule's outcome by id:
  #   :idle          nothing due
  #   :enqueued      its latest due slot was enqueued
  #   :duplicate     a job with that slot's key was there already; the slot counts as done
  #   :lost          another process took the slot
  #   :busy          the database was locked; the next tick tries again
  #   :clock_behind  the next slot is over an interval away: the clock was set back, or was
  #                  ahead when it last ran. Nothing runs until then, or until rewind.
  def tick
    outcomes = {}
    @schedules.each do |schedule|
      outcomes[schedule.id] = begin
        advance(schedule, next_at(schedule.id), @queue.clock.now_ms)
      rescue Spinoff::DatabaseBusy
        :busy
      end
    end
    outcomes
  end

  # The next slot of a registered schedule. Reading it takes no write lock, so an idle tick doesn't either.
  def next_at(id) = @db.single_value("SELECT next_at FROM spin_jobs_recurring WHERE id = ?", [id]).to_i

  # Enqueues schedule's latest slot if its next one is still seen, the value read before.
  # One transaction: a crash or an error leaves neither the job nor the move.
  def advance(schedule, seen, now)
    return seen - now > schedule.every_ms ? :clock_behind : :idle if now < seen

    slot = schedule.latest(now)
    outcome = :lost
    @db.transaction(immediate: true) do
      moved = @db.write("UPDATE spin_jobs_recurring SET next_at = ? WHERE id = ? AND next_at = ?",
        [slot + schedule.every_ms, schedule.id, seen])
      outcome = enqueue(schedule, slot) ? :enqueued : :duplicate if moved == 1
    end
    outcome
  end

  # An operator's answer to :clock_behind: the next slot is again the first at or after now.
  # A slot whose job is still in the queue is not enqueued twice; one already pruned can be.
  def rewind(id)
    @schedules.each do |schedule|
      next unless schedule.id == id

      @db.write("UPDATE spin_jobs_recurring SET next_at = ? WHERE id = ?", [schedule.upcoming(@queue.clock.now_ms), id])
    end
    nil
  end

  private

  # False when the slot's job is there already.
  def enqueue(schedule, slot)
    id = @queue.enqueue("recurring:#{schedule.id}:#{slot}", schedule.handler, schedule.payload, run_at_ms: slot)
    !id.nil?
  end
end
