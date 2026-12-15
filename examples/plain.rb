# SpinJobs without Road: enqueue in a transaction, then work the queue once.
#
#   ruby -I lib -I "$SPINOFF_LIB" examples/plain.rb build/plain.sqlite3
#   $SPINEL_ROOT/bin/spinel --strict-require -I lib -I "$SPINOFF_LIB" examples/plain.rb -o build/plain
require "spin_jobs"

class Greet
  def perform(job) = puts("hello #{job.payload} (attempt #{job.attempt})")
end

path = ARGV.fetch(0)
[path, "#{path}-wal", "#{path}-shm"].each { |f| File.delete(f) if File.exist?(f) }
db = Spinoff.sqlite(path, journal_mode: "wal", busy_timeout: 2000)
SpinJobs.install(db)
queue = SpinJobs::Queue.new(db, SpinJobs::ManualClock.new(1_800_000_000_000))

db.transaction { queue.enqueue("greet-ada", "greet", "Ada") }
begin
  db.transaction do
    queue.enqueue("greet-bob", "greet", "Bob")
    raise ArgumentError, "roll back"
  end
rescue ArgumentError
end
puts "duplicate: #{queue.enqueue("greet-ada", "greet", "Ada").inspect}"

worker = SpinJobs::Worker.new(queue, SpinJobs::Registry.new.register("greet", Greet.new))
puts worker.work_once
puts worker.work_once
puts queue.counts.map { |state, n| "#{state}=#{n}" }.join(" ")
puts "version #{SpinJobs::VERSION}"
db.close
