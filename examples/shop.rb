# A booking app and its job worker as one binary with two roles, on Road::CLI:
#
#   shop book NAME      the app: a booking and its confirmation job, in one transaction
#   shop jobs work      the worker process; also jobs once|counts|list|show|retry
#
#   SHOP_DB=build/shop.sqlite3 ruby -I lib -I "$SPINOFF_LIB" -I "$ROAD_LIB" examples/shop.rb book Ada
#   $SPINEL_ROOT/bin/spinel --strict-require -I lib -I "$SPINOFF_LIB" -I "$ROAD_LIB" examples/shop.rb -o build/shop
#
# SHOP_CLOCK_MS, when set, fixes the clock (for the transcript check in bin/check).
require_relative "../lib/spin_jobs"
require_relative "../lib/spin_jobs/road_cli"
require "road/cli"

# Opens the shop's database with the settings every connection needs.
class Connector
  def connect
    db = Spinoff.sqlite(ENV.fetch("SHOP_DB"), journal_mode: "wal", synchronous: "normal",
                        foreign_keys: true, busy_timeout: 2000)
    db.run("CREATE TABLE IF NOT EXISTS bookings (id INTEGER PRIMARY KEY, guest TEXT NOT NULL)")
    db.run("CREATE TABLE IF NOT EXISTS confirmations (booking_id INTEGER PRIMARY KEY, sent_to TEXT NOT NULL)")
    SpinJobs.install(db)
    db
  end
end

def clock
  fixed = ENV.fetch("SHOP_CLOCK_MS", "")
  fixed.empty? ? SpinJobs::SystemClock.new : SpinJobs::ManualClock.new(fixed.to_i)
end

# Sends a booking confirmation. Idempotent: a confirmation already recorded is not sent
# again, so running the job twice (after a crash) sends at most one. A guest named
# "nobody" fails, to show retries and a failed job.
class ConfirmHandler
  def initialize(connector) = @connector = connector

  def perform(job)
    booking = job.payload.to_i
    db = @connector.connect
    begin
      guest = db.single_value("SELECT guest FROM bookings WHERE id = ?", [booking])
      raise SpinJobs::Permanent, "booking #{booking} is gone" if guest.nil?
      raise ArgumentError, "mail server refused #{guest}" if guest == "nobody"
      db.write("INSERT INTO confirmations (booking_id, sent_to) VALUES (?, ?) ON CONFLICT DO NOTHING",
               [booking, guest])
    ensure
      db.close
    end
  end
end

connector = Connector.new
registry = SpinJobs::Registry.new.register("confirm", ConfirmHandler.new(connector))
cli = Road::CLI.new("shop")
cli.command("book", "Book for a guest and queue the confirmation") do |args|
  if args.length != 1
    $stderr.puts "usage: shop book NAME"
    2
  else
    db = connector.connect
    jobs = SpinJobs::Queue.new(db, clock)
    id = 0
    db.transaction do
      id = db[:bookings].insert(guest: args[0])
      jobs.enqueue("booking-#{id}-confirm", "confirm", id.to_s, max_attempts: 2)
    end
    db.close
    puts "booking #{id} for #{args[0]}"
    0
  end
end
SpinJobs::RoadCLI.register(cli, connector, registry, clock, lease_ms: 30_000, poll_ms: 200)
exit cli.run(ARGV)
