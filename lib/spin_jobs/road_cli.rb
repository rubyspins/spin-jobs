# Optional: SpinJobs commands on a Road::CLI (road/cli, Road 0.4.3 or later). Nothing in
# spin_jobs.rb needs Road; require this file only in a binary that has a Road::CLI.
#
#   cli = Road::CLI.new("shop")
#   SpinJobs::RoadCLI.register(cli, Connector.new, registry)   # connector.connect -> Spinoff db
#   (a fourth argument replaces the clock, for tests)
#
# Adds:
#   jobs work           work until SIGTERM (the worker process)
#   jobs once           claim and run at most one job, print the outcome
#   jobs counts         jobs per state
#   jobs list STATE     up to 50 jobs in STATE, payloads redacted
#   jobs show ID        one job, payload redacted
#   jobs retry ID       make a failed job pending again
#   jobs dismiss ID NOTE   settle a failed job by hand: done, with NOTE as its last error
module SpinJobs
  module RoadCLI
    def self.register(cli, connector, registry, clock = SystemClock.new, lease_ms: 60_000, poll_ms: 1000, on_event: nil)
      cli.command("jobs work", "Run queued jobs until SIGTERM") do |args|
        db = connector.connect
        Worker.new(Queue.new(db, clock), registry, lease_ms: lease_ms, poll_ms: poll_ms, on_event: on_event).run
        db.close
        0
      end
      cli.command("jobs once", "Run at most one due job") do |args|
        db = connector.connect
        outcome = Worker.new(Queue.new(db, clock), registry, lease_ms: lease_ms, on_event: on_event).work_once
        db.close
        puts outcome
        outcome == :failed ? 1 : 0
      end
      cli.command("jobs counts", "Jobs per state") do |args|
        db = connector.connect
        Queue.new(db, clock).counts.each { |state, n| puts "#{state} #{n}" }
        db.close
        0
      end
      cli.command("jobs list", "Jobs in a state (pending, running, done, failed)") do |args|
        if args.length != 1 || ![PENDING, RUNNING, DONE, FAILED].include?(args[0])
          $stderr.puts "usage: jobs list pending|running|done|failed"
          2
        else
          db = connector.connect
          Queue.new(db, clock).list(args[0]).each { |info| puts info }
          db.close
          0
        end
      end
      cli.command("jobs show", "One job by id, payload redacted") do |args|
        RoadCLI.with_id(args) do |id|
          db = connector.connect
          info = Queue.new(db, clock).info(id)
          db.close
          puts info.nil? ? "no job #{id}" : info.to_s
          info.nil? ? 1 : 0
        end
      end
      cli.command("jobs retry", "Make a failed job pending again") do |args|
        RoadCLI.with_id(args) do |id|
          db = connector.connect
          ok = Queue.new(db, clock).retry_failed(id)
          db.close
          puts ok ? "job #{id} is pending" : "job #{id} is not failed"
          ok ? 0 : 1
        end
      end
      cli.command("jobs dismiss", "Settle a failed job by hand, with a note") do |args|
        if args.length < 2 || !args[0].match?(/\A\d+\z/)
          $stderr.puts "usage: jobs dismiss ID NOTE"
          2
        else
          id = args[0].to_i
          db = connector.connect
          ok = Queue.new(db, clock).dismiss(id, args[1, args.length - 1].join(" "))
          db.close
          puts ok ? "job #{id} is dismissed" : "job #{id} is not failed"
          ok ? 0 : 1
        end
      end
      cli
    end

    def self.with_id(args)
      unless args.length == 1 && args[0].match?(/\A\d+\z/)
        $stderr.puts "usage: jobs show|retry ID"
        return 2
      end
      yield args[0].to_i
    end
  end
end
