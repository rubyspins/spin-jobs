require_relative "lib/spin_jobs/version"

Gem::Specification.new do |s|
  s.name = "spin-jobs"
  s.version = SpinJobs::VERSION
  s.summary = "Durable background jobs in the app's own SQLite or PostgreSQL database, for CRuby and Spinel"
  s.description = "A job queue on spin-off. Enqueue in the app's transaction, run jobs in a " \
                  "worker process, at least once. Compiles natively with Spinel."
  s.authors = ["SpinJobs contributors"]
  s.license = "MIT"
  s.homepage = "https://github.com/rubyspins/spin-jobs"
  s.metadata = { "changelog_uri" => "https://github.com/rubyspins/spin-jobs/blob/main/CHANGELOG.md",
                "source_code_uri" => "https://github.com/rubyspins/spin-jobs",
"rubygems_mfa_required" => "true" }
  s.files = Dir["lib/**/*.rb"] + Dir["sig/**/*.rbs"] + Dir["spin_jobs/*.rb"] + ["spin_jobs.rb", "spin-jobs.rb", "README.md", "LICENSE",
                                                                                "CHANGELOG.md"]
  s.required_ruby_version = ">= 3.3"
  s.add_dependency "spin-off", ">= 0.9.0", "< 1"
  # rbs -I sig validate checks the signatures in sig/ (CI runs it).
  s.add_development_dependency "rbs", ">= 3.4", "< 5"
end
