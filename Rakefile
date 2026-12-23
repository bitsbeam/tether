# frozen_string_literal: true

require "bundler/gem_tasks"
require "rspec/core/rake_task"

RSpec::Core::RakeTask.new(:spec)

require "rubocop/rake_task"

RuboCop::RakeTask.new

desc "Validate RBS signatures"
task :rbs do
  sh "rbs -I sig -r uri -r socket -r openssl -r zlib validate"
end

desc "Run the specs in fibers of a scheduled thread"
task :fiber do
  sh({ "FIBER_SCHEDULER" => "1" }, "bundle exec rspec")
end

task default: %i[spec rubocop rbs]
