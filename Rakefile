# frozen_string_literal: true

require "bundler/gem_tasks"
require "minitest/test_task"

Minitest::TestTask.create(:test) do |t|
  t.libs << "test"
  t.libs << "lib"
  t.test_globs = ["test/**/*_test.rb", "test/**/test_*.rb"]
end

Minitest::TestTask.create(:unit) do |t|
  t.libs << "test"
  t.libs << "lib"
  t.test_globs = ["test/unit/**/*_test.rb", "test/unit/**/test_*.rb"]
end

Minitest::TestTask.create(:integration) do |t|
  t.libs << "test"
  t.libs << "lib"
  t.test_globs = ["test/integration/**/*_test.rb", "test/integration/**/test_*.rb"]
end

desc "Build the gem"
task :build do
  sh "gem build async-pgmq.gemspec"
end

desc "Install the gem locally"
task :install => :build do
  sh "gem install pkg/async-pgmq-*.gem"
end

desc "Clean build artifacts"
task :clean do
  sh "rm -rf pkg/*.gem"
end

desc "Generate YARD documentation"
task :doc do
  sh "yard doc"
end

task default: :test
