# frozen_string_literal: true

require_relative "lib/pgmq/version"

Gem::Specification.new do |spec|
  spec.name = "async-pgmq"
  spec.version = PGMQ::VERSION
  spec.authors = ["Jarek Plonski"]
  spec.email = ["jarek.github@gmail.com"]

  spec.summary = "Async-first Ruby client for PGMQ (PostgreSQL Message Queue)"
  spec.description = "A high-performance, async-first Ruby gem for PGMQ using the Socketry async ecosystem and fiber-based concurrency."
  spec.homepage = "https://github.com/jarekplonski/async-pgmq"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.2.0"

  spec.metadata["homepage_uri"] = spec.homepage
  spec.metadata["source_code_uri"] = "#{spec.homepage}/tree/main"
  spec.metadata["changelog_uri"] = "#{spec.homepage}/blob/main/CHANGELOG.md"
  spec.metadata["documentation_uri"] = "https://rubydoc.info/gems/async-pgmq"
  spec.metadata["bug_tracker_uri"] = "#{spec.homepage}/issues"
  spec.metadata["rubygems_mfa_required"] = "true"

  # Specify which files should be added to the gem when it is released.
  gemspec = File.basename(__FILE__)
  spec.files = IO.popen(%w[git ls-files -z], chdir: __dir__, err: IO::NULL) do |ls|
    ls.readlines("\x0", chomp: true).reject do |f|
      (f == gemspec) ||
        f.start_with?(*%w[bin/ Gemfile .gitignore test/])
    end
  end
  spec.bindir = "exe"
  spec.executables = spec.files.grep(%r{\Aexe/}) { |f| File.basename(f) }
  spec.require_paths = ["lib"]

  # Runtime dependencies
  spec.add_dependency "async", "~> 2.0"
  spec.add_dependency "async-pool", "~> 0.7"
  spec.add_dependency "pg", "~> 1.5"
  spec.add_dependency "oj", "~> 3.16"

  # Development dependencies
  spec.add_development_dependency "minitest", "~> 5.20"
  spec.add_development_dependency "rake", "~> 13.0"
  spec.add_development_dependency "rubocop", "~> 1.50"
  spec.add_development_dependency "yard", "~> 0.9"
end
