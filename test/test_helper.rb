# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)
require "async-pgmq"

require "minitest/autorun"
require "securerandom"

class AsyncTestCase < Minitest::Test
  def run_async(&block)
    Async(&block).wait
  end

  def setup
    @database_url = ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
  end

  def unique_queue_name
    "test_#{SecureRandom.hex(4)}"
  end
end
