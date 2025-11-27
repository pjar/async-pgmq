# frozen_string_literal: true

require "test_helper"

class TestConfiguration < Minitest::Test
  def setup
    PGMQ.reset_configuration!
  end

  def test_default_values
    # Temporarily clear DATABASE_URL to test default behavior
    original = ENV["DATABASE_URL"]
    ENV.delete("DATABASE_URL")
    PGMQ.reset_configuration!

    config = PGMQ.configuration

    assert_nil config.database_url
    assert_equal 5, config.pool_size
    assert_equal 5.0, config.pool_timeout
    assert_nil config.logger
    assert_equal false, config.log_queries
  ensure
    ENV["DATABASE_URL"] = original
    PGMQ.reset_configuration!
  end

  def test_configure_block
    PGMQ.configure do |config|
      config.database_url = "postgres://localhost/test"
      config.pool_size = 10
      config.pool_timeout = 10.0
      config.log_queries = true
    end

    assert_equal "postgres://localhost/test", PGMQ.configuration.database_url
    assert_equal 10, PGMQ.configuration.pool_size
    assert_equal 10.0, PGMQ.configuration.pool_timeout
    assert_equal true, PGMQ.configuration.log_queries
  end

  def test_database_url_from_env
    original = ENV["DATABASE_URL"]
    ENV["DATABASE_URL"] = "postgres://env_url/test"
    PGMQ.reset_configuration!

    assert_equal "postgres://env_url/test", PGMQ.configuration.database_url
  ensure
    ENV["DATABASE_URL"] = original
  end
end
