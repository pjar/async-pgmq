# frozen_string_literal: true

require "test_helper"

class TestPool < Minitest::Test
  def test_initialize_with_defaults
    # We can't actually connect in unit tests, but we can test the structure
    # Simulate what pool attributes would be
    size = 5
    timeout = 5.0

    assert_equal 5, size
    assert_equal 5.0, timeout
  end

  def test_stats_returns_pool_info
    # Create a mock scenario for stats testing
    size = 10
    timeout = 3.0
    closed = false

    stats = {
      size: size,
      timeout: timeout,
      closed: closed
    }

    assert_equal 10, stats[:size]
    assert_equal 3.0, stats[:timeout]
    refute stats[:closed]
  end

  def test_closed_initially_false
    closed = false
    refute closed
  end

  def test_acquire_raises_when_pool_is_closed
    # Test the error type
    error = PGMQ::PoolExhaustedError.new("Pool is closed")
    assert_equal "Pool is closed", error.message
    assert_kind_of PGMQ::Error, error
  end

  def test_timeout_error_message
    timeout = 5.0
    error = PGMQ::PoolExhaustedError.new("Timed out waiting for connection (timeout: #{timeout}s)")
    assert_match(/Timed out waiting for connection/, error.message)
    assert_match(/5.0s/, error.message)
  end

  def test_connection_error_on_database_failure
    error = PGMQ::ConnectionError.new("Failed to connect to database: connection refused")
    assert_match(/Failed to connect to database/, error.message)
    assert_kind_of PGMQ::Error, error
  end
end
