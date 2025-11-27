# frozen_string_literal: true

require "test_helper"

class TestErrors < Minitest::Test
  def test_error_hierarchy
    assert PGMQ::Error < StandardError
    assert PGMQ::ConnectionError < PGMQ::Error
    assert PGMQ::QueueNotFoundError < PGMQ::Error
    assert PGMQ::QueueExistsError < PGMQ::Error
    assert PGMQ::MessageNotFoundError < PGMQ::Error
    assert PGMQ::InvalidQueueNameError < PGMQ::Error
    assert PGMQ::TransactionError < PGMQ::Error
    assert PGMQ::TimeoutError < PGMQ::Error
    assert PGMQ::PoolExhaustedError < PGMQ::Error
  end

  def test_errors_can_be_raised_with_message
    error = PGMQ::QueueNotFoundError.new("Queue 'orders' not found")
    assert_equal "Queue 'orders' not found", error.message
  end

  def test_errors_can_be_caught_by_parent
    raised = false
    begin
      raise PGMQ::ConnectionError, "Connection failed"
    rescue PGMQ::Error
      raised = true
    end
    assert raised
  end
end
