# frozen_string_literal: true

require_relative "../test_helper"

class ConsumerUnitTest < Minitest::Test
  def setup
    @queue = Minitest::Mock.new
    @queue.expect(:name, "test_queue")
  end

  def test_consumer_initialization
    consumer = PGMQ::Consumer.new(@queue, vt: 30, poll_interval: 1.0)

    refute consumer.running?
    assert_nil consumer.task
  end

  def test_consumer_initialization_with_processor
    processor = ->(msg) { puts msg }
    consumer = PGMQ::Consumer.new(@queue, vt: 60, poll_interval: 2.0, &processor)

    refute consumer.running?
    assert_nil consumer.task
  end

  def test_consumer_initialization_with_custom_settings
    consumer = PGMQ::Consumer.new(@queue, vt: 120, poll_interval: 5.0)

    refute consumer.running?
    assert_nil consumer.task
  end

  def test_consumer_initialization_with_error_handling_options
    on_error = ->(error, type, context) { }
    on_connection_error = ->(error, attempt) { }
    on_processing_error = ->(error, message) { }

    consumer = PGMQ::Consumer.new(
      @queue,
      vt: 30,
      poll_interval: 1.0,
      max_retries: 10,
      base_backoff: 1.0,
      max_backoff: 60.0,
      on_error: on_error,
      on_connection_error: on_connection_error,
      on_processing_error: on_processing_error
    )

    refute consumer.running?
    assert_nil consumer.task
  end

  def test_consumer_exposes_task_attribute
    consumer = PGMQ::Consumer.new(@queue)

    assert_respond_to consumer, :task
    assert_nil consumer.task
  end

  def test_consumer_exposes_running_predicate
    consumer = PGMQ::Consumer.new(@queue)

    assert_respond_to consumer, :running?
    refute consumer.running?
  end

  def test_consumer_default_retry_configuration
    consumer = PGMQ::Consumer.new(@queue)

    # Verify defaults are applied
    assert_equal PGMQ::Consumer::DEFAULT_MAX_RETRIES, 5
    assert_equal PGMQ::Consumer::DEFAULT_BASE_BACKOFF, 0.5
    assert_equal PGMQ::Consumer::DEFAULT_MAX_BACKOFF, 30.0
  end
end
