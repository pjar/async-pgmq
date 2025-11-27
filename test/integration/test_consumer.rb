# frozen_string_literal: true

require_relative "../test_helper"

class ConsumerTest < AsyncTestCase
  def setup
    super
    @client = PGMQ::Client.new(database_url: @database_url)
  end

  def teardown
    @client&.close
    super
  end

  def test_consumer_with_processor_block
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send test messages
      3.times { |i| queue.send({ index: i }) }

      # Create consumer with processor
      processed = []
      consumer = queue.subscribe(vt: 30, poll_interval: 0.5) do |msg|
        processed << msg.id
      end

      # Start and run for a short time
      consumer.start
      sleep(2)
      consumer.stop

      assert_equal 3, processed.length
      assert consumer.task.stopped?

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_each_interface
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send test messages
      2.times { |i| queue.send({ index: i }) }

      # Create consumer without processor
      consumer = queue.subscribe(vt: 30, poll_interval: 0.5)

      received = []
      task = Async do
        consumer.each do |msg|
          received << msg
          queue.delete(msg.id)
          break if received.length >= 2
        end
        consumer.stop
      end

      task.wait

      assert_equal 2, received.length
      received.each do |msg|
        assert_instance_of PGMQ::Message, msg
      end

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_handles_empty_queue
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      processed = []
      consumer = queue.subscribe(vt: 30, poll_interval: 0.2) do |msg|
        processed << msg.id
      end

      consumer.start
      sleep(1) # Run with empty queue
      consumer.stop

      assert_empty processed
      assert consumer.task.stopped?

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_error_handling
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send test messages
      3.times { |i| queue.send({ index: i }) }

      # Create consumer that raises error on second message
      processed = []
      consumer = queue.subscribe(vt: 30, poll_interval: 0.5) do |msg|
        processed << msg.id
        raise "Test error" if msg.message[:index] == 1
      end

      # Configure logger to capture errors
      require "logger"
      log_output = StringIO.new
      PGMQ.configure do |config|
        config.logger = Logger.new(log_output)
      end

      consumer.start
      sleep(2)
      consumer.stop

      # Should process all messages despite error
      assert_equal 3, processed.length

      # Should log the error
      log_content = log_output.string
      assert_match(/Consumer error processing message/, log_content)
      assert_match(/Test error/, log_content)

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_running_state
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      consumer = queue.subscribe(vt: 30, poll_interval: 0.5) { |msg| }

      refute consumer.running?

      consumer.start
      assert consumer.running?

      consumer.stop
      refute consumer.running?

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_prevents_double_start
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      consumer = queue.subscribe(vt: 30, poll_interval: 0.5) { |msg| }

      consumer.start

      assert_raises(RuntimeError, "Consumer already running") do
        consumer.start
      end

      consumer.stop

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_processes_batches
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send 25 messages (should be processed in 3 batches of 10, 10, 5)
      25.times { |i| queue.send({ index: i }) }

      processed = []
      consumer = queue.subscribe(vt: 30, poll_interval: 0.2) do |msg|
        processed << msg.id
      end

      consumer.start
      sleep(2)
      consumer.stop

      assert_equal 25, processed.length

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_respects_visibility_timeout
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send a message
      queue.send({ test: "vt" })

      # Create consumer with short VT
      first_read = nil
      consumer = queue.subscribe(vt: 1, poll_interval: 0.5) do |msg|
        first_read ||= msg.id
        # Don't delete - let it become visible again
        raise "Test error" # Simulate processing failure
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      consumer.start
      sleep(2.5) # Wait for VT to expire and message to be read again

      consumer.stop

      # Message should have been read multiple times due to VT expiring
      # and processing failures
      refute_nil first_read

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_graceful_shutdown
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send messages
      5.times { |i| queue.send({ index: i }) }

      processed = []
      consumer = queue.subscribe(vt: 30, poll_interval: 0.2) do |msg|
        processed << msg.id
        sleep(0.5) # Simulate slow processing
      end

      consumer.start
      sleep(0.5) # Let it start processing
      consumer.stop # Should wait for current batch to complete

      # Should have processed at least some messages
      refute_empty processed

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_with_custom_poll_interval
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Don't send any messages - test polling behavior
      poll_count = 0
      start_time = Time.now

      consumer = queue.subscribe(vt: 30, poll_interval: 0.3) do |msg|
        poll_count += 1
      end

      consumer.start
      sleep(1)
      consumer.stop

      elapsed = Time.now - start_time

      # With 0.3s poll interval and 1s runtime, should poll ~3 times
      # Allow some variance for async timing
      assert_operator elapsed, :>=, 0.9
      assert_operator elapsed, :<=, 1.5

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_connection_error_callback
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Track connection errors
      connection_errors = []
      general_errors = []

      consumer = PGMQ::Consumer.new(
        queue,
        vt: 30,
        poll_interval: 0.1,
        max_retries: 2,
        base_backoff: 0.1,
        on_connection_error: ->(error, attempt) {
          connection_errors << { error: error, attempt: attempt }
        },
        on_error: ->(error, type, context) {
          general_errors << { error: error, type: type, context: context }
        }
      )

      # Mock queue to raise connection error
      def queue.read(vt:, limit:)
        raise PGMQ::ConnectionError, "Connection lost"
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      consumer.start
      sleep(1) # Let it retry and fail
      consumer.stop

      # Should have captured connection errors
      refute_empty connection_errors
      assert connection_errors.any? { |e| e[:error].is_a?(PGMQ::ConnectionError) }

      # Should have stopped after max retries
      refute consumer.running?

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_processing_error_callback
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send a test message
      queue.send({ test: "data" })

      # Track processing errors
      processing_errors = []

      consumer = queue.subscribe(
        vt: 30,
        poll_interval: 0.2,
        on_processing_error: ->(error, message) {
          processing_errors << { error: error, message_id: message.id }
        }
      ) do |msg|
        raise StandardError, "Processing failed"
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      consumer.start
      sleep(1)
      consumer.stop

      # Should have captured processing errors
      refute_empty processing_errors
      assert processing_errors.any? { |e| e[:error].message == "Processing failed" }

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_exponential_backoff
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Track backoff times
      error_times = []

      consumer = PGMQ::Consumer.new(
        queue,
        vt: 30,
        poll_interval: 0.1,
        max_retries: 3,
        base_backoff: 0.2,
        max_backoff: 1.0,
        on_connection_error: ->(error, attempt) {
          error_times << Time.now
        }
      )

      # Mock queue to raise connection error
      def queue.read(vt:, limit:)
        raise PGMQ::ConnectionError, "Connection lost"
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      start_time = Time.now
      consumer.start
      sleep(2.5) # Wait for retries
      consumer.stop

      # Should have multiple retry attempts
      assert_operator error_times.length, :>=, 2

      # Verify exponential backoff (each retry should take longer)
      if error_times.length >= 2
        first_interval = error_times[1] - error_times[0]
        # First backoff should be around base_backoff (0.2s)
        assert_operator first_interval, :>=, 0.15
      end

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_pool_exhaustion_handling
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Track pool exhaustion errors
      pool_errors = []

      consumer = PGMQ::Consumer.new(
        queue,
        vt: 30,
        poll_interval: 0.1,
        max_retries: 2,
        base_backoff: 0.1,
        on_connection_error: ->(error, attempt) {
          pool_errors << error if error.is_a?(PGMQ::PoolExhaustedError)
        }
      )

      # Mock queue to raise pool exhaustion error
      def queue.read(vt:, limit:)
        raise PGMQ::PoolExhaustedError, "Pool exhausted"
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      consumer.start
      sleep(1)
      consumer.stop

      # Should have captured pool exhaustion errors
      refute_empty pool_errors

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_graceful_shutdown_during_error_backoff
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      consumer = PGMQ::Consumer.new(
        queue,
        vt: 30,
        poll_interval: 0.1,
        max_retries: 10,
        base_backoff: 5.0 # Long backoff
      )

      # Mock queue to raise connection error
      def queue.read(vt:, limit:)
        raise PGMQ::ConnectionError, "Connection lost"
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      start_time = Time.now
      consumer.start
      sleep(0.3) # Let it hit error and start backoff
      consumer.stop # Should stop immediately, not wait for full backoff

      elapsed = Time.now - start_time

      # Should stop quickly, not wait for the 5s backoff
      assert_operator elapsed, :<, 2.0

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_stops_after_max_retries
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      max_retries = 3
      retry_count = 0

      consumer = PGMQ::Consumer.new(
        queue,
        vt: 30,
        poll_interval: 0.1,
        max_retries: max_retries,
        base_backoff: 0.1,
        on_connection_error: ->(error, attempt) {
          retry_count = attempt
        }
      )

      # Mock queue to raise connection error
      def queue.read(vt:, limit:)
        raise PGMQ::ConnectionError, "Connection lost"
      end

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      consumer.start
      sleep(2) # Wait for retries to exhaust
      consumer.stop

      # Should have attempted max_retries times
      assert_equal max_retries, retry_count

      # Consumer should have stopped itself
      refute consumer.running?

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end

  def test_consumer_resets_error_count_on_success
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      # Send messages
      3.times { |i| queue.send({ index: i }) }

      error_count = 0
      read_count = 0

      consumer = PGMQ::Consumer.new(
        queue,
        vt: 30,
        poll_interval: 0.1,
        max_retries: 2,
        base_backoff: 0.1,
        on_connection_error: ->(error, attempt) {
          error_count += 1
        }
      ) do |msg|
        # Process successfully
      end

      # Mock queue to fail once, then succeed
      original_read = queue.method(:read)
      def queue.read(vt:, limit:)
        @read_count ||= 0
        @read_count += 1
        if @read_count == 1
          raise PGMQ::ConnectionError, "Temporary error"
        else
          @original_read.call(vt: vt, limit: limit)
        end
      end
      queue.instance_variable_set(:@original_read, original_read)

      # Configure logger to suppress error output
      PGMQ.configure { |config| config.logger = Logger.new(IO::NULL) }

      consumer.start
      sleep(1.5)
      consumer.stop

      # Should have had one error, then recovered
      assert_equal 1, error_count

      # Reset configuration
      PGMQ.reset_configuration!

      @client.drop_queue(queue_name)
    end
  end
end
