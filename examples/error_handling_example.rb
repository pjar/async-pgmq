# frozen_string_literal: true

require_relative "../lib/async-pgmq"
require "logger"

# Example demonstrating robust error handling in PGMQ::Consumer

# Example 1: Connection error handling with retry and backoff
def example_connection_error_handling
  puts "=== Example 1: Connection Error Handling with Retry ==="

  Async do
    # Configure logging to see error messages
    PGMQ.configure do |config|
      config.logger = Logger.new($stdout)
      config.logger.level = Logger::INFO
    end

    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "error_example_#{Time.now.to_i}"
    queue = client.create_queue(queue_name)

    # Track connection errors
    connection_errors = []

    consumer = PGMQ::Consumer.new(
      queue,
      vt: 30,
      poll_interval: 0.5,
      max_retries: 3,           # Stop after 3 consecutive connection errors
      base_backoff: 0.5,        # Start with 0.5s backoff
      max_backoff: 10.0,        # Cap at 10s backoff
      on_connection_error: ->(error, attempt) {
        connection_errors << { error: error, attempt: attempt }
        puts "CONNECTION ERROR - Attempt #{attempt}: #{error.message}"
      }
    ) do |msg|
      puts "Processing: #{msg.message.inspect}"
    end

    consumer.start

    # Simulate running for a bit
    sleep(2)

    consumer.stop

    puts "Consumer stopped. Total connection errors: #{connection_errors.length}"

    # Cleanup
    client.drop_queue(queue_name)
    client.close

    puts "Example 1 complete!\n\n"
  end.wait
end

# Example 2: Processing error handling with dead letter queue
def example_processing_error_handling
  puts "=== Example 2: Processing Error Handling with Dead Letter Queue ==="

  Async do
    # Configure logging
    PGMQ.configure do |config|
      config.logger = Logger.new($stdout)
      config.logger.level = Logger::INFO
    end

    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "processing_errors_#{Time.now.to_i}"
    dlq_name = "dlq_#{Time.now.to_i}"

    queue = client.create_queue(queue_name)
    dlq = client.create_queue(dlq_name)

    # Send test messages (some will fail)
    puts "Sending 5 test messages..."
    5.times do |i|
      queue.send({ index: i, should_fail: i == 2 })
    end

    # Track processing errors
    processing_errors = []
    failed_messages = []

    consumer = PGMQ::Consumer.new(
      queue,
      vt: 2,  # Short VT for quick retry
      poll_interval: 0.5,
      on_processing_error: ->(error, message) {
        processing_errors << { error: error, message_id: message.id }
        puts "PROCESSING ERROR - Message #{message.id}: #{error.message}"
        puts "  Read count: #{message.read_ct}"

        # Move to DLQ after 3 failed attempts
        if message.read_ct >= 3
          puts "  Moving message #{message.id} to DLQ"
          dlq.send(message.message.merge(original_id: message.id, error: error.message))
          queue.delete(message.id)
          failed_messages << message.id
        end
      }
    ) do |msg|
      # Simulate processing that fails for specific messages
      if msg.message[:should_fail]
        raise StandardError, "Simulated processing failure"
      end

      puts "Successfully processed: #{msg.message.inspect}"
    end

    consumer.start

    # Let it run and process messages (including retries)
    sleep(8)

    consumer.stop

    puts "\nProcessing complete!"
    puts "  Total processing errors: #{processing_errors.length}"
    puts "  Messages moved to DLQ: #{failed_messages.length}"

    # Check DLQ
    dlq_messages = dlq.read(vt: 30, limit: 10)
    puts "  Messages in DLQ: #{dlq_messages.length}"
    dlq_messages.each do |msg|
      puts "    - Original ID: #{msg.message[:original_id]}, Error: #{msg.message[:error]}"
    end

    # Cleanup
    client.drop_queue(queue_name)
    client.drop_queue(dlq_name)
    client.close

    puts "Example 2 complete!\n\n"
  end.wait
end

# Example 3: Comprehensive error monitoring with metrics
def example_error_monitoring
  puts "=== Example 3: Comprehensive Error Monitoring ==="

  Async do
    # Configure logging
    PGMQ.configure do |config|
      config.logger = Logger.new($stdout)
      config.logger.level = Logger::INFO
    end

    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "monitoring_#{Time.now.to_i}"
    queue = client.create_queue(queue_name)

    # Send test messages
    puts "Sending 10 test messages..."
    10.times do |i|
      queue.send({ index: i, data: "Message #{i}" })
    end

    # Error metrics
    metrics = {
      connection_errors: 0,
      processing_errors: 0,
      general_errors: 0,
      messages_processed: 0
    }

    consumer = PGMQ::Consumer.new(
      queue,
      vt: 30,
      poll_interval: 0.5,
      max_retries: 5,
      base_backoff: 1.0,
      max_backoff: 30.0,
      on_error: ->(error, type, context) {
        # General error callback - catches all errors
        case type
        when :connection
          metrics[:connection_errors] += 1
          puts "METRIC: connection_error (attempt #{context})"
        when :processing
          metrics[:processing_errors] += 1
          puts "METRIC: processing_error (message_id #{context.id})"
        when :general
          metrics[:general_errors] += 1
          puts "METRIC: general_error"
        end

        # In production, you would send these to your monitoring system:
        # StatsD.increment("pgmq.consumer.errors", tags: ["type:#{type}"])
        # Sentry.capture_exception(error, extra: { type: type, context: context })
      },
      on_connection_error: ->(error, attempt) {
        puts "CONNECTION ALERT: Attempt #{attempt}/5"

        # Alert on repeated failures
        if attempt >= 3
          puts "ALERT: Consumer experiencing connection issues!"
          # PagerDuty.trigger(...)
        end
      },
      on_processing_error: ->(error, message) {
        puts "PROCESSING ALERT: Message #{message.id} failed (read_ct: #{message.read_ct})"

        # Alert on poison messages
        if message.read_ct >= 5
          puts "ALERT: Poison message detected! Message #{message.id}"
          # PagerDuty.trigger(...)
        end
      }
    ) do |msg|
      puts "Processing message #{msg.id}"
      metrics[:messages_processed] += 1

      # Simulate occasional processing errors
      if msg.message[:index] % 7 == 0
        raise StandardError, "Simulated error for testing"
      end
    end

    consumer.start

    # Run for a bit
    sleep(5)

    consumer.stop

    puts "\n=== Final Metrics ==="
    puts "Messages Processed: #{metrics[:messages_processed]}"
    puts "Connection Errors: #{metrics[:connection_errors]}"
    puts "Processing Errors: #{metrics[:processing_errors]}"
    puts "General Errors: #{metrics[:general_errors]}"

    # Cleanup
    client.drop_queue(queue_name)
    client.close

    puts "Example 3 complete!\n\n"
  end.wait
end

# Example 4: Graceful shutdown during error backoff
def example_graceful_shutdown
  puts "=== Example 4: Graceful Shutdown During Error Backoff ==="

  Async do
    PGMQ.configure do |config|
      config.logger = Logger.new($stdout)
      config.logger.level = Logger::INFO
    end

    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "shutdown_#{Time.now.to_i}"
    queue = client.create_queue(queue_name)

    consumer = PGMQ::Consumer.new(
      queue,
      vt: 30,
      poll_interval: 0.5,
      max_retries: 10,
      base_backoff: 5.0,  # Long backoff to test shutdown
      max_backoff: 60.0
    ) do |msg|
      puts "Processing: #{msg.message.inspect}"
    end

    consumer.start

    puts "Consumer started. Will stop in 2 seconds..."
    sleep(2)

    puts "Stopping consumer (should be immediate, not wait for backoff)..."
    start_time = Time.now
    consumer.stop
    elapsed = Time.now - start_time

    puts "Consumer stopped in #{elapsed.round(2)}s"
    puts "Graceful shutdown works correctly!" if elapsed < 1.0

    # Cleanup
    client.drop_queue(queue_name)
    client.close

    puts "Example 4 complete!\n\n"
  end.wait
end

# Run examples
if __FILE__ == $PROGRAM_NAME
  puts "PGMQ Error Handling Examples\n"
  puts "=" * 50
  puts

  begin
    example_connection_error_handling
    example_processing_error_handling
    example_error_monitoring
    example_graceful_shutdown

    puts "All error handling examples completed successfully!"
  rescue => e
    puts "Error: #{e.message}"
    puts e.backtrace.join("\n")
    exit 1
  end
end
