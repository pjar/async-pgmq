# frozen_string_literal: true

require_relative "../lib/async-pgmq"

# Example 1: Using a consumer with a processor block
def example_with_processor
  puts "=== Example 1: Consumer with Processor Block ==="

  Async do
    # Create client and queue
    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "consumer_example_#{Time.now.to_i}"
    queue = client.create_queue(queue_name)

    # Send some test messages
    puts "Sending 5 test messages..."
    5.times do |i|
      queue.send({ index: i, message: "Test message #{i}" })
    end

    # Create a consumer with a processor block
    puts "Starting consumer with processor..."
    consumer = queue.subscribe(vt: 30, poll_interval: 0.5) do |msg|
      puts "  Processing message #{msg.id}: #{msg.message.inspect}"
      sleep(0.1) # Simulate work
    end

    # Start the consumer
    consumer.start

    # Let it run for a few seconds
    sleep(3)

    # Stop the consumer
    puts "Stopping consumer..."
    consumer.stop

    # Cleanup
    client.drop_queue(queue_name)
    client.close

    puts "Example 1 complete!\n\n"
  end.wait
end

# Example 2: Using a consumer with the each interface
def example_with_each
  puts "=== Example 2: Consumer with Each Interface ==="

  Async do
    # Create client and queue
    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "consumer_each_#{Time.now.to_i}"
    queue = client.create_queue(queue_name)

    # Send some test messages
    puts "Sending 3 test messages..."
    3.times do |i|
      queue.send({ index: i, data: "Message #{i}" })
    end

    # Create a consumer without a processor
    puts "Starting consumer with each interface..."
    consumer = queue.subscribe(vt: 30, poll_interval: 0.5)

    # Start consuming with each
    task = Async do
      count = 0
      consumer.each do |msg|
        puts "  Received message #{msg.id}: #{msg.message.inspect}"

        # Manually delete the message after processing
        queue.delete(msg.id)

        count += 1
        break if count >= 3 # Stop after processing 3 messages
      end

      consumer.stop
    end

    task.wait

    # Cleanup
    client.drop_queue(queue_name)
    client.close

    puts "Example 2 complete!\n\n"
  end.wait
end

# Example 3: Long-running consumer with graceful shutdown
def example_long_running
  puts "=== Example 3: Long-Running Consumer with Graceful Shutdown ==="

  Async do
    # Create client and queue
    client = PGMQ::Client.new(
      database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
    )

    queue_name = "consumer_long_#{Time.now.to_i}"
    queue = client.create_queue(queue_name)

    # Create a consumer with error handling
    puts "Starting long-running consumer..."
    processed = 0
    consumer = queue.subscribe(vt: 30, poll_interval: 1.0) do |msg|
      puts "  Processing message #{msg.id}: #{msg.message.inspect}"
      processed += 1
    end

    # Start the consumer
    consumer.start

    # Simulate sending messages over time
    producer_task = Async do |task|
      5.times do |i|
        task.sleep(0.5)
        queue.send({ batch: 1, index: i })
        puts "Sent message #{i}"
      end
    end

    # Wait for producer to finish
    producer_task.wait

    # Give consumer time to process
    sleep(2)

    # Stop the consumer gracefully
    puts "Stopping consumer..."
    consumer.stop

    puts "Processed #{processed} messages"

    # Cleanup
    client.drop_queue(queue_name)
    client.close

    puts "Example 3 complete!\n\n"
  end.wait
end

# Run examples
if __FILE__ == $PROGRAM_NAME
  puts "PGMQ Consumer Examples\n"
  puts "=" * 50
  puts

  begin
    example_with_processor
    example_with_each
    example_long_running

    puts "All examples completed successfully!"
  rescue => e
    puts "Error: #{e.message}"
    puts e.backtrace.join("\n")
    exit 1
  end
end
