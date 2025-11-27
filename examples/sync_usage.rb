# frozen_string_literal: true

require_relative "../lib/async-pgmq"

# Example 1: Basic synchronous queue operations
def example_basic_operations
  puts "=== Example 1: Basic Synchronous Operations ==="

  # Create a synchronous client - no Async blocks needed!
  client = PGMQ::Sync::Client.new(
    database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
  )

  queue_name = "sync_example_#{Time.now.to_i}"
  queue = client.create_queue(queue_name)

  # Send messages synchronously
  puts "Sending 5 messages..."
  5.times do |i|
    msg_id = queue.send({ index: i, message: "Sync message #{i}" })
    puts "  Sent message ID: #{msg_id}"
  end

  # Read messages synchronously
  puts "\nReading messages..."
  messages = queue.read(vt: 30, limit: 3)
  messages.each do |msg|
    puts "  Read message #{msg.id}: #{msg.message.inspect}"
  end

  # Delete a specific message
  if messages.any?
    deleted = queue.delete(messages.first.id)
    puts "\nDeleted message #{messages.first.id}: #{deleted}"
  end

  # Pop a message
  puts "\nPopping a message..."
  msg = queue.pop
  if msg
    puts "  Popped message #{msg.id}: #{msg.message.inspect}"
  else
    puts "  No messages available"
  end

  # Check remaining messages
  remaining = queue.read(vt: 30, limit: 10)
  puts "\nRemaining messages: #{remaining.size}"

  # Purge the queue
  purged = queue.purge
  puts "Purged #{purged} messages"

  # Cleanup
  client.drop_queue(queue_name)
  client.close

  puts "Example 1 complete!\n\n"
end

# Example 2: Working with multiple queues
def example_multiple_queues
  puts "=== Example 2: Multiple Queues ==="

  client = PGMQ::Sync::Client.new(
    database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
  )

  # Create multiple queues
  orders_queue = client.create_queue("sync_orders_#{Time.now.to_i}")
  notifications_queue = client.create_queue("sync_notifications_#{Time.now.to_i}")

  # Send to different queues
  puts "Sending to orders queue..."
  orders_queue.send({ order_id: 1001, customer: "Alice", total: 99.99 })
  orders_queue.send({ order_id: 1002, customer: "Bob", total: 149.99 })

  puts "Sending to notifications queue..."
  notifications_queue.send({ type: "email", recipient: "alice@example.com" })
  notifications_queue.send({ type: "sms", recipient: "+1234567890" })

  # List all queues
  puts "\nAll queues:"
  queues = client.list_queues
  queues.each { |q| puts "  - #{q}" }

  # Process messages from each queue
  puts "\nProcessing orders:"
  orders_queue.read(limit: 10).each do |msg|
    puts "  Order #{msg.message['order_id']} for #{msg.message['customer']}"
    orders_queue.delete(msg.id)
  end

  puts "\nProcessing notifications:"
  notifications_queue.read(limit: 10).each do |msg|
    puts "  Notification: #{msg.message['type']} to #{msg.message['recipient']}"
    notifications_queue.delete(msg.id)
  end

  # Cleanup
  client.drop_queue(orders_queue.name)
  client.drop_queue(notifications_queue.name)
  client.close

  puts "Example 2 complete!\n\n"
end

# Example 3: Message archiving and delayed messages
def example_advanced_features
  puts "=== Example 3: Advanced Features ==="

  client = PGMQ::Sync::Client.new(
    database_url: ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
  )

  queue_name = "sync_advanced_#{Time.now.to_i}"
  queue = client.create_queue(queue_name)

  # Send a delayed message
  puts "Sending a delayed message (5 seconds)..."
  delayed_id = queue.send({ task: "cleanup", scheduled: true }, delay: 5)
  puts "  Delayed message ID: #{delayed_id}"

  # Send regular messages
  puts "\nSending regular messages..."
  3.times do |i|
    queue.send({ task: "process", index: i })
  end

  # Try to read - delayed message won't appear yet
  puts "\nReading messages (delayed message shouldn't appear yet)..."
  messages = queue.read(limit: 10)
  puts "  Found #{messages.size} messages"

  # Archive a message instead of deleting it
  if messages.any?
    msg = messages.first
    puts "\nArchiving message #{msg.id}..."
    archived = queue.archive(msg.id)
    puts "  Archived: #{archived}"
  end

  # Delete remaining messages
  messages[1..].each do |msg|
    queue.delete(msg.id)
  end

  # Wait for delayed message
  puts "\nWaiting 6 seconds for delayed message..."
  sleep(6)

  # Now the delayed message should be available
  delayed_messages = queue.read(limit: 10)
  puts "Found #{delayed_messages.size} messages (should include delayed message)"
  delayed_messages.each do |msg|
    puts "  Message: #{msg.message.inspect}"
    queue.delete(msg.id)
  end

  # Cleanup
  client.drop_queue(queue_name)
  client.close

  puts "Example 3 complete!\n\n"
end

# Run examples
if __FILE__ == $PROGRAM_NAME
  puts "PGMQ Synchronous Usage Examples\n"
  puts "=" * 50
  puts "These examples demonstrate using PGMQ synchronously"
  puts "without needing to understand async/await patterns.\n"
  puts

  begin
    example_basic_operations
    example_multiple_queues
    example_advanced_features

    puts "All examples completed successfully!"
  rescue => e
    puts "Error: #{e.message}"
    puts e.backtrace.join("\n")
    exit 1
  end
end
