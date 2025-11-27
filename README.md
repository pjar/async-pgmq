# Async::PGMQ

[![Ruby Version](https://img.shields.io/badge/ruby-%3E%3D%203.2.0-ruby.svg)](https://www.ruby-lang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A high-performance, async-first Ruby client for [PGMQ](https://github.com/tembo-io/pgmq) (PostgreSQL Message Queue). Built on the Socketry async ecosystem and fiber-based concurrency, this gem provides both async and synchronous interfaces for working with PGMQ.

## Features

- **Async-first design** with fiber-based concurrency using the `async` gem
- **Synchronous wrapper** for traditional blocking operations
- **Connection pooling** with automatic connection management
- **Streaming consumer** with automatic error handling and retry logic
- **Comprehensive error handling** with exponential backoff
- **Type-safe message handling** with automatic JSON serialization
- **Full PGMQ support** including delayed messages, visibility timeouts, and message archiving

## Installation

Add this line to your application's Gemfile:

```ruby
gem 'async-pgmq'
```

And then execute:

```bash
bundle install
```

Or install it yourself:

```bash
gem install async-pgmq
```

## Quick Start

### Async Usage

```ruby
require 'async-pgmq'
require 'async'

Async do
  # Create a client
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")

  # Create a queue
  queue = client.create_queue("tasks")

  # Send a message
  msg_id = queue.send({ task: "process_order", order_id: 123 })
  puts "Sent message: #{msg_id}"

  # Read messages
  messages = queue.read(vt: 30, limit: 5)
  messages.each do |msg|
    puts "Processing: #{msg.message.inspect}"
    # Do work...
    queue.delete(msg.id)
  end

  # Clean up
  client.close
end
```

### Synchronous Usage

```ruby
require 'async-pgmq'

# Create a synchronous client
client = PGMQ::Sync::Client.new(database_url: "postgres://localhost/mydb")

# Create a queue
queue = client.create_queue("tasks")

# Send a message
msg_id = queue.send({ task: "send_email", to: "user@example.com" })
puts "Sent message: #{msg_id}"

# Read and process messages
messages = queue.read(vt: 30, limit: 10)
messages.each do |msg|
  puts "Processing: #{msg.message.inspect}"
  # Do work...
  queue.delete(msg.id)
end

# Clean up
client.close
```

## Configuration

You can configure PGMQ globally:

```ruby
require 'async-pgmq'

PGMQ.configure do |config|
  config.database_url = "postgres://localhost/mydb"
  config.pool_size = 10                  # Maximum connections in pool (default: 5)
  config.pool_timeout = 10.0             # Connection acquisition timeout (default: 5.0)
  config.logger = Logger.new($stdout)    # Optional logger (default: nil)
  config.log_queries = true              # Log SQL queries (default: false)
end

# Now you can create clients without passing database_url
client = PGMQ::Client.new
```

Alternatively, use environment variables:

```bash
export DATABASE_URL="postgres://localhost/mydb"
```

```ruby
# Client will automatically use DATABASE_URL
client = PGMQ::Client.new
```

## Queue Operations

### Creating and Managing Queues

```ruby
client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")

# Create a queue
queue = client.create_queue("orders")

# Get a reference to an existing queue
queue = client.queue("orders")
# Or use the shorthand
queue = client["orders"]

# List all queues
queues = client.list_queues
# => ["orders", "notifications", "events"]

# Drop a queue
client.drop_queue("old_queue")
```

### Queue Metrics

```ruby
queue = client.queue("orders")

# Get queue metrics
metrics = queue.metrics
puts "Queue depth: #{metrics['queue_length']}"
puts "Newest message age: #{metrics['newest_msg_age_sec']}s"
puts "Oldest message age: #{metrics['oldest_msg_age_sec']}s"
puts "Total messages: #{metrics['total_messages']}"
```

### Purging a Queue

```ruby
queue = client.queue("orders")

# Delete all messages
count = queue.purge
puts "Deleted #{count} messages"
```

## Message Operations

### Sending Messages

```ruby
queue = client.queue("tasks")

# Send a simple message
msg_id = queue.send({ task: "process_data", id: 123 })

# Send a delayed message (visible after 60 seconds)
msg_id = queue.send({ task: "reminder" }, delay: 60)

# Messages can be any JSON-serializable object
msg_id = queue.send([1, 2, 3, 4, 5])
msg_id = queue.send("simple string")
msg_id = queue.send({
  user_id: 456,
  action: "update_profile",
  data: { name: "John", email: "john@example.com" }
})
```

### Reading Messages

```ruby
queue = client.queue("tasks")

# Read a single message with 30 second visibility timeout
messages = queue.read(vt: 30)
msg = messages.first

if msg
  puts "Message ID: #{msg.id}"
  puts "Payload: #{msg.message.inspect}"
  puts "Read count: #{msg.read_count}"
  puts "Age: #{msg.age.round} seconds"

  # Process the message
  process_task(msg.message)

  # Delete when done
  queue.delete(msg.id)
end

# Read multiple messages
messages = queue.read(vt: 60, limit: 10)
messages.each do |msg|
  # Process each message
  queue.delete(msg.id)
end
```

### Pop (Read and Delete)

```ruby
queue = client.queue("tasks")

# Atomically read and delete a message
msg = queue.pop

if msg
  puts "Got message: #{msg.message.inspect}"
  # Message is already deleted from queue
end
```

### Deleting Messages

```ruby
queue = client.queue("tasks")
messages = queue.read(vt: 30)

messages.each do |msg|
  begin
    process(msg.message)
    # Delete on success
    queue.delete(msg.id)
  rescue => e
    puts "Error processing message #{msg.id}: #{e.message}"
    # Message will become visible again after VT expires
  end
end
```

### Archiving Messages

```ruby
queue = client.queue("tasks")
messages = queue.read(vt: 30)

messages.each do |msg|
  # Archive instead of delete to keep a record
  queue.archive(msg.id)
end
```

### Extending Visibility Timeout

```ruby
queue = client.queue("tasks")
messages = queue.read(vt: 30)
msg = messages.first

# Start processing
process_start(msg.message)

# Need more time? Extend the visibility timeout
queue.set_vt(msg.id, 60)

# Continue processing
process_continue(msg.message)
```

## Streaming Consumer

The consumer provides automatic polling, error handling, retry logic, and graceful shutdown.

### Basic Consumer with Auto-Delete

```ruby
require 'async-pgmq'
require 'async'

Async do
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.queue("tasks")

  # Create a consumer with a processing block
  consumer = queue.subscribe(vt: 30, poll_interval: 1.0) do |msg|
    puts "Processing: #{msg.message.inspect}"
    # Your processing logic here
    # Message is automatically deleted after successful processing
  end

  # Start consuming
  consumer.start

  # Let it run for a while
  sleep 60

  # Stop gracefully (waits for current message to finish)
  consumer.stop

  client.close
end
```

### Consumer with Error Handling

```ruby
require 'async-pgmq'
require 'async'
require 'logger'

logger = Logger.new($stdout)

Async do
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.queue("tasks")

  consumer = PGMQ::Consumer.new(
    queue,
    vt: 30,
    poll_interval: 1.0,
    max_retries: 5,
    base_backoff: 0.5,
    max_backoff: 30.0,
    on_error: ->(error, type, context) {
      logger.error("Error (#{type}): #{error.message}")
    },
    on_connection_error: ->(error, attempt) {
      logger.warn("Connection error on attempt #{attempt}: #{error.message}")
    },
    on_processing_error: ->(error, message) {
      logger.error("Failed to process message #{message.id}: #{error.message}")
      # Message will automatically retry after VT expires
    }
  ) do |msg|
    process_message(msg.message)
  end

  consumer.start

  # Run until interrupted
  trap("INT") { consumer.stop }

  consumer.task.wait
  client.close
end
```

### Stream Interface (Manual Delete)

For more control, use the stream interface where you manually delete messages:

```ruby
require 'async-pgmq'
require 'async'

Async do
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.queue("tasks")

  # Create consumer without a processor block
  consumer = queue.subscribe(vt: 30, poll_interval: 1.0)

  # Process messages manually
  consumer.each do |msg|
    begin
      puts "Processing: #{msg.message.inspect}"
      process(msg.message)

      # Must manually delete
      queue.delete(msg.id)
    rescue => e
      puts "Error: #{e.message}"
      # Message will retry after VT expires
    end
  end

  client.close
end
```

### Consumer with Concurrency

Process multiple messages concurrently using async tasks:

```ruby
require 'async-pgmq'
require 'async'

Async do |task|
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.queue("tasks")

  consumer = queue.subscribe(vt: 30) do |msg|
    # Spawn a new task for each message
    task.async do
      puts "Processing message #{msg.id}"
      process_message(msg.message)
      # Auto-deleted on success
    end
  end

  consumer.start
  consumer.task.wait

  client.close
end
```

## Error Handling

### Error Types

The gem provides specific error types for different failure scenarios:

```ruby
require 'async-pgmq'

begin
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.create_queue("my_queue")

rescue PGMQ::ConnectionError => e
  # Database connection failed
  puts "Connection error: #{e.message}"

rescue PGMQ::InvalidQueueNameError => e
  # Queue name doesn't match /\A[a-zA-Z_][a-zA-Z0-9_]*\z/
  puts "Invalid queue name: #{e.message}"

rescue PGMQ::PoolExhaustedError => e
  # No available connections in pool
  puts "Pool exhausted: #{e.message}"

rescue PGMQ::TimeoutError => e
  # Operation timed out
  puts "Timeout: #{e.message}"

rescue PGMQ::Error => e
  # Base error class for all PGMQ errors
  puts "PGMQ error: #{e.message}"
end
```

### Retry Pattern

```ruby
require 'async-pgmq'
require 'async'

def process_with_retry(queue, max_retries: 3)
  messages = queue.read(vt: 30)

  messages.each do |msg|
    retries = 0

    begin
      process_message(msg.message)
      queue.delete(msg.id)
    rescue => e
      retries += 1

      if retries < max_retries && msg.read_count < max_retries
        # Let it retry via visibility timeout
        puts "Message #{msg.id} will retry (attempt #{msg.read_count}/#{max_retries})"
      else
        # Max retries reached, archive or handle specially
        puts "Message #{msg.id} failed permanently: #{e.message}"
        queue.archive(msg.id)
      end
    end
  end
end

Async do
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.queue("tasks")

  loop do
    process_with_retry(queue, max_retries: 3)
    sleep 1
  end
end
```

### Dead Letter Queue Pattern

```ruby
require 'async-pgmq'
require 'async'

Async do
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")

  main_queue = client.queue("tasks")
  dlq = client.create_queue("tasks_dlq")

  MAX_RETRIES = 3

  consumer = main_queue.subscribe(vt: 30) do |msg|
    begin
      process_message(msg.message)
      # Success - message auto-deleted
    rescue => e
      if msg.read_count >= MAX_RETRIES
        # Move to dead letter queue
        dlq.send(msg.message)
        puts "Moved message #{msg.id} to DLQ after #{msg.read_count} attempts"
      else
        # Will retry via visibility timeout
        raise e
      end
    end
  end

  consumer.start
  consumer.task.wait

  client.close
end
```

## Performance Tips

### Connection Pooling

Configure an appropriate pool size for your workload:

```ruby
# For high-concurrency workloads
PGMQ.configure do |config|
  config.database_url = "postgres://localhost/mydb"
  config.pool_size = 20
  config.pool_timeout = 10.0
end

client = PGMQ::Client.new
```

### Batch Processing

Process messages in batches for better throughput:

```ruby
queue = client.queue("tasks")

loop do
  # Read up to 100 messages at once
  messages = queue.read(vt: 60, limit: 100)

  break if messages.empty?

  messages.each do |msg|
    process(msg.message)
    queue.delete(msg.id)
  end
end
```

### Concurrent Processing

Use async tasks to process messages concurrently:

```ruby
require 'async'
require 'async/semaphore'

Async do |task|
  client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  queue = client.queue("tasks")

  # Limit concurrency to 10 tasks
  semaphore = Async::Semaphore.new(10)

  loop do
    messages = queue.read(vt: 60, limit: 20)
    break if messages.empty?

    messages.each do |msg|
      semaphore.async do
        process_message(msg.message)
        queue.delete(msg.id)
      end
    end

    # Wait for all tasks to complete
    semaphore.wait
  end

  client.close
end
```

### Visibility Timeout Strategy

Choose appropriate visibility timeouts:

- **Short VT (5-30s)**: Fast retries for quick tasks
- **Medium VT (30-300s)**: Standard processing time
- **Long VT (300-3600s)**: Long-running tasks

```ruby
# Quick tasks - retry soon if failed
fast_queue = client.queue("notifications")
messages = fast_queue.read(vt: 10)

# Long tasks - give plenty of time
slow_queue = client.queue("reports")
messages = slow_queue.read(vt: 600)
```

### Using Transactions

For operations that need atomicity:

```ruby
client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")

Async do
  client.transaction do |conn|
    # All operations in this block are atomic
    conn.execute("INSERT INTO ...", [])
    conn.execute("UPDATE ...", [])
  end
end
```

## Development

After checking out the repo, run `bin/setup` to install dependencies. Then, run `rake test` to run the tests. You can also run `bin/console` for an interactive prompt.

To install this gem onto your local machine, run `bundle exec rake install`.

## Contributing

Bug reports and pull requests are welcome on GitHub at https://github.com/jarekplonski/async-pgmq.

1. Fork it
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Commit your changes (`git commit -am 'Add some feature'`)
4. Push to the branch (`git push origin my-new-feature`)
5. Create new Pull Request

## License

The gem is available as open source under the terms of the [MIT License](https://opensource.org/licenses/MIT).

## Related Projects

- [PGMQ](https://github.com/tembo-io/pgmq) - PostgreSQL Message Queue
- [async](https://github.com/socketry/async) - Composable asynchronous I/O framework for Ruby
- [pg](https://github.com/ged/ruby-pg) - PostgreSQL client library for Ruby
