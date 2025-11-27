# PGMQ Consumer Documentation

The `PGMQ::Consumer` class provides an async-first interface for consuming messages from a PGMQ queue using the Socketry async ecosystem.

## Overview

The Consumer class implements two primary patterns for message consumption:

1. **Processor Block Pattern**: Automatically processes messages with a provided block
2. **Stream Interface Pattern**: Yields messages to caller code via the `each` method

Both patterns leverage `Async::Queue` for thread-safe, async-aware message buffering.

## Features

- Async-first design using Ruby's `async` gem
- Configurable visibility timeout (VT) and poll interval
- Automatic batch processing (up to 10 messages per poll)
- Built-in error handling and recovery
- Graceful shutdown support
- Thread-safe message buffering with `Async::Queue`

## Usage

### Processor Block Pattern

The simplest way to consume messages is with a processor block:

```ruby
Async do
  client = PGMQ::Client.new(database_url: "postgres://...")
  queue = client.queue("my_queue")

  # Create consumer with processor block
  consumer = queue.subscribe(vt: 30, poll_interval: 1.0) do |msg|
    puts "Processing: #{msg.message.inspect}"
    # Message is automatically deleted after successful processing
  end

  # Start consuming
  consumer.start

  # Run for a while...
  sleep(60)

  # Stop gracefully
  consumer.stop
end.wait
```

### Stream Interface Pattern

For more control, use the `each` interface:

```ruby
Async do
  client = PGMQ::Client.new(database_url: "postgres://...")
  queue = client.queue("my_queue")

  # Create consumer without processor
  consumer = queue.subscribe(vt: 30, poll_interval: 1.0)

  # Process messages manually
  consumer.each do |msg|
    puts "Received: #{msg.message.inspect}"

    # Do custom processing...
    if process_successfully(msg)
      queue.delete(msg.id)
    else
      # Let it become visible again after VT expires
      queue.set_vt(msg.id, 0)
    end

    # Break when done
    break if should_stop?
  end

  consumer.stop
end.wait
```

## Configuration Options

### `vt` (Visibility Timeout)

The number of seconds a message remains invisible after being read. Default: `30`

```ruby
consumer = queue.subscribe(vt: 60) { |msg| ... }
```

If processing fails (exception is raised), the message will become visible again after the VT expires, allowing for automatic retry.

### `poll_interval`

The number of seconds to wait between polls when the queue is empty. Default: `1.0`

```ruby
consumer = queue.subscribe(poll_interval: 0.5) { |msg| ... }
```

Shorter intervals provide lower latency but increase database load. Longer intervals reduce load but increase latency.

### Error Handling Options

#### `max_retries`

Maximum number of consecutive connection errors before the consumer stops. Default: `5`

```ruby
consumer = PGMQ::Consumer.new(queue, max_retries: 10)
```

After reaching max retries, the consumer will stop automatically. Set to a higher value for more resilience.

#### `base_backoff`

Base backoff duration in seconds for exponential backoff on connection errors. Default: `0.5`

```ruby
consumer = PGMQ::Consumer.new(queue, base_backoff: 1.0)
```

The actual backoff time is calculated as: `base_backoff * (2 ^ (attempt - 1)) + jitter`

#### `max_backoff`

Maximum backoff duration in seconds. Default: `30.0`

```ruby
consumer = PGMQ::Consumer.new(queue, max_backoff: 60.0)
```

Caps the exponential backoff to prevent excessively long wait times.

#### `on_error`

General error callback for all types of errors.

```ruby
consumer = PGMQ::Consumer.new(
  queue,
  on_error: ->(error, type, context) {
    # type can be: :connection, :processing, or :general
    # context is the attempt number (for :connection) or message (for :processing)
    ErrorTracker.record(error, type: type, context: context)
  }
)
```

#### `on_connection_error`

Specific callback for connection and pool exhaustion errors.

```ruby
consumer = PGMQ::Consumer.new(
  queue,
  on_connection_error: ->(error, attempt) {
    Metrics.increment("consumer.connection_errors", tags: ["attempt:#{attempt}"])
    AlertService.notify("Consumer connection error", error) if attempt >= 3
  }
)
```

#### `on_processing_error`

Specific callback for message processing errors.

```ruby
consumer = PGMQ::Consumer.new(
  queue,
  on_processing_error: ->(error, message) {
    ErrorLogger.log(
      error: error,
      message_id: message.id,
      message_body: message.message
    )
    DeadLetterQueue.send(message) if message.read_ct > 3
  }
)
```

## API Reference

### `Consumer#initialize(queue, vt: 30, poll_interval: 1.0, max_retries: 5, base_backoff: 0.5, max_backoff: 30.0, on_error: nil, on_connection_error: nil, on_processing_error: nil, &processor)`

Creates a new consumer instance.

**Parameters:**
- `queue` - A `PGMQ::Queue` instance to consume from
- `vt` - Visibility timeout in seconds (default: 30)
- `poll_interval` - Seconds to wait between polls when queue is empty (default: 1.0)
- `max_retries` - Maximum consecutive connection errors before stopping (default: 5)
- `base_backoff` - Base backoff duration for exponential backoff (default: 0.5)
- `max_backoff` - Maximum backoff duration (default: 30.0)
- `on_error` - General error callback: `lambda { |error, type, context| ... }`
- `on_connection_error` - Connection error callback: `lambda { |error, attempt| ... }`
- `on_processing_error` - Processing error callback: `lambda { |error, message| ... }`
- `&processor` - Optional block to process each message

**Returns:** Consumer instance

### `Consumer#start`

Starts the consumer in an async task.

**Returns:** The async task
**Raises:** RuntimeError if consumer is already running

### `Consumer#stop`

Stops the consumer gracefully, waiting for the current batch to complete.

**Returns:** nil

### `Consumer#each(&block)`

Stream interface that yields messages to the provided block.

**Yields:** Each message as a `PGMQ::Message` instance
**Returns:** Enumerator if no block given
**Raises:** RuntimeError if consumer is already running

### `Consumer#running?`

Check if the consumer is currently running.

**Returns:** Boolean

### `Consumer#task`

Access the underlying async task.

**Returns:** `Async::Task` instance or nil

## Message Processing

### Automatic Deletion (Processor Pattern)

When using the processor block pattern, messages are automatically deleted after successful processing:

```ruby
consumer = queue.subscribe do |msg|
  # Process message...
  # Automatically deleted if no exception raised
end
```

If an exception is raised, the message is NOT deleted and will become visible again after the VT expires.

### Manual Deletion (Stream Pattern)

When using the `each` interface, you must manually delete messages:

```ruby
consumer.each do |msg|
  # Process message...
  queue.delete(msg.id) if success
end
```

## Error Handling

The consumer includes comprehensive, production-ready error handling with automatic retry logic and configurable callbacks.

### Error Types

#### 1. Connection Errors

Connection errors (`PGMQ::ConnectionError`, `PGMQ::PoolExhaustedError`) are handled with exponential backoff and retry:

- **Automatic retry** with exponential backoff
- **Jitter** to prevent thundering herd
- **Max retries** to prevent infinite loops
- **Automatic shutdown** after max retries exceeded

**Behavior:**
```
Attempt 1: Wait ~0.5s  (base_backoff)
Attempt 2: Wait ~1.0s  (base_backoff * 2)
Attempt 3: Wait ~2.0s  (base_backoff * 4)
Attempt 4: Wait ~4.0s  (base_backoff * 8)
Attempt 5: Wait ~8.0s  (base_backoff * 16)
...up to max_backoff (30s default)
```

Each wait time includes ±25% jitter to spread out retry attempts.

#### 2. Processing Errors

Processing errors (exceptions in your processor block) are handled gracefully:

- **Error is caught and logged**
- **Message is NOT deleted** (becomes visible after VT expires)
- **Consumer continues processing** next messages
- **Callback invoked** for monitoring/alerting

This allows messages to be automatically retried after the visibility timeout expires.

#### 3. General Errors

Unexpected errors in the consume loop are caught and logged:

- **Error is caught and logged**
- **Consumer backs off** for poll_interval duration
- **Consumer continues running**
- **Callback invoked** for monitoring

### Error Recovery

The consumer automatically resets its error counter on successful reads:

```ruby
# After a successful read:
@consecutive_errors = 0  # Reset counter
```

This means temporary connection issues won't cause permanent shutdown. The consumer only stops after `max_retries` **consecutive** failures.

### Graceful Shutdown on Errors

When max retries is exceeded:

1. Consumer logs the failure
2. Sets `@running = false`
3. Stops the consume loop
4. Allows current processing to complete
5. Task exits gracefully

### Configuring Error Handling

```ruby
consumer = PGMQ::Consumer.new(
  queue,
  max_retries: 10,        # Try 10 times before giving up
  base_backoff: 1.0,      # Start with 1s backoff
  max_backoff: 60.0,      # Cap at 60s backoff
  on_connection_error: ->(error, attempt) {
    # Monitor connection issues
    Metrics.increment("consumer.connection_errors")

    # Alert on repeated failures
    if attempt >= 5
      PagerDuty.alert("Consumer experiencing connection issues")
    end
  },
  on_processing_error: ->(error, message) {
    # Log processing failures
    ErrorLogger.log(
      error: error,
      message_id: message.id,
      read_count: message.read_ct
    )

    # Move to DLQ after multiple failures
    if message.read_ct > 5
      DeadLetterQueue.send(message)
      queue.delete(message.id)
    end
  },
  on_error: ->(error, type, context) {
    # General error tracking
    Sentry.capture_exception(error, extra: { type: type, context: context })
  }
)
```

### Logging

Configure a logger to see detailed error information:

```ruby
require "logger"

PGMQ.configure do |config|
  config.logger = Logger.new($stdout)
end
```

Error messages include:
- Error type and message
- Retry attempt number (for connection errors)
- Message ID (for processing errors)
- Stack trace (first 5 lines for processing errors, full for others)
- Backoff duration (for connection errors)

Example log output:
```
[PGMQ::Consumer] Connection error (attempt 1/5): Connection lost
[PGMQ::Consumer] Backing off for 0.52s before retry
[PGMQ::Consumer] Connection error (attempt 2/5): Connection lost
[PGMQ::Consumer] Backing off for 1.18s before retry
[PGMQ::Consumer] Max retries (5) reached. Stopping consumer.
```

### Best Practices

1. **Set appropriate max_retries** based on your infrastructure:
   - Cloud databases: 10-15 retries (handle longer outages)
   - Local databases: 3-5 retries (fail fast)

2. **Configure backoff based on workload**:
   - High-priority queues: Lower base_backoff (0.1-0.5s)
   - Background jobs: Higher base_backoff (1-2s)

3. **Use callbacks for observability**:
   - Send metrics to monitoring systems
   - Alert on repeated failures
   - Track error patterns

4. **Implement Dead Letter Queues**:
   - Move messages that fail repeatedly
   - Prevents poison messages from blocking the queue
   - Allows manual inspection/reprocessing

5. **Monitor read_ct** (read count):
   - Messages track how many times they've been read
   - Use this to implement retry limits
   - Move to DLQ after threshold

## Batch Processing

The consumer reads up to 10 messages per poll by default. This provides efficient batch processing while limiting memory usage.

Messages are processed sequentially within each batch:

```ruby
# Internally, the consumer does:
messages = queue.read(vt: @vt, limit: 10)
messages.each do |msg|
  process_message(msg)
end
```

## Graceful Shutdown

The `stop` method provides graceful shutdown:

```ruby
consumer.start

# Later...
consumer.stop # Waits for current batch to complete
```

The shutdown process:
1. Sets `@running = false`
2. Waits for the current task to complete
3. Enqueues a nil sentinel value for `each` consumers
4. Clears the task reference

## Implementation Details

### Async Integration

The consumer uses proper async patterns:

- `Async do |task|` for async context
- `task.sleep()` for async-aware sleeping
- `Async::Queue` for thread-safe message buffering
- Proper task lifecycle management

### Queue Operations

All queue operations (`read`, `delete`) are already async-aware through the connection pool:

```ruby
# In Pool#acquire
Async::Task.current.with_timeout(@timeout) do
  @controller.acquire(&block)
end
```

This means the consumer naturally integrates with the async ecosystem without additional wrapping.

## Performance Considerations

### Poll Interval vs Latency

- Lower poll_interval = lower latency, higher DB load
- Higher poll_interval = higher latency, lower DB load
- Default (1.0s) provides good balance for most use cases

### Batch Size

The consumer reads 10 messages per poll by default. This is hardcoded but provides:
- Efficient batching for high-throughput scenarios
- Reasonable memory usage
- Good balance between throughput and latency

### Visibility Timeout

Choose VT based on your processing time:
- Too short: Messages re-appear before processing completes
- Too long: Failed messages take longer to retry
- Rule of thumb: VT = 2-3x average processing time

## Advanced Patterns

### Multiple Consumers

Run multiple consumers on the same queue for parallel processing:

```ruby
Async do |task|
  5.times do
    task.async do
      consumer = queue.subscribe { |msg| process(msg) }
      consumer.start
      sleep(60)
      consumer.stop
    end
  end
end.wait
```

### Consumer Pool with Backpressure

Limit concurrent processing using a semaphore:

```ruby
semaphore = Async::Semaphore.new(10)

consumer = queue.subscribe do |msg|
  semaphore.acquire do
    # Process with limited concurrency
    process(msg)
  end
end
```

### Dynamic Rate Limiting

Adjust poll interval based on queue depth:

```ruby
consumer = queue.subscribe(poll_interval: 1.0) do |msg|
  process(msg)
end

# Monitor and adjust
task = Async do |t|
  loop do
    metrics = queue.metrics
    depth = metrics["queue_length"].to_i

    # Adjust poll interval based on depth
    consumer.instance_variable_set(:@poll_interval, depth > 100 ? 0.1 : 1.0)

    t.sleep(10)
  end
end
```

## Testing

### Unit Tests

Mock the queue for unit testing:

```ruby
def test_consumer_creation
  queue = Minitest::Mock.new
  consumer = PGMQ::Consumer.new(queue, vt: 30)

  assert_equal 30, consumer.instance_variable_get(:@vt)
  refute consumer.running?
end
```

### Integration Tests

Use a real database for integration testing:

```ruby
def test_consumer_processes_messages
  run_async do
    queue = client.create_queue("test")
    queue.send({ test: true })

    processed = []
    consumer = queue.subscribe { |msg| processed << msg }
    consumer.start
    sleep(2)
    consumer.stop

    assert_equal 1, processed.length
  end
end
```

## Troubleshooting

### Consumer not processing messages

1. Check queue has messages: `queue.metrics`
2. Verify VT hasn't made messages invisible
3. Check for errors in logs
4. Ensure consumer is running: `consumer.running?`

### Messages being processed multiple times

1. VT is too short for processing time
2. Processing is raising exceptions
3. Messages not being deleted

### High database load

1. Reduce poll_interval (fewer polls when idle)
2. Check for polling in tight loops
3. Monitor connection pool usage

### Consumer won't stop

1. Check for blocking operations in processor
2. Ensure `stop` is called from async context
3. Look for infinite loops in processor

## Examples

See `examples/consumer_example.rb` for complete working examples:

1. Consumer with processor block
2. Consumer with each interface
3. Long-running consumer with graceful shutdown

Run with:
```bash
ruby examples/consumer_example.rb
```
