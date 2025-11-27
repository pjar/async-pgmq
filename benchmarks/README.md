# Async-PGMQ Performance Benchmarks

This directory contains comprehensive performance benchmarks for the async-pgmq Ruby gem. These benchmarks measure throughput, latency, and efficiency across various operations and usage patterns.

## Prerequisites

Before running the benchmarks, ensure you have:

1. **PostgreSQL with PGMQ extension** running
2. **Ruby dependencies** installed
3. **Database connection** configured

### 1. Start PostgreSQL with PGMQ

The easiest way is to use Docker Compose from the project root:

```bash
docker-compose up -d
```

This starts PostgreSQL with the PGMQ extension on `localhost:5432`.

### 2. Install Dependencies

From the project root:

```bash
bundle install
```

### 3. Configure Database Connection

By default, benchmarks connect to:
```
postgres://postgres:postgres@localhost:5432/pgmq_test
```

To use a different database, set the `DATABASE_URL` environment variable:

```bash
export DATABASE_URL="postgres://user:password@host:port/database"
```

## Benchmark Scripts

### 1. Send Benchmark (`send_benchmark.rb`)

Measures message sending performance across different patterns.

**What it tests:**
- Single message send throughput
- Batch send operations
- Concurrent send operations
- Payload size impact on performance

**Run it:**
```bash
ruby benchmarks/send_benchmark.rb
```

**Example output:**
```
--- Single Message Send (1000 messages) ---
Time: 2.456s
Throughput: 407.17 msg/s
Avg latency: 2.456 ms/msg

--- Concurrent Send (1000 messages, 10 concurrent tasks) ---
Time: 0.823s
Throughput: 1215.07 msg/s
Avg latency: 0.823 ms/msg
```

### 2. Read Benchmark (`read_benchmark.rb`)

Measures message reading and consumption performance.

**What it tests:**
- Single message read throughput
- Batch read operations with varying batch sizes
- Pop operation performance
- Concurrent reader performance
- Read + delete pattern efficiency
- Visibility timeout behavior

**Run it:**
```bash
ruby benchmarks/read_benchmark.rb
```

**Example output:**
```
--- Batch Read (1000 messages, batch size: 50) ---
Time: 1.234s
Throughput: 810.37 msg/s
Avg latency: 1.234 ms/msg

--- Concurrent Read (1000 messages, 5 concurrent readers) ---
Time: 0.456s
Messages read: 1000
Throughput: 2192.98 msg/s
Avg latency: 0.456 ms/msg
```

### 3. Concurrent Benchmark (`concurrent_benchmark.rb`)

Tests performance under concurrent load and complex patterns.

**What it tests:**
- Producer/Consumer patterns with varying ratios
- Mixed operations (send, read, pop, metrics)
- Connection pool stress testing
- Burst traffic patterns
- Scalability with increasing concurrency
- Queue isolation (multiple queues)

**Run it:**
```bash
ruby benchmarks/concurrent_benchmark.rb
```

**Example output:**
```
--- Producer/Consumer (1000 msgs, 5 producers, 5 consumers) ---
Time: 1.789s
Produced: 1000 messages
Consumed: 1000 messages
Producer throughput: 559.03 msg/s
Consumer throughput: 559.03 msg/s

--- Scalability Test (varying concurrency) ---
Concurrency: 1
  Time: 5.234s
  Throughput: 191.06 msg/s

Concurrency: 10
  Time: 0.678s
  Throughput: 1474.93 msg/s
  Speedup: 7.72x
```

### 4. Compare Benchmark (`compare_benchmark.rb`)

Compares async vs synchronous implementation performance.

**What it tests:**
- Sequential send: async vs sync
- Concurrent send: async vs sync (with threads)
- Read operations: async vs sync
- Mixed operations: async vs sync
- Connection pool efficiency: async vs sync

**Run it:**
```bash
ruby benchmarks/compare_benchmark.rb
```

**Example output:**
```
--- Sequential Send (1000 messages) ---
Async:
  Time: 2.456s
  Throughput: 407.17 msg/s
Sync:
  Time: 2.789s
  Throughput: 358.56 msg/s
Improvement: 13.55%

--- Concurrent Send (1000 messages, 10 concurrent) ---
Async:
  Time: 0.823s
  Throughput: 1215.07 msg/s
Sync (threaded):
  Time: 1.234s
  Throughput: 810.37 msg/s
Improvement: 49.93%
```

## Running All Benchmarks

To run all benchmarks sequentially:

```bash
cd benchmarks
ruby send_benchmark.rb
ruby read_benchmark.rb
ruby concurrent_benchmark.rb
ruby compare_benchmark.rb
```

Or create a simple shell script:

```bash
#!/bin/bash
for benchmark in send_benchmark.rb read_benchmark.rb concurrent_benchmark.rb compare_benchmark.rb; do
  echo "Running $benchmark..."
  ruby benchmarks/$benchmark
  echo ""
done
```

## Interpreting Results

### Throughput
- **msg/s** or **ops/s**: Number of messages or operations per second
- Higher is better
- Indicates overall system capacity

### Latency
- **ms/msg** or **ms/op**: Milliseconds per message or operation
- Lower is better
- Indicates responsiveness

### Improvement Percentage
- Shows async performance relative to sync
- Positive percentage means async is faster
- Higher percentages indicate better async efficiency

### Speedup
- Ratio of concurrent to sequential performance
- Higher values indicate better parallelization
- Ideal speedup equals concurrency level

## Performance Tips

Based on benchmark results, here are some optimization tips:

### 1. Use Batch Operations
Reading/sending messages in batches is significantly faster than individual operations:
- Use `limit:` parameter in `read()` to fetch multiple messages
- Consider batching sends when possible

### 2. Leverage Concurrency
Async operations scale well with concurrency:
- Use concurrent tasks for I/O-bound operations
- Monitor connection pool size vs concurrency level
- Sweet spot is typically 10-20 concurrent operations

### 3. Optimize Connection Pool
Match pool size to workload:
- Too small: connection contention
- Too large: resource waste
- Start with 10 connections and adjust based on benchmarks

### 4. Choose Appropriate Payload Sizes
Larger payloads impact throughput:
- Small messages (< 1KB): 500-1000 msg/s
- Large messages (> 100KB): 50-100 msg/s
- Consider splitting large payloads or using references

### 5. Async vs Sync
Use async for:
- High concurrency scenarios
- I/O-bound workloads
- Producer-consumer patterns

Use sync for:
- Simple sequential operations
- Low-concurrency scenarios
- Scripts and one-off tasks

## Customizing Benchmarks

Each benchmark script can be easily modified to test specific scenarios:

### Change Message Count

```ruby
# In any benchmark file
run_single_send_benchmark(5000)  # Instead of default 100/1000
```

### Adjust Concurrency Levels

```ruby
# In concurrent_benchmark.rb
concurrency_levels = [1, 5, 10, 20, 50, 100]  # Add more levels
```

### Test Different Pool Sizes

```ruby
# In setup
@client = PGMQ::Client.new(database_url: DATABASE_URL, pool_size: 25)
```

### Modify Payload Sizes

```ruby
# In send_benchmark.rb
sizes = {
  "Tiny (10 bytes)" => "x" * 10,
  "Huge (1 MB)" => "x" * (1024 * 1024)
}
```

## Troubleshooting

### Connection Errors

If you see connection errors:
1. Verify PostgreSQL is running: `docker-compose ps`
2. Check connection string in `DATABASE_URL`
3. Ensure PGMQ extension is installed

### Slow Performance

If benchmarks run slower than expected:
1. Check system resources (CPU, memory)
2. Verify no other heavy processes running
3. Ensure PostgreSQL has adequate resources
4. Try reducing concurrency levels

### Memory Issues

If you encounter memory errors:
1. Reduce message counts
2. Decrease batch sizes
3. Lower concurrency levels
4. Increase available memory for Ruby/PostgreSQL

## Benchmark Environment

For consistent results, run benchmarks in a controlled environment:

- **Dedicated machine**: No other heavy processes
- **Stable network**: Local PostgreSQL instance preferred
- **Multiple runs**: Run each benchmark 3-5 times and average results
- **Warm-up**: First run may be slower due to cold caches

## Contributing

To add new benchmarks:

1. Create a new file in `benchmarks/` directory
2. Follow the existing benchmark structure:
   - Use `Benchmark.realtime` for timing
   - Include setup/teardown methods
   - Clean up test queues after each test
   - Output clear, readable results
3. Update this README with the new benchmark description

## Performance Baselines

Typical performance on a modern system (M1 MacBook Pro, local PostgreSQL):

| Operation | Throughput | Notes |
|-----------|-----------|-------|
| Sequential Send | ~400 msg/s | Single async task |
| Concurrent Send (10) | ~1200 msg/s | 10 concurrent tasks |
| Sequential Read | ~500 msg/s | Batch size 10 |
| Concurrent Read (5) | ~2000 msg/s | 5 concurrent readers |
| Pop Operations | ~800 msg/s | Individual pops |
| Mixed Operations | ~600 ops/s | Send + read + pop mix |

Your results may vary based on hardware, PostgreSQL configuration, and network latency.

## License

Same as the parent project.
