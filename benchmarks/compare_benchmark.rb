#!/usr/bin/env ruby
# frozen_string_literal: true

require "bundler/setup"
require "async"
require "async-pgmq"
require "benchmark"

# Benchmark comparing async vs sync performance
class CompareBenchmark
  QUEUE_NAME = "bench_compare_queue"
  DATABASE_URL = ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/pgmq_test")

  def setup_async
    puts "Setting up async client..."
    Async do
      client = PGMQ::Client.new(database_url: DATABASE_URL, pool_size: 10)

      begin
        client.drop_queue(QUEUE_NAME)
      rescue StandardError
        nil
      end

      queue = client.create_queue(QUEUE_NAME)
      puts "Async queue created: #{QUEUE_NAME}"

      [client, queue]
    end
  end

  def setup_sync
    puts "Setting up sync client..."
    client = PGMQ::Sync::Client.new(database_url: DATABASE_URL, pool_size: 10)

    begin
      client.drop_queue(QUEUE_NAME)
    rescue StandardError
      nil
    end

    queue = client.create_queue(QUEUE_NAME)
    puts "Sync queue created: #{QUEUE_NAME}"

    [client, queue]
  end

  def teardown_async(client)
    puts "Cleaning up async client..."
    Async do
      client.drop_queue(QUEUE_NAME)
      client.close
    end
  end

  def teardown_sync(client)
    puts "Cleaning up sync client..."
    client.drop_queue(QUEUE_NAME)
    client.close
  end

  def run_async_send(queue, count)
    Async do
      time = Benchmark.realtime do
        count.times do |i|
          queue.send({ index: i, data: "async message #{i}" })
        end
      end

      throughput = count / time
      [time, throughput]
    end
  end

  def run_sync_send(queue, count)
    time = Benchmark.realtime do
      count.times do |i|
        queue.send({ index: i, data: "sync message #{i}" })
      end
    end

    throughput = count / time
    [time, throughput]
  end

  def run_async_concurrent_send(queue, count, concurrency)
    Async do
      time = Benchmark.realtime do
        tasks = []

        count.times do |i|
          tasks << Async do
            queue.send({ index: i, data: "async concurrent #{i}" })
          end

          if tasks.size >= concurrency
            tasks.shift.wait
          end
        end

        tasks.each(&:wait)
      end

      throughput = count / time
      [time, throughput]
    end
  end

  def run_sync_concurrent_send(queue, count, concurrency)
    # Sync implementation using threads for comparison
    time = Benchmark.realtime do
      threads = []
      messages_per_thread = count / concurrency
      remainder = count % concurrency

      concurrency.times do |thread_num|
        thread_messages = messages_per_thread
        thread_messages += 1 if thread_num < remainder

        threads << Thread.new do
          thread_messages.times do |i|
            index = (thread_num * messages_per_thread) + i
            queue.send({ index: index, data: "sync concurrent #{index}" })
          end
        end
      end

      threads.each(&:join)
    end

    throughput = count / time
    [time, throughput]
  end

  def compare_send_performance
    puts "\n" + "=" * 60
    puts "SEND PERFORMANCE COMPARISON"
    puts "=" * 60

    message_counts = [100, 500, 1000]

    message_counts.each do |count|
      puts "\n--- Sequential Send (#{count} messages) ---"

      # Async
      async_client, async_queue = setup_async
      async_time, async_throughput = run_async_send(async_queue, count)
      async_queue.purge
      teardown_async(async_client)

      puts "Async:"
      puts "  Time: #{async_time.round(3)}s"
      puts "  Throughput: #{async_throughput.round(2)} msg/s"

      # Sync
      sync_client, sync_queue = setup_sync
      sync_time, sync_throughput = run_sync_send(sync_queue, count)
      sync_queue.purge
      teardown_sync(sync_client)

      puts "Sync:"
      puts "  Time: #{sync_time.round(3)}s"
      puts "  Throughput: #{sync_throughput.round(2)} msg/s"

      improvement = ((async_throughput - sync_throughput) / sync_throughput * 100).round(2)
      puts "Improvement: #{improvement}%"
    end
  end

  def compare_concurrent_send_performance
    puts "\n" + "=" * 60
    puts "CONCURRENT SEND PERFORMANCE COMPARISON"
    puts "=" * 60

    count = 1000
    concurrency_levels = [5, 10, 20]

    concurrency_levels.each do |concurrency|
      puts "\n--- Concurrent Send (#{count} messages, #{concurrency} concurrent) ---"

      # Async
      async_client, async_queue = setup_async
      async_time, async_throughput = run_async_concurrent_send(async_queue, count, concurrency)
      async_queue.purge
      teardown_async(async_client)

      puts "Async:"
      puts "  Time: #{async_time.round(3)}s"
      puts "  Throughput: #{async_throughput.round(2)} msg/s"

      # Sync (with threads)
      sync_client, sync_queue = setup_sync
      sync_time, sync_throughput = run_sync_concurrent_send(sync_queue, count, concurrency)
      sync_queue.purge
      teardown_sync(sync_client)

      puts "Sync (threaded):"
      puts "  Time: #{sync_time.round(3)}s"
      puts "  Throughput: #{sync_throughput.round(2)} msg/s"

      improvement = ((async_throughput - sync_throughput) / sync_throughput * 100).round(2)
      puts "Improvement: #{improvement}%"
    end
  end

  def compare_read_performance
    puts "\n" + "=" * 60
    puts "READ PERFORMANCE COMPARISON"
    puts "=" * 60

    count = 500

    puts "\n--- Read Operations (#{count} messages) ---"

    # Async
    async_client, async_queue = setup_async
    Async do
      count.times { |i| async_queue.send({ index: i, data: "message #{i}" }) }
    end

    async_time = Async do
      read_count = 0
      Benchmark.realtime do
        while read_count < count
          messages = async_queue.read(vt: 5, limit: 10)
          messages.each { |msg| async_queue.delete(msg.id) }
          read_count += messages.size
        end
      end
    end

    async_throughput = count / async_time
    teardown_async(async_client)

    puts "Async:"
    puts "  Time: #{async_time.round(3)}s"
    puts "  Throughput: #{async_throughput.round(2)} msg/s"

    # Sync
    sync_client, sync_queue = setup_sync
    count.times { |i| sync_queue.send({ index: i, data: "message #{i}" }) }

    read_count = 0
    sync_time = Benchmark.realtime do
      while read_count < count
        messages = sync_queue.read(vt: 5, limit: 10)
        messages.each { |msg| sync_queue.delete(msg.id) }
        read_count += messages.size
      end
    end

    sync_throughput = count / sync_time
    teardown_sync(sync_client)

    puts "Sync:"
    puts "  Time: #{sync_time.round(3)}s"
    puts "  Throughput: #{sync_throughput.round(2)} msg/s"

    improvement = ((async_throughput - sync_throughput) / sync_throughput * 100).round(2)
    puts "Improvement: #{improvement}%"
  end

  def compare_mixed_operations
    puts "\n" + "=" * 60
    puts "MIXED OPERATIONS COMPARISON"
    puts "=" * 60

    operations = 500

    puts "\n--- Mixed Operations (#{operations} operations) ---"

    # Async
    async_client, async_queue = setup_async
    async_time = Async do
      Benchmark.realtime do
        operations.times do |i|
          # Send
          async_queue.send({ index: i, data: "test #{i}" })

          # Read every 3rd
          if i % 3 == 0
            async_queue.read(vt: 5, limit: 1)
          end

          # Pop every 5th
          if i % 5 == 0
            async_queue.pop
          end
        end
      end
    end

    async_throughput = operations / async_time
    async_queue.purge
    teardown_async(async_client)

    puts "Async:"
    puts "  Time: #{async_time.round(3)}s"
    puts "  Throughput: #{async_throughput.round(2)} ops/s"

    # Sync
    sync_client, sync_queue = setup_sync
    sync_time = Benchmark.realtime do
      operations.times do |i|
        # Send
        sync_queue.send({ index: i, data: "test #{i}" })

        # Read every 3rd
        if i % 3 == 0
          sync_queue.read(vt: 5, limit: 1)
        end

        # Pop every 5th
        if i % 5 == 0
          sync_queue.pop
        end
      end
    end

    sync_throughput = operations / sync_time
    sync_queue.purge
    teardown_sync(sync_client)

    puts "Sync:"
    puts "  Time: #{sync_time.round(3)}s"
    puts "  Throughput: #{sync_throughput.round(2)} ops/s"

    improvement = ((async_throughput - sync_throughput) / sync_throughput * 100).round(2)
    puts "Improvement: #{improvement}%"
  end

  def compare_connection_pool_efficiency
    puts "\n" + "=" * 60
    puts "CONNECTION POOL EFFICIENCY COMPARISON"
    puts "=" * 60

    operations = 1000
    pool_sizes = [5, 10, 20]

    pool_sizes.each do |pool_size|
      puts "\n--- Pool Size: #{pool_size} (#{operations} operations) ---"

      # Async
      async_time = Async do
        client = PGMQ::Client.new(database_url: DATABASE_URL, pool_size: pool_size)
        queue = client.create_queue(QUEUE_NAME)

        time = Benchmark.realtime do
          tasks = []
          operations.times do |i|
            tasks << Async do
              queue.send({ index: i, data: "test #{i}" })
            end
          end
          tasks.each(&:wait)
        end

        queue.purge
        client.drop_queue(QUEUE_NAME)
        client.close
        time
      end

      async_throughput = operations / async_time

      puts "Async:"
      puts "  Time: #{async_time.round(3)}s"
      puts "  Throughput: #{async_throughput.round(2)} msg/s"
      puts "  Efficiency: #{(async_throughput / pool_size).round(2)} msg/s per connection"

      # Sync with threads
      sync_client = PGMQ::Sync::Client.new(database_url: DATABASE_URL, pool_size: pool_size)
      sync_queue = sync_client.create_queue(QUEUE_NAME)

      sync_time = Benchmark.realtime do
        threads = []
        operations.times do |i|
          threads << Thread.new do
            sync_queue.send({ index: i, data: "test #{i}" })
          end

          # Limit concurrent threads to pool size
          if threads.size >= pool_size
            threads.shift.join
          end
        end
        threads.each(&:join)
      end

      sync_throughput = operations / sync_time
      sync_queue.purge
      sync_client.drop_queue(QUEUE_NAME)
      sync_client.close

      puts "Sync (threaded):"
      puts "  Time: #{sync_time.round(3)}s"
      puts "  Throughput: #{sync_throughput.round(2)} msg/s"
      puts "  Efficiency: #{(sync_throughput / pool_size).round(2)} msg/s per connection"

      improvement = ((async_throughput - sync_throughput) / sync_throughput * 100).round(2)
      puts "Improvement: #{improvement}%"
    end
  end

  def run
    puts "\n" + "=" * 60
    puts "ASYNC vs SYNC PERFORMANCE COMPARISON"
    puts "=" * 60
    puts "\nThis benchmark compares the performance of async and sync"
    puts "implementations across various operations and concurrency levels."
    puts "=" * 60

    compare_send_performance
    compare_concurrent_send_performance
    compare_read_performance
    compare_mixed_operations
    compare_connection_pool_efficiency

    puts "\n" + "=" * 60
    puts "BENCHMARK COMPLETE"
    puts "=" * 60
  end
end

if __FILE__ == $PROGRAM_NAME
  benchmark = CompareBenchmark.new
  benchmark.run
end
