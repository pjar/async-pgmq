#!/usr/bin/env ruby
# frozen_string_literal: true

require "bundler/setup"
require "async"
require "async-pgmq"
require "benchmark"

# Benchmark for measuring message reading performance
class ReadBenchmark
  QUEUE_NAME = "bench_read_queue"
  DATABASE_URL = ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/pgmq_test")

  attr_reader :client, :queue

  def initialize
    @client = nil
    @queue = nil
  end

  def setup
    puts "Setting up benchmark..."
    Async do
      @client = PGMQ::Client.new(database_url: DATABASE_URL, pool_size: 10)

      # Clean up if queue exists
      begin
        @client.drop_queue(QUEUE_NAME)
      rescue StandardError
        nil
      end

      @queue = @client.create_queue(QUEUE_NAME)
      puts "Queue created: #{QUEUE_NAME}"
    end
  end

  def teardown
    puts "\nCleaning up..."
    Async do
      @client.drop_queue(QUEUE_NAME)
      @client.close
    end
    puts "Cleanup complete"
  end

  def populate_queue(count)
    puts "Populating queue with #{count} messages..."
    Async do
      count.times do |i|
        @queue.send({ index: i, data: "test message #{i}", timestamp: Time.now.to_i })
      end
    end
    puts "Queue populated"
  end

  def run_single_read_benchmark(count)
    puts "\n--- Single Message Read (#{count} messages, limit: 1) ---"

    populate_queue(count)

    Async do
      read_count = 0
      time = Benchmark.realtime do
        while read_count < count
          messages = @queue.read(vt: 5, limit: 1)
          if messages.any?
            read_count += messages.size
            messages.each { |msg| @queue.delete(msg.id) }
          end
        end
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(count / time).round(2)} msg/s"
      puts "Avg latency: #{((time / count) * 1000).round(3)} ms/msg"
    end
  end

  def run_batch_read_benchmark(total, batch_size)
    puts "\n--- Batch Read (#{total} messages, batch size: #{batch_size}) ---"

    populate_queue(total)

    Async do
      read_count = 0
      time = Benchmark.realtime do
        while read_count < total
          messages = @queue.read(vt: 5, limit: batch_size)
          if messages.any?
            read_count += messages.size
            messages.each { |msg| @queue.delete(msg.id) }
          end
        end
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(total / time).round(2)} msg/s"
      puts "Avg latency: #{((time / total) * 1000).round(3)} ms/msg"
    end
  end

  def run_pop_benchmark(count)
    puts "\n--- Pop Operation (#{count} messages) ---"

    populate_queue(count)

    Async do
      popped = 0
      time = Benchmark.realtime do
        count.times do
          msg = @queue.pop
          popped += 1 if msg
        end
      end

      puts "Time: #{time.round(3)}s"
      puts "Messages popped: #{popped}"
      puts "Throughput: #{(popped / time).round(2)} msg/s"
      puts "Avg latency: #{((time / popped) * 1000).round(3)} ms/msg"
    end
  end

  def run_concurrent_read_benchmark(total, concurrency)
    puts "\n--- Concurrent Read (#{total} messages, #{concurrency} concurrent readers) ---"

    populate_queue(total)

    Async do
      read_count = 0
      mutex = Async::Semaphore.new(1)

      time = Benchmark.realtime do
        tasks = []

        concurrency.times do
          tasks << Async do
            loop do
              messages = @queue.read(vt: 5, limit: 10)
              break if messages.empty?

              messages.each { |msg| @queue.delete(msg.id) }

              mutex.async do
                read_count += messages.size
              end.wait

              break if read_count >= total
            end
          end
        end

        tasks.each(&:wait)
      end

      puts "Time: #{time.round(3)}s"
      puts "Messages read: #{read_count}"
      puts "Throughput: #{(read_count / time).round(2)} msg/s"
      puts "Avg latency: #{((time / read_count) * 1000).round(3)} ms/msg"
    end
  end

  def run_read_delete_benchmark(count)
    puts "\n--- Read + Delete Pattern (#{count} messages) ---"

    populate_queue(count)

    Async do
      deleted = 0
      time = Benchmark.realtime do
        while deleted < count
          messages = @queue.read(vt: 5, limit: 100)
          break if messages.empty?

          messages.each do |msg|
            @queue.delete(msg.id)
            deleted += 1
          end
        end
      end

      puts "Time: #{time.round(3)}s"
      puts "Messages deleted: #{deleted}"
      puts "Throughput: #{(deleted / time).round(2)} msg/s"
      puts "Avg latency: #{((time / deleted) * 1000).round(3)} ms/msg"
    end
  end

  def run_visibility_timeout_test
    puts "\n--- Visibility Timeout Behavior ---"

    populate_queue(10)

    Async do
      # Read with short VT
      puts "\nReading with VT=2 seconds:"
      time1 = Benchmark.realtime do
        messages = @queue.read(vt: 2, limit: 10)
        puts "  Read #{messages.size} messages"
      end
      puts "  Time: #{time1.round(3)}s"

      # Try to read again immediately (should get 0)
      puts "\nImmediate re-read (should be empty):"
      time2 = Benchmark.realtime do
        messages = @queue.read(vt: 2, limit: 10)
        puts "  Read #{messages.size} messages"
      end
      puts "  Time: #{time2.round(3)}s"

      # Wait for VT to expire
      puts "\nWaiting 3 seconds for VT to expire..."
      sleep 3

      # Read again (should get messages back)
      puts "\nRead after VT expiry:"
      time3 = Benchmark.realtime do
        messages = @queue.read(vt: 30, limit: 10)
        puts "  Read #{messages.size} messages"
        messages.each { |msg| @queue.delete(msg.id) }
      end
      puts "  Time: #{time3.round(3)}s"
    end
  end

  def run
    setup

    puts "\n" + "=" * 60
    puts "READ BENCHMARK RESULTS"
    puts "=" * 60

    # Single read benchmarks
    run_single_read_benchmark(100)
    run_single_read_benchmark(500)

    # Batch read benchmarks
    run_batch_read_benchmark(1000, 10)
    run_batch_read_benchmark(1000, 50)
    run_batch_read_benchmark(1000, 100)

    # Pop benchmarks
    run_pop_benchmark(100)
    run_pop_benchmark(500)

    # Concurrent read benchmarks
    run_concurrent_read_benchmark(1000, 3)
    run_concurrent_read_benchmark(1000, 5)
    run_concurrent_read_benchmark(1000, 10)

    # Read + delete pattern
    run_read_delete_benchmark(1000)

    # Visibility timeout behavior
    run_visibility_timeout_test

    puts "\n" + "=" * 60

    teardown
  end
end

if __FILE__ == $PROGRAM_NAME
  benchmark = ReadBenchmark.new
  benchmark.run
end
