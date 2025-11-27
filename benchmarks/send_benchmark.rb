#!/usr/bin/env ruby
# frozen_string_literal: true

require "bundler/setup"
require "async"
require "async-pgmq"
require "benchmark"

# Benchmark for measuring message sending performance
class SendBenchmark
  QUEUE_NAME = "bench_send_queue"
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

  def run_single_send_benchmark(count)
    puts "\n--- Single Message Send (#{count} messages) ---"

    Async do
      time = Benchmark.realtime do
        count.times do |i|
          @queue.send({ index: i, data: "test message #{i}", timestamp: Time.now.to_i })
        end
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(count / time).round(2)} msg/s"
      puts "Avg latency: #{((time / count) * 1000).round(3)} ms/msg"

      # Clean up messages
      @queue.purge
    end
  end

  def run_batch_send_benchmark(total, batch_size)
    puts "\n--- Batch Send (#{total} messages in batches of #{batch_size}) ---"

    Async do
      batches = total / batch_size

      time = Benchmark.realtime do
        batches.times do |batch_num|
          tasks = []
          batch_size.times do |i|
            index = (batch_num * batch_size) + i
            tasks << Async do
              @queue.send({ index: index, data: "test message #{index}", timestamp: Time.now.to_i })
            end
          end
          tasks.each(&:wait)
        end
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(total / time).round(2)} msg/s"
      puts "Avg latency: #{((time / total) * 1000).round(3)} ms/msg"

      # Clean up messages
      @queue.purge
    end
  end

  def run_concurrent_send_benchmark(count, concurrency)
    puts "\n--- Concurrent Send (#{count} messages, #{concurrency} concurrent tasks) ---"

    Async do
      time = Benchmark.realtime do
        tasks = []
        count.times do |i|
          tasks << Async do
            @queue.send({ index: i, data: "test message #{i}", timestamp: Time.now.to_i })
          end

          # Limit concurrent tasks
          if tasks.size >= concurrency
            tasks.shift.wait
          end
        end

        # Wait for remaining tasks
        tasks.each(&:wait)
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(count / time).round(2)} msg/s"
      puts "Avg latency: #{((time / count) * 1000).round(3)} ms/msg"

      # Clean up messages
      @queue.purge
    end
  end

  def run_payload_size_benchmark
    puts "\n--- Payload Size Impact ---"

    sizes = {
      "Small (100 bytes)" => "x" * 100,
      "Medium (1 KB)" => "x" * 1024,
      "Large (10 KB)" => "x" * (10 * 1024),
      "Extra Large (100 KB)" => "x" * (100 * 1024)
    }

    Async do
      sizes.each do |label, payload|
        count = 100
        time = Benchmark.realtime do
          count.times do |i|
            @queue.send({ index: i, data: payload, timestamp: Time.now.to_i })
          end
        end

        puts "\n#{label}:"
        puts "  Time: #{time.round(3)}s"
        puts "  Throughput: #{(count / time).round(2)} msg/s"
        puts "  Avg latency: #{((time / count) * 1000).round(3)} ms/msg"

        @queue.purge
      end
    end
  end

  def run
    setup

    puts "\n" + "=" * 60
    puts "SEND BENCHMARK RESULTS"
    puts "=" * 60

    # Single send benchmarks
    run_single_send_benchmark(100)
    run_single_send_benchmark(1000)

    # Batch send benchmarks
    run_batch_send_benchmark(1000, 10)
    run_batch_send_benchmark(1000, 50)
    run_batch_send_benchmark(1000, 100)

    # Concurrent send benchmarks
    run_concurrent_send_benchmark(1000, 5)
    run_concurrent_send_benchmark(1000, 10)
    run_concurrent_send_benchmark(1000, 20)

    # Payload size impact
    run_payload_size_benchmark

    puts "\n" + "=" * 60

    teardown
  end
end

if __FILE__ == $PROGRAM_NAME
  benchmark = SendBenchmark.new
  benchmark.run
end
