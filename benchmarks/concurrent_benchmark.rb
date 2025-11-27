#!/usr/bin/env ruby
# frozen_string_literal: true

require "bundler/setup"
require "async"
require "async-pgmq"
require "benchmark"

# Benchmark for measuring concurrent operations performance
class ConcurrentBenchmark
  QUEUE_NAME = "bench_concurrent_queue"
  DATABASE_URL = ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/pgmq_test")

  attr_reader :client, :queue

  def initialize
    @client = nil
    @queue = nil
  end

  def setup
    puts "Setting up benchmark..."
    Async do
      @client = PGMQ::Client.new(database_url: DATABASE_URL, pool_size: 20)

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

  def run_producer_consumer_benchmark(message_count, num_producers, num_consumers)
    puts "\n--- Producer/Consumer (#{message_count} msgs, #{num_producers} producers, #{num_consumers} consumers) ---"

    Async do
      produced = 0
      consumed = 0
      producer_mutex = Async::Semaphore.new(1)
      consumer_mutex = Async::Semaphore.new(1)

      time = Benchmark.realtime do
        # Start producers
        producers = num_producers.times.map do |i|
          Async do
            messages_per_producer = message_count / num_producers
            messages_per_producer.times do |j|
              @queue.send({
                producer: i,
                index: j,
                data: "message from producer #{i}",
                timestamp: Time.now.to_f
              })

              producer_mutex.async do
                produced += 1
              end.wait
            end
          end
        end

        # Start consumers
        consumers = num_consumers.times.map do
          Async do
            loop do
              messages = @queue.read(vt: 5, limit: 10)
              break if messages.empty?

              messages.each do |msg|
                # Simulate processing
                sleep 0.001

                @queue.delete(msg.id)

                consumer_mutex.async do
                  consumed += 1
                end.wait
              end

              break if consumed >= message_count
            end
          end
        end

        # Wait for all producers to finish
        producers.each(&:wait)

        # Wait for all consumers to finish
        consumers.each(&:wait)
      end

      puts "Time: #{time.round(3)}s"
      puts "Produced: #{produced} messages"
      puts "Consumed: #{consumed} messages"
      puts "Producer throughput: #{(produced / time).round(2)} msg/s"
      puts "Consumer throughput: #{(consumed / time).round(2)} msg/s"
      puts "Overall throughput: #{(consumed / time).round(2)} msg/s"
    end
  end

  def run_mixed_operations_benchmark(iterations)
    puts "\n--- Mixed Operations (#{iterations} iterations) ---"

    Async do
      time = Benchmark.realtime do
        tasks = []

        iterations.times do |i|
          # Send operation
          tasks << Async do
            @queue.send({ index: i, data: "test #{i}" })
          end

          # Read operation
          if i % 3 == 0
            tasks << Async do
              @queue.read(vt: 5, limit: 5)
            end
          end

          # Pop operation
          if i % 5 == 0
            tasks << Async do
              @queue.pop
            end
          end

          # Metrics check
          if i % 10 == 0
            tasks << Async do
              @queue.metrics
            end
          end

          # Limit concurrent operations
          if tasks.size >= 50
            tasks.shift.wait
          end
        end

        # Wait for remaining tasks
        tasks.each(&:wait)
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(iterations / time).round(2)} operations/s"

      # Clean up
      @queue.purge
    end
  end

  def run_connection_pool_stress_test(operations, pool_size)
    puts "\n--- Connection Pool Stress (#{operations} ops, pool size: #{pool_size}) ---"

    Async do
      # Create a new client with specific pool size
      test_client = PGMQ::Client.new(database_url: DATABASE_URL, pool_size: pool_size)
      test_queue = PGMQ::Queue.new(QUEUE_NAME, test_client)

      time = Benchmark.realtime do
        tasks = []

        operations.times do |i|
          tasks << Async do
            test_queue.send({ index: i, data: "stress test #{i}" })
          end
        end

        tasks.each(&:wait)
      end

      puts "Time: #{time.round(3)}s"
      puts "Throughput: #{(operations / time).round(2)} msg/s"
      puts "Avg latency: #{((time / operations) * 1000).round(3)} ms/msg"

      test_queue.purge
      test_client.close
    end
  end

  def run_burst_pattern_benchmark
    puts "\n--- Burst Pattern (alternating load) ---"

    Async do
      bursts = 5
      messages_per_burst = 200

      time = Benchmark.realtime do
        bursts.times do |burst_num|
          puts "  Burst #{burst_num + 1}/#{bursts}..."

          # Send burst
          send_time = Benchmark.realtime do
            tasks = []
            messages_per_burst.times do |i|
              tasks << Async do
                @queue.send({ burst: burst_num, index: i, data: "burst message" })
              end
            end
            tasks.each(&:wait)
          end

          puts "    Send: #{send_time.round(3)}s (#{(messages_per_burst / send_time).round(2)} msg/s)"

          # Read burst
          read_time = Benchmark.realtime do
            read_count = 0
            while read_count < messages_per_burst
              messages = @queue.read(vt: 5, limit: 50)
              break if messages.empty?

              messages.each { |msg| @queue.delete(msg.id) }
              read_count += messages.size
            end
          end

          puts "    Read: #{read_time.round(3)}s (#{(messages_per_burst / read_time).round(2)} msg/s)"

          # Cool down period
          sleep 0.5
        end
      end

      total_messages = bursts * messages_per_burst
      puts "\nTotal time: #{time.round(3)}s"
      puts "Total messages: #{total_messages}"
      puts "Overall throughput: #{(total_messages / time).round(2)} msg/s"
    end
  end

  def run_scalability_test
    puts "\n--- Scalability Test (varying concurrency) ---"

    message_count = 1000
    concurrency_levels = [1, 2, 5, 10, 20, 50]

    Async do
      concurrency_levels.each do |concurrency|
        puts "\nConcurrency: #{concurrency}"

        time = Benchmark.realtime do
          tasks = []

          message_count.times do |i|
            tasks << Async do
              @queue.send({ index: i, data: "test #{i}" })
            end

            # Limit concurrent tasks
            if tasks.size >= concurrency
              tasks.shift.wait
            end
          end

          tasks.each(&:wait)
        end

        throughput = message_count / time
        puts "  Time: #{time.round(3)}s"
        puts "  Throughput: #{throughput.round(2)} msg/s"
        puts "  Speedup: #{(throughput / (message_count / (message_count * 0.005))).round(2)}x"

        @queue.purge
      end
    end
  end

  def run_queue_isolation_test
    puts "\n--- Queue Isolation (multiple queues) ---"

    queue_count = 5
    messages_per_queue = 200

    Async do
      # Create multiple queues
      queues = queue_count.times.map do |i|
        queue_name = "#{QUEUE_NAME}_#{i}"
        @client.create_queue(queue_name)
        PGMQ::Queue.new(queue_name, @client)
      end

      time = Benchmark.realtime do
        tasks = []

        queues.each_with_index do |q, queue_idx|
          messages_per_queue.times do |msg_idx|
            tasks << Async do
              q.send({ queue: queue_idx, index: msg_idx, data: "message" })
            end
          end
        end

        tasks.each(&:wait)
      end

      total_messages = queue_count * messages_per_queue
      puts "Time: #{time.round(3)}s"
      puts "Total messages: #{total_messages}"
      puts "Throughput: #{(total_messages / time).round(2)} msg/s"
      puts "Per-queue throughput: #{(messages_per_queue / time).round(2)} msg/s"

      # Clean up
      queues.each_with_index do |q, i|
        @client.drop_queue("#{QUEUE_NAME}_#{i}")
      end
    end
  end

  def run
    setup

    puts "\n" + "=" * 60
    puts "CONCURRENT OPERATIONS BENCHMARK RESULTS"
    puts "=" * 60

    # Producer/Consumer patterns
    run_producer_consumer_benchmark(1000, 2, 2)
    run_producer_consumer_benchmark(1000, 5, 5)
    run_producer_consumer_benchmark(2000, 10, 10)

    # Mixed operations
    run_mixed_operations_benchmark(500)
    run_mixed_operations_benchmark(1000)

    # Connection pool stress
    run_connection_pool_stress_test(1000, 5)
    run_connection_pool_stress_test(1000, 10)
    run_connection_pool_stress_test(1000, 20)

    # Burst pattern
    run_burst_pattern_benchmark

    # Scalability test
    run_scalability_test

    # Queue isolation
    run_queue_isolation_test

    puts "\n" + "=" * 60

    teardown
  end
end

if __FILE__ == $PROGRAM_NAME
  benchmark = ConcurrentBenchmark.new
  benchmark.run
end
