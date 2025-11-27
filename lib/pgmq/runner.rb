# frozen_string_literal: true

require "async"
require "async/barrier"
require "async/semaphore"

module PGMQ
  class Runner
    attr_reader :client, :workers, :logger

    def initialize(database_url: nil, pool_size: nil, logger: nil)
      @client = Client.new(database_url:, pool_size:)
      @logger = logger || PGMQ.configuration.logger
      @workers = []
      @running = false
      @shutdown_requested = false
    end

    def register(worker_class)
      validate_worker!(worker_class)
      @workers << worker_class
      self
    end

    def run
      @running = true
      setup_signal_handlers

      log_info "Starting PGMQ Runner with #{workers.size} worker(s)"

      Sync do
        barrier = Async::Barrier.new

        workers.each do |worker_class|
          start_worker(barrier, worker_class)
        end

        barrier.wait
      end

      log_info "PGMQ Runner stopped"
    ensure
      @client.close
    end

    def stop
      return unless @running

      @shutdown_requested = true
      log_info "Shutdown requested, stopping workers..."
    end

    private

    def start_worker(barrier, worker_class)
      queue_name = worker_class.queue_name
      concurrency = worker_class.concurrency || 1
      vt = worker_class.visibility_timeout || 30
      poll_interval = worker_class.poll_interval || 1.0

      log_info "Starting worker #{worker_class.name} on queue '#{queue_name}' (concurrency: #{concurrency})"

      queue = client.queue(queue_name)
      semaphore = Async::Semaphore.new(concurrency)

      barrier.async do
        while @running && !@shutdown_requested
          messages = fetch_messages(queue, vt, concurrency)

          if messages.empty?
            sleep(poll_interval)
            next
          end

          messages.each do |message|
            semaphore.async do
              process_message(worker_class, queue, message)
            end
          end
        end

        semaphore.wait
      end
    end

    def fetch_messages(queue, vt, limit)
      queue.read(vt:, limit:)
    rescue StandardError => e
      log_error "Failed to fetch messages: #{e.message}"
      []
    end

    def process_message(worker_class, queue, message)
      worker = worker_class.new(queue:, message:)
      worker.perform
      queue.delete(message.id)
      log_debug "Processed message #{message.id}"
    rescue StandardError => e
      log_error "Worker #{worker_class.name} failed on message #{message.id}: #{e.message}"
      log_error e.backtrace.first(5).join("\n") if e.backtrace
    end

    def setup_signal_handlers
      %w[INT TERM].each do |signal|
        Signal.trap(signal) do
          Thread.new { stop }.join
        end
      end
    end

    def validate_worker!(worker_class)
      unless worker_class.respond_to?(:queue_name) && worker_class.queue_name
        raise ArgumentError, "Worker #{worker_class} must define a queue name using `queue 'name'`"
      end

      unless worker_class.instance_methods.include?(:perform)
        raise ArgumentError, "Worker #{worker_class} must implement #perform"
      end
    end

    def log_info(message)
      logger&.info("[PGMQ::Runner] #{message}")
    end

    def log_error(message)
      logger&.error("[PGMQ::Runner] #{message}")
    end

    def log_debug(message)
      logger&.debug("[PGMQ::Runner] #{message}")
    end
  end
end
