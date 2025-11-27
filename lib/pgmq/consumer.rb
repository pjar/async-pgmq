# frozen_string_literal: true

require "async/queue"

module PGMQ
  # Consumer provides an async message consumer with automatic error handling,
  # retry logic with exponential backoff, and graceful shutdown capabilities.
  #
  # @example Basic consumer with auto-delete
  #   consumer = queue.subscribe(vt: 30, poll_interval: 1.0) do |msg|
  #     puts "Processing: #{msg.message}"
  #     # Message is automatically deleted after successful processing
  #   end
  #   consumer.start
  #
  # @example Consumer with error handling
  #   consumer = PGMQ::Consumer.new(
  #     queue,
  #     vt: 30,
  #     max_retries: 3,
  #     on_processing_error: ->(error, msg) {
  #       puts "Error processing message #{msg.id}: #{error.message}"
  #     }
  #   ) do |msg|
  #     process_message(msg)
  #   end
  #   consumer.start
  #
  # @example Stream interface
  #   consumer = queue.subscribe(vt: 30)
  #   consumer.each do |msg|
  #     process(msg.message)
  #     queue.delete(msg.id)
  #   end
  class Consumer
    # @return [Async::Task, nil] The async task running the consumer loop
    attr_reader :task

    # Default maximum number of retry attempts for connection errors
    DEFAULT_MAX_RETRIES = 5

    # Default base backoff duration in seconds
    DEFAULT_BASE_BACKOFF = 0.5

    # Default maximum backoff duration in seconds
    DEFAULT_MAX_BACKOFF = 30.0

    # Initializes a new Consumer.
    #
    # @param queue [Queue] The queue to consume messages from
    # @param vt [Integer] Visibility timeout in seconds (default: 30)
    # @param poll_interval [Float] Seconds to wait between polls when queue is empty (default: 1.0)
    # @param max_retries [Integer] Maximum connection retry attempts (default: 5)
    # @param base_backoff [Float] Base backoff duration in seconds (default: 0.5)
    # @param max_backoff [Float] Maximum backoff duration in seconds (default: 30.0)
    # @param on_error [Proc, nil] Callback for all errors: (error, type, context) -> void
    # @param on_connection_error [Proc, nil] Callback for connection errors: (error, attempt) -> void
    # @param on_processing_error [Proc, nil] Callback for processing errors: (error, message) -> void
    # @yield [Message] Block to process each message (optional for stream interface)
    #
    # @example With processor block
    #   consumer = PGMQ::Consumer.new(queue, vt: 30) { |msg| process(msg) }
    #
    # @example With error handlers
    #   consumer = PGMQ::Consumer.new(
    #     queue,
    #     vt: 30,
    #     on_error: ->(err, type, ctx) { logger.error("#{type}: #{err}") }
    #   ) { |msg| process(msg) }
    def initialize(
      queue,
      vt: 30,
      poll_interval: 1.0,
      max_retries: DEFAULT_MAX_RETRIES,
      base_backoff: DEFAULT_BASE_BACKOFF,
      max_backoff: DEFAULT_MAX_BACKOFF,
      on_error: nil,
      on_connection_error: nil,
      on_processing_error: nil,
      &processor
    )
      @queue = queue
      @vt = vt
      @poll_interval = poll_interval
      @processor = processor
      @running = false
      @output = Async::Queue.new
      @task = nil

      # Error handling configuration
      @max_retries = max_retries
      @base_backoff = base_backoff
      @max_backoff = max_backoff
      @on_error = on_error
      @on_connection_error = on_connection_error
      @on_processing_error = on_processing_error

      # Retry state
      @consecutive_errors = 0
    end

    # Starts consuming messages in an async task.
    # Messages are processed by the block provided to initialize.
    # Successfully processed messages are automatically deleted.
    #
    # @return [Async::Task] The async task running the consumer
    #
    # @raise [RuntimeError] If the consumer is already running
    #
    # @example
    #   consumer = queue.subscribe { |msg| process(msg) }
    #   consumer.start
    #   # Consumer is now running in the background
    #   # ... later ...
    #   consumer.stop
    def start
      raise "Consumer already running" if @running

      @running = true
      @task = Async do |task|
        consume_loop(task)
      end
    end

    # Stops the consumer gracefully.
    # Waits for the current message processing to complete before stopping.
    #
    # @return [void]
    #
    # @example
    #   consumer.start
    #   sleep 60
    #   consumer.stop # Gracefully stops the consumer
    def stop
      @running = false
      @task&.wait # Wait for the task to complete
      @task = nil
    end

    # Stream interface for manual message processing.
    # Returns messages to the caller instead of processing with a block.
    # With this interface, you must manually delete messages.
    #
    # @yield [Message] Each message read from the queue
    # @return [Enumerator] If no block is given
    #
    # @raise [RuntimeError] If the consumer is already running
    #
    # @example
    #   consumer = queue.subscribe(vt: 30)
    #   consumer.each do |msg|
    #     puts "Got message: #{msg.message}"
    #     process(msg.message)
    #     queue.delete(msg.id) # Manual deletion required
    #   end
    def each(&block)
      return enum_for(:each) unless block_given?

      raise "Consumer already running" if @running

      @running = true
      @task = Async do |task|
        # Start the consumption loop without a processor
        consumer_task = task.async { consume_loop(task) }

        # Dequeue and yield messages to the caller
        while @running
          msg = @output.dequeue
          break if msg.nil? && !@running

          yield msg if msg
        end

        consumer_task.wait
      end
    end

    # Checks if the consumer is currently running.
    #
    # @return [Boolean] true if the consumer is running, false otherwise
    #
    # @example
    #   consumer.start
    #   consumer.running? # => true
    #   consumer.stop
    #   consumer.running? # => false
    def running?
      @running
    end

    private

    def consume_loop(task)
      while @running
        begin
          messages = @queue.read(vt: @vt, limit: 10)

          # Reset consecutive errors on successful read
          @consecutive_errors = 0

          if messages.empty?
            task.sleep(@poll_interval)
          else
            messages.each do |msg|
              break unless @running # Check if we should stop

              if @processor
                process_message(msg)
              else
                @output.enqueue(msg)
              end
            end
          end
        rescue PGMQ::ConnectionError, PGMQ::PoolExhaustedError => e
          handle_connection_error(e, task)
        rescue StandardError => e
          handle_general_error(e, task)
        end
      end
    ensure
      # Signal that we're done to any waiting each() calls
      @output.enqueue(nil) unless @processor
    end

    def process_message(msg)
      @processor.call(msg)
      @queue.delete(msg.id)
    rescue StandardError => e
      handle_processing_error(e, msg)
    end

    # Handle connection errors with exponential backoff retry
    def handle_connection_error(error, task)
      @consecutive_errors += 1

      # Log the error
      log_error("Connection error (attempt #{@consecutive_errors}/#{@max_retries}): #{error.message}")

      # Notify via callback
      @on_connection_error&.call(error, @consecutive_errors)
      @on_error&.call(error, :connection, @consecutive_errors)

      if @consecutive_errors >= @max_retries
        log_error("Max retries (#{@max_retries}) reached. Stopping consumer.")
        @running = false
        return
      end

      # Calculate backoff with exponential increase and jitter
      backoff = calculate_backoff(@consecutive_errors)
      log_error("Backing off for #{backoff.round(2)}s before retry")

      task.sleep(backoff) if @running
    end

    # Handle general errors in the consume loop
    def handle_general_error(error, task)
      log_error("Consumer loop error: #{error.message}")
      log_error(error.backtrace.join("\n")) if PGMQ.configuration.logger

      # Notify via callback
      @on_error&.call(error, :general, 0)

      # Back off briefly on general errors
      task.sleep(@poll_interval) if @running
    end

    # Handle errors during message processing
    def handle_processing_error(error, message)
      log_error("Error processing message #{message.id}: #{error.class} - #{error.message}")
      log_error(error.backtrace.first(5).join("\n")) if PGMQ.configuration.logger

      # Notify via callback
      @on_processing_error&.call(error, message)
      @on_error&.call(error, :processing, message)

      # Message will become visible again after VT expires
      # This allows for automatic retry of failed messages
    end

    # Calculate exponential backoff with jitter
    def calculate_backoff(attempt)
      # Exponential backoff: base * (2 ^ (attempt - 1))
      backoff = @base_backoff * (2**(attempt - 1))

      # Cap at max_backoff
      backoff = [@max_backoff, backoff].min

      # Add jitter (randomize ±25% to prevent thundering herd)
      jitter = backoff * 0.25 * (rand - 0.5) * 2
      backoff + jitter
    end

    def log_error(message)
      PGMQ.configuration.logger&.error("[PGMQ::Consumer] #{message}")
    end
  end
end
