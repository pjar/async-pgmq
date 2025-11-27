# frozen_string_literal: true

module PGMQ
  # Queue represents a PGMQ message queue and provides methods for sending,
  # reading, and managing messages within that queue.
  #
  # @example Basic queue operations
  #   client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  #   queue = client.create_queue("tasks")
  #
  #   # Send a message
  #   msg_id = queue.send({ task: "process_order", order_id: 123 })
  #
  #   # Read messages
  #   messages = queue.read(vt: 30, limit: 5)
  #   messages.each do |msg|
  #     process(msg.message)
  #     queue.delete(msg.id)
  #   end
  class Queue
    # @return [String] The name of the queue
    attr_reader :name

    # @return [Client] The client instance managing this queue
    attr_reader :client

    # Initializes a new Queue instance.
    #
    # @param name [String, Symbol] The name of the queue
    # @param client [Client] The PGMQ client instance
    #
    # @raise [InvalidQueueNameError] If the queue name is invalid
    #   (must start with a letter or underscore, followed by letters, numbers, or underscores)
    def initialize(name, client)
      @name = name.to_s
      @client = client
      validate_name!
    end

    # Sends a message to the queue.
    #
    # @param message [Hash, Array, Object] The message payload (will be JSON serialized)
    # @param delay [Integer, nil] Optional delay in seconds before the message becomes visible
    #
    # @return [Integer] The message ID
    #
    # @example Send an immediate message
    #   msg_id = queue.send({ task: "send_email", to: "user@example.com" })
    #
    # @example Send a delayed message
    #   msg_id = queue.send({ task: "reminder" }, delay: 3600) # 1 hour delay
    def send(message, delay: nil)
      json = Oj.dump(message, mode: :compat)
      sql, params = delay ? SQL.send_with_delay(name, json, delay) : SQL.send(name, json)

      result = client.execute(sql, params)
      result.first["send"].to_i
    end

    # Reads messages from the queue without removing them.
    # Messages are made invisible for the visibility timeout duration.
    #
    # @param vt [Integer] Visibility timeout in seconds (default: 30)
    # @param limit [Integer] Maximum number of messages to read (default: 1)
    #
    # @return [Array<Message>] Array of Message objects
    #
    # @example Read one message
    #   messages = queue.read(vt: 30)
    #   msg = messages.first
    #
    # @example Read multiple messages
    #   messages = queue.read(vt: 60, limit: 10)
    def read(vt: 30, limit: 1)
      sql, params = SQL.read(name, vt, limit)
      result = client.execute(sql, params)
      result.map { |row| Message.new(row) }
    end

    # Reads and removes a single message from the queue atomically.
    #
    # @return [Message, nil] The message if available, nil if queue is empty
    #
    # @example
    #   msg = queue.pop
    #   if msg
    #     process(msg.message)
    #   end
    def pop
      sql, params = SQL.pop(name)
      result = client.execute(sql, params)
      result.first ? Message.new(result.first) : nil
    end

    # Deletes a message from the queue permanently.
    #
    # @param msg_id [Integer] The message ID to delete
    #
    # @return [Boolean] true if the message was deleted, false otherwise
    #
    # @example
    #   messages = queue.read
    #   msg = messages.first
    #   # Process the message
    #   queue.delete(msg.id)
    def delete(msg_id)
      sql, params = SQL.delete(name, msg_id)
      result = client.execute(sql, params)
      result.first["delete"] == "t"
    end

    # Archives a message, moving it to the archive table.
    #
    # @param msg_id [Integer] The message ID to archive
    #
    # @return [Boolean] true if the message was archived, false otherwise
    #
    # @example
    #   queue.archive(msg.id)
    def archive(msg_id)
      sql, params = SQL.archive(name, msg_id)
      result = client.execute(sql, params)
      result.first["archive"] == "t"
    end

    # Sets the visibility timeout for a specific message.
    #
    # @param msg_id [Integer] The message ID
    # @param vt [Integer] New visibility timeout in seconds
    #
    # @return [Message, nil] The updated message if found, nil otherwise
    #
    # @example Extend visibility timeout
    #   msg = queue.read.first
    #   # Need more time to process
    #   queue.set_vt(msg.id, 60)
    def set_vt(msg_id, vt)
      sql, params = SQL.set_vt(name, msg_id, vt)
      result = client.execute(sql, params)
      Message.new(result.first) if result.first
    end

    # Purges (deletes) all messages from the queue.
    #
    # @return [Integer] The number of messages deleted
    #
    # @example
    #   count = queue.purge
    #   puts "Deleted #{count} messages"
    def purge
      sql, params = SQL.purge_queue(name)
      result = client.execute(sql, params)
      result.first["purge_queue"].to_i
    end

    # Retrieves metrics for the queue.
    #
    # @return [Hash] Queue metrics including message counts and age statistics
    #
    # @example
    #   metrics = queue.metrics
    #   puts "Queue depth: #{metrics['queue_length']}"
    def metrics
      sql, params = SQL.metrics(name)
      result = client.execute(sql, params)
      result.first
    end

    # Creates a Consumer for this queue to process messages asynchronously.
    #
    # @param vt [Integer] Visibility timeout in seconds (default: 30)
    # @param poll_interval [Float] Seconds to wait between polling when queue is empty (default: 1.0)
    # @yield [Message] Block to process each message
    #
    # @return [Consumer] A Consumer instance
    #
    # @example
    #   consumer = queue.subscribe(vt: 30, poll_interval: 1.0) do |msg|
    #     process_message(msg.message)
    #   end
    #   consumer.start
    def subscribe(vt: 30, poll_interval: 1.0, &block)
      Consumer.new(self, vt:, poll_interval:, &block)
    end

    private

    def validate_name!
      return if name.match?(/\A[a-zA-Z_][a-zA-Z0-9_]*\z/)

      raise InvalidQueueNameError, "Invalid queue name: #{name}"
    end
  end
end
