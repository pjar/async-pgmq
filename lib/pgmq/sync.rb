# frozen_string_literal: true

module PGMQ
  # Sync provides synchronous wrappers around the async PGMQ client and queue.
  # These classes use Async internally but provide a blocking interface.
  #
  # @example Using synchronous client
  #   client = PGMQ::Sync::Client.new(database_url: "postgres://localhost/mydb")
  #   queue = client.create_queue("tasks")
  #   msg_id = queue.send({ task: "process_data" })
  #   messages = queue.read(vt: 30)
  #   client.close
  module Sync
    # Synchronous wrapper for PGMQ::Client.
    # All methods block until the async operation completes.
    #
    # @example
    #   client = PGMQ::Sync::Client.new(database_url: "postgres://localhost/mydb")
    #   queue = client.queue("tasks")
    #   client.close
    class Client
      # Initializes a new synchronous client.
      #
      # @param options [Hash] Options passed to PGMQ::Client
      # @option options [String] :database_url PostgreSQL connection string
      # @option options [Integer] :pool_size Maximum pool size
      #
      # @example
      #   client = PGMQ::Sync::Client.new(
      #     database_url: "postgres://localhost/mydb",
      #     pool_size: 10
      #   )
      def initialize(**options)
        @async_client = PGMQ::Client.new(**options)
      end

      # Returns a synchronous Queue wrapper for the specified queue.
      #
      # @param name [String, Symbol] The queue name
      # @return [Sync::Queue] A synchronous queue wrapper
      #
      # @example
      #   queue = client.queue("orders")
      def queue(name)
        Queue.new(name, @async_client)
      end

      # Creates a new queue and returns a synchronous Queue wrapper.
      #
      # @param name [String, Symbol] The queue name
      # @return [Sync::Queue] A synchronous queue wrapper
      #
      # @example
      #   queue = client.create_queue("notifications")
      def create_queue(name)
        Async { @async_client.create_queue(name) }.wait
        queue(name)
      end

      # Drops (deletes) a queue.
      #
      # @param name [String, Symbol] The queue name
      # @return [Boolean] Always returns true if successful
      #
      # @example
      #   client.drop_queue("old_queue")
      def drop_queue(name)
        Async { @async_client.drop_queue(name) }.wait
      end

      # Lists all queues.
      #
      # @return [Array<String>] Array of queue names
      #
      # @example
      #   queues = client.list_queues
      #   # => ["orders", "notifications"]
      def list_queues
        Async { @async_client.list_queues }.wait
      end

      # Closes all connections in the pool.
      #
      # @return [void]
      #
      # @example
      #   client.close
      def close
        @async_client.close
      end
    end

    # Synchronous wrapper for PGMQ::Queue.
    # All methods block until the async operation completes.
    #
    # @example
    #   queue = client.queue("tasks")
    #   queue.send({ task: "process_data" })
    #   messages = queue.read(vt: 30)
    class Queue
      # Initializes a new synchronous queue wrapper.
      #
      # @param name [String] The queue name
      # @param async_client [PGMQ::Client] The async client instance
      #
      # @api private
      def initialize(name, async_client)
        @async_queue = PGMQ::Queue.new(name, async_client)
      end

      # Sends a message to the queue.
      #
      # @param message [Hash, Array, Object] The message payload
      # @param delay [Integer, nil] Optional delay in seconds
      # @return [Integer] The message ID
      #
      # @example
      #   msg_id = queue.send({ task: "send_email" })
      def send(message, delay: nil)
        Async { @async_queue.send(message, delay:) }.wait
      end

      # Reads messages from the queue.
      #
      # @param vt [Integer] Visibility timeout in seconds (default: 30)
      # @param limit [Integer] Maximum number of messages (default: 1)
      # @return [Array<Message>] Array of messages
      #
      # @example
      #   messages = queue.read(vt: 30, limit: 10)
      def read(vt: 30, limit: 1)
        Async { @async_queue.read(vt:, limit:) }.wait
      end

      # Pops a single message from the queue.
      #
      # @return [Message, nil] The message if available, nil otherwise
      #
      # @example
      #   msg = queue.pop
      def pop
        Async { @async_queue.pop }.wait
      end

      # Deletes a message from the queue.
      #
      # @param msg_id [Integer] The message ID
      # @return [Boolean] true if deleted, false otherwise
      #
      # @example
      #   queue.delete(msg.id)
      def delete(msg_id)
        Async { @async_queue.delete(msg_id) }.wait
      end

      # Archives a message.
      #
      # @param msg_id [Integer] The message ID
      # @return [Boolean] true if archived, false otherwise
      #
      # @example
      #   queue.archive(msg.id)
      def archive(msg_id)
        Async { @async_queue.archive(msg_id) }.wait
      end

      # Purges all messages from the queue.
      #
      # @return [Integer] Number of messages deleted
      #
      # @example
      #   count = queue.purge
      def purge
        Async { @async_queue.purge }.wait
      end
    end
  end
end
