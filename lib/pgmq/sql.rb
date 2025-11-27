# frozen_string_literal: true

module PGMQ
  # SQL module provides SQL query generation methods for PGMQ operations.
  # All methods return a tuple of [sql_string, params_array] for parameterized queries.
  #
  # @api private
  module SQL
    module_function

    # Generates SQL to create a new queue.
    #
    # @param name [String, Symbol] The queue name
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def create_queue(name)
      ["SELECT pgmq.create($1)", [name.to_s]]
    end

    # Generates SQL to drop a queue.
    #
    # @param name [String, Symbol] The queue name
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def drop_queue(name)
      ["SELECT pgmq.drop_queue($1)", [name.to_s]]
    end

    # Generates SQL to send a message to a queue.
    #
    # @param queue [String] The queue name
    # @param message [String] JSON-encoded message
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def send(queue, message)
      ["SELECT pgmq.send($1, $2::jsonb)", [queue.to_s, message]]
    end

    # Generates SQL to send a delayed message to a queue.
    #
    # @param queue [String] The queue name
    # @param message [String] JSON-encoded message
    # @param delay [Integer] Delay in seconds
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def send_with_delay(queue, message, delay)
      ["SELECT pgmq.send($1::text, $2::jsonb, $3::integer)", [queue.to_s, message, delay]]
    end

    # Generates SQL to read messages from a queue.
    #
    # @param queue [String] The queue name
    # @param vt [Integer] Visibility timeout in seconds
    # @param qty [Integer] Number of messages to read (default: 1)
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def read(queue, vt, qty = 1)
      ["SELECT * FROM pgmq.read($1, $2, $3)", [queue.to_s, vt, qty]]
    end

    # Generates SQL to read messages with polling.
    #
    # @param queue [String] The queue name
    # @param vt [Integer] Visibility timeout in seconds
    # @param qty [Integer] Number of messages to read
    # @param max_poll_seconds [Integer] Maximum seconds to poll
    # @param poll_interval_ms [Integer] Polling interval in milliseconds
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def read_with_poll(queue, vt, qty, max_poll_seconds, poll_interval_ms)
      ["SELECT * FROM pgmq.read_with_poll($1, $2, $3, $4, $5)",
       [queue.to_s, vt, qty, max_poll_seconds, poll_interval_ms]]
    end

    # Generates SQL to pop a message from a queue.
    #
    # @param queue [String] The queue name
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def pop(queue)
      ["SELECT * FROM pgmq.pop($1)", [queue.to_s]]
    end

    # Generates SQL to delete a message.
    #
    # @param queue [String] The queue name
    # @param msg_id [Integer] The message ID
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def delete(queue, msg_id)
      ["SELECT pgmq.delete($1::text, $2::bigint)", [queue.to_s, msg_id]]
    end

    # Generates SQL to archive a message.
    #
    # @param queue [String] The queue name
    # @param msg_id [Integer] The message ID
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def archive(queue, msg_id)
      ["SELECT pgmq.archive($1::text, $2::bigint)", [queue.to_s, msg_id]]
    end

    # Generates SQL to purge all messages from a queue.
    #
    # @param queue [String] The queue name
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def purge_queue(queue)
      ["SELECT pgmq.purge_queue($1)", [queue.to_s]]
    end

    # Generates SQL to list all queues.
    #
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def list_queues
      ["SELECT * FROM pgmq.list_queues()", []]
    end

    # Generates SQL to get queue metrics.
    #
    # @param queue [String] The queue name
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def metrics(queue)
      ["SELECT * FROM pgmq.metrics($1)", [queue.to_s]]
    end

    # Generates SQL to set the visibility timeout for a message.
    #
    # @param queue [String] The queue name
    # @param msg_id [Integer] The message ID
    # @param vt [Integer] New visibility timeout in seconds
    # @return [Array<String, Array>] SQL query and parameters
    #
    # @api private
    def set_vt(queue, msg_id, vt)
      ["SELECT * FROM pgmq.set_vt($1, $2, $3)", [queue.to_s, msg_id, vt]]
    end
  end
end
