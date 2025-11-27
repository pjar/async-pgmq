# frozen_string_literal: true

module PGMQ
  # Connection wraps a PostgreSQL connection and implements the async-pool protocol.
  # It provides methods for executing queries, managing transactions, and health checks.
  #
  # @api private
  class Connection
    # @return [Time] When this connection was created
    attr_reader :created_at

    # Initializes a new Connection wrapper.
    #
    # @param pg_connection [PG::Connection] The underlying PostgreSQL connection
    #
    # @api private
    def initialize(pg_connection)
      @conn = pg_connection
      @created_at = Time.now
    end

    # Returns the concurrency level supported by this connection.
    # Required by async-pool protocol.
    # PostgreSQL connections can only handle one query at a time.
    #
    # @return [Integer] Always returns 1
    #
    # @api private
    def concurrency
      1
    end

    # Checks if the connection is reusable.
    # Required by async-pool protocol.
    #
    # @return [Boolean] true if the connection can be reused, false if finished
    #
    # @api private
    def reusable?
      !finished?
    end

    # Executes a SQL query with parameters.
    #
    # @param sql [String] The SQL query to execute
    # @param params [Array] Query parameters (default: [])
    #
    # @return [PG::Result] The query result
    #
    # @raise [ConnectionError] If the connection is bad or unable to send
    #
    # @api private
    def execute(sql, params = [])
      @conn.exec_params(sql, params)
    rescue PG::ConnectionBad, PG::UnableToSend => e
      raise ConnectionError, "Database connection failed: #{e.message}"
    end

    # Executes a block within a database transaction.
    #
    # @yield [Connection] Yields self to the block
    # @return [Object] The return value of the block
    #
    # @raise [ConnectionError] If the transaction fails
    #
    # @api private
    def transaction
      @conn.transaction { yield self }
    rescue PG::ConnectionBad, PG::UnableToSend => e
      raise ConnectionError, "Transaction failed: #{e.message}"
    end

    # Closes the connection if it's not already finished.
    #
    # @return [void]
    #
    # @api private
    def close
      @conn.close unless @conn.finished?
    end

    # Checks if the connection has been closed.
    #
    # @return [Boolean] true if the connection is finished, false otherwise
    #
    # @api private
    def finished?
      @conn.finished?
    end

    # Performs a health check to verify the connection is alive and usable.
    #
    # @return [Boolean] true if the connection is alive, false otherwise
    #
    # @api private
    def alive?
      return false if @conn.finished?

      # Perform a simple query to verify connection is working
      @conn.exec("SELECT 1")
      true
    rescue PG::Error
      false
    end

    # Checks if the connection is viable for use (not closed and alive).
    #
    # @return [Boolean] true if the connection is viable, false otherwise
    #
    # @api private
    def viable?
      !finished? && alive?
    end

    # Resets the connection (useful after errors).
    #
    # @return [void]
    #
    # @raise [ConnectionError] If the reset fails
    #
    # @api private
    def reset
      @conn.reset
    rescue PG::Error => e
      raise ConnectionError, "Failed to reset connection: #{e.message}"
    end
  end
end
