# frozen_string_literal: true

require "async/pool"
require "async/pool/controller"

module PGMQ
  # Pool manages a pool of PostgreSQL database connections using async-pool.
  # It provides connection pooling with automatic timeout handling and resource management.
  #
  # @example Basic usage
  #   pool = PGMQ::Pool.new(database_url: "postgres://localhost/mydb", size: 10)
  #   pool.acquire do |conn|
  #     conn.execute("SELECT 1", [])
  #   end
  #   pool.close
  #
  # @api private
  class Pool
    # @return [Integer] Maximum number of connections in the pool
    attr_reader :size

    # @return [Float] Maximum seconds to wait for an available connection
    attr_reader :timeout

    # Initializes a new connection pool.
    #
    # @param database_url [String] PostgreSQL connection string
    # @param size [Integer] Maximum number of connections in the pool (default: 5)
    # @param timeout [Float] Timeout in seconds for acquiring a connection (default: 5.0)
    #
    # @api private
    def initialize(database_url:, size: 5, timeout: 5.0)
      @database_url = database_url
      @size = size
      @timeout = timeout
      @closed = false

      @controller = Async::Pool::Controller.wrap(limit: size) do
        create_connection
      end
    end

    # Acquires a connection from the pool and yields it to the block.
    # The connection is automatically returned to the pool when the block completes.
    #
    # @yield [Connection] A connection from the pool
    # @return [Object] The return value of the block
    #
    # @raise [PoolExhaustedError] If the pool is closed or connection acquisition times out
    #
    # @api private
    def acquire(&block)
      raise PoolExhaustedError, "Pool is closed" if @closed

      begin
        Async::Task.current.with_timeout(@timeout) do
          @controller.acquire(&block)
        end
      rescue Async::TimeoutError
        raise PoolExhaustedError, "Timed out waiting for connection (timeout: #{@timeout}s)"
      end
    end

    # Closes all connections in the pool.
    # Subsequent calls to acquire will raise PoolExhaustedError.
    #
    # @return [void]
    #
    # @api private
    def close
      return if @closed

      @closed = true
      @controller.close
    end

    # Checks if the pool has been closed.
    #
    # @return [Boolean] true if the pool is closed, false otherwise
    #
    # @api private
    def closed?
      @closed
    end

    # Returns pool statistics.
    #
    # @return [Hash] Hash containing pool metrics
    # @option return [Integer] :size Maximum pool size
    # @option return [Float] :timeout Connection acquisition timeout
    # @option return [Boolean] :closed Whether the pool is closed
    #
    # @api private
    def stats
      {
        size: @size,
        timeout: @timeout,
        closed: @closed
      }
    end

    private

    def create_connection
      pg = PG.connect(@database_url)
      Connection.new(pg)
    rescue PG::Error => e
      raise ConnectionError, "Failed to connect to database: #{e.message}"
    end
  end
end
