# frozen_string_literal: true

module PGMQ
  class Connection
    attr_reader :created_at

    def initialize(pg_connection)
      @conn = pg_connection
      @created_at = Time.now
    end

    # Required by async-pool - returns how many concurrent uses this resource supports
    # PostgreSQL connections can only handle one query at a time
    def concurrency
      1
    end

    # Required by async-pool - checks if connection is reusable
    def reusable?
      !finished?
    end

    def execute(sql, params = [])
      @conn.exec_params(sql, params)
    rescue PG::ConnectionBad, PG::UnableToSend => e
      raise ConnectionError, "Database connection failed: #{e.message}"
    end

    def transaction
      @conn.transaction { yield self }
    rescue PG::ConnectionBad, PG::UnableToSend => e
      raise ConnectionError, "Transaction failed: #{e.message}"
    end

    def close
      @conn.close unless @conn.finished?
    end

    def finished?
      @conn.finished?
    end

    # Health check - verifies the connection is alive and usable
    def alive?
      return false if @conn.finished?

      # Perform a simple query to verify connection is working
      @conn.exec("SELECT 1")
      true
    rescue PG::Error
      false
    end

    # Check if connection is viable for use (not closed and alive)
    def viable?
      !finished? && alive?
    end

    # Reset the connection (useful after errors)
    def reset
      @conn.reset
    rescue PG::Error => e
      raise ConnectionError, "Failed to reset connection: #{e.message}"
    end
  end
end
