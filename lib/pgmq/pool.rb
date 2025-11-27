# frozen_string_literal: true

require "async/pool"
require "async/pool/controller"

module PGMQ
  class Pool
    attr_reader :size, :timeout

    def initialize(database_url:, size: 5, timeout: 5.0)
      @database_url = database_url
      @size = size
      @timeout = timeout
      @closed = false

      @controller = Async::Pool::Controller.wrap(limit: size) do
        create_connection
      end
    end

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

    def close
      return if @closed

      @closed = true
      @controller.close
    end

    def closed?
      @closed
    end

    # Returns pool statistics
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
