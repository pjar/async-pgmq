# frozen_string_literal: true

module PGMQ
  class Client
    attr_reader :pool

    def initialize(database_url: nil, pool_size: nil, **options)
      url = database_url || PGMQ.configuration.database_url
      size = pool_size || PGMQ.configuration.pool_size

      raise ConnectionError, "No database URL provided" if url.nil?

      @pool = Pool.new(database_url: url, size:, **options)
    end

    def queue(name)
      Queue.new(name, self)
    end
    alias [] queue

    def create_queue(name)
      sql, params = SQL.create_queue(name)
      execute(sql, params)
      queue(name)
    end

    def drop_queue(name)
      sql, params = SQL.drop_queue(name)
      execute(sql, params)
      true
    end

    def list_queues
      sql, params = SQL.list_queues
      result = execute(sql, params)
      result.map { |row| row["queue_name"] }
    end

    def execute(sql, params = [])
      pool.acquire do |conn|
        conn.execute(sql, params)
      end
    end

    def transaction(&block)
      pool.acquire do |conn|
        conn.transaction(&block)
      end
    end

    def close
      pool.close
    end
  end
end
