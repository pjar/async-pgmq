# frozen_string_literal: true

module PGMQ
  # Client is the main entry point for interacting with PGMQ (Postgres Message Queue).
  # It manages a connection pool and provides methods to create, manage, and interact
  # with message queues.
  #
  # @example Basic usage
  #   client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
  #   queue = client.create_queue("my_queue")
  #   queue.send({ task: "process_data", id: 123 })
  #   client.close
  #
  # @example Using configuration
  #   PGMQ.configure do |config|
  #     config.database_url = "postgres://localhost/mydb"
  #     config.pool_size = 10
  #   end
  #   client = PGMQ::Client.new
  class Client
    # @return [Pool] The connection pool for database connections
    attr_reader :pool

    # Initializes a new PGMQ client with a connection pool.
    #
    # @param database_url [String, nil] PostgreSQL connection string. If not provided,
    #   uses the configured default or DATABASE_URL environment variable.
    # @param pool_size [Integer, nil] Maximum number of database connections in the pool.
    #   If not provided, uses the configured default (5).
    # @param options [Hash] Additional options passed to the Pool constructor.
    #
    # @raise [ConnectionError] If no database URL is provided or configured.
    #
    # @example With explicit parameters
    #   client = PGMQ::Client.new(
    #     database_url: "postgres://localhost/mydb",
    #     pool_size: 10
    #   )
    #
    # @example Using configuration
    #   PGMQ.configure { |c| c.database_url = "postgres://localhost/mydb" }
    #   client = PGMQ::Client.new
    def initialize(database_url: nil, pool_size: nil, **options)
      url = database_url || PGMQ.configuration.database_url
      size = pool_size || PGMQ.configuration.pool_size

      raise ConnectionError, "No database URL provided" if url.nil?

      @pool = Pool.new(database_url: url, size:, **options)
    end

    # Returns a Queue object for the specified queue name.
    # Does not verify if the queue exists in the database.
    #
    # @param name [String, Symbol] The name of the queue
    # @return [Queue] A Queue object for interacting with the specified queue
    #
    # @example
    #   queue = client.queue("orders")
    #   queue.send({ order_id: 123 })
    def queue(name)
      Queue.new(name, self)
    end
    alias [] queue

    # Creates a new queue in the database and returns a Queue object.
    #
    # @param name [String, Symbol] The name of the queue to create
    # @return [Queue] A Queue object for the newly created queue
    #
    # @example
    #   queue = client.create_queue("notifications")
    #   queue.send({ type: "email", to: "user@example.com" })
    def create_queue(name)
      sql, params = SQL.create_queue(name)
      execute(sql, params)
      queue(name)
    end

    # Drops (deletes) a queue from the database.
    #
    # @param name [String, Symbol] The name of the queue to drop
    # @return [Boolean] Always returns true if successful
    #
    # @example
    #   client.drop_queue("old_queue")
    def drop_queue(name)
      sql, params = SQL.drop_queue(name)
      execute(sql, params)
      true
    end

    # Lists all PGMQ queues in the database.
    #
    # @return [Array<String>] An array of queue names
    #
    # @example
    #   queues = client.list_queues
    #   # => ["orders", "notifications", "events"]
    def list_queues
      sql, params = SQL.list_queues
      result = execute(sql, params)
      result.map { |row| row["queue_name"] }
    end

    # Executes a SQL query with parameters using a connection from the pool.
    #
    # @param sql [String] The SQL query to execute
    # @param params [Array] Parameters to bind to the query
    # @return [PG::Result] The result of the query
    #
    # @example
    #   result = client.execute("SELECT * FROM pgmq.list_queues()", [])
    def execute(sql, params = [])
      pool.acquire do |conn|
        conn.execute(sql, params)
      end
    end

    # Executes a block within a database transaction.
    #
    # @yield [Connection] Yields a connection object to the block
    # @return [Object] The return value of the block
    #
    # @example
    #   client.transaction do |conn|
    #     # All operations here are executed in a transaction
    #     conn.execute("INSERT INTO ...", [])
    #   end
    def transaction(&block)
      pool.acquire do |conn|
        conn.transaction(&block)
      end
    end

    # Closes all connections in the pool.
    # Should be called when the client is no longer needed.
    #
    # @return [void]
    #
    # @example
    #   client = PGMQ::Client.new(database_url: "postgres://localhost/mydb")
    #   # ... use client ...
    #   client.close
    def close
      pool.close
    end
  end
end
