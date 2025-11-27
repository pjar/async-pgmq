# frozen_string_literal: true

module PGMQ
  # Configuration stores global settings for PGMQ clients.
  # These settings are used as defaults when creating new Client instances.
  #
  # @example Configure PGMQ
  #   PGMQ.configure do |config|
  #     config.database_url = "postgres://localhost/mydb"
  #     config.pool_size = 10
  #     config.pool_timeout = 10.0
  #     config.logger = Logger.new($stdout)
  #   end
  class Configuration
    # @return [String, nil] PostgreSQL database URL (defaults to DATABASE_URL env var)
    attr_accessor :database_url

    # @return [Integer] Maximum number of connections in the pool (default: 5)
    attr_accessor :pool_size

    # @return [Float] Connection acquisition timeout in seconds (default: 5.0)
    attr_accessor :pool_timeout

    # @return [Logger, nil] Logger instance for PGMQ operations (default: nil)
    attr_accessor :logger

    # @return [Boolean] Whether to log SQL queries (default: false)
    attr_accessor :log_queries

    # Initializes a new Configuration with default values.
    #
    # @api private
    def initialize
      @database_url = ENV.fetch("DATABASE_URL", nil)
      @pool_size = 5
      @pool_timeout = 5.0
      @logger = nil
      @log_queries = false
    end
  end
end
