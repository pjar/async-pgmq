# frozen_string_literal: true

module PGMQ
  class Configuration
    attr_accessor :database_url, :pool_size, :pool_timeout, :logger, :log_queries

    def initialize
      @database_url = ENV.fetch("DATABASE_URL", nil)
      @pool_size = 5
      @pool_timeout = 5.0
      @logger = nil
      @log_queries = false
    end
  end
end
