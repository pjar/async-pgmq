# frozen_string_literal: true

require "async"
require "async/pool"
require "pg"
require "oj"

require_relative "pgmq/version"
require_relative "pgmq/errors"
require_relative "pgmq/configuration"
require_relative "pgmq/sql"
require_relative "pgmq/message"
require_relative "pgmq/connection"
require_relative "pgmq/pool"
require_relative "pgmq/queue"
require_relative "pgmq/client"
require_relative "pgmq/consumer"
require_relative "pgmq/worker"
require_relative "pgmq/runner"
require_relative "pgmq/sync"

# PGMQ is a Ruby client library for Postgres Message Queue (PGMQ).
# It provides both async and synchronous interfaces for queue-based messaging
# using PostgreSQL as the backend.
#
# @example Basic async usage
#   PGMQ.configure do |config|
#     config.database_url = "postgres://localhost/mydb"
#     config.pool_size = 10
#   end
#
#   Async do
#     client = PGMQ::Client.new
#     queue = client.create_queue("tasks")
#
#     # Send a message
#     msg_id = queue.send({ task: "process_order", order_id: 123 })
#
#     # Consume messages
#     consumer = queue.subscribe(vt: 30) do |msg|
#       puts "Processing: #{msg.message}"
#     end
#     consumer.start
#
#     sleep 60
#     consumer.stop
#     client.close
#   end
#
# @example Synchronous usage
#   client = PGMQ::Sync::Client.new(database_url: "postgres://localhost/mydb")
#   queue = client.create_queue("tasks")
#   queue.send({ task: "send_email", to: "user@example.com" })
#   messages = queue.read(vt: 30, limit: 10)
#   client.close
#
# @see https://github.com/tembo-io/pgmq PGMQ documentation
module PGMQ
  class << self
    # Returns the current global configuration.
    #
    # @return [Configuration] The configuration object
    #
    # @example
    #   config = PGMQ.configuration
    #   puts config.database_url
    def configuration
      @configuration ||= Configuration.new
    end

    # Configures PGMQ with a block.
    #
    # @yield [Configuration] The configuration object
    # @return [void]
    #
    # @example
    #   PGMQ.configure do |config|
    #     config.database_url = "postgres://localhost/mydb"
    #     config.pool_size = 10
    #     config.logger = Logger.new($stdout)
    #   end
    def configure
      yield(configuration)
    end

    # Resets the configuration to default values.
    #
    # @return [Configuration] A new configuration object
    #
    # @example
    #   PGMQ.reset_configuration!
    def reset_configuration!
      @configuration = Configuration.new
    end
  end
end
