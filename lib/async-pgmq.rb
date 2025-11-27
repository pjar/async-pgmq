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
require_relative "pgmq/sync"

module PGMQ
  class << self
    def configuration
      @configuration ||= Configuration.new
    end

    def configure
      yield(configuration)
    end

    def reset_configuration!
      @configuration = Configuration.new
    end
  end
end
