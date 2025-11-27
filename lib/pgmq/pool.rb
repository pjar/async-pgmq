# frozen_string_literal: true

require "async/pool"
require "async/pool/controller"

module PGMQ
  class Pool
    def initialize(database_url:, size: 5, timeout: 5.0)
      @database_url = database_url
      @controller = Async::Pool::Controller.wrap(limit: size) do
        pg = PG.connect(database_url)
        Connection.new(pg)
      end
    end

    def acquire(&block)
      @controller.acquire(&block)
    end

    def close
      @controller.close
    end
  end
end
