# frozen_string_literal: true

module PGMQ
  class Connection
    def initialize(pg_connection)
      @conn = pg_connection
    end

    def execute(sql, params = [])
      @conn.exec_params(sql, params)
    end

    def transaction
      @conn.transaction { yield self }
    end

    def close
      @conn.close unless @conn.finished?
    end

    def finished?
      @conn.finished?
    end
  end
end
