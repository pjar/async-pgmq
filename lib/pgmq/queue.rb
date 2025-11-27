# frozen_string_literal: true

module PGMQ
  class Queue
    attr_reader :name, :client

    def initialize(name, client)
      @name = name.to_s
      @client = client
      validate_name!
    end

    def send(message, delay: nil)
      json = Oj.dump(message, mode: :compat)
      sql, params = delay ? SQL.send_with_delay(name, json, delay) : SQL.send(name, json)

      result = client.execute(sql, params)
      result.first["send"].to_i
    end

    def read(vt: 30, limit: 1)
      sql, params = SQL.read(name, vt, limit)
      result = client.execute(sql, params)
      result.map { |row| Message.new(row) }
    end

    def pop
      sql, params = SQL.pop(name)
      result = client.execute(sql, params)
      result.first ? Message.new(result.first) : nil
    end

    def delete(msg_id)
      sql, params = SQL.delete(name, msg_id)
      result = client.execute(sql, params)
      result.first["delete"] == "t"
    end

    def archive(msg_id)
      sql, params = SQL.archive(name, msg_id)
      result = client.execute(sql, params)
      result.first["archive"] == "t"
    end

    def set_vt(msg_id, vt)
      sql, params = SQL.set_vt(name, msg_id, vt)
      result = client.execute(sql, params)
      Message.new(result.first) if result.first
    end

    def purge
      sql, params = SQL.purge_queue(name)
      result = client.execute(sql, params)
      result.first["purge_queue"].to_i
    end

    def metrics
      sql, params = SQL.metrics(name)
      result = client.execute(sql, params)
      result.first
    end

    def subscribe(vt: 30, poll_interval: 1.0, &block)
      Consumer.new(self, vt:, poll_interval:, &block)
    end

    private

    def validate_name!
      return if name.match?(/\A[a-zA-Z_][a-zA-Z0-9_]*\z/)

      raise InvalidQueueNameError, "Invalid queue name: #{name}"
    end
  end
end
