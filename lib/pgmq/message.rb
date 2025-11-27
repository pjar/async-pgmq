# frozen_string_literal: true

module PGMQ
  class Message
    attr_reader :id, :read_count, :enqueued_at, :vt, :message

    def initialize(row)
      @id = row["msg_id"].to_i
      @read_count = row["read_ct"].to_i
      @enqueued_at = parse_time(row["enqueued_at"])
      @vt = parse_time(row["vt"])
      @message = Oj.load(row["message"], symbol_keys: true)
    end

    def visible?
      vt.nil? || Time.now >= vt
    end

    def age
      Time.now - enqueued_at
    end

    def to_h
      { id:, read_count:, enqueued_at:, vt:, message: }
    end

    private

    def parse_time(value)
      return nil if value.nil?

      value.is_a?(Time) ? value : Time.parse(value)
    end
  end
end
