# frozen_string_literal: true

module PGMQ
  class Worker
    class << self
      attr_accessor :queue_name, :visibility_timeout, :poll_interval, :concurrency

      def queue(name)
        self.queue_name = name.to_s
      end

      def vt(seconds)
        self.visibility_timeout = seconds
      end

      def interval(seconds)
        self.poll_interval = seconds
      end

      def threads(count)
        self.concurrency = count
      end
    end

    # Default settings
    self.visibility_timeout = 30
    self.poll_interval = 1.0
    self.concurrency = 1

    attr_reader :message, :queue

    def initialize(queue:, message:)
      @queue = queue
      @message = message
    end

    def perform
      raise NotImplementedError, "Subclasses must implement #perform"
    end

    def body
      message.message
    end

    def msg_id
      message.id
    end
  end
end
