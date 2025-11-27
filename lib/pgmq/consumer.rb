# frozen_string_literal: true

require "async/queue"

module PGMQ
  class Consumer
    def initialize(queue, vt: 30, poll_interval: 1.0, &processor)
      @queue = queue
      @vt = vt
      @poll_interval = poll_interval
      @processor = processor
      @running = false
      @output = Async::Queue.new
    end

    def start
      @running = true

      Async do
        while @running
          messages = @queue.read(vt: @vt, limit: 10)

          if messages.empty?
            sleep(@poll_interval)
          else
            messages.each do |msg|
              if @processor
                process_message(msg)
              else
                @output.enqueue(msg)
              end
            end
          end
        end
      end
    end

    def stop
      @running = false
    end

    def each(&block)
      return enum_for(:each) unless block_given?

      Async do
        start unless @running
        while @running
          msg = @output.dequeue
          yield msg
        end
      end
    end

    private

    def process_message(msg)
      @processor.call(msg)
      @queue.delete(msg.id)
    rescue StandardError => e
      PGMQ.configuration.logger&.error("Consumer error: #{e.message}")
    end
  end
end
