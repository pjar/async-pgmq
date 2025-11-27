# frozen_string_literal: true

module PGMQ
  module Sync
    class Client
      def initialize(**options)
        @async_client = PGMQ::Client.new(**options)
      end

      def queue(name)
        Queue.new(name, @async_client)
      end

      def create_queue(name)
        Async { @async_client.create_queue(name) }.wait
        queue(name)
      end

      def drop_queue(name)
        Async { @async_client.drop_queue(name) }.wait
      end

      def list_queues
        Async { @async_client.list_queues }.wait
      end

      def close
        @async_client.close
      end
    end

    class Queue
      def initialize(name, async_client)
        @async_queue = PGMQ::Queue.new(name, async_client)
      end

      def send(message, delay: nil)
        Async { @async_queue.send(message, delay:) }.wait
      end

      def read(vt: 30, limit: 1)
        Async { @async_queue.read(vt:, limit:) }.wait
      end

      def pop
        Async { @async_queue.pop }.wait
      end

      def delete(msg_id)
        Async { @async_queue.delete(msg_id) }.wait
      end

      def archive(msg_id)
        Async { @async_queue.archive(msg_id) }.wait
      end

      def purge
        Async { @async_queue.purge }.wait
      end
    end
  end
end
