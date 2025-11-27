# frozen_string_literal: true

module PGMQ
  module SQL
    module_function

    def create_queue(name)
      ["SELECT pgmq.create($1)", [name.to_s]]
    end

    def drop_queue(name)
      ["SELECT pgmq.drop_queue($1)", [name.to_s]]
    end

    def send(queue, message)
      ["SELECT pgmq.send($1, $2::jsonb)", [queue.to_s, message]]
    end

    def send_with_delay(queue, message, delay)
      ["SELECT pgmq.send($1::text, $2::jsonb, $3::integer)", [queue.to_s, message, delay]]
    end

    def read(queue, vt, qty = 1)
      ["SELECT * FROM pgmq.read($1, $2, $3)", [queue.to_s, vt, qty]]
    end

    def read_with_poll(queue, vt, qty, max_poll_seconds, poll_interval_ms)
      ["SELECT * FROM pgmq.read_with_poll($1, $2, $3, $4, $5)",
       [queue.to_s, vt, qty, max_poll_seconds, poll_interval_ms]]
    end

    def pop(queue)
      ["SELECT * FROM pgmq.pop($1)", [queue.to_s]]
    end

    def delete(queue, msg_id)
      ["SELECT pgmq.delete($1::text, $2::bigint)", [queue.to_s, msg_id]]
    end

    def archive(queue, msg_id)
      ["SELECT pgmq.archive($1::text, $2::bigint)", [queue.to_s, msg_id]]
    end

    def purge_queue(queue)
      ["SELECT pgmq.purge_queue($1)", [queue.to_s]]
    end

    def list_queues
      ["SELECT * FROM pgmq.list_queues()", []]
    end

    def metrics(queue)
      ["SELECT * FROM pgmq.metrics($1)", [queue.to_s]]
    end

    def set_vt(queue, msg_id, vt)
      ["SELECT * FROM pgmq.set_vt($1, $2, $3)", [queue.to_s, msg_id, vt]]
    end
  end
end
