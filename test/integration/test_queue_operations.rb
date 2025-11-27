# frozen_string_literal: true

require_relative "../test_helper"

class QueueOperationsTest < AsyncTestCase
  def setup
    super
    @client = PGMQ::Client.new(database_url: @database_url)
  end

  def teardown
    @client&.close
    super
  end

  # === Queue Management Tests ===

  def test_create_and_drop_queue
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      assert_instance_of PGMQ::Queue, queue
      assert_equal queue_name, queue.name

      queues = @client.list_queues
      assert_includes queues, queue_name

      @client.drop_queue(queue_name)

      queues_after = @client.list_queues
      refute_includes queues_after, queue_name
    end
  end

  def test_list_queues
    run_async do
      queue1 = unique_queue_name
      queue2 = unique_queue_name

      @client.create_queue(queue1)
      @client.create_queue(queue2)

      queues = @client.list_queues
      assert_includes queues, queue1
      assert_includes queues, queue2

      @client.drop_queue(queue1)
      @client.drop_queue(queue2)
    end
  end

  # === Message Send/Read Tests ===

  def test_send_and_read_message
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      msg_id = queue.send({ order_id: 123, amount: 99.99 })
      assert_kind_of Integer, msg_id
      assert msg_id > 0

      messages = queue.read(vt: 30, limit: 1)
      assert_equal 1, messages.length

      msg = messages.first
      assert_instance_of PGMQ::Message, msg
      assert_equal msg_id, msg.id
      assert_equal({ order_id: 123, amount: 99.99 }, msg.message)
      assert_equal 1, msg.read_count

      @client.drop_queue(queue_name)
    end
  end

  def test_send_with_delay
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      msg_id = queue.send({ delayed: true }, delay: 2)
      assert_kind_of Integer, msg_id

      # Message should not be visible immediately
      messages = queue.read(vt: 30, limit: 1)
      assert_empty messages

      # Wait for delay to pass
      sleep(2.5)

      messages = queue.read(vt: 30, limit: 1)
      assert_equal 1, messages.length
      assert_equal({ delayed: true }, messages.first.message)

      @client.drop_queue(queue_name)
    end
  end

  def test_read_multiple_messages
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      5.times { |i| queue.send({ index: i }) }

      messages = queue.read(vt: 30, limit: 3)
      assert_equal 3, messages.length

      messages.each do |msg|
        assert_instance_of PGMQ::Message, msg
      end

      @client.drop_queue(queue_name)
    end
  end

  def test_read_empty_queue
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      messages = queue.read(vt: 30, limit: 1)
      assert_empty messages

      @client.drop_queue(queue_name)
    end
  end

  # === Delete Tests ===

  def test_delete_message
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      msg_id = queue.send({ to_delete: true })
      messages = queue.read(vt: 30, limit: 1)
      assert_equal 1, messages.length

      result = queue.delete(msg_id)
      assert result

      # Message should be gone after delete
      queue.purge # Clear any remaining messages
      messages = queue.read(vt: 0, limit: 10)
      deleted_msg = messages.find { |m| m.id == msg_id }
      assert_nil deleted_msg

      @client.drop_queue(queue_name)
    end
  end

  def test_delete_nonexistent_message
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      result = queue.delete(999_999)
      refute result

      @client.drop_queue(queue_name)
    end
  end

  # === Archive Tests ===

  def test_archive_message
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      msg_id = queue.send({ to_archive: true })
      messages = queue.read(vt: 30, limit: 1)
      assert_equal 1, messages.length

      result = queue.archive(msg_id)
      assert result

      @client.drop_queue(queue_name)
    end
  end

  # === Pop Tests ===

  def test_pop_message
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      queue.send({ to_pop: true })

      msg = queue.pop
      assert_instance_of PGMQ::Message, msg
      assert_equal({ to_pop: true }, msg.message)

      # Message should be deleted after pop
      messages = queue.read(vt: 0, limit: 10)
      popped_msg = messages.find { |m| m.id == msg.id }
      assert_nil popped_msg

      @client.drop_queue(queue_name)
    end
  end

  def test_pop_empty_queue
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      msg = queue.pop
      assert_nil msg

      @client.drop_queue(queue_name)
    end
  end

  # === Set VT Tests ===

  def test_set_visibility_timeout
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      msg_id = queue.send({ vt_test: true })
      messages = queue.read(vt: 30, limit: 1)
      assert_equal 1, messages.length

      # Set visibility timeout to 0 to make it immediately visible
      updated_msg = queue.set_vt(msg_id, 0)
      assert_instance_of PGMQ::Message, updated_msg
      assert_equal msg_id, updated_msg.id

      # Should be readable again immediately
      messages = queue.read(vt: 30, limit: 1)
      assert_equal 1, messages.length
      assert_equal msg_id, messages.first.id

      @client.drop_queue(queue_name)
    end
  end

  # === Purge Tests ===

  def test_purge_queue
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      5.times { |i| queue.send({ index: i }) }

      count = queue.purge
      assert_equal 5, count

      messages = queue.read(vt: 30, limit: 10)
      assert_empty messages

      @client.drop_queue(queue_name)
    end
  end

  # === Metrics Tests ===

  def test_queue_metrics
    run_async do
      queue_name = unique_queue_name
      queue = @client.create_queue(queue_name)

      3.times { |i| queue.send({ index: i }) }

      metrics = queue.metrics
      assert_kind_of Hash, metrics
      assert_equal queue_name, metrics["queue_name"]
      assert_equal 3, metrics["queue_length"].to_i

      @client.drop_queue(queue_name)
    end
  end

  # === Queue Access via Bracket Notation ===

  def test_queue_bracket_access
    run_async do
      queue_name = unique_queue_name
      @client.create_queue(queue_name)

      queue = @client[queue_name]
      assert_instance_of PGMQ::Queue, queue
      assert_equal queue_name, queue.name

      @client.drop_queue(queue_name)
    end
  end

  # === Invalid Queue Name Tests ===

  def test_invalid_queue_name_raises_error
    assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue("123invalid")
    end

    assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue("with spaces")
    end

    assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue("with-dashes")
    end
  end
end
