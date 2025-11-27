# frozen_string_literal: true

require "test_helper"

class TestSync < Minitest::Test
  def setup
    @database_url = ENV.fetch("DATABASE_URL", "postgres://postgres:postgres@localhost/pgmq_test")
  end

  def teardown
    @client&.close
  end

  def test_sync_client_initialization
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    assert_instance_of PGMQ::Sync::Client, @client
    assert_instance_of PGMQ::Client, @client.instance_variable_get(:@async_client)
  end

  def test_sync_client_from_global_configuration
    PGMQ.configure do |config|
      config.database_url = @database_url
    end

    @client = PGMQ::Sync::Client.new
    assert_instance_of PGMQ::Sync::Client, @client
  ensure
    PGMQ.reset_configuration!
  end

  def test_create_and_drop_queue
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_#{SecureRandom.hex(4)}"

    # Create queue
    queue = @client.create_queue(queue_name)
    assert_instance_of PGMQ::Sync::Queue, queue
    assert_equal queue_name, queue.instance_variable_get(:@async_queue).name

    # Verify queue exists
    queues = @client.list_queues
    assert_includes queues, queue_name

    # Drop queue
    result = @client.drop_queue(queue_name)
    assert_equal true, result

    # Verify queue is gone
    queues = @client.list_queues
    refute_includes queues, queue_name
  end

  def test_get_queue_instance
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_#{SecureRandom.hex(4)}"

    queue = @client.queue(queue_name)
    assert_instance_of PGMQ::Sync::Queue, queue
  end

  def test_list_queues
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_list_#{SecureRandom.hex(4)}"

    @client.create_queue(queue_name)
    queues = @client.list_queues

    assert_instance_of Array, queues
    assert_includes queues, queue_name

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_send
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_send_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    msg_id = queue.send({ test: "message" })
    assert_instance_of Integer, msg_id
    assert msg_id > 0

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_send_with_delay
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_delay_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    msg_id = queue.send({ test: "delayed" }, delay: 60)
    assert_instance_of Integer, msg_id
    assert msg_id > 0

    # Should not be readable immediately
    messages = queue.read(vt: 30, limit: 1)
    assert_empty messages

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_read
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_read_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    # Send a message
    queue.send({ data: "test" })

    # Read it back
    messages = queue.read(vt: 30, limit: 1)
    assert_instance_of Array, messages
    assert_equal 1, messages.size
    assert_instance_of PGMQ::Message, messages.first
    assert_equal({ "data" => "test" }, messages.first.message)

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_pop
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_pop_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    # Send a message
    queue.send({ data: "test pop" })

    # Pop it
    msg = queue.pop
    assert_instance_of PGMQ::Message, msg
    assert_equal({ "data" => "test pop" }, msg.message)

    # Queue should be empty now
    msg2 = queue.pop
    assert_nil msg2

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_delete
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_delete_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    # Send and read a message
    queue.send({ data: "test delete" })
    messages = queue.read(vt: 30, limit: 1)
    msg_id = messages.first.id

    # Delete it
    result = queue.delete(msg_id)
    assert_equal true, result

    # Try to delete again - should return false
    result2 = queue.delete(msg_id)
    assert_equal false, result2

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_archive
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_archive_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    # Send and read a message
    queue.send({ data: "test archive" })
    messages = queue.read(vt: 30, limit: 1)
    msg_id = messages.first.id

    # Archive it
    result = queue.archive(msg_id)
    assert_equal true, result

    # Try to archive again - should return false
    result2 = queue.archive(msg_id)
    assert_equal false, result2

    @client.drop_queue(queue_name)
  end

  def test_sync_queue_purge
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_purge_#{SecureRandom.hex(4)}"
    queue = @client.create_queue(queue_name)

    # Send multiple messages
    5.times { |i| queue.send({ index: i }) }

    # Purge them
    purged = queue.purge
    assert_equal 5, purged

    # Queue should be empty
    messages = queue.read(vt: 30, limit: 10)
    assert_empty messages

    @client.drop_queue(queue_name)
  end

  def test_sync_operations_work_without_async_blocks
    # This test verifies that sync operations can be used
    # in regular synchronous code without Async blocks
    @client = PGMQ::Sync::Client.new(database_url: @database_url)
    queue_name = "test_sync_plain_#{SecureRandom.hex(4)}"

    # All operations should work in plain synchronous code
    queue = @client.create_queue(queue_name)
    msg_id = queue.send({ test: "sync" })
    messages = queue.read(limit: 1)
    queue.delete(messages.first.id)
    @client.drop_queue(queue_name)

    # If we got here without errors, the test passes
    assert true
  end

  def test_sync_client_close
    @client = PGMQ::Sync::Client.new(database_url: @database_url)

    # Close should work without errors
    @client.close

    # Set to nil so teardown doesn't try to close again
    @client = nil

    assert true
  end
end
