# frozen_string_literal: true

require "test_helper"

class TestQueue < Minitest::Test
  def setup
    @mock_client = Minitest::Mock.new
  end

  def test_initialize_with_string_name
    queue = PGMQ::Queue.new("my_queue", @mock_client)

    assert_equal "my_queue", queue.name
    refute_nil queue.client
  end

  def test_initialize_with_symbol_name
    queue = PGMQ::Queue.new(:my_queue, @mock_client)

    assert_equal "my_queue", queue.name
  end

  def test_initialize_validates_name
    error = assert_raises(PGMQ::InvalidQueueNameError) do
      PGMQ::Queue.new("123invalid", @mock_client)
    end
    assert_match(/Invalid queue name/, error.message)

    assert_raises(PGMQ::InvalidQueueNameError) do
      PGMQ::Queue.new("with-dashes", @mock_client)
    end

    assert_raises(PGMQ::InvalidQueueNameError) do
      PGMQ::Queue.new("with spaces", @mock_client)
    end
  end

  def test_valid_queue_names
    valid_names = ["queue", "my_queue", "_private", "Queue123", "_test_queue_v2"]

    valid_names.each do |name|
      queue = PGMQ::Queue.new(name, @mock_client)
      assert_equal name, queue.name
    end
  end

  def test_send_returns_message_id
    mock_result = [{ "send" => "42" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    msg_id = queue.send({ test: "data" })

    assert_equal 42, msg_id
    @mock_client.verify
  end

  def test_send_with_delay
    mock_result = [{ "send" => "99" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    msg_id = queue.send({ test: "delayed" }, delay: 60)

    assert_equal 99, msg_id
    @mock_client.verify
  end

  def test_read_returns_messages
    mock_result = [
      {
        "msg_id" => "1",
        "read_ct" => "0",
        "enqueued_at" => Time.now.to_s,
        "vt" => Time.now.to_s,
        "message" => '{"test":"data"}'
      }
    ]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    messages = queue.read(vt: 30, limit: 1)

    assert_instance_of Array, messages
    assert_equal 1, messages.length
    assert_instance_of PGMQ::Message, messages.first
    @mock_client.verify
  end

  def test_read_empty_queue
    @mock_client.expect(:execute, [], [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    messages = queue.read(vt: 30, limit: 1)

    assert_empty messages
    @mock_client.verify
  end

  def test_pop_returns_message
    mock_result = [
      {
        "msg_id" => "1",
        "read_ct" => "0",
        "enqueued_at" => Time.now.to_s,
        "vt" => Time.now.to_s,
        "message" => '{"test":"data"}'
      }
    ]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    message = queue.pop

    assert_instance_of PGMQ::Message, message
    @mock_client.verify
  end

  def test_pop_empty_queue_returns_nil
    @mock_client.expect(:execute, [], [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    message = queue.pop

    assert_nil message
    @mock_client.verify
  end

  def test_delete_returns_true
    mock_result = [{ "delete" => "t" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    result = queue.delete(123)

    assert_equal true, result
    @mock_client.verify
  end

  def test_delete_returns_false
    mock_result = [{ "delete" => "f" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    result = queue.delete(999)

    assert_equal false, result
    @mock_client.verify
  end

  def test_archive_returns_true
    mock_result = [{ "archive" => "t" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    result = queue.archive(123)

    assert_equal true, result
    @mock_client.verify
  end

  def test_archive_returns_false
    mock_result = [{ "archive" => "f" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    result = queue.archive(999)

    assert_equal false, result
    @mock_client.verify
  end

  def test_set_vt_returns_message
    mock_result = [
      {
        "msg_id" => "1",
        "read_ct" => "1",
        "enqueued_at" => Time.now.to_s,
        "vt" => (Time.now + 60).to_s,
        "message" => '{"test":"data"}'
      }
    ]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    message = queue.set_vt(1, 60)

    assert_instance_of PGMQ::Message, message
    @mock_client.verify
  end

  def test_set_vt_returns_nil_when_not_found
    @mock_client.expect(:execute, [], [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    message = queue.set_vt(999, 60)

    assert_nil message
    @mock_client.verify
  end

  def test_purge_returns_count
    mock_result = [{ "purge_queue" => "5" }]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    count = queue.purge

    assert_equal 5, count
    @mock_client.verify
  end

  def test_metrics_returns_hash
    mock_result = [
      {
        "queue_name" => "test_queue",
        "queue_length" => "10",
        "newest_msg_age_sec" => "5",
        "oldest_msg_age_sec" => "100",
        "total_messages" => "100"
      }
    ]
    @mock_client.expect(:execute, mock_result, [String, Array])

    queue = PGMQ::Queue.new("test_queue", @mock_client)
    metrics = queue.metrics

    assert_instance_of Hash, metrics
    assert_equal "test_queue", metrics["queue_name"]
    assert_equal "10", metrics["queue_length"]
    @mock_client.verify
  end

  def test_subscribe_returns_consumer
    queue = PGMQ::Queue.new("test_queue", @mock_client)
    consumer = queue.subscribe(vt: 30, poll_interval: 1.0)

    assert_instance_of PGMQ::Consumer, consumer
  end

  def test_subscribe_with_block
    queue = PGMQ::Queue.new("test_queue", @mock_client)
    processor = ->(msg) { puts msg }
    consumer = queue.subscribe(vt: 30, poll_interval: 1.0, &processor)

    assert_instance_of PGMQ::Consumer, consumer
  end
end
