# frozen_string_literal: true

require "test_helper"

class TestClient < Minitest::Test
  def setup
    @mock_pool = Minitest::Mock.new
  end

  def test_initialize_with_database_url
    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      assert_instance_of PGMQ::Client, client
    end
  end

  def test_initialize_without_database_url_raises_error
    PGMQ.reset_configuration!
    error = assert_raises(PGMQ::ConnectionError) do
      PGMQ::Client.new
    end
    assert_match(/No database URL provided/, error.message)
  end

  def test_initialize_uses_configuration
    PGMQ.configure do |config|
      config.database_url = "postgres://localhost/config_test"
      config.pool_size = 10
    end

    # Track the arguments passed to Pool.new
    captured_args = nil
    pool_stub = ->(database_url:, size:, **opts) do
      captured_args = { database_url: database_url, size: size }
      @mock_pool
    end

    PGMQ::Pool.stub(:new, pool_stub) do
      PGMQ::Client.new
      assert_equal "postgres://localhost/config_test", captured_args[:database_url]
      assert_equal 10, captured_args[:size]
    end
  ensure
    PGMQ.reset_configuration!
  end

  def test_queue_returns_queue_instance
    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      queue = client.queue("test_queue")

      assert_instance_of PGMQ::Queue, queue
      assert_equal "test_queue", queue.name
      assert_equal client, queue.client
    end
  end

  def test_bracket_notation_for_queue
    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      queue = client["test_queue"]

      assert_instance_of PGMQ::Queue, queue
      assert_equal "test_queue", queue.name
    end
  end

  def test_create_queue_returns_queue
    mock_result = []
    @mock_pool.expect(:acquire, mock_result) { |&block| block.call(mock_connection) }

    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      queue = client.create_queue("new_queue")

      assert_instance_of PGMQ::Queue, queue
      assert_equal "new_queue", queue.name
    end
  end

  def test_drop_queue_returns_true
    mock_result = []
    @mock_pool.expect(:acquire, mock_result) { |&block| block.call(mock_connection) }

    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      result = client.drop_queue("old_queue")

      assert_equal true, result
    end
  end

  def test_list_queues_returns_array
    mock_result = [{ "queue_name" => "queue1" }, { "queue_name" => "queue2" }]
    @mock_pool.expect(:acquire, mock_result) { |&block| block.call(mock_connection) }

    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      queues = client.list_queues

      assert_instance_of Array, queues
      assert_equal ["queue1", "queue2"], queues
    end
  end

  def test_execute_delegates_to_pool
    mock_result = [{ "result" => "success" }]
    @mock_pool.expect(:acquire, mock_result) { |&block| block.call(mock_connection) }

    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      result = client.execute("SELECT 1", [])

      assert_equal mock_result, result
    end
  end

  def test_transaction_delegates_to_pool
    # Create a stub for pool.acquire that yields a mock connection
    pool_stub = Object.new
    def pool_stub.acquire(&block)
      conn = Minitest::Mock.new
      conn.expect(:transaction, nil) do |&tx_block|
        tx_block.call(conn) if tx_block
      end
      block.call(conn)
      conn.verify
    end

    pool_stub_constructor = ->(**_args) { pool_stub }

    PGMQ::Pool.stub(:new, pool_stub_constructor) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")

      yielded = false
      client.transaction do |conn|
        yielded = true
      end

      assert yielded
    end
  end

  def test_close_closes_pool
    @mock_pool.expect(:close, nil)

    PGMQ::Pool.stub(:new, @mock_pool) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      client.close

      @mock_pool.verify
    end
  end

  def test_pool_reader
    pool_instance = Object.new
    PGMQ::Pool.stub(:new, ->(**_args) { pool_instance }) do
      client = PGMQ::Client.new(database_url: "postgres://localhost/test")
      assert_equal pool_instance, client.pool
    end
  end

  private

  def mock_connection
    conn = Minitest::Mock.new
    conn.expect(:execute, [], [String, Array])
    conn
  end
end
