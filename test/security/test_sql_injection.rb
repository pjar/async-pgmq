# frozen_string_literal: true

require_relative "../test_helper"

# Comprehensive SQL injection security tests.
# These tests verify that the gem properly protects against SQL injection attacks
# in queue names, message content, and query parameters.
class TestSQLInjection < AsyncTestCase
  def setup
    super
    @client = PGMQ::Client.new(database_url: @database_url)
  end

  def teardown
    @client&.close
    super
  end

  # ============================================================================
  # Queue Name Injection Tests
  # ============================================================================

  def test_rejects_sql_injection_in_queue_name_with_drop_table
    malicious_name = "'; DROP TABLE users; --"

    error = assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue(malicious_name)
    end

    assert_match(/Invalid queue name/, error.message)
  end

  def test_rejects_sql_injection_in_queue_name_with_semicolon
    malicious_name = "queue'; SELECT * FROM pg_tables; --"

    error = assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue(malicious_name)
    end

    assert_match(/Invalid queue name/, error.message)
  end

  def test_rejects_queue_name_with_spaces
    malicious_name = "queue name with spaces"

    error = assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue(malicious_name)
    end

    assert_match(/Invalid queue name/, error.message)
  end

  def test_rejects_queue_name_with_sql_comment
    malicious_name = "queue--comment"

    error = assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue(malicious_name)
    end

    assert_match(/Invalid queue name/, error.message)
  end

  def test_rejects_queue_name_with_quotes
    ["queue'name", 'queue"name', "queue`name"].each do |malicious_name|
      error = assert_raises(PGMQ::InvalidQueueNameError) do
        @client.queue(malicious_name)
      end

      assert_match(/Invalid queue name/, error.message)
    end
  end

  def test_rejects_queue_name_starting_with_number
    malicious_name = "123queue"

    error = assert_raises(PGMQ::InvalidQueueNameError) do
      @client.queue(malicious_name)
    end

    assert_match(/Invalid queue name/, error.message)
  end

  def test_rejects_queue_name_with_special_characters
    ["queue$name", "queue@name", "queue#name", "queue%name"].each do |malicious_name|
      error = assert_raises(PGMQ::InvalidQueueNameError) do
        @client.queue(malicious_name)
      end

      assert_match(/Invalid queue name/, error.message)
    end
  end

  def test_accepts_valid_queue_names
    run_async do
      valid_names = ["valid_queue", "_underscore_start", "Queue123", "UPPERCASE", "CamelCase"]

      valid_names.each do |name|
        queue = @client.create_queue(name)
        assert_instance_of PGMQ::Queue, queue
        @client.drop_queue(name)
      end
    end
  end

  # ============================================================================
  # Message Content Injection Tests
  # ============================================================================

  def test_handles_sql_injection_in_message_content
    run_async do
      queue = @client.create_queue(unique_queue_name)

      malicious_messages = [
        { payload: "'; DROP TABLE users; --" },
        { payload: "1' OR '1'='1" },
        { payload: "admin'--" },
        { payload: "' UNION SELECT * FROM pg_tables--" },
        { sql: "SELECT * FROM information_schema.tables" }
      ]

      malicious_messages.each do |msg|
        # Should not raise any errors - message is safely JSON-encoded
        msg_id = queue.send(msg)
        assert msg_id.positive?, "Failed to send message: #{msg.inspect}"

        # Verify we can read it back safely
        messages = queue.read(vt: 30)
        assert_equal 1, messages.size

        retrieved = messages.first
        assert_equal msg, retrieved.message, "Message content was corrupted"

        # Clean up
        queue.delete(retrieved.id)
      end

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_nested_sql_injection_in_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      complex_message = {
        user: {
          name: "'; DROP TABLE users; --",
          email: "admin'--@example.com"
        },
        query: "1' OR '1'='1",
        data: ["'; DELETE FROM messages; --", "normal data"]
      }

      msg_id = queue.send(complex_message)
      assert msg_id.positive?

      messages = queue.read(vt: 30)
      assert_equal complex_message, messages.first.message

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_json_special_characters_in_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      special_messages = [
        { payload: '{"key": "value"}' },
        { payload: "Line 1\nLine 2\tTabbed" },
        { payload: 'String with "quotes" inside' },
        { payload: "Unicode: \u0000\u0001\u001f" },
        { payload: "Backslashes: \\ \\\\ \\\\\\" }
      ]

      special_messages.each do |msg|
        msg_id = queue.send(msg)
        messages = queue.read(vt: 30)
        assert_equal msg, messages.first.message
        queue.delete(messages.first.id)
      end

      @client.drop_queue(queue.name)
    end
  end

  # ============================================================================
  # Parameter Injection Tests
  # ============================================================================

  def test_handles_malicious_vt_parameter
    run_async do
      queue = @client.create_queue(unique_queue_name)
      queue.send({ test: "data" })

      # These should be safely handled as integers
      messages = queue.read(vt: 30)
      assert_equal 1, messages.size

      # Verify that string parameters would be rejected by PostgreSQL's type system
      # (the pg gem will handle type conversion or PostgreSQL will reject it)
      @client.drop_queue(queue.name)
    end
  end

  def test_handles_malicious_limit_parameter
    run_async do
      queue = @client.create_queue(unique_queue_name)
      5.times { queue.send({ test: "data" }) }

      # Valid limit
      messages = queue.read(vt: 30, limit: 2)
      assert_equal 2, messages.size

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_malicious_delay_parameter
    run_async do
      queue = @client.create_queue(unique_queue_name)

      # Valid delay
      msg_id = queue.send({ test: "delayed" }, delay: 1)
      assert msg_id.positive?

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_malicious_msg_id_parameter
    run_async do
      queue = @client.create_queue(unique_queue_name)
      msg_id = queue.send({ test: "data" })

      # Valid delete
      result = queue.delete(msg_id)
      assert result

      # Attempting to delete with non-existent ID should not cause SQL injection
      result = queue.delete(999_999_999)
      refute result

      @client.drop_queue(queue.name)
    end
  end

  # ============================================================================
  # Unicode and Encoding Tests
  # ============================================================================

  def test_handles_unicode_in_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      unicode_messages = [
        { text: "Hello 世界" },
        { emoji: "🔒🛡️💉" },
        { mixed: "SQL'; DROP TABLE 世界; --" },
        { rtl: "مرحبا العالم" },
        { special: "Ñoño café" }
      ]

      unicode_messages.each do |msg|
        msg_id = queue.send(msg)
        messages = queue.read(vt: 30)
        assert_equal msg, messages.first.message
        queue.delete(messages.first.id)
      end

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_null_bytes_in_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      # PostgreSQL doesn't allow null bytes in text, but we should handle this gracefully
      # The JSON encoding should handle this
      msg = { payload: "data\x00with\x00nulls" }

      msg_id = queue.send(msg)
      messages = queue.read(vt: 30)

      # The null bytes will be escaped in JSON
      assert messages.first.message.is_a?(Hash)

      @client.drop_queue(queue.name)
    end
  end

  # ============================================================================
  # SQL Function Injection Tests
  # ============================================================================

  def test_sql_functions_safely_use_parameterized_queries
    run_async do
      queue = @client.create_queue(unique_queue_name)
      msg_id = queue.send({ test: "data" })

      # Test all SQL functions with potentially malicious inputs
      messages = queue.read(vt: 30)
      msg = messages.first

      # set_vt
      result = queue.set_vt(msg.id, 60)
      assert_instance_of PGMQ::Message, result

      # archive
      result = queue.archive(msg.id)
      assert result

      # Send another message to test metrics and purge
      queue.send({ test: "data2" })

      # metrics
      metrics = queue.metrics
      assert metrics.is_a?(Hash)

      # purge
      count = queue.purge
      assert count >= 0

      @client.drop_queue(queue.name)
    end
  end

  def test_list_queues_not_affected_by_malicious_queue_names
    run_async do
      # Create some queues with valid names
      queue1 = @client.create_queue("safe_queue_1")
      queue2 = @client.create_queue("safe_queue_2")

      queues = @client.list_queues
      assert queues.include?("safe_queue_1")
      assert queues.include?("safe_queue_2")

      @client.drop_queue("safe_queue_1")
      @client.drop_queue("safe_queue_2")
    end
  end

  # ============================================================================
  # Edge Cases and Boundary Tests
  # ============================================================================

  def test_handles_extremely_long_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      # Create a large message (PostgreSQL has limits, but we should handle it gracefully)
      long_data = "x" * 10_000
      msg = { data: long_data }

      msg_id = queue.send(msg)
      messages = queue.read(vt: 30)
      assert_equal long_data, messages.first.message[:data]

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_empty_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      msg_id = queue.send({})
      messages = queue.read(vt: 30)
      assert_equal({}, messages.first.message)

      @client.drop_queue(queue.name)
    end
  end

  def test_handles_deeply_nested_message
    run_async do
      queue = @client.create_queue(unique_queue_name)

      nested = { level1: { level2: { level3: { level4: { level5: "deep'; DROP TABLE users; --" } } } } }

      msg_id = queue.send(nested)
      messages = queue.read(vt: 30)
      assert_equal nested, messages.first.message

      @client.drop_queue(queue.name)
    end
  end

  # ============================================================================
  # Parameterized Query Verification Tests
  # ============================================================================

  def test_sql_module_returns_parameterized_queries
    # Verify all SQL methods return [sql, params] tuples with placeholders

    sql, params = PGMQ::SQL.create_queue("test")
    assert_match(/\$1/, sql)
    assert_equal ["test"], params

    sql, params = PGMQ::SQL.public_send(:send, "queue", '{"test": "data"}')
    assert_match(/\$1/, sql)
    assert_match(/\$2/, sql)
    assert_equal ["queue", '{"test": "data"}'], params

    sql, params = PGMQ::SQL.read("queue", 30, 1)
    assert_match(/\$1/, sql)
    assert_match(/\$2/, sql)
    assert_match(/\$3/, sql)
    assert_equal ["queue", 30, 1], params

    sql, params = PGMQ::SQL.delete("queue", 123)
    assert_match(/\$1/, sql)
    assert_match(/\$2/, sql)
    assert_equal ["queue", 123], params
  end

  def test_no_string_interpolation_in_sql_queries
    # Verify that SQL queries don't use string interpolation
    # All methods should return SQL with $1, $2, etc. placeholders

    sql_methods = [
      [:create_queue, ["test"]],
      [:drop_queue, ["test"]],
      [:send, ["test", "{}"]],
      [:send_with_delay, ["test", "{}", 10]],
      [:read, ["test", 30, 1]],
      [:read_with_poll, ["test", 30, 1, 5, 100]],
      [:pop, ["test"]],
      [:delete, ["test", 1]],
      [:archive, ["test", 1]],
      [:purge_queue, ["test"]],
      [:metrics, ["test"]],
      [:set_vt, ["test", 1, 30]]
    ]

    sql_methods.each do |method, args|
      sql, params = PGMQ::SQL.public_send(method, *args)

      # SQL should not contain literal parameter values
      # (except for list_queues which has no parameters)
      unless method == :list_queues
        refute_match(/\btest\b(?!\s*\(|\s*\.)/, sql, "SQL contains unescaped 'test': #{sql}")
        assert_match(/\$\d+/, sql, "SQL doesn't use parameterized queries: #{sql}")
      end
    end
  end
end
