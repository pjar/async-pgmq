# frozen_string_literal: true

require "test_helper"

class TestMessage < Minitest::Test
  def test_initialize_with_row_data
    enqueued = Time.now - 60
    vt_time = Time.now + 30

    row = {
      "msg_id" => "42",
      "read_ct" => "3",
      "enqueued_at" => enqueued.to_s,
      "vt" => vt_time.to_s,
      "message" => '{"order_id": 123, "amount": 99.99}'
    }

    message = PGMQ::Message.new(row)

    assert_equal 42, message.id
    assert_equal 3, message.read_count
    assert_instance_of Time, message.enqueued_at
    assert_instance_of Time, message.vt
    assert_equal({ order_id: 123, amount: 99.99 }, message.message)
  end

  def test_initialize_with_time_objects
    enqueued = Time.now - 60
    vt_time = Time.now + 30

    row = {
      "msg_id" => "42",
      "read_ct" => "3",
      "enqueued_at" => enqueued,
      "vt" => vt_time,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)

    assert_equal enqueued, message.enqueued_at
    assert_equal vt_time, message.vt
  end

  def test_initialize_with_nil_vt
    row = {
      "msg_id" => "1",
      "read_ct" => "0",
      "enqueued_at" => Time.now.to_s,
      "vt" => nil,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)

    assert_nil message.vt
  end

  def test_visible_when_vt_is_nil
    row = {
      "msg_id" => "1",
      "read_ct" => "0",
      "enqueued_at" => Time.now.to_s,
      "vt" => nil,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)

    assert message.visible?
  end

  def test_visible_when_vt_is_in_past
    row = {
      "msg_id" => "1",
      "read_ct" => "1",
      "enqueued_at" => Time.now.to_s,
      "vt" => (Time.now - 10).to_s,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)

    assert message.visible?
  end

  def test_not_visible_when_vt_is_in_future
    row = {
      "msg_id" => "1",
      "read_ct" => "1",
      "enqueued_at" => Time.now.to_s,
      "vt" => (Time.now + 30).to_s,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)

    refute message.visible?
  end

  def test_age_returns_seconds_since_enqueued
    enqueued = Time.now - 120 # 2 minutes ago
    row = {
      "msg_id" => "1",
      "read_ct" => "0",
      "enqueued_at" => enqueued.to_s,
      "vt" => Time.now.to_s,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)
    age = message.age

    assert_operator age, :>=, 120
    assert_operator age, :<=, 125 # Allow some variance
  end

  def test_to_h_returns_hash_representation
    enqueued = Time.now - 60
    vt_time = Time.now + 30

    row = {
      "msg_id" => "42",
      "read_ct" => "3",
      "enqueued_at" => enqueued.to_s,
      "vt" => vt_time.to_s,
      "message" => '{"order_id": 123}'
    }

    message = PGMQ::Message.new(row)
    hash = message.to_h

    assert_instance_of Hash, hash
    assert_equal 42, hash[:id]
    assert_equal 3, hash[:read_count]
    assert_instance_of Time, hash[:enqueued_at]
    assert_instance_of Time, hash[:vt]
    assert_equal({ order_id: 123 }, hash[:message])
  end

  def test_message_with_string_content
    row = {
      "msg_id" => "1",
      "read_ct" => "0",
      "enqueued_at" => Time.now.to_s,
      "vt" => Time.now.to_s,
      "message" => '"simple string"'
    }

    message = PGMQ::Message.new(row)

    assert_equal "simple string", message.message
  end

  def test_message_with_array_content
    row = {
      "msg_id" => "1",
      "read_ct" => "0",
      "enqueued_at" => Time.now.to_s,
      "vt" => Time.now.to_s,
      "message" => '[1, 2, 3]'
    }

    message = PGMQ::Message.new(row)

    assert_equal [1, 2, 3], message.message
  end

  def test_message_with_nested_structure
    row = {
      "msg_id" => "1",
      "read_ct" => "0",
      "enqueued_at" => Time.now.to_s,
      "vt" => Time.now.to_s,
      "message" => '{"user": {"name": "Alice", "age": 30}, "items": [1, 2, 3]}'
    }

    message = PGMQ::Message.new(row)

    assert_equal({ user: { name: "Alice", age: 30 }, items: [1, 2, 3] }, message.message)
  end

  def test_reader_attributes
    row = {
      "msg_id" => "42",
      "read_ct" => "3",
      "enqueued_at" => Time.now.to_s,
      "vt" => Time.now.to_s,
      "message" => '{"test": "data"}'
    }

    message = PGMQ::Message.new(row)

    assert_respond_to message, :id
    assert_respond_to message, :read_count
    assert_respond_to message, :enqueued_at
    assert_respond_to message, :vt
    assert_respond_to message, :message
  end
end
