# frozen_string_literal: true

require "test_helper"

class TestSQL < Minitest::Test
  def test_create_queue
    sql, params = PGMQ::SQL.create_queue("my_queue")
    assert_equal "SELECT pgmq.create($1)", sql
    assert_equal ["my_queue"], params
  end

  def test_create_queue_converts_symbol
    _sql, params = PGMQ::SQL.create_queue(:my_queue)
    assert_equal ["my_queue"], params
  end

  def test_drop_queue
    sql, params = PGMQ::SQL.drop_queue("my_queue")
    assert_equal "SELECT pgmq.drop_queue($1)", sql
    assert_equal ["my_queue"], params
  end

  def test_send
    sql, params = PGMQ::SQL.send("my_queue", '{"foo": "bar"}')
    assert_equal "SELECT pgmq.send($1, $2::jsonb)", sql
    assert_equal ["my_queue", '{"foo": "bar"}'], params
  end

  def test_send_with_delay
    sql, params = PGMQ::SQL.send_with_delay("my_queue", '{"foo": "bar"}', 60)
    assert_equal "SELECT pgmq.send($1::text, $2::jsonb, $3::integer)", sql
    assert_equal ["my_queue", '{"foo": "bar"}', 60], params
  end

  def test_read
    sql, params = PGMQ::SQL.read("my_queue", 30, 5)
    assert_equal "SELECT * FROM pgmq.read($1, $2, $3)", sql
    assert_equal ["my_queue", 30, 5], params
  end

  def test_read_default_qty
    _sql, params = PGMQ::SQL.read("my_queue", 30)
    assert_equal ["my_queue", 30, 1], params
  end

  def test_read_with_poll
    sql, params = PGMQ::SQL.read_with_poll("my_queue", 30, 10, 5, 100)
    assert_equal "SELECT * FROM pgmq.read_with_poll($1, $2, $3, $4, $5)", sql
    assert_equal ["my_queue", 30, 10, 5, 100], params
  end

  def test_pop
    sql, params = PGMQ::SQL.pop("my_queue")
    assert_equal "SELECT * FROM pgmq.pop($1)", sql
    assert_equal ["my_queue"], params
  end

  def test_delete
    sql, params = PGMQ::SQL.delete("my_queue", 123)
    assert_equal "SELECT pgmq.delete($1::text, $2::bigint)", sql
    assert_equal ["my_queue", 123], params
  end

  def test_archive
    sql, params = PGMQ::SQL.archive("my_queue", 123)
    assert_equal "SELECT pgmq.archive($1::text, $2::bigint)", sql
    assert_equal ["my_queue", 123], params
  end

  def test_purge_queue
    sql, params = PGMQ::SQL.purge_queue("my_queue")
    assert_equal "SELECT pgmq.purge_queue($1)", sql
    assert_equal ["my_queue"], params
  end

  def test_list_queues
    sql, params = PGMQ::SQL.list_queues
    assert_equal "SELECT * FROM pgmq.list_queues()", sql
    assert_equal [], params
  end

  def test_metrics
    sql, params = PGMQ::SQL.metrics("my_queue")
    assert_equal "SELECT * FROM pgmq.metrics($1)", sql
    assert_equal ["my_queue"], params
  end

  def test_set_vt
    sql, params = PGMQ::SQL.set_vt("my_queue", 123, 60)
    assert_equal "SELECT * FROM pgmq.set_vt($1, $2, $3)", sql
    assert_equal ["my_queue", 123, 60], params
  end
end
