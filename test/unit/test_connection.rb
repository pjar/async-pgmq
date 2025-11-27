# frozen_string_literal: true

require "test_helper"

class TestConnection < Minitest::Test
  def setup
    @mock_pg = Minitest::Mock.new
  end

  def test_initialize_stores_connection
    @mock_pg.expect(:nil?, false)
    connection = PGMQ::Connection.new(@mock_pg)
    assert_instance_of PGMQ::Connection, connection
  end

  def test_created_at_is_set
    connection = PGMQ::Connection.new(@mock_pg)
    assert_instance_of Time, connection.created_at
    assert connection.created_at <= Time.now
  end

  def test_execute_calls_exec_params
    @mock_pg.expect(:exec_params, [], ["SELECT 1", []])
    connection = PGMQ::Connection.new(@mock_pg)

    connection.execute("SELECT 1", [])

    @mock_pg.verify
  end

  def test_execute_with_params
    @mock_pg.expect(:exec_params, [], ["SELECT * FROM users WHERE id = $1", [42]])
    connection = PGMQ::Connection.new(@mock_pg)

    connection.execute("SELECT * FROM users WHERE id = $1", [42])

    @mock_pg.verify
  end

  def test_execute_raises_connection_error_on_bad_connection
    @mock_pg.expect(:exec_params, nil) do
      raise PG::ConnectionBad, "connection is closed"
    end
    connection = PGMQ::Connection.new(@mock_pg)

    error = assert_raises(PGMQ::ConnectionError) do
      connection.execute("SELECT 1", [])
    end

    assert_match(/Database connection failed/, error.message)
  end

  def test_transaction_yields_connection
    @mock_pg.expect(:transaction, nil) { |&block| block.call }
    connection = PGMQ::Connection.new(@mock_pg)

    yielded = nil
    connection.transaction { |conn| yielded = conn }

    assert_equal connection, yielded
    @mock_pg.verify
  end

  def test_close_closes_connection
    @mock_pg.expect(:finished?, false)
    @mock_pg.expect(:close, nil)
    connection = PGMQ::Connection.new(@mock_pg)

    connection.close

    @mock_pg.verify
  end

  def test_close_does_not_close_if_already_finished
    @mock_pg.expect(:finished?, true)
    connection = PGMQ::Connection.new(@mock_pg)

    connection.close

    @mock_pg.verify
  end

  def test_finished_delegates_to_pg
    @mock_pg.expect(:finished?, true)
    connection = PGMQ::Connection.new(@mock_pg)

    assert connection.finished?
    @mock_pg.verify
  end

  def test_alive_returns_true_for_working_connection
    @mock_pg.expect(:finished?, false)
    @mock_pg.expect(:exec, [], ["SELECT 1"])
    connection = PGMQ::Connection.new(@mock_pg)

    assert connection.alive?
    @mock_pg.verify
  end

  def test_alive_returns_false_for_finished_connection
    @mock_pg.expect(:finished?, true)
    connection = PGMQ::Connection.new(@mock_pg)

    refute connection.alive?
    @mock_pg.verify
  end

  def test_alive_returns_false_on_pg_error
    @mock_pg.expect(:finished?, false)
    @mock_pg.expect(:exec, nil) { raise PG::Error, "connection lost" }
    connection = PGMQ::Connection.new(@mock_pg)

    refute connection.alive?
    @mock_pg.verify
  end

  def test_viable_returns_true_for_working_connection
    @mock_pg.expect(:finished?, false)
    @mock_pg.expect(:finished?, false)
    @mock_pg.expect(:exec, [], ["SELECT 1"])
    connection = PGMQ::Connection.new(@mock_pg)

    assert connection.viable?
    @mock_pg.verify
  end

  def test_viable_returns_false_for_finished_connection
    @mock_pg.expect(:finished?, true)
    connection = PGMQ::Connection.new(@mock_pg)

    refute connection.viable?
    @mock_pg.verify
  end

  def test_reset_resets_connection
    @mock_pg.expect(:reset, nil)
    connection = PGMQ::Connection.new(@mock_pg)

    connection.reset

    @mock_pg.verify
  end

  def test_reset_raises_connection_error_on_failure
    @mock_pg.expect(:reset, nil) { raise PG::Error, "reset failed" }
    connection = PGMQ::Connection.new(@mock_pg)

    error = assert_raises(PGMQ::ConnectionError) do
      connection.reset
    end

    assert_match(/Failed to reset connection/, error.message)
  end
end
