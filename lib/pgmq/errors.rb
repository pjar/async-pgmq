# frozen_string_literal: true

module PGMQ
  # Base error class for all PGMQ errors.
  class Error < StandardError; end

  # Raised when a database connection fails or is lost.
  class ConnectionError < Error; end

  # Raised when attempting to access a queue that doesn't exist.
  class QueueNotFoundError < Error; end

  # Raised when attempting to create a queue that already exists.
  class QueueExistsError < Error; end

  # Raised when a message cannot be found.
  class MessageNotFoundError < Error; end

  # Raised when a queue name is invalid.
  # Queue names must start with a letter or underscore,
  # followed by letters, numbers, or underscores.
  class InvalidQueueNameError < Error; end

  # Raised when a database transaction fails.
  class TransactionError < Error; end

  # Raised when an operation times out.
  class TimeoutError < Error; end

  # Raised when the connection pool is exhausted or closed.
  class PoolExhaustedError < Error; end
end
