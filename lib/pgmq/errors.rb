# frozen_string_literal: true

module PGMQ
  class Error < StandardError; end
  class ConnectionError < Error; end
  class QueueNotFoundError < Error; end
  class QueueExistsError < Error; end
  class MessageNotFoundError < Error; end
  class InvalidQueueNameError < Error; end
  class TransactionError < Error; end
  class TimeoutError < Error; end
  class PoolExhaustedError < Error; end
end
