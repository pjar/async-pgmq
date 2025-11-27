# frozen_string_literal: true

module PGMQ
  # Message represents a message retrieved from a PGMQ queue.
  # It contains the message payload along with metadata about the message.
  #
  # @example Working with a message
  #   messages = queue.read(vt: 30)
  #   msg = messages.first
  #
  #   puts "Message ID: #{msg.id}"
  #   puts "Read count: #{msg.read_count}"
  #   puts "Age: #{msg.age} seconds"
  #   puts "Payload: #{msg.message.inspect}"
  #
  #   # Process the message
  #   process_task(msg.message)
  #
  #   # Delete when done
  #   queue.delete(msg.id)
  class Message
    # @return [Integer] The unique message identifier
    attr_reader :id

    # @return [Integer] Number of times this message has been read
    attr_reader :read_count

    # @return [Time] When the message was enqueued
    attr_reader :enqueued_at

    # @return [Time, nil] When the message will become visible again
    attr_reader :vt

    # @return [Hash, Array, Object] The deserialized message payload
    attr_reader :message

    # Initializes a Message from a database row.
    #
    # @param row [Hash] A hash containing message data from the database
    # @option row [String, Integer] "msg_id" The message ID
    # @option row [String, Integer] "read_ct" The read count
    # @option row [String, Time] "enqueued_at" The enqueue timestamp
    # @option row [String, Time, nil] "vt" The visibility timeout timestamp
    # @option row [String] "message" The JSON-encoded message payload
    #
    # @api private
    def initialize(row)
      @id = row["msg_id"].to_i
      @read_count = row["read_ct"].to_i
      @enqueued_at = parse_time(row["enqueued_at"])
      @vt = parse_time(row["vt"])
      @message = Oj.load(row["message"], symbol_keys: true)
    end

    # Checks if the message is currently visible (available to be read).
    # A message is visible if it has no visibility timeout or if the timeout has expired.
    #
    # @return [Boolean] true if the message is visible, false otherwise
    #
    # @example
    #   if msg.visible?
    #     puts "Message can be read"
    #   else
    #     puts "Message is currently invisible"
    #   end
    def visible?
      vt.nil? || Time.now >= vt
    end

    # Calculates how long the message has been in the queue.
    #
    # @return [Float] Age in seconds
    #
    # @example
    #   age_seconds = msg.age
    #   puts "Message has been waiting for #{age_seconds.round} seconds"
    def age
      Time.now - enqueued_at
    end

    # Converts the message to a hash representation.
    #
    # @return [Hash] Hash containing all message attributes
    #
    # @example
    #   msg_hash = msg.to_h
    #   # => { id: 123, read_count: 1, enqueued_at: #<Time>, vt: #<Time>, message: {...} }
    def to_h
      { id:, read_count:, enqueued_at:, vt:, message: }
    end

    private

    def parse_time(value)
      return nil if value.nil?

      value.is_a?(Time) ? value : Time.parse(value)
    end
  end
end
