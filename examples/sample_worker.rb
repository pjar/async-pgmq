# frozen_string_literal: true

require_relative "../lib/async-pgmq"

class SampleWorker < PGMQ::Worker
  queue "sample_jobs"
  vt 60
  interval 1.0
  threads 3

  def perform
    puts "Processing message #{msg_id}: #{body.inspect}"
    sleep(0.5) # simulate work
  end
end
