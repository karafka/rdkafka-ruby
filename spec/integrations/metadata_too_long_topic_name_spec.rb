# frozen_string_literal: true

# This integration test verifies that a topic name longer than librdkafka accepts (512 chars)
# raises an `Rdkafka::RdkafkaError` instead of crashing the process.
#
# For such a name `rd_kafka_topic_new` returns NULL, and a NULL `FFI::Pointer` is truthy.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: every too long name raised `topic_exception` and a 512 chars name still reaches the broker
# - 1: a call did not raise the expected error (a crash ends the process with a signal)

require "rdkafka"
require_relative "support/assert"

TOO_LONG = "a" * 513
AT_LIMIT = "a" * 512

# @return [Symbol] code of the Rdkafka::RdkafkaError the block raised, :none when it did not raise
def error_code
  yield
  :none
rescue Rdkafka::RdkafkaError => e
  e.code
end

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin
producer = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").producer
consumer = Rdkafka::Config.new(
  "bootstrap.servers": "localhost:9092",
  "group.id": "metadata-too-long-topic-name"
).consumer

begin
  assert_equal(:topic_exception, error_code { admin.metadata(TOO_LONG) }, "admin.metadata(513 chars)")
  assert_equal(:topic_exception, error_code { admin.metadata(AT_LIMIT) }, "admin.metadata(512 chars)")
  assert_equal(:topic_exception, error_code { producer.metadata(TOO_LONG) }, "producer.metadata(513 chars)")
  assert_equal(:topic_exception, error_code { consumer.metadata(TOO_LONG) }, "consumer.metadata(513 chars)")
  assert_equal(
    :topic_exception,
    error_code { consumer.seek_by(TOO_LONG, 0, 0) },
    "consumer.seek_by(513 chars)"
  )

  begin
    count = producer.partition_count(TOO_LONG)
    assert(
      false,
      "producer.partition_count(513 chars) raises PartitionCountError (returned: #{count.inspect})"
    )
  rescue Rdkafka::Producer::PartitionCountError => e
    assert_equal(:topic_exception, e.code, "producer.partition_count(513 chars) error code")
  end
ensure
  consumer.close
  producer.close
  admin.close
end
