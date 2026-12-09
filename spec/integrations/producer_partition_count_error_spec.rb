# frozen_string_literal: true

# This integration test verifies that `produce(partition_key:)` raises
# `Rdkafka::Producer::PartitionCountError` when the partition count of a topic cannot be fetched
# and none is cached.
#
# A producer pointed at an unreachable address stands in for the outage, so no broker is needed.
#
# Exit codes:
# - 0: the dedicated error was raised with the original error as its cause
# - 1: no error, a different error, or the error lost the topic, code or cause

require "rdkafka"
require "securerandom"
require_relative "support/assert"

TOPIC = "partition-count-error-#{SecureRandom.hex(6)}"

Rdkafka::Producer.partition_count_cache = Rdkafka::Producer::PartitionCountCache.new

producer = Rdkafka::Config.new(
  "bootstrap.servers": "127.0.0.1:9",
  "message.timeout.ms": 1_000
).producer

error = nil

begin
  producer.produce(topic: TOPIC, payload: "payload", partition_key: "key")
rescue Rdkafka::RdkafkaError => e
  error = e
ensure
  producer.close
end

assert(
  error.is_a?(Rdkafka::Producer::PartitionCountError),
  "expected PartitionCountError (got: #{error.class}: #{error&.message.inspect})"
)
assert(
  error.topic_name == TOPIC && error.message.include?("'#{TOPIC}'"),
  "error lost the topic (topic_name: #{error.topic_name.inspect}, message: #{error.message.inspect})"
)
assert(
  error.cause.instance_of?(Rdkafka::RdkafkaError) && error.cause.code == error.code,
  "error cause is not the original error (code: #{error.code.inspect}, " \
  "cause: #{error.cause.class} #{error.cause.respond_to?(:code) ? error.cause.code.inspect : error.cause.inspect})"
)
assert(
  %i[transport timed_out all_brokers_down resolve].include?(error.code),
  "unexpected error code #{error.code.inspect}"
)
assert(
  Rdkafka::Producer.partition_count_cache.to_h[TOPIC].nil?,
  "partition count got cached (#{Rdkafka::Producer.partition_count_cache.to_h[TOPIC].inspect})"
)

exit(0)
