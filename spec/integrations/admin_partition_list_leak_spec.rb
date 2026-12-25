# frozen_string_literal: true

# This integration test verifies that `Admin#delete_records` and `#list_offsets` (admin and
# consumer) release the native objects they allocate, whether the call is accepted or rejected.
#
# Scenarios:
# - a topic, partition or offset that FFI cannot convert raises and the native partition list is
#   destroyed
# - an accepted call destroys its native partition list once
# - `list_offsets` with an invalid `isolation_level` still returns the offsets and destroys the
#   native error
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: every native allocation has a matching release
# - 1: a native object leaked or was destroyed twice, or a call had an unexpected result

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/native_call_counter"
require_relative "support/wait_for_topic"

TOPIC = "admin-partition-list-leak-#{SecureRandom.hex(6)}"
LIST_NEW = :rd_kafka_topic_partition_list_new
LIST_DESTROY = :rd_kafka_topic_partition_list_destroy
SET_ISOLATION_LEVEL = :rd_kafka_AdminOptions_set_isolation_level
ERROR_DESTROY = :rd_kafka_error_destroy

# 2**70 does not fit any native integer: JRuby truncates a smaller out of range partition instead of
# raising
REJECTED = {
  "a Symbol topic" => [TypeError, { TOPIC => [{ partition: 0, offset: 0 }], :events => [{ partition: 1, offset: 0 }] }],
  "a topic with a NUL byte" => [ArgumentError, { TOPIC => [{ partition: 0, offset: 0 }], "eve\0nts" => [{ partition: 1, offset: 0 }] }],
  "a nil partition" => [TypeError, { TOPIC => [{ partition: 0, offset: 0 }, { partition: nil, offset: 0 }] }],
  "a too large partition" => [RangeError, { TOPIC => [{ partition: 0, offset: 0 }, { partition: 2**70, offset: 0 }] }],
  "a too large offset" => [RangeError, { TOPIC => [{ partition: 0, offset: 0 }, { partition: 1, offset: 2**70 }] }]
}.freeze
ACCEPTED = { TOPIC => [{ partition: 0, offset: 0 }, { partition: 1, offset: 0 }] }.freeze

NativeCallCounter.watch(LIST_NEW)
NativeCallCounter.watch(LIST_DESTROY)
NativeCallCounter.watch(SET_ISOLATION_LEVEL) { |error_ptr| !error_ptr.null? }
NativeCallCounter.watch(ERROR_DESTROY)

config = { "bootstrap.servers": "localhost:9092" }
admin = Rdkafka::Config.new(config).admin
consumer = Rdkafka::Config.new(config.merge("group.id": TOPIC)).consumer

begin
  admin.create_topic(TOPIC, 2, 1).wait(max_wait_timeout_ms: 15_000)
  WaitForTopic.wait_for_topic(admin, TOPIC, partitions: 2)

  {
    "Admin#delete_records" => admin.method(:delete_records),
    "Admin#list_offsets" => admin.method(:list_offsets),
    "Consumer#list_offsets" => consumer.method(:list_offsets)
  }.each do |name, operation|
    REJECTED.each do |description, (error_class, spec)|
      NativeCallCounter.reset

      error = begin
        operation.call(spec)
        nil
      rescue error_class => e
        e
      end

      assert(error, "#{name} with #{description} raises #{error_class}")
      assert(NativeCallCounter.balanced?(LIST_NEW, LIST_DESTROY), "#{name} with #{description} releases what it allocates")
    end

    NativeCallCounter.reset
    operation.call(ACCEPTED).wait(max_wait_timeout_ms: 15_000)
    assert(NativeCallCounter.balanced?(LIST_NEW, LIST_DESTROY), "accepted #{name} releases what it allocates")
  end

  NativeCallCounter.reset
  report = admin.list_offsets(ACCEPTED, isolation_level: 7).wait(max_wait_timeout_ms: 15_000)

  assert_equal([0, 1], report.offsets.map { |offset| offset[:partition] }.sort, "partitions with offsets")
  assert(NativeCallCounter.balanced?(SET_ISOLATION_LEVEL, ERROR_DESTROY), "list_offsets with an invalid isolation_level releases what it allocates")
ensure
  consumer.close
  admin.close
end
