# frozen_string_literal: true

# This integration test verifies that a partition number that does not fit in a 32-bit integer
# raises `RangeError` and leaves the existing partitions alone, on every Ruby engine.
#
# Scenarios, each with partitions whose lower 32 bits are the number of an existing partition:
# - `Admin#delete_records` raises and the low watermarks do not move
# - `Producer#produce` raises and no partition gets the message
# - `Consumer#commit` raises and the committed offsets do not change
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: every call raised and changed nothing
# - 1: a call did not raise or it acted on an existing partition

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/wait_for_topic"

TOPIC = "partition-out-of-range-#{SecureRandom.hex(6)}"
PARTITIONS = [0, 1].freeze
MESSAGES = 5
COMMITTED = 1
OUT_OF_RANGE = [2**33, 2**32 + 1, -2**32].freeze

config = { "bootstrap.servers": "localhost:9092" }
admin = Rdkafka::Config.new(config).admin
producer = Rdkafka::Config.new(config).producer
consumer = Rdkafka::Config.new(config.merge("group.id": TOPIC, "enable.auto.commit": false)).consumer

offsets_list = lambda do |offsets|
  Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
    list.add_topic_and_partitions_with_offsets(TOPIC, offsets)
  end
end

begin
  admin.create_topic(TOPIC, PARTITIONS.size, 1).wait(max_wait_timeout_ms: 15_000)
  WaitForTopic.wait_for_topic(admin, TOPIC, partitions: PARTITIONS.size)

  PARTITIONS
    .flat_map { |partition| Array.new(MESSAGES) { producer.produce(topic: TOPIC, payload: "a", partition: partition) } }
    .each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }

  # Joining the group first makes sure that its coordinator is ready for the commit
  consumer.subscribe(TOPIC)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 60
  while consumer.assignment.empty?
    assert(Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline, "the consumer has an assignment within 60s")
    consumer.poll(100)
  end

  consumer.commit(offsets_list.call(PARTITIONS.to_h { |partition| [partition, COMMITTED] }))

  {
    "Admin#delete_records" => lambda do |partition|
      admin.delete_records(TOPIC => [{ partition: partition, offset: 3 }]).wait(max_wait_timeout_ms: 15_000)
    end,
    "Producer#produce" => lambda do |partition|
      producer.produce(topic: TOPIC, payload: "b", partition: partition).wait(max_wait_timeout_ms: 15_000)
    end,
    "Consumer#commit" => ->(partition) { consumer.commit(offsets_list.call(partition => 4)) }
  }.each do |name, operation|
    OUT_OF_RANGE.each do |partition|
      error = begin
        operation.call(partition)
        nil
      rescue RangeError => e
        e
      end

      watermarks = PARTITIONS.map { |existing| consumer.query_watermark_offsets(TOPIC, existing, 15_000) }
      committed = consumer.committed(offsets_list.call(PARTITIONS.to_h { |existing| [existing, nil] }), 15_000)

      assert_equal([[0, MESSAGES]] * PARTITIONS.size, watermarks, "watermarks after #{name} for #{partition}")
      assert_equal([COMMITTED] * PARTITIONS.size, committed.to_h.fetch(TOPIC).map(&:offset), "committed offsets after #{name} for #{partition}")
      assert(error, "#{name} for #{partition} raises RangeError")
    end
  end
ensure
  consumer.close
  producer.close
  admin.close
end
