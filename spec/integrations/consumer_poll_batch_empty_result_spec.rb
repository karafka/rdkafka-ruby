# frozen_string_literal: true

# This integration test verifies that `Consumer#poll_batch` and `Consumer#poll_batch_nb` return one
# shared frozen empty array when no messages arrive, while a batch with messages stays a new,
# mutable array.
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker. One partition holds two messages.
#
# Scenarios:
# 1. `#poll_batch` returns both messages in a mutable array.
# 2. Once the partition is drained, `#poll_batch` and `#poll_batch_nb` return the same frozen empty
#    array, and mutating it raises `FrozenError`.
#
# Exit codes:
# - 0: the batch with messages is mutable and every empty poll returns the same frozen array
# - 1: messages missing, a frozen batch with messages, or a new or mutable empty result

require_relative "support/assert"
require_relative "support/mock_cluster"
require "securerandom"

TOPIC = "it-consumer-poll-batch-empty-result-#{SecureRandom.uuid}"
TIMEOUT = 30

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def wait_for_messages(consumer, count)
  deadline = now + TIMEOUT
  messages = []

  while now < deadline && messages.size < count
    batch = consumer.poll_batch(100, max_items: 10)

    assert(batch.empty? || !batch.frozen?, "batch with messages is not frozen (size: #{batch.size})")

    messages.concat(batch)
  end

  messages
end

MockCluster.run do |cluster|
  cluster.create_topic(TOPIC, 1)

  producer = cluster.config.producer
  2.times { |i| producer.produce(topic: TOPIC, payload: "payload #{i}", partition: 0).wait }
  producer.close

  consumer = cluster.config(
    "group.id": "it-consumer-poll-batch-empty-result-#{SecureRandom.uuid}",
    "auto.offset.reset": "earliest"
  ).consumer

  begin
    consumer.subscribe(TOPIC)

    assert_equal(
      ["payload 0", "payload 1"],
      wait_for_messages(consumer, 2).map(&:payload),
      "payloads polled within #{TIMEOUT}s"
    )

    empty = consumer.poll_batch(100, max_items: 10)

    assert(
      empty.empty? && empty.frozen?,
      "drained poll_batch returns a frozen empty array (size: #{empty.size}, frozen: #{empty.frozen?})"
    )

    again = consumer.poll_batch(100, max_items: 10)
    assert(
      again.equal?(empty),
      "poll_batch returns the same empty array (got: #{again.inspect}, #{again.object_id} vs " \
      "#{empty.object_id})"
    )

    non_blocking = consumer.poll_batch_nb(0, max_items: 10)
    assert(
      non_blocking.equal?(empty),
      "poll_batch_nb returns the same empty array (got: #{non_blocking.inspect}, " \
      "#{non_blocking.object_id} vs #{empty.object_id})"
    )

    begin
      empty << :item
      assert(false, "appending to the empty result raises FrozenError (it became: #{empty.inspect})")
    rescue FrozenError
      nil
    end
  ensure
    consumer.close
  end
end
