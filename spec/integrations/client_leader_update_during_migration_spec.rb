# frozen_string_literal: true

# This integration test verifies that a client keeps using the leader of a partition when two leader
# changes come right after each other, and that a consumer stays on a preferred replica when the
# leader does not change.
#
# librdkafka moves a partition to a new leader asynchronously. When a second Metadata response named
# the old leader again before that move was done, librdkafka saw no change, the move still completed
# and the partition stayed on a broker that is not its leader (confluentinc/librdkafka#5593).
# karafka-rdkafka carries `dist/patches/rdkafka_leader_update_during_migration.patch` for it.
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker.
#
# Scenarios:
# 1. Consumer: of two concurrent Metadata requests, one gets another broker and one the real leader,
#    with the same leader epoch. After that a new message to every partition must be delivered and
#    consumed.
# 2. Producer: the same with the Metadata requests of the producer, on the same mock cluster.
# 3. Preferred replica, on its own mock cluster: a consumer that fetches from a preferred replica
#    must keep fetching only from it over metadata refreshes that report the same leader.
#
# The second response has to be handled before the brokers' threads have moved all partitions. Not
# every pair of responses makes it, so 1 and 2 use many partitions and rounds.
#
# Exit codes:
# - 0: every message was consumed or delivered, and the preferred replica was kept
# - 1: a partition got stuck on a broker that is not its leader, or the preferred replica was left

require_relative "support/assert"
require_relative "support/mock_cluster"
require "securerandom"

TOPIC = "it-client-leader-update-during-migration-#{SecureRandom.hex(6)}"
BROKERS = 3
PARTITIONS = 30
ROUNDS = 40
LEADER_EPOCH = 0
# The mock cluster can miss the wake-up of a queued leader and then handles it up to a second later.
# Frequent Fetch requests keep waking it.
FETCH_WAIT_MS = 10
TIMEOUT = 20

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def leaders(client)
  client.metadata(TOPIC).topics.first[:partitions].to_h do |partition|
    [partition[:partition_id], partition[:leader]]
  end
end

def other_broker(broker_id)
  (broker_id % BROKERS) + 1
end

def flip_leaders(cluster, client, leaders)
  leaders.each do |partition, leader|
    reported = [other_broker(leader), leader]
    # The client may handle the two responses in either order
    reported.reverse! if partition.odd?
    reported.each do |broker_id|
      cluster.push_leader_response(TOPIC, partition, broker_id, LEADER_EPOCH)
    end
  end

  Array.new(2) { Thread.new { client.metadata(TOPIC) } }.each(&:join)
end

def undelivered_partitions(producer, partitions, payload)
  handles = partitions.to_h do |partition|
    [partition, producer.produce(topic: TOPIC, payload: payload, partition: partition)]
  end

  handles.filter_map do |partition, handle|
    report = handle.wait(max_wait_timeout_ms: TIMEOUT * 1_000, raise_response_error: false)
    partition if report.error
  end
end

def assigned_consumer(cluster, partitions)
  list = Rdkafka::Consumer::TopicPartitionList.new
  list.add_topic_and_partitions_with_offsets(TOPIC, partitions.to_h { |partition| [partition, 0] })

  cluster.config("group.id": TOPIC, "fetch.wait.max.ms": FETCH_WAIT_MS).consumer.tap do |consumer|
    consumer.assign(list)
  end
end

def unconsumed_partitions(consumer, partitions, payload)
  deadline = now + TIMEOUT
  missing = partitions.to_a

  while missing.any? && now < deadline
    message = consumer.poll(100)
    missing.delete(message.partition) if message && message.payload == payload
  end

  missing
end

def exchange_messages(producer, consumer, partitions, payload)
  assert_equal(
    [],
    undelivered_partitions(producer, partitions, payload),
    "partitions with an undelivered message (#{payload})"
  )
  assert_equal(
    [],
    unconsumed_partitions(consumer, partitions, payload),
    "partitions without a new message within #{TIMEOUT}s (#{payload})"
  )
end

def wait_for_fetches(cluster)
  deadline = now + TIMEOUT

  while now < deadline
    broker_ids = cluster.request_broker_ids(:fetch)
    return broker_ids if yield(broker_ids)

    sleep(0.05)
  end

  fail_spec("expected Fetch requests did not come within #{TIMEOUT}s (brokers: #{broker_ids.uniq})")
end

MockCluster.run(broker_count: BROKERS) do |cluster|
  cluster.create_topic(TOPIC, PARTITIONS, BROKERS)

  producer = cluster.config("message.timeout.ms": 10_000).producer
  consumer = assigned_consumer(cluster, 0...PARTITIONS)

  begin
    leaders = leaders(consumer)
    assert_equal(PARTITIONS, leaders.size, "partitions with a leader")
    exchange_messages(producer, consumer, leaders.keys, "before the leader changes")

    ROUNDS.times do |round|
      { "consumer" => consumer, "producer" => producer }.each do |name, client|
        flip_leaders(cluster, client, leaders)
        exchange_messages(producer, consumer, leaders.keys, "#{name} round #{round}")
      end
    end
  ensure
    consumer.close
    producer.close
  end
end

MockCluster.run(broker_count: BROKERS) do |cluster|
  cluster.create_topic(TOPIC, 1, BROKERS)

  consumer = assigned_consumer(cluster, 0...1)

  begin
    preferred_replica = other_broker(leaders(consumer).fetch(0))
    cluster.set_preferred_replica(TOPIC, 0, preferred_replica)
    cluster.start_request_tracking
    fetches = wait_for_fetches(cluster) { |broker_ids| broker_ids.last == preferred_replica }

    3.times do
      leaders(consumer)
      seen = fetches.size
      fetches = wait_for_fetches(cluster) { |broker_ids| broker_ids.size >= seen + 5 }

      assert_equal([preferred_replica], fetches.drop(seen).uniq, "brokers fetched from")
    end
  ensure
    consumer.close
  end
end
