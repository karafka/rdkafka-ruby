# frozen_string_literal: true

# This integration test verifies that a producer and a consumer keep working after the cluster
# answers Metadata requests with topics but no brokers, as a fenced single-node KRaft broker does,
# and that metadata calls raise `partial` meanwhile.
#
# librdkafka takes such a response as valid and removes every broker it knows
# (confluentinc/librdkafka#5301). karafka-rdkafka carries
# `dist/patches/rdkafka_metadata_no_brokers.patch` for it, and
# `dist/patches/rdkafka_describe_metadata_error.patch` so that `Admin#describe_topics` and
# `Admin#describe_cluster` raise the error of the rejected response instead of aborting the process.
#
# Without the patch, a client with `metadata.recovery.strategy: none` never gets a broker again.
# With the default `rebootstrap` it usually recovers, but can lose its re-bootstrap in a race
# (confluentinc/librdkafka#5715).
#
# The only broker of the mock cluster is left out of the Metadata responses until the client logs
# one with no brokers. Then a second broker is added, so the responses list a broker again.
#
# Uses librdkafka's mock cluster, so it needs no Kafka broker.
#
# Exit codes:
# - 0: with each strategy, the same producer delivered and the same group consumer received a
#   message after the responses with no brokers, and `#metadata`, `Producer#partition_count`,
#   `Admin#describe_topics` and `Admin#describe_cluster` raised `partial` in between
# - 1 or an abort: otherwise

require_relative "support/mock_cluster"
require_relative "support/assert"
require "logger"
require "securerandom"
require "stringio"

TOPIC = "it-client-metadata-no-brokers-#{SecureRandom.hex(6)}"
WAIT_SECONDS = 20

def wait_until
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + WAIT_SECONDS

  until (result = yield)
    return if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

    sleep(0.05)
  end

  result
end

def delivery_error(producer, payload)
  producer
    .produce(topic: TOPIC, payload: payload, partition: 0)
    .wait(max_wait_timeout_ms: WAIT_SECONDS * 1_000, raise_response_error: false)
    .error
rescue Rdkafka::AbstractHandle::WaitTimeoutError => e
  e
end

def with_cluster(strategy)
  MockCluster.run do |cluster|
    cluster.limit_api_version(:fetch, 11)
    cluster.create_topic(TOPIC, 1)

    yield(
      cluster,
      cluster.config(debug: "metadata", "metadata.recovery.strategy": strategy)
    )
  end
end

# Hides the only broker and waits until the client gets a Metadata response without it
def lose_brokers(cluster, client_name)
  log = StringIO.new
  Rdkafka::Config.logger = Logger.new(log)

  cluster.remove_broker_from_metadata(1)
  received = wait_until do
    yield if block_given?
    log.string.match?(/ 0 brokers, [1-9]\d* topics/)
  end
  assert(received, "#{client_name} got no Metadata response with topics but no brokers", hard: true)
end

def restore_brokers(cluster)
  cluster.move_partition_leader(TOPIC, 0, cluster.add_broker)
end

def error_code
  yield
  nil
rescue Rdkafka::Producer::PartitionCountError => e
  [e.class, e.cause.code]
rescue Rdkafka::RdkafkaError => e
  e.code
end

# The clients log at the debug level
Rdkafka::Config.logger = Logger.new(File::NULL)

%w[none rebootstrap].each do |strategy|
  with_cluster(strategy) do |cluster, config|
    # An idle producer requests metadata only at this interval
    config[:"topic.metadata.refresh.interval.ms"] = 500
    producer = config.producer
    assert_equal(nil, delivery_error(producer, "before"), "#{strategy}: first delivery", hard: true)

    lose_brokers(cluster, "#{strategy}: producer")
    assert_equal(:partial, error_code { producer.metadata(TOPIC) }, "#{strategy}: metadata", hard: true)
    assert_equal(
      [Rdkafka::Producer::PartitionCountError, :partial],
      error_code { producer.partition_count(TOPIC) },
      "#{strategy}: partition count",
      hard: true
    )
    restore_brokers(cluster)

    assert_equal(nil, delivery_error(producer, "after"), "#{strategy}: last delivery", hard: true)
    producer.close
  end

  with_cluster(strategy) do |cluster, config|
    config[:"group.id"] = TOPIC
    config[:"auto.offset.reset"] = "earliest"
    consumer = config.consumer
    consumer.subscribe(TOPIC)

    %w[before after].each do |payload|
      if payload == "after"
        lose_brokers(cluster, "#{strategy}: consumer") { consumer.poll(50) }
        restore_brokers(cluster)
      end

      producer = cluster.config.producer
      assert_equal(nil, delivery_error(producer, payload), "#{strategy}: #{payload}", hard: true)
      producer.close

      message = wait_until { consumer.poll(100) }
      assert_equal(payload, message&.payload, "#{strategy}: received message", hard: true)
    end

    consumer.close
  end
end

# Both orders, as a call that gets no brokers can change what the next one does
[%i[describe_topics describe_cluster], %i[describe_cluster describe_topics]].each do |operations|
  MockCluster.run do |cluster|
    cluster.controller_id = 1
    cluster.create_topic(TOPIC, 1)
    admin = cluster.config.admin
    calls = {
      describe_topics: -> { admin.describe_topics([TOPIC]).wait(max_wait_timeout_ms: WAIT_SECONDS * 1_000) },
      describe_cluster: -> { admin.describe_cluster.wait(max_wait_timeout_ms: WAIT_SECONDS * 1_000) }
    }

    operations.each do |operation|
      assert_equal(nil, error_code(&calls[operation]), "#{operation} with a broker", hard: true)
    end

    cluster.remove_broker_from_metadata(1)

    operations.each do |operation|
      assert_equal(:partial, error_code(&calls[operation]), "#{operation} with no brokers", hard: true)
    end

    admin.close
  end
end
