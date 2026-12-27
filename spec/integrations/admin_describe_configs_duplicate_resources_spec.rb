# frozen_string_literal: true

# This integration test verifies that `Admin#describe_configs` rejects a resource (same type and
# name) given more than once, raising `Rdkafka::RdkafkaError` with code `invalid_arg` from the
# call itself, before any request goes out. The same name under two different resource types is a
# valid request: one call describes both resources.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the duplicate request raised `invalid_arg` from the call, and the mixed-type request
#   described both resources
# - 1: the duplicate request did not raise `invalid_arg` from the call, or a described result
#   was wrong

require "rdkafka"
require "securerandom"
require_relative "support/assert"
require_relative "support/wait_for_topic"

TOPIC = "it-describe-configs-duplicate-#{SecureRandom.hex(6)}"

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin
broker_topic_created = false

begin
  admin.create_topic(TOPIC, 1, 1).wait(max_wait_timeout_ms: 15_000)
  WaitForTopic.wait_for_topic(admin, TOPIC, partitions: 1)

  duplicate = { resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_TOPIC, resource_name: TOPIC }
  raised = false

  begin
    admin.describe_configs([duplicate, duplicate])
  rescue Rdkafka::RdkafkaError => e
    raised = true
    assert_equal(:invalid_arg, e.code, "error code for a duplicated topic resource")
    assert(e.message.include?(TOPIC), "error message misses #{TOPIC}: #{e.message}")
  end

  assert(raised, "describe_configs with a duplicated topic resource did not raise")

  described = admin
    .describe_configs([duplicate])
    .wait(max_wait_timeout_ms: 15_000)
    .resources

  assert_equal(1, described.size, "resources after a rejected duplicate request")
  assert_equal(TOPIC, described.first.name, "described resource name")

  broker_id = admin.describe_cluster.wait(max_wait_timeout_ms: 15_000).nodes.first[:id].to_s

  begin
    admin.create_topic(broker_id, 1, 1).wait(max_wait_timeout_ms: 15_000)
    broker_topic_created = true
  rescue Rdkafka::RdkafkaError => e
    raise unless e.code == :topic_already_exists
  end

  WaitForTopic.wait_for_topic(admin, broker_id, partitions: 1)

  described = admin.describe_configs(
    [
      { resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_TOPIC, resource_name: broker_id },
      { resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_BROKER, resource_name: broker_id }
    ]
  ).wait(max_wait_timeout_ms: 15_000).resources

  assert_equal(2, described.size, "resources for one name under two types")
  assert_equal(
    Rdkafka::Bindings::RD_KAFKA_RESOURCE_TOPIC,
    described.first.type,
    "first described resource type"
  )
  assert_equal(broker_id, described.first.name, "first described resource name")
  assert_equal(
    Rdkafka::Bindings::RD_KAFKA_RESOURCE_BROKER,
    described.last.type,
    "second described resource type"
  )
ensure
  admin.delete_topic(TOPIC).wait(max_wait_timeout_ms: 15_000)
  admin.delete_topic(broker_id).wait(max_wait_timeout_ms: 15_000) if broker_topic_created
  admin.close
end

exit(0)
