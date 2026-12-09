# frozen_string_literal: true

# This integration test shows how `Admin#describe_configs` tells where each topic config value
# comes from, and verifies it end to end.
#
# `ConfigBindingResult#default` is set only for built-in defaults, so a value that a topic inherits
# from a broker-level override looks the same as a real topic override. `#source` and
# `#source_name` tell them apart, for each synonym too:
#
# - a value set on the topic: `DYNAMIC_TOPIC_CONFIG` (1)
# - a value inherited from a broker override: `DYNAMIC_BROKER_CONFIG` (2)
# - a built-in default: `DEFAULT_CONFIG` (5)
#
# The broker override is set with `incremental_alter_configs` on the broker resource, and removed
# at the end.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: each config reported the expected source
# - 1: a config reported a wrong source, or the source was missing

require "rdkafka"
require "securerandom"
require_relative "support/assert"

TOPIC = "it-describe-configs-source-#{SecureRandom.hex(6)}"
BROKER_CONFIG = "log.cleaner.delete.retention.ms"

def alter_broker_config(admin, broker_id, op_type, value = nil)
  admin.incremental_alter_configs(
    [
      {
        resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_BROKER,
        resource_name: broker_id.to_s,
        configs: [{ name: BROKER_CONFIG, value: value, op_type: op_type }]
      }
    ]
  ).wait(max_wait_timeout_ms: 15_000)
end

def describe_topic(admin)
  admin
    .describe_configs([{ resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_TOPIC, resource_name: TOPIC }])
    .wait(max_wait_timeout_ms: 15_000)
    .resources
    .first
    .configs
    .to_h { |config| [config.name, config] }
end

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin

broker_id = admin.describe_cluster.wait(max_wait_timeout_ms: 15_000).nodes.first[:id]

begin
  admin.create_topic(TOPIC, 1, 1, "retention.ms" => "123456").wait(max_wait_timeout_ms: 15_000)
  alter_broker_config(admin, broker_id, Rdkafka::Bindings::RD_KAFKA_ALTER_CONFIG_OP_TYPE_SET, "86400001")

  configs = nil
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30

  # The topic and the broker override reach the broker that answers with a short delay
  loop do
    begin
      configs = describe_topic(admin)
      break if configs["delete.retention.ms"]&.value == "86400001"
    rescue Rdkafka::RdkafkaError => e
      raise unless e.code == :unknown_topic_or_part
    end

    assert(
      Process.clock_gettime(Process::CLOCK_MONOTONIC) <= deadline,
      "delete.retention.ms did not become 86400001 within 30s " \
      "(last: #{configs&.dig("delete.retention.ms")&.value.inspect})"
    )

    sleep(0.5)
  end

  topic_override = configs.fetch("retention.ms")
  broker_inherited = configs.fetch("delete.retention.ms")
  built_in = configs.fetch("compression.type")

  assert_equal(
    Rdkafka::Bindings::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_TOPIC_CONFIG,
    topic_override.source,
    "retention.ms source"
  )
  assert_equal("DYNAMIC_TOPIC_CONFIG", topic_override.source_name, "retention.ms source_name")
  assert_equal(0, topic_override.default, "retention.ms default")

  assert_equal(
    Rdkafka::Bindings::RD_KAFKA_CONFIG_SOURCE_DYNAMIC_BROKER_CONFIG,
    broker_inherited.source,
    "delete.retention.ms source"
  )
  assert_equal("DYNAMIC_BROKER_CONFIG", broker_inherited.source_name, "delete.retention.ms source_name")
  assert_equal(0, broker_inherited.default, "delete.retention.ms default")

  assert_equal(
    Rdkafka::Bindings::RD_KAFKA_CONFIG_SOURCE_DEFAULT_CONFIG,
    built_in.source,
    "compression.type source"
  )
  assert_equal("DEFAULT_CONFIG", built_in.source_name, "compression.type source_name")
  assert_equal(1, built_in.default, "compression.type default")

  synonyms = broker_inherited.synonyms.map { |synonym| [synonym.name, synonym.source_name] }

  assert(
    synonyms.include?([BROKER_CONFIG, "DYNAMIC_BROKER_CONFIG"]),
    "delete.retention.ms synonyms miss #{BROKER_CONFIG} DYNAMIC_BROKER_CONFIG (got: #{synonyms.inspect})"
  )
  assert(
    synonyms.include?([BROKER_CONFIG, "DEFAULT_CONFIG"]),
    "delete.retention.ms synonyms miss #{BROKER_CONFIG} DEFAULT_CONFIG (got: #{synonyms.inspect})"
  )
ensure
  alter_broker_config(admin, broker_id, Rdkafka::Bindings::RD_KAFKA_ALTER_CONFIG_OP_TYPE_DELETE)
  admin.delete_topic(TOPIC).wait(max_wait_timeout_ms: 15_000)
  admin.close
end

exit(0)
