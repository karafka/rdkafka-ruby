# frozen_string_literal: true

# This integration test verifies that the admin create and delete calls accept the
# `validate_only:`, `operation_timeout_ms:` and `request_timeout_ms:` keyword options, and that a
# topic config given as a hash without braces still works next to them.
#
# Requires a running Kafka broker at localhost:9092.
#
# Scenarios:
# - `create_topic(..., validate_only: true)` succeeds and creates no topic
# - `create_topic(name, 1, 1, "cleanup.policy" => "compact")` (no braces) applies the config
# - `create_partitions(..., validate_only: true)` leaves the partition count unchanged
# - `create_partitions` and `delete_topic` with both timeouts succeed
# - an out of range timeout raises `invalid_arg` before anything is sent
# - against an unreachable broker, `request_timeout_ms` fails the request long before the
#   default `socket.timeout.ms` (60 s)
#
# Exit codes:
# - 0: all scenarios behaved as expected
# - 1: a scenario did not

require "rdkafka"
require "securerandom"
require_relative "support/assert"

WAIT_MS = 15_000

def wait_for_partition_count(admin, topic_name, expected)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10

  loop do
    begin
      count = admin.metadata(topic_name).topics.first[:partition_count]
      return count if count == expected
    rescue Rdkafka::RdkafkaError
      nil
    end

    return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

    sleep(0.1)
  end
end

# @return [Integer, String] current partition count, or the error when it cannot be read
def partition_count(admin, topic_name)
  admin.metadata(topic_name).topics.first[:partition_count]
rescue Rdkafka::RdkafkaError => e
  e.code.inspect
end

def topic_exists?(admin, topic_name)
  admin.metadata(topic_name)
  true
rescue Rdkafka::RdkafkaError => e
  raise unless e.code == :unknown_topic_or_part

  false
end

admin = Rdkafka::Config.new("bootstrap.servers": "localhost:9092").admin
validated_topic = "it-validate-only-#{SecureRandom.hex(6)}"
topic_name = "it-admin-options-#{SecureRandom.hex(6)}"

begin
  report = admin.create_topic(validated_topic, 1, 1, validate_only: true).wait(max_wait_timeout_ms: WAIT_MS)
  assert_equal(validated_topic, report.result_name, "validate_only create_topic result name")
  sleep(1)
  assert(!topic_exists?(admin, validated_topic), "validate_only create_topic created #{validated_topic}")

  admin.create_topic(topic_name, 1, 1, "cleanup.policy" => "compact").wait(max_wait_timeout_ms: WAIT_MS)
  assert(wait_for_partition_count(admin, topic_name, 1), "#{topic_name} did not reach 1 partition within 10s")

  cleanup_policy = admin
    .describe_configs([{ resource_type: 2, resource_name: topic_name }])
    .wait(max_wait_timeout_ms: WAIT_MS)
    .resources
    .first
    .configs
    .find { |config| config.name == "cleanup.policy" }
  assert_equal("compact", cleanup_policy&.value, "cleanup.policy given as a hash without braces")

  admin.create_partitions(topic_name, 3, validate_only: true).wait(max_wait_timeout_ms: WAIT_MS)
  sleep(1)
  unless wait_for_partition_count(admin, topic_name, 1)
    fail_spec("validate_only create_partitions changed the partition count to #{partition_count(admin, topic_name)}")
  end

  admin
    .create_partitions(topic_name, 3, operation_timeout_ms: 30_000, request_timeout_ms: 30_000)
    .wait(max_wait_timeout_ms: WAIT_MS)
  unless wait_for_partition_count(admin, topic_name, 3)
    fail_spec("create_partitions with timeouts left #{partition_count(admin, topic_name)} partitions after 10s, not 3")
  end

  begin
    admin.create_partitions(topic_name, 4, request_timeout_ms: -1)
    assert(false, "create_partitions with request_timeout_ms: -1 did not raise")
  rescue Rdkafka::RdkafkaError => e
    assert_equal(:invalid_arg, e.code, "error code for request_timeout_ms: -1 (#{e.message})")
  end

  unreachable_admin = Rdkafka::Config.new("bootstrap.servers": "127.0.0.1:65010").admin
  handle = unreachable_admin.create_topic("it-unreachable-#{SecureRandom.hex(6)}", 1, 1, request_timeout_ms: 1_000)
  started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  begin
    handle.wait(max_wait_timeout_ms: WAIT_MS)
    assert(false, "create_topic against an unreachable broker did not fail")
  rescue Rdkafka::RdkafkaError => e
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at

    assert_equal(:timed_out, e.code, "error code against an unreachable broker (#{e.message})")
    assert(elapsed <= 10, "request_timeout_ms: 1_000 failed the request only after #{elapsed.round(2)}s")
  ensure
    unreachable_admin.close
  end

  report = admin
    .delete_topic(topic_name, operation_timeout_ms: 30_000, request_timeout_ms: 30_000)
    .wait(max_wait_timeout_ms: WAIT_MS)
  assert_equal(topic_name, report.result_name, "delete_topic with timeouts result name")
ensure
  admin.close
end
