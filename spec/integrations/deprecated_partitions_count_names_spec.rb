# frozen_string_literal: true

# This integration test verifies that code written against the deprecated `partitions_count` names
# keeps working: `Producer.partitions_count_cache=`, `Producer::PartitionsCountCache` and
# `Defaults::PARTITIONS_COUNT_CACHE_TTL_MS` resolve to their `partition_count` replacements, only
# the old methods warn (the old constants are silent aliases), the old constants stay defined, and
# a cache installed through them serves `partition_key` produces and statistics updates without
# any deprecation warning.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: the deprecated names worked, only the old methods warned, and produce and statistics did
#   not warn
# - 1: a deprecated name failed, warned when it should not or did not warn when it should, the
#   installed cache was not used, or produce or statistics used a deprecated name

require "rdkafka"
require "securerandom"
require "stringio"
require_relative "support/assert"

TOPIC = "deprecated-partitions-count-names-#{SecureRandom.hex(6)}"

# Enabled so a `deprecate_constant` warning on the old constants would show
Warning[:deprecated] = true

assert_equal(
  "constant",
  defined?(Rdkafka::Producer::PartitionsCountCache),
  "Producer::PartitionsCountCache defined"
)
assert_equal(
  "constant",
  defined?(Rdkafka::Defaults::PARTITIONS_COUNT_CACHE_TTL_MS),
  "Defaults::PARTITIONS_COUNT_CACHE_TTL_MS defined"
)

stderr = $stderr
$stderr = StringIO.new

begin
  cache = Rdkafka::Producer::PartitionsCountCache.new(
    ttl_ms: Rdkafka::Defaults::PARTITIONS_COUNT_CACHE_TTL_MS
  )
  Rdkafka::Producer.partitions_count_cache = cache
  installed = Rdkafka::Producer.partitions_count_cache
  warnings = $stderr.string
ensure
  $stderr = stderr
end

assert_equal(Rdkafka::Producer::PartitionCountCache, cache.class, "PartitionsCountCache.new class")
assert_equal(Rdkafka::Defaults::PARTITION_COUNT_CACHE_TTL_MS, cache.ttl_ms, "cache ttl_ms")
assert(
  installed.equal?(cache),
  "partitions_count_cache returns the installed cache (got: #{installed.inspect})"
)
assert(
  Rdkafka::Producer.partition_count_cache.equal?(cache),
  "partition_count_cache returns the cache installed with partitions_count_cache= " \
  "(got: #{Rdkafka::Producer.partition_count_cache.inspect})"
)
assert_equal(2, warnings.scan("DEPRECATION WARNING").size, "deprecation warnings count\n#{warnings}")
assert(!warnings.include?("constant "), "no deprecated constant warning\n#{warnings}")

statistics = Queue.new
Rdkafka::Config.statistics_callback = ->(stats) { statistics << stats }

config = Rdkafka::Config.new(
  "bootstrap.servers": "localhost:9092",
  "statistics.interval.ms": 100
)
admin = config.admin
producer = config.producer

begin
  admin.create_topic(TOPIC, 3, 1).wait

  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10

  begin
    admin.metadata(TOPIC)
  rescue Rdkafka::RdkafkaError => e
    raise unless e.code == :unknown_topic_or_part
    raise if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

    sleep(0.1)
    retry
  end

  $stderr = StringIO.new

  begin
    producer.produce(topic: TOPIC, payload: "test", partition_key: "key").wait

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
    stats = nil

    until stats&.dig("topics", TOPIC) || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      stats = statistics.pop(timeout: 1)
    end

    hot_path_warnings = $stderr.string
  ensure
    $stderr = stderr
  end

  assert(
    stats&.dig("topics", TOPIC),
    "statistics for #{TOPIC} within 10s (topics: #{stats&.fetch("topics", {})&.keys})"
  )
  assert_equal(3, cache.to_h.dig(TOPIC, 1), "partition count cached for #{TOPIC} (cache: #{cache.to_h})")
  assert(
    !hot_path_warnings.include?("deprecated"),
    "no deprecation warning on produce and statistics\n#{hot_path_warnings}"
  )
ensure
  Rdkafka::Config.statistics_callback = nil
  producer.close
  admin.delete_topic(TOPIC).wait
  admin.close
end
