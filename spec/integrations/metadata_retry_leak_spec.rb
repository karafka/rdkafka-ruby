# frozen_string_literal: true

# This integration test verifies that retrying a metadata fetch does not leak the native
# metadata struct allocated by each attempt.
#
# `Metadata#initialize` retries on `timed_out` / `leader_not_available`. The retry path used
# `retry` from a method-level `rescue`, which restarts the `begin` block WITHOUT running its
# `ensure`, so every attempt but the last leaked its `rd_kafka_metadata` struct (and its
# `rd_kafka_topic_new` reference). The `leader_not_available` case is the dangerous one: it is
# raised while parsing, after `rd_kafka_metadata` has already allocated the whole struct. The
# fetch now frees each attempt's native resources before the retry loop runs.
#
# Triggering `leader_not_available` from a real broker is timing dependent (it happens during
# leader election), so we deterministically force the parse step to raise it twice per call while
# letting the REAL `rd_kafka_metadata` allocate a struct on each of the three attempts. We then
# hammer the path and assert that every successful `rd_kafka_metadata` has a matching
# `rd_kafka_metadata_destroy`. Counting the calls is exact on every Ruby, unlike RSS: Ruby
# 4.1.0-preview1 keeps ~3 MB of extra heap pages after this loop with no leak (live objects and
# native calls stay balanced), which an RSS ceiling cannot tell apart from a leak.
#
# Requires a running Kafka broker at localhost:9092.
#
# Exit codes:
# - 0: every native metadata struct was destroyed
# - 1: the native allocations and releases do not balance (leak still present)

require "rdkafka"
require_relative "support/native_call_counter"

$stdout.sync = true

# rd_kafka_metadata returns an error code and allocates the struct only when it is 0
NativeCallCounter.watch(:rd_kafka_metadata, &:zero?)
NativeCallCounter.watch(:rd_kafka_metadata_destroy)

BOOTSTRAP = "localhost:9092"
TOPIC = "metadata-retry-leak-probe"
ITERATIONS = 20_000

# Force two retried (leader_not_available) failures per Metadata fetch from the parse step. This
# runs only after rd_kafka_metadata has already allocated the struct, so it exercises the exact
# path that leaked the struct before the fix. `sleep` is overridden to a no-op so the retry
# backoff is instant and the loop stays fast.
module ForceMetadataRetry
  def metadata_from_native(ptr)
    @attempts = (@attempts || 0) + 1
    raise Rdkafka::RdkafkaError.new(5) if @attempts <= 2 # 5 => leader_not_available

    super
  end

  def sleep(*) = nil
end
Rdkafka::Metadata.prepend(ForceMetadataRetry)

admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP).admin

# Each call retries twice (allocating a real struct per attempt) before the real parse runs; the
# final attempt may raise (e.g. unknown topic) but the leak path has already been exercised, so we
# only care that the call ran, not its result.
def probe(admin)
  admin.metadata(TOPIC)
rescue Rdkafka::RdkafkaError
  nil
end

# Warm up so the broker connection is established before counting
2_000.times { probe(admin) }
NativeCallCounter.reset

ITERATIONS.times { probe(admin) }

admin.close

allocated = NativeCallCounter.count(:rd_kafka_metadata)
released = NativeCallCounter.count(:rd_kafka_metadata_destroy)
puts "Native metadata structs after #{ITERATIONS} retried fetches: #{allocated} allocated, #{released} destroyed"

unless NativeCallCounter.balanced?(:rd_kafka_metadata, :rd_kafka_metadata_destroy)
  warn "FAIL: #{allocated} metadata structs allocated but #{released} destroyed - metadata struct still leaks"
  exit(1)
end

puts "PASS: retried metadata fetch did not leak the native metadata struct"
exit(0)
