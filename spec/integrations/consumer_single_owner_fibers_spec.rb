# frozen_string_literal: true

# This integration test verifies that the single-owner fast path of `NativeKafka#with_inner` is
# fiber-safe.
#
# Ownership is per thread, so every fiber of the thread that owns a handle shares the fast path, and
# two of them can be inside an operation at the same time - which is what a fiber scheduler does
# when it switches a fiber out in the middle of a call. What has to hold is that every fiber
# balances its own count, and that `#close` waits for all of them, including one held by a fiber
# that is suspended mid-operation.
#
# Scenarios:
# 1. Two fibers of the owner thread switched in and out of an operation: both are counted, each
#    balances its own, and the counter drains.
# 2. A fiber suspended inside an operation while another thread closes: close waits for it instead of
#    destroying the handle under the operation.
# 3. Messages consumed from two fibers that hand control to each other between polls, and from an
#    `Enumerator`: every message arrives, the counter drains, and close returns.
#
# Uses librdkafka's mock cluster where it needs messages, so it needs no Kafka broker. The other
# scenarios poll a consumer that never connects.
#
# Exit codes:
# - 0: every check passed, or the engine has no fast path to check
# - 1: a check failed

require_relative "support/mock_cluster"
require "securerandom"
require "rdkafka"

$stdout.sync = true

# The fast path exists only where a GVL keeps one Ruby thread running at a time. Elsewhere
# `#with_inner` is `#slow_with_inner`, `@owner` is never set, and there is nothing here to watch.
unless RUBY_ENGINE == "ruby"
  puts "PASS: skipped, the single-owner fast path is MRI-only"
  exit(0)
end

MESSAGES = 500
TIMEOUT = 30
TOPIC = "it-consumer-single-owner-fibers"
FAILURES = []

def check(name)
  failed = yield != true
  FAILURES << name if failed
  puts "#{failed ? "FAIL" : "PASS"}: #{name}"
end

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def native_kafka_of(client)
  client.instance_variable_get(:@native_kafka)
end

# The counter the fast path keeps for the owning thread
def owner_operations(native_kafka)
  native_kafka.instance_variable_get(:@owner_operations)
end

def config(name)
  Rdkafka::Config.new(
    "bootstrap.servers": "127.0.0.1:9999",
    "group.id": name
  )
end

# 1. Two fibers of the owner thread inside an operation at the same time
consumer = config("fibers-interleaved").consumer
native_kafka = native_kafka_of(consumer)
native_kafka.with_inner { |inner| inner }

seen = []
fibers = [:a, :b].map do |name|
  Fiber.new do
    native_kafka.with_inner do
      seen << [name, owner_operations(native_kafka)]
      Fiber.yield
      seen << [name, owner_operations(native_kafka)]
    end
  end
end
fibers.each(&:resume)

check("both fibers are counted at once") { owner_operations(native_kafka) == 2 }
check("each fiber sees its own operation") { seen.map(&:first).sort == [:a, :b] }

fibers[0].resume

check("one fiber finishing leaves the other counted") { owner_operations(native_kafka) == 1 }

fibers[1].resume

check("both finishing drains the counter") { owner_operations(native_kafka).zero? }

consumer.close

check("close works after interleaved fibers") { consumer.closed? }

# 2. A fiber suspended inside an operation while another thread closes
consumer = config("fibers-stranded").consumer
native_kafka = native_kafka_of(consumer)
native_kafka.with_inner { |inner| inner }

fiber = Fiber.new { native_kafka.with_inner { Fiber.yield } }
fiber.resume

check("the fiber holds an operation") { owner_operations(native_kafka) == 1 }

began = now
closer = Thread.new { consumer.close }

check("close waits for the suspended fiber") { closer.join(1).nil? }

fiber.resume
finished = !closer.join(TIMEOUT).nil?

check("close returns once the fiber finishes") { finished }
check("close did not wait for a timeout, only for the fiber") { now - began < TIMEOUT / 2 }

# 3. Real messages consumed from fibers
MockCluster.run do |cluster|
  cluster.create_topic(TOPIC, 1)

  producer = cluster.config.producer
  MESSAGES.times do |i|
    producer.produce(topic: TOPIC, payload: "m#{i}", partition: 0).wait
  end
  producer.close

  # 3a. Two fibers that switch between polls, the shape of a task loop under a fiber scheduler
  consumer = cluster.config(
    "group.id": "it-consumer-single-owner-fibers-#{SecureRandom.uuid}",
    "auto.offset.reset": "earliest"
  ).consumer
  native_kafka = native_kafka_of(consumer)
  consumer.subscribe(TOPIC)

  counts = [0, 0]
  fibers = counts.each_index.map do |index|
    Fiber.new do
      empty = 0
      # polls through the rebalance, which returns nothing until the group has an assignment, and
      # stops once the partition has been drained
      while empty < 5 || counts[index].zero?
        if consumer.poll(50)
          counts[index] += 1
          empty = 0
        else
          empty += 1
        end
        Fiber.yield
      end
    end
  end

  deadline = now + TIMEOUT
  while now < deadline && fibers.any?(&:alive?)
    fibers.each { |fiber| fiber.resume if fiber.alive? }
    break if counts.sum >= MESSAGES
  end

  check("both fibers received messages") { counts.min.positive? }
  check("every message arrived") { counts.sum >= MESSAGES }
  check("the counter drains after the fibers") { owner_operations(native_kafka).zero? }

  closer = Thread.new { consumer.close }

  check("close returns with the fibers finished") { !closer.join(TIMEOUT).nil? }

  # 3b. An `Enumerator`, which is a fiber, driving the poll loop
  consumer = cluster.config(
    "group.id": "it-consumer-single-owner-fibers-enumerator-#{SecureRandom.uuid}",
    "auto.offset.reset": "earliest"
  ).consumer
  native_kafka = native_kafka_of(consumer)
  consumer.subscribe(TOPIC)

  messages = Enumerator.new do |yielder|
    empties = 0
    received = 0
    deadline = now + TIMEOUT
    while (empties < 5 || received.zero?) && now < deadline
      message = consumer.poll(50)
      if message
        received += 1
        empties = 0
      else
        empties += 1
      end
      yielder << message
    end
  end

  received = 0
  messages.each { |message| received += 1 if message }

  check("the enumerator received every message") { received >= MESSAGES }
  check("the counter drains after the enumerator") { owner_operations(native_kafka).zero? }

  consumer.close
end

unless FAILURES.empty?
  warn "FAIL: #{FAILURES.size} check(s) failed: #{FAILURES.join(", ")}"
  exit(1)
end

puts "PASS: the single-owner fast path stays balanced across fibers"
exit(0)
