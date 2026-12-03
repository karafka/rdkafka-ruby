# frozen_string_literal: true

# This integration test verifies the single-owner fast path of `NativeKafka#with_inner`.
#
# A consumer is polled and closed from one thread, so that thread owns the native handle and every
# poll after the first is counted without the access mutex. The test checks that the fast path is
# actually used and always drains its counter, and that closing still works in the cases where the
# counting matters: while an operation is in flight on the owner thread (including one that takes
# seconds, and one held by a fiber of that thread), and after the thread that was polling is killed
# mid-poll.
#
# No broker is required: `poll` waits on the local queue and `close` does not need a connection.
#
# Exit codes:
# - 0: every check passed, or the engine has no fast path to check
# - 1: a check failed

require "rdkafka"

$stdout.sync = true

# The fast path exists only where a GVL keeps one Ruby thread running at a time. Elsewhere
# `#with_inner` is `#slow_with_inner`, `@owner` is never set, and there is nothing here to watch.
unless RUBY_ENGINE == "ruby"
  puts "PASS: skipped, the single-owner fast path is MRI-only"
  exit(0)
end

CLOSE_TIMEOUT = 15
FAILURES = []

def check(name)
  failed = yield != true
  FAILURES << name if failed
  puts "#{failed ? "FAIL" : "PASS"}: #{name}"
end

def native_kafka_of(client)
  client.instance_variable_get(:@native_kafka)
end

def counters(native_kafka)
  [
    native_kafka.instance_variable_get(:@owner),
    native_kafka.instance_variable_get(:@owner_operations),
    native_kafka.instance_variable_get(:@operations_in_progress)
  ]
end

def config(name)
  Rdkafka::Config.new(
    "bootstrap.servers": "127.0.0.1:9999",
    "group.id": name
  )
end

# 1. Repeated polls from one thread use the fast path and leave no operations in flight
consumer = config("fast-path-warm").consumer
native_kafka = native_kafka_of(consumer)

consumer.poll(1)
owner = counters(native_kafka)[0]

check("the polling thread owns the handle") { owner.equal?(Thread.current) }

200.times { consumer.poll(1) }

owner, owner_operations, operations_in_progress = counters(native_kafka)

check("the owner does not change") { owner.equal?(Thread.current) }
check("no fast-path operation is left in flight") { owner_operations.zero? }
check("no locked operation is left in flight") { operations_in_progress.zero? }

# Closed explicitly: a consumer left for the GC is closed by its finalizer, which cannot take the
# access mutex, so the native handle would never be destroyed and the process would crash at exit
consumer.close

# 2. Closing waits for a fast-path operation on the owner thread for as long as that operation
#    takes. A fast-path operation wraps a native call, and a native call can legitimately take
#    seconds - `poll` with a large timeout, a blocking commit - so close has to wait for it rather
#    than give up on a timer.
consumer = config("fast-path-long-op").consumer
native_kafka = native_kafka_of(consumer)

consumer.poll(1)

check("the polling thread owns the handle") { counters(native_kafka)[0].equal?(Thread.current) }

started = Queue.new
closed_after = nil
closer = Thread.new do
  started.pop
  began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  consumer.close
  closed_after = Process.clock_gettime(Process::CLOCK_MONOTONIC) - began
end

native_kafka.with_inner do
  started << true
  sleep 3
end

check("close waits for a fast-path operation that outlasts the old 2s cap") do
  !closer.join(CLOSE_TIMEOUT).nil?
end
check("close does not proceed while the operation is in flight") do
  !closed_after.nil? && closed_after >= 2
end
check("close succeeds with the owner still alive") { consumer.closed? }

# 2b. Closing waits for a locked operation started from another thread
consumer = config("fast-path-locked-op").consumer
native_kafka = native_kafka_of(consumer)
consumer.poll(1)
started = Queue.new
done = Queue.new

poller = Thread.new do
  # This thread is not the owner, so its operation takes the locked path. Both paths are waited on
  # the same way; only the counting differs.
  native_kafka.with_inner do
    started << true
    done.pop
  end
end

started.pop
closer = Thread.new { consumer.close }

check("close waits for an operation on another thread") { closer.join(1).nil? }

done << true

check("close returns once it is done") { !closer.join(CLOSE_TIMEOUT).nil? }
poller.join

# 2c. Every fiber of the owner thread shares the fast path, so a fiber suspended inside an
#     operation is waited for as well
consumer = config("fast-path-fiber").consumer
native_kafka = native_kafka_of(consumer)
consumer.poll(1)

fiber = Fiber.new { native_kafka.with_inner { Fiber.yield } }
fiber.resume

closer = Thread.new { consumer.close }

check("close waits for a fiber suspended inside an operation") { closer.join(1).nil? }

fiber.resume

check("close returns once the fiber finishes") { !closer.join(CLOSE_TIMEOUT).nil? }
# 3. Closing after the thread that was polling is killed mid-poll
20.times do |i|
  consumer = config("fast-path-killed-#{i}").consumer
  poller = Thread.new do
    # This thread claims the handle and then keeps using the fast path
    consumer.poll(1)
    loop { consumer.poll(2_000) }
  end

  sleep(0.05)
  poller.kill
  poller.join

  closer = Thread.new { consumer.close }
  if closer.join(CLOSE_TIMEOUT).nil?
    check("close returns after the poller is killed (round #{i})") { false }
    break
  end
end

check("close returns after the polling thread is killed mid-poll") { true }

# 4. A consumer used from a thread other than the one that created it still closes
consumer = config("fast-path-other-thread").consumer
creator = Thread.current
user = Thread.new do
  consumer.poll(1)
  native_kafka_of(consumer).instance_variable_get(:@owner)
end
owner = user.value

check("the thread that used the handle owns it") { owner.equal?(user) && !owner.equal?(creator) }
check("close returns when called from another thread") do
  closer = Thread.new { consumer.close }
  !closer.join(CLOSE_TIMEOUT).nil?
end

unless FAILURES.empty?
  warn "FAIL: #{FAILURES.size} check(s) failed: #{FAILURES.join(", ")}"
  exit(1)
end

puts "PASS: the single-owner fast path counts, drains and closes correctly"
exit(0)
