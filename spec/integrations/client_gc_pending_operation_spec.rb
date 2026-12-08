# frozen_string_literal: true

# This integration test verifies that a thread blocked in `wait` on an operation handle, with no
# timeout, returns with `destroy` when the admin or consumer that started the operation is garbage
# collected without `close`.
#
# The GC finalizer destroys the native client, and librdkafka drops the result of an operation
# that is still pending at destroy, so the finalizer has to fail the tracked handles as `#close`
# does.
#
# The clients point at an unreachable broker, so their requests stay pending. No broker is
# required.
#
# Exit codes:
# - 0: each blocked `wait` raised `destroy` once its client was garbage collected
# - 1: a `wait` did not block, or did not raise `destroy` after the client was garbage collected

require_relative "support/blocked_waiter"

DEADLINE = 30
TOPIC = "it-client-gc-pending-#{rand(1_000_000)}"

# Starts an operation on a client referenced only by the holder, so clearing the holder leaves
# the client unreferenced
def start_operation(kind, holder)
  case kind
  when :admin
    holder << Rdkafka::Config.new("bootstrap.servers": "127.0.0.1:9095").admin
    holder.last.create_topic(TOPIC, 1, 1)
  when :consumer
    holder << Rdkafka::Config.new("bootstrap.servers": "127.0.0.1:9095", "group.id": "it-client-gc-pending").consumer
    holder.last.list_offsets({ TOPIC => [{ partition: 0, offset: :latest }] })
  end
end

%i[admin consumer].each do |kind|
  holder = []
  handle = start_operation(kind, holder)

  waiter = BlockedWaiter.start(handle)
  exit(1) unless waiter

  holder.clear

  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + DEADLINE

  while waiter.alive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    GC.start
    waiter.join(0.1)
  end

  result = waiter.join(0)&.value
  waiter.kill

  exit(1) unless result == :destroy
end
