# frozen_string_literal: true

# This integration test verifies that a thread blocked in `wait` on an operation handle, with no
# timeout, returns with `destroy` when the admin or consumer that started the operation is garbage
# collected without `close`.
#
# Scenarios, each on its own mock cluster with the response to the request delayed, so the request
# is sent and waits for the response when the client is garbage collected:
# - admin: `alter_consumer_group_offsets`
# - consumer: `list_offsets`
#
# No broker is required: it uses librdkafka's mock cluster.
#
# Exit codes:
# - 0: in every scenario the blocked `wait` raised `destroy` once the client was garbage collected
# - 1: in a scenario the request was not in flight, or the blocked `wait` did not raise `destroy`
#   after the client was garbage collected

require_relative "support/mock_cluster"
require_relative "support/assert"
require_relative "support/blocked_waiter"

# `GC.start` does not collect a dropped client on JRuby, a JVM collection does
if defined?(JRUBY_VERSION)
  require "java"

  COLLECT_GARBAGE = -> { java.lang.System.gc }
else
  COLLECT_GARBAGE = -> { GC.start }
end

TOPIC = "it-client-gc-pending-#{rand(1_000_000)}"
GROUP_ID = "it-client-gc-pending"
DELAY_MS = 60_000
DEADLINE = 30

SCENARIOS = {
  admin: [
    :offset_commit,
    lambda do |cluster, holder|
      holder << cluster.config.admin
      tpl = Rdkafka::Consumer::TopicPartitionList.new
      tpl.add_topic_and_partitions_with_offsets(TOPIC, 0 => 1)
      holder.last.alter_consumer_group_offsets(GROUP_ID, tpl)
    end
  ],
  consumer: [
    :list_offsets,
    lambda do |cluster, holder|
      holder << cluster.config("group.id": GROUP_ID).consumer
      holder.last.list_offsets({ TOPIC => [{ partition: 0, offset: :latest }] })
    end
  ]
}.freeze

SCENARIOS.each do |scenario, (api, start)|
  MockCluster.run do |cluster|
    cluster.create_topic(TOPIC, 1)
    cluster.start_request_tracking
    cluster.delay_requests(api, DELAY_MS)

    # The client is built in a thread that ends, so no live thread stack refers to it once the
    # holder is cleared: Ruby's GC scans thread stacks conservatively
    holder = []
    handle = Thread.new { start.call(cluster, holder) }.value

    assert(cluster.wait_for_request(api), "#{scenario}: no #{api} request reached the mock cluster")

    waiter = BlockedWaiter.start(handle)
    assert(waiter, "#{scenario}: the waiter thread did not block on the pending handle")

    holder.clear

    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + DEADLINE

    while waiter.alive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      COLLECT_GARBAGE.call
      waiter.join(0.1)
    end

    result = waiter.join(0)&.value
    waiter.kill

    assert_equal(
      :destroy,
      result,
      "#{scenario}: pending handle result after GC (nil: still waiting after #{DEADLINE}s)"
    )
  end
end
