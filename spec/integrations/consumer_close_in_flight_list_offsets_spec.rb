# frozen_string_literal: true

# This integration test verifies that `Consumer#close` fails with `destroy` a `list_offsets`
# whose request is in flight, so a thread already blocked in `wait` on its handle, with no
# timeout, returns at once.
#
# librdkafka drops the result of a request that is in flight when the client is destroyed. The
# background event callback never ran for such an operation, so its handle stayed pending and
# `wait` blocked until its timeout (forever with `max_wait_timeout_ms: nil`).
#
# The response to the ListOffsets request is delayed, so the request is sent and waits for the
# response when the consumer is closed.
#
# No broker is required: it uses librdkafka's mock cluster.
#
# Exit codes:
# - 0: the blocked `wait` raised `destroy` right after `close`
# - 1: the request was not in flight at `close`, or the blocked `wait` did not raise `destroy`
#   right after it

require_relative "support/assert"
require_relative "support/mock_cluster"
require_relative "support/blocked_waiter"

TOPIC = "it-consumer-close-in-flight-#{rand(1_000_000)}"
DELAY_MS = 10_000
WAIT_MS = 2_000

MockCluster.run do |cluster|
  cluster.create_topic(TOPIC, 1)
  cluster.start_request_tracking
  cluster.delay_requests(:list_offsets, DELAY_MS)

  consumer = cluster.config("group.id": "it-consumer-close-in-flight").consumer

  begin
    handle = consumer.list_offsets({ TOPIC => [{ partition: 0, offset: :latest }] })

    assert(cluster.wait_for_request(:list_offsets), "ListOffsets request sent before close")

    waiter = BlockedWaiter.start(handle)
    assert(waiter, "a thread blocked in wait on the list_offsets handle")

    consumer.close

    result = waiter.join(WAIT_MS / 1_000.0)&.value
    waiter.kill

    assert_equal(:destroy, result, "blocked wait result #{WAIT_MS}ms after close (nil: still blocked)")
  ensure
    consumer.close
  end
end
