# frozen_string_literal: true

# This integration test verifies that a client releases its native client when it is garbage
# collected or closed inside a signal trap handler, so the process exits normally instead of
# segfaulting at exit.
#
# A trap handler that runs the GC collects the client, and MRI then runs the client's Ruby
# finalizer with the trap handler still on the stack. MRI refuses every mutex and condition
# variable in that context, so a teardown that takes one cannot run there: without care the
# native client stays open with its threads running and the process segfaults at exit.
#
# Scenarios, each in its own forked child, which collects or closes one client in a trap handler:
# - admin and consumer with nothing in flight: the native client is destroyed
# - admin and consumer with a request in flight: the operation handle fails with `destroy`, so a
#   waiting thread does not wait for its whole timeout
# - a direct `close` of the producer and of the admin inside the handler: the native client is
#   destroyed too; neither close raises there - the admin's handle bookkeeping defers itself when
#   it cannot take the mutex
# - the admin with a request in flight, closed in the handler: the handle fails with `destroy`
#   too, from the deferred bookkeeping
#
# A collected client is created in a thread that ends, so no live thread stack refers to it once
# the holder is cleared: Ruby's GC scans thread stacks conservatively. A producer cannot be a
# collected scenario: its opaque refers back to it, so it stays reachable while its native client
# lives.
#
# JRuby runs each trap handler in its own thread, so a finalizer there never runs in a trap
# context: the scenarios are MRI only.
#
# No broker is required: the clients only retry their background connections.
#
# The teardown needs a mutex, so in a trap context it runs on a thread the handler does not wait
# for: waiting for it could wait for the interrupted thread itself, which may hold a lock the
# teardown needs. The destroy therefore often finishes after the handler returns, which is why the
# spec waits for it with a deadline instead of asserting it happened inside the handler.
#
# Exit codes:
# - 0: in every scenario the child destroyed the native client and exited with 0
# - 1: a scenario did not destroy the native client, or its child did not exit with 0

require "rdkafka"
require_relative "support/assert"
require_relative "support/mock_cluster"
require_relative "support/native_call_counter"

unless defined?(JRUBY_VERSION)
  SIGNAL = "USR1"
  BOOTSTRAP = { "bootstrap.servers": "127.0.0.1:9999" }
  CONSUMER = BOOTSTRAP.merge("group.id": "it-client-gc-in-trap")
  TOPIC = "it-client-gc-in-trap-#{rand(1_000_000)}"
  GROUP_ID = "it-client-gc-in-trap"
  # How long the mock cluster withholds the response, so the request is in flight when the client
  # is collected
  DELAY_MS = 60_000
  # How long the spec waits for the collected client to fail its handle
  WAIT_MS = 30_000
  # How long the spec waits for a teardown that runs on a thread the trap handler does not join
  TEARDOWN_WAIT_S = 30

  SCENARIOS = {
    admin: ->(holder) { holder << Rdkafka::Config.new(BOOTSTRAP).admin },
    consumer: ->(holder) { holder << Rdkafka::Config.new(CONSUMER).consumer }
  }.freeze

  # Waits for a condition that another thread has to make true
  # @return [Boolean] whether the condition happened
  def waited_until?
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + TEARDOWN_WAIT_S

    until yield || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.01
    end

    yield
  end

  NativeCallCounter.watch(:rd_kafka_new)
  NativeCallCounter.watch(:rd_kafka_destroy)

  SCENARIOS.each do |scenario, build|
    NativeCallCounter.reset

    pid = fork do
      trap(SIGNAL) do
        GC.start
        # MRI runs the finalizers of the collected objects when it next handles interrupts, so the
        # handler blocks once to get them running on its own stack
        sleep 0.1
      end

      holder = []
      Thread.new { build.call(holder) }.join
      holder.clear

      Process.kill(SIGNAL, Process.pid)

      destroyed = waited_until? { NativeCallCounter.count(:rd_kafka_destroy) == 1 }

      assert_equal(1, NativeCallCounter.count(:rd_kafka_new), "#{scenario}: native clients created")
      assert(destroyed, "#{scenario}: native clients destroyed")
    end

    Process.wait(pid)

    assert_equal(0, $?.exitstatus, "#{scenario}: child exit status (signal #{$?.termsig})")
  end

  # A client collected in a trap handler must also fail the operations it started, or a thread
  # waiting on one of their handles waits for its whole timeout
  PENDING_SCENARIOS = {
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

  PENDING_SCENARIOS.each do |scenario, (api, start)|
    pid = fork do
      trap(SIGNAL) do
        GC.start
        sleep 0.1
      end

      MockCluster.run do |cluster|
        cluster.create_topic(TOPIC, 1)
        cluster.start_request_tracking
        cluster.delay_requests(api, DELAY_MS)

        holder = []
        handle = Thread.new { start.call(cluster, holder) }.value
        assert(cluster.wait_for_request(api), "#{scenario}: no #{api} request reached the mock cluster")
        holder.clear

        Process.kill(SIGNAL, Process.pid)

        code = begin
          handle.wait(max_wait_timeout_ms: WAIT_MS)
          :resolved
        rescue Rdkafka::RdkafkaError => error
          error.code
        end

        assert_equal(
          :destroy,
          code,
          "#{scenario}: pending handle result after the GC in the trap handler"
        )
      end
    end

    Process.wait(pid)

    assert_equal(0, $?.exitstatus, "#{scenario}: child exit status (signal #{$?.termsig})")
  end

  DIRECT_CLOSE_SCENARIOS = {
    producer: -> { Rdkafka::Config.new(BOOTSTRAP).producer },
    admin: -> { Rdkafka::Config.new(BOOTSTRAP).admin }
  }.freeze

  DIRECT_CLOSE_SCENARIOS.each do |scenario, build|
    NativeCallCounter.reset

    pid = fork do
      client = build.call

      closed = nil

      trap(SIGNAL) do
        client.close
        closed = true
      end

      Process.kill(SIGNAL, Process.pid)

      destroyed = waited_until? { NativeCallCounter.count(:rd_kafka_destroy) == 1 }

      assert_equal(true, closed, "#{scenario}: close in the trap handler raised")
      assert(destroyed, "#{scenario}: native client not destroyed after close in the trap handler")
    end

    Process.wait(pid)

    assert_equal(0, $?.exitstatus, "#{scenario}: child exit status (signal #{$?.termsig})")
  end

  # An admin closed in a trap handler with a request in flight must also fail the operation it
  # started: the handle bookkeeping defers to a thread when it cannot take the mutex there
  pid = fork do
    admin = nil

    trap(SIGNAL) do
      admin.close
    end

    MockCluster.run do |cluster|
      cluster.create_topic(TOPIC, 1)
      cluster.start_request_tracking
      cluster.delay_requests(:offset_commit, DELAY_MS)

      admin = cluster.config.admin
      tpl = Rdkafka::Consumer::TopicPartitionList.new
      tpl.add_topic_and_partitions_with_offsets(TOPIC, 0 => 1)
      handle = admin.alter_consumer_group_offsets(GROUP_ID, tpl)
      assert(cluster.wait_for_request(:offset_commit), "admin-close: no offset_commit request reached the mock cluster")

      Process.kill(SIGNAL, Process.pid)

      code = begin
        handle.wait(max_wait_timeout_ms: WAIT_MS)
        :resolved
      rescue Rdkafka::RdkafkaError => error
        error.code
      end

      assert_equal(:destroy, code, "admin-close: in-flight handle result after close in the trap handler")
    end
  end

  Process.wait(pid)

  assert_equal(0, $?.exitstatus, "admin-close: child exit status (signal #{$?.termsig})")
end
