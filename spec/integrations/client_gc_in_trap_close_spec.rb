# frozen_string_literal: true

# This integration test verifies that a client garbage collected inside a signal trap handler
# destroys its native client, so the process exits normally instead of segfaulting at exit.
#
# A trap handler that runs the GC collects the client, and MRI then runs the client's Ruby
# finalizer with the trap handler still on the stack. MRI refuses every mutex and condition
# variable in that context, so the finalizer stopped before `rd_kafka_destroy`: the native client
# stayed open with its threads running, and nothing destroyed it later.
#
# Scenarios, each in its own forked child, which collects one client in a trap handler:
# - admin
# - consumer
#
# The client is created in a thread that ends, so no live thread stack refers to it once the holder
# is cleared: Ruby's GC scans thread stacks conservatively. A producer cannot be a scenario: its
# opaque refers back to it, so it stays reachable while its native client lives.
#
# JRuby runs each trap handler in its own thread, so a finalizer there never runs in a trap
# context: the scenarios are MRI only.
#
# No broker is required: the clients only retry their background connections.
#
# Exit codes:
# - 0: in every scenario the child destroyed the native client while its trap handler ran and
#   exited with 0
# - 1: a scenario did not destroy the native client in the trap handler, or its child did not exit
#   with 0

require "rdkafka"
require_relative "support/assert"
require_relative "support/native_call_counter"

unless defined?(JRUBY_VERSION)
  SIGNAL = "USR1"
  BOOTSTRAP = { "bootstrap.servers": "127.0.0.1:9999" }
  CONSUMER = BOOTSTRAP.merge("group.id": "it-client-gc-in-trap")
  # Whether the trap handler of the current process is on the stack, read by the `rd_kafka_destroy`
  # counter to tell a destroy that ran in the trap context from one that ran after it
  IN_TRAP = []
  # Whether a destroy was counted while the trap handler was on the stack
  DESTROYED_IN_TRAP = []

  SCENARIOS = {
    admin: ->(holder) { holder << Rdkafka::Config.new(BOOTSTRAP).admin },
    consumer: ->(holder) { holder << Rdkafka::Config.new(CONSUMER).consumer }
  }.freeze

  NativeCallCounter.watch(:rd_kafka_new)
  NativeCallCounter.watch(:rd_kafka_destroy) do
    DESTROYED_IN_TRAP[0] = IN_TRAP[0]
    true
  end

  SCENARIOS.each do |scenario, build|
    NativeCallCounter.reset
    DESTROYED_IN_TRAP.clear

    pid = fork do
      IN_TRAP[0] = false

      trap(SIGNAL) do
        IN_TRAP[0] = true
        GC.start
        # MRI runs the finalizers of the collected objects when it next handles interrupts, so the
        # handler blocks once to get them running on its own stack
        sleep 0.1
        IN_TRAP[0] = false
      end

      holder = []
      Thread.new { build.call(holder) }.join
      holder.clear

      Process.kill(SIGNAL, Process.pid)
      sleep 0.5

      assert_equal(1, NativeCallCounter.count(:rd_kafka_new), "#{scenario}: native clients created")
      assert_equal(1, NativeCallCounter.count(:rd_kafka_destroy), "#{scenario}: native clients destroyed")
      assert_equal(true, DESTROYED_IN_TRAP[0], "#{scenario}: the destroy did not run in the trap handler")
    end

    Process.wait(pid)

    assert_equal(0, $?.exitstatus, "#{scenario}: child exit status (signal #{$?.termsig})")
  end
end
