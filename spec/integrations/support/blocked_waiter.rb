# frozen_string_literal: true

require "rdkafka"

# Blocks a thread in `wait` on an operation handle, so a spec can check what makes that `wait`
# return.
module BlockedWaiter
  class << self
    # Starts a thread that waits on the handle with no timeout, and returns it once it blocks
    #
    # @param handle [Rdkafka::AbstractHandle] handle to wait on
    # @param timeout_in_seconds [Numeric] how long the thread has to block
    # @return [Thread, nil] the blocked thread, whose value is `:resolved` or the code of the
    #   `Rdkafka::RdkafkaError` that `wait` raised; nil when it did not block in time
    def start(handle, timeout_in_seconds: 5)
      waiter = Thread.new do
        handle.wait(max_wait_timeout_ms: nil)
        :resolved
      rescue Rdkafka::RdkafkaError => e
        e.code
      end

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout_in_seconds

      until waiter.status == "sleep" || !waiter.alive?
        break if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

        sleep(0.01)
      end

      return waiter if waiter.status == "sleep"

      waiter.kill
      nil
    end
  end
end
