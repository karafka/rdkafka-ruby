# frozen_string_literal: true

module Rdkafka
  # @private
  # A wrapper around a native kafka that polls and cleanly exits
  class NativeKafka
    # Defers every asynchronous interrupt (`Thread#raise`, `Thread#kill`) for the decrement of the
    # operations in progress counter. Frozen and `compare_by_identity`, so MRI uses it without
    # copying it on every call.
    DEFER_INTERRUPTS = { Object => :never }.compare_by_identity.freeze

    private_constant :DEFER_INTERRUPTS

    class << self
      # Runs a teardown that needs a mutex outside a signal trap handler.
      #
      # MRI refuses every mutex and condition variable inside a signal trap handler with
      # `ThreadError: can't be called from trap context`, and a GC finalizer runs there when a trap
      # handler triggers the collection. A teardown that stops there leaves the native client open
      # with its threads running, and the process segfaults at exit, so it runs on a new thread.
      #
      # That thread is not joined: a trap handler runs on the main thread and can interrupt that
      # thread while it holds a lock the teardown needs, the `AbstractHandle` registry lock or this
      # client's own access lock. Joining here would wait for a thread waiting on this one.
      #
      # @yield the teardown to run
      # @return [Object, nil] the block result, or nil when the teardown went to another thread
      def outside_trap
        return yield unless trap_context?

        Thread.new { yield }

        nil
      end

      # @return [Boolean] whether the current thread runs a signal trap handler
      def trap_context?
        Mutex.new.synchronize { nil }
        false
      rescue ThreadError
        true
      end
    end

    # Creates a new NativeKafka wrapper
    # @param inner [FFI::Pointer] pointer to the native Kafka handle
    # @param run_polling_thread [Boolean] whether to run a background polling thread
    # @param opaque [Rdkafka::Opaque] opaque object for callback context
    # @param auto_start [Boolean] whether to start the polling thread automatically
    # @param timeout_ms [Integer] poll timeout in milliseconds
    def initialize(inner, run_polling_thread:, opaque:, auto_start: true, timeout_ms: Defaults::NATIVE_KAFKA_POLL_TIMEOUT_MS)
      @inner = inner
      @opaque = opaque
      # Process that owns `@inner`. librdkafka is not fork-safe: `fork` copies only the calling
      # thread, so the background/broker threads backing this handle do not exist in a child
      # process. An inherited handle therefore must not be polled or destroyed in the child -
      # `rd_kafka_destroy` would walk thread state that no longer exists (segfault) and the
      # inherited mutexes may have been copied in a locked state (deadlock). We record the creator
      # pid so a forked child can recognise an inherited handle and leave its teardown to the
      # parent, which still owns the running threads.
      @creator_pid = Process.pid
      # Lock around external access
      @access_mutex = Mutex.new
      # Lock around internal polling
      @poll_mutex = Mutex.new
      # Signalled when `#synchronize` ends and, only while `#synchronize` waits, when the operations
      # in progress counter reaches zero: no one else waits for zero, so other decrements skip the
      # broadcast. `#synchronize` waits on it with `@access_mutex` released, so operations that
      # started before it can still decrement the counter.
      @operations_done = ConditionVariable.new
      # Set while `#synchronize` runs, so no new operation starts until it ends
      @synchronizing = false
      # counter for operations in progress using inner, changed only under `@access_mutex`, so no
      # update is lost on Rubies without a GVL (JRuby)
      @operations_in_progress = 0

      @run_polling_thread = run_polling_thread

      @timeout_ms = timeout_ms

      start if auto_start

      @closing = false
    end

    # Starts the polling thread if configured
    # @return [nil]
    def start
      synchronize do
        return if @started

        @started = true

        # Trigger initial poll to make sure oauthbearer cb and other initial cb are handled
        Rdkafka::Bindings.rd_kafka_poll(@inner, 0)

        if @run_polling_thread
          # Start thread to poll client for delivery callbacks, not used in consumer.
          @polling_thread = Thread.new do
            loop do
              @poll_mutex.synchronize do
                Rdkafka::Bindings.rd_kafka_poll(@inner, @timeout_ms)
              end

              # Exit thread if closing and the poll queue is empty
              if Thread.current[:closing] && Rdkafka::Bindings.rd_kafka_outq_len(@inner) == 0
                break
              end
            end
          end

          @polling_thread.name = "rdkafka.native_kafka##{Rdkafka::Bindings.rd_kafka_name(@inner).gsub("rdkafka", "")}"
          @polling_thread.abort_on_exception = true
          @polling_thread[:closing] = false
        end
      end
    end

    # Executes a block with the inner native Kafka handle
    # @yield [FFI::Pointer] the inner native Kafka handle
    # @return [Object] the result of the block
    # @raise [ClosedInnerError] when the inner handle is nil
    def with_inner
      owned = @access_mutex.owned?
      # Set in the same step as the increment, so the `ensure` undoes only an increment that
      # happened, even when `Thread#raise`, `Timeout` or `Thread#kill` interrupts this method
      counted = false
      released = false

      begin
        if owned
          @operations_in_progress += 1
          counted = true
        else
          @access_mutex.synchronize do
            @operations_done.wait(@access_mutex) while @synchronizing
            @operations_in_progress += 1
            counted = true
          end
        end

        @inner.nil? ? raise(ClosedInnerError) : yield(@inner)
      ensure
        # Deferred from the first step of the `ensure`: an interrupt delivered before the decrement
        # (even at the branches below) would skip it and leave `#synchronize` (and so `#close`)
        # waiting forever. JRuby delivers a `Thread#kill` that arrived during a blocking native
        # call at its first chance after the call, the lock below. Inline, not in
        # `#release_operation`: an extra method call costs every call
        begin
          Thread.handle_interrupt(DEFER_INTERRUPTS) do
            if !counted
              # Interrupted before the increment: nothing to undo
            elsif owned
              @operations_in_progress -= 1
              counted = false
            else
              # Not `lock` / `unlock`: a signal trap handler still runs (and can raise) under the mask
              @access_mutex.synchronize do
                @operations_in_progress -= 1
                counted = false
                @operations_done.broadcast if @synchronizing && @operations_in_progress.zero?
              end
            end

            released = true
          end
        ensure
          release_operation(owned, counted) unless released
        end
      end
    end

    # Executes a block while holding exclusive access to the native Kafka handle
    # @param block [Proc] block to execute with the native handle
    # @yield [FFI::Pointer] the inner native Kafka handle
    # @return [Object] the result of the block
    def synchronize(&block)
      exclusively { with_inner(&block) }
    end

    # Executes a block while holding exclusive access to the native Kafka handle, unless the handle
    # was closed, also by another thread while this one waited for the access
    # @param block [Proc] block to execute with the native handle
    # @yield [FFI::Pointer] the inner native Kafka handle
    # @return [Object, nil] the result of the block or nil when the handle is closed
    def synchronize_unless_closed(&block)
      exclusively { with_inner(&block) unless @inner.nil? }
    end

    # Returns a finalizer proc for closing this native Kafka handle
    # @return [Proc] finalizer proc
    def finalizer
      ->(_) { close }
    end

    # Returns whether this native Kafka handle is closed or closing
    #
    # A handle inherited across `fork` is reported as closed in the child: it belongs to another
    # process whose threads back the native client, so it is not usable here and must not be
    # destroyed here (see the `@creator_pid` note in `#initialize`). This makes every `#close`
    # path - including the GC finalizers that run during a child's exit - skip the native teardown
    # for inherited handles, which is what would otherwise segfault the child.
    #
    # @return [Boolean] true if closed or closing
    def closed?
      @closing || @inner.nil? || @creator_pid != Process.pid
    end

    # Enable IO event notifications on the main queue
    # Librdkafka will write to your FD when the queue transitions from empty to non-empty
    #
    # @param fd [Integer] your file descriptor (from IO.pipe or eventfd)
    # @param payload [String] data to write to fd when queue has data (default: "\x01")
    # @return [nil]
    # @raise [ClosedInnerError] when the handle is closed
    # @raise [RuntimeError] when background polling thread is active
    #
    # @example
    #   # Create your own signaling FD
    #   signal_r, signal_w = IO.pipe
    #   native_kafka.enable_main_queue_io_events(signal_w.fileno)
    #
    #   # Monitor it with select
    #   readable, = IO.select([signal_r], nil, nil, timeout)
    #   if readable
    #     consumer.poll(0)  # Get messages
    #   end
    # @note This method is incompatible with background polling threads.
    #   If background polling is enabled, use manual polling instead (e.g., consumer.poll)
    def enable_main_queue_io_events(fd, payload = "\x01")
      if @run_polling_thread
        raise "Cannot enable IO events while background polling thread is active. " \
          "Either disable background polling by setting run_polling_thread: false, " \
          "or use manual polling with consumer.poll() instead of the FD API."
      end

      with_inner do |inner|
        queue_ptr = Bindings.rd_kafka_queue_get_main(inner)
        Bindings.rd_kafka_queue_io_event_enable(queue_ptr, fd, payload, payload.bytesize)
        Bindings.rd_kafka_queue_destroy(queue_ptr)
      end
    end

    # Enable IO event notifications on the background queue
    # Librdkafka will write to your FD when the background queue transitions from empty to non-empty
    #
    # @param fd [Integer] your file descriptor (from IO.pipe or eventfd)
    # @param payload [String] data to write to fd when queue has data (default: "\x01")
    # @return [nil]
    # @raise [ClosedInnerError] when the handle is closed
    # @raise [RuntimeError] when background polling thread is active
    # @note This method is incompatible with background polling threads.
    #   If background polling is enabled, use manual polling instead (e.g., consumer.poll)
    def enable_background_queue_io_events(fd, payload = "\x01")
      if @run_polling_thread
        raise "Cannot enable IO events while background polling thread is active. " \
          "Either disable background polling by setting run_polling_thread: false, " \
          "or use manual polling with consumer.poll() instead of the FD API."
      end

      with_inner do |inner|
        queue_ptr = Bindings.rd_kafka_queue_get_background(inner)
        Bindings.rd_kafka_queue_io_event_enable(queue_ptr, fd, payload, payload.bytesize)
        Bindings.rd_kafka_queue_destroy(queue_ptr)
      end
    end

    # Closes the native Kafka handle and cleans up resources
    # @param object_id [Integer, nil] optional object ID (unused, for finalizer compatibility)
    # @yield optional block to execute before destroying the handle
    # @return [nil]
    def close(object_id = nil, &block)
      return if closed?

      # A GC finalizer can run inside a signal trap handler, where every mutex raises
      # `ThreadError` and this teardown would stop with the native client still open
      return self.class.outside_trap { close(&block) } if self.class.trap_context?

      # Indicate to the outside world that we are closing
      @closing = true

      # The polling thread is joined without exclusive access: its callbacks (delivery reports, the
      # oauthbearer token refresh) may use `#with_inner`, which waits while `#exclusively` runs, so
      # joining inside it would never return
      if @polling_thread
        # Indicate to polling thread that we're closing
        @polling_thread[:closing] = true

        # Wait for the polling thread to finish up, this can be aborted in practice if this
        # code runs from a finalizer.
        @polling_thread.join
      end

      exclusively do
        # Another thread closed the handle while this one waited for the access
        return if @inner.nil?

        # Operations that ran while the polling thread was joined may have queued more events.
        # Their callbacks run here, in the thread that holds exclusive access, so `#with_inner`
        # does not wait.
        if @polling_thread
          Rdkafka::Bindings.rd_kafka_poll(@inner, @timeout_ms) while Rdkafka::Bindings.rd_kafka_outq_len(@inner) > 0
        end

        # Destroy the client after locking both mutexes
        @poll_mutex.lock

        yield if block_given?

        inner = @inner
        # Cleared before the destroy: it runs without the GVL, so an interrupt can be delivered
        # when it returns, and a cleared handle is never used once destroyed
        @inner = nil
        Rdkafka::Bindings.rd_kafka_destroy(inner)
        @opaque = nil
        @poll_mutex.unlock
        @poll_mutex = nil
      end
    end

    private

    # Executes a block while holding `@access_mutex`, once all operations in progress are done
    # @yield block to execute with exclusive access
    # @return [Object] the result of the block
    def exclusively
      @access_mutex.synchronize do
        @operations_done.wait(@access_mutex) while @synchronizing
        @synchronizing = true

        begin
          # Wait for any commands using the inner to finish
          # This can take a while on blocking operations like polling but is essential not to
          # proceed with certain types of operations like resources destruction as it can cause the
          # process to hang or crash
          @operations_done.wait(@access_mutex) until @operations_in_progress.zero?

          yield
        ensure
          @synchronizing = false
          @operations_done.broadcast
        end
      end
    end

    # Finishes the release of `#with_inner` when a signal trap handler raised during it
    #
    # A trap handler still runs (and can raise) under the mask, so the `ensure` calls this method
    # again until the release is done, then the error propagates.
    #
    # @param owned [Boolean] whether the caller already holds `@access_mutex`
    # @param counted [Boolean] whether the counter still has to be decremented
    def release_operation(owned, counted)
      released = false

      Thread.handle_interrupt(DEFER_INTERRUPTS) do
        if owned
          if counted
            @operations_in_progress -= 1
            counted = false
          end
        else
          # Not `lock` / `unlock`: a raise in a trap handler would leave the lock held
          @access_mutex.synchronize do
            if counted
              @operations_in_progress -= 1
              counted = false
            end

            @operations_done.broadcast if @synchronizing && @operations_in_progress.zero?
          end
        end

        released = true
      end
    ensure
      release_operation(owned, counted) unless released
    end
  end
end
