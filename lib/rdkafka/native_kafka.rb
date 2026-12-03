# frozen_string_literal: true

module Rdkafka
  # @private
  # A wrapper around a native kafka that polls and cleanly exits
  class NativeKafka
    # Defers every asynchronous interrupt (`Thread#raise`, `Thread#kill`) for the decrement of the
    # operations in progress counter. Frozen and `compare_by_identity`, so MRI uses it without
    # copying it on every call.
    DEFER_INTERRUPTS = { Object => :never }.compare_by_identity.freeze

    # How long `#exclusively` waits between checks of the fast-path operations counter. It waits for
    # a fast-path operation for as long as that operation takes, because it can be as slow as the
    # native call it wraps: a `poll` with a large timeout, a blocking commit.
    EXCLUSIVE_WAIT_STEP = 0.05

    # How long `#exclusively` waits for the fast-path operations counter before logging that it is
    # still waiting, naming the owner thread and its backtrace. Waiting is not a failure, so it
    # keeps waiting. The log is what makes a count that never drains diagnosable while it waits.
    EXCLUSIVE_WAIT_WARN = 30.0

    private_constant :DEFER_INTERRUPTS, :EXCLUSIVE_WAIT_STEP, :EXCLUSIVE_WAIT_WARN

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
      # Single-owner fast path (see `#with_inner`): the thread that first used this handle from
      # outside `#synchronize`, and how many operations it has in flight. `@owner_operations` is
      # written only by its owner thread and never under a lock: MRI's GVL makes a plain ivar
      # update by a single writer atomic, which is what takes both mutexes and the interrupt
      # deferral off the hot path. `false` disables the fast path, `nil` means not yet claimed.
      # Whoever touches the handle first owns it, so an application that prepares a consumer on one
      # thread and polls it on another keeps paying the full protocol; the usual case of one thread
      # both polling and closing gets the fast path.
      @owner = run_polling_thread ? false : nil
      @owner_operations = 0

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
    #
    # Fast path: when the caller is the thread that owns this handle - the normal case, since a
    # consumer is polled and closed from one thread - there is nothing to coordinate against. The
    # operation is counted in `@owner_operations`, which only the owner writes, so neither
    # `@access_mutex` nor `Thread.handle_interrupt` is needed. `#exclusively` still sees the
    # operation, because it drains that counter too.
    #
    # A `Thread#raise`, `Timeout` or a raising `trap` can still skip the decrement, as it could
    # before the deferral was added: the window is the couple of bytecodes between the increment
    # and the `ensure` being established. It is deliberately left as a count that is too high
    # rather than one that is too low - closing then waits and reports it, whereas a count that is
    # too low would let the handle be destroyed under a live native call. A count left behind by a
    # thread that has since died is dropped, which is the `Thread#kill` during `poll` case the
    # deferral was added for. Rubies without a GVL keep the full protocol, where the deferral is
    # what makes a killed thread's decrement run at all.
    #
    # Ownership is per thread, so every fiber of the owner thread shares the fast path. That is
    # safe because the counter, not the identity check, is what excludes `#exclusively`, and each
    # fiber balances its own increment.
    #
    # @yield [FFI::Pointer] the inner native Kafka handle
    # @return [Object] the result of the block
    # @raise [ClosedInnerError] when the inner handle is nil
    def with_inner
      owner = @owner
      thread = Thread.current

      if thread.equal?(owner)
        # Increment before reading `@synchronizing`, so an `#exclusively` that starts in between
        # either sees this increment or makes this branch see the flag. The other order would let
        # us enter the native call while the handle is being destroyed.
        @owner_operations += 1

        if @synchronizing
          @owner_operations -= 1
        else
          begin
            return @inner.nil? ? raise(ClosedInnerError) : yield(@inner)
          ensure
            @owner_operations -= 1
          end
        end
      elsif owner != false && !@access_mutex.owned?
        # Claim the handle for the first thread to use it from outside `#synchronize`, and again
        # once that thread has died, so a handle that outlives its thread is not stuck on the slow
        # path forever. A nested call already holds `@access_mutex`: claiming there would deadlock
        # (Ruby's mutex is not reentrant) and would let an exclusive operation on an arbitrary
        # thread steal ownership, so nested calls just take the slow path, which handles a held
        # lock.
        @access_mutex.synchronize do
          current = @owner
          next unless claimable?(current)

          # Anything a dead owner left in the counter was skipped by an interrupt, and waiting for
          # it would wait forever
          @owner_operations = 0
          @owner = thread
        end
      end

      slow_with_inner { yield(@inner) }
    end

    # Executes a block with the inner native Kafka handle under the full lock protocol
    #
    # Used by every thread other than the owner, and by the owner while `#exclusively` runs.
    #
    # @yield [FFI::Pointer] the inner native Kafka handle
    # @return [Object] the result of the block
    # @raise [ClosedInnerError] when the inner handle is nil
    def slow_with_inner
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

    # The fast path counts operations in a plain ivar written only by the owner thread, which is
    # only safe under a GVL: it keeps one Ruby thread executing at a time. Without one, use the full
    # mutex protocol, where `Thread.handle_interrupt` is also what makes a killed thread's
    # decrement run.
    unless RUBY_ENGINE == "ruby"
      remove_method(:with_inner)
      alias_method :with_inner, :slow_with_inner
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
    #
    # A GC finalizer can run this from a trap context, where no mutex can be taken and no condition
    # variable can be waited on. There the handle is destroyed only if nothing is using it, because
    # not destroying it is the worse failure: a librdkafka instance that is still running when Ruby
    # exits takes the process down with it. A handle with a background polling thread cannot be
    # released there at all, because stopping that thread means waiting for it, so this covers the
    # handles that have none - a consumer.
    #
    # @param object_id [Integer, nil] optional object ID (unused, for finalizer compatibility)
    # @yield [FFI::Pointer] optional block to execute with the handle before it is destroyed
    # @return [nil]
    def close(object_id = nil, &block)
      return if closed?

      # A GC finalizer can run here from a trap context, where no mutex can be taken and no thread
      # can be waited for. There the handle is destroyed only if nothing is using it.
      unless blocking_allowed?
        teardown_if_idle(&block)

        return nil
      end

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

      exclusively { teardown(&block) }

      nil
    end

    private

    # Whether the calling thread can claim the handle: nothing owns it yet, or the thread that did
    # is gone. `false` means the handle has a background polling thread and is never claimed.
    #
    # @param owner [Thread, false, nil] the current owner
    # @return [Boolean]
    def claimable?(owner)
      owner.nil? || (owner.is_a?(Thread) && !owner.alive?)
    end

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

          # Fast-path operations are counted outside `@access_mutex` and never broadcast, so they
          # are waited on with a short clock instead of on the condition variable. There is no
          # timeout here and there must not be one: a fast-path operation can legitimately take as
          # long as the native call it wraps - a `poll` with a large timeout, a blocking commit -
          # and waiting for an operation in flight is what `#exclusively` has always done. A count
          # left behind by a thread that has since died is the one case that would wait forever,
          # and it is dropped: a dead thread cannot have an operation in flight any more.
          if @owner_operations.positive?
            began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
            reported = false

            while @owner_operations.positive?
              break unless @owner.is_a?(Thread) && @owner.alive?

              @operations_done.wait(@access_mutex, EXCLUSIVE_WAIT_STEP)
              next if reported
              next if Process.clock_gettime(Process::CLOCK_MONOTONIC) - began < EXCLUSIVE_WAIT_WARN

              reported = true
              Rdkafka::Config.logger.warn(
                "waiting to acquire exclusive access to the native handle: #{@owner.inspect} " \
                "has #{@owner_operations} operation(s) in flight. If this never resolves, a " \
                "Thread#raise, Timeout or raising signal trap skipped the decrement of a " \
                "fast-path operation. Owner backtrace: " \
                "#{Array(@owner.backtrace).first(5).join(" | ")}"
              )
            end
          end

          yield
        ensure
          @synchronizing = false
          @operations_done.broadcast
        end
      end
    end

    # Whether the caller can wait for exclusive access
    #
    # A GC finalizer can be run in a trap context, and there `Mutex#synchronize` and
    # `ConditionVariable#wait` raise `ThreadError` instead of blocking. Asking the access mutex is
    # the only way to find out, and it costs one uncontended lock per close.
    #
    # A `ThreadError` is also what a recursive close raises - a caller that holds the access mutex
    # itself. That one is not a trap context and must keep raising, so it is answered before asking.
    #
    # @return [Boolean] whether the caller can block
    def blocking_allowed?
      # Held by this very thread: `#exclusively` raises `ThreadError` here, as it always has, and
      # treating that as a trap context would leave the handle open without telling anyone
      return true if @access_mutex.owned?

      @access_mutex.synchronize { true }
    rescue ThreadError
      false
    end

    # Destroys the handle once the caller holds exclusive access
    # @yield [FFI::Pointer] optional block to execute with the handle before it is destroyed
    # @return [nil]
    def teardown(&block)
      # Another thread closed the handle while this one waited for the access
      return if @inner.nil?

      drain_queue

      # Destroy the client after locking both mutexes
      @poll_mutex.lock
      destroy(&block)
      @poll_mutex.unlock
      @poll_mutex = nil

      nil
    end

    # Runs the callbacks of the events still queued on the handle, with exclusive access held
    #
    # Operations that ran while the polling thread was joined may have queued more events. Their
    # callbacks run here, in the thread that holds exclusive access, so `#with_inner` does not wait.
    #
    # @return [nil]
    def drain_queue
      return unless @polling_thread

      Rdkafka::Bindings.rd_kafka_poll(@inner, @timeout_ms) while Rdkafka::Bindings.rd_kafka_outq_len(@inner) > 0

      nil
    end

    # Destroys the handle without waiting for anything, for a caller that cannot block. It takes
    # both mutexes only when they are free and leaves the handle alone when anything is using it,
    # which leaks it but keeps the process alive, and leaves every flag as it found it so a later
    # close from a thread that can wait still does the whole job.
    #
    # @yield [FFI::Pointer] optional block to execute with the handle before it is destroyed
    # @return [Boolean] whether the handle was destroyed
    def teardown_if_idle(&block)
      return false unless @access_mutex.try_lock

      begin
        return false if @inner.nil? || @synchronizing
        return false if @operations_in_progress.positive?
        # A fast-path operation is counted outside `@access_mutex`, so it is not in
        # `@operations_in_progress` and has to be waited on the same way. Only a count left behind
        # by a thread that has since died can be ignored: an interrupt skipped its decrement, and
        # `#exclusively` does not wait for that one either.
        owner_dead = @owner.is_a?(Thread) && !@owner.alive?
        return false if @owner_operations.positive? && !owner_dead
        # A handle with a background polling thread is not closable here: that thread has to be
        # told to stop and then waited for, and this caller can do neither, so `join(0)` reports it
        # still running and the close is left to a caller that can wait
        return false if @polling_thread && !@polling_thread.join(0)
        return false unless @poll_mutex.try_lock

        @synchronizing = true
        @closing = true

        begin
          drain_queue
          destroy(&block)
        ensure
          @synchronizing = false
          @operations_done.broadcast
          @poll_mutex.unlock
          @poll_mutex = nil
        end

        true
      ensure
        @access_mutex.unlock
      end
    end

    # Destroys the native handle with both mutexes held
    # @yield [FFI::Pointer] optional block to execute with the handle before it is destroyed
    # @return [nil]
    def destroy(&block)
      inner = @inner
      return if inner.nil?

      yield inner if block

      # Cleared before the destroy: it runs without the GVL, so an interrupt can be delivered
      # when it returns, and a cleared handle is never used once destroyed
      @inner = nil
      Rdkafka::Bindings.rd_kafka_destroy(inner)
      @opaque = nil

      nil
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
