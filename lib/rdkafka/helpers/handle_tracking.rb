# frozen_string_literal: true

module Rdkafka
  module Helpers
    # Tracks the handles of the operations a client started, so its `#close` can fail the ones
    # still unresolved. Includers must call `#setup_handle_tracking` in their initializer and
    # `#fail_unresolved_handles` once their native client is destroyed.
    module HandleTracking
      # Minimum number of tracked handles at which the resolved ones are pruned
      HANDLES_PRUNE_MIN = 64

      private_constant :HANDLES_PRUNE_MIN

      class << self
        # Fails with `destroy` the handles that are still unresolved once the native client is
        # destroyed. librdkafka drops the result of a request that is in flight at destroy, so
        # without this `#wait` on such a handle never returns. Takes the tracking state instead of
        # the client, so the GC finalizers of the includers can call it.
        #
        # @private
        # @param handles [Array<AbstractHandle>] tracked handles of the client
        # @param handles_mutex [Mutex] lock guarding `handles`
        def fail_unresolved(handles, handles_mutex)
          handles = handles_mutex.synchronize { handles.slice!(0..) }

          handles.each do |handle|
            next unless handle.class.remove(handle.to_ptr.address)

            handle[:response] = Rdkafka::Bindings::RD_KAFKA_RESP_ERR__DESTROY
            handle.unlock
          end
        rescue ThreadError
          # A `close` called from a signal trap handler reaches this in a trap context, where no
          # mutex can be taken but a thread can be started
          Thread.new { fail_unresolved(handles, handles_mutex) }

          nil
        end
      end

      private

      # Sets up the tracking state
      def setup_handle_tracking
        # Handles of the operations started by this client, failed on close when still unresolved
        @handles = []
        @handles_mutex = Mutex.new
        # Size of `@handles` at which resolved handles are pruned, doubled from the live ones after
        # each prune, so starting an operation stays O(1) amortized
        @handles_prune_at = HANDLES_PRUNE_MIN
      end

      # Registers the handle, so the background event callback can resolve it, and tracks it, so
      # `#close` can fail it
      #
      # @param handle [AbstractHandle] handle of the started operation
      def register_handle(handle)
        handle.class.register(handle)

        @handles_mutex.synchronize do
          if @handles.size >= @handles_prune_at
            @handles.select! { |tracked| AbstractHandle.registered?(tracked) }
            @handles_prune_at = [@handles.size * 2, HANDLES_PRUNE_MIN].max
          end

          @handles << handle
        end
      end

      # Fails with `destroy` the handles that are still unresolved once the native client is
      # destroyed
      def fail_unresolved_handles
        HandleTracking.fail_unresolved(@handles, @handles_mutex)
      end
    end
  end
end
