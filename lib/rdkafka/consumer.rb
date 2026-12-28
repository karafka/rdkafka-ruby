# frozen_string_literal: true

module Rdkafka
  # A consumer of Kafka messages. It uses the high-level consumer approach where the Kafka
  # brokers automatically assign partitions and load balance partitions over consumers that
  # have the same `:"group.id"` set in their configuration.
  #
  # To create a consumer set up a {Config} and call {Config#consumer consumer} on that. It is
  # mandatory to set `:"group.id"` in the configuration.
  #
  # Consumer implements `Enumerable`, so you can use `each` to consume messages, or for example
  # `each_slice` to consume batches of messages.
  class Consumer
    include Enumerable
    include Helpers::Time
    include Helpers::OAuth
    include Helpers::Metadata
    include Helpers::ListOffsets
    include Helpers::HandleTracking

    # Reason passed to the error callback when closing the consumer fails
    CLOSE_ERROR_REASON = "Consumer close failed"

    # Frozen result of a batch poll that got no messages
    EMPTY_BATCH = [].freeze

    private_constant :EMPTY_BATCH

    # @private
    # @param native_kafka [NativeKafka] wrapper around the native Kafka consumer handle
    def initialize(native_kafka)
      @native_kafka = native_kafka
      # Single-element holder shared with the GC finalizer so it can destroy the lazily created
      # consumer queue without capturing `self` (capturing the consumer in its own finalizer would
      # pin it and prevent it from ever being collected).
      @consumer_queue_holder = []
      # Set under the native access lock once `rd_kafka_consumer_close` ran
      @consumer_closed = false
      setup_handle_tracking
      # Set lazily, assigned here so that the lazy setters do not add object shapes
      @name = nil
      @isolation_level = nil
      @consumer_queue = nil
      @batch_buffer = nil
      @batch_buffer_size = nil

      # Makes sure the consumer is closed (consumer queue destroyed and native client destroyed)
      # before it gets GCed by Ruby.
      ObjectSpace.define_finalizer(
        self,
        self.class.finalizer(native_kafka, @consumer_queue_holder, @handles, @handles_mutex)
      )
    end

    class << self
      # Builds the GC finalizer for a consumer. It mirrors {#close}: close the consumer, destroy the
      # consumer-queue reference, destroy the native client, then fail the operations still
      # unresolved, so a thread waiting on one of their handles returns. The default
      # `NativeKafka#finalizer` went straight to `rd_kafka_destroy`, leaving the consumer-queue
      # reference (from `rd_kafka_queue_get_consumer`, taken by `poll_batch`) dangling - which can
      # make `rd_kafka_destroy` block inside the finalizer (process hang at GC/shutdown) or leak the
      # handle.
      #
      # @private
      # @param native_kafka [NativeKafka] the wrapped native client
      # @param queue_holder [Array] single-element holder carrying the consumer queue pointer
      #   (or empty)
      # @param handles [Array<AbstractHandle>] tracked handles of the consumer
      # @param handles_mutex [Mutex] lock guarding `handles`
      # @return [Proc] finalizer proc that must not reference the consumer instance
      def finalizer(native_kafka, queue_holder, handles, handles_mutex)
        proc do
          next if native_kafka.closed?

          native_kafka.synchronize do |inner|
            close_response = Rdkafka::Bindings.rd_kafka_consumer_close(inner)

            queue = queue_holder[0]
            Rdkafka::Bindings.rd_kafka_queue_destroy(queue) if queue

            report_close_error(native_kafka, close_response)
          end

          native_kafka.close
          Helpers::HandleTracking.fail_unresolved(handles, handles_mutex)
        end
      end

      # Reports a failed `rd_kafka_consumer_close` (e.g. of a fatally-errored consumer) through
      # {Bindings::ErrorCallback}, the same path as errors emitted by librdkafka, so it reaches
      # {Config.error_callback} in the shape the callback expects (libraries such as karafka-core
      # replace `ErrorCallback`). It runs under the access lock of the close, so a concurrent
      # closer cannot destroy the native client the callback reads the client name from. Close
      # runs during shutdown and from the GC finalizer, so the error is reported, never raised.
      #
      # @private
      # @param native_kafka [NativeKafka] the wrapped native client
      # @param response [Integer] result code of `rd_kafka_consumer_close`
      # @return [nil]
      def report_close_error(native_kafka, response)
        return if response == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR

        native_kafka.with_inner do |inner|
          Rdkafka::Bindings::ErrorCallback.call(inner, response, CLOSE_ERROR_REASON, nil)
        end

        nil
      rescue Exception => err
        Rdkafka::Config.logger.error("Unhandled exception: #{err.class} - #{err.message}")

        nil
      end
    end

    # Starts the native Kafka polling thread and kicks off the init polling
    # @note Not needed to run unless explicit start was disabled
    def start
      @native_kafka.start
    end

    # @return [String] consumer name
    def name
      @name ||= @native_kafka.with_inner do |inner|
        ::Rdkafka::Bindings.rd_kafka_name(inner)
      end
    end

    # Enable IO event notifications for fiber scheduler integration
    # When the consumer queue has messages, librdkafka will write to your FD
    #
    # @param fd [Integer] file descriptor to signal (from IO.pipe or eventfd)
    # @param payload [String] data to write to fd (default: "\x01")
    # @return [nil]
    # @raise [ClosedInnerError] when the consumer is closed
    #
    # @example Using with fiber scheduler
    #   consumer = config.consumer
    #   consumer.subscribe("topic")
    #
    #   # Create notification FD
    #   signal_r, signal_w = IO.pipe
    #
    #   # Enable librdkafka to signal when messages arrive
    #   consumer.enable_queue_io_events(signal_w.fileno)
    #
    #   # Monitor with select/poll
    #   loop do
    #     readable, = IO.select([signal_r], nil, nil, timeout)
    #     if readable
    #       signal_r.read_nonblock(1024) rescue nil  # Drain signal
    #       while msg = consumer.poll(0)
    #         process(msg)
    #       end
    #     end
    #   end
    def enable_queue_io_events(fd, payload = "\x01")
      @native_kafka.enable_main_queue_io_events(fd, payload)
    end

    # Enable IO event notifications for background events
    # @param fd [Integer] file descriptor to signal (from IO.pipe or eventfd)
    # @param payload [String] data to write to fd (default: "\x01")
    # @return [nil]
    # @raise [ClosedInnerError] when the consumer is closed
    def enable_background_queue_io_events(fd, payload = "\x01")
      @native_kafka.enable_background_queue_io_events(fd, payload)
    end

    # Polls for events in a non-blocking loop, yielding the count after each iteration.
    #
    # This method processes events (stats, errors, etc.) in a single GVL session,
    # which is more efficient than repeated individual polls. It uses non-blocking polls
    # internally (no GVL release between polls).
    #
    # Yields the count of events processed after each poll iteration, allowing the caller
    # to implement timeout or other termination logic by returning `:stop`.
    #
    # @yield [count] Called after each poll iteration
    # @yieldparam count [Integer] Number of events processed in this iteration
    # @yieldreturn [Symbol, Object] Return `:stop` to break the loop, any other value continues
    # @return [nil]
    # @raise [Rdkafka::ClosedConsumerError] if called on a closed consumer
    #
    # @example Drain all pending events
    #   consumer.events_poll_nb_each { |_count| }
    #
    # @example With timeout control
    #   deadline = monotonic_now + timeout_ms
    #   consumer.events_poll_nb_each do |_count|
    #     :stop if monotonic_now >= deadline
    #   end
    # @note This method runs inside `with_inner` and does not hold a lock while it loops.
    #   Other operations on the same client run concurrently. `close` waits until this
    #   method returns.
    # @note This method is thread-safe as it uses @native_kafka.with_inner synchronization
    # @note Do NOT use this if `consumer_poll_set` was set to `true`
    # @note Do not wrap this loop in `Timeout.timeout` and do not interrupt the calling thread
    #   with `Thread#raise`: the interrupt cannot end a native poll early - it is delivered
    #   inside a callback served during the call, or only as the call returns. Return `:stop`
    #   from the block to bound the loop instead.
    def events_poll_nb_each
      closed_consumer_check(__method__)

      @native_kafka.with_inner do |inner|
        loop do
          count = Rdkafka::Bindings.rd_kafka_poll_nb(inner, 0)
          break if count.zero?
          break if yield(count) == :stop
        end
      end
    end

    # Polls for messages in a non-blocking loop, yielding each message to the caller.
    #
    # This method processes messages in a single GVL session until the queue is empty
    # or the caller returns `:stop`. It handles the message pointer lifecycle internally,
    # ensuring proper cleanup via `rd_kafka_message_destroy`.
    #
    # @yield [message] Called for each message received
    # @yieldparam message [Consumer::Message] The received message
    # @yieldreturn [Symbol, Object] Return `:stop` to break the loop, any other value continues
    # @return [nil]
    # @raise [Rdkafka::ClosedConsumerError] if called on a closed consumer
    # @raise [Rdkafka::RdkafkaError] if a Kafka error occurs while polling
    #
    # @example Process messages until queue is empty
    #   consumer.poll_nb_each do |message|
    #     process(message)
    #   end
    #
    # @example Process with early termination
    #   count = 0
    #   consumer.poll_nb_each do |message|
    #     process(message)
    #     count += 1
    #     :stop if count >= 10
    #   end
    # @note This method uses `rd_kafka_consumer_poll` to fetch messages, unlike
    #   `events_poll_nb_each` which uses `rd_kafka_poll` for event callbacks (delivery reports,
    #   statistics, etc.). For consumers, use this method to receive messages and
    #   `events_poll_nb_each` for processing background events.
    # @note This method runs inside `with_inner` and does not hold a lock while it loops.
    #   Other operations on the same client run concurrently. `close` waits until this
    #   method returns.
    # @note Timeout/max_messages logic should be implemented by the caller
    # @note Do not wrap this loop in `Timeout.timeout` and do not interrupt the polling thread
    #   with `Thread#raise`: the interrupt cannot end a native poll early - it is raised only
    #   once a poll returns, or is lost inside a callback served during it. Raised before the
    #   message pointer is stored, it can lose the message and leave it never destroyed, and
    #   `#close` can then wait for it forever. Return `:stop` from the block to bound the loop
    #   instead.
    def poll_nb_each
      closed_consumer_check(__method__)

      @native_kafka.with_inner do |inner|
        loop do
          message_ptr = Rdkafka::Bindings.rd_kafka_consumer_poll_nb(inner, 0)
          break if message_ptr.null?

          begin
            native_message = Rdkafka::Bindings::Message.new(message_ptr)

            if native_message[:err] != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
              raise Rdkafka::RdkafkaError.new(native_message[:err])
            end

            result = yield Consumer::Message.new(native_message)
            break if result == :stop
          ensure
            Rdkafka::Bindings.rd_kafka_message_destroy(message_ptr)
          end
        end
      end
    end

    # Close this consumer
    # @return [nil]
    def close
      return if closed?
      ObjectSpace.undefine_finalizer(self)

      # The handle stays open until `NativeKafka#close`, so a late or retried closer can get here
      # after the native consumer was already closed
      @native_kafka.synchronize_unless_closed do |inner|
        next if @consumer_closed

        close_response = Rdkafka::Bindings.rd_kafka_consumer_close(inner)

        if @consumer_queue
          Rdkafka::Bindings.rd_kafka_queue_destroy(@consumer_queue)
          @consumer_queue = nil
          @consumer_queue_holder[0] = nil
        end

        @consumer_closed = true

        self.class.report_close_error(@native_kafka, close_response)
      end

      @native_kafka.close
      fail_unresolved_handles
      nil
    end

    # Whether this consumer has closed
    def closed?
      @native_kafka.closed?
    end

    # Subscribes to one or more topics letting Kafka handle partition assignments.
    #
    # @param topics [Array<String>] One or more topic names
    # @return [nil]
    # @raise [RdkafkaError] When subscribing fails
    def subscribe(*topics)
      closed_consumer_check(__method__)

      # Create topic partition list with topics and no partition set
      tpl = Rdkafka::Bindings.rd_kafka_topic_partition_list_new(topics.length)

      topics.each do |topic|
        Rdkafka::Bindings.rd_kafka_topic_partition_list_add(tpl, topic, Rdkafka::Bindings::RD_KAFKA_PARTITION_UA)
      end

      # Subscribe to topic partition list and check this was successful
      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_subscribe(inner, tpl)
      end
      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response, "Error subscribing to '#{topics.join(", ")}'")
      end
    ensure
      Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl) unless tpl.nil?
    end

    # Unsubscribe from all subscribed topics.
    #
    # @return [nil]
    # @raise [RdkafkaError] When unsubscribing fails
    def unsubscribe
      closed_consumer_check(__method__)

      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_unsubscribe(inner)
      end
      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end
    end

    # Pause producing or consumption for the provided list of partitions
    #
    # @param list [TopicPartitionList] The topic with partitions to pause
    # @return [nil]
    # @raise [RdkafkaTopicPartitionListError] When pausing subscription fails.
    def pause(list)
      closed_consumer_check(__method__)

      unless list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be a TopicPartitionList")
      end

      tpl = list.to_native_tpl

      begin
        response = @native_kafka.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_pause_partitions(inner, tpl)
        end

        if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          list = TopicPartitionList.from_native_tpl(tpl)
          raise Rdkafka::RdkafkaTopicPartitionListError.new(response, list, "Error pausing '#{list.to_h}'")
        end
      ensure
        Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl)
      end
    end

    # Resumes producing consumption for the provided list of partitions
    #
    # @param list [TopicPartitionList] The topic with partitions to pause
    # @return [nil]
    # @raise [RdkafkaError] When resume subscription fails.
    def resume(list)
      closed_consumer_check(__method__)

      unless list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be a TopicPartitionList")
      end

      tpl = list.to_native_tpl

      begin
        response = @native_kafka.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_resume_partitions(inner, tpl)
        end
        if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise Rdkafka::RdkafkaError.new(response, "Error resume '#{list.to_h}'")
        end
      ensure
        Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl)
      end
    end

    # Returns the current subscription to topics and partitions
    #
    # @return [TopicPartitionList]
    # @raise [RdkafkaError] When getting the subscription fails.
    def subscription
      closed_consumer_check(__method__)

      ptr = FFI::MemoryPointer.new(:pointer)
      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_subscription(inner, ptr)
      end

      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end

      native = ptr.read_pointer

      begin
        Rdkafka::Consumer::TopicPartitionList.from_native_tpl(native)
      ensure
        Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(native)
      end
    end

    # Atomic assignment of partitions to consume
    #
    # @param list [TopicPartitionList] The topic with partitions to assign
    # @raise [RdkafkaError] When assigning fails
    def assign(list)
      closed_consumer_check(__method__)

      unless list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be a TopicPartitionList")
      end

      tpl = list.to_native_tpl

      begin
        response = @native_kafka.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_assign(inner, tpl)
        end
        if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise Rdkafka::RdkafkaError.new(response, "Error assigning '#{list.to_h}'")
        end
      ensure
        Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl)
      end
    end

    # Returns the current partition assignment.
    #
    # @return [TopicPartitionList]
    # @raise [RdkafkaError] When getting the assignment fails.
    def assignment
      closed_consumer_check(__method__)

      ptr = FFI::MemoryPointer.new(:pointer)
      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_assignment(inner, ptr)
      end
      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end

      tpl = ptr.read_pointer

      if !tpl.null?
        begin
          Rdkafka::Consumer::TopicPartitionList.from_native_tpl(tpl)
        ensure
          Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy tpl
        end
      end
    ensure
      ptr&.free
    end

    # @return [Boolean] true if our current assignment has been lost involuntarily.
    def assignment_lost?
      closed_consumer_check(__method__)

      @native_kafka.with_inner do |inner|
        !Rdkafka::Bindings.rd_kafka_assignment_lost(inner).zero?
      end
    end

    # Return the current committed offset per partition for this consumer group.
    # The offset field of each requested partition will either be set to stored offset or to -1001
    # in case there was no stored offset for that partition.
    #
    # @param list [TopicPartitionList, nil] The topic with partitions to get the offsets for or nil
    #   to use the current subscription.
    # @param timeout_ms [Integer] The timeout for fetching this information.
    # @return [TopicPartitionList]
    # @raise [RdkafkaError] When getting the committed positions fails.
    def committed(list = nil, timeout_ms = Defaults::CONSUMER_COMMITTED_TIMEOUT_MS)
      closed_consumer_check(__method__)

      if list.nil?
        list = assignment
      elsif !list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be nil or a TopicPartitionList")
      end

      tpl = list.to_native_tpl

      begin
        response = @native_kafka.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_committed(inner, tpl, timeout_ms)
        end
        if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise Rdkafka::RdkafkaError.new(response)
        end
        TopicPartitionList.from_native_tpl(tpl)
      ensure
        Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl)
      end
    end

    # Return the current positions (offsets) for topics and partitions.
    # The offset field of each requested partition will be set to the offset of the last consumed
    # message + 1, or nil in case there was no previous message.
    #
    # @param list [TopicPartitionList, nil] The topic with partitions to get the offsets for or nil
    #   to use the current subscription.
    #
    # @return [TopicPartitionList]
    #
    # @raise [RdkafkaError] When getting the positions fails.
    def position(list = nil)
      closed_consumer_check(__method__)

      if list.nil?
        list = assignment
      elsif !list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be nil or a TopicPartitionList")
      end

      tpl = list.to_native_tpl

      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_position(inner, tpl)
      end

      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end

      TopicPartitionList.from_native_tpl(tpl)
    ensure
      Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl) if tpl
    end

    # Query broker for low (oldest/beginning) and high (newest/end) offsets for a partition.
    #
    # @param topic_name [String] The topic to query
    # @param partition [Integer] The partition to query
    # @param timeout_ms [Integer] The timeout for querying the broker
    # @return [Integer] The low and high watermark
    # @raise [RdkafkaError] When querying the broker fails.
    def query_watermark_offsets(topic_name, partition, timeout_ms = Defaults::CONSUMER_QUERY_WATERMARK_TIMEOUT_MS)
      closed_consumer_check(__method__)

      low = FFI::MemoryPointer.new(:int64, 1)
      high = FFI::MemoryPointer.new(:int64, 1)

      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_query_watermark_offsets(
          inner,
          topic_name,
          partition,
          low,
          high,
          timeout_ms
        )
      end
      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response, "Error querying watermark offsets for partition #{partition} of #{topic_name}")
      end

      [low.read_array_of_int64(1).first, high.read_array_of_int64(1).first]
    ensure
      low&.free
      high&.free
    end

    # Calculate the consumer lag per partition for the provided topic partition list.
    # You can get a suitable list by calling {committed} or {position} (TODO). It is also
    # possible to create one yourself, in this case you have to provide a list that
    # already contains all the partitions you need the lag for.
    #
    # The end offsets of all requested partitions are fetched in a single batched
    # {#list_offsets} query - librdkafka fans it out to the involved partition leaders
    # internally and concurrently - instead of one blocking {#query_watermark_offsets}
    # broker roundtrip per partition.
    #
    # @param topic_partition_list [TopicPartitionList] The list to calculate lag for.
    # @param watermark_timeout_ms [Integer] The timeout for the batched end-offsets query.
    # @return [Hash{String => Hash{Integer => Integer}}] A hash containing all topics with the lag
    #   per partition
    # @raise [ClosedConsumerError] when the consumer is closed
    # @raise [RdkafkaError] When querying the broker fails.
    def lag(topic_partition_list, watermark_timeout_ms = Defaults::CONSUMER_LAG_TIMEOUT_MS)
      closed_consumer_check(__method__)

      out = {}
      request = {}
      partitions_by_topic = topic_partition_list.to_h

      partitions_by_topic.each do |topic, partitions|
        out[topic] = {}

        partitions.each do |p|
          next if p.offset.nil?

          (request[topic] ||= []) << { partition: p.partition, offset: :latest }
        end
      end

      return out if request.empty?

      report = begin
        # The isolation level is forwarded so the end offsets match what the old per-partition
        # watermark query returned: librdkafka resolves that query with the consumer's configured
        # `isolation.level` (LSO for the default read_committed), while the admin-style batched
        # query would otherwise default to read_uncommitted (true high watermark).
        list_offsets(request, isolation_level: isolation_level)
          .wait(max_wait_timeout_ms: watermark_timeout_ms)
      rescue AbstractHandle::WaitTimeoutError
        # Keep the pre-batching contract: a slow broker surfaced as a timed-out RdkafkaError
        # from the per-partition watermark query, not as a handle wait timeout.
        raise RdkafkaError.new(
          Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT,
          "Error querying watermark offsets of '#{request.keys.join(", ")}'"
        )
      end

      end_offsets = {}
      report.offsets.each do |result|
        (end_offsets[result[:topic]] ||= {})[result[:partition]] = result[:offset]
      end

      partitions_by_topic.each do |topic, partitions|
        partitions.each do |p|
          next if p.offset.nil?

          out[topic][p.partition] = end_offsets.fetch(topic).fetch(p.partition) - p.offset
        end
      end

      out
    end

    # Returns the ClusterId as reported in broker metadata.
    #
    # @param timeout_ms [Integer] timeout in milliseconds to wait for the cluster id
    # @return [String, nil]
    def cluster_id(timeout_ms = Defaults::CONSUMER_CLUSTER_ID_TIMEOUT_MS)
      closed_consumer_check(__method__)
      @native_kafka.with_inner do |inner|
        read_and_free_native_string(inner, Rdkafka::Bindings.rd_kafka_clusterid(inner, timeout_ms))
      end
    end

    # Returns this client's broker-assigned group member id
    #
    # This currently requires the high-level KafkaConsumer
    #
    # @return [String, nil]
    def member_id
      closed_consumer_check(__method__)
      @native_kafka.with_inner do |inner|
        read_and_free_native_string(inner, Rdkafka::Bindings.rd_kafka_memberid(inner))
      end
    end

    # Store offset of a message to be used in the next commit of this consumer
    #
    # When using this `enable.auto.offset.store` should be set to `false` in the config.
    #
    # @param message [Rdkafka::Consumer::Message] The message which offset will be stored
    # @param metadata [String, nil] commit metadata string to store alongside the offset
    # @return [nil]
    # @raise [RdkafkaError] When storing the offset fails
    def store_offset(message, metadata = nil)
      closed_consumer_check(__method__)

      list = TopicPartitionList.new

      # For metadata aware commits we build the partition reference directly to save on
      # objects allocations
      if metadata
        list.add_topic_and_partitions_with_offsets(
          message.topic,
          [
            Consumer::Partition.new(
              message.partition,
              message.offset + 1,
              0,
              metadata
            )
          ]
        )
      else
        list.add_topic_and_partitions_with_offsets(
          message.topic,
          message.partition => message.offset + 1
        )
      end

      tpl = list.to_native_tpl

      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_offsets_store(
          inner,
          tpl
        )
      end

      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end
    ensure
      Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl) if tpl
    end

    # Seek to a particular message. The next poll on the topic/partition will return the
    # message at the given offset.
    #
    # @param message [Rdkafka::Consumer::Message] The message to which to seek
    # @return [nil]
    # @raise [RdkafkaError] When seeking fails
    def seek(message)
      seek_by(message.topic, message.partition, message.offset)
    end

    # Seek to a particular message by providing the topic, partition and offset.
    # The next poll on the topic/partition will return the message at the given offset.
    #
    # @param topic_name [String] The topic in which to seek
    # @param partition [Integer] The partition number to seek
    # @param offset [Integer] The partition offset to seek
    # @return [nil]
    # @raise [RdkafkaError] When seeking fails
    def seek_by(topic_name, partition, offset)
      closed_consumer_check(__method__)

      # rd_kafka_offset_store is one of the few calls that does not support
      # a string as the topic, so create a native topic for it.
      native_topic = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_topic_new(
          inner,
          topic_name,
          nil
        )
      end

      if native_topic.null?
        raise Rdkafka::RdkafkaError.new(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_TOPIC_EXCEPTION)
      end

      response = Rdkafka::Bindings.rd_kafka_seek(
        native_topic,
        partition,
        offset,
        Defaults::CONSUMER_SEEK_TIMEOUT_MS
      )
      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end
    ensure
      if native_topic && !native_topic.null?
        Rdkafka::Bindings.rd_kafka_topic_destroy(native_topic)
      end
    end

    # Lookup offset for the given partitions by timestamp.
    #
    # @param list [TopicPartitionList] The TopicPartitionList with timestamps instead of offsets
    # @param timeout_ms [Integer] timeout in milliseconds for the operation
    # @return [TopicPartitionList]
    # @raise [RdKafkaError] When the OffsetForTimes lookup fails
    def offsets_for_times(list, timeout_ms = Defaults::CONSUMER_OFFSETS_FOR_TIMES_TIMEOUT_MS)
      closed_consumer_check(__method__)

      if !list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be a TopicPartitionList")
      end

      tpl = list.to_native_tpl

      response = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_offsets_for_times(
          inner,
          tpl,
          timeout_ms # timeout
        )
      end

      if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
        raise Rdkafka::RdkafkaError.new(response)
      end

      TopicPartitionList.from_native_tpl(tpl)
    ensure
      Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl) if tpl
    end

    # Manually commit the current offsets of this consumer.
    #
    # To use this set `enable.auto.commit`to `false` to disable automatic triggering of commits.
    #
    # If `enable.auto.offset.store` is set to `true` the offset of the last consumed
    # message for every partition is used. If set to `false` you can use {store_offset} to
    # indicate when a message has been fully processed.
    #
    # @param list [TopicPartitionList,nil] The topic with partitions to commit
    # @param async [Boolean] Whether to commit async or wait for the commit to finish
    # @return [nil]
    # @raise [RdkafkaError] When committing fails
    def commit(list = nil, async = false)
      closed_consumer_check(__method__)

      if !list.nil? && !list.is_a?(TopicPartitionList)
        raise TypeError.new("list has to be nil or a TopicPartitionList")
      end

      tpl = list&.to_native_tpl

      begin
        response = @native_kafka.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_commit(inner, tpl, async)
        end
        if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise Rdkafka::RdkafkaError.new(response)
        end
      ensure
        Rdkafka::Bindings.rd_kafka_topic_partition_list_destroy(tpl) if tpl
      end
    end

    # Poll for the next message on one of the subscribed topics
    #
    # @param timeout_ms [Integer] Timeout of this poll
    # @return [Message, nil] A message or nil if there was no new message within the timeout
    # @raise [RdkafkaError] When polling fails
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the polling thread
    #   with `Thread#raise`: the interrupt cannot end the native poll early - it is raised only
    #   once the call returns, or is lost inside a callback served during it. Raised before the
    #   message is stored, it can lose the message and leave it never destroyed, and `#close`
    #   can then wait for it forever. Use `timeout_ms` to bound the wait instead.
    def poll(timeout_ms)
      closed_consumer_check(__method__)

      message_ptr = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_consumer_poll(inner, timeout_ms)
      end
      if message_ptr.null?
        nil
      else
        # Create struct wrapper
        native_message = Rdkafka::Bindings::Message.new(message_ptr)
        # Raise error if needed
        if native_message[:err] != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise Rdkafka::RdkafkaError.new(native_message[:err])
        end
        # Create a message to pass out
        Rdkafka::Consumer::Message.new(native_message)
      end
    ensure
      # Clean up rdkafka message if there is one
      if message_ptr && !message_ptr.null?
        Rdkafka::Bindings.rd_kafka_message_destroy(message_ptr)
      end
    end

    # Poll for the next message without releasing the GVL (Global VM Lock).
    #
    # This is more efficient than regular polling for non-blocking poll(0) calls,
    # particularly useful in fiber scheduler contexts where GVL release/reacquire
    # overhead is wasteful since we don't expect to wait.
    #
    # @param timeout_ms [Integer] Timeout of this poll (default: 0 for non-blocking)
    # @return [Message, nil] A message or nil if there was no new message within the timeout
    # @raise [RdkafkaError] When polling fails
    #
    # @example Using with fiber scheduler
    #   # After receiving IO notification that messages are available
    #   while msg = consumer.poll_nb
    #     process(msg)
    #   end
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the polling thread
    #   with `Thread#raise`: the interrupt cannot end the native poll early - it is raised only
    #   once the call returns, or is lost inside a callback served during it. Raised before the
    #   message is stored, it can lose the message and leave it never destroyed, and `#close`
    #   can then wait for it forever. Use `timeout_ms` to bound the wait instead.
    def poll_nb(timeout_ms = 0)
      closed_consumer_check(__method__)

      message_ptr = @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_consumer_poll_nb(inner, timeout_ms)
      end

      if message_ptr.null?
        nil
      else
        # Create struct wrapper
        native_message = Rdkafka::Bindings::Message.new(message_ptr)
        # Raise error if needed
        if native_message[:err] != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise Rdkafka::RdkafkaError.new(native_message[:err])
        end
        # Create a message to pass out
        Rdkafka::Consumer::Message.new(native_message)
      end
    ensure
      # Clean up rdkafka message if there is one
      if message_ptr && !message_ptr.null?
        Rdkafka::Bindings.rd_kafka_message_destroy(message_ptr)
      end
    end

    # Polls the main rdkafka queue (not the consumer one). Do **NOT** use it if `consumer_poll_set`
    #   was set to `true`.
    #
    # Events will cause application-provided callbacks to be called.
    #
    # Events (in the context of the consumer):
    #   - error callbacks
    #   - stats callbacks
    #   - any other callbacks supported by librdkafka that are not part of the consumer_poll, that
    #     would have a callback configured and activated.
    #
    # This method needs to be called at regular intervals to serve any queued callbacks waiting to
    # be called. When in use, does **NOT** replace `#poll` but needs to run complementary with it.
    #
    # @param timeout_ms [Integer] poll timeout. If set to 0 will run async, when set to -1 will
    #   block until any events available.
    #
    # @note This method technically should be called `#poll` and the current `#poll` should be
    #   called `#consumer_poll` though we keep the current naming convention to make it backward
    #   compatible.
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the calling thread
    #   with `Thread#raise`: the interrupt cannot end the native call early - it is delivered
    #   inside a callback served during the call, or only as the call returns. Use `timeout_ms`
    #   to bound the wait instead.
    def events_poll(timeout_ms = Defaults::CONSUMER_EVENTS_POLL_TIMEOUT_MS)
      @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_poll(inner, timeout_ms)
      end
    end

    # Polls the main rdkafka queue without releasing the GVL (Global VM Lock).
    #
    # This is more efficient than regular events_poll for non-blocking poll(0) calls,
    # particularly useful in fiber scheduler contexts where GVL release/reacquire
    # overhead is wasteful since we don't expect to wait.
    #
    # @param timeout_ms [Integer] poll timeout (default: 0 for non-blocking)
    # @return [Integer] the number of events served
    #
    # @see #events_poll for more details on when to use this method
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the calling thread
    #   with `Thread#raise`: the interrupt cannot end the native call early - it is delivered
    #   inside a callback served during the call, or only as the call returns. Use `timeout_ms`
    #   to bound the wait instead.
    def events_poll_nb(timeout_ms = 0)
      @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_poll_nb(inner, timeout_ms)
      end
    end

    # Poll for a batch of messages from the consumer queue in a single FFI call.
    #
    # This is more efficient than calling {#poll} in a loop because it crosses the FFI
    # boundary only once to fetch up to `max_items` messages.
    #
    # The timeout controls how long to wait for the **first** message. Once any message
    # is available, librdkafka fills the buffer with whatever is immediately ready and
    # returns without further waiting.
    #
    # Error events (e.g. `:partition_eof`) are returned inline as {RdkafkaError} objects
    # rather than raised, so callers receive the complete batch - both messages and errors -
    # and can decide how to handle each. This is particularly useful when multiple partitions
    # signal EOF simultaneously: all signals appear in the returned array rather than only
    # the first one being raised and the rest silently discarded.
    #
    # @param timeout_ms [Integer] Timeout waiting for the first message (-1 for infinite)
    # @param max_items [Integer] Maximum number of messages to return per call
    # @return [Array<Message, RdkafkaError>] Batch of messages and/or error events in arrival order,
    #   or a frozen empty array when there are none
    # @raise [ClosedConsumerError] When called on a closed consumer
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the polling thread
    #   with `Thread#raise`: the interrupt cannot end the native call early - it is raised only
    #   once the call returns, or is lost inside a callback served during it. Raised before the
    #   batch is stored, it can lose its messages and leave them never destroyed, and `#close`
    #   can then wait for them forever. Use `timeout_ms` to bound the wait instead.
    def poll_batch(timeout_ms, max_items: 100)
      closed_consumer_check(__method__)

      buffer = batch_buffer(max_items)

      count = @native_kafka.with_inner do |_inner|
        Rdkafka::Bindings.rd_kafka_consume_batch_queue(
          consumer_queue,
          timeout_ms,
          buffer,
          max_items
        )
      end

      return EMPTY_BATCH if count <= 0

      results = []
      i = 0
      begin
        while i < count
          ptr = buffer.get_pointer(i * FFI::Pointer.size)
          # Take ownership of this index before processing the pointer: advancing `i` up front means
          # the cleanup loop in the `ensure` below starts past it, so a raise mid-iteration cannot
          # double-free the same message.
          i += 1

          next if ptr.null?

          # One `ensure` around the whole body guarantees `ptr` is destroyed exactly once on every
          # path - the error branch, a successful build, a rescued `RdkafkaError`, or any other
          # exception unwinding through here - so nothing leaks in the window before the build.
          begin
            native_message = Rdkafka::Bindings::Message.new(ptr)

            if native_message[:err] != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
              results << Rdkafka::RdkafkaError.new(native_message[:err])
              next
            end

            begin
              results << Rdkafka::Consumer::Message.new(native_message)
            rescue Rdkafka::RdkafkaError => e
              # A message that fails to build (e.g. a header read error) is surfaced inline as an
              # error event rather than discarding the whole batch - including the messages already
              # built - and raising, which silently lost them once their offsets had been stored.
              results << e
            end
          ensure
            Rdkafka::Bindings.rd_kafka_message_destroy(ptr)
          end
        end
      ensure
        while i < count
          ptr = buffer.get_pointer(i * FFI::Pointer.size)
          Rdkafka::Bindings.rd_kafka_message_destroy(ptr) unless ptr.null?
          i += 1
        end
      end

      results
    end

    # Poll for a batch of messages without releasing the GVL (Global VM Lock).
    #
    # This is more efficient than {#poll_batch} for non-blocking poll(0) calls,
    # particularly useful in fiber scheduler contexts where GVL release/reacquire
    # overhead is wasteful since we don't expect to wait.
    #
    # @param timeout_ms [Integer] Timeout waiting for the first message
    #   (default: 0 for non-blocking)
    # @param max_items [Integer] Maximum number of messages to return per call
    # @return [Array<Message, RdkafkaError>] Batch of messages and/or error events in arrival order,
    #   or a frozen empty array when there are none
    # @raise [ClosedConsumerError] When called on a closed consumer
    # @note Since the GVL is not released, a non-zero timeout_ms will block all Ruby
    #   threads/fibers for the duration. Use {#poll_batch} if you need a blocking wait.
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the polling thread
    #   with `Thread#raise`: the interrupt cannot end the native call early - it is raised only
    #   once the call returns, or is lost inside a callback served during it. Raised before the
    #   batch is stored, it can lose its messages and leave them never destroyed, and `#close`
    #   can then wait for them forever. Use `timeout_ms` to bound the wait instead.
    #
    # Error events are returned inline as {RdkafkaError} objects; see {#poll_batch} for details.
    def poll_batch_nb(timeout_ms = 0, max_items: 100)
      closed_consumer_check(__method__)

      buffer = batch_buffer(max_items)

      count = @native_kafka.with_inner do |_inner|
        Rdkafka::Bindings.rd_kafka_consume_batch_queue_nb(
          consumer_queue,
          timeout_ms,
          buffer,
          max_items
        )
      end

      return EMPTY_BATCH if count <= 0

      results = []
      i = 0
      begin
        while i < count
          ptr = buffer.get_pointer(i * FFI::Pointer.size)
          # Take ownership of this index before processing the pointer: advancing `i` up front means
          # the cleanup loop in the `ensure` below starts past it, so a raise mid-iteration cannot
          # double-free the same message.
          i += 1

          next if ptr.null?

          # One `ensure` around the whole body guarantees `ptr` is destroyed exactly once on every
          # path - the error branch, a successful build, a rescued `RdkafkaError`, or any other
          # exception unwinding through here - so nothing leaks in the window before the build.
          begin
            native_message = Rdkafka::Bindings::Message.new(ptr)

            if native_message[:err] != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
              results << Rdkafka::RdkafkaError.new(native_message[:err])
              next
            end

            begin
              results << Rdkafka::Consumer::Message.new(native_message)
            rescue Rdkafka::RdkafkaError => e
              # A message that fails to build (e.g. a header read error) is surfaced inline as an
              # error event rather than discarding the whole batch - including the messages already
              # built - and raising, which silently lost them once their offsets had been stored.
              results << e
            end
          ensure
            Rdkafka::Bindings.rd_kafka_message_destroy(ptr)
          end
        end
      ensure
        while i < count
          ptr = buffer.get_pointer(i * FFI::Pointer.size)
          Rdkafka::Bindings.rd_kafka_message_destroy(ptr) unless ptr.null?
          i += 1
        end
      end

      results
    end

    # Poll for new messages and yield for each received one. Iteration
    # will end when the consumer is closed.
    #
    # If `enable.partition.eof` is turned on in the config this will raise an error when an eof is
    # reached, so you probably want to disable that when using this method of iteration.
    #
    # @param timeout_ms [Integer] Timeout for each poll iteration
    # @yieldparam message [Message] Received message
    # @return [nil]
    # @raise [RdkafkaError] When polling fails
    def each(timeout_ms: Defaults::CONSUMER_POLL_TIMEOUT_MS)
      loop do
        message = poll(timeout_ms)
        if message
          yield(message)
        elsif closed?
          break
        else
          next
        end
      end
    end

    # @deprecated This method has been removed due to data consistency concerns
    # @param max_items [Integer] unused
    # @param bytes_threshold [Numeric] unused
    # @param timeout_ms [Integer] unused
    # @param yield_on_error [Boolean] unused
    # @param block [Proc] unused block
    # @raise [NotImplementedError] Always raises as this method is no longer supported
    def each_batch(max_items: 100, bytes_threshold: Float::INFINITY, timeout_ms: 250, yield_on_error: false, &block)
      raise NotImplementedError, <<~ERROR
        `each_batch` has been removed due to data consistency concerns.

        This method was removed because it did not properly handle partition reassignments,
        which could lead to processing messages from partitions that were no longer owned
        by this consumer, resulting in duplicate message processing and data inconsistencies.

        Recommended alternatives:

        1. Implement your own batching logic using rebalance callbacks to properly handle
           partition revocations and ensure message processing correctness.

        2. Use a high-level batching library that supports proper partition reassignment
           handling out of the box (such as the Karafka framework).
      ERROR
    end

    # Returns pointer to the consumer group metadata. It is used only in the context of
    # exactly-once-semantics in transactions, this is why it is never remapped to Ruby
    #
    # This API is **not** usable by itself from Ruby
    #
    # @note This pointer **needs** to be removed with `#rd_kafka_consumer_group_metadata_destroy`
    #
    # @private
    def consumer_group_metadata_pointer
      closed_consumer_check(__method__)

      @native_kafka.with_inner do |inner|
        Bindings.rd_kafka_consumer_group_metadata(inner)
      end
    end

    private

    # Checks if the consumer is closed and raises an error if so
    # @param method [Symbol] name of the calling method for error context
    # @raise [ClosedConsumerError] when the consumer is closed
    def closed_consumer_check(method)
      raise Rdkafka::ClosedConsumerError.new(method) if closed?
    end
    alias_method :closed_check, :closed_consumer_check

    # Reads a librdkafka-allocated string and frees the underlying native buffer.
    #
    # librdkafka returns heap-allocated, caller-owned strings from functions like
    # `rd_kafka_clusterid`/`rd_kafka_memberid`. The buffer must be released with
    # `rd_kafka_mem_free`, otherwise it leaks on every call.
    #
    # @param inner [FFI::Pointer] the native client handle used to allocate the string
    # @param ptr [FFI::Pointer] the native string pointer (may be null)
    # @return [String, nil] the copied Ruby string, or nil when the pointer is null
    def read_and_free_native_string(inner, ptr)
      return nil if ptr.null?

      ptr.read_string
    ensure
      Rdkafka::Bindings.rd_kafka_mem_free(inner, ptr) unless ptr.null?
    end

    # Reads this consumer's effective `isolation.level` from the live librdkafka configuration
    # and maps it to the numeric isolation level constant. Memoized: the value cannot change
    # after client creation.
    #
    # @return [Integer] `RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED` or
    #   `RD_KAFKA_ISOLATION_LEVEL_READ_UNCOMMITTED`
    # @raise [Rdkafka::Config::ConfigError] when the property cannot be read
    def isolation_level
      @isolation_level ||= @native_kafka.with_inner do |inner|
        conf = Rdkafka::Bindings.rd_kafka_conf(inner)

        size_ptr = Rdkafka::Bindings::SizePtr.new
        size_ptr[:value] = 64
        value_ptr = FFI::MemoryPointer.new(:char, 64)

        result = Rdkafka::Bindings.rd_kafka_conf_get(conf, "isolation.level", value_ptr, size_ptr)

        if result != :config_ok
          raise Rdkafka::Config::ConfigError.new("Could not read isolation.level: #{result}")
        end

        if value_ptr.read_string == "read_committed"
          Rdkafka::Bindings::RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED
        else
          Rdkafka::Bindings::RD_KAFKA_ISOLATION_LEVEL_READ_UNCOMMITTED
        end
      end
    end

    # Returns the consumer queue pointer, lazily initialized
    # @return [FFI::Pointer] consumer queue handle
    def consumer_queue
      @consumer_queue ||= @native_kafka.with_inner do |inner|
        queue = Rdkafka::Bindings.rd_kafka_queue_get_consumer(inner)
        # Share the pointer with the finalizer so it is destroyed even if the consumer is GC'd
        # without an explicit close.
        @consumer_queue_holder[0] = queue
        queue
      end
    end

    # Returns a reusable FFI buffer for batch polling, growing if needed
    # @param max_items [Integer] minimum buffer capacity
    # @return [FFI::MemoryPointer] pointer buffer
    def batch_buffer(max_items)
      if @batch_buffer.nil? || @batch_buffer_size < max_items
        @batch_buffer = FFI::MemoryPointer.new(:pointer, max_items)
        @batch_buffer_size = max_items
      end
      @batch_buffer
    end
  end
end
