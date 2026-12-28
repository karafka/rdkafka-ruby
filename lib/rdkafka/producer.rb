# frozen_string_literal: true

module Rdkafka
  # A producer for Kafka messages. To create a producer set up a {Config} and call
  # {Config#producer producer} on that.
  class Producer
    include Helpers::Time
    include Helpers::OAuth
    include Helpers::Metadata

    # @!visibility private
    @@partition_count_cache = PartitionCountCache.new

    # Global (process wide) partitions cache. We use it to store number of topics partitions,
    # either from the librdkafka statistics (if enabled) or via direct inline calls every now and
    # then. Since the partitions count can only grow and should be same for all consumers and
    # producers, we can use a global cache as long as we ensure that updates only move up.
    #
    # @return [Rdkafka::Producer::PartitionCountCache]
    # @note It is critical to remember, that not all users may have statistics callbacks enabled,
    #   hence we should not make assumption that this cache is always updated from the stats.
    def self.partition_count_cache
      @@partition_count_cache
    end

    # @param partition_count_cache [Rdkafka::Producer::PartitionCountCache]
    def self.partition_count_cache=(partition_count_cache)
      @@partition_count_cache = partition_count_cache
    end

    # @deprecated Use {.partition_count_cache} instead
    # @return [Rdkafka::Producer::PartitionCountCache]
    def self.partitions_count_cache
      warn "DEPRECATION WARNING: Rdkafka::Producer.partitions_count_cache is deprecated. " \
        "Use Rdkafka::Producer.partition_count_cache instead. It will be removed in v1.0.0."
      partition_count_cache
    end

    # @deprecated Use {.partition_count_cache=} instead
    # @param partition_count_cache [Rdkafka::Producer::PartitionCountCache]
    def self.partitions_count_cache=(partition_count_cache)
      warn "DEPRECATION WARNING: Rdkafka::Producer.partitions_count_cache= is deprecated. " \
        "Use Rdkafka::Producer.partition_count_cache= instead. It will be removed in v1.0.0."
      self.partition_count_cache = partition_count_cache
    end

    # Empty hash used as a default
    EMPTY_HASH = {}.freeze

    private_constant :EMPTY_HASH

    # FFI types of the `rd_kafka_producev` varargs are resolved once. A variadic call resolves each
    # type argument it gets on every call, unless it already is an `FFI::Type`

    # `:int` vararg type
    FFI_INT = Rdkafka::Bindings.find_type(:int)
    # `:pointer` vararg type
    FFI_POINTER = Rdkafka::Bindings.find_type(:pointer)
    # `:buffer_in` vararg type
    FFI_BUFFER_IN = Rdkafka::Bindings.find_type(:buffer_in)
    # `:size_t` vararg type
    FFI_SIZE_T = Rdkafka::Bindings.find_type(:size_t)
    # `:int32` vararg type
    FFI_INT32 = Rdkafka::Bindings.find_type(:int32)
    # `:int64` vararg type
    FFI_INT64 = Rdkafka::Bindings.find_type(:int64)
    # `:string` vararg type
    FFI_STRING = Rdkafka::Bindings.find_type(:string)

    private_constant :FFI_INT, :FFI_POINTER, :FFI_BUFFER_IN, :FFI_SIZE_T, :FFI_INT32, :FFI_INT64,
      :FFI_STRING

    # Raised when there was a critical issue when invoking rd_kafka_topic_new
    # This is a temporary solution until https://github.com/karafka/rdkafka-ruby/issues/451 is
    # resolved and this is normalized in all the places
    class TopicHandleCreationError < RuntimeError; end

    # Raised by {#partition_count} when the partition count of a topic could not be fetched.
    # Keeps the code, broker message and instance name of the original error, which is also its
    # `cause`.
    class PartitionCountError < RdkafkaError
      # @return [String] topic whose partition count could not be fetched
      attr_reader :topic_name

      # @param topic_name [String] topic whose partition count could not be fetched
      # @param error [RdkafkaError] the original metadata error
      def initialize(topic_name, error)
        super(
          error.rdkafka_response,
          "Could not fetch the partition count of topic '#{topic_name}', so messages with a " \
            "partition_key for it cannot be partitioned",
          broker_message: error.broker_message,
          instance_name: error.instance_name
        )

        @topic_name = topic_name
      end
    end

    # @private
    # Returns the current delivery callback, by default this is nil.
    #
    # @return [Proc, nil]
    attr_reader :delivery_callback

    # @private
    # Returns the number of arguments accepted by the callback, by default this is nil.
    #
    # @return [Integer, nil]
    attr_reader :delivery_callback_arity

    # @private
    # @param native_kafka [NativeKafka]
    # @param partitioner [String, nil] name of the partitioner we want to use or nil to use
    #   the "consistent_random" default
    def initialize(native_kafka, partitioner)
      @topics_refs_map = EMPTY_HASH
      @topics_configs = EMPTY_HASH
      @topics_mutex = Mutex.new
      @native_kafka = native_kafka
      @partitioner = partitioner || "consistent_random"

      # Makes sure, that native kafka gets closed before it gets GCed by Ruby
      ObjectSpace.define_finalizer(self, native_kafka.finalizer)
    end

    # Sets alternative set of configuration details that can be set per topic
    #
    # @param topic_name [String] The topic name
    # @param config [Hash] config we want to use per topic basis
    # @param config_hash [Integer] hash of the config. We expect it here instead of computing it,
    #   because it is already computed during the retrieval attempt in the `#produce` flow.
    # @note It is not allowed to re-set the same topic config twice because of the underlying
    #   librdkafka caching
    def set_topic_config(topic_name, config, config_hash)
      # `with_inner` only counts this as an operation in progress; it takes no lock. Concurrent
      # first produces to the same topic are serialized by @topics_mutex, so librdkafka gets one
      # `rd_kafka_topic_new` per topic and config.
      @native_kafka.with_inner do |inner|
        @topics_mutex.synchronize do
          return if @topics_refs_map.dig(topic_name, config_hash)

          store_topic_handle(
            topic_name,
            config,
            config_hash,
            create_topic_handle(inner, topic_name, config)
          )
        end
      end
    end

    # Starts the native Kafka polling thread and kicks off the init polling
    # @note Not needed to run unless explicit start was disabled
    def start
      @native_kafka.start
    end

    # @return [String] producer name
    def name
      @name ||= @native_kafka.with_inner do |inner|
        ::Rdkafka::Bindings.rd_kafka_name(inner)
      end
    end

    # Enable IO event notifications for fiber scheduler integration
    # When delivery confirmations arrive, librdkafka will write to your FD
    #
    # @param fd [Integer] file descriptor to signal (from IO.pipe or eventfd)
    # @param payload [String] data to write to fd (default: "\x01")
    # @return [nil]
    # @raise [ClosedInnerError] when the producer is closed
    def enable_queue_io_events(fd, payload = "\x01")
      @native_kafka.enable_main_queue_io_events(fd, payload)
    end

    # Enable IO event notifications for background events
    # @param fd [Integer] file descriptor to signal (from IO.pipe or eventfd)
    # @param payload [String] data to write to fd (default: "\x01")
    # @return [nil]
    # @raise [ClosedInnerError] when the producer is closed
    def enable_background_queue_io_events(fd, payload = "\x01")
      @native_kafka.enable_background_queue_io_events(fd, payload)
    end

    # Set a callback that will be called every time a message is successfully produced.
    # The callback is called with a {DeliveryReport} and {DeliveryHandle}
    #
    # @param callback [Proc, #call] callable object to handle delivery reports
    # @return [nil]
    def delivery_callback=(callback)
      raise TypeError.new("Callback has to be callable") unless callback.respond_to?(:call)
      @delivery_callback = callback
      @delivery_callback_arity = arity(callback)
    end

    # Close this producer and wait for the internal poll queue to empty.
    def close
      return if closed?
      ObjectSpace.undefine_finalizer(self)

      @native_kafka.close do
        # We need to remove the topics references objects before we destroy the producer,
        # otherwise they would leak out
        @topics_mutex.synchronize do
          @topics_refs_map.each_value do |refs|
            refs.each_value do |ref|
              Rdkafka::Bindings.rd_kafka_topic_destroy(ref)
            end
          end

          @topics_refs_map = EMPTY_HASH
        end
      end
    end

    # Whether this producer has closed
    def closed?
      @native_kafka.closed?
    end

    # Wait until all outstanding producer requests are completed, with the given timeout
    # in seconds. Call this before closing a producer to ensure delivery of all messages.
    #
    # @param timeout_ms [Integer] how long should we wait for flush of all messages
    # @return [Boolean] true if no more data and all was flushed, false in case there are still
    #   outgoing messages after the timeout
    #
    # @note We raise an exception for other errors because based on the librdkafka docs, there
    #   should be no other errors.
    #
    # @note For `timed_out` we do not raise an error to keep it backwards compatible
    # @note Do not wrap this call in `Timeout.timeout` and do not interrupt the calling thread
    #   with `Thread#raise`: the interrupt cannot end the native flush early - it is delivered
    #   inside a callback served during the call, or as the call returns, discarding the flush
    #   result. Use `timeout_ms` to bound the wait instead.
    def flush(timeout_ms = Defaults::PRODUCER_FLUSH_TIMEOUT_MS)
      closed_producer_check(__method__)

      code = nil

      @native_kafka.with_inner do |inner|
        code = Rdkafka::Bindings.rd_kafka_flush(inner, timeout_ms)
      end

      # Early skip not to build the error message
      return true if code.zero?

      error = Rdkafka::RdkafkaError.new(code)

      return false if error.code == :timed_out

      raise(error)
    end

    # Purges the outgoing queue and releases all resources.
    #
    # Useful when closing the producer with outgoing messages to unstable clusters or when for
    # any other reasons waiting cannot go on anymore. This purges both the queue and all the
    # inflight requests + updates the delivery handles statuses so they can be materialized into
    # `purge_queue` errors.
    def purge
      closed_producer_check(__method__)

      code = nil

      @native_kafka.with_inner do |inner|
        code = Bindings.rd_kafka_purge(
          inner,
          Bindings::RD_KAFKA_PURGE_F_QUEUE | Bindings::RD_KAFKA_PURGE_F_INFLIGHT
        )
      end

      code.zero? || raise(Rdkafka::RdkafkaError.new(code))

      # Wait for the purge to affect everything
      sleep(Defaults::PRODUCER_PURGE_SLEEP_INTERVAL_MS / 1000.0) until flush(Defaults::PRODUCER_PURGE_FLUSH_TIMEOUT_MS)

      true
    end

    # Returns the number of messages and requests waiting to be sent to the broker as well as
    # delivery reports queued for the application.
    #
    # This provides visibility into the producer's internal queue depth, useful for:
    # - Monitoring producer backpressure
    # - Implementing custom flow control
    # - Debugging message delivery issues
    # - Graceful shutdown logic (wait until queue is empty)
    #
    # @return [Integer] the number of messages in the queue
    # @raise [Rdkafka::ClosedProducerError] if called on a closed producer
    #
    # @example
    #   producer.queue_size #=> 42
    # @note This method is thread-safe as it uses the @native_kafka.with_inner synchronization
    def queue_size
      closed_producer_check(__method__)

      @native_kafka.with_inner do |inner|
        Rdkafka::Bindings.rd_kafka_outq_len(inner)
      end
    end

    alias_method :queue_length, :queue_size

    # Polls for events in a non-blocking loop, yielding the count after each iteration.
    #
    # This method processes delivery callbacks in a single GVL session, which is more
    # efficient than repeated individual polls. It uses non-blocking polls internally
    # (no GVL release between polls).
    #
    # Yields the count of events processed after each poll iteration, allowing the caller
    # to implement timeout or other termination logic by returning `:stop`.
    #
    # @yield [count] Called after each poll iteration
    # @yieldparam count [Integer] Number of events processed in this iteration
    # @yieldreturn [Symbol, Object] Return `:stop` to break the loop, any other value continues
    # @return [nil]
    # @raise [Rdkafka::ClosedProducerError] if called on a closed producer
    #
    # @example Drain all pending callbacks
    #   producer.events_poll_nb_each { |_count| }
    #
    # @example With timeout control
    #   deadline = monotonic_now + timeout_ms
    #   producer.events_poll_nb_each do |_count|
    #     :stop if monotonic_now >= deadline
    #   end
    # @note This method runs inside `with_inner` and does not hold a lock while it loops.
    #   Other operations on the same client run concurrently. `close` waits until this
    #   method returns.
    # @note This method is thread-safe as it uses @native_kafka.with_inner synchronization
    # @note Do not wrap this loop in `Timeout.timeout` and do not interrupt the calling thread
    #   with `Thread#raise`: the interrupt cannot end a native poll early - it is delivered
    #   inside a callback served during the call, or only as the call returns. Return `:stop`
    #   from the block to bound the loop instead.
    def events_poll_nb_each
      closed_producer_check(__method__)

      @native_kafka.with_inner do |inner|
        loop do
          count = Rdkafka::Bindings.rd_kafka_poll_nb(inner, 0)
          break if count.zero?
          break if yield(count) == :stop
        end
      end
    end

    # Partition count for a given topic.
    #
    # @param topic_name [String] The topic name.
    # @return [Integer] partition count for a given topic or `-1` if the topic does not exist.
    # @raise [PartitionCountError] when the partition count could not be fetched, e.g. when no
    #   broker is reachable and no count is cached. Its `cause` is the original metadata error.
    #
    # @note If 'allow.auto.create.topics' is set to true in the broker, the topic will be
    #   auto-created after returning nil.
    #
    # @note We cache the partition count for a given topic for given time. If statistics are
    #   enabled for any producer or consumer, it will take precedence over per instance fetching.
    #
    #   This prevents us in case someone uses `partition_key` from querying for the count with
    #   each message. Instead we query at most once every 30 seconds at most if we have a valid
    #   partition count or every 5 seconds in case we were not able to obtain number of partitions.
    def partition_count(topic_name)
      closed_producer_check(__method__)

      self.class.partition_count_cache.get(topic_name) do
        topic_metadata = nil

        @native_kafka.with_inner do |inner|
          topic_metadata = ::Rdkafka::Metadata.new(inner, topic_name).topics&.first
        end

        topic_metadata ? topic_metadata[:partition_count] : Rdkafka::Bindings::RD_KAFKA_PARTITION_UA
      rescue Rdkafka::RdkafkaError => e
        # A missing topic is an expected, cacheable outcome (the topic may be auto-created on
        # produce, or simply not exist yet). Returning RD_KAFKA_PARTITION_UA from inside the block
        # caches it, so we don't re-run a blocking metadata query on every produce(partition_key:)
        # to that topic. Anything else is a real error.
        unless e.code == :unknown_topic_or_part
          raise(PartitionCountError.new(topic_name, e), cause: e)
        end

        Rdkafka::Bindings::RD_KAFKA_PARTITION_UA
      end
    end

    # Produces a message to a Kafka topic. The message is added to rdkafka's queue, call
    # {DeliveryHandle#wait wait} on the returned delivery handle to make sure it is delivered.
    #
    # When no partition is specified the underlying Kafka library picks a partition based on the
    # key. If no key is specified, a random partition will be used. When a timestamp is provided
    # this is used instead of the auto-generated timestamp.
    #
    # @param topic [String] The topic to produce to
    # @param payload [String, nil]
    # @param key [String, nil]
    # @param partition [Integer, nil] Optional partition to produce to
    # @param partition_key [String, nil] Optional partition key based on which partition
    #   assignment can happen
    # @param timestamp [Time, Integer, nil] Optional timestamp of this message. Integer
    #   timestamp is in milliseconds since Jan 1 1970.
    # @param headers [Hash{String => String, Array<String>}] Optional message headers. Values
    #   can be either a single string or an array of strings to support duplicate headers per
    #   KIP-82
    # @param label [Object, nil] a label that can be assigned when producing a message that
    #   will be part of the delivery handle and the delivery report
    # @param topic_config [Hash] topic config for given message dispatch. Allows to send
    #   messages to topics with different configuration
    # @param partitioner [String] name of the partitioner to use
    #
    # @return [DeliveryHandle] Delivery handle that can be used to wait for the result of
    #   producing this message
    #
    # @raise [RdkafkaError] When adding the message to rdkafka's queue failed
    def produce(
      topic:,
      payload: nil,
      key: nil,
      partition: nil,
      partition_key: nil,
      timestamp: nil,
      headers: nil,
      label: nil,
      topic_config: EMPTY_HASH,
      partitioner: @partitioner
    )
      closed_producer_check(__method__)

      # Start by checking and converting the input

      # Get payload length
      payload_size = if payload.nil?
        0
      else
        payload.bytesize
      end

      # Get key length
      key_size = if key.nil?
        0
      else
        key.bytesize
      end

      topic_config_hash = topic_config.hash

      # Checks if we have the rdkafka topic reference object ready. It saves us on object
      # allocation and allows to use custom config on demand.
      set_topic_config(topic, topic_config, topic_config_hash) unless @topics_refs_map.dig(topic, topic_config_hash)
      topic_ref = @topics_refs_map.dig(topic, topic_config_hash)

      # A NULL topic handle would crash librdkafka, so never hand one over
      raise TopicHandleCreationError.new("No topic handle for topic #{topic}") if topic_ref.nil?

      if partition_key
        partition_count = partition_count(topic)

        # Check if there are no overrides for the partitioner and use the default one only when
        # no per-topic is present.
        selected_partitioner = @topics_configs.dig(topic, topic_config_hash, :partitioner) || partitioner

        # If the topic is not present, set to -1
        if partition_count.positive?
          partition = Rdkafka::Bindings.partitioner(
            topic_ref,
            partition_key,
            partition_count,
            selected_partitioner
          )
        end
      end

      # If partition is nil, use RD_KAFKA_PARTITION_UA to let librdafka set the partition randomly or
      # based on the key when present.
      partition ||= Rdkafka::Bindings::RD_KAFKA_PARTITION_UA

      # If timestamp is nil use 0 and let Kafka set one. If an integer or time use it.
      raw_timestamp = if timestamp.nil?
        0
      elsif timestamp.is_a?(Integer)
        timestamp
      elsif timestamp.is_a?(Time)
        (timestamp.to_i * 1000) + (timestamp.usec / 1000)
      else
        raise TypeError.new("Timestamp has to be nil, an Integer or a Time")
      end

      delivery_handle = DeliveryHandle.new
      delivery_handle.label = label
      delivery_handle.topic = topic
      delivery_handle[:pending] = true
      delivery_handle[:response] = Rdkafka::Bindings::RD_KAFKA_PARTITION_UA
      delivery_handle[:partition] = Rdkafka::Bindings::RD_KAFKA_PARTITION_UA
      delivery_handle[:offset] = Rdkafka::Bindings::RD_KAFKA_PARTITION_UA
      DeliveryHandle.register(delivery_handle)

      begin
        args = [
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_RKT, FFI_POINTER, topic_ref,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_MSGFLAGS,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_MSG_F_COPY,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_VALUE,
          FFI_BUFFER_IN, payload, FFI_SIZE_T, payload_size,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_KEY, FFI_BUFFER_IN, key, FFI_SIZE_T, key_size,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_PARTITION, FFI_INT32, partition,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_TIMESTAMP, FFI_INT64, raw_timestamp,
          FFI_INT, Rdkafka::Bindings::RD_KAFKA_VTYPE_OPAQUE, FFI_POINTER, delivery_handle
        ]

        headers&.each do |key0, value0|
          key = key0.to_s
          if value0.is_a?(Array)
            # Handle array of values per KIP-82
            value0.each do |value|
              value = value.to_s
              args << FFI_INT << Rdkafka::Bindings::RD_KAFKA_VTYPE_HEADER
              args << FFI_STRING << key
              args << FFI_POINTER << value
              args << FFI_SIZE_T << value.bytesize
            end
          else
            # Handle single value
            value = value0.to_s
            args << FFI_INT << Rdkafka::Bindings::RD_KAFKA_VTYPE_HEADER
            args << FFI_STRING << key
            args << FFI_POINTER << value
            args << FFI_SIZE_T << value.bytesize
          end
        end

        args << FFI_INT << Rdkafka::Bindings::RD_KAFKA_VTYPE_END

        # Produce the message
        response = @native_kafka.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_producev(
            inner,
            *args
          )
        end

        # Raise error if the produce call was not successful
        if response != Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
          raise RdkafkaError.new(response)
        end
      rescue Exception
        DeliveryHandle.remove(delivery_handle.to_ptr.address)
        raise
      end

      delivery_handle
    end

    # Calls (if registered) the delivery callback
    #
    # @param delivery_report [Producer::DeliveryReport]
    # @param delivery_handle [Producer::DeliveryHandle]
    def call_delivery_callback(delivery_report, delivery_handle)
      return unless @delivery_callback

      case @delivery_callback_arity
      when 0
        @delivery_callback.call
      when 1
        @delivery_callback.call(delivery_report)
      else
        @delivery_callback.call(delivery_report, delivery_handle)
      end
    end

    # Figures out the arity of a given block/method
    #
    # @param callback [#call, Proc]
    # @return [Integer] arity of the provided block/method
    def arity(callback)
      return callback.arity if callback.respond_to?(:arity)

      callback.method(:call).arity
    end

    private

    # Ensures, no operations can happen on a closed producer
    #
    # @param method [Symbol] name of the method that invoked producer
    # @raise [Rdkafka::ClosedProducerError]
    def closed_producer_check(method)
      raise Rdkafka::ClosedProducerError.new(method) if closed?
    end
    alias_method :closed_check, :closed_producer_check

    # Creates a librdkafka topic handle. Callers hold @topics_mutex.
    #
    # @param inner [FFI::Pointer] native producer handle
    # @param topic_name [String] topic name
    # @param config [Hash] per-topic config; empty for the defaults
    # @return [FFI::Pointer] the topic handle
    # @raise [Config::ConfigError] when a per-topic config value is rejected
    # @raise [TopicHandleCreationError] when librdkafka cannot create the handle
    def create_topic_handle(inner, topic_name, config)
      # If config is empty, we create an empty reference that will be used with defaults
      rd_topic_config = if config.empty?
        nil
      else
        Rdkafka::Bindings.rd_kafka_topic_conf_new.tap do |topic_config|
          config.each do |key, value|
            error_buffer = FFI::MemoryPointer.new(:char, 256)
            result = Rdkafka::Bindings.rd_kafka_topic_conf_set(
              topic_config,
              key.to_s,
              value.to_s,
              error_buffer,
              256
            )

            unless result == :config_ok
              # rd_kafka_topic_new has not been called yet, so librdkafka has not taken
              # ownership of the config. Destroy it ourselves before raising, otherwise the
              # partially built rd_kafka_topic_conf_t leaks. (On the rd_kafka_topic_new path
              # librdkafka frees the conf on both success and failure, so we never destroy it
              # there.)
              Rdkafka::Bindings.rd_kafka_topic_conf_destroy(topic_config)
              raise Config::ConfigError.new(error_buffer.read_string)
            end
          end
        end
      end

      topic_handle = Bindings.rd_kafka_topic_new(inner, topic_name, rd_topic_config)

      raise TopicHandleCreationError.new("Error creating topic handle for topic #{topic_name}") if topic_handle.null?

      topic_handle
    end

    # Publishes a topic handle and its config. Callers hold @topics_mutex. Both maps are
    # replaced with frozen copies rather than mutated, and the config goes in first, so a
    # lock-free reader that finds the handle also finds its config.
    #
    # @param topic_name [String] topic name
    # @param config [Hash] per-topic config
    # @param config_hash [Integer] hash of the config
    # @param topic_handle [FFI::Pointer] the topic handle
    def store_topic_handle(topic_name, config, config_hash, topic_handle)
      @topics_configs = with_topic_entry(@topics_configs, topic_name, config_hash, config)
      @topics_refs_map = with_topic_entry(@topics_refs_map, topic_name, config_hash, topic_handle)
    end

    # @param map [Hash{String => Hash{Integer => Object}}] a frozen topic map
    # @param topic_name [String] topic name
    # @param config_hash [Integer] hash of the config
    # @param value [Object] value to store
    # @return [Hash{String => Hash{Integer => Object}}] a frozen copy of the map with the value
    def with_topic_entry(map, topic_name, config_hash, value)
      entries = map.fetch(topic_name, EMPTY_HASH).merge(config_hash => value).freeze
      map.merge(topic_name => entries).freeze
    end
  end
end
