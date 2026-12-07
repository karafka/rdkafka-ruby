# frozen_string_literal: true

require "rdkafka"

# librdkafka's in-process mock cluster, for integration specs that need broker behaviour a real
# broker does not produce on request, such as injected request errors. Needs no Kafka broker.
#
# Run each scenario on its own cluster: injected errors that a scenario never triggers stay
# queued and the next request of that API on the same cluster gets them.
#
# @example
#   MockCluster.run do |cluster|
#     cluster.create_topic("events", 1)
#     cluster.push_request_errors(:offset_fetch, :not_coordinator)
#     consumer = cluster.config("group.id": "group").consumer
#   end
class MockCluster
  # Kafka protocol API keys of the requests that errors or delays can be injected into, or that
  # are tracked
  API_KEYS = {
    list_offsets: 2,
    offset_commit: 8,
    offset_fetch: 9
  }.freeze

  # Kafka protocol error codes, named as in `Rdkafka::RdkafkaError#code`
  ERROR_CODES = {
    coordinator_not_available: 15,
    not_coordinator: 16
  }.freeze

  # librdkafka mock cluster API, not part of the public bindings
  module Bindings
    extend FFI::Library

    ffi_lib Rdkafka::Bindings.ffi_libraries.map(&:name)

    attach_function :rd_kafka_mock_cluster_new, %i[pointer int], :pointer
    attach_function :rd_kafka_mock_cluster_destroy, %i[pointer], :void
    attach_function :rd_kafka_mock_cluster_bootstraps, %i[pointer], :string
    attach_function :rd_kafka_mock_topic_create, %i[pointer string int int], :int
    attach_function :rd_kafka_mock_push_request_errors_array, %i[pointer int16 size_t pointer], :void
    attach_function(
      :rd_kafka_mock_broker_push_request_error_rtts,
      %i[pointer int32 int16 size_t varargs],
      :int
    )
    attach_function :rd_kafka_mock_start_request_tracking, %i[pointer], :void
    attach_function :rd_kafka_mock_get_requests, %i[pointer pointer], :pointer
    attach_function :rd_kafka_mock_request_api_key, %i[pointer], :int16
    attach_function :rd_kafka_mock_request_timestamp, %i[pointer], :int64
    attach_function :rd_kafka_mock_request_destroy_array, %i[pointer size_t], :void
  end

  # @return [String] bootstrap servers of the cluster
  attr_reader :bootstrap_servers

  class << self
    # Yields a new cluster and destroys it afterwards. Close the clients that use the cluster
    # inside the block.
    #
    # @param broker_count [Integer] number of mock brokers
    # @yieldparam cluster [MockCluster] the new cluster
    def run(broker_count: 1)
      cluster = new(broker_count: broker_count)
      yield(cluster)
    ensure
      cluster&.destroy
    end
  end

  # @param broker_count [Integer] number of mock brokers
  def initialize(broker_count: 1)
    @broker_count = broker_count
    # librdkafka needs a client to host the mock cluster
    @host = Rdkafka::Config.new.producer
    @cluster = @host.instance_variable_get(:@native_kafka).with_inner do |inner|
      Bindings.rd_kafka_mock_cluster_new(inner, broker_count)
    end
    @bootstrap_servers = Bindings.rd_kafka_mock_cluster_bootstraps(@cluster)
  end

  # @param topic_name [String] name of the topic to create
  # @param partition_count [Integer] number of partitions
  # @param replication_factor [Integer] number of replicas
  # @raise [Rdkafka::RdkafkaError] when the topic cannot be created
  def create_topic(topic_name, partition_count, replication_factor = 1)
    response = Bindings.rd_kafka_mock_topic_create(
      @cluster, topic_name, partition_count, replication_factor
    )

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?
  end

  # Fails the next requests of the given API with the given errors, one error per request, in
  # the given order
  #
  # @param api [Symbol] request API, a key of `API_KEYS`
  # @param errors [Array<Symbol>] errors to return, keys of `ERROR_CODES`
  # @raise [KeyError] when the API or an error name is unknown
  def push_request_errors(api, *errors)
    codes = errors.map { |error| ERROR_CODES.fetch(error) }
    codes_ptr = FFI::MemoryPointer.new(:int, codes.size)
    codes_ptr.write_array_of_int(codes)

    Bindings.rd_kafka_mock_push_request_errors_array(
      @cluster, API_KEYS.fetch(api), codes.size, codes_ptr
    )
  end

  # Delays the responses to the next requests of the given API on every broker. A delayed
  # response also holds back the later responses on its connection.
  #
  # @param api [Symbol] request API, a key of `API_KEYS`
  # @param delay_ms [Integer] how long each response is delayed
  # @param count [Integer] number of requests per broker to delay
  # @raise [KeyError] when the API is unknown
  # @raise [Rdkafka::RdkafkaError] when the delays cannot be set
  def delay_requests(api, delay_ms, count: 1)
    api_key = API_KEYS.fetch(api)
    delays = Array.new(count) { [:int, 0, :int, delay_ms] }.flatten

    (1..@broker_count).each do |broker_id|
      response = Bindings.rd_kafka_mock_broker_push_request_error_rtts(
        @cluster, broker_id, api_key, count, *delays
      )

      raise Rdkafka::RdkafkaError.new(response) unless response.zero?
    end
  end

  # Starts recording the requests the cluster receives, for `#request_timestamps`
  #
  # @return [void]
  def start_request_tracking
    Bindings.rd_kafka_mock_start_request_tracking(@cluster)
  end

  # @param api [Symbol] request API, a key of `API_KEYS`
  # @return [Array<Integer>] receive times in microseconds of the tracked requests of the given
  #   API, in the order the cluster received them
  # @raise [KeyError] when the API is unknown
  def request_timestamps(api)
    api_key = API_KEYS.fetch(api)
    count_ptr = FFI::MemoryPointer.new(:size_t)
    requests_ptr = Bindings.rd_kafka_mock_get_requests(@cluster, count_ptr)
    count = count_ptr.read(:size_t)

    requests_ptr
      .read_array_of_pointer(count)
      .select { |request| Bindings.rd_kafka_mock_request_api_key(request) == api_key }
      .map { |request| Bindings.rd_kafka_mock_request_timestamp(request) }
  ensure
    Bindings.rd_kafka_mock_request_destroy_array(requests_ptr, count) if requests_ptr
  end

  # Waits until the cluster received a tracked request of the given API
  #
  # @param api [Symbol] request API, a key of `API_KEYS`
  # @param timeout_in_seconds [Numeric] how long to wait
  # @return [Boolean] whether such a request arrived in time
  # @raise [KeyError] when the API is unknown
  def wait_for_request(api, timeout_in_seconds: 5)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout_in_seconds

    while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
      return true unless request_timestamps(api).empty?

      sleep(0.05)
    end

    false
  end

  # @param settings [Hash] extra client settings
  # @return [Rdkafka::Config] client config pointing at this cluster
  def config(settings = {})
    Rdkafka::Config.new({ "bootstrap.servers": bootstrap_servers }.merge(settings))
  end

  # Destroys the cluster and closes its host client. librdkafka requires the cluster to be
  # destroyed before its host client.
  #
  # @return [void]
  def destroy
    Bindings.rd_kafka_mock_cluster_destroy(@cluster)
    @host.close
  end
end
