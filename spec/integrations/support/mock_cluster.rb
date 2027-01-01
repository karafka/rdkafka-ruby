# frozen_string_literal: true

require "rdkafka"
require "socket"
require_relative "testing"

# librdkafka's in-process mock cluster, for integration specs that need broker behaviour a real
# broker does not produce on request, such as injected request errors or corrupted records. Needs
# no Kafka broker.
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
    produce: 0,
    fetch: 1,
    list_offsets: 2,
    metadata: 3,
    offset_commit: 8,
    offset_fetch: 9,
    leave_group: 13,
    share_group_heartbeat: 76
  }.freeze

  # Share group `share.auto.offset.reset` values
  SHARE_GROUP_AUTO_OFFSET_RESETS = {
    latest: 0,
    earliest: 1
  }.freeze

  # Kafka protocol error codes, named as in `Rdkafka::RdkafkaError#code`
  ERROR_CODES = {
    coordinator_not_available: 15,
    not_coordinator: 16,
    not_enough_replicas: 19
  }.freeze

  # librdkafka mock cluster API, not part of the public bindings
  module Bindings
    extend FFI::Library

    ffi_lib Rdkafka::Bindings.ffi_libraries.map(&:name)

    attach_function :rd_kafka_mock_cluster_new, %i[pointer int], :pointer
    attach_function :rd_kafka_mock_cluster_destroy, %i[pointer], :void
    attach_function :rd_kafka_mock_cluster_bootstraps, %i[pointer], :string
    attach_function :rd_kafka_mock_topic_create, %i[pointer string int int], :int
    attach_function :rd_kafka_mock_broker_remove_from_metadata, %i[pointer int32], :int
    attach_function :rd_kafka_mock_broker_add, %i[pointer int32], :int
    attach_function :rd_kafka_mock_partition_set_leader, %i[pointer string int32 int32], :int
    attach_function :rd_kafka_mock_set_controller_id, %i[pointer int32], :void
    attach_function :rd_kafka_mock_set_apiversion, %i[pointer int16 int16 int16], :int
    attach_function(
      :rd_kafka_mock_partition_push_leader_response,
      %i[pointer string int int32 int32],
      :int
    )
    attach_function(
      :rd_kafka_mock_partition_set_follower,
      %i[pointer string int32 int32],
      :int
    )
    attach_function :rd_kafka_mock_push_request_errors_array, %i[pointer int16 size_t pointer], :void
    attach_function(
      :rd_kafka_mock_broker_push_request_error_rtts,
      %i[pointer int32 int16 size_t varargs],
      :int
    )
    attach_function :rd_kafka_mock_start_request_tracking, %i[pointer], :void
    attach_function :rd_kafka_mock_get_requests, %i[pointer pointer], :pointer
    attach_function :rd_kafka_mock_request_api_key, %i[pointer], :int16
    attach_function :rd_kafka_mock_request_id, %i[pointer], :int32
    attach_function :rd_kafka_mock_request_timestamp, %i[pointer], :int64
    attach_function :rd_kafka_mock_request_destroy_array, %i[pointer size_t], :void
    attach_function :rd_kafka_mock_sharegroup_set_auto_offset_reset, %i[pointer int], :void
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
    @cluster = @host.with_inner do |inner|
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

  # Limits the versions of an API that the cluster supports. Call it before the clients connect.
  #
  # @param api [Symbol] request API, a key of `API_KEYS`
  # @param max_version [Integer] highest supported version
  # @raise [KeyError] when the API is unknown
  # @raise [Rdkafka::RdkafkaError] when the limit cannot be set
  def limit_api_version(api, max_version)
    response = Bindings.rd_kafka_mock_set_apiversion(@cluster, API_KEYS.fetch(api), 0, max_version)

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?
  end

  # Sets the controller. The default controller id matches no broker, so clients never send the
  # admin requests that go to the controller.
  #
  # @param broker_id [Integer] id of the new controller
  def controller_id=(broker_id)
    Bindings.rd_kafka_mock_set_controller_id(@cluster, broker_id)
  end

  # Leaves a broker out of the Metadata responses. It keeps its connections and still answers
  # requests, but leads no partition.
  #
  # When no broker is left, the partitions have no leader and librdkafka 2.16.0 crashes on a Fetch
  # request of version 12 or higher: call `limit_api_version(:fetch, 11)` first.
  #
  # @param broker_id [Integer] id of the broker to leave out
  # @raise [Rdkafka::RdkafkaError] when the cluster has no such broker
  def remove_broker_from_metadata(broker_id)
    response = Bindings.rd_kafka_mock_broker_remove_from_metadata(@cluster, broker_id)

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?
  end

  # Adds a broker with the next free id
  #
  # @return [Integer] id of the new broker
  # @raise [Rdkafka::RdkafkaError] when the broker cannot be added
  def add_broker
    response = Bindings.rd_kafka_mock_broker_add(@cluster, @broker_count + 1)

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?

    @broker_count += 1
  end

  # Makes a broker the leader of a partition. A partition that lost all its replicas gets no
  # leader from `#add_broker`, so it needs this call.
  #
  # @param topic_name [String] name of the topic
  # @param partition [Integer] partition to move
  # @param broker_id [Integer] id of the new leader
  # @raise [Rdkafka::RdkafkaError] when the partition or the broker does not exist
  def move_partition_leader(topic_name, partition, broker_id)
    response = Bindings.rd_kafka_mock_partition_set_leader(
      @cluster, topic_name, partition, broker_id
    )

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?
  end

  # Queues the leader that one of the next Metadata responses reports for a partition, in the
  # order of the calls. The real leader of the partition does not change. A Fetch that fails on
  # the partition takes a queued leader too.
  #
  # @param topic_name [String] name of the topic
  # @param partition [Integer] partition number
  # @param broker_id [Integer] id of the broker to report as the leader
  # @param leader_epoch [Integer] leader epoch to report, 0 being the one of a new topic
  # @raise [Rdkafka::RdkafkaError] when the response cannot be queued
  def push_leader_response(topic_name, partition, broker_id, leader_epoch)
    response = Bindings.rd_kafka_mock_partition_push_leader_response(
      @cluster, topic_name, partition, broker_id, leader_epoch
    )

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?
  end

  # Makes the leader of a partition send its consumers to a preferred replica
  #
  # @param topic_name [String] name of the topic
  # @param partition [Integer] partition number
  # @param broker_id [Integer] id of the broker to use as the preferred replica
  # @raise [Rdkafka::RdkafkaError] when the preferred replica cannot be set
  def set_preferred_replica(topic_name, partition, broker_id)
    response = Bindings.rd_kafka_mock_partition_set_follower(
      @cluster, topic_name, partition, broker_id
    )

    raise Rdkafka::RdkafkaError.new(response) unless response.zero?
  end

  # Sets where share groups without acknowledged records start reading, for the existing and
  # the new share groups of the cluster
  #
  # @param reset [Symbol] `:latest` (the default) or `:earliest`
  # @raise [KeyError] when the value is unknown
  def share_group_auto_offset_reset=(reset)
    Bindings.rd_kafka_mock_sharegroup_set_auto_offset_reset(
      @cluster, SHARE_GROUP_AUTO_OFFSET_RESETS.fetch(reset)
    )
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

  # Starts recording the requests the cluster receives, for `#request_timestamps` and
  # `#request_broker_ids`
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
    map_requests(api) { |request| Bindings.rd_kafka_mock_request_timestamp(request) }
  end

  # @param api [Symbol] request API, a key of `API_KEYS`
  # @return [Array<Integer>] ids of the brokers that received the tracked requests of the given
  #   API, in the order the cluster received them
  # @raise [KeyError] when the API is unknown
  def request_broker_ids(api)
    map_requests(api) { |request| Bindings.rd_kafka_mock_request_id(request) }
  end

  # Appends a raw record batch to a partition as it is, with a Produce request sent to the first
  # broker. Use it for records that a client would not produce, such as corrupted ones. Run it on
  # a single-broker cluster, where the first broker leads every partition.
  #
  # @param topic_name [String] name of the topic
  # @param partition [Integer] partition to append to
  # @param record_batch [String] encoded record batch (magic 2)
  # @return [Integer] offset of the first record of the batch
  # @raise [Rdkafka::RdkafkaError] when the cluster rejects the batch
  def produce_record_batch(topic_name, partition, record_batch)
    host, port = bootstrap_servers.split(",").first.split(":")

    # Produce v3: no transactional id, acks 1, timeout 5000 ms, one topic with one partition
    request = [0, 3, 1, 0, -1, 1, 5_000, 1, topic_name.bytesize].pack("s>s>l>s>s>s>l>l>s>") +
      topic_name +
      [1, partition, record_batch.bytesize].pack("l>l>l>") +
      record_batch

    response = TCPSocket.open(host, Integer(port)) do |socket|
      socket.write([request.bytesize].pack("l>") + request)
      socket.read(socket.read(4).unpack1("l>"))
    end

    # Skips the correlation id, the topic count, the topic name, the partition count and the
    # partition index
    error_at = 4 + 4 + 2 + topic_name.bytesize + 4 + 4
    error_code, base_offset = response.byteslice(error_at, 10).unpack("s>q>")

    raise Rdkafka::RdkafkaError.new(error_code) unless error_code.zero?

    base_offset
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

  private

  # @param api [Symbol] request API, a key of `API_KEYS`
  # @yieldparam request [FFI::Pointer] tracked request, valid only inside the block
  # @return [Array] block results, in the order the cluster received the requests
  # @raise [KeyError] when the API is unknown
  def map_requests(api)
    api_key = API_KEYS.fetch(api)
    count_ptr = FFI::MemoryPointer.new(:size_t)
    requests_ptr = Bindings.rd_kafka_mock_get_requests(@cluster, count_ptr)
    count = count_ptr.read(:size_t)

    requests_ptr
      .read_array_of_pointer(count)
      .select { |request| Bindings.rd_kafka_mock_request_api_key(request) == api_key }
      .map { |request| yield(request) }
  ensure
    Bindings.rd_kafka_mock_request_destroy_array(requests_ptr, count) if requests_ptr
  end
end
