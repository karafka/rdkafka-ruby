# frozen_string_literal: true

require "ostruct"

describe Rdkafka::Admin do
  # Close the memoized admin after each test so cleanup does not rely on the GC finalizer. The
  # shared registry-empty check lives in the global hook in test_helper.
  after { admin.close }

  let(:config) { rdkafka_config }
  let(:topic_name) { TestTopics.unique }
  let(:topic_partition_count) { 3 }
  let(:topic_replication_factor) { 1 }
  let(:topic_config) { { "cleanup.policy" => "compact", "min.cleanable.dirty.ratio" => 0.8 } }
  let(:invalid_topic_config) { { "cleeeeenup.policee" => "campact" } }
  let(:group_name) { TestTopics.unique }
  let(:resource_name) { TestTopics.unique }
  let(:resource_type) { Rdkafka::Bindings::RD_KAFKA_RESOURCE_TOPIC }
  let(:resource_pattern_type) { Rdkafka::Bindings::RD_KAFKA_RESOURCE_PATTERN_LITERAL }
  let(:principal) { "User:anonymous" }
  let(:host) { "*" }
  let(:operation) { Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_READ }
  let(:permission_type) { Rdkafka::Bindings::RD_KAFKA_ACL_PERMISSION_TYPE_ALLOW }
  let(:admin) { config.admin }

  # The broker advertises 127.0.0.1 on the port of the listener the tests bootstrap through (9092
  # plaintext, 9093 SSL). The rack is read from the broker's own config, as the compose brokers set
  # `rack-1` and the macOS CI broker sets none.
  let(:broker_node) do
    port = Integer(rdkafka_base_config[:"bootstrap.servers"].split(":").last)

    { id: 1, host: "127.0.0.1", port: port, rack: broker_rack }
  end

  let(:broker_rack) do
    resource = admin
      .describe_configs([{ resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_BROKER, resource_name: "1" }])
      .wait(max_wait_timeout_ms: 15_000)
      .resources
      .first

    resource.configs.find { |config| config.name == "broker.rack" }&.value
  end

  describe "#describe_errors" do
    let(:errors) { admin.class.describe_errors }

    it "describes all the errors" do
      assert_equal(190, errors.size)
    end

    it "describes a local error" do
      assert_equal({ code: -184, description: "Local: Queue full", name: "_QUEUE_FULL" }, errors[-184])
    end

    it "describes a broker error" do
      assert_equal(
        { code: 21, description: "Broker: Invalid required acks value", name: "INVALID_REQUIRED_ACKS" },
        errors[21]
      )
    end
  end

  describe "#close with unresolved operations" do
    let(:wait_ms) { 2_000 }

    let(:offsets) do
      Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
        list.add_topic_and_partitions_with_offsets(topic_name, 0 => 1)
      end
    end

    let(:acl) do
      {
        resource_type: resource_type,
        resource_name: resource_name,
        resource_pattern_type: resource_pattern_type,
        principal: principal,
        host: host,
        operation: operation,
        permission_type: permission_type
      }
    end

    # The C function that submits each operation. Stubbed, the request never reaches librdkafka,
    # so only `#close` can resolve the handle.
    {
      create_topic: [:rd_kafka_CreateTopics, ->(test) { test.admin.create_topic(test.topic_name, 1, 1) }],
      delete_topic: [:rd_kafka_DeleteTopics, ->(test) { test.admin.delete_topic(test.topic_name) }],
      create_partitions: [:rd_kafka_CreatePartitions, ->(test) { test.admin.create_partitions(test.topic_name, 2) }],
      delete_group: [:rd_kafka_DeleteGroups, ->(test) { test.admin.delete_group(test.group_name) }],
      delete_records: [
        :rd_kafka_DeleteRecords,
        ->(test) { test.admin.delete_records({ test.topic_name => [{ partition: 0, offset: :end }] }) }
      ],
      list_consumer_groups: [:rd_kafka_ListConsumerGroups, ->(test) { test.admin.list_consumer_groups }],
      describe_cluster: [:rd_kafka_DescribeCluster, ->(test) { test.admin.describe_cluster }],
      describe_topics: [:rd_kafka_DescribeTopics, ->(test) { test.admin.describe_topics([test.topic_name]) }],
      describe_consumer_groups: [
        :rd_kafka_DescribeConsumerGroups,
        ->(test) { test.admin.describe_consumer_groups([test.group_name]) }
      ],
      create_acl: [:rd_kafka_CreateAcls, ->(test) { test.admin.create_acl(**test.acl) }],
      delete_acl: [:rd_kafka_DeleteAcls, ->(test) { test.admin.delete_acl(**test.acl) }],
      describe_acl: [:rd_kafka_DescribeAcls, ->(test) { test.admin.describe_acl(**test.acl) }],
      describe_configs: [
        :rd_kafka_DescribeConfigs,
        ->(test) { test.admin.describe_configs([{ resource_type: 2, resource_name: test.topic_name }]) }
      ],
      incremental_alter_configs: [
        :rd_kafka_IncrementalAlterConfigs,
        lambda do |test|
          test.admin.incremental_alter_configs(
            [{ resource_type: 2, resource_name: test.topic_name, configs: [] }]
          )
        end
      ],
      list_consumer_group_offsets: [
        :rd_kafka_ListConsumerGroupOffsets,
        ->(test) { test.admin.list_consumer_group_offsets(test.group_name) }
      ],
      alter_consumer_group_offsets: [
        :rd_kafka_AlterConsumerGroupOffsets,
        ->(test) { test.admin.alter_consumer_group_offsets(test.group_name, test.offsets) }
      ],
      delete_consumer_group_offsets: [
        :rd_kafka_DeleteConsumerGroupOffsets,
        ->(test) { test.admin.delete_consumer_group_offsets(test.group_name, test.offsets) }
      ],
      list_offsets: [
        :rd_kafka_ListOffsets,
        ->(test) { test.admin.list_offsets({ test.topic_name => [{ partition: 0, offset: :latest }] }) }
      ]
    }.each do |name, (submit, start)|
      context "when the #{name} request is never resolved" do
        before { Rdkafka::Bindings.stubs(submit) }

        it "fails its handle with destroy" do
          handle = start.call(self)
          admin.close

          error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: wait_ms) }
          assert_equal(:destroy, error.code)
        end
      end
    end

    context "when the admin is garbage collected with a request never resolved" do
      before { Rdkafka::Bindings.stubs(:rd_kafka_CreateTopics) }

      it "fails its handle with destroy" do
        finalizer = nil
        ObjectSpace.stubs(:define_finalizer).with do |object, callable|
          finalizer = callable if object.is_a?(described_class)
          true
        end

        handle = admin.create_topic(topic_name, 1, 1)
        finalizer.call(admin.object_id)

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: wait_ms) }
        assert_equal(:destroy, error.code)
      end
    end

    context "when the close in the GC finalizer leaves the native client open" do
      let(:native_kafka) { stub("native_kafka", closed?: false, close: nil) }

      it "keeps the handles" do
        handle = Rdkafka::Admin::ListOffsetsHandle.new
        handle[:pending] = true
        Rdkafka::Admin::ListOffsetsHandle.register(handle)

        described_class.finalizer(native_kafka, [handle], Mutex.new).call

        assert_predicate(handle, :pending?)
      ensure
        Rdkafka::Admin::ListOffsetsHandle.remove(handle.to_ptr.address)
      end
    end

    context "when an operation was resolved but not waited for" do
      it "keeps its result" do
        handle = admin.describe_cluster
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
        sleep(0.01) while handle.pending? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

        admin.close

        refute_empty(handle.wait(max_wait_timeout_ms: wait_ms).nodes)
      end
    end

    context "when more operations were resolved after an unresolved one than are tracked" do
      before { Rdkafka::Bindings.stubs(:rd_kafka_CreateTopics) }

      it "fails the unresolved one with destroy" do
        handle = admin.create_topic(topic_name, 1, 1)
        100.times { admin.describe_cluster.wait(max_wait_timeout_ms: 10_000) }
        admin.close

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: wait_ms) }
        assert_equal(:destroy, error.code)
      end
    end
  end

  describe "admin without auto-start" do
    let(:admin) { config.admin(native_kafka_auto_start: false) }

    it "expect to be able to start it later and close" do
      admin.start
      admin.close
    end

    it "expect to be able to close it without starting" do
      admin.close
    end
  end

  describe "#create_topic" do
    describe "called with invalid input" do
      describe "with an invalid topic name" do
        # https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/internals/Topic.java#L29
        # public static final String LEGAL_CHARS = "[a-zA-Z0-9._-]";
        let(:topic_name) { "[!@#]" }

        it "raises an exception" do
          create_topic_handle = admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
          ex = assert_raises(Rdkafka::RdkafkaError) do
            create_topic_handle.wait(max_wait_timeout_ms: 15_000)
          end
          assert_match(/Broker: Invalid topic \(topic_exception\)/, ex.message)
          assert_match(/Topic name.*is invalid: .* contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'/, ex.broker_message)
        end
      end

      describe "with the name of a topic that already exists" do
        let(:topic_name) { TestTopics.create }

        it "raises an exception" do
          create_topic_handle = admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
          ex = assert_raises(Rdkafka::RdkafkaError) do
            create_topic_handle.wait(max_wait_timeout_ms: 15_000)
          end
          assert_match(/Broker: Topic already exists \(topic_already_exists\)/, ex.message)
          assert_match(/Topic '#{Regexp.escape(topic_name)}' already exists/, ex.broker_message)
        end
      end

      describe "with an invalid partition count" do
        let(:topic_partition_count) { -999 }

        it "raises an exception" do
          error = assert_raises(Rdkafka::Config::ConfigError) do
            admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
          end
          assert_match(/num_partitions out of expected range/, error.message)
        end
      end

      describe "with an invalid replication factor" do
        let(:topic_replication_factor) { -2 }

        it "raises an exception" do
          error = assert_raises(Rdkafka::Config::ConfigError) do
            admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
          end
          assert_match(/replication_factor out of expected range/, error.message)
        end
      end

      describe "with an invalid topic configuration" do
        it "doesn't create the topic" do
          create_topic_handle = admin.create_topic(topic_name, topic_partition_count, topic_replication_factor, invalid_topic_config)
          error = assert_raises(Rdkafka::RdkafkaError) do
            create_topic_handle.wait(max_wait_timeout_ms: 15_000)
          end
          assert_match(/Broker: Configuration is invalid \(invalid_config\)/, error.message)
        end
      end
    end

    context "edge case" do
      context "where we are unable to get the background queue" do
        before do
          Rdkafka::Bindings.stubs(:rd_kafka_queue_get_background).returns(FFI::Pointer::NULL)
        end

        it "raises an exception" do
          error = assert_raises(Rdkafka::Config::ConfigError) do
            admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
          end
          assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
        end
      end

      context "where rd_kafka_CreateTopics raises an exception" do
        before do
          Rdkafka::Bindings.stubs(:rd_kafka_CreateTopics).raises(RuntimeError, "oops")
        end

        it "raises an exception" do
          error = assert_raises(RuntimeError) do
            admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
          end
          assert_match(/oops/, error.message)
        end
      end
    end

    it "creates a topic" do
      create_topic_handle = admin.create_topic(topic_name, topic_partition_count, topic_replication_factor, topic_config)
      create_topic_report = create_topic_handle.wait(max_wait_timeout_ms: 15_000)

      assert_nil(create_topic_report.error_string)
      assert_equal(topic_name, create_topic_report.result_name)
    end

    context "when the topic config is given as a hash without braces" do
      let(:configs) do
        admin
          .describe_configs([{ resource_type: 2, resource_name: topic_name }])
          .wait(max_wait_timeout_ms: 15_000)
          .resources
          .first
          .configs
          .to_h { |config| [config.name, config.value] }
      end

      let(:cleanup_policy) { configs.fetch("cleanup.policy") }

      it "creates the topic with that config" do
        admin.create_topic(topic_name, 1, 1, "cleanup.policy" => "compact").wait(max_wait_timeout_ms: 15_000)

        assert_equal("compact", cleanup_policy)
      end

      it "merges it with a config given as a hash with braces" do
        admin
          .create_topic(topic_name, 1, 1, { "retention.ms" => "1000" }, "cleanup.policy" => "compact")
          .wait(max_wait_timeout_ms: 15_000)

        assert_equal("compact", cleanup_policy)
        assert_equal("1000", configs.fetch("retention.ms"))
      end

      it "creates the topic with a Symbol keyed config together with keyword options" do
        admin
          .create_topic(topic_name, 1, 1, "cleanup.policy": "compact", operation_timeout_ms: 30_000)
          .wait(max_wait_timeout_ms: 15_000)

        assert_equal("compact", cleanup_policy)
      end
    end

    context "with validate_only" do
      it "validates the request without creating the topic" do
        report = admin
          .create_topic(topic_name, topic_partition_count, topic_replication_factor, topic_config, validate_only: true)
          .wait(max_wait_timeout_ms: 15_000)

        assert_nil(report.error_string)
        assert_equal(topic_name, report.result_name)
        error = assert_raises(Rdkafka::RdkafkaError) { admin.metadata(topic_name) }
        assert_match(/unknown_topic_or_part/, error.message)
      end

      it "reports an invalid topic config" do
        handle = admin.create_topic(
          topic_name,
          topic_partition_count,
          topic_replication_factor,
          invalid_topic_config,
          validate_only: true
        )

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: 15_000) }
        assert_match(/invalid_config/, error.message)
      end

      it "reports a topic that already exists" do
        admin.create_topic(topic_name, 1, 1).wait(max_wait_timeout_ms: 15_000)

        handle = admin.create_topic(topic_name, 1, 1, validate_only: true)

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: 15_000) }
        assert_match(/topic_already_exists/, error.message)
      end
    end

    context "with timeouts" do
      it "creates a topic" do
        report = admin
          .create_topic(topic_name, 1, 1, operation_timeout_ms: 30_000, request_timeout_ms: 30_000)
          .wait(max_wait_timeout_ms: 15_000)

        assert_nil(report.error_string)
      end

      it "raises when the operation timeout is out of range" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          admin.create_topic(topic_name, 1, 1, operation_timeout_ms: 3_600_001)
        end
        assert_match(/invalid_arg/, error.message)
      end

      it "raises when the request timeout is out of range" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          admin.create_topic(topic_name, 1, 1, request_timeout_ms: -1)
        end
        assert_match(/invalid_arg/, error.message)
      end
    end
  end

  describe "admin request timeout" do
    after { unreachable_admin.close }

    let(:unreachable_admin) { Rdkafka::Config.new("bootstrap.servers": "127.0.0.1:65010").admin }

    it "fails the request after request_timeout_ms instead of socket.timeout.ms" do
      handle = unreachable_admin.create_topic("request-timeout-topic", 1, 1, request_timeout_ms: 1_000)

      started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: 15_000) }
      assert_match(/timed_out/, error.message)
      assert_operator(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at, :<, 10)
    end
  end

  describe "operation-level failure handling" do
    after { unreachable_admin.close }

    # When the brokers are unreachable, librdkafka fails the whole admin operation and delivers
    # a result event with the error set and an empty results array. The handle must resolve with
    # the real error instead of the callback crashing and wait blocking until WaitTimeoutError.
    let(:unreachable_admin) do
      Rdkafka::Config.new(
        "bootstrap.servers": "127.0.0.1:65010",
        "socket.timeout.ms": 1_000
      ).admin
    end

    it "raises the real RdkafkaError from wait rather than WaitTimeoutError" do
      handle = unreachable_admin.create_topic("op-error-topic", 1, 1)

      error = assert_raises(Rdkafka::RdkafkaError) do
        handle.wait(max_wait_timeout_ms: 15_000)
      end
      refute_kind_of(Rdkafka::AbstractHandle::WaitTimeoutError, error)
    end
  end

  describe "background event memory management" do
    it "destroys the background event delivered for an admin operation result" do
      destroyed = Queue.new
      real_destroy = Rdkafka::Bindings.method(:rd_kafka_event_destroy)
      Rdkafka::Bindings.stubs(:rd_kafka_event_destroy).with { |event_ptr| destroyed << event_ptr }

      create_topic_handle = admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
      create_topic_handle.wait(max_wait_timeout_ms: 15_000)

      # The event is destroyed on the background thread right after the handle unlocks, so give
      # it a moment to get there
      Timeout.timeout(5) { real_destroy.call(destroyed.pop) }
    ensure
      real_destroy.call(destroyed.pop) until destroyed.empty?
    end

    it "returns reports that remain valid after the event is destroyed, also on repeated waits" do
      admin.create_topic(topic_name, 2, 1).wait(max_wait_timeout_ms: 15_000)

      handle = admin.describe_configs([{ resource_type: 2, resource_name: topic_name }])

      first_report = handle.wait(max_wait_timeout_ms: 15_000)
      second_report = handle.wait(max_wait_timeout_ms: 15_000)

      assert_equal(topic_name, first_report.resources.first.name)
      assert_same(first_report, second_report)
      refute_empty(second_report.resources.first.configs)
    end
  end

  describe "describe_configs" do
    before do
      admin.create_topic(topic_name, 2, 1).wait
    end

    let(:resources_results) { admin.describe_configs(resources).wait.resources }

    context "when describing config of an existing topic" do
      let(:resources) { [{ resource_type: 2, resource_name: topic_name }] }

      it "describes the topic config" do
        results = resources_results

        assert_equal(1, results.size)
        assert_equal(2, results.first.type)
        assert_equal(topic_name, results.first.name)
        assert_operator(results.first.configs.size, :>, 25)
        assert_equal("compression.type", results.first.configs.first.name)
        assert_equal("producer", results.first.configs.first.value)
        refute_empty(results.first.configs.map(&:synonyms))
      end

      it "reports where each value comes from, also for synonyms" do
        config = resources_results.first.configs.find { |c| c.name == "compression.type" }

        assert_equal(Rdkafka::Bindings::RD_KAFKA_CONFIG_SOURCE_DEFAULT_CONFIG, config.source)
        assert_equal("DEFAULT_CONFIG", config.source_name)
        assert_equal(["DEFAULT_CONFIG"], config.synonyms.map(&:source_name))
      end
    end

    context "when describing config of a non-existing topic" do
      let(:resources) { [{ resource_type: 2, resource_name: SecureRandom.uuid }] }

      it "expect to raise error" do
        error = assert_raises(Rdkafka::RdkafkaError) { resources_results }
        assert_match(/unknown_topic_or_part/, error.message)
      end
    end

    context "when a resource is missing a required key" do
      it "raises KeyError without orphaning the handle (parsed before any native allocation)" do
        registry = Rdkafka::Admin::DescribeConfigsHandle::REGISTRY

        assert_raises(KeyError) { admin.describe_configs([{ resource_type: 2 }]) }
        assert_empty(registry)
      end
    end

    context "when building the native resources raises after allocation" do
      it "frees the queue and AdminOptions and removes the handle instead of leaking them" do
        registry = Rdkafka::Admin::DescribeConfigsHandle::REGISTRY
        queues = []
        admin_options = []
        real_queue_destroy = Rdkafka::Bindings.method(:rd_kafka_queue_destroy)
        real_admin_options_destroy = Rdkafka::Bindings.method(:rd_kafka_AdminOptions_destroy)
        Rdkafka::Bindings.stubs(:rd_kafka_queue_destroy).with { |queue| queues << queue }
        Rdkafka::Bindings.stubs(:rd_kafka_AdminOptions_destroy).with { |options| admin_options << options }

        # A non-String resource name makes FFI::MemoryPointer.from_string raise mid-build, after
        # the queue and AdminOptions have already been allocated and the handle registered.
        assert_raises(TypeError) { admin.describe_configs([{ resource_type: 2, resource_name: 123 }]) }

        assert_equal(1, queues.size)
        assert_equal(1, admin_options.size)
        assert_empty(registry)
      ensure
        queues&.each { |queue| real_queue_destroy.call(queue) }
        admin_options&.each { |options| real_admin_options_destroy.call(options) }
      end

      it "destroys the ConfigResources already built when a later one raises" do
        config_resources = []
        real_destroy = Rdkafka::Bindings.method(:rd_kafka_ConfigResource_destroy)
        Rdkafka::Bindings.stubs(:rd_kafka_ConfigResource_destroy).with { |resource| config_resources << resource }

        assert_raises(TypeError) do
          admin.describe_configs(
            [
              { resource_type: 2, resource_name: topic_name },
              { resource_type: 2, resource_name: 123 }
            ]
          )
        end

        # The first (valid) ConfigResource was built and must be freed rather than orphaned.
        assert_equal(1, config_resources.size)
      ensure
        config_resources&.each { |resource| real_destroy.call(resource) }
      end

      it "raises a clean error instead of segfaulting on an empty resource name" do
        registry = Rdkafka::Admin::DescribeConfigsHandle::REGISTRY

        # librdkafka returns NULL from rd_kafka_ConfigResource_new for an empty name; passing/freeing
        # that NULL would segfault, so we expect a ConfigError and full cleanup instead.
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.describe_configs([{ resource_type: 2, resource_name: "" }])
        end
        assert_match(/ConfigResource_new was NULL/, error.message)
        assert_empty(registry)
      end

      it "raises a clean error and frees the queue when AdminOptions creation returns NULL" do
        registry = Rdkafka::Admin::DescribeConfigsHandle::REGISTRY
        queues = []
        real_queue_destroy = Rdkafka::Bindings.method(:rd_kafka_queue_destroy)
        Rdkafka::Bindings.stubs(:rd_kafka_AdminOptions_new).returns(FFI::Pointer::NULL)
        Rdkafka::Bindings.stubs(:rd_kafka_queue_destroy).with { |queue| queues << queue }

        # Setting the opaque on a NULL AdminOptions would segfault; expect a ConfigError instead.
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.describe_configs([{ resource_type: 2, resource_name: topic_name }])
        end
        assert_match(/AdminOptions_new was NULL/, error.message)

        assert_equal(1, queues.size)
        assert_empty(registry)
      ensure
        queues&.each { |queue| real_queue_destroy.call(queue) }
      end
    end

    context "when describing both existing and non-existing topics" do
      let(:resources) do
        [
          { resource_type: 2, resource_name: topic_name },
          { resource_type: 2, resource_name: SecureRandom.uuid }
        ]
      end

      it "expect to raise error" do
        error = assert_raises(Rdkafka::RdkafkaError) { resources_results }
        assert_match(/unknown_topic_or_part/, error.message)
      end
    end

    context "when describing multiple existing topics" do
      let(:resources) do
        [
          { resource_type: 2, resource_name: TestTopics.example_topic },
          { resource_type: 2, resource_name: topic_name }
        ]
      end

      it "describes the config of each topic" do
        results = resources_results

        assert_equal(2, results.size)
        assert_equal(2, results.first.type)
        assert_equal(TestTopics.example_topic, results.first.name)
        assert_equal(2, results.last.type)
        assert_equal(topic_name, results.last.name)
      end
    end

    context "when trying to describe invalid resource type" do
      let(:resources) { [{ resource_type: 0, resource_name: SecureRandom.uuid }] }

      it "expect to raise error" do
        error = assert_raises(Rdkafka::RdkafkaError) { resources_results }
        assert_match(/invalid_request/, error.message)
      end
    end

    context "when trying to describe invalid broker" do
      let(:resources) { [{ resource_type: 4, resource_name: "non-existing" }] }

      it "expect to raise error" do
        error = assert_raises(Rdkafka::RdkafkaError) { resources_results }
        assert_match(/invalid_arg/, error.message)
      end
    end

    context "when trying to describe valid broker" do
      let(:resources) { [{ resource_type: 4, resource_name: "1" }] }

      it "describes the broker config" do
        results = resources_results

        assert_equal(1, results.size)
        assert_equal(4, results.first.type)
        assert_equal("1", results.first.name)
        assert_operator(results.first.configs.size, :>, 230)
        config = results.first.configs.find { |c| c.name == "log.cleaner.min.compaction.lag.ms" }

        refute_nil(config)
        assert_equal("0", config.value)
        refute_empty(results.first.configs.map(&:synonyms))
      end
    end

    context "when describing valid broker with topics in one request" do
      let(:resources) do
        [
          { resource_type: 4, resource_name: "1" },
          { resource_type: 2, resource_name: topic_name }
        ]
      end

      it "describes the broker and the topic config" do
        results = resources_results

        assert_equal(2, results.size)
        assert_equal(4, results.first.type)
        assert_equal("1", results.first.name)
        assert_operator(results.first.configs.size, :>, 230)
        config = results.first.configs.find { |c| c.name == "log.cleaner.min.compaction.lag.ms" }

        refute_nil(config)
        assert_equal("0", config.value)
        assert_equal(2, results.last.type)
        assert_equal(topic_name, results.last.name)
        assert_operator(results.last.configs.size, :>, 25)
        topic_config = results.last.configs.find { |c| c.name == "compression.type" }

        refute_nil(topic_config)
        assert_equal("producer", topic_config.value)
      end
    end
  end

  describe "incremental_alter_configs" do
    before do
      admin.create_topic(topic_name, 2, 1).wait
    end

    let(:resources_results) { admin.incremental_alter_configs(resources_with_configs).wait.resources }

    def topic_resources_with(name, value, op_type)
      [
        {
          resource_type: 2,
          resource_name: topic_name,
          configs: [
            {
              name: name,
              value: value,
              op_type: op_type
            }
          ]
        }
      ]
    end

    context "when a resource is missing a required key" do
      it "raises KeyError without orphaning the handle (parsed before any native allocation)" do
        registry = Rdkafka::Admin::IncrementalAlterConfigsHandle::REGISTRY

        assert_raises(KeyError) do
          admin.incremental_alter_configs([{ resource_type: 2, resource_name: topic_name }])
        end
        assert_empty(registry)
      end
    end

    context "when building the native resources raises after allocation" do
      it "frees the queue and AdminOptions and removes the handle instead of leaking them" do
        registry = Rdkafka::Admin::IncrementalAlterConfigsHandle::REGISTRY
        queues = []
        admin_options = []
        real_queue_destroy = Rdkafka::Bindings.method(:rd_kafka_queue_destroy)
        real_admin_options_destroy = Rdkafka::Bindings.method(:rd_kafka_AdminOptions_destroy)
        Rdkafka::Bindings.stubs(:rd_kafka_queue_destroy).with { |queue| queues << queue }
        Rdkafka::Bindings.stubs(:rd_kafka_AdminOptions_destroy).with { |options| admin_options << options }

        # A non-String resource name makes FFI::MemoryPointer.from_string raise mid-build, after
        # the queue and AdminOptions have already been allocated and the handle registered.
        assert_raises(TypeError) do
          admin.incremental_alter_configs([{ resource_type: 2, resource_name: 123, configs: [] }])
        end

        assert_equal(1, queues.size)
        assert_equal(1, admin_options.size)
        assert_empty(registry)
      ensure
        queues&.each { |queue| real_queue_destroy.call(queue) }
        admin_options&.each { |options| real_admin_options_destroy.call(options) }
      end

      it "raises a clean error instead of segfaulting on an empty resource name" do
        registry = Rdkafka::Admin::IncrementalAlterConfigsHandle::REGISTRY

        # librdkafka returns NULL from rd_kafka_ConfigResource_new for an empty name; passing/freeing
        # that NULL would segfault, so we expect a ConfigError and full cleanup instead.
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.incremental_alter_configs([{ resource_type: 2, resource_name: "", configs: [] }])
        end
        assert_match(/ConfigResource_new was NULL/, error.message)
        assert_empty(registry)
      end

      it "raises a clean error and frees the queue when AdminOptions creation returns NULL" do
        registry = Rdkafka::Admin::IncrementalAlterConfigsHandle::REGISTRY
        queues = []
        real_queue_destroy = Rdkafka::Bindings.method(:rd_kafka_queue_destroy)
        Rdkafka::Bindings.stubs(:rd_kafka_AdminOptions_new).returns(FFI::Pointer::NULL)
        Rdkafka::Bindings.stubs(:rd_kafka_queue_destroy).with { |queue| queues << queue }

        # Setting the opaque on a NULL AdminOptions would segfault; expect a ConfigError instead.
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.incremental_alter_configs(
            [{ resource_type: 2, resource_name: topic_name, configs: [] }]
          )
        end
        assert_match(/AdminOptions_new was NULL/, error.message)

        assert_equal(1, queues.size)
        assert_empty(registry)
      ensure
        queues&.each { |queue| real_queue_destroy.call(queue) }
      end
    end

    context "when altering one topic with one valid config via set" do
      let(:target_retention) { rand(86400002..86410001).to_s }

      let(:resources_with_configs) do
        topic_resources_with("delete.retention.ms", target_retention, 0)
      end

      it "sets the config" do
        results = resources_results

        assert_equal(1, results.size)
        assert_equal(2, results.first.type)
        assert_equal(topic_name, results.first.name)

        ret_config = wait_for_config_value(
          admin,
          resources: resources_with_configs,
          config_name: "delete.retention.ms",
          expected: target_retention
        )

        assert_equal(target_retention, ret_config.value)
      end
    end

    context "when altering one topic with one valid config via delete" do
      let(:target_retention) { rand(8640002..8650001).to_s }

      let(:resources_with_configs) do
        topic_resources_with("delete.retention.ms", target_retention, 1)
      end

      it "restores the default config" do
        results = resources_results

        assert_equal(1, results.size)
        assert_equal(2, results.first.type)
        assert_equal(topic_name, results.first.name)

        ret_config = wait_for_config_value(
          admin,
          resources: resources_with_configs,
          config_name: "delete.retention.ms",
          expected: "86400000"
        )

        assert_equal("86400000", ret_config.value)
      end
    end

    context "when altering one topic with one valid config via append" do
      let(:target_policy) { "compact" }
      let(:resources_with_configs) { topic_resources_with("cleanup.policy", target_policy, 2) }

      it "appends to the config" do
        results = resources_results

        assert_equal(1, results.size)
        assert_equal(2, results.first.type)
        assert_equal(topic_name, results.first.name)

        ret_config = wait_for_config_value(
          admin,
          resources: resources_with_configs,
          config_name: "cleanup.policy",
          expected: "delete,#{target_policy}"
        )

        assert_equal("delete,#{target_policy}", ret_config.value)
      end
    end

    context "when altering one topic with one valid config via subtrack" do
      let(:target_policy) { "delete" }
      let(:resources_with_configs) { topic_resources_with("cleanup.policy", target_policy, 3) }

      it "subtracts from the config" do
        results = resources_results

        assert_equal(1, results.size)
        assert_equal(2, results.first.type)
        assert_equal(topic_name, results.first.name)

        ret_config = wait_for_config_value(
          admin,
          resources: resources_with_configs,
          config_name: "cleanup.policy",
          expected: ""
        )

        assert_equal("", ret_config.value)
      end
    end

    context "when altering one topic with invalid config" do
      let(:resources_with_configs) { topic_resources_with("delete.retention.ms", "-10", 0) }

      it "expect to raise error" do
        error = assert_raises(Rdkafka::RdkafkaError) { resources_results }
        assert_match(/invalid_config/, error.message)
      end
    end

    context "with validate_only" do
      let(:configs) do
        admin
          .describe_configs([{ resource_type: 2, resource_name: topic_name }])
          .wait(max_wait_timeout_ms: 15_000)
          .resources
          .first
          .configs
          .to_h { |config| [config.name, config.value] }
      end

      it "expect to validate a valid change without applying it" do
        results = admin
          .incremental_alter_configs(
            topic_resources_with("delete.retention.ms", "86400001", 0),
            validate_only: true
          )
          .wait(max_wait_timeout_ms: 15_000)
          .resources

        assert_equal(1, results.size)
        assert_equal(2, results.first.type)
        assert_equal(topic_name, results.first.name)
        # The config read can race the alter, thus we wait a bit
        sleep(1)

        assert_equal("86400000", configs.fetch("delete.retention.ms"))
      end

      it "expect to report an out of bounds value without applying it" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          admin
            .incremental_alter_configs(topic_resources_with("delete.retention.ms", "-10", 0), validate_only: true)
            .wait(max_wait_timeout_ms: 15_000)
        end

        assert_match(/invalid_config/, error.message)
        # The config read can race the alter, thus we wait a bit
        sleep(1)

        assert_equal("86400000", configs.fetch("delete.retention.ms"))
      end
    end

    context "when a config entry is rejected locally (invalid op_type)" do
      let(:resources_with_configs) { topic_resources_with("delete.retention.ms", "1000", 99) }

      it "raises instead of silently dropping the entry and reporting success" do
        # rd_kafka_ConfigResource_add_incremental_config rejects the invalid op_type before the
        # request is sent, so this raises from the call itself (no #wait needed). Previously the
        # entry was silently dropped and the alter request reported success.
        error = assert_raises(Rdkafka::RdkafkaError) do
          admin.incremental_alter_configs(resources_with_configs)
        end
        assert_match(/invalid_arg/, error.message)
      end
    end
  end

  describe "#list_offsets" do
    context "when an offset specification is invalid" do
      it "raises ArgumentError before allocating the native list" do
        error = assert_raises(ArgumentError) do
          admin.list_offsets({ "t" => [{ partition: 0, offset: :nonsense }] })
        end
        assert_match(/Unknown offset specification/, error.message)
      end
    end

    context "when a partition spec is missing a required key" do
      it "raises KeyError before allocating the native list" do
        assert_raises(KeyError) do
          admin.list_offsets({ "t" => [{ offset: :earliest }] })
        end
      end
    end

    context "when querying offsets for an existing topic with messages" do
      let(:topic) { TestTopics.create }

      before do
        # Warm up every partition these tests query so their leaders are actually serving before
        # we ask for offsets. A ListOffsets request for a partition whose leader has been elected in
        # metadata but is not yet serving fails with not_leader_for_partition; the "multiple
        # partitions at once" test queries partition 1, which the old partition-0-only warmup
        # never established, so it raced leader election. Producing also gives these "with messages"
        # tests real data.
        warm_up_partitions(topic, 0, 1)
      end

      it "returns earliest offsets" do
        report = admin.list_offsets(
          { topic => [{ partition: 0, offset: :earliest }] }
        ).wait(max_wait_timeout_ms: 15_000)

        assert_kind_of(Rdkafka::Admin::ListOffsetsReport, report)
        assert_operator(report.offsets.length, :>=, 1)

        first = report.offsets.first

        assert_equal(topic, first[:topic])
        assert_equal(0, first[:partition])
        assert_operator(first[:offset], :>=, 0)
      end

      it "returns latest offsets" do
        report = admin.list_offsets(
          { topic => [{ partition: 0, offset: :latest }] }
        ).wait(max_wait_timeout_ms: 15_000)

        assert_operator(report.offsets.length, :>=, 1)

        first = report.offsets.first

        assert_equal(topic, first[:topic])
        assert_equal(0, first[:partition])
        assert_operator(first[:offset], :>=, 0)
      end

      it "returns offsets for multiple partitions at once" do
        report = admin.list_offsets(
          { topic => [
            { partition: 0, offset: :earliest },
            { partition: 1, offset: :latest }
          ] }
        ).wait(max_wait_timeout_ms: 15_000)

        assert_equal(2, report.offsets.length)
        assert_equal([0, 1], report.offsets.map { |o| o[:partition] }.sort)
      end

      it "returns offsets with read_committed isolation level" do
        report = admin.list_offsets(
          { topic => [{ partition: 0, offset: :latest }] },
          isolation_level: Rdkafka::Bindings::RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED
        ).wait(max_wait_timeout_ms: 15_000)

        assert_equal(1, report.offsets.length)
      end
    end

    context "when querying offsets by timestamp" do
      let(:topic) { TestTopics.create }

      # Warm up partition 0 so its leader is serving before the query (see warm_up_partitions).
      before do
        warm_up_partitions(topic, 0)
      end

      it "returns offsets for a given timestamp" do
        # Use a timestamp of 0 (epoch) to get earliest messages.
        report = admin.list_offsets(
          { topic => [{ partition: 0, offset: 0 }] }
        ).wait(max_wait_timeout_ms: 15_000)

        assert_equal(1, report.offsets.length)
        first = report.offsets.first

        assert_equal(topic, first[:topic])
        assert_equal(0, first[:partition])
      end
    end

    context "when admin is closed" do
      it "raises ClosedAdminError" do
        admin.close
        assert_raises(Rdkafka::ClosedAdminError) do
          admin.list_offsets({ "topic" => [{ partition: 0, offset: :earliest }] })
        end
      end
    end

    context "edge case" do
      context "where we are unable to get the background queue" do
        before do
          Rdkafka::Bindings.stubs(:rd_kafka_queue_get_background).returns(FFI::Pointer::NULL)
        end

        it "raises an exception" do
          error = assert_raises(Rdkafka::Config::ConfigError) do
            admin.list_offsets({ "topic" => [{ partition: 0, offset: :earliest }] })
          end
          assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
        end
      end

      context "where rd_kafka_ListOffsets raises an exception" do
        before do
          Rdkafka::Bindings.stubs(:rd_kafka_ListOffsets).raises(RuntimeError, "oops")
        end

        it "raises an exception" do
          error = assert_raises(RuntimeError) do
            admin.list_offsets({ "topic" => [{ partition: 0, offset: :earliest }] })
          end
          assert_match(/oops/, error.message)
        end
      end
    end

    context "with invalid offset specification" do
      it "raises ArgumentError for unknown symbol" do
        error = assert_raises(ArgumentError) do
          admin.list_offsets({ "topic" => [{ partition: 0, offset: :unknown }] })
        end
        assert_match(/Unknown offset specification/, error.message)
      end
    end
  end

  describe "#delete_topic" do
    describe "called with invalid input" do
      # https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/internals/Topic.java#L29
      # public static final String LEGAL_CHARS = "[a-zA-Z0-9._-]";
      describe "with an invalid topic name" do
        let(:topic_name) { "[!@#]" }

        it "raises an exception" do
          delete_topic_handle = admin.delete_topic(topic_name)
          ex = assert_raises(Rdkafka::RdkafkaError) do
            delete_topic_handle.wait(max_wait_timeout_ms: 15_000)
          end
          assert_match(/Broker: Unknown topic or partition \(unknown_topic_or_part\)/, ex.message)
          assert_match(/Broker: Unknown topic or partition/, ex.broker_message)
        end
      end

      describe "with the name of a topic that does not exist" do
        it "raises an exception" do
          delete_topic_handle = admin.delete_topic(topic_name)
          ex = assert_raises(Rdkafka::RdkafkaError) do
            delete_topic_handle.wait(max_wait_timeout_ms: 15_000)
          end
          assert_match(/Broker: Unknown topic or partition \(unknown_topic_or_part\)/, ex.message)
          assert_match(/Broker: Unknown topic or partition/, ex.broker_message)
        end
      end
    end

    context "edge case" do
      context "where we are unable to get the background queue" do
        before do
          Rdkafka::Bindings.stubs(:rd_kafka_queue_get_background).returns(FFI::Pointer::NULL)
        end

        it "raises an exception" do
          error = assert_raises(Rdkafka::Config::ConfigError) do
            admin.delete_topic(topic_name)
          end
          assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
        end
      end

      context "where rd_kafka_DeleteTopics raises an exception" do
        before do
          Rdkafka::Bindings.stubs(:rd_kafka_DeleteTopics).raises(RuntimeError, "oops")
        end

        it "raises an exception" do
          error = assert_raises(RuntimeError) do
            admin.delete_topic(topic_name)
          end
          assert_match(/oops/, error.message)
        end
      end
    end

    it "deletes a topic with timeouts" do
      admin.create_topic(topic_name, 1, 1).wait(max_wait_timeout_ms: 15_000)

      delete_topic_report = admin
        .delete_topic(topic_name, operation_timeout_ms: 30_000, request_timeout_ms: 30_000)
        .wait(max_wait_timeout_ms: 15_000)

      assert_nil(delete_topic_report.error_string)
      assert_equal(topic_name, delete_topic_report.result_name)
    end

    it "raises when the request timeout is out of range" do
      error = assert_raises(Rdkafka::RdkafkaError) do
        admin.delete_topic(topic_name, request_timeout_ms: 3_600_001)
      end
      assert_match(/invalid_arg/, error.message)
    end

    it "raises when the operation timeout is out of range" do
      error = assert_raises(Rdkafka::RdkafkaError) do
        admin.delete_topic(topic_name, operation_timeout_ms: -2)
      end
      assert_match(/invalid_arg/, error.message)
    end

    it "deletes a topic that was newly created" do
      create_topic_handle = admin.create_topic(topic_name, topic_partition_count, topic_replication_factor)
      create_topic_report = create_topic_handle.wait(max_wait_timeout_ms: 15_000)

      assert_nil(create_topic_report.error_string)
      assert_equal(topic_name, create_topic_report.result_name)

      # Retry topic deletion a few times. On CI Kafka seems to not
      # always be ready for it immediately
      delete_topic_report = nil
      10.times do |i|
        delete_topic_handle = admin.delete_topic(topic_name)
        delete_topic_report = delete_topic_handle.wait(max_wait_timeout_ms: 15_000)
        break
      rescue Rdkafka::RdkafkaError => ex
        if i > 3
          raise ex
        end
      end

      assert_nil(delete_topic_report.error_string)
      assert_equal(topic_name, delete_topic_report.result_name)
    end
  end

  describe "#ACL tests for topic resource" do
    before do
      # create topic for testing acl
      create_topic_handle = admin.create_topic(resource_name, topic_partition_count, topic_replication_factor)
      create_topic_handle.wait(max_wait_timeout_ms: 15_000)
    end

    after do
      # delete acl
      delete_acl_handle = admin.delete_acl(resource_type: resource_type, resource_name: resource_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
      delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

      # delete topic that was created for testing acl
      delete_topic_handle = admin.delete_topic(resource_name)
      delete_topic_handle.wait(max_wait_timeout_ms: 15_000)
    end

    let(:non_existing_resource_name) { TestTopics.unique }

    describe "#create_acl" do
      it "create acl for a topic that does not exist" do
        # acl creation for resources that does not exist will still get created successfully.
        create_acl_handle = admin.create_acl(resource_type: resource_type, resource_name: non_existing_resource_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)

        # delete the acl that was created for a non existing topic"
        delete_acl_handle = admin.delete_acl(resource_type: resource_type, resource_name: non_existing_resource_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        delete_acl_report = delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, delete_acl_handle[:response])
        assert_equal(1, delete_acl_report.deleted_acls.size)
      end

      it "creates a acl for topic that was newly created" do
        create_acl_handle = admin.create_acl(resource_type: resource_type, resource_name: resource_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)
      end
    end

    describe "#describe_acl" do
      it "describe acl of a topic that does not exist" do
        describe_acl_handle = admin.describe_acl(resource_type: resource_type, resource_name: non_existing_resource_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        describe_acl_report = describe_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, describe_acl_handle[:response])
        assert_equal(0, describe_acl_report.acls.size)
      end

      it "create acls and describe the newly created acls" do
        acl_names = [TestTopics.unique, TestTopics.unique]

        # create_acl
        acl_names.each do |acl_name|
          create_acl_handle = admin.create_acl(resource_type: resource_type, resource_name: acl_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
          create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
          assert_equal("", create_acl_report.rdkafka_response_string)
        end

        # describe_acl - poll each ACL by its specific name. The broker's
        # authorizer cache can lag the create_acl ACK by a few seconds on
        # fast runners, and by much longer on QEMU-emulated aarch64 CI
        # runners, so a single describe with a shared filter is unreliable.
        # Polling each name individually is deterministic and robust to
        # leftover state from other tests running in the same process.
        acl_names.each do |acl_name|
          found = false
          60.times do
            handle = admin.describe_acl(resource_type: resource_type, resource_name: acl_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
            report = handle.wait(max_wait_timeout_ms: 15_000)
            if report.acls.any? { |a| a.matching_acl_resource_name == acl_name }
              found = true
              break
            end
            sleep(1)
          end

          assert(found, "Expected ACL for #{acl_name} to become visible")
        end

        # Clean up created ACLs to avoid leaking state to other tests
        acl_names.each do |acl_name|
          delete_acl_handle = admin.delete_acl(resource_type: resource_type, resource_name: acl_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
          delete_acl_handle.wait(max_wait_timeout_ms: 15_000)
        end
      end
    end

    describe "#delete_acl" do
      it "delete acl of a topic that does not exist" do
        delete_acl_handle = admin.delete_acl(resource_type: resource_type, resource_name: non_existing_resource_name, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        delete_acl_report = delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, delete_acl_handle[:response])
        assert_equal(0, delete_acl_report.deleted_acls.size)
      end

      it "create an acl and delete the newly created acl" do
        # Clean up any leftover ACLs from previous runs with matching filters
        begin
          cleanup_handle = admin.delete_acl(resource_type: resource_type, resource_name: nil, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
          cleanup_handle.wait(max_wait_timeout_ms: 15_000)
        rescue
          # Ignore errors if no ACLs to clean up
        end

        # Store resource names so we can verify they were deleted
        resource_name_1 = TestTopics.unique
        resource_name_2 = TestTopics.unique

        # create_acl
        create_acl_handle = admin.create_acl(resource_type: resource_type, resource_name: resource_name_1, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)

        create_acl_handle = admin.create_acl(resource_type: resource_type, resource_name: resource_name_2, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)

        # delete_acl - resource_name nil - to delete all acls with any resource name and matching all other filters.
        delete_acl_handle = admin.delete_acl(resource_type: resource_type, resource_name: nil, resource_pattern_type: resource_pattern_type, principal: principal, host: host, operation: operation, permission_type: permission_type)
        delete_acl_report = delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, delete_acl_handle[:response])
        assert_equal(2, delete_acl_report.deleted_acls.length)
      end
    end
  end

  describe "#ACL tests for transactional_id" do
    after do
      # Clean up any ACLs that might have been created during tests

      delete_acl_handle = admin.delete_acl(
        resource_type: transactional_id_resource_type,
        resource_name: nil,
        resource_pattern_type: transactional_id_resource_pattern_type,
        principal: transactional_id_principal,
        host: transactional_id_host,
        operation: transactional_id_operation,
        permission_type: transactional_id_permission_type
      )
      delete_acl_handle.wait(max_wait_timeout_ms: 15_000)
    rescue
      # Ignore cleanup errors
    end

    let(:transactional_id_resource_name) { TestTopics.unique }
    let(:non_existing_transactional_id) { TestTopics.unique }
    let(:transactional_id_resource_type) { Rdkafka::Bindings::RD_KAFKA_RESOURCE_TRANSACTIONAL_ID }

    let(:transactional_id_resource_pattern_type) do
      Rdkafka::Bindings::RD_KAFKA_RESOURCE_PATTERN_LITERAL
    end

    let(:transactional_id_principal) { "User:test-user" }
    let(:transactional_id_host) { "*" }
    let(:transactional_id_operation) { Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_WRITE }
    let(:transactional_id_permission_type) { Rdkafka::Bindings::RD_KAFKA_ACL_PERMISSION_TYPE_ALLOW }

    describe "#create_acl" do
      it "creates acl for a transactional_id" do
        create_acl_handle = admin.create_acl(
          resource_type: transactional_id_resource_type,
          resource_name: transactional_id_resource_name,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)
      end

      it "creates acl for a non-existing transactional_id" do
        # ACL creation for transactional_ids that don't exist will still get created successfully
        create_acl_handle = admin.create_acl(
          resource_type: transactional_id_resource_type,
          resource_name: non_existing_transactional_id,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)

        # Clean up the ACL that was created for the non-existing transactional_id
        delete_acl_handle = admin.delete_acl(
          resource_type: transactional_id_resource_type,
          resource_name: non_existing_transactional_id,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        delete_acl_report = delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, delete_acl_handle[:response])
        assert_equal(1, delete_acl_report.deleted_acls.size)
      end
    end

    describe "#describe_acl" do
      it "describes acl of a transactional_id that does not exist" do
        describe_acl_handle = admin.describe_acl(
          resource_type: transactional_id_resource_type,
          resource_name: non_existing_transactional_id,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        describe_acl_report = describe_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, describe_acl_handle[:response])
        assert_equal(0, describe_acl_report.acls.size)
      end

      it "creates acls and describes the newly created transactional_id acls" do
        acl_names = [TestTopics.unique, TestTopics.unique]

        # Create both ACLs
        acl_names.each do |acl_name|
          create_acl_handle = admin.create_acl(
            resource_type: transactional_id_resource_type,
            resource_name: acl_name,
            resource_pattern_type: transactional_id_resource_pattern_type,
            principal: transactional_id_principal,
            host: transactional_id_host,
            operation: transactional_id_operation,
            permission_type: transactional_id_permission_type
          )
          create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
          assert_equal("", create_acl_report.rdkafka_response_string)
        end

        # describe_acl - poll each ACL by its specific name. The broker's
        # authorizer cache can lag the create_acl ACK by a few seconds on
        # fast runners, and by much longer on QEMU-emulated aarch64 CI
        # runners, so a single describe with a shared filter is unreliable.
        acl_names.each do |acl_name|
          found = false
          60.times do
            handle = admin.describe_acl(
              resource_type: transactional_id_resource_type,
              resource_name: acl_name,
              resource_pattern_type: transactional_id_resource_pattern_type,
              principal: transactional_id_principal,
              host: transactional_id_host,
              operation: transactional_id_operation,
              permission_type: transactional_id_permission_type
            )
            report = handle.wait(max_wait_timeout_ms: 15_000)
            if report.acls.any? { |a| a.matching_acl_resource_name == acl_name }
              found = true
              break
            end
            sleep(1)
          end

          assert(found, "Expected transactional_id ACL for #{acl_name} to become visible")
        end

        # Clean up created ACLs to avoid leaking state to other tests
        acl_names.each do |acl_name|
          delete_acl_handle = admin.delete_acl(
            resource_type: transactional_id_resource_type,
            resource_name: acl_name,
            resource_pattern_type: transactional_id_resource_pattern_type,
            principal: transactional_id_principal,
            host: transactional_id_host,
            operation: transactional_id_operation,
            permission_type: transactional_id_permission_type
          )
          delete_acl_handle.wait(max_wait_timeout_ms: 15_000)
        end
      end
    end

    describe "#delete_acl" do
      it "deletes acl of a transactional_id that does not exist" do
        delete_acl_handle = admin.delete_acl(
          resource_type: transactional_id_resource_type,
          resource_name: non_existing_transactional_id,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        delete_acl_report = delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, delete_acl_handle[:response])
        assert_equal(0, delete_acl_report.deleted_acls.size)
      end

      it "creates transactional_id acls and deletes the newly created acls" do
        # Create first ACL
        create_acl_handle = admin.create_acl(
          resource_type: transactional_id_resource_type,
          resource_name: TestTopics.unique,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)

        # Create second ACL
        create_acl_handle = admin.create_acl(
          resource_type: transactional_id_resource_type,
          resource_name: TestTopics.unique,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        create_acl_report = create_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, create_acl_report.rdkafka_response)
        assert_equal("", create_acl_report.rdkafka_response_string)

        # Delete ACLs - resource_name nil to delete all ACLs with any resource name and matching all other filters
        delete_acl_handle = admin.delete_acl(
          resource_type: transactional_id_resource_type,
          resource_name: nil,
          resource_pattern_type: transactional_id_resource_pattern_type,
          principal: transactional_id_principal,
          host: transactional_id_host,
          operation: transactional_id_operation,
          permission_type: transactional_id_permission_type
        )
        delete_acl_report = delete_acl_handle.wait(max_wait_timeout_ms: 15_000)

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, delete_acl_handle[:response])
        assert_equal(2, delete_acl_report.deleted_acls.length)
      end
    end
  end

  describe("Group tests") do
    describe "#list_consumer_group_offsets" do
      before do
        admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)
        producer.produce(topic: topic_name, payload: "test", key: "test").wait(max_wait_timeout_ms: 15_000)

        consumer.subscribe(topic_name)
        wait_for_assignment(consumer)
        consumer.commit(seed_tpl)
        consumer.close
      end

      after { producer.close }

      let(:consumer_config) { rdkafka_consumer_config("group.id": group_name) }
      let(:producer) { rdkafka_producer_config.producer }
      let(:consumer) { consumer_config.consumer }

      # Partition 2 gets no commit, so a request for it shows how a missing offset is reported
      let(:seed_tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(topic_name, 0 => 3, 1 => 5)
        end
      end

      def offsets_by_partition(report)
        report.partitions.to_h { |part| [part[:partition], part[:offset]] }
      end

      it "reads every committed offset of the group when no partitions are given" do
        report = admin.list_consumer_group_offsets(group_name).wait(max_wait_timeout_ms: 30_000)

        assert_equal(group_name, report.group_name)
        report.partitions.each { |part| assert_equal(topic_name, part[:topic]) }
        report.partitions.each { |part| assert_nil(part[:error]) }
        assert_equal({ 0 => 3, 1 => 5 }, offsets_by_partition(report))
      end

      it "reads only the requested partitions and reports a missing commit as nil" do
        tpl = Rdkafka::Consumer::TopicPartitionList.new.tap { |list| list.add_topic(topic_name, [1, 2]) }

        report = admin
          .list_consumer_group_offsets(group_name, topic_partition_list: tpl)
          .wait(max_wait_timeout_ms: 30_000)

        assert_equal({ 1 => 5, 2 => nil }, offsets_by_partition(report))
        report.partitions.each { |part| assert_nil(part[:error]) }
      end

      it "returns the committed metadata" do
        tpl = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(
            topic_name,
            [Rdkafka::Consumer::Partition.new(0, 7, Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, "meta-0")]
          )
        end

        committer = consumer_config.consumer

        begin
          committer.subscribe(topic_name)
          wait_for_assignment(committer)
          committer.commit(tpl)
        ensure
          committer.close
        end

        report = admin.list_consumer_group_offsets(group_name).wait(max_wait_timeout_ms: 30_000)
        partition = report.partitions.find { |part| part[:partition] == 0 }

        assert_equal(7, partition[:offset])
        assert_equal("meta-0", partition[:metadata])
      end

      it "returns the same offsets with require_stable_offsets when no transaction is open" do
        report = admin
          .list_consumer_group_offsets(group_name, require_stable_offsets: true)
          .wait(max_wait_timeout_ms: 30_000)

        assert_equal({ 0 => 3, 1 => 5 }, offsets_by_partition(report))
      end

      context "when a transaction that commits offsets is still open" do
        before do
          member.subscribe(topic_name)
          wait_for_assignment(member)

          transactional_producer.init_transactions
          transactional_producer.begin_transaction
          transactional_producer.send_offsets_to_transaction(
            member,
            Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
              list.add_topic_and_partitions_with_offsets(topic_name, 0 => 9)
            end
          )
        end

        after do
          transactional_producer.abort_transaction
          transactional_producer.close
          member.close
        end

        let(:transactional_producer) do
          rdkafka_producer_config("transactional.id": TestTopics.unique).producer
        end

        let(:member) { consumer_config.consumer }

        it "returns the last stable offsets without require_stable_offsets" do
          report = admin.list_consumer_group_offsets(group_name).wait(max_wait_timeout_ms: 30_000)

          assert_equal({ 0 => 3, 1 => 5 }, offsets_by_partition(report))
        end

        it "raises unstable_offset_commit with require_stable_offsets" do
          error = assert_raises(Rdkafka::RdkafkaError) do
            admin
              .list_consumer_group_offsets(group_name, require_stable_offsets: true)
              .wait(max_wait_timeout_ms: 30_000)
          end
          assert_match(/unstable_offset_commit/, error.message)
        end
      end

      it "does not join the group it reads" do
        admin.list_consumer_group_offsets(group_name).wait(max_wait_timeout_ms: 30_000)

        description = describe_consumer_groups_settled(admin, [group_name]).groups.first

        assert_empty(description[:members])
      end

      context "when the group does not exist" do
        let(:unknown_group) { TestTopics.unique }

        it "returns no partitions" do
          report = admin.list_consumer_group_offsets(unknown_group).wait(max_wait_timeout_ms: 30_000)

          assert_equal(unknown_group, report.group_name)
          assert_empty(report.partitions)
        end

        it "returns nil offsets for requested partitions" do
          tpl = Rdkafka::Consumer::TopicPartitionList.new.tap { |list| list.add_topic(topic_name, [0, 1]) }

          report = admin
            .list_consumer_group_offsets(unknown_group, topic_partition_list: tpl)
            .wait(max_wait_timeout_ms: 30_000)

          assert_equal({ 0 => nil, 1 => nil }, offsets_by_partition(report))
        end
      end

      context "when the partition list is empty" do
        it "raises invalid_arg" do
          error = assert_raises(Rdkafka::RdkafkaError) do
            admin
              .list_consumer_group_offsets(group_name, topic_partition_list: Rdkafka::Consumer::TopicPartitionList.new)
              .wait(max_wait_timeout_ms: 30_000)
          end
          assert_match(/invalid_arg/, error.message)
        end
      end
    end

    describe "#alter_consumer_group_offsets" do
      before do
        admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)
        producer.produce(topic: topic_name, payload: "test", key: "test").wait(max_wait_timeout_ms: 15_000)
      end

      after { producer.close }

      let(:consumer_config) { rdkafka_consumer_config("group.id": group_name) }
      let(:producer) { rdkafka_producer_config.producer }
      let(:consumer) { consumer_config.consumer }

      # Seeded offset and target offset differ, so the alter has an observable effect
      let(:seed_tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(topic_name, 0 => 1)
        end
      end

      let(:tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(topic_name, 0 => 4)
        end
      end

      let(:query_tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap { |list| list.add_topic(topic_name, [0]) }
      end

      context "when the group is empty" do
        before do
          consumer.subscribe(topic_name)
          wait_for_assignment(consumer)
          # Commit an explicit list rather than the stored offsets: a bare `commit` only has
          # something to commit if a poll happened to return a message first, which is a race
          # the slower CI runners lose (`no_offset`).
          consumer.commit(seed_tpl)
          # The group has to be empty for Kafka to accept an external alter, so the member
          # that created the offsets must be gone before we touch them.
          consumer.close
        end

        it "sets the committed offsets for the requested partitions" do
          report = admin.alter_consumer_group_offsets(group_name, tpl).wait(max_wait_timeout_ms: 30_000)

          assert_equal(group_name, report.group_name)
          report.partitions.each { |part| assert_nil(part[:error]) }
          assert_equal(topic_name, report.partitions.first[:topic])
          assert_equal(0, report.partitions.first[:partition])

          # Read the offset back from the broker: the report saying "no error" is not evidence
          # that anything moved, and the seed was a different offset on purpose.
          verifier = consumer_config.consumer

          begin
            assert_equal(4, verifier.committed(query_tpl).to_h[topic_name][0].offset)
          ensure
            verifier.close
          end
        end
      end

      context "when the group still has active members" do
        before do
          consumer.subscribe(topic_name)
          wait_for_assignment(consumer)
          consumer.commit(seed_tpl)
        end

        after { consumer.close }

        # A rejected alter must not look like a success.
        it "raises rather than reporting success" do
          ex = assert_raises(Rdkafka::RdkafkaError) do
            admin.alter_consumer_group_offsets(group_name, tpl).wait(max_wait_timeout_ms: 60_000)
          end
          assert_match(/group_not_empty|unknown_member_id|not_coordinator/, ex.message)
        end
      end
    end

    describe "#delete_consumer_group_offsets" do
      before do
        admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)
        producer.produce(topic: topic_name, payload: "test", key: "test").wait(max_wait_timeout_ms: 15_000)

        consumer.subscribe(topic_name)
        wait_for_assignment(consumer)
        # See the note above: commit an explicit list so seeding does not depend on a fetch.
        consumer.commit(seed_tpl)
        consumer.close
      end

      after { producer.close }

      let(:consumer_config) { rdkafka_consumer_config("group.id": group_name) }
      let(:producer) { rdkafka_producer_config.producer }
      let(:consumer) { consumer_config.consumer }

      # Deletes partition 0 only; partition 1 is seeded too so "only" is actually tested
      let(:tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap { |list| list.add_topic(topic_name, [0]) }
      end

      # The list above deletes by partition and carries no offsets, so seeding needs its own
      let(:seed_tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(topic_name, 0 => 3, 1 => 5)
        end
      end

      let(:query_tpl) do
        Rdkafka::Consumer::TopicPartitionList.new.tap { |list| list.add_topic(topic_name, [0, 1]) }
      end

      it "deletes the offsets for the requested partitions only, leaving the group in place" do
        report = admin.delete_consumer_group_offsets(group_name, tpl).wait(max_wait_timeout_ms: 30_000)

        assert_equal(group_name, report.group_name)
        report.partitions.each { |part| assert_nil(part[:error]) }
        assert_equal([0], report.partitions.map { |part| part[:partition] })

        # Read back rather than trusting the report: partition 0 loses its offset (the list
        # surfaces an unset one as nil), partition 1 was not in the request and has to keep the
        # one it was seeded with - that pair is what "only" in the name claims.
        verifier = consumer_config.consumer

        begin
          committed = verifier.committed(query_tpl).to_h[topic_name]

          assert_nil(committed[0].offset)
          assert_equal(5, committed[1].offset)
        ensure
          verifier.close
        end

        # The group itself survives - this is the partition scoped sibling of #delete_group.
        assert_equal(group_name, admin.delete_group(group_name).wait(max_wait_timeout_ms: 30_000).result_name)
      end
    end

    describe "#delete_group" do
      describe("with an existing group") do
        before do
          # Create a topic, post a message to it, consume it and commit offsets, this will create a group that we can then delete.
          admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)

          producer.produce(topic: topic_name, payload: "test", key: "test").wait(max_wait_timeout_ms: 15_000)

          consumer.subscribe(topic_name)
          wait_for_assignment(consumer)
          message = nil

          10.times do
            message ||= consumer.poll(100)
          end

          refute_nil(message)

          consumer.commit
          consumer.close
        end

        after do
          producer.close
          consumer.close
        end

        let(:consumer_config) { rdkafka_consumer_config("group.id": group_name) }
        let(:producer) { rdkafka_producer_config.producer }
        let(:consumer) { consumer_config.consumer }

        it "deletes the group" do
          delete_group_handle = admin.delete_group(group_name)
          report = delete_group_handle.wait(max_wait_timeout_ms: 30_000)

          assert_equal(group_name, report.result_name)
        end
      end

      describe "called with invalid input" do
        describe "with the name of a group that does not exist" do
          it "raises an exception" do
            delete_group_handle = admin.delete_group(group_name)

            # The wait has to outlast librdkafka's own DeleteGroups operation budget (the admin
            # request timeout defaults to socket.timeout.ms, 60s): during coordinator lookup or
            # churn on a loaded broker the client legitimately retries within that budget, and a
            # shorter Ruby-side wait gives up first with a WaitTimeoutError, leaking the
            # still-pending handle. Past the budget librdkafka resolves the handle itself either
            # with the broker answer or with a local timeout error.
            ex = assert_raises(Rdkafka::RdkafkaError) do
              delete_group_handle.wait(max_wait_timeout_ms: 90_000)
            end
            assert_match(/group_id_not_found|not_coordinator/, ex.message)
          end
        end
      end
    end

    describe "#describe_consumer_groups" do
      describe "with an active group" do
        before do
          admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)

          consumer.subscribe(topic_name)
          wait_for_assignment(consumer)
        end

        after { consumer.close }

        let(:consumer) do
          rdkafka_consumer_config("group.id": group_name, "client.id": "describe-spec").consumer
        end

        it "returns the group state, coordinator and members with their assignment" do
          report = admin.describe_consumer_groups([group_name]).wait(max_wait_timeout_ms: 30_000)

          assert_kind_of(Rdkafka::Admin::DescribeConsumerGroupsReport, report)
          assert_equal(1, report.groups.size)

          group = report.groups.first

          assert_equal(group_name, group[:group_id])
          assert_nil(group[:error])
          assert_same(false, group[:is_simple_consumer_group])
          assert_equal(Rdkafka::Bindings::RD_KAFKA_CONSUMER_GROUP_STATE_STABLE, group[:state])
          assert_equal("Stable", group[:state_name])
          assert_equal(Rdkafka::Bindings::RD_KAFKA_CONSUMER_GROUP_TYPE_CLASSIC, group[:type])
          assert_equal("Classic", group[:type_name])
          assert_kind_of(String, group[:partition_assignor])
          assert_kind_of(Integer, group[:coordinator][:id])
          assert_kind_of(String, group[:coordinator][:host])
          assert_kind_of(Integer, group[:coordinator][:port])
          assert_nil(group[:authorized_operations])
          assert_equal(1, group[:members].size)

          member = group[:members].first

          assert_equal(consumer.member_id, member[:member_id])
          assert_equal("describe-spec", member[:client_id])
          assert_nil(member[:group_instance_id])
          assert_kind_of(String, member[:host])
          assert_equal({ topic_name => (0...topic_partition_count).to_a }, member[:assignment])
          assert_nil(member[:target_assignment])
        end

        it "returns the authorized operations when requested" do
          report = admin
            .describe_consumer_groups([group_name], include_authorized_operations: true)
            .wait(max_wait_timeout_ms: 30_000)

          assert_includes(report.groups.first[:authorized_operations], Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_DESCRIBE)
        end
      end

      describe "with an active consumer protocol (KIP-848) group" do
        before do
          admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)

          consumer.subscribe(topic_name)
          wait_for_assignment(consumer)
        end

        after { consumer.close }

        let(:consumer) do
          rdkafka_consumer_config("group.id": group_name, "group.protocol": "consumer").consumer
        end

        it "returns the group type and the member target assignment" do
          report = admin.describe_consumer_groups([group_name]).wait(max_wait_timeout_ms: 30_000)

          group = report.groups.first

          assert_nil(group[:error])
          assert_equal(Rdkafka::Bindings::RD_KAFKA_CONSUMER_GROUP_TYPE_CONSUMER, group[:type])
          assert_equal("Consumer", group[:type_name])
          assert_equal(1, group[:members].size)
          assert_equal({ topic_name => (0...topic_partition_count).to_a }, group[:members].first[:target_assignment])
        end
      end

      describe "with a group that does not exist" do
        it "reports it as dead with no members" do
          report = describe_consumer_groups_settled(admin, [group_name])

          group = report.groups.first

          assert_equal(group_name, group[:group_id])
          assert_nil(group[:error])
          assert_equal(Rdkafka::Bindings::RD_KAFKA_CONSUMER_GROUP_STATE_DEAD, group[:state])
          assert_empty(group[:members])
        end
      end

      describe "with several group ids" do
        it "reports every requested group in request order" do
          other_group_name = TestTopics.unique

          report = describe_consumer_groups_settled(admin, [group_name, other_group_name])

          assert_equal([group_name, other_group_name], report.groups.map { |group| group[:group_id] })
        end
      end

      describe "with no group ids" do
        it "raises an invalid argument error" do
          handle = admin.describe_consumer_groups([])

          error = assert_raises(Rdkafka::RdkafkaError) do
            handle.wait(max_wait_timeout_ms: 15_000)
          end
          assert_match(/invalid_arg/, error.message)
        end
      end

      context "when admin is closed" do
        it "raises ClosedAdminError" do
          admin.close

          error = assert_raises(Rdkafka::ClosedAdminError) { admin.describe_consumer_groups([group_name]) }
          assert_match(/describe_consumer_groups/, error.message)
        end
      end
    end
  end

  describe "#describe_cluster" do
    it "returns the cluster id, the controller and the broker nodes" do
      report = admin.describe_cluster.wait(max_wait_timeout_ms: 15_000)

      assert_kind_of(Rdkafka::Admin::DescribeClusterReport, report)
      assert_kind_of(String, report.cluster_id)
      refute_empty(report.cluster_id)
      assert_equal([broker_node], report.nodes)
      assert_equal(broker_node, report.controller)
      assert_nil(report.authorized_operations)
    end

    it "returns the authorized operations when requested" do
      report = admin.describe_cluster(include_authorized_operations: true).wait(max_wait_timeout_ms: 15_000)

      assert_includes(report.authorized_operations, Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_DESCRIBE)
    end

    it "raises when the admin is closed" do
      admin.close

      error = assert_raises(Rdkafka::ClosedAdminError) { admin.describe_cluster }
      assert_match(/describe_cluster/, error.message)
    end
  end

  describe "#describe_topics" do
    before do
      admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)
    end

    it "describes an existing topic" do
      report = admin.describe_topics([topic_name]).wait(max_wait_timeout_ms: 15_000)

      assert_kind_of(Rdkafka::Admin::DescribeTopicsReport, report)
      assert_equal(1, report.topics.size)

      topic = report.topics.first

      assert_equal(topic_name, topic[:name])
      assert_nil(topic[:error])
      assert_kind_of(String, topic[:topic_id])
      refute_empty(topic[:topic_id])
      assert_same(false, topic[:is_internal])
      assert_nil(topic[:authorized_operations])
      assert_equal([0, 1, 2], topic[:partitions].map { |partition| partition[:partition] })
      topic[:partitions].each do |partition|
        assert_equal(broker_node, partition[:leader])
        assert_equal([broker_node], partition[:replicas])
        assert_equal([broker_node], partition[:isr])
      end
    end

    it "returns the authorized operations when requested" do
      report = admin.describe_topics([topic_name], include_authorized_operations: true).wait(max_wait_timeout_ms: 15_000)

      assert_includes(report.topics.first[:authorized_operations], Rdkafka::Bindings::RD_KAFKA_ACL_OPERATION_READ)
    end

    it "returns a per-topic error for a topic that does not exist" do
      missing_topic_name = TestTopics.unique

      report = admin.describe_topics([topic_name, missing_topic_name]).wait(max_wait_timeout_ms: 15_000)
      topics = report.topics.to_h { |topic| [topic[:name], topic] }

      assert_nil(topics[topic_name][:error])
      assert_kind_of(Rdkafka::RdkafkaError, topics[missing_topic_name][:error])
      assert_equal(:unknown_topic_or_part, topics[missing_topic_name][:error].code)
      assert_empty(topics[missing_topic_name][:partitions])
      assert_nil(topics[missing_topic_name][:topic_id])
    end

    it "returns no topics for an empty list" do
      assert_equal([], admin.describe_topics([]).wait(max_wait_timeout_ms: 15_000).topics)
    end

    it "raises before registering a handle when topic names are not an Array of Strings" do
      assert_raises(ArgumentError) { admin.describe_topics(topic_name) }
      assert_raises(ArgumentError) { admin.describe_topics([1]) }
      assert_empty(Rdkafka::Admin::DescribeTopicsHandle::REGISTRY)
    end
  end

  describe "#delete_records" do
    before do
      admin.create_topic(topic_name, 1, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)

      5.times { |i| producer.produce(topic: topic_name, payload: "message-#{i}").wait(max_wait_timeout_ms: 15_000) }
    end

    after do
      producer.close
      consumer.close
    end

    let(:producer) { rdkafka_producer_config.producer }
    let(:consumer) { rdkafka_consumer_config.consumer }

    it "deletes messages before the given offset and reports the new low watermark" do
      report = admin.delete_records(
        topic_name => [{ partition: 0, offset: 3 }]
      ).wait(max_wait_timeout_ms: 15_000)

      assert_kind_of(Rdkafka::Admin::DeleteRecordsReport, report)

      partitions = report.offsets.to_h.fetch(topic_name)
      partition = partitions.find { |p| p.partition == 0 }

      refute_nil(partition)
      assert_equal(3, partition.offset)
      assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, partition.err)

      low, high = consumer.query_watermark_offsets(topic_name, 0)

      assert_equal(3, low)
      assert_equal(5, high)
    end

    it "deletes all data in the partition when given :end" do
      admin.delete_records(
        topic_name => [{ partition: 0, offset: :end }]
      ).wait(max_wait_timeout_ms: 15_000)

      low, high = consumer.query_watermark_offsets(topic_name, 0)

      assert_equal(5, low)
      assert_equal(5, high)
    end

    context "when admin is closed" do
      it "raises ClosedAdminError" do
        admin.close
        error = assert_raises(Rdkafka::ClosedAdminError) do
          admin.delete_records(topic_name => [{ partition: 0, offset: 1 }])
        end
        assert_match(/delete_records/, error.message)
      end
    end
  end

  describe "#list_consumer_groups" do
    describe "with an existing group" do
      before do
        # Create a topic, produce a message, consume and commit offsets so that a consumer group
        # actually exists on the cluster and can be listed.
        admin.create_topic(topic_name, topic_partition_count, topic_replication_factor).wait(max_wait_timeout_ms: 15_000)

        producer.produce(topic: topic_name, payload: "test", key: "test").wait(max_wait_timeout_ms: 15_000)

        consumer.subscribe(topic_name)
        wait_for_assignment(consumer)
        message = nil

        10.times do
          message ||= consumer.poll(100)
        end

        refute_nil(message)

        consumer.commit
        consumer.close
      end

      after do
        producer.close
        consumer.close
      end

      let(:consumer_config) { rdkafka_consumer_config("group.id": group_name) }
      let(:producer) { rdkafka_producer_config.producer }
      let(:consumer) { consumer_config.consumer }

      it "returns the cluster-wide consumer group in the listing" do
        report = admin.list_consumer_groups.wait(max_wait_timeout_ms: 30_000)

        assert_kind_of(Rdkafka::Admin::ListConsumerGroupsReport, report)
        assert_empty(report.errors)

        group = report.groups.find { |listed| listed[:group_id] == group_name }

        refute_nil(group)
        assert_same(false, group[:is_simple_consumer_group])
        assert_kind_of(Integer, group[:state])
        assert_kind_of(String, group[:state_name])
      end
    end
  end

  describe "#metadata" do
    it "returns metadata for all topics when no topic name is given" do
      # Force topic creation before querying metadata
      admin.create_topic(topic_name, 1, 1).wait
      result = admin.metadata.topics.map { |t| t[:topic_name] }

      assert_includes(result, topic_name)
    end

    it "returns metadata for the given topic" do
      admin.create_topic(topic_name, 1, 1).wait

      assert_equal(topic_name, admin.metadata(topic_name).topics.first[:topic_name])
    end

    context "when admin is closed" do
      it "raises ClosedAdminError" do
        admin.close
        error = assert_raises(Rdkafka::ClosedAdminError) { admin.metadata }
        assert_match(/metadata/, error.message)
      end
    end
  end

  describe "#create_partitions" do
    let(:topic_metadata) do
      admin.metadata(topic_name).topics.first
    rescue Rdkafka::RdkafkaError
      # We have to wait because if we query too fast after topic creation request, it may not
      # yet be available throwing an error.
      # This occurs mostly on slow CIs
      sleep(1)
      admin.metadata(topic_name).topics.first
    end

    context "when topic does not exist" do
      it "expect to fail due to unknown partition" do
        error = assert_raises(Rdkafka::RdkafkaError) { admin.create_partitions(topic_name, 10).wait }
        assert_match(/unknown_topic_or_part/, error.message)
      end
    end

    context "when topic already has the desired number of partitions" do
      before { admin.create_topic(topic_name, 2, 1).wait }

      it "expect not to change number of partitions" do
        error = assert_raises(Rdkafka::RdkafkaError) { admin.create_partitions(topic_name, 2).wait }
        assert_match(/invalid_partitions/, error.message)
        assert_equal(2, topic_metadata[:partition_count])
      end
    end

    context "when topic has more than the requested number of partitions" do
      before { admin.create_topic(topic_name, 5, 1).wait }

      it "expect not to change number of partitions" do
        error = assert_raises(Rdkafka::RdkafkaError) { admin.create_partitions(topic_name, 2).wait }
        assert_match(/invalid_partitions/, error.message)
        # On slow CI this may propagate, thus we wait a bit
        sleep(1)

        assert_equal(5, topic_metadata[:partition_count])
      end
    end

    context "when topic has less then desired number of partitions" do
      before do
        admin.create_topic(topic_name, 1, 1).wait
      end

      it "expect to change number of partitions" do
        admin.create_partitions(topic_name, 10).wait
        sleep(1)

        assert_equal(10, topic_metadata[:partition_count])
      end

      it "expect not to change number of partitions with validate_only" do
        admin.create_partitions(topic_name, 10, validate_only: true).wait(max_wait_timeout_ms: 15_000)
        sleep(1)

        assert_equal(1, topic_metadata[:partition_count])
      end

      it "expect validate_only to report an invalid request" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          admin.create_partitions(topic_name, 1, validate_only: true).wait(max_wait_timeout_ms: 15_000)
        end
        assert_match(/invalid_partitions/, error.message)
      end

      it "expect to change number of partitions with timeouts" do
        admin
          .create_partitions(topic_name, 10, operation_timeout_ms: 30_000, request_timeout_ms: 30_000)
          .wait(max_wait_timeout_ms: 15_000)
        sleep(1)

        assert_equal(10, topic_metadata[:partition_count])
      end

      it "expect to raise when the operation timeout is out of range" do
        error = assert_raises(Rdkafka::RdkafkaError) do
          admin.create_partitions(topic_name, 10, operation_timeout_ms: -2)
        end
        assert_match(/invalid_arg/, error.message)
      end
    end
  end

  describe "#oauthbearer_set_token" do
    context "when sasl not configured" do
      it "returns RD_KAFKA_RESP_ERR__STATE" do
        response = admin.oauthbearer_set_token(
          token: "foo",
          lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
          principal_name: "kafka-cluster"
        )

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE, response)
      end
    end

    context "when sasl configured" do
      let(:admin_sasl) do
        rdkafka_config(
          "security.protocol": "sasl_ssl",
          "sasl.mechanisms": "OAUTHBEARER"
        ).admin
      end

      after do
        admin_sasl.close
      end

      context "without extensions" do
        it "succeeds" do
          response = admin_sasl.oauthbearer_set_token(
            token: "foo",
            lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
            principal_name: "kafka-cluster"
          )

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, response)
        end
      end

      context "with extensions" do
        it "succeeds" do
          response = admin_sasl.oauthbearer_set_token(
            token: "foo",
            lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
            principal_name: "kafka-cluster",
            extensions: {
              "foo" => "bar"
            }
          )

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, response)
        end
      end
    end
  end

  describe "#events_poll_nb_each" do
    it "does not raise when queue is empty" do
      admin.events_poll_nb_each { |_| }
    end

    it "yields the count after each poll" do
      counts = []
      # Stub to return events, then zero
      Rdkafka::Bindings.stubs(:rd_kafka_poll_nb).returns(1, 1, 0)

      admin.events_poll_nb_each { |count| counts << count }

      assert_equal([1, 1], counts)
    end

    it "stops when block returns :stop" do
      iterations = 0
      # Stub to always return events
      Rdkafka::Bindings.stubs(:rd_kafka_poll_nb).returns(1)

      admin.events_poll_nb_each do |_count|
        iterations += 1
        :stop if iterations >= 3
      end

      assert_equal(3, iterations)
    end

    context "when admin is closed" do
      before { admin.close }

      it "raises ClosedAdminError" do
        error = assert_raises(Rdkafka::ClosedAdminError) { admin.events_poll_nb_each { |_| } }
        assert_match(/events_poll_nb_each/, error.message)
      end
    end
  end

  describe "file descriptor access for fiber scheduler integration" do
    let(:admin) { config.admin(run_polling_thread: false) }

    it "enables IO events on admin queue" do
      signal_r, signal_w = IO.pipe
      admin.enable_queue_io_events(signal_w.fileno)
      signal_r.close
      signal_w.close
    end

    it "enables IO events on background queue" do
      signal_r, signal_w = IO.pipe
      admin.enable_background_queue_io_events(signal_w.fileno)
      signal_r.close
      signal_w.close
    end

    context "when admin is closed" do
      before { admin.close }

      it "raises ClosedInnerError when enabling queue_io_events" do
        signal_r, signal_w = IO.pipe
        assert_raises(Rdkafka::ClosedInnerError) { admin.enable_queue_io_events(signal_w.fileno) }
        signal_r.close
        signal_w.close
      end

      it "raises ClosedInnerError when enabling background_queue_io_events" do
        signal_r, signal_w = IO.pipe
        assert_raises(Rdkafka::ClosedInnerError) { admin.enable_background_queue_io_events(signal_w.fileno) }
        signal_r.close
        signal_w.close
      end
    end
  end

  # Regression: the NULL background-queue cleanup branches in delete_group,
  # delete_acl and describe_acl referenced undefined local variables, so they
  # raised a NameError (instead of the intended ConfigError) and leaked the
  # already-allocated native request object.
  describe "background queue unavailable" do
    before do
      Rdkafka::Bindings.stubs(:rd_kafka_queue_get_background).returns(FFI::Pointer::NULL)
    end

    describe "#delete_group" do
      it "raises a ConfigError" do
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.delete_group(group_name)
        end
        assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
      end
    end

    describe "#alter_consumer_group_offsets" do
      it "raises a ConfigError" do
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.alter_consumer_group_offsets(group_name, Rdkafka::Consumer::TopicPartitionList.new)
        end
        assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
      end
    end

    describe "#list_consumer_group_offsets" do
      it "raises a ConfigError" do
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.list_consumer_group_offsets(group_name)
        end
        assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
      end
    end

    describe "#delete_consumer_group_offsets" do
      it "raises a ConfigError" do
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.delete_consumer_group_offsets(group_name, Rdkafka::Consumer::TopicPartitionList.new)
        end
        assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
      end
    end

    describe "#delete_acl" do
      it "raises a ConfigError" do
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.delete_acl(
            resource_type: resource_type,
            resource_name: resource_name,
            resource_pattern_type: resource_pattern_type,
            principal: principal,
            host: host,
            operation: operation,
            permission_type: permission_type
          )
        end
        assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
      end
    end

    describe "#describe_acl" do
      it "raises a ConfigError" do
        error = assert_raises(Rdkafka::Config::ConfigError) do
          admin.describe_acl(
            resource_type: resource_type,
            resource_name: resource_name,
            resource_pattern_type: resource_pattern_type,
            principal: principal,
            host: host,
            operation: operation,
            permission_type: permission_type
          )
        end
        assert_match(/rd_kafka_queue_get_background was NULL/, error.message)
      end
    end
  end

  unless RUBY_PLATFORM == "java"
    context "when operating from a fork" do
      # @see https://github.com/ffi/ffi/issues/1114
      it "expect to be able to create topics and run other admin operations without hanging" do
        # If the FFI issue is not mitigated, this will hang forever
        pid = fork do
          ok = false
          begin
            admin
              .create_topic(topic_name, topic_partition_count, topic_replication_factor)
              .wait
            ok = true
          rescue Exception => e
            # exit! ends the process before Ruby prints the exception: show it here
            $stderr.puts(e.full_message)
          ensure
            # Never run the parent's Minitest at_exit hooks in the child, whatever happened
            exit!(ok ? 0 : 1)
          end
        end

        begin
          _, status = Process.waitpid2(pid)
        ensure
          # A hung child must not outlive the test: kill and reap it unless already reaped
          if status.nil?
            begin
              Process.kill(:KILL, pid)
              Process.waitpid(pid)
            rescue Errno::ESRCH
              # the timeout landed after waitpid2 reaped the child but before status was set
            end
          end
        end

        assert_predicate(status, :success?)
      end
    end
  end
end
