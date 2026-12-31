# frozen_string_literal: true

require "zlib"

describe Rdkafka::Producer do
  let(:producer) { rdkafka_producer_config.producer }
  let(:consumer) { rdkafka_consumer_config.consumer }
  let(:topic) { TestTopics.create }
  let(:topic_25) { TestTopics.create(partitions: 25) }

  let(:all_partitioners) do
    %w[random consistent consistent_random murmur2 murmur2_random fnv1a fnv1a_random]
  end

  # Close the clients after each test. The shared registry-empty check lives in the global hook
  # in test_helper.
  after do
    producer.close
    consumer.close
  end

  describe "producer without auto-start" do
    let(:producer) { rdkafka_producer_config.producer(native_kafka_auto_start: false) }

    it "expect to be able to start it later and close" do
      producer.start
      producer.close
    end

    it "expect to be able to close it without starting" do
      producer.close
    end
  end

  describe "#name" do
    it "includes the producer prefix" do
      assert_includes(producer.name, "rdkafka#producer-")
    end
  end

  describe "#produce when it raises after registering the delivery handle" do
    # A header value whose #to_s raises makes produce fail after the delivery handle has been
    # registered but before the message is enqueued.
    let(:exploding_value) do
      Class.new do
        def to_s
          raise "boom"
        end
      end.new
    end

    it "removes the handle from the registry instead of orphaning it" do
      registry = Rdkafka::Producer::DeliveryHandle::REGISTRY

      error = assert_raises(RuntimeError) do
        producer.produce(topic: "produce_test_topic", payload: "payload", headers: { "key" => exploding_value })
      end
      assert_equal("boom", error.message)

      # The shared after hook also asserts this, but make the intent of this test explicit.
      assert_empty(registry)
    end
  end

  describe "#produce with topic config alterations" do
    context "when config is not valid" do
      it "expect to raise error" do
        assert_raises(Rdkafka::Config::ConfigError) do
          producer.produce(topic: "test", payload: "", topic_config: { invalid: "invalid" })
        end
      end

      it "expect to destroy the native topic config rather than leak it" do
        real_destroy = Rdkafka::Bindings.method(:rd_kafka_topic_conf_destroy)
        created_conf = Rdkafka::Bindings.rd_kafka_topic_conf_new
        Rdkafka::Bindings.stubs(:rd_kafka_topic_conf_new).returns(created_conf)
        Rdkafka::Bindings.expects(:rd_kafka_topic_conf_destroy).with(created_conf)

        assert_raises(Rdkafka::Config::ConfigError) do
          producer.produce(topic: "test", payload: "", topic_config: { invalid: "invalid" })
        end
      ensure
        real_destroy&.call(created_conf) if created_conf
      end
    end

    context "when config is valid" do
      it "expect to raise error" do
        producer.produce(topic: "test", payload: "", topic_config: { acks: 1 }).wait
      end

      context "when alteration should change behavior" do
        # This is set incorrectly for a reason
        # If alteration would not work, this will hang the test suite
        let(:producer) do
          rdkafka_producer_config(
            "message.timeout.ms": 1_000_000,
            "bootstrap.servers": "127.0.0.1:9094"
          ).producer
        end

        it "expect to give up on delivery fast based on alteration config" do
          error = assert_raises(Rdkafka::RdkafkaError) do
            producer.produce(
              topic: "produce_config_test",
              payload: "test",
              topic_config: {
                "compression.type": "gzip",
                "message.timeout.ms": 1
              }
            ).wait
          end
          assert_match(/msg_timed_out/, error.message)
        end
      end
    end
  end

  context "delivery callback" do
    context "with a proc/lambda" do
      it "sets the callback" do
        producer.delivery_callback = lambda do |delivery_handle|
        end

        assert_respond_to(producer.delivery_callback, :call)
      end

      it "calls the callback when a message is delivered" do
        @callback_called = false
        reports = []

        producer.delivery_callback = lambda do |report|
          reports << report
          @callback_called = true
        end

        # Produce a message
        handle = producer.produce(
          topic: topic,
          payload: "payload",
          key: "key",
          label: "label"
        )

        assert_equal("label", handle.label)

        # Wait for it to be delivered
        handle.wait(max_wait_timeout_ms: 15_000)

        # Join the producer thread.
        producer.close

        # Callback should have been called
        assert_same(true, @callback_called)

        report = reports.first

        refute_nil(report)
        assert_equal("label", report.label)
        assert_equal(1, report.partition)
        assert_operator(report.offset, :>=, 0)
        assert_equal(topic, report.topic_name)
      end

      it "provides handle" do
        @callback_handle = nil

        producer.delivery_callback = lambda { |_, handle| @callback_handle = handle }

        # Produce a message
        handle = producer.produce(
          topic: topic,
          payload: "payload",
          key: "key"
        )

        # Wait for it to be delivered
        handle.wait(max_wait_timeout_ms: 15_000)

        # Join the producer thread.
        producer.close

        assert_same(@callback_handle, handle)
      end
    end

    context "with a callable object" do
      it "sets the callback" do
        callback = Class.new do
          def call(stats)
          end
        end

        producer.delivery_callback = callback.new

        assert_respond_to(producer.delivery_callback, :call)
      end

      it "calls the callback when a message is delivered" do
        called_report = []
        callback = Class.new do
          def initialize(called_report)
            @called_report = called_report
          end

          def call(report)
            @called_report << report
          end
        end
        producer.delivery_callback = callback.new(called_report)

        # Produce a message
        handle = producer.produce(
          topic: topic,
          payload: "payload",
          key: "key"
        )

        # Wait for it to be delivered
        handle.wait(max_wait_timeout_ms: 15_000)

        # Join the producer thread.
        producer.close

        # Callback should have been called
        refute_nil(called_report.first)
        assert_equal(1, called_report.first.partition)
        assert_operator(called_report.first.offset, :>=, 0)
        assert_equal(topic, called_report.first.topic_name)
      end

      it "reports the topic given to produce without reading it back from librdkafka" do
        called_report = []
        producer.delivery_callback = ->(report) { called_report << report }
        Rdkafka::Bindings.expects(:rd_kafka_topic_name).never

        producer.produce(topic: topic, payload: "payload").wait(max_wait_timeout_ms: 15_000)
        producer.close

        assert_same(topic, called_report.first.topic_name)
      end

      it "provides handle" do
        callback_handles = []
        callback = Class.new do
          def initialize(callback_handles)
            @callback_handles = callback_handles
          end

          def call(_, handle)
            @callback_handles << handle
          end
        end
        producer.delivery_callback = callback.new(callback_handles)

        # Produce a message
        handle = producer.produce(
          topic: topic,
          payload: "payload",
          key: "key"
        )

        # Wait for it to be delivered
        handle.wait(max_wait_timeout_ms: 15_000)

        # Join the producer thread.
        producer.close

        # Callback should have been called
        assert_same(callback_handles.first, handle)
      end
    end

    it "does not accept a callback that's not callable" do
      assert_raises(TypeError) do
        producer.delivery_callback = "a string"
      end
    end
  end

  it "requires a topic" do
    error = assert_raises(ArgumentError) do
      producer.produce(
        payload: "payload",
        key: "key"
      )
    end
    assert_match(/missing keyword: :?topic/, error.message)
  end

  it "produces a message" do
    # Produce a message
    handle = producer.produce(
      topic: topic,
      payload: "payload",
      key: "key",
      label: "label"
    )

    # Should be pending at first
    assert_same(true, handle.pending?)
    assert_equal("label", handle.label)

    # Check delivery handle and report
    report = handle.wait(max_wait_timeout_ms: 30_000)

    assert_same(false, handle.pending?)
    refute_nil(report)
    assert_equal(1, report.partition)
    assert_operator(report.offset, :>=, 0)
    assert_equal("label", report.label)

    # Flush and close producer
    producer.flush
    producer.close

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal(1, message.partition)
    assert_equal("payload", message.payload)
    assert_equal("key", message.key)
    assert_in_delta(Time.now, message.timestamp, 10)
  end

  it "carries the topic name via the handle topic attribute" do
    handle = producer.produce(
      topic: topic,
      payload: "payload",
      key: "key"
    )

    report = handle.wait(max_wait_timeout_ms: 30_000)

    # The topic name is carried via the handle's `topic` Ruby attribute set during produce,
    # so no per-message native copy is allocated on delivery
    assert_equal(topic, handle.topic)
    assert_equal(topic, report.topic_name)
  end

  it "produces a message with a specified partition" do
    # Produce a message
    handle = producer.produce(
      topic: topic,
      payload: "payload partition",
      key: "key partition",
      partition: 1
    )
    report = handle.wait(max_wait_timeout_ms: 30_000)

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal(1, message.partition)
    assert_equal("key partition", message.key)
  end

  it "produces a message to the same partition with a similar partition key" do
    # Avoid partitioner collisions.
    while true
      key = ("a".."z").to_a.shuffle.take(10).join("")
      partition_key = ("a".."z").to_a.shuffle.take(10).join("")
      partition_count = producer.partition_count(topic_25)
      break if (Zlib.crc32(key) % partition_count) != (Zlib.crc32(partition_key) % partition_count)
    end

    # Produce a message with key, partition_key and key + partition_key
    messages = [{ key: key }, { partition_key: partition_key }, { key: key, partition_key: partition_key }]

    messages = messages.map do |m|
      handle = producer.produce(
        topic: topic_25,
        payload: "payload partition",
        key: m[:key],
        partition_key: m[:partition_key]
      )
      report = handle.wait(max_wait_timeout_ms: 30_000)

      wait_for_message(
        topic: topic_25,
        delivery_report: report
      )
    end

    refute_equal(messages[2].partition, messages[0].partition)
    assert_equal(messages[2].partition, messages[1].partition)
    assert_equal(key, messages[0].key)
    assert_nil(messages[1].key)
    assert_equal(key, messages[2].key)
  end

  it "produces a message with empty string without crashing" do
    messages = [{ key: "a", partition_key: "" }]

    messages = messages.map do |m|
      handle = producer.produce(
        topic: topic_25,
        payload: "payload partition",
        key: m[:key],
        partition_key: m[:partition_key]
      )
      report = handle.wait(max_wait_timeout_ms: 30_000)

      wait_for_message(
        topic: topic_25,
        delivery_report: report
      )
    end

    assert_operator(messages[0].partition, :>=, 0)
    assert_equal("a", messages[0].key)
  end

  it "produces a message with utf-8 encoding" do
    handle = producer.produce(
      topic: topic,
      payload: "Τη γλώσσα μου έδωσαν ελληνική",
      key: "key utf8"
    )
    report = handle.wait(max_wait_timeout_ms: 30_000)

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal(1, message.partition)
    assert_equal("Τη γλώσσα μου έδωσαν ελληνική", message.payload.force_encoding("utf-8"))
    assert_equal("key utf8", message.key)
  end

  it "produces a message with key and partition key" do
    new_topic = TestTopics.create(partitions: 1)

    handle = producer.produce(
      # Needs to be a new topic each time
      topic: new_topic,
      payload: "payload",
      key: "key",
      partition_key: "partition_key",
      label: "label"
    )

    # Should be pending at first
    assert_same(true, handle.pending?)
    assert_equal("label", handle.label)

    # Check delivery handle and report
    report = handle.wait(max_wait_timeout_ms: 30_000)

    assert_same(false, handle.pending?)
    refute_nil(report)
    assert_equal(0, report.partition)
    assert_operator(report.offset, :>=, 0)
    assert_equal("label", report.label)

    # Flush and close producer
    producer.flush
    producer.close

    # Consume message and verify its content
    message = wait_for_message(
      topic: new_topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal(0, message.partition)
    assert_equal("payload", message.payload)
    assert_equal("key", message.key)
    assert_in_delta(Time.now, message.timestamp, 10)
  end

  describe "delivery report persistence status, latency and broker" do
    let(:leader_id) do
      producer.metadata(topic).topics.first[:partitions].find { |info| info[:partition_id] == 0 }[:leader]
    end

    it "reports a persisted message, its latency and the partition leader via #wait" do
      report = producer.produce(topic: topic, payload: "payload", partition: 0).wait(max_wait_timeout_ms: 15_000)

      assert_equal(Rdkafka::Bindings::RD_KAFKA_MSG_STATUS_PERSISTED, report.status)
      assert_predicate(report, :persisted?)
      refute_predicate(report, :possibly_persisted?)
      refute_predicate(report, :not_persisted?)
      assert_kind_of(Integer, report.latency)
      assert_operator(report.latency, :>, 0)
      assert_equal(leader_id, report.broker_id)
    end

    it "passes the same values to the delivery callback" do
      callback_reports = []
      producer.delivery_callback = ->(report) { callback_reports << report }

      report = producer.produce(topic: topic, payload: "payload", partition: 0).wait(max_wait_timeout_ms: 15_000)
      producer.flush

      assert_equal(1, callback_reports.size)
      assert_equal(Rdkafka::Bindings::RD_KAFKA_MSG_STATUS_PERSISTED, callback_reports.first.status)
      assert_equal(report.latency, callback_reports.first.latency)
      assert_equal(report.broker_id, callback_reports.first.broker_id)
    end
  end

  context "timestamp" do
    # The 2017 timestamps are past the broker's default 7-day retention, so its periodic retention
    # check could delete the segment before the message is read back.
    let(:topic) { TestTopics.create(config: { "retention.ms" => "-1" }) }

    it "raises a type error if not nil, integer or time" do
      assert_raises(TypeError) do
        producer.produce(
          topic: topic,
          payload: "payload timestamp",
          key: "key timestamp",
          timestamp: "10101010"
        )
      end
    end

    it "produces a message with an integer timestamp" do
      handle = producer.produce(
        topic: topic,
        payload: "payload timestamp",
        key: "key timestamp",
        timestamp: 1505069646252
      )
      report = handle.wait(max_wait_timeout_ms: 30_000)

      # Consume message and verify its content
      message = wait_for_message(
        topic: topic,
        delivery_report: report
      )

      assert_equal(2, message.partition)
      assert_equal("key timestamp", message.key)
      assert_equal(Time.at(1505069646, 252_000), message.timestamp)
    end

    it "produces a message with a time timestamp" do
      handle = producer.produce(
        topic: topic,
        payload: "payload timestamp",
        key: "key timestamp",
        timestamp: Time.at(1505069646, 353_000)
      )
      report = handle.wait(max_wait_timeout_ms: 30_000)

      # Consume message and verify its content
      message = wait_for_message(
        topic: topic,
        delivery_report: report
      )

      assert_equal(2, message.partition)
      assert_equal("key timestamp", message.key)
      assert_equal(Time.at(1505069646, 353_000), message.timestamp)
    end
  end

  it "produces a message with nil key" do
    handle = producer.produce(
      topic: topic,
      payload: "payload no key"
    )
    report = handle.wait(max_wait_timeout_ms: 30_000)

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_nil(message.key)
    assert_equal("payload no key", message.payload)
  end

  it "produces a message with nil payload" do
    handle = producer.produce(
      topic: topic,
      key: "key no payload"
    )
    report = handle.wait(max_wait_timeout_ms: 30_000)

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal("key no payload", message.key)
    assert_nil(message.payload)
  end

  it "produces a message with headers" do
    handle = producer.produce(
      topic: topic,
      payload: "payload headers",
      key: "key headers",
      headers: { foo: :bar, baz: :foobar }
    )
    report = handle.wait(max_wait_timeout_ms: 30_000)

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal("payload headers", message.payload)
    assert_equal("key headers", message.key)
    assert_equal("bar", message.headers["foo"])
    assert_equal("foobar", message.headers["baz"])
    assert_nil(message.headers["foobar"])
  end

  it "produces a message with empty headers" do
    handle = producer.produce(
      topic: topic,
      payload: "payload headers",
      key: "key headers",
      headers: {}
    )
    report = handle.wait(max_wait_timeout_ms: 30_000)

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal("payload headers", message.payload)
    assert_equal("key headers", message.key)
    assert_empty(message.headers)
  end

  it "produces message that aren't waited for and not crash" do
    5.times do
      200.times do
        producer.produce(
          topic: topic,
          payload: "payload not waiting",
          key: "key not waiting"
        )
      end

      # Allow some time for a GC run
      sleep 1
    end

    # Wait for the delivery notifications
    10.times do
      break if Rdkafka::Producer::DeliveryHandle::REGISTRY.empty?
      sleep 1
    end
  end

  it "produces a message in a forked process" do
    skip "Kernel#fork is not available" if defined?(JRUBY_VERSION)

    # Fork, produce a message, send the report over a pipe and
    # wait for and check the message in the main process.
    # Force topic creation before forking
    fork_topic = topic
    reader, writer = IO.pipe

    pid = fork do
      reader.close
      ok = false
      begin
        # Avoid sharing the client between processes.
        producer = rdkafka_producer_config.producer

        handle = producer.produce(
          topic: fork_topic,
          payload: "payload-forked",
          key: "key-forked"
        )

        report = handle.wait(max_wait_timeout_ms: 30_000)

        report_json = JSON.generate(
          "partition" => report.partition,
          "offset" => report.offset,
          "topic_name" => report.topic_name
        )

        writer.write(report_json)
        producer.flush
        producer.close
        ok = true
      rescue Exception => e
        # exit! ends the process before Ruby prints the exception: show it here
        $stderr.puts(e.full_message)
      ensure
        writer.close
        # Never run the parent's Minitest at_exit hooks in the child, whatever happened
        exit!(ok ? 0 : 1)
      end
    end

    writer.close
    begin
      report_json = reader.read
      _, status = Process.waitpid2(pid)
    ensure
      reader.close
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

    report_hash = JSON.parse(report_json)
    report = Rdkafka::Producer::DeliveryReport.new(
      report_hash["partition"],
      report_hash["offset"],
      report_hash["topic_name"]
    )

    # Consume message and verify its content
    message = wait_for_message(
      topic: topic,
      delivery_report: report,
      consumer: consumer
    )

    assert_equal(0, message.partition)
    assert_equal("payload-forked", message.payload)
    assert_equal("key-forked", message.key)
  end

  it "treats a producer inherited across fork as closed in the child, leaving teardown to the parent" do
    skip "Kernel#fork is not available" if defined?(JRUBY_VERSION)

    # librdkafka is not fork-safe: `fork` copies only the calling thread, so the background threads
    # backing this handle do not exist in the child. An inherited handle must therefore report as
    # closed in the child and `#close` must be a no-op there - never calling `rd_kafka_destroy` on
    # threads that no longer exist. Otherwise the child crashes (SIGSEGV) when Ruby runs the
    # inherited producer's GC finalizer on exit. The parent keeps ownership and stays usable.
    producer # force creation in the parent so the child inherits a live, open handle

    pid = fork do
      ok = false
      begin
        # In the child the inherited handle belongs to another process. Exit 0 only when it both
        # reports closed and its #close leaves it closed without destroying the native handle.
        inherited_reports_closed = producer.closed?
        producer.close
        ok = inherited_reports_closed && producer.closed?
      rescue Exception => e
        # caught here to set the exit code, so print it: Ruby does not print a caught exception
        $stderr.puts(e.full_message)
      ensure
        # exit, not exit!: the inherited handle's finalizer must run - it is the guard this test
        # checks. Minitest's at_exit hook returns at once in a forked child, so this is no rerun
        exit(ok ? 0 : 1)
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

    assert_same(false, status.signaled?) # a SIGSEGV here would mean the guard let the child destroy the handle
    assert_equal(0, status.exitstatus)

    # The parent created the handle, so it is unaffected: still open and usable (a call that
    # dereferences the inner handle keeps working).
    assert_same(false, producer.closed?)
    assert(producer.name.start_with?("rdkafka#producer-"))
  end

  # Messages up to 64 KB of payload, key and headers go through one native call, larger ones through another
  { "small" => 10, "large" => 100_000 }.each do |name, size|
    describe "#produce of a #{name} message when producing fails" do
      let(:settings) { {} }
      let(:producer) do
        rdkafka_producer_config({
          "bootstrap.servers": "127.0.0.1:9095",
          "message.timeout.ms": 1_000
        }.merge(settings)).producer
      end

      def produce(size)
        producer.produce(topic: "produce_failure_topic", payload: "x" * size)
      end

      context "when the message is too large" do
        let(:settings) { { "message.max.bytes": 1_000 } }

        it "raises the error" do
          error = assert_raises(Rdkafka::RdkafkaError) do
            producer.produce(
              topic: "produce_failure_topic",
              payload: "x" * size,
              headers: { "header" => "x" * 2_000 }
            )
          end

          assert_equal(Rdkafka::RdkafkaError.new(10), error)
          assert_same(false, error.fatal?)
        end
      end

      context "when the queue is full" do
        let(:settings) { { "queue.buffering.max.messages": 1 } }

        it "raises the error" do
          handle = produce(size)
          error = assert_raises(Rdkafka::RdkafkaError) { produce(size) }

          assert_equal(Rdkafka::RdkafkaError.new(-184), error)

          handle.wait(raise_response_error: false)
        end
      end

      context "when no transaction was started" do
        let(:settings) { { "transactional.id": SecureRandom.uuid, "transaction.timeout.ms": 1_000 } }

        it "raises the error" do
          error = assert_raises(Rdkafka::RdkafkaError) { produce(size) }

          assert_equal(Rdkafka::RdkafkaError.new(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE), error)
        end
      end

      context "when the producer had a fatal error" do
        let(:settings) { { "enable.idempotence": true } }

        it "raises the cause as a fatal error" do
          producer.trigger_test_fatal_error(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH, "fenced")
          error = assert_raises(Rdkafka::RdkafkaError) { produce(size) }

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH, error.rdkafka_response)
          assert_equal("test_fatal_error: fenced", error.broker_message)
          assert_same(true, error.fatal?)
        end
      end
    end

    describe "#produce of a #{name} message with a header name with a null character" do
      it "raises instead of cutting the name short" do
        assert_raises(ArgumentError) do
          producer.produce(topic: topic, payload: "x" * size, headers: { "a\0b" => "value" })
        end
      end
    end

    describe "#produce of a #{name} message from the #to_s of a header" do
      it "delivers both messages unchanged" do
        inner_handle = nil
        inner_producer = producer
        inner_topic = topic
        header = Object.new
        header.define_singleton_method(:to_s) do
          inner_handle = inner_producer.produce(
            topic: inner_topic, payload: "inner" * size, key: "inner key", headers: { "inner" => "1" }
          )
          "outer header"
        end

        outer = producer.produce(
          topic: topic, payload: "outer" * size, key: "outer key", headers: { "first" => "0", "outer" => header }
        ).wait

        messages = [inner_handle.wait, outer].map do |report|
          wait_for_message(topic: topic, delivery_report: report)
        end

        assert_equal(["inner" * size, "outer" * size], messages.map(&:payload))
        assert_equal(["inner key", "outer key"], messages.map(&:key))
        assert_equal(
          [{ "inner" => "1" }, { "first" => "0", "outer" => "outer header" }],
          messages.map(&:headers)
        )
      end
    end
  end

  it "destroys the native error of a failed produce" do
    limited = rdkafka_producer_config(
      "bootstrap.servers": "127.0.0.1:9095",
      "message.timeout.ms": 1_000,
      "queue.buffering.max.messages": 1
    ).producer
    handle = limited.produce(topic: "produce_failure_topic", payload: "first")
    real_destroy = Rdkafka::Bindings.method(:rd_kafka_error_destroy)
    destroyed = nil

    Rdkafka::Bindings.expects(:rd_kafka_error_destroy).once.with { |error| destroyed = error }

    assert_raises(Rdkafka::RdkafkaError) do
      limited.produce(topic: "produce_failure_topic", payload: "second")
    end

    refute_predicate(destroyed, :null?)
  ensure
    real_destroy.call(destroyed) if destroyed
    handle&.wait(raise_response_error: false)
    limited&.close
  end

  describe "#produce choice of the native call" do
    let(:producer) do
      rdkafka_producer_config("bootstrap.servers": "127.0.0.1:9095", "message.timeout.ms": 1_000).producer
    end

    def produce(**message)
      producer.produce(topic: "native_call_topic", **message).wait(raise_response_error: false)
    end

    it "uses the non-variadic one for up to 64 KB of payload, key and headers" do
      Rdkafka::Bindings.expects(:rd_kafka_producev).never

      produce(payload: "x" * 65_000, key: "x" * 500, headers: { "name" => "x" * 30, "a" => %w[b] })
    end

    it "uses the variadic one for more" do
      Rdkafka::Bindings.expects(:rd_kafka_produceva).never

      produce(payload: "x" * 65_000, key: "x" * 537)
    end

    {
      "value" => { "name" => "x" * 65_533 },
      "name" => { "x" * 65_533 => "name" },
      "array of values" => { "name" => ["x" * 32_766, "x" * 32_767] }
    }.each do |part, headers|
      it "uses the variadic one for a header with a large #{part}" do
        Rdkafka::Bindings.expects(:rd_kafka_produceva).never

        produce(headers: headers)
      end
    end

    it "reserves room for every header, with each value of an array as one" do
      described_class::MessageBuffer.any_instance.expects(:reserve).with(5)

      produce(headers: { "a" => "1", "b" => %w[2 3 4], "c" => 5, "d" => [] })
    end

    it "converts a header that is not a String once" do
      conversions = 0
      header = Object.new
      header.define_singleton_method(:to_s) { (conversions += 1).to_s }

      produce(headers: { header => header, "array" => [header] })

      assert_equal(3, conversions)
    end

    it "accepts headers as an Array of pairs" do
      report = produce(headers: [["name", "value"]])

      assert_equal(:msg_timed_out, report.error.code)
    end

    it "uses the variadic one for a partition that is not an Integer" do
      Rdkafka::Bindings.expects(:rd_kafka_produceva).never

      produce(partition: 0.0)
    end

    it "reuses the message buffer after a message and after a header raised" do
      exploding = Object.new
      exploding.define_singleton_method(:to_s) { raise("boom") }

      produce(payload: "first")
      described_class::MessageBuffer.expects(:new).never

      assert_raises(RuntimeError) { produce(headers: { "exploding" => exploding }) }
      produce(payload: "second")
    end
  end

  it "delivers a header with a long name and an array of values unchanged" do
    headers = { "long name" * 1_000 => Array.new(20) { |i| "value#{i}" }, "other" => %w[a b] }
    report = producer.produce(topic: topic, payload: "payload", headers: headers).wait

    assert_equal(headers, wait_for_message(topic: topic, delivery_report: report).headers)
  end

  it "keeps the message buffer after a header with a long name and an array of values" do
    message = { topic: topic, payload: "payload", headers: { "x" * 10_000 => ["value"] * 60 } }
    first = producer.produce(**message)
    described_class::MessageBuffer.expects(:new).never

    [first, producer.produce(**message)].each { |handle| assert_nil(handle.wait.error) }
  end

  it "produces the next message unchanged after a header raised" do
    exploding = Object.new
    exploding.define_singleton_method(:to_s) { raise("boom") }

    assert_raises(RuntimeError) do
      producer.produce(
        topic: topic, payload: "failed", key: "failed", headers: { "failed" => "1", "exploding" => exploding }
      )
    end

    report = producer.produce(topic: topic, payload: "payload", headers: { "header" => "1" }).wait
    message = wait_for_message(topic: topic, delivery_report: report, consumer: consumer)

    assert_equal("payload", message.payload)
    assert_nil(message.key)
    assert_equal({ "header" => "1" }, message.headers)
  end

  context "when the payload or the key is not a String but has #to_ptr" do
    let(:bytes_class) do
      Class.new do
        attr_reader :to_ptr

        def initialize(string)
          @to_ptr = FFI::MemoryPointer.from_string(string)
        end

        def bytesize
          @to_ptr.size - 1
        end
      end
    end

    it "produces the bytes of the payload" do
      report = producer.produce(topic: topic, payload: bytes_class.new("payload"), key: "key").wait
      message = wait_for_message(topic: topic, delivery_report: report, consumer: consumer)

      assert_equal("payload", message.payload)
      assert_equal("key", message.key)
    end

    it "produces the bytes of the key" do
      report = producer.produce(topic: topic, payload: "payload", key: bytes_class.new("key")).wait
      message = wait_for_message(topic: topic, delivery_report: report, consumer: consumer)

      assert_equal("payload", message.payload)
      assert_equal("key", message.key)
    end
  end

  context "when the delivery report is not ready yet" do
    # No broker listens on this port, so the message stays pending until it times out
    let(:producer) do
      rdkafka_producer_config(
        "bootstrap.servers": "127.0.0.1:9095",
        "message.timeout.ms": 2_000
      ).producer
    end

    it "raises a timeout error when waiting too long" do
      handle = producer.produce(
        topic: TestTopics.unique,
        payload: "payload timeout",
        key: "key timeout"
      )

      assert_raises(Rdkafka::Producer::DeliveryHandle::WaitTimeoutError) do
        handle.wait(max_wait_timeout_ms: 0)
      end

      # Drain the handle so it does not stay in the registry
      report = handle.wait(max_wait_timeout_ms: 10_000, raise_response_error: false)

      assert_equal(:msg_timed_out, report.error.code)
    end
  end

  context "methods that should not be called after a producer has been closed" do
    before do
      producer.close
    end

    # Affected methods and a non-invalid set of parameters for the method
    # :no_args indicates the method takes no arguments
    {
      produce: { topic: nil },
      partition_count: nil,
      queue_size: :no_args,
      events_poll_nb_each: :no_args,
      metadata: nil
    }.each do |method, args|
      it "raises an exception if #{method} is called" do
        error = assert_raises(Rdkafka::ClosedProducerError) do
          if args == :no_args
            producer.public_send(method)
          elsif args.is_a?(Hash)
            producer.public_send(method, **args)
          else
            producer.public_send(method, args)
          end
        end
        assert_match(/#{method}/, error.message)
      end
    end
  end

  context "when not being able to deliver the message" do
    let(:producer) do
      rdkafka_producer_config(
        "bootstrap.servers": "127.0.0.1:9095",
        "message.timeout.ms": 100
      ).producer
    end

    it "contains the error in the response when not deliverable" do
      handler = producer.produce(topic: topic, payload: nil, label: "na")
      # Wait for the async callbacks and delivery registry to update
      sleep(2)

      assert_kind_of(Rdkafka::RdkafkaError, handler.create_result.error)
      assert_equal("na", handler.create_result.label)
    end

    it "reports the message as not persisted with no broker" do
      handler = producer.produce(topic: topic, payload: nil)
      # Wait for the async callbacks and delivery registry to update
      sleep(2)
      report = handler.create_result

      assert_equal(Rdkafka::Bindings::RD_KAFKA_MSG_STATUS_NOT_PERSISTED, report.status)
      assert_predicate(report, :not_persisted?)
      assert_nil(report.broker_id)
    end
  end

  context "when topic does not exist and allow.auto.create.topics is false" do
    let(:producer) do
      rdkafka_producer_config(
        "bootstrap.servers": "127.0.0.1:9092",
        "message.timeout.ms": 100,
        "allow.auto.create.topics": false
      ).producer
    end

    it "contains the error in the response when not deliverable" do
      handler = producer.produce(topic: TestTopics.non_existing, payload: nil, label: "na")
      # Wait for the async callbacks and delivery registry to update
      sleep(2)

      assert_kind_of(Rdkafka::RdkafkaError, handler.create_result.error)
      assert_equal(:msg_timed_out, handler.create_result.error.code)
      assert_equal("na", handler.create_result.label)
    end
  end

  describe "#metadata" do
    it "returns metadata for all topics when no topic name is given" do
      # Force topic creation before querying metadata
      created_topic = TestTopics.create
      result = producer.metadata.topics.map { |t| t[:topic_name] }

      assert_includes(result, created_topic)
    end

    it "returns metadata for the given topic" do
      created_topic = TestTopics.create

      assert_equal(created_topic, producer.metadata(created_topic).topics.first[:topic_name])
    end
  end

  describe "deprecated partitions_count names" do
    # Enabled so a `deprecate_constant` warning would show; Ruby 3.3 has no Warning.categories,
    # so the test helper leaves deprecation warnings off
    before do
      @original_cache = described_class.partition_count_cache
      @deprecated = Warning[:deprecated]
      Warning[:deprecated] = true
    end

    after do
      Warning[:deprecated] = @deprecated
      described_class.partition_count_cache = @original_cache
    end

    it "keeps PartitionsCountCache as an alias of PartitionCountCache without a warning" do
      Warning.expects(:warn).never

      assert_same(described_class::PartitionCountCache, described_class::PartitionsCountCache)
    end

    it "keeps PartitionsCountCache defined" do
      assert_equal("constant", defined?(described_class::PartitionsCountCache))
      assert_same(true, described_class.const_defined?(:PartitionsCountCache))
      assert_includes(described_class.constants, :PartitionsCountCache)
    end

    it "reopens the live cache class when PartitionsCountCache is reopened" do
      described_class.module_eval(<<~RUBY, __FILE__, __LINE__ + 1)
        class PartitionsCountCache
          def reopened?
            true
          end
        end
      RUBY

      assert_same(true, @original_cache.reopened?)
    ensure
      described_class::PartitionCountCache.remove_method(:reopened?)
    end

    it "returns the partition count cache from .partitions_count_cache with a warning" do
      described_class.expects(:warn).with(regexp_matches(/DEPRECATION WARNING: .*partitions_count_cache is deprecated/))

      assert_same(@original_cache, described_class.partitions_count_cache)
    end

    it "sets the partition count cache via .partitions_count_cache= with a warning" do
      cache = described_class::PartitionCountCache.new

      described_class.expects(:warn).with(regexp_matches(/DEPRECATION WARNING: .*partitions_count_cache= is deprecated/))

      described_class.partitions_count_cache = cache

      assert_same(cache, described_class.partition_count_cache)
    end
  end

  describe "#partition_count" do
    it "returns the partition count of the topic" do
      assert_equal(1, producer.partition_count(TestTopics.example_topic))
    end

    it "does not use the deprecated partition count cache names" do
      described_class.expects(:warn).never

      producer.partition_count(TestTopics.example_topic)
    end

    context "when the partition count value is already cached" do
      before do
        producer.partition_count(TestTopics.example_topic)
      end

      it "expect not to query it again" do
        ::Rdkafka::Metadata.expects(:new).never

        producer.partition_count(TestTopics.example_topic)
      end
    end

    context "when the partition count value was cached but time expired" do
      before do
        ::Rdkafka::Producer.partition_count_cache = Rdkafka::Producer::PartitionCountCache.new
      end

      it "expect to query it again" do
        metadata = producer.metadata(TestTopics.example_topic)
        ::Rdkafka::Metadata.expects(:new).at_least_once.returns(metadata)

        producer.partition_count(TestTopics.example_topic)
      end
    end

    context "when the partition count value was cached and time did not expire" do
      before do
        ::Process.stubs(:clock_gettime).returns(0, 29.001)
        producer.partition_count(TestTopics.example_topic)
      end

      it "expect not to query it again" do
        ::Rdkafka::Metadata.expects(:new).never

        producer.partition_count(TestTopics.example_topic)
      end
    end

    context "when the cached count expired and the cluster is unreachable" do
      let(:cache) { Rdkafka::Producer::PartitionCountCache.new(ttl_ms: 1) }

      before do
        @original_cache = ::Rdkafka::Producer.partition_count_cache
        ::Rdkafka::Producer.partition_count_cache = cache
        cache.set(TestTopics.example_topic, 3)
        sleep(0.1)
        # code -195 == transport, what an unreachable cluster reports
        ::Rdkafka::Metadata.stubs(:new).raises(Rdkafka::RdkafkaError.new(-195))
      end

      after { ::Rdkafka::Producer.partition_count_cache = @original_cache }

      it "returns the last known count" do
        assert_equal(3, producer.partition_count(TestTopics.example_topic))
      end
    end

    context "when the metadata request fails and no count is cached" do
      let(:original_error) do
        Rdkafka::RdkafkaError.new(
          Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT,
          broker_message: "brokers down"
        )
      end
      let(:error) do
        producer.partition_count(TestTopics.example_topic)
      rescue Rdkafka::RdkafkaError => e
        e
      end

      before do
        ::Rdkafka::Producer.partition_count_cache = Rdkafka::Producer::PartitionCountCache.new
        ::Rdkafka::Metadata.stubs(:new).raises(original_error)
      end

      it "raises a PartitionCountError that is still an RdkafkaError" do
        assert_kind_of(Rdkafka::Producer::PartitionCountError, error)
        assert_kind_of(Rdkafka::RdkafkaError, error)
      end

      it "keeps the original error as the cause" do
        assert_same(original_error, error.cause)
      end

      it "keeps the code and broker message of the original error" do
        assert_equal(:timed_out, error.code)
        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT, error.rdkafka_response)
        assert_equal("brokers down", error.broker_message)
      end

      context "when the original error has flags, details and an instance name" do
        let(:details) { { topic: TestTopics.example_topic }.freeze }
        let(:original_error) do
          Rdkafka::RdkafkaError.new(
            Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT,
            fatal: true,
            retryable: true,
            abortable: true,
            details: details,
            instance_name: "producer-1"
          )
        end

        it "keeps them" do
          assert_same(true, error.fatal?)
          assert_same(true, error.retryable?)
          assert_same(true, error.abortable?)
          assert_same(details, error.details)
          assert_equal("producer-1", error.instance_name)
        end
      end

      it "names the topic" do
        assert_equal(TestTopics.example_topic, error.topic_name)
        assert(
          error.to_s.start_with?(
            "Could not fetch the partition count of topic '#{TestTopics.example_topic}', " \
            "so messages with a partition_key for it cannot be partitioned - "
          ),
          "unexpected message: #{error}"
        )
      end

      it "raises it from produce with a partition_key" do
        raised = assert_raises(Rdkafka::Producer::PartitionCountError) do
          producer.produce(topic: TestTopics.example_topic, payload: "payload", partition_key: "key")
        end

        assert_same(original_error, raised.cause)
      end
    end

    context "when the cached count expired and the refresh fails on a non-transient error" do
      let(:cache) { Rdkafka::Producer::PartitionCountCache.new(ttl_ms: 1) }
      let(:original_error) { Rdkafka::RdkafkaError.new(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE) }

      before do
        @original_cache = ::Rdkafka::Producer.partition_count_cache
        cache.stubs(:monotonic_now_ms).returns(0)
        ::Rdkafka::Producer.partition_count_cache = cache
        cache.set(TestTopics.example_topic, 3)
        cache.stubs(:monotonic_now_ms).returns(100)
        ::Rdkafka::Metadata.stubs(:new).raises(original_error)
      end

      after { ::Rdkafka::Producer.partition_count_cache = @original_cache }

      it "raises a PartitionCountError with the original error as the cause" do
        raised = assert_raises(Rdkafka::Producer::PartitionCountError) do
          producer.partition_count(TestTopics.example_topic)
        end

        assert_equal(:state, raised.code)
        assert_same(original_error, raised.cause)
      end
    end

    context "when the topic does not exist" do
      let(:missing_topic) { "missing-topic-for-negative-cache" }

      before do
        ::Rdkafka::Producer.partition_count_cache = Rdkafka::Producer::PartitionCountCache.new
      end

      it "returns RD_KAFKA_PARTITION_UA" do
        # Force the metadata lookup to report the topic as missing regardless of broker
        # auto-create behavior, so we exercise the unknown_topic_or_part path deterministically
        # (code 3 == unknown_topic_or_part).
        ::Rdkafka::Metadata.stubs(:new).raises(Rdkafka::RdkafkaError.new(3))

        assert_equal(Rdkafka::Bindings::RD_KAFKA_PARTITION_UA, producer.partition_count(missing_topic))
      end

      it "caches the negative result so a missing topic is not re-queried on every call" do
        # With the negative result cached, the metadata lookup runs only once.
        ::Rdkafka::Metadata.expects(:new).once.raises(Rdkafka::RdkafkaError.new(3))

        producer.partition_count(missing_topic)
        producer.partition_count(missing_topic)
      end
    end
  end

  describe "metadata fetch request recovery" do
    let(:partition_count) { producer.partition_count(TestTopics.example_topic) }

    describe "metadata initialization recovery" do
      context "when all good" do
        it "returns the partition count" do
          assert_equal(1, partition_count)
        end
      end

      context "when we fail for the first time with handled error" do
        # Mocha cannot run code when a stub is called, so the real binding runs inside the `with`
        # matcher block on the retry; it fills the metadata out-parameter and returns 0.
        before do
          real_metadata = Rdkafka::Bindings.method(:rd_kafka_metadata)
          raised = false
          timed_out = Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT

          Rdkafka::Bindings.stubs(:rd_kafka_metadata).returns(timed_out).then.returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR).with do |*args|
            if raised
              real_metadata.call(*args)
            else
              raised = true
            end

            true
          end
        end

        it "returns the partition count" do
          assert_equal(1, partition_count)
        end
      end
    end
  end

  describe "#flush" do
    it "returns flush when it can flush all outstanding messages or when no messages" do
      producer.produce(
        topic: topic,
        payload: "payload headers",
        key: "key headers",
        headers: {}
      )

      assert_same(true, producer.flush(5_000))
    end

    context "when it cannot flush due to a timeout" do
      let(:producer) do
        rdkafka_producer_config(
          "bootstrap.servers": "127.0.0.1:9095",
          "message.timeout.ms": 2_000
        ).producer
      end

      after do
        # Allow rdkafka to evict message preventing memory-leak
        # We give it a bit more time as on slow CIs things take time
        sleep(5)
      end

      it "returns false on flush when cannot deliver and beyond timeout" do
        producer.produce(
          topic: topic,
          payload: "payload headers",
          key: "key headers",
          headers: {}
        )

        assert_same(false, producer.flush(1_000))
      end
    end

    context "when there is a different error" do
      before { Rdkafka::Bindings.stubs(:rd_kafka_flush).returns(-199) }

      it "raises it" do
        assert_raises(Rdkafka::RdkafkaError) { producer.flush }
      end
    end
  end

  describe "#purge" do
    context "when no outgoing messages" do
      it "returns true" do
        assert_same(true, producer.purge)
      end
    end

    context "when librdkafka purge returns an error" do
      before { Rdkafka::Bindings.expects(:rd_kafka_purge).returns(-153) }

      it "expect to raise an error" do
        error = assert_raises(Rdkafka::RdkafkaError) { producer.purge }
        assert_match(/retry/, error.message)
      end
    end

    context "when there are outgoing things in the queue" do
      let(:producer) do
        rdkafka_producer_config(
          "bootstrap.servers": "127.0.0.1:9095",
          "message.timeout.ms": 2_000
        ).producer
      end

      it "shoulds purge and move forward" do
        producer.produce(
          topic: topic,
          payload: "payload headers"
        )

        assert_same(true, producer.purge)
        assert_same(true, producer.flush(1_000))
      end

      it "materializes the delivery handles" do
        handle = producer.produce(
          topic: topic,
          payload: "payload headers"
        )

        assert_same(true, producer.purge)

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait }
        assert_match(/purge_queue/, error.message)
      end

      context "when using delivery_callback" do
        before do
          @delivery_reports = []
          delivery_reports = @delivery_reports
          producer.delivery_callback = ->(delivery_report) { delivery_reports << delivery_report }
        end

        it "runs the callback" do
          producer.produce(
            topic: topic,
            payload: "payload headers"
          )

          assert_same(true, producer.purge)
          # queue purge
          assert_equal(-152, @delivery_reports[0].error)
        end
      end
    end
  end

  describe "#queue_size" do
    it "returns 0 when there are no pending messages" do
      assert_equal(0, producer.queue_size)
    end

    it "returns a positive number when there are pending messages" do
      # Use a producer that can't connect to ensure messages stay in queue
      slow_producer = rdkafka_producer_config(
        "bootstrap.servers": "127.0.0.1:9095",
        "message.timeout.ms": 10_000
      ).producer

      begin
        10.times do
          slow_producer.produce(
            topic: topic,
            payload: "test payload"
          )
        end

        # Give some time for messages to be queued
        sleep(0.1)

        queue_size = slow_producer.queue_size

        assert_operator(queue_size, :>, 0)
      ensure
        slow_producer.close
      end
    end

    it "returns 0 after flush completes" do
      producer.produce(
        topic: topic,
        payload: "test payload"
      ).wait(max_wait_timeout_ms: 30_000)

      producer.flush(5_000)

      assert_equal(0, producer.queue_size)
    end

    describe "#queue_length alias" do
      it "is an alias for queue_size" do
        assert_equal(producer.method(:queue_size), producer.method(:queue_length))
      end

      it "returns the same value as queue_size" do
        assert_equal(producer.queue_size, producer.queue_length)
      end
    end
  end

  describe "#oauthbearer_set_token" do
    context "when sasl not configured" do
      it "returns RD_KAFKA_RESP_ERR__STATE" do
        response = producer.oauthbearer_set_token(
          token: "foo",
          lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
          principal_name: "kafka-cluster"
        )

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE, response)
      end
    end

    context "when sasl configured" do
      let(:producer_sasl) do
        rdkafka_producer_config(
          "security.protocol": "sasl_ssl",
          "sasl.mechanisms": "OAUTHBEARER"
        ).producer
      end

      after do
        producer_sasl.close
      end

      context "without extensions" do
        it "succeeds" do
          response = producer_sasl.oauthbearer_set_token(
            token: "foo",
            lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
            principal_name: "kafka-cluster"
          )

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, response)
        end
      end

      context "with extensions" do
        it "succeeds" do
          response = producer_sasl.oauthbearer_set_token(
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

  describe "#produce with headers" do
    it "produces a message with array headers" do
      headers = {
        "version" => ["2.1.3", "2.1.4"],
        "type" => "String"
      }

      report = producer.produce(
        topic: topic,
        key: "key headers",
        headers: headers
      ).wait

      message = wait_for_message(topic: topic, consumer: consumer, delivery_report: report)

      assert(message)
      assert_equal("key headers", message.key)
      assert_equal("String", message.headers["type"])
      assert_equal(["2.1.3", "2.1.4"], message.headers["version"])
    end

    it "produces a message with single value headers" do
      headers = {
        "version" => "2.1.3",
        "type" => "String"
      }

      report = producer.produce(
        topic: topic,
        key: "key headers",
        headers: headers
      ).wait

      message = wait_for_message(topic: topic, consumer: consumer, delivery_report: report)

      assert(message)
      assert_equal("key headers", message.key)
      assert_equal("String", message.headers["type"])
      assert_equal("2.1.3", message.headers["version"])
    end
  end

  describe "with active statistics callback" do
    let(:producer) { rdkafka_producer_config("statistics.interval.ms": 1_000).producer }

    def cached_ttl
      described_class.partition_count_cache.to_h.fetch(topic, [])[0]
    end

    context "when using partition key" do
      before do
        # Force topic creation before setting the statistics callback so the admin
        # client used inside TestTopics.create closes without the StatsCallback
        # competing for the GVL (which can hang the admin's polling thread join).
        topic
        Rdkafka::Config.statistics_callback = ->(*) {}

        # This call will make a blocking request to the metadata cache
        producer.produce(
          topic: topic,
          payload: "payload headers",
          partition_key: "test"
        ).wait

        @pre_statistics_ttl = cached_ttl

        # We wait to make sure that statistics are triggered and that there is a refresh
        sleep(1.5)

        @post_statistics_ttl = cached_ttl
      end

      it "expect to update ttl on the partitions count cache via statistics" do
        assert_operator(@pre_statistics_ttl, :<, @post_statistics_ttl)
      end
    end

    context "when not using partition key" do
      before do
        # Force topic creation before touching the statistics callback so the admin
        # client used inside TestTopics.create closes without the StatsCallback
        # competing for the GVL (which can hang the admin's polling thread join).
        topic

        # A keyless produce makes no blocking partition-count lookup, so it must
        # not populate the cache.
        producer.produce(
          topic: topic,
          payload: "payload headers"
        ).wait

        # Capture the pre-stats value while the callback is still unset: the cache
        # is only populated from stats once the callback is set, so `pre` is nil
        # regardless of how long the produce took. Setting the callback earlier is
        # racy - a stats tick (interval 1s) firing during a slow produce would
        # populate the cache before `pre` is read.
        @pre_statistics_ttl = cached_ttl

        Rdkafka::Config.statistics_callback = ->(*) {}

        # We wait to make sure that statistics are triggered and that there is a refresh
        sleep(1.5)

        # This will anyhow be populated from statistic
        @post_statistics_ttl = cached_ttl
      end

      it "expect not to update ttl on the partitions count cache via blocking but via use stats" do
        assert_nil(@pre_statistics_ttl)
        refute_nil(@post_statistics_ttl)
      end
    end
  end

  describe "without active statistics callback" do
    let(:producer) { rdkafka_producer_config("statistics.interval.ms": 1_000).producer }

    def cached_ttl
      described_class.partition_count_cache.to_h.fetch(topic, [])[0]
    end

    context "when using partition key" do
      before do
        # This call will make a blocking request to the metadata cache
        producer.produce(
          topic: topic,
          payload: "payload headers",
          partition_key: "test"
        ).wait

        @pre_statistics_ttl = cached_ttl

        # We wait to make sure that statistics are triggered and that there is a refresh
        sleep(1.5)

        @post_statistics_ttl = cached_ttl
      end

      it "expect not to update ttl on the partitions count cache via statistics" do
        assert_equal(@post_statistics_ttl, @pre_statistics_ttl)
      end
    end

    context "when not using partition key" do
      before do
        # This call will make a blocking request to the metadata cache
        producer.produce(
          topic: topic,
          payload: "payload headers"
        ).wait

        @pre_statistics_ttl = cached_ttl

        # We wait to make sure that statistics are triggered and that there is a refresh
        sleep(1.5)

        # This should not be populated because stats are not in use
        @post_statistics_ttl = cached_ttl
      end

      it "expect not to update ttl on the partitions count cache via anything" do
        assert_nil(@pre_statistics_ttl)
        assert_nil(@post_statistics_ttl)
      end
    end
  end

  describe "concurrent first produce to new topics" do
    let(:topics) { Array.new(20) { TestTopics.non_existing } }

    before do
      @created = Hash.new { |hash, key| hash[key] = [] }
      @destroyed = []
      @recording = { active: true }

      created_handles = @created
      destroyed_handles = @destroyed
      counter_lock = Mutex.new
      state = @recording

      # A prepended module cannot be removed, so it records only while this test runs
      counter = Module.new do
        define_method(:rd_kafka_topic_new) do |inner, topic_name, config|
          super(inner, topic_name, config).tap do |handle|
            next unless state[:active]

            counter_lock.synchronize { created_handles[topic_name] << handle.address }
          end
        end

        define_method(:rd_kafka_topic_destroy) do |handle|
          counter_lock.synchronize { destroyed_handles << handle.address } if state[:active]
          super(handle)
        end
      end

      Rdkafka::Bindings.singleton_class.prepend(counter)
    end

    after { @recording[:active] = false }

    it "creates exactly one topic handle per topic and destroys each on close" do
      start = Queue.new
      errors = Queue.new

      # Memoize the producer and topics before the threads start: `let` is not thread-safe.
      producer
      topics

      threads = Array.new(16) do
        Thread.new do
          start.pop

          topics.each do |topic_name|
            producer.produce(topic: topic_name, payload: "payload")
          rescue => e
            errors << e
          end
        end
      end

      16.times { start << true }
      threads.each(&:join)

      assert_equal(0, errors.size)
      assert_equal([1] * topics.size, topics.map { |topic_name| @created[topic_name].size })

      producer.close

      assert_empty(@created.values_at(*topics).flatten - @destroyed)
    end
  end

  describe "with other fiber closing" do
    context "when we create many fibers and close producer in some of them" do
      it "expect not to crash ruby" do
        10.times do |i|
          producer = rdkafka_producer_config.producer

          Fiber.new do
            GC.start
            producer.close
          end.resume
        end
      end
    end
  end

  describe "partitioner behavior through producer API" do
    context "testing all partitioners with same key" do
      it "does not return partition 0 for all partitioners" do
        test_key = "test-key-123"
        results = {}

        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            partition_key: test_key,
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)
          results[partitioner] = report.partition
        end

        # Should not all be the same partition (especially not all 0)
        unique_partitions = results.values.uniq

        assert_operator(unique_partitions.size, :>, 1)
      end
    end

    context "empty string partition key" do
      it "produces message with empty partition key without crashing and go to partition 0 for all partitioners" do
        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            key: "test-key",
            partition_key: "",
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
        end
      end
    end

    context "nil partition key" do
      it "handles nil partition key gracefully" do
        handle = producer.produce(
          topic: topic_25,
          payload: "test payload",
          key: "test-key",
          partition_key: nil
        )

        report = handle.wait(max_wait_timeout_ms: 30_000)

        assert_operator(report.partition, :>=, 0)
        assert_operator(report.partition, :<, producer.partition_count(topic_25))
      end
    end

    context "various key types and lengths with different partitioners" do
      it "handles very short keys with all partitioners" do
        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            partition_key: "a",
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
          assert_operator(report.partition, :<, producer.partition_count(topic_25))
        end
      end

      it "handles very long keys with all partitioners" do
        long_key = "a" * 1000

        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            partition_key: long_key,
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
          assert_operator(report.partition, :<, producer.partition_count(topic_25))
        end
      end

      it "handles unicode keys with all partitioners" do
        unicode_key = "测试键值🚀"

        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            partition_key: unicode_key,
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
          assert_operator(report.partition, :<, producer.partition_count(topic_25))
        end
      end
    end

    context "consistency testing for deterministic partitioners" do
      %w[consistent murmur2 fnv1a].each do |partitioner|
        it "consistentlies route same partition key to same partition with #{partitioner}" do
          partition_key = "consistent-test-key"

          # Produce multiple messages with same partition key
          reports = 5.times.map do
            handle = producer.produce(
              topic: topic_25,
              payload: "test payload #{Time.now.to_f}",
              partition_key: partition_key,
              partitioner: partitioner
            )
            handle.wait(max_wait_timeout_ms: 30_000)
          end

          # All should go to same partition
          partitions = reports.map(&:partition).uniq

          assert_equal(1, partitions.size)
        end
      end
    end

    context "randomness testing for random partitioners" do
      %w[random consistent_random murmur2_random fnv1a_random].each do |partitioner|
        it "potentiallies distribute across partitions with #{partitioner}" do
          # Note: random partitioners might still return same value by chance
          partition_key = "random-test-key"

          reports = 10.times.map do
            handle = producer.produce(
              topic: topic_25,
              payload: "test payload #{Time.now.to_f}",
              partition_key: partition_key,
              partitioner: partitioner
            )
            handle.wait(max_wait_timeout_ms: 30_000)
          end

          partitions = reports.map(&:partition)

          # Just ensure they're valid partitions
          partitions.each do |partition|
            assert_operator(partition, :>=, 0)
            assert_operator(partition, :<, producer.partition_count(topic_25))
          end
        end
      end
    end

    context "comparing different partitioners with same key" do
      it "routes different partition keys to potentially different partitions" do
        keys = ["key1", "key2", "key3", "key4", "key5"]

        all_partitioners.each do |partitioner|
          reports = keys.map do |key|
            handle = producer.produce(
              topic: topic_25,
              payload: "test payload",
              partition_key: key,
              partitioner: partitioner
            )
            handle.wait(max_wait_timeout_ms: 30_000)
          end

          partitions = reports.map(&:partition).uniq

          # Should distribute across multiple partitions for most partitioners
          # (though some might hash all keys to same partition by chance)
          assert(partitions.all? { |p| p >= 0 && p < producer.partition_count(topic_25) })
        end
      end
    end

    context "partition key vs regular key behavior" do
      it "uses partition key for partitioning when both key and partition_key are provided" do
        # Use keys that would hash to different partitions
        regular_key = "regular-key-123"
        partition_key = "partition-key-456"

        # Message with both keys
        handle1 = producer.produce(
          topic: topic_25,
          payload: "test payload 1",
          key: regular_key,
          partition_key: partition_key
        )

        # Message with only partition key (should go to same partition)
        handle2 = producer.produce(
          topic: topic_25,
          payload: "test payload 2",
          partition_key: partition_key
        )

        # Message with only regular key (should go to different partition)
        handle3 = producer.produce(
          topic: topic_25,
          payload: "test payload 3",
          key: regular_key
        )

        report1 = handle1.wait(max_wait_timeout_ms: 30_000)
        report2 = handle2.wait(max_wait_timeout_ms: 30_000)
        report3 = handle3.wait(max_wait_timeout_ms: 30_000)

        # Messages 1 and 2 should go to same partition (both use partition_key)
        assert_equal(report2.partition, report1.partition)

        # Message 3 should potentially go to different partition (uses regular key)
        refute_equal(report1.partition, report3.partition)
      end
    end

    context "edge case combinations with different partitioners" do
      it "handles nil partition key with all partitioners" do
        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            key: "test-key",
            partition_key: nil,
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
          assert_operator(report.partition, :<, producer.partition_count(topic_25))
        end
      end

      it "handles whitespace-only partition key with all partitioners" do
        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            partition_key: "   ",
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
          assert_operator(report.partition, :<, producer.partition_count(topic_25))
        end
      end

      it "handles newline characters in partition key with all partitioners" do
        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "test payload",
            partition_key: "key\nwith\nnewlines",
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)

          assert_operator(report.partition, :>=, 0)
          assert_operator(report.partition, :<, producer.partition_count(topic_25))
        end
      end
    end

    context "debugging partitioner issues" do
      it "shows if all partitioners return 0 (indicating a problem)" do
        test_key = "debug-test-key"
        zero_count = 0

        all_partitioners.each do |partitioner|
          handle = producer.produce(
            topic: topic_25,
            payload: "debug payload",
            partition_key: test_key,
            partitioner: partitioner
          )

          report = handle.wait(max_wait_timeout_ms: 30_000)
          zero_count += 1 if report.partition == 0
        end

        assert_operator(zero_count, :<, all_partitioners.size)
      end
    end
  end

  describe "#events_poll_nb_each" do
    it "does not raise when queue is empty" do
      producer.events_poll_nb_each { |_| }
    end

    it "processes delivery callbacks" do
      callback_called = false
      producer.delivery_callback = ->(_) { callback_called = true }

      handle = producer.produce(
        topic: topic,
        payload: "events_poll_nb_each test"
      )

      # Wait for message to be delivered
      handle.wait(max_wait_timeout_ms: 30_000)

      # events_poll_nb_each should process any pending callbacks
      producer.events_poll_nb_each { |_| }

      assert_same(true, callback_called)
    end

    it "yields the count after each poll" do
      counts = []
      # Stub to return events, then zero
      Rdkafka::Bindings.stubs(:rd_kafka_poll_nb).returns(1, 1, 0)

      producer.events_poll_nb_each { |count| counts << count }

      assert_equal([1, 1], counts)
    end

    it "stops when block returns :stop" do
      iterations = 0
      # Stub to always return events
      Rdkafka::Bindings.stubs(:rd_kafka_poll_nb).returns(1)

      producer.events_poll_nb_each do |_count|
        iterations += 1
        :stop if iterations >= 3
      end

      assert_equal(3, iterations)
    end

    context "when producer is closed" do
      before { producer.close }

      it "raises ClosedProducerError" do
        error = assert_raises(Rdkafka::ClosedProducerError) { producer.events_poll_nb_each { |_| } }
        assert_match(/events_poll_nb_each/, error.message)
      end
    end
  end

  describe "file descriptor access for fiber scheduler integration" do
    let(:producer) { rdkafka_producer_config.producer(run_polling_thread: false) }

    it "enables IO events on producer queue" do
      signal_r, signal_w = IO.pipe
      producer.enable_queue_io_events(signal_w.fileno)
      signal_r.close
      signal_w.close
    end

    it "enables IO events on background queue" do
      signal_r, signal_w = IO.pipe
      producer.enable_background_queue_io_events(signal_w.fileno)
      signal_r.close
      signal_w.close
    end

    context "when producer is closed" do
      before { producer.close }

      it "raises ClosedInnerError when enabling queue_io_events" do
        signal_r, signal_w = IO.pipe
        assert_raises(Rdkafka::ClosedInnerError) { producer.enable_queue_io_events(signal_w.fileno) }
        signal_r.close
        signal_w.close
      end

      it "raises ClosedInnerError when enabling background_queue_io_events" do
        signal_r, signal_w = IO.pipe
        assert_raises(Rdkafka::ClosedInnerError) { producer.enable_background_queue_io_events(signal_w.fileno) }
        signal_r.close
        signal_w.close
      end
    end
  end
end
