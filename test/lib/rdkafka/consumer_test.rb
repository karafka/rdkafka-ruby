# frozen_string_literal: true

require "ostruct"
require "securerandom"

describe Rdkafka::Consumer do
  let(:consumer) { rdkafka_consumer_config.consumer }
  let(:producer) { rdkafka_producer_config.producer }
  let(:topic) { TestTopics.create }

  after do
    consumer.close
    producer.close
  end

  describe "#name" do
    it "includes the consumer prefix" do
      assert_includes(consumer.name, "rdkafka#consumer-")
    end
  end

  describe "consumer without auto-start" do
    let(:consumer) { rdkafka_consumer_config.consumer(native_kafka_auto_start: false) }

    it "expect to be able to start it later and close" do
      consumer.start
      consumer.close
    end

    it "expect to be able to close it without starting" do
      consumer.close
    end
  end

  describe "#subscribe, #unsubscribe and #subscription" do
    it "subscribe,s unsubscribe and return the subscription" do
      assert_empty(consumer.subscription)

      consumer.subscribe(topic)

      refute_empty(consumer.subscription)
      expected_subscription = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
        list.add_topic(topic)
      end

      assert_equal(expected_subscription, consumer.subscription)

      consumer.unsubscribe

      assert_empty(consumer.subscription)
    end

    it "raises an error when subscribing fails" do
      Rdkafka::Bindings.expects(:rd_kafka_subscribe).returns(20)

      assert_raises(Rdkafka::RdkafkaError) do
        consumer.subscribe(topic)
      end
    end

    it "raises an error when unsubscribing fails" do
      Rdkafka::Bindings.expects(:rd_kafka_unsubscribe).returns(20)

      assert_raises(Rdkafka::RdkafkaError) do
        consumer.unsubscribe
      end
    end

    it "raises an error when fetching the subscription fails" do
      Rdkafka::Bindings.expects(:rd_kafka_subscription).returns(20)

      assert_raises(Rdkafka::RdkafkaError) do
        consumer.subscription
      end
    end

    context "when using consumer without the poll set" do
      let(:consumer) do
        config = rdkafka_consumer_config
        config.consumer_poll_set = false
        config.consumer
      end

      it "subscribe,s unsubscribe and return the subscription" do
        assert_empty(consumer.subscription)

        consumer.subscribe(topic)

        refute_empty(consumer.subscription)
        expected_subscription = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic(topic)
        end

        assert_equal(expected_subscription, consumer.subscription)

        consumer.unsubscribe

        assert_empty(consumer.subscription)
      end
    end
  end

  describe "#pause and #resume" do
    context "subscription" do
      let(:timeout) { 2000 }

      before { consumer.subscribe(topic) }
      after { consumer.unsubscribe }

      it "pauses and then resume" do
        # 1. partitions are assigned
        wait_for_assignment(consumer)

        refute_empty(consumer.assignment)

        # 2. send a first message
        send_one_message

        # 3. ensure that message is successfully consumed
        records = consumer.poll(timeout)

        refute_nil(records)
        consumer.commit

        # 4. send a second message
        send_one_message

        # 5. pause the subscription
        tpl = Rdkafka::Consumer::TopicPartitionList.new
        tpl.add_topic(topic, 0..2)
        consumer.pause(tpl)

        # 6. ensure that messages are not available
        records = consumer.poll(timeout)

        assert_nil(records)

        # 7. resume the subscription
        tpl = Rdkafka::Consumer::TopicPartitionList.new
        tpl.add_topic(topic, 0..2)
        consumer.resume(tpl)

        # 8. ensure that message is successfully consumed
        records = consumer.poll(timeout)

        refute_nil(records)
      end
    end

    it "raises when not TopicPartitionList" do
      assert_raises(TypeError) { consumer.pause(true) }
      assert_raises(TypeError) { consumer.resume(true) }
    end

    it "raises an error when pausing fails" do
      list = Rdkafka::Consumer::TopicPartitionList.new.tap { |tpl| tpl.add_topic(TestTopics.unique, 0..1) }

      Rdkafka::Bindings.expects(:rd_kafka_pause_partitions).returns(20)
      err = assert_raises(Rdkafka::RdkafkaTopicPartitionListError) do
        consumer.pause(list)
      end
      assert_instance_of(Rdkafka::RdkafkaTopicPartitionListError, err)
      assert(err.topic_partition_list)
    end

    it "raises an error when resume fails" do
      Rdkafka::Bindings.expects(:rd_kafka_resume_partitions).returns(20)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.resume(Rdkafka::Consumer::TopicPartitionList.new)
      end
    end

    def send_one_message
      producer.produce(
        topic: topic,
        payload: "payload 1",
        key: "key 1"
      ).wait
    end
  end

  describe "#seek" do
    let(:topic) { TestTopics.unique }

    before do
      admin = rdkafka_producer_config.admin
      admin.create_topic(topic, 1, 1).wait
      admin.close
    end

    it "raises an error when seeking fails" do
      fake_msg = OpenStruct.new(topic: topic, partition: 0, offset: 0)

      Rdkafka::Bindings.expects(:rd_kafka_seek).returns(20)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.seek(fake_msg)
      end
    end

    context "subscription" do
      let(:timeout) { 1000 }
      # Some tests here test the manual offset commit hence we want to ensure, that we have some
      # offsets in-memory that we can manually commit
      let(:consumer) { rdkafka_consumer_config("auto.commit.interval.ms": 60_000).consumer }

      before do
        consumer.subscribe(topic)

        # 1. partitions are assigned
        wait_for_assignment(consumer)

        refute_empty(consumer.assignment)

        # 2. eat unrelated messages
        while consumer.poll(timeout) do; end
      end

      after { consumer.unsubscribe }

      def send_one_message(val)
        producer.produce(
          topic: topic,
          payload: "payload #{val}",
          key: "key 1",
          partition: 0
        ).wait
      end

      it "works when a partition is paused" do
        # 3. get reference message
        send_one_message(:a)
        message1 = wait_for_next_message(consumer)

        assert_equal("payload a", message1&.payload)

        # 4. pause the subscription
        tpl = Rdkafka::Consumer::TopicPartitionList.new
        tpl.add_topic(topic, 1)
        consumer.pause(tpl)

        # 5. seek to previous message
        consumer.seek(message1)

        # 6. resume the subscription
        tpl = Rdkafka::Consumer::TopicPartitionList.new
        tpl.add_topic(topic, 1)
        consumer.resume(tpl)

        # 7. ensure same message is read again
        message2 = wait_for_next_message(consumer)

        # This is needed because `enable.auto.offset.store` is true but when running in CI that
        # is overloaded, offset store lags
        sleep(1)

        consumer.commit

        assert_equal(message2.offset, message1.offset)
        assert_equal(message2.payload, message1.payload)
      end

      it "allows skipping messages" do
        # 3. send messages
        send_one_message(:a)
        send_one_message(:b)
        send_one_message(:c)

        # 4. get reference message
        message = wait_for_next_message(consumer)

        assert_equal("payload a", message&.payload)

        # 5. seek over one message
        fake_msg = message.dup
        fake_msg.stubs(:offset).returns(message.offset + 2)
        consumer.seek(fake_msg)

        # 6. ensure that only one message is available
        records = wait_for_next_message(consumer)

        assert_equal("payload c", records&.payload)
        records = consumer.poll(timeout)

        assert_nil(records)
      end
    end
  end

  describe "#seek_by" do
    let(:consumer) { rdkafka_consumer_config("auto.commit.interval.ms": 60_000).consumer }
    let(:topic) { TestTopics.unique }
    let(:partition) { 0 }
    let(:offset) { 0 }

    before do
      admin = rdkafka_producer_config.admin
      admin.create_topic(topic, 1, 1).wait
      admin.close
    end

    it "raises an error when seeking fails" do
      Rdkafka::Bindings.expects(:rd_kafka_seek).returns(20)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.seek_by(topic, partition, offset)
      end
    end

    it "raises an error when the topic name is longer than librdkafka accepts" do
      Rdkafka::Bindings.expects(:rd_kafka_seek).never
      error = assert_raises(Rdkafka::RdkafkaError) do
        consumer.seek_by("a" * 513, partition, offset)
      end
      assert_equal(:topic_exception, error.code)
    end

    context "subscription" do
      let(:timeout) { 1000 }

      before do
        consumer.subscribe(topic)

        # 1. partitions are assigned
        wait_for_assignment(consumer)

        refute_empty(consumer.assignment)

        # 2. eat unrelated messages
        while consumer.poll(timeout) do; end
      end

      after { consumer.unsubscribe }

      def send_one_message(val)
        producer.produce(
          topic: topic,
          payload: "payload #{val}",
          key: "key 1",
          partition: 0
        ).wait
      end

      it "works when a partition is paused" do
        # 3. get reference message
        send_one_message(:a)
        message1 = wait_for_next_message(consumer)

        assert_equal("payload a", message1&.payload)

        # 4. pause the subscription
        tpl = Rdkafka::Consumer::TopicPartitionList.new
        tpl.add_topic(topic, 1)
        consumer.pause(tpl)

        # 5. seek by the previous message fields
        consumer.seek_by(message1.topic, message1.partition, message1.offset)

        # 6. resume the subscription
        tpl = Rdkafka::Consumer::TopicPartitionList.new
        tpl.add_topic(topic, 1)
        consumer.resume(tpl)

        # 7. ensure same message is read again
        message2 = wait_for_next_message(consumer)

        # This is needed because `enable.auto.offset.store` is true but when running in CI that
        # is overloaded, offset store lags
        sleep(2)

        consumer.commit

        assert_equal(message2.offset, message1.offset)
        assert_equal(message2.payload, message1.payload)
      end

      it "allows skipping messages" do
        # 3. send messages
        send_one_message(:a)
        send_one_message(:b)
        send_one_message(:c)

        # 4. get reference message
        message = wait_for_next_message(consumer)

        assert_equal("payload a", message&.payload)

        # 5. seek over one message
        consumer.seek_by(message.topic, message.partition, message.offset + 2)

        # 6. ensure that only one message is available
        records = wait_for_next_message(consumer)

        assert_equal("payload c", records&.payload)
        records = consumer.poll(timeout)

        assert_nil(records)
      end
    end
  end

  describe "#assign and #assignment" do
    it "returns an empty assignment if nothing is assigned" do
      assert_empty(consumer.assignment)
    end

    it "onlies accept a topic partition list in assign" do
      assert_raises(TypeError) do
        consumer.assign("list")
      end
    end

    it "raises an error when assigning fails" do
      Rdkafka::Bindings.expects(:rd_kafka_assign).returns(20)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.assign(Rdkafka::Consumer::TopicPartitionList.new)
      end
    end

    it "assigns specific topic/partitions and return that assignment" do
      tpl = Rdkafka::Consumer::TopicPartitionList.new
      tpl.add_topic(topic, 0..2)
      consumer.assign(tpl)

      assignment = consumer.assignment

      refute_empty(assignment)
      assert_equal(3, assignment.to_h[topic].length)
    end

    it "returns the assignment when subscribed" do
      # Make sure there's a message
      producer.produce(
        topic: topic,
        payload: "payload 1",
        key: "key 1",
        partition: 0
      ).wait

      # Subscribe and poll until partitions are assigned
      consumer.subscribe(topic)
      100.times do
        consumer.poll(100)
        break unless consumer.assignment.empty?
      end

      assignment = consumer.assignment

      refute_empty(assignment)
      assert_equal(3, assignment.to_h[topic].length)
    end

    it "raises an error when getting assignment fails" do
      Rdkafka::Bindings.expects(:rd_kafka_assignment).returns(20)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.assignment
      end
    end
  end

  describe "#assignment_lost?" do
    it "does not return true as we do have an assignment" do
      consumer.subscribe(topic)
      Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
        list.add_topic(topic)
      end

      assert_same(false, consumer.assignment_lost?)
      consumer.unsubscribe
    end

    it "does not return true after voluntary unsubscribing" do
      consumer.subscribe(topic)
      Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
        list.add_topic(topic)
      end

      consumer.unsubscribe

      assert_same(false, consumer.assignment_lost?)
    end
  end

  describe ".finalizer" do
    let(:native_kafka) { stub("native_kafka").responds_like_instance_of(Rdkafka::NativeKafka) }
    let(:inner) { FFI::MemoryPointer.new(:int) }
    # The shared `after` would build real clients while the bindings below are stubbed (their
    # main queue would not be destroyed and the stubbed close would report errors), so it gets
    # stand-ins
    let(:consumer) do
      Class.new do
        def close
        end
      end.new
    end
    let(:producer) { consumer }
    let(:handles) { [] }
    let(:handles_mutex) { Mutex.new }

    before do
      native_kafka.stubs(:closed?).returns(false)
      native_kafka.stubs(:close).yields(inner)
      native_kafka.stubs(:with_inner).yields(inner)
      Rdkafka::Bindings.stubs(:rd_kafka_consumer_close).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR)
      Rdkafka::Bindings.stubs(:rd_kafka_name).returns("rdkafka#consumer-1")
      Rdkafka::Bindings.stubs(:rd_kafka_queue_destroy)
    end

    it "closes the consumer and destroys the consumer queue while closing the native client" do
      queue = FFI::MemoryPointer.new(:int)
      Rdkafka::Bindings.expects(:rd_kafka_consumer_close).with(inner).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR)
      Rdkafka::Bindings.expects(:rd_kafka_queue_destroy).with(queue)
      native_kafka.expects(:close).yields(inner)

      described_class.finalizer(native_kafka, [queue], handles, handles_mutex).call
    end

    it "does not destroy a queue that was never created" do
      Rdkafka::Bindings.expects(:rd_kafka_queue_destroy).never
      native_kafka.expects(:close).yields(inner)

      described_class.finalizer(native_kafka, [], handles, handles_mutex).call
    end

    it "keeps the handles when the close leaves the native client open" do
      handle = Rdkafka::Admin::ListOffsetsHandle.new
      handle[:pending] = true
      Rdkafka::Admin::ListOffsetsHandle.register(handle)
      handles << handle

      described_class.finalizer(native_kafka, [], handles, handles_mutex).call

      assert_predicate(handle, :pending?)
    ensure
      Rdkafka::Admin::ListOffsetsHandle.remove(handle.to_ptr.address)
    end

    it "does nothing when the native client is already closed" do
      native_kafka.stubs(:closed?).returns(true)
      native_kafka.expects(:close).never

      described_class.finalizer(native_kafka, [FFI::MemoryPointer.new(:int)], handles, handles_mutex).call
    end

    context "when closing the consumer fails" do
      let(:errors) { [] }

      before do
        Rdkafka::Bindings.stubs(:rd_kafka_consumer_close).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__DESTROY)
      end

      it "reports the error while the handle is still alive, after the queue is destroyed" do
        order = []
        queue_destroyed = false
        Rdkafka::Bindings.stubs(:rd_kafka_queue_destroy).with { queue_destroyed = true }
        handle = inner
        recording_native_kafka = Object.new
        recording_native_kafka.define_singleton_method(:closed?) { false }
        recording_native_kafka.define_singleton_method(:with_inner) { |&block| block.call(handle) }
        recording_native_kafka.define_singleton_method(:close) do |&block|
          order << :closing
          block.call(handle)
          order << :destroyed
        end

        Rdkafka::Config.error_callback = lambda do |error|
          assert(queue_destroyed)
          order << :reported
          errors << error
        end

        described_class.finalizer(recording_native_kafka, [FFI::MemoryPointer.new(:int)], handles, handles_mutex).call

        assert_equal([:closing, :reported, :destroyed], order)
        assert_equal(1, errors.size)
        assert_equal(:destroy, errors.first.code)
        assert_equal("Consumer close failed", errors.first.broker_message)
        assert_equal("rdkafka#consumer-1", errors.first.instance_name)
      end

      it "reports through Bindings::ErrorCallback so a replaced callback gets the error" do
        received = []
        Rdkafka::Config.error_callback = ->(name, error) { received << [name, error] }
        two_arity_callback = FFI::Function.new(
          :void, [:pointer, :int, :string, :pointer]
        ) do |client_ptr, err_code, reason, _opaque|
          Rdkafka::Config.error_callback.call(
            Rdkafka::Bindings.rd_kafka_name(client_ptr),
            Rdkafka::RdkafkaError.new(err_code, broker_message: reason)
          )
        end
        stub_const("Rdkafka::Bindings::ErrorCallback", two_arity_callback)

        described_class.finalizer(native_kafka, [], handles, handles_mutex).call

        assert_equal(1, received.size)
        assert_equal("rdkafka#consumer-1", received.first[0])
        assert_equal(:destroy, received.first[1].code)
      end

      it "does not raise when the error callback raises" do
        Rdkafka::Config.error_callback = ->(_error) { raise "callback failure" }
        Rdkafka::Config.logger.stubs(:error)
        Rdkafka::Config.logger.expects(:error).with(regexp_matches(/callback failure/))
        native_kafka.expects(:close).yields(inner)

        described_class.finalizer(native_kafka, [], handles, handles_mutex).call
      end

      it "reports the underlying fatal error of a fatally-errored consumer" do
        Rdkafka::Config.error_callback = ->(error) { errors << error }
        Rdkafka::Bindings.stubs(:rd_kafka_consumer_close).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__FATAL)
        Rdkafka::Bindings.expects(:extract_fatal_error).with(same_address_as(inner)).returns(
          error_code: Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH,
          error_string: "test fatal error"
        )

        described_class.finalizer(native_kafka, [], handles, handles_mutex).call

        assert_equal(1, errors.size)
        assert_same(true, errors.first.fatal?)
        assert_equal(:invalid_producer_epoch, errors.first.code)
        assert_equal("test fatal error", errors.first.broker_message)
      end

      it "does not raise without an error callback" do
        native_kafka.expects(:close).yields(inner)

        described_class.finalizer(native_kafka, [], handles, handles_mutex).call
      end
    end

    it "does not call the error callback when the consumer closes cleanly" do
      errors = []
      Rdkafka::Config.error_callback = ->(error) { errors << error }
      Rdkafka::Bindings::ErrorCallback.expects(:call).never
      Rdkafka::Config.logger.expects(:error).never

      described_class.finalizer(native_kafka, [], handles, handles_mutex).call

      assert_empty(errors)
    end
  end

  # End-to-end reproduction of the leak this branch fixes, against a real consumer and broker.
  # A consumer that used poll_batch holds a real consumer-queue reference; the finalizer the
  # consumer actually registers (what GC runs) must destroy that exact pointer and close the
  # consumer. On the previous code (generic NativeKafka finalizer) the pointer was never
  # destroyed and rd_kafka_consumer_close was skipped, so this test fails there.
  describe "GC finalizer (real consumer-queue reproduction)" do
    it "destroys the exact consumer-queue pointer poll_batch acquired and closes the consumer" do
      acquired = []
      # Only what the finalizer itself does is recorded. Matching native frees by pointer
      # address across the whole test would be unreliable: the allocator can recycle an
      # address from an unrelated queue freed earlier, so a global match is flaky. The
      # finalizer is the only place a Ruby-level rd_kafka_queue_destroy touches the consumer
      # queue, so scoping the capture to its invocation is both precise and deterministic.
      state = { active: true, in_finalizer: false, registered_finalizer: nil }
      destroyed_by_finalizer = []
      closed_by_finalizer = []
      consumer_class = described_class

      # Mocha cannot call through to the real method and a prepended module cannot be removed,
      # so these record only while this test runs
      bindings_recorder = Module.new do
        define_method(:rd_kafka_queue_get_consumer) do |*args|
          super(*args).tap { |queue| acquired << queue.address if state[:active] }
        end

        define_method(:rd_kafka_queue_destroy) do |ptr, *rest|
          destroyed_by_finalizer << ptr.address if state[:in_finalizer]
          super(ptr, *rest)
        end

        define_method(:rd_kafka_consumer_close) do |inner, *rest|
          closed_by_finalizer << inner.address if state[:in_finalizer]
          super(inner, *rest)
        end
      end

      # Capture the finalizer the consumer registers - this is exactly what GC would invoke.
      finalizer_recorder = Module.new do
        define_method(:define_finalizer) do |object, *rest, &block|
          if state[:active] && object.is_a?(consumer_class)
            state[:registered_finalizer] = rest.first || block
          end

          super(object, *rest, &block)
        end
      end

      Rdkafka::Bindings.singleton_class.prepend(bindings_recorder)
      ObjectSpace.singleton_class.prepend(finalizer_recorder)

      leaky = rdkafka_consumer_config("group.id": SecureRandom.uuid).consumer

      begin
        leaky.subscribe(topic)
        # poll_batch lazily takes the consumer-queue reference via rd_kafka_queue_get_consumer
        leaky.poll_batch(300, max_items: 1)

        assert_equal(1, acquired.size)
        queue_address = acquired.first

        refute_nil(state[:registered_finalizer])

        # Run the finalizer exactly as GC would for a consumer collected without an explicit
        # close (GC invokes finalizers with the object id)
        state[:in_finalizer] = true
        state[:registered_finalizer].call(leaky.object_id)
        state[:in_finalizer] = false

        # The finalizer must destroy the exact pointer poll_batch acquired and close the consumer
        assert_includes(destroyed_by_finalizer, queue_address)
        refute_empty(closed_by_finalizer)
      ensure
        state[:in_finalizer] = false
        state[:active] = false
        leaky.close unless leaky.closed?
      end
    end
  end

  describe "#close" do
    it "closes a consumer" do
      consumer.subscribe(topic)
      100.times do |i|
        producer.produce(
          topic: topic,
          payload: "payload #{i}",
          key: "key #{i}",
          partition: 0
        ).wait
      end
      consumer.close
      error = assert_raises(Rdkafka::ClosedConsumerError) do
        consumer.poll(100)
      end
      assert_match(/poll/, error.message)
    end

    context "when closing the native consumer fails" do
      let(:close_errors) { [] }

      before do
        Rdkafka::Config.error_callback = lambda do |error|
          next unless error.broker_message == "Consumer close failed"

          close_errors << { error: error, native_closed: consumer.closed? }
        end

        # A second rd_kafka_consumer_close fails with "Consumer already closed"
        consumer.with_inner do |inner|
          Rdkafka::Bindings.rd_kafka_consumer_close(inner)
        end
      end

      it "reports the error before the native client is destroyed and still closes" do
        consumer.close

        assert_same(true, consumer.closed?)
        assert_equal(1, close_errors.size)
        assert_same(false, close_errors.first[:native_closed])
        assert_equal(:destroy, close_errors.first[:error].code)
        assert_includes(close_errors.first[:error].instance_name, "rdkafka#consumer-")
      end
    end

    it "does not report an error when the consumer closes cleanly" do
      close_errors = []
      Rdkafka::Config.error_callback = lambda do |error|
        close_errors << error if error.broker_message == "Consumer close failed"
      end

      consumer.subscribe(topic)
      wait_for_assignment(consumer)
      Rdkafka::Bindings::ErrorCallback.expects(:call).never
      Rdkafka::Config.logger.expects(:error).never
      consumer.close

      assert_empty(close_errors)
    end

    context "when another thread closes the consumer at the same time" do
      let(:late_closer) { [] }
      let(:close_state) { { active: true, consumer_closes: 0 } }

      # Prepended modules cannot be removed, so they act only while this test runs
      before do
        state = close_state
        closers = late_closer
        current_consumer = consumer

        close_counter = Module.new do
          define_method(:rd_kafka_consumer_close) do |inner|
            if state[:active]
              state[:consumer_closes] += 1

              # Starts the late closer while the first one holds the access lock
              if closers.empty?
                closers << Thread.new { [current_consumer.close, current_consumer.closed?] }
                Thread.pass until closers.first.status == "sleep"
              end
            end

            super(inner)
          end
        end

        # Lets the late closer finish once the first one leaves the access lock, before it closes
        # the native client. Not from `report_close_error`, which runs under that lock
        late_closer_wait = Module.new do
          define_method(:synchronize_unless_closed) do |*args, &block|
            result = super(*args, &block)
            closers.first&.join if state[:active] && !Thread.current.equal?(closers.first)

            result
          end
        end

        Rdkafka::Bindings.singleton_class.prepend(close_counter)
        # On this consumer's handle only, so no other test sees it
        current_consumer.instance_variable_get(:@native_kafka).singleton_class.prepend(late_closer_wait)
      end

      after { close_state[:active] = false }

      it "closes the native consumer once and returns from both calls with the consumer closed" do
        assert_nil(consumer.close)
        assert_equal([nil, true], late_closer.first.value)
        assert_same(true, consumer.closed?)
        assert_equal(1, close_state[:consumer_closes])
      end
    end

    context "when the first close is interrupted after closing the native consumer" do
      # Mocha cannot run code when a stub is called, so the real method runs inside the `with`
      # matcher block on the calls after the first one
      before do
        real_report_close_error = described_class.method(:report_close_error)
        calls = 0

        described_class.stubs(:report_close_error).raises(Interrupt).then.returns(nil).with do |*args|
          calls += 1
          real_report_close_error.call(*args) if calls > 1

          true
        end
      end

      it "destroys the native client on the next close" do
        assert_raises(Interrupt) { consumer.close }
        assert_same(false, consumer.closed?)

        assert_nil(consumer.close)
        assert_same(true, consumer.closed?)
      end
    end

    context "when there are outgoing operations in other threads" do
      it "waits and not crash" do
        times = []
        # Force topic creation before spawning thread
        t = topic
        # Build the consumer before spawning thread: `let` is not thread-safe
        consumer

        # Run a long running poll
        thread = Thread.new do
          times << Time.now
          consumer.subscribe(t)
          times << Time.now
          consumer.poll(1_000)
          times << Time.now
        end

        # Make sure it starts before we close
        sleep(0.1)
        consumer.close
        close_time = Time.now
        thread.join

        times.each { |time| assert_operator(time, :<, close_time) }
      end
    end
  end

  describe "#position, #commit, #committed and #store_offset" do
    # Make sure there are messages to work with
    let(:report) do
      producer.produce(
        topic: topic,
        payload: "payload 1",
        key: "key 1",
        partition: 0
      ).wait
    end

    # Minitest reserves `message`
    subject do
      wait_for_message(
        topic: topic,
        delivery_report: report,
        consumer: consumer
      )
    end

    before { report }

    describe "#position" do
      it "onlies accept a topic partition list in position if not nil" do
        assert_raises(TypeError) do
          consumer.position("list")
        end
      end
    end

    describe "#committed" do
      it "onlies accept a topic partition list in commit if not nil" do
        assert_raises(TypeError) do
          consumer.commit("list")
        end
      end

      it "commits in sync mode" do
        consumer.commit(nil, true)
      end
    end

    context "with a committed consumer" do
      before do
        # Make sure there are some messages.
        handles = []
        10.times do
          (0..2).each do |i|
            handles << producer.produce(
              topic: topic,
              payload: "payload 1",
              key: "key 1",
              partition: i
            )
          end
        end
        handles.each(&:wait)

        consumer.subscribe(topic)
        wait_for_assignment(consumer)
        list = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(topic, 0 => 1, 1 => 1, 2 => 1)
        end
        consumer.commit(list)
      end

      it "commits a specific topic partion list" do
        list = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(topic, 0 => 1, 1 => 2, 2 => 3)
        end
        consumer.commit(list)

        partitions = consumer.committed(list).to_h[topic]

        assert_equal(1, partitions[0].offset)
        assert_equal(2, partitions[1].offset)
        assert_equal(3, partitions[2].offset)
      end

      it "raises an error when committing fails" do
        Rdkafka::Bindings.expects(:rd_kafka_commit).returns(20)

        assert_raises(Rdkafka::RdkafkaError) do
          consumer.commit
        end
      end

      describe "#committed" do
        it "fetches the committed offsets for the current assignment" do
          partitions = consumer.committed.to_h[topic]

          refute_nil(partitions)
          assert_equal(1, partitions[0].offset)
        end

        it "fetches the committed offsets for a specified topic partition list" do
          list = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
            list.add_topic(topic, [0, 1, 2])
          end
          partitions = consumer.committed(list).to_h[topic]

          refute_nil(partitions)
          assert_equal(1, partitions[0].offset)
          assert_equal(1, partitions[1].offset)
          assert_equal(1, partitions[2].offset)
        end

        it "raises an error when getting committed fails" do
          Rdkafka::Bindings.expects(:rd_kafka_committed).returns(20)
          list = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
            list.add_topic(topic, [0, 1, 2])
          end
          assert_raises(Rdkafka::RdkafkaError) do
            consumer.committed(list)
          end
        end
      end

      describe "#store_offset" do
        let(:consumer) { rdkafka_consumer_config("enable.auto.offset.store": false).consumer }
        # Minitest reserves `metadata`
        let(:offset_metadata) { SecureRandom.uuid }
        let(:group_id) { SecureRandom.uuid }
        let(:base_config) do
          {
            "group.id": group_id,
            "enable.auto.offset.store": false,
            "enable.auto.commit": false
          }
        end

        # Produce a fresh message and consume it with a dedicated consumer
        # to avoid conflicts with the committed offsets from the parent context
        let(:store_offset_report) do
          producer.produce(
            topic: topic,
            payload: "payload store_offset",
            key: "key store_offset",
            partition: 0
          ).wait
        end

        subject do
          wait_for_message(
            topic: topic,
            delivery_report: store_offset_report
          )
        end

        let(:new_consumer) { rdkafka_consumer_config(base_config).consumer }

        before do
          new_consumer.subscribe(topic)
          wait_for_assignment(new_consumer)
        end

        after do
          new_consumer.close
        end

        it "stores the offset for a message" do
          new_consumer.store_offset(subject)
          new_consumer.commit

          # TODO use position here, should be at offset

          list = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
            list.add_topic(topic, [0, 1, 2])
          end
          partitions = new_consumer.committed(list).to_h[topic]

          refute_nil(partitions)
          assert_equal(subject.offset + 1, partitions[subject.partition].offset)
        end

        it "stores the offset for a message with metadata" do
          new_consumer.store_offset(subject, offset_metadata)
          new_consumer.commit
          new_consumer.close

          meta_consumer = rdkafka_consumer_config(base_config).consumer
          meta_consumer.subscribe(topic)
          wait_for_assignment(meta_consumer)
          meta_consumer.poll(1_000)

          assert_equal(offset_metadata, meta_consumer.committed.to_h[subject.topic][subject.partition].metadata)
          meta_consumer.close
        end

        it "raises an error with invalid input" do
          subject.stubs(:partition).returns(9999)
          assert_raises(Rdkafka::RdkafkaError) do
            new_consumer.store_offset(subject)
          end
        end

        describe "#position" do
          let(:polled_message) do
            # consumer must poll the message directly (not via a separate consumer)
            # for position to reflect the fetch offset
            report = producer.produce(
              topic: topic,
              payload: "payload position",
              key: "key position",
              partition: 0
            ).wait
            wait_for_message(
              topic: topic,
              delivery_report: report,
              consumer: consumer
            )
          end

          it "fetches the positions for the current assignment" do
            consumer.store_offset(polled_message)

            partitions = consumer.position.to_h[topic]

            refute_nil(partitions)
            assert_equal(polled_message.offset + 1, partitions[0].offset)
          end

          it "fetches the positions for a specified assignment" do
            consumer.store_offset(polled_message)

            list = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
              list.add_topic_and_partitions_with_offsets(topic, 0 => nil, 1 => nil, 2 => nil)
            end
            partitions = consumer.position(list).to_h[topic]

            refute_nil(partitions)
            assert_equal(polled_message.offset + 1, partitions[0].offset)
          end

          it "raises an error when getting the position fails" do
            Rdkafka::Bindings.expects(:rd_kafka_position).returns(20)

            assert_raises(Rdkafka::RdkafkaError) do
              consumer.position
            end
          end
        end

        context "when trying to use with enable.auto.offset.store set to true" do
          let(:consumer) { rdkafka_consumer_config("enable.auto.offset.store": true).consumer }

          it "expect to raise invalid configuration error" do
            error = assert_raises(Rdkafka::RdkafkaError) { consumer.store_offset(subject) }
            assert_match(/invalid_arg/, error.message)
          end
        end
      end
    end
  end

  describe "#query_watermark_offsets" do
    it "returns the watermark offsets" do
      # Make sure there's a message
      producer.produce(
        topic: topic,
        payload: "payload 1",
        key: "key 1",
        partition: 0
      ).wait

      low, high = consumer.query_watermark_offsets(topic, 0, 5000)

      assert_equal(0, low)
      assert_operator(high, :>, 0)
    end

    it "raises an error when querying offsets fails" do
      Rdkafka::Bindings.expects(:rd_kafka_query_watermark_offsets).returns(20)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.query_watermark_offsets(topic, 0, 5000)
      end
    end
  end

  describe "#lag" do
    # auto.commit.interval.ms is raised so the default 5s background auto-commit cannot
    # commit our stored offsets before the manual #commit below runs, which would leave
    # nothing to commit and raise no_offset (flaky on overloaded CI).
    let(:consumer) { rdkafka_consumer_config("enable.partition.eof": true, "auto.commit.interval.ms": 60_000).consumer }

    # Records the #list_offsets calls of this consumer and still runs the real method, which
    # mocha cannot do
    let(:list_offsets_calls) do
      calls = []

      consumer.singleton_class.prepend(
        Module.new do
          define_method(:list_offsets) do |*args, **kwargs|
            calls << [args, kwargs]
            super(*args, **kwargs)
          end
        end
      )

      calls
    end

    it "calculates the consumer lag" do
      # Make sure there's a message in every partition and
      # wait for the message to make sure everything is committed.
      (0..2).each do |i|
        producer.produce(
          topic: topic,
          key: "key lag #{i}",
          partition: i
        ).wait
      end

      # Consume to the end. We wait for assignment before polling so that
      # partition positions are established — on slow CI (e.g. macOS) the EOF
      # signal can fire before the first fetch completes if we start polling
      # immediately, leaving no stored offsets and causing commit to fail.
      # We also require at least one message to be consumed before stopping, for the same reason.
      consumer.subscribe(topic)
      wait_for_assignment(consumer)
      eof_count = 0
      messages_received = 0
      deadline = Time.now + 30
      loop do
        break if Time.now > deadline
        msg = consumer.poll(100)
        messages_received += 1 if msg
      rescue Rdkafka::RdkafkaError => error
        if error.is_partition_eof?
          eof_count += 1
        end
        break if eof_count >= 3 && messages_received.positive?
      end

      # enable.auto.offset.store is true, but on overloaded CI the offset store lags
      # behind poll. Give it a moment so the offsets are actually stored before
      # committing, otherwise commit raises no_offset.
      sleep(1)

      # Commit
      consumer.commit

      # Create list to fetch lag for. TODO creating the list will not be necessary
      # after committed uses the subscription.
      list = consumer.committed(Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic(topic, 0..2)
      end)

      # Lag should be 0 now
      lag = consumer.lag(list, 30_000)
      expected_lag = {
        topic => {
          0 => 0,
          1 => 0,
          2 => 0
        }
      }

      assert_equal(expected_lag, lag)

      # Produce message on every topic again
      (0..2).each do |i|
        producer.produce(
          topic: topic,
          key: "key lag #{i}",
          partition: i
        ).wait
      end

      # Lag should be 1 now
      lag = consumer.lag(list, 30_000)
      expected_lag = {
        topic => {
          0 => 1,
          1 => 1,
          2 => 1
        }
      }

      assert_equal(expected_lag, lag)
    end

    it "returns nil if there are no messages on the topic" do
      # Subscribe first to establish a group coordinator, otherwise
      # committed() can fail with not_coordinator in random test order
      consumer.subscribe(topic)
      wait_for_assignment(consumer)

      list = consumer.committed(Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic(topic, 0..2)
      end)

      lag = consumer.lag(list)
      expected_lag = {
        topic => {}
      }

      assert_equal(expected_lag, lag)
    end

    it "fetches the watermarks of all partitions in a single batched query" do
      (0..2).each do |i|
        producer.produce(
          topic: topic,
          key: "key lag #{i}",
          partition: i
        ).wait
      end

      list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic_and_partitions_with_offsets(topic, 0 => 1, 1 => 1, 2 => 1)
      end

      list_offsets_calls
      consumer.expects(:query_watermark_offsets).never

      # This consumer has never contacted the broker before, so the query pays the full
      # connection setup. The default 1s watermark timeout abandons the wait on a loaded CI
      # broker, leaking the still-pending handle into the shared registry (see #921).
      assert_equal({ topic => { 0 => 0, 1 => 0, 2 => 0 } }, consumer.lag(list, 30_000))
      assert_equal(1, list_offsets_calls.size)
    end

    it "forwards the consumer isolation level (read_committed by default) to the batched query" do
      producer.produce(topic: topic, key: "key lag", partition: 0).wait

      list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic_and_partitions_with_offsets(topic, 0 => 1)
      end

      list_offsets_calls

      # 30s instead of the 1s default: cold consumer, see the batched-query test above.
      assert_equal({ topic => { 0 => 0 } }, consumer.lag(list, 30_000))
      assert_equal(
        [
          [
            [{ topic => [{ partition: 0, offset: :latest }] }],
            { isolation_level: Rdkafka::Bindings::RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED }
          ]
        ],
        list_offsets_calls
      )
    end

    context "when the consumer is configured with read_uncommitted" do
      let(:consumer) do
        rdkafka_consumer_config(
          "isolation.level": "read_uncommitted",
          "auto.commit.interval.ms": 60_000
        ).consumer
      end

      it "forwards read_uncommitted to the batched query" do
        producer.produce(topic: topic, key: "key lag", partition: 0).wait

        list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
          l.add_topic_and_partitions_with_offsets(topic, 0 => 1)
        end

        list_offsets_calls

        # 30s instead of the 1s default: cold consumer, see the batched-query test above.
        assert_equal({ topic => { 0 => 0 } }, consumer.lag(list, 30_000))
        assert_equal(
          [
            [
              [{ topic => [{ partition: 0, offset: :latest }] }],
              { isolation_level: Rdkafka::Bindings::RD_KAFKA_ISOLATION_LEVEL_READ_UNCOMMITTED }
            ]
          ],
          list_offsets_calls
        )
      end
    end

    it "raises a timed_out RdkafkaError when the batched offsets query times out" do
      handle = mock("list offsets handle")
      handle.responds_like_instance_of(Rdkafka::Admin::ListOffsetsHandle)
      handle.stubs(:wait).raises(Rdkafka::AbstractHandle::WaitTimeoutError.new("timed out"))
      consumer.stubs(:list_offsets).returns(handle)

      list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic_and_partitions_with_offsets("lag-timeout-topic", 0 => 0)
      end

      error = assert_raises(Rdkafka::RdkafkaError) { consumer.lag(list) }
      assert_equal(:timed_out, error.code)
      assert_includes(error.message, "lag-timeout-topic")
    end

    it "returns empty hashes without issuing the batched query when no partition has an offset" do
      list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic("no-offsets-topic", 0..2)
      end

      consumer.expects(:list_offsets).never

      assert_equal({ "no-offsets-topic" => {} }, consumer.lag(list))
    end

    it "reads the isolation level from the native config only once across lag calls" do
      producer.produce(topic: topic, key: "key lag", partition: 0).wait

      list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic_and_partitions_with_offsets(topic, 0 => 1)
      end

      # Mocha cannot run code when a stub is called, so the real binding fills the value buffer
      # inside the `with` matcher block
      real_conf_get = Rdkafka::Bindings.method(:rd_kafka_conf_get)
      Rdkafka::Bindings.expects(:rd_kafka_conf_get).once.returns(:config_ok).with do |*args|
        real_conf_get.call(*args)

        true
      end

      consumer.lag(list, 30_000)
      consumer.lag(list, 30_000)
    end

    it "raises ClosedConsumerError on a closed consumer even when no partition has an offset" do
      # Before the batched rewrite this corner returned { topic => {} } without raising because
      # no watermark query was ever issued; lag now checks the consumer state up front.
      list = Rdkafka::Consumer::TopicPartitionList.new.tap do |l|
        l.add_topic("closed-lag-topic", 0..2)
      end

      consumer.close

      error = assert_raises(Rdkafka::ClosedConsumerError) { consumer.lag(list) }
      assert_match(/lag/, error.message)
    end
  end

  describe "#list_offsets" do
    it "queries earliest and latest offsets of many partitions in one batched request" do
      producer.produce(topic: topic, payload: "p0a", partition: 0).wait
      producer.produce(topic: topic, payload: "p0b", partition: 0).wait
      producer.produce(topic: topic, payload: "p1a", partition: 1).wait

      report = consumer.list_offsets(
        {
          topic => [
            { partition: 0, offset: :earliest },
            { partition: 1, offset: :latest }
          ]
        }
      ).wait(max_wait_timeout_ms: 15_000)

      assert_kind_of(Rdkafka::Admin::ListOffsetsReport, report)

      offsets = report.offsets.to_h { |result| [result[:partition], result[:offset]] }

      assert_equal({ 0 => 0, 1 => 1 }, offsets)
    end

    it "honors the isolation level" do
      producer.produce(topic: topic, payload: "p0a", partition: 0).wait

      report = consumer.list_offsets(
        { topic => [{ partition: 0, offset: :latest }] },
        isolation_level: Rdkafka::Bindings::RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED
      ).wait(max_wait_timeout_ms: 15_000)

      assert_equal(1, report.offsets.first[:offset])
    end

    context "when the request is never resolved" do
      before { Rdkafka::Bindings.stubs(:rd_kafka_ListOffsets) }

      it "fails its handle with destroy on close" do
        handle = consumer.list_offsets({ topic => [{ partition: 0, offset: :latest }] })
        consumer.close

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: 2_000) }

        assert_equal(:destroy, error.code)
      end

      it "fails its handle with destroy when the consumer is garbage collected" do
        finalizer = nil
        ObjectSpace.stubs(:define_finalizer).with do |object, callable|
          finalizer = callable if object.is_a?(described_class)
          true
        end

        handle = consumer.list_offsets({ topic => [{ partition: 0, offset: :latest }] })
        finalizer.call(consumer.object_id)

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: 2_000) }
        assert_equal(:destroy, error.code)
      end

      it "fails its handle with destroy when the consumer is garbage collected in a trap context" do
        skip "Depends on MRI's trap-context blocking restriction" if defined?(JRUBY_VERSION)

        finalizer = nil
        ObjectSpace.stubs(:define_finalizer).with do |object, callable|
          finalizer = callable if object.is_a?(described_class)
          true
        end

        handle = consumer.list_offsets({ topic => [{ partition: 0, offset: :latest }] })

        assert_equal(:ok, in_trap_context { finalizer.call(consumer.object_id) })

        error = assert_raises(Rdkafka::RdkafkaError) { handle.wait(max_wait_timeout_ms: 2_000) }
        assert_equal(:destroy, error.code)
      end
    end

    context "when the request was resolved but not waited for" do
      it "keeps its result on close" do
        producer.produce(topic: topic, payload: "p0a", partition: 0).wait

        handle = consumer.list_offsets({ topic => [{ partition: 0, offset: :latest }] })
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 15
        sleep(0.01) while handle.pending? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline

        consumer.close

        assert_equal(1, handle.wait(max_wait_timeout_ms: 2_000).offsets.first[:offset])
      end
    end
  end

  describe "#cluster_id" do
    it "returns the current ClusterId" do
      consumer.subscribe(topic)
      wait_for_assignment(consumer)

      refute_empty(consumer.cluster_id)
    end

    it "passes the timeout through and frees the native string (no leak)" do
      native_string = FFI::MemoryPointer.from_string("test-cluster-id")
      Rdkafka::Bindings.expects(:rd_kafka_clusterid).with(anything, 1_234).returns(native_string)
      Rdkafka::Bindings.expects(:rd_kafka_mem_free).with(anything, native_string)

      assert_equal("test-cluster-id", consumer.cluster_id(1_234))
    end

    it "returns nil and frees nothing when librdkafka returns NULL" do
      Rdkafka::Bindings.stubs(:rd_kafka_clusterid).returns(FFI::Pointer::NULL)
      Rdkafka::Bindings.expects(:rd_kafka_mem_free).never

      assert_nil(consumer.cluster_id)
    end
  end

  describe "#member_id" do
    it "returns the current MemberId" do
      consumer.subscribe(topic)
      wait_for_assignment(consumer)

      assert_match(/\Ardkafka-/, consumer.member_id)
    end

    it "frees the native string (no leak)" do
      native_string = FFI::MemoryPointer.from_string("rdkafka-member-id")
      Rdkafka::Bindings.stubs(:rd_kafka_memberid).returns(native_string)
      Rdkafka::Bindings.expects(:rd_kafka_mem_free).with(anything, native_string)

      assert_equal("rdkafka-member-id", consumer.member_id)
    end

    it "returns nil and frees nothing when librdkafka returns NULL" do
      Rdkafka::Bindings.stubs(:rd_kafka_memberid).returns(FFI::Pointer::NULL)
      Rdkafka::Bindings.expects(:rd_kafka_mem_free).never

      assert_nil(consumer.member_id)
    end
  end

  describe "#metadata" do
    it "returns metadata for all topics when no topic name is given" do
      # Force topic creation before querying metadata
      topic
      result = consumer.metadata.topics.map { |t| t[:topic_name] }

      assert_includes(result, topic)
    end

    it "returns metadata for the given topic" do
      assert_equal(topic, consumer.metadata(topic).topics.first[:topic_name])
    end
  end

  describe "#poll" do
    it "returns nil if there is no subscription" do
      assert_nil(consumer.poll(1000))
    end

    it "returns nil if there are no messages" do
      consumer.subscribe(topic)

      assert_nil(consumer.poll(1000))
    end

    it "returns a message if there is one" do
      topic = TestTopics.create

      producer.produce(
        topic: topic,
        payload: "payload 1",
        key: "key 1"
      ).wait
      consumer.subscribe(topic)
      message = consumer.each { |m| break m }

      assert_kind_of(Rdkafka::Consumer::Message, message)
      assert_equal("payload 1", message.payload)
      assert_equal("key 1", message.key)
    end

    it "raises an error when polling fails" do
      message = Rdkafka::Bindings::Message.new.tap do |message|
        message[:err] = 20
      end
      message_pointer = message.to_ptr
      Rdkafka::Bindings.expects(:rd_kafka_consumer_poll).returns(message_pointer)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(message_pointer)
      assert_raises(Rdkafka::RdkafkaError) do
        consumer.poll(100)
      end
    end

    it "expect to raise error when polling non-existing topic" do
      missing_topic = SecureRandom.uuid
      consumer.subscribe(missing_topic)

      error = assert_raises(Rdkafka::RdkafkaError) do
        5.times { consumer.poll(1_000) }
      end
      assert_match(/Subscribed topic not available: #{missing_topic}/, error.message)
    end
  end

  describe "#poll_nb" do
    it "returns nil if there is no subscription" do
      assert_nil(consumer.poll_nb)
    end

    it "returns nil if there are no messages" do
      consumer.subscribe(topic)

      assert_nil(consumer.poll_nb)
    end

    it "accepts a timeout parameter" do
      consumer.subscribe(topic)

      assert_nil(consumer.poll_nb(0))
      assert_nil(consumer.poll_nb(100))
    end

    it "returns a message if there is one" do
      topic = TestTopics.create

      producer.produce(
        topic: topic,
        payload: "payload poll_nb",
        key: "key poll_nb"
      ).wait

      consumer.subscribe(topic)
      wait_for_assignment(consumer)

      # A non-blocking poll can return nil for a while on a loaded runner before the fetch
      # lands, so retry on a generous deadline instead of a fixed handful of attempts.
      message = nil
      deadline = Time.now + 30
      loop do
        message = consumer.poll_nb(100)
        break if message || Time.now >= deadline

        sleep 0.1
      end

      assert_kind_of(Rdkafka::Consumer::Message, message)
      assert_equal("payload poll_nb", message.payload)
      assert_equal("key poll_nb", message.key)
    end

    it "raises an error when polling fails" do
      native_message = Rdkafka::Bindings::Message.new.tap do |msg|
        msg[:err] = 20
      end
      message_pointer = native_message.to_ptr
      Rdkafka::Bindings.expects(:rd_kafka_consumer_poll_nb).returns(message_pointer)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(message_pointer)

      assert_raises(Rdkafka::RdkafkaError) do
        consumer.poll_nb
      end
    end

    context "when consumer is closed" do
      before { consumer.close }

      it "raises ClosedConsumerError" do
        error = assert_raises(Rdkafka::ClosedConsumerError) { consumer.poll_nb }
        assert_match(/poll_nb/, error.message)
      end
    end
  end

  describe "#poll with headers" do
    it "returns message with headers using string keys (when produced with symbol keys)" do
      report = producer.produce(
        topic: topic,
        key: "key headers",
        headers: { foo: "bar" }
      ).wait

      message = wait_for_message(topic: topic, consumer: consumer, delivery_report: report)

      refute_nil(message)
      assert_equal("key headers", message.key)
      assert_equal("bar", message.headers.fetch("foo"))
    end

    it "returns message with headers using string keys (when produced with string keys)" do
      report = producer.produce(
        topic: topic,
        key: "key headers",
        headers: { "foo" => "bar" }
      ).wait

      message = wait_for_message(topic: topic, consumer: consumer, delivery_report: report)

      refute_nil(message)
      assert_equal("key headers", message.key)
      assert_equal("bar", message.headers.fetch("foo"))
    end

    it "returns message with no headers" do
      report = producer.produce(
        topic: topic,
        key: "key no headers",
        headers: nil
      ).wait

      message = wait_for_message(topic: topic, consumer: consumer, delivery_report: report)

      refute_nil(message)
      assert_equal("key no headers", message.key)
      assert_empty(message.headers)
    end

    it "raises an error when message headers aren't readable" do
      Rdkafka::Bindings.expects(:rd_kafka_message_headers).returns(1)

      report = producer.produce(
        topic: topic,
        key: "key err headers",
        headers: nil
      ).wait

      error = assert_raises(Rdkafka::RdkafkaError) do
        wait_for_message(topic: topic, consumer: consumer, delivery_report: report)
      end
      assert_instance_of(Rdkafka::RdkafkaError, error)
      assert(error.message.start_with?("Error reading message headers"))
    end

    it "raises an error when the first message header aren't readable" do
      Rdkafka::Bindings.expects(:rd_kafka_header_get_all).returns(1)

      report = producer.produce(
        topic: topic,
        key: "key err headers",
        headers: { foo: "bar" }
      ).wait

      error = assert_raises(Rdkafka::RdkafkaError) do
        wait_for_message(topic: topic, consumer: consumer, delivery_report: report)
      end
      assert_instance_of(Rdkafka::RdkafkaError, error)
      assert(error.message.start_with?("Error reading a message header at index 0"))
    end
  end

  describe "message build failures" do
    # Partition and offset other than 0, so the details cannot pass as constants
    let(:report) do
      producer.produce(topic: topic, payload: "payload 0", key: "key", partition: 1).wait
      producer.produce(topic: topic, payload: "payload 1", key: "key", partition: 1).wait
    end
    let(:polled) { [] }
    let(:destroyed) { [] }
    let(:record_state) { { active: true } }

    # Mocha cannot call through to the real method and a prepended module cannot be removed, so
    # it records only while this test runs
    before do
      state = record_state
      polled_addresses = polled
      destroyed_addresses = destroyed

      tpl = Rdkafka::Consumer::TopicPartitionList.new
      tpl.add_topic_and_partitions_with_offsets(topic, report.partition => report.offset)
      consumer.assign(tpl)

      Rdkafka::Bindings.singleton_class.prepend(
        Module.new do
          %i[rd_kafka_consumer_poll rd_kafka_consumer_poll_nb].each do |poll_method|
            define_method(poll_method) do |*args|
              super(*args).tap do |ptr|
                polled_addresses << ptr.address if state[:active] && !ptr.null?
              end
            end
          end

          define_method(:rd_kafka_message_destroy) do |ptr|
            destroyed_addresses << ptr.address if state[:active]

            super(ptr)
          end
        end
      )

      Rdkafka::Bindings.stubs(:rd_kafka_message_headers).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE)
    end

    after { record_state[:active] = false }

    def wait_for_build_error
      deadline = Time.now + 30

      while Time.now < deadline
        begin
          yield
        rescue Rdkafka::RdkafkaError => e
          return e
        end

        sleep 0.1
      end

      raise "No message build error within 30 seconds"
    end

    {
      poll: ->(consumer) { consumer.poll(100) },
      poll_nb: ->(consumer) { consumer.poll_nb(100) },
      poll_nb_each: ->(consumer) { consumer.poll_nb_each { |_| } }
    }.each do |poll_method, poll|
      describe "##{poll_method}" do
        let(:error) { wait_for_build_error { poll.call(consumer) } }

        it "raises the error with the topic, partition and offset of the message" do
          assert_equal(1, report.partition)
          assert_equal(1, report.offset)
          assert(error.message.start_with?("Error reading message headers"))
          assert_equal({ topic: topic, partition: report.partition, offset: report.offset }, error.details)
        end

        it "destroys the native message" do
          error

          refute_empty(polled)
          assert_equal(polled, destroyed)
        end
      end
    end

    def wait_for_batch
      deadline = Time.now + 30

      while Time.now < deadline
        batch = yield
        return batch unless batch.empty?

        sleep 0.1
      end

      raise "No batch within 30 seconds"
    end

    {
      poll_batch: ->(consumer) { consumer.poll_batch(100) },
      poll_batch_nb: ->(consumer) { consumer.poll_batch_nb(100) }
    }.each do |poll_method, poll|
      describe "##{poll_method}" do
        let(:batch) { wait_for_batch { poll.call(consumer) } }

        it "returns the error inline with the topic, partition and offset of the message" do
          assert_equal(1, report.partition)
          assert_equal(1, report.offset)
          assert_equal(1, batch.size)
          assert_kind_of(Rdkafka::RdkafkaError, batch.first)
          assert(batch.first.message.start_with?("Error reading message headers"))
          assert_equal({ topic: topic, partition: report.partition, offset: report.offset }, batch.first.details)
        end
      end
    end
  end

  describe "#each" do
    it "yields messages" do
      handles = []
      10.times do
        handles << producer.produce(
          topic: topic,
          payload: "payload 1",
          key: "key 1",
          partition: 0
        )
      end
      handles.each(&:wait)

      consumer.subscribe(topic)
      # Check the first 10 messages. Then close the consumer, which should break the each loop.
      consumer.each_with_index do |message, i|
        assert_kind_of(Rdkafka::Consumer::Message, message)
        break if i == 9
      end
      consumer.close
    end
  end

  describe "#each_batch" do
    it "expect to raise an error" do
      assert_raises(NotImplementedError) do
        consumer.each_batch {}
      end
    end
  end

  describe "#offsets_for_times" do
    it "raises when not TopicPartitionList" do
      assert_raises(TypeError) { consumer.offsets_for_times([]) }
    end

    it "raises an error when offsets_for_times fails" do
      tpl = Rdkafka::Consumer::TopicPartitionList.new

      Rdkafka::Bindings.expects(:rd_kafka_offsets_for_times).returns(7)

      assert_raises(Rdkafka::RdkafkaError) { consumer.offsets_for_times(tpl) }
    end

    context "when subscribed" do
      let(:timeout) { 1000 }

      before do
        consumer.subscribe(topic)

        # 1. partitions are assigned
        wait_for_assignment(consumer)

        refute_empty(consumer.assignment)

        # 2. eat unrelated messages
        while consumer.poll(timeout) do; end
      end

      after { consumer.unsubscribe }

      def send_one_message(val)
        producer.produce(
          topic: topic,
          payload: "payload #{val}",
          key: "key 0",
          partition: 0
        ).wait
      end

      it "returns a TopicParticionList with updated offsets" do
        send_one_message("a")
        send_one_message("b")
        send_one_message("c")

        consumer.poll(timeout)
        message = consumer.poll(timeout)
        consumer.poll(timeout)

        tpl = Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
          list.add_topic_and_partitions_with_offsets(
            topic,
            [
              [0, message.timestamp]
            ]
          )
        end

        tpl_response = consumer.offsets_for_times(tpl)

        assert_equal(message.offset, tpl_response.to_h[topic][0].offset)
      end
    end
  end

  # Only relevant in case of a consumer with separate queues
  describe "#events_poll" do
    let(:stats) { [] }
    let(:consumer) do
      config = rdkafka_consumer_config("statistics.interval.ms": 500)
      config.consumer_poll_set = false
      config.consumer
    end

    before do
      # Force topic creation before setting the statistics callback so the admin
      # client used inside TestTopics.create closes without the StatsCallback
      # competing for the GVL (which can hang the admin's polling thread join).
      topic
      Rdkafka::Config.statistics_callback = ->(published) { stats << published }
    end

    after { Rdkafka::Config.statistics_callback = nil }

    it "expect to run events_poll, operate and propagate stats on events_poll and not poll" do
      consumer.subscribe(topic)
      consumer.poll(1_000)

      assert_empty(stats)
      consumer.events_poll(-1)

      refute_empty(stats)
    end
  end

  # Only relevant in case of a consumer with separate queues
  describe "#events_poll_nb" do
    let(:stats) { [] }
    let(:consumer) do
      config = rdkafka_consumer_config("statistics.interval.ms": 500)
      config.consumer_poll_set = false
      config.consumer
    end

    before do
      # Force topic creation before setting the statistics callback so the admin
      # client used inside TestTopics.create closes without the StatsCallback
      # competing for the GVL (which can hang the admin's polling thread join).
      topic
      Rdkafka::Config.statistics_callback = ->(published) { stats << published }
    end

    after { Rdkafka::Config.statistics_callback = nil }

    it "returns the number of events processed" do
      consumer.subscribe(topic)
      result = consumer.events_poll_nb

      assert_kind_of(Integer, result)
      assert_operator(result, :>=, 0)
    end

    it "accepts a timeout parameter" do
      consumer.subscribe(topic)

      assert_operator(consumer.events_poll_nb(0), :>=, 0)
      assert_operator(consumer.events_poll_nb(100), :>=, 0)
    end

    it "processes events without releasing GVL" do
      consumer.subscribe(topic)
      consumer.poll(1_000)

      assert_empty(stats)

      # Wait for statistics to be ready
      sleep 0.6

      # Non-blocking poll should also process stats events
      consumer.events_poll_nb(100)

      refute_empty(stats)
    end
  end

  describe "#consumer_group_metadata_pointer" do
    let(:pointer) { consumer.consumer_group_metadata_pointer }

    after { Rdkafka::Bindings.rd_kafka_consumer_group_metadata_destroy(pointer) }

    it "expect to return a pointer" do
      assert_kind_of(FFI::Pointer, pointer)
    end
  end

  describe "a rebalance listener" do
    let(:consumer) do
      config = rdkafka_consumer_config
      config.consumer_rebalance_listener = listener
      config.consumer
    end

    context "with a working listener" do
      let(:listener) do
        Struct.new(:queue) do
          def on_partitions_assigned(list)
            collect(:assign, list)
          end

          def on_partitions_revoked(list)
            collect(:revoke, list)
          end

          def collect(name, list)
            partitions = list.to_h.map { |key, values| [key, values.map(&:partition)] }.flatten
            queue << ([name] + partitions)
          end
        end.new([])
      end

      it "gets notifications" do
        notify_listener(listener, topic: topic)

        assert_equal(
          [
            [:assign, topic, 0, 1, 2],
            [:revoke, topic, 0, 1, 2]
          ],
          listener.queue
        )
      end
    end

    context "with a broken listener" do
      let(:listener) do
        Struct.new(:queue) do
          def on_partitions_assigned(list)
            queue << :assigned
            raise "boom"
          end

          def on_partitions_revoked(list)
            queue << :revoked
            raise "boom"
          end
        end.new([])
      end

      it "handles callback exceptions" do
        notify_listener(listener, topic: topic)

        assert_equal([:assigned, :revoked], listener.queue)
      end
    end
  end

  describe "an offset commit listener" do
    let(:results) { Queue.new }
    let(:listener) do
      Struct.new(:results) do
        def on_offsets_committed(error, list)
          results << [error, list]
        end
      end.new(results)
    end
    let(:consumer) do
      config = rdkafka_consumer_config
      config.consumer_offset_commit_listener = listener
      config.consumer
    end

    # A fresh consumer that commits before it finds its coordinator gets `not_coordinator`
    before do
      consumer.subscribe(topic)
      wait_for_assignment(consumer)
    end

    def wait_for_commit_result(consumer, results, poll_method: :poll)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30

      while results.empty? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
        consumer.public_send(poll_method, 100)
      end

      results.pop(true)
    end

    def offsets_list(topic_name, offsets)
      Rdkafka::Consumer::TopicPartitionList.new.tap do |list|
        list.add_topic_and_partitions_with_offsets(topic_name, offsets)
      end
    end

    it "gets no error and the offsets of a successful async commit" do
      consumer.commit(offsets_list(topic, 0 => 1, 1 => 2), true)

      error, list = wait_for_commit_result(consumer, results)

      assert_nil(error)
      assert_predicate(list, :frozen?)
      assert_equal(
        [
          [0, 1, Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR],
          [1, 2, Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR]
        ],
        list.to_h[topic].map { |partition| [partition.partition, partition.offset, partition.err] }.sort
      )
    end

    it "gets the error and the partition errors of a failed async commit" do
      missing_topic = TestTopics.non_existing

      consumer.commit(offsets_list(missing_topic, 0 => 1), true)

      error, list = wait_for_commit_result(consumer, results)

      assert_kind_of(Rdkafka::RdkafkaError, error)
      assert_equal(:unknown_topic_or_part, error.code)
      assert_equal(
        [:unknown_topic_or_part],
        list.to_h[missing_topic].map { |partition| Rdkafka::RdkafkaError.new(partition.err).code }
      )
    end

    it "gets the result of a sync commit" do
      consumer.commit(offsets_list(topic, 0 => 3), false)

      error, list = wait_for_commit_result(consumer, results)

      assert_nil(error)
      assert_equal([3], list.to_h[topic].map(&:offset))
    end

    it "gets the result of an async commit when the consumer closes before a poll" do
      consumer.commit(offsets_list(topic, 0 => 4), true)
      consumer.close

      error, list = results.pop(true)

      assert_nil(error)
      assert_equal([4], list.to_h[topic].map(&:offset))
    end

    context "with consumer_poll_set false" do
      let(:consumer) do
        config = rdkafka_consumer_config
        config.consumer_offset_commit_listener = listener
        config.consumer_poll_set = false
        config.consumer
      end

      it "gets the result from events_poll" do
        consumer.commit(offsets_list(topic, 0 => 5), true)

        error, list = wait_for_commit_result(consumer, results, poll_method: :events_poll)

        assert_nil(error)
        assert_equal([5], list.to_h[topic].map(&:offset))
      end
    end

    context "with a listener that raises" do
      let(:listener) do
        Struct.new(:results) do
          def on_offsets_committed(error, list)
            results << [error, list]
            raise "boom"
          end
        end.new(results)
      end

      it "logs the exception and keeps polling" do
        Rdkafka::Config.logger.stubs(:error)
        Rdkafka::Config.logger.expects(:error).with("Unhandled exception: RuntimeError - boom").at_least_once

        consumer.commit(offsets_list(topic, 0 => 1), true)

        assert_nil(wait_for_commit_result(consumer, results).first)
        consumer.poll(100)
      end
    end

    context "with a listener for failed commits only" do
      let(:listener) do
        Struct.new(:results) do
          def on_offsets_commit_failed(error, list)
            results << [error, list]
          end
        end.new(results)
      end

      it "gets the error and the partition errors of a failed async commit" do
        missing_topic = TestTopics.non_existing

        consumer.commit(offsets_list(missing_topic, 0 => 1), true)

        error, list = wait_for_commit_result(consumer, results)

        assert_equal(:unknown_topic_or_part, error.code)
        assert_predicate(list, :frozen?)
        assert_equal(
          [:unknown_topic_or_part],
          list.to_h[missing_topic].map { |partition| Rdkafka::RdkafkaError.new(partition.err).code }
        )
      end

      it "does not build the list of a successful commit" do
        builds = 0
        # Mocha has no call-through. The test reads only the error, so a stand-in list is enough.
        Rdkafka::Consumer::TopicPartitionList
          .stubs(:from_native_tpl)
          .with { builds += 1 }
          .returns(Rdkafka::Consumer::TopicPartitionList.new)

        consumer.commit(offsets_list(topic, 0 => 1), true)
        # Results are served in order, so the failed one comes after the successful one
        consumer.commit(offsets_list(TestTopics.non_existing, 0 => 1), true)

        assert_equal(:unknown_topic_or_part, wait_for_commit_result(consumer, results).first.code)
        assert_empty(results)
        assert_equal(1, builds)
      end
    end

    context "with a listener for every commit and for failed commits" do
      let(:failed_results) { Queue.new }
      let(:listener) do
        Struct.new(:results, :failures) do
          def on_offsets_committed(error, list)
            results << [error, list]
          end

          def on_offsets_commit_failed(error, list)
            failures << [error, list]
          end
        end.new(results, failed_results)
      end

      it "does not report a commit with nothing new as failed" do
        consumer.commit(nil, true)

        assert_equal(:no_offset, wait_for_commit_result(consumer, results).first.code)
        assert_empty(failed_results)
      end

      it "reports a failed commit to both methods" do
        consumer.commit(offsets_list(TestTopics.non_existing, 0 => 1), true)

        assert_equal(:unknown_topic_or_part, wait_for_commit_result(consumer, results).first.code)
        assert_equal(:unknown_topic_or_part, failed_results.pop(true).first.code)
      end
    end

    context "with a listener for successful commits only" do
      let(:listener) do
        Struct.new(:results) do
          def on_offsets_commit_succeeded(list)
            results << [nil, list]
          end
        end.new(results)
      end
      let(:build_state) { { active: true, builds: 0 } }

      after { build_state[:active] = false }

      it "gets the offsets of a successful commit" do
        consumer.commit(offsets_list(topic, 0 => 3), true)

        error, list = wait_for_commit_result(consumer, results)

        assert_nil(error)
        assert_predicate(list, :frozen?)
        assert_equal([3], list.to_h[topic].map(&:offset))
      end

      it "does not build the list of a failed commit or of a commit with nothing new" do
        # Mocha has no call-through and the test reads the built list, so a prepended module
        # counts the builds. It cannot be removed, so it counts only while this test runs.
        state = build_state
        Rdkafka::Consumer::TopicPartitionList.singleton_class.prepend(
          Module.new do
            define_method(:from_native_tpl) do |pointer|
              state[:builds] += 1 if state[:active]

              super(pointer)
            end
          end
        )

        consumer.commit(offsets_list(TestTopics.non_existing, 0 => 1), true)
        consumer.commit(nil, true)
        # Results are served in order, so the successful one comes after the other two
        consumer.commit(offsets_list(topic, 0 => 1), true)

        assert_equal([1], wait_for_commit_result(consumer, results).last.to_h[topic].map(&:offset))
        assert_empty(results)
        assert_equal(1, state[:builds])
      end
    end

    context "with a listener for successful commits that does not want them now" do
      let(:listener) do
        Struct.new(:results) do
          def offsets_commit_succeeded_listened?
            false
          end

          def on_offsets_commit_succeeded(list)
            results << list
          end

          def on_offsets_commit_failed(error, list)
            results << error
          end
        end.new(results)
      end

      it "does not call it and does not build the list of a successful commit" do
        builds = 0
        # Mocha has no call-through. The test reads only the error, so a stand-in list is enough.
        Rdkafka::Consumer::TopicPartitionList
          .stubs(:from_native_tpl)
          .with { builds += 1 }
          .returns(Rdkafka::Consumer::TopicPartitionList.new)

        consumer.commit(offsets_list(topic, 0 => 1), true)
        # Results are served in order, so the failed one comes after the successful one
        consumer.commit(offsets_list(TestTopics.non_existing, 0 => 1), true)

        assert_equal(:unknown_topic_or_part, wait_for_commit_result(consumer, results).code)
        assert_empty(results)
        assert_equal(1, builds)
      end
    end

    context "with a listener for successful commits that raises" do
      let(:listener) do
        Struct.new(:results) do
          def on_offsets_commit_succeeded(list)
            results << list
            raise "boom"
          end
        end.new(results)
      end

      it "logs the exception and keeps polling" do
        Rdkafka::Config.logger.stubs(:error)
        Rdkafka::Config.logger.expects(:error).with("Unhandled exception: RuntimeError - boom").at_least_once

        consumer.commit(offsets_list(topic, 0 => 1), true)

        assert_equal([1], wait_for_commit_result(consumer, results).to_h[topic].map(&:offset))
        consumer.poll(100)
      end
    end

    context "with a listener whose check for successful commits raises" do
      let(:listener) do
        Struct.new(:results) do
          def offsets_commit_succeeded_listened?
            results << :checked
            raise "boom"
          end

          def on_offsets_commit_succeeded(list)
            results << list
          end
        end.new(results)
      end

      it "logs the exception, skips the commit and keeps polling" do
        Rdkafka::Config.logger.stubs(:error)
        Rdkafka::Config.logger.expects(:error).with("Unhandled exception: RuntimeError - boom").at_least_once

        consumer.commit(offsets_list(topic, 0 => 1), true)

        assert_equal(:checked, wait_for_commit_result(consumer, results))
        consumer.poll(100)

        assert_empty(results)
      end
    end

    context "with a listener for failed commits only that raises" do
      let(:listener) do
        Struct.new(:results) do
          def on_offsets_commit_failed(error, list)
            results << [error, list]
            raise "boom"
          end
        end.new(results)
      end

      it "logs the exception and keeps polling" do
        Rdkafka::Config.logger.stubs(:error)
        Rdkafka::Config.logger.expects(:error).with("Unhandled exception: RuntimeError - boom").at_least_once

        consumer.commit(offsets_list(TestTopics.non_existing, 0 => 1), true)

        assert_equal(:unknown_topic_or_part, wait_for_commit_result(consumer, results).first.code)
        consumer.poll(100)
      end
    end

    context "without a listener" do
      it "does not set the native callback" do
        Rdkafka::Bindings.expects(:rd_kafka_conf_set_offset_commit_cb).never

        rdkafka_consumer_config.consumer.close
      end
    end
  end

  context "methods that should not be called after a consumer has been closed" do
    before do
      consumer.close
    end

    # Affected methods and a non-invalid set of parameters for the method
    {
      subscribe: [nil],
      unsubscribe: nil,
      pause: [nil],
      resume: [nil],
      subscription: nil,
      assign: [nil],
      assignment: nil,
      committed: [],
      position: [],
      query_watermark_offsets: [nil, nil],
      assignment_lost?: [],
      poll_nb: [],
      metadata: [nil],
      lag: [nil],
      list_offsets: [{}]
    }.each do |method, args|
      it "raises an exception if #{method} is called" do
        error = assert_raises(Rdkafka::ClosedConsumerError) do
          if args.nil?
            consumer.public_send(method)
          else
            consumer.public_send(method, *args)
          end
        end
        assert_match(/#{method}/, error.message)
      end
    end
  end

  context "when the rebalance protocol is cooperative" do
    let(:consumer) do
      config = rdkafka_consumer_config(
        {
          "partition.assignment.strategy": "cooperative-sticky",
          debug: "consumer"
        }
      )
      config.consumer_rebalance_listener = listener
      config.consumer
    end

    let(:listener) do
      Struct.new(:queue) do
        def on_partitions_assigned(list)
          collect(:assign, list)
        end

        def on_partitions_revoked(list)
          collect(:revoke, list)
        end

        def collect(name, list)
          partitions = list.to_h.map { |key, values| [key, values.map(&:partition)] }.flatten
          queue << ([name] + partitions)
        end
      end.new([])
    end

    it "is able to assign and unassign partitions using the cooperative partition assignment APIs" do
      notify_listener(listener, topic: topic) do
        handles = []
        10.times do
          handles << producer.produce(
            topic: topic,
            payload: "payload 1",
            key: "key 1",
            partition: 0
          )
        end
        handles.each(&:wait)

        consumer.subscribe(topic)
        # Check the first 10 messages. Then close the consumer, which should break the each loop.
        consumer.each_with_index do |message, i|
          assert_kind_of(Rdkafka::Consumer::Message, message)
          break if i == 9
        end
      end

      assert_equal(
        [
          [:assign, topic, 0, 1, 2],
          [:revoke, topic, 0, 1, 2]
        ],
        listener.queue
      )
    end
  end

  describe "#oauthbearer_set_token" do
    context "when sasl not configured" do
      it "returns RD_KAFKA_RESP_ERR__STATE" do
        response = consumer.oauthbearer_set_token(
          token: "foo",
          lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
          principal_name: "kafka-cluster"
        )

        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE, response)
      end
    end

    context "when sasl configured" do
      let(:consumer_sasl) do
        rdkafka_producer_config(
          "security.protocol": "sasl_ssl",
          "sasl.mechanisms": "OAUTHBEARER"
        ).consumer
      end

      before { consumer_sasl }

      after do
        consumer_sasl.close
      end

      context "without extensions" do
        it "succeeds" do
          response = consumer_sasl.oauthbearer_set_token(
            token: "foo",
            lifetime_ms: Time.now.to_i * 1000 + 900 * 1000,
            principal_name: "kafka-cluster"
          )

          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, response)
        end
      end

      context "with extensions" do
        it "succeeds" do
          response = consumer_sasl.oauthbearer_set_token(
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

  describe "when reaching eof on a topic and eof reporting enabled" do
    let(:consumer) { rdkafka_consumer_config("enable.partition.eof": true).consumer }

    def collect_eof_error(consumer, &poll_block)
      consumer.subscribe(topic)
      eof_error = nil
      deadline = Time.now + 30

      loop do
        break if Time.now > deadline
        poll_block.call
      rescue Rdkafka::RdkafkaError => error
        if error.is_partition_eof?
          eof_error = error
          break
        end
      end

      eof_error
    end

    def assert_eof_details(error, expected_topic)
      refute_nil(error)
      assert_equal(:partition_eof, error.code)
      assert_equal(expected_topic, error.details[:topic])
      assert_kind_of(Integer, error.details[:partition])
      assert_kind_of(Integer, error.details[:offset])
    end

    before do
      producer.produce(topic: topic, key: "key eof", partition: 0).wait
    end

    it "raises :partition_eof with topic/partition/offset details via #poll" do
      error = collect_eof_error(consumer) { consumer.poll(100) }

      assert_eof_details(error, topic)
    end

    it "raises :partition_eof with topic/partition/offset details via #poll_nb" do
      error = collect_eof_error(consumer) { consumer.poll_nb(100) }

      assert_eof_details(error, topic)
    end

    it "raises :partition_eof with topic/partition/offset details via #poll_nb_each" do
      error = collect_eof_error(consumer) do
        consumer.poll_nb_each { |_| }
        sleep 0.05
      end

      assert_eof_details(error, topic)
    end

    it "returns :partition_eof with topic/partition/offset details via #poll_batch" do
      consumer.subscribe(topic)
      eof_error = nil
      deadline = Time.now + 30
      loop do
        break if Time.now > deadline
        results = consumer.poll_batch(100, max_items: 10)
        eof_error = results.find { |r| r.is_a?(Rdkafka::RdkafkaError) && r.is_partition_eof? }
        break if eof_error
      end

      assert_eof_details(eof_error, topic)
    end

    it "returns :partition_eof with topic/partition/offset details via #poll_batch_nb" do
      consumer.subscribe(topic)
      eof_error = nil
      deadline = Time.now + 30
      loop do
        break if Time.now > deadline
        results = consumer.poll_batch_nb(100, max_items: 10)
        eof_error = results.find { |r| r.is_a?(Rdkafka::RdkafkaError) && r.is_partition_eof? }
        break if eof_error
      end

      assert_eof_details(eof_error, topic)
    end
  end

  describe "long running consumption" do
    # Without auto commit the manual commit always has new stored offsets, so it cannot fail with
    # `no_offset` after the auto commit timer committed them first
    let(:consumer) { rdkafka_consumer_config("enable.auto.commit": false).consumer }
    let(:producer) { rdkafka_producer_config.producer }

    # A failed test must not leave the producer thread running: its client would keep
    # emitting statistics into the global callback of the tests that run after it
    after do
      @stop_producing = true
      # `join` re-raises an error the producer thread died with
      @producer_thread&.join
    ensure
      consumer.close
      producer.close
    end

    it "consumes messages continuously for 60 seconds" do
      consumer.subscribe(topic)
      wait_for_assignment(consumer)

      messages_count = 60
      messages_consumed = 0
      start_time = Time.now
      # `let` is not thread-safe, so the producer is built before the thread uses it
      producer

      # A fixed count, so a slow delivery on a loaded runner cannot lower the total. Sends are
      # paced against the start time to keep production spread over the 60 seconds
      @producer_thread = Thread.new do
        messages_count.times do |counter|
          break if @stop_producing

          producer.produce(
            topic: topic,
            payload: "payload #{counter}",
            key: "key #{counter}",
            partition: 0
          ).wait

          delay = start_time + counter + 1 - Time.now
          sleep(delay) if delay.positive?
        end
      end

      # Bounded above 60s so a broken consumer fails instead of hanging
      drain_deadline = start_time + 80
      while messages_consumed < messages_count && Time.now < drain_deadline
        message = consumer.poll(1000)
        next unless message

        assert_kind_of(Rdkafka::Consumer::Message, message)
        assert_equal(topic, message.topic)
        messages_consumed += 1
        consumer.commit if messages_consumed % 10 == 0
      end

      @stop_producing = true
      @producer_thread.join

      assert_equal(messages_count, messages_consumed)
    end
  end

  describe "#events_poll_nb_each" do
    it "does not raise when queue is empty" do
      consumer.events_poll_nb_each { |_| }
    end

    it "yields the count after each poll" do
      counts = []
      # Stub to return events, then zero
      Rdkafka::Bindings.stubs(:rd_kafka_poll_nb).returns(1, 1, 0)

      consumer.events_poll_nb_each { |count| counts << count }

      assert_equal([1, 1], counts)
    end

    it "stops when block returns :stop" do
      iterations = 0
      # Stub to always return events
      Rdkafka::Bindings.stubs(:rd_kafka_poll_nb).returns(1)

      consumer.events_poll_nb_each do |_count|
        iterations += 1
        :stop if iterations >= 3
      end

      assert_equal(3, iterations)
    end

    context "when consumer is closed" do
      before { consumer.close }

      it "raises ClosedConsumerError" do
        error = assert_raises(Rdkafka::ClosedConsumerError) { consumer.events_poll_nb_each { |_| } }
        assert_match(/events_poll_nb_each/, error.message)
      end
    end
  end

  describe "#poll_nb_each" do
    it "does not raise when queue is empty" do
      consumer.subscribe(topic)
      # Give it a moment to subscribe
      sleep 0.5

      messages = []
      consumer.poll_nb_each { |msg| messages << msg }

      assert_kind_of(Array, messages)
    end

    it "yields messages and respects :stop" do
      consumer.subscribe(topic)

      # Produce some messages
      5.times { |i| producer.produce(topic: topic, payload: "poll_nb_each test #{i}") }
      producer.flush

      # Consume messages with blocking poll to ensure they are fetched into the buffer
      deadline = Time.now + 30
      consumed = 0
      while Time.now < deadline && consumed < 2
        msg = consumer.poll(100)
        consumed += 1 if msg
      end

      # Produce more messages to ensure poll_nb_each has something to yield
      3.times { |i| producer.produce(topic: topic, payload: "poll_nb_each extra #{i}") }
      producer.flush
      sleep 1

      # Now test that :stop works
      messages = []
      consumer.poll_nb_each do |message|
        messages << message
        :stop if messages.size >= 1
      end

      assert_equal(1, messages.size)
    end

    it "properly cleans up message pointers" do
      consumer.subscribe(topic)

      producer.produce(topic: topic, payload: "cleanup test")
      producer.flush
      sleep 2

      # This should not leak memory - message_destroy is called in ensure
      consumer.poll_nb_each { |_| }
    end

    context "when consumer is closed" do
      before { consumer.close }

      it "raises ClosedConsumerError" do
        error = assert_raises(Rdkafka::ClosedConsumerError) { consumer.poll_nb_each { |_| } }
        assert_match(/poll_nb_each/, error.message)
      end
    end
  end

  describe "#poll_batch" do
    it "returns empty array if there is no subscription" do
      assert_equal([], consumer.poll_batch(1000, max_items: 10))
    end

    it "returns the same frozen empty array on every empty poll" do
      first = consumer.poll_batch(1000, max_items: 10)

      assert_empty(first)
      assert_predicate(first, :frozen?)
      assert_same(first, consumer.poll_batch(1000, max_items: 10))
    end

    it "returns empty array if there are no messages" do
      consumer.subscribe(topic)

      assert_equal([], consumer.poll_batch(1000, max_items: 10))
    end

    it "returns messages if there are some" do
      topic = TestTopics.create

      3.times do |i|
        producer.produce(
          topic: topic,
          payload: "payload #{i}",
          key: "key #{i}"
        ).wait
      end

      consumer.subscribe(topic)

      messages = []
      deadline = Time.now + 30
      while messages.size < 3 && Time.now < deadline
        messages.concat(consumer.poll_batch(1000, max_items: 10))
      end

      assert_equal(3, messages.size)
      messages.each do |message|
        assert_kind_of(Rdkafka::Consumer::Message, message)
      end
      assert_equal(["payload 0", "payload 1", "payload 2"], messages.map(&:payload).sort)
    end

    it "surfaces a per-message build error inline and keeps the rest of the batch" do
      topic = TestTopics.create

      3.times do |i|
        producer.produce(topic: topic, payload: "payload #{i}", key: "key #{i}", partition: 0).wait
      end

      # Fail building exactly one message (a header read error). Before the fix this raised out of
      # poll_batch and discarded every message already built; now it is returned inline.
      # A prepended module cannot be removed, so it fails a build only while this test runs.
      state = { active: true, call: 0 }
      timed_out = Rdkafka::Bindings::RD_KAFKA_RESP_ERR__TIMED_OUT
      Rdkafka::Consumer::Headers.singleton_class.prepend(
        Module.new do
          define_method(:from_native) do |native_message|
            if state[:active]
              state[:call] += 1
              raise Rdkafka::RdkafkaError.new(timed_out, "Error reading message headers") if state[:call] == 2
            end

            super(native_message)
          end
        end
      )

      begin
        consumer.subscribe(topic)

        results = []
        deadline = Time.now + 30
        while results.size < 3 && Time.now < deadline
          results.concat(consumer.poll_batch(1000, max_items: 10))
        end
      ensure
        state[:active] = false
      end

      built = results.select { |r| r.is_a?(Rdkafka::Consumer::Message) }
      errors = results.select { |r| r.is_a?(Rdkafka::RdkafkaError) }

      assert_equal(3, results.size)
      assert_equal(2, built.size)
      assert_equal(1, errors.size)
    end

    it "respects max_items" do
      topic = TestTopics.create

      10.times do |i|
        producer.produce(
          topic: topic,
          payload: "payload #{i}",
          key: "key #{i}"
        ).wait
      end

      consumer.subscribe(topic)

      # Wait for messages to be fetched
      deadline = Time.now + 30
      first = nil
      while first.nil? && Time.now < deadline
        first = consumer.poll(1000)
      end

      refute_nil(first)

      sleep 1

      batch = consumer.poll_batch(1000, max_items: 3)

      assert_operator(batch.size, :<=, 3)
    end

    it "destroys each native message exactly once when building one raises a non-RdkafkaError" do
      # Retain the Message structs, not just their pointers: an FFI::Pointer from #to_ptr does not
      # keep the owning struct alive, so GC could free the backing memory before poll_batch reads it.
      messages = Array.new(2) { Rdkafka::Bindings::Message.new }
      buffer = FFI::MemoryPointer.new(:pointer, messages.size)
      messages.each_with_index { |message, i| buffer.put_pointer(i * FFI::Pointer.size, message.to_ptr) }

      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue).returns(messages.size)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      # Building the message raises something other than RdkafkaError (e.g. a decode/encoding bug).
      Rdkafka::Consumer::Message.stubs(:new).raises("boom")

      destroyed = []
      Rdkafka::Bindings.stubs(:rd_kafka_message_destroy).with { |ptr| destroyed << ptr.address }

      error = assert_raises(RuntimeError) { consumer.poll_batch(100, max_items: messages.size) }
      assert_equal("boom", error.message)

      # Regression: the failing index must not be destroyed twice (double-free) nor leaked.
      assert_equal(messages.map { |message| message.to_ptr.address }.sort, destroyed.sort)
    end

    it "destroys each native message exactly once in poll_batch_nb when building one raises" do
      # Retain the Message structs, not just their pointers (see the poll_batch test above).
      messages = Array.new(2) { Rdkafka::Bindings::Message.new }
      buffer = FFI::MemoryPointer.new(:pointer, messages.size)
      messages.each_with_index { |message, i| buffer.put_pointer(i * FFI::Pointer.size, message.to_ptr) }

      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue_nb).returns(messages.size)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Consumer::Message.stubs(:new).raises("boom")

      destroyed = []
      Rdkafka::Bindings.stubs(:rd_kafka_message_destroy).with { |ptr| destroyed << ptr.address }

      error = assert_raises(RuntimeError) { consumer.poll_batch_nb(0, max_items: messages.size) }
      assert_equal("boom", error.message)

      assert_equal(messages.map { |message| message.to_ptr.address }.sort, destroyed.sort)
    end

    it "returns error events inline rather than raising" do
      message = Rdkafka::Bindings::Message.new.tap { |msg| msg[:err] = 20 }
      message_pointer = message.to_ptr
      buffer = FFI::MemoryPointer.new(:pointer, 1)
      buffer.put_pointer(0, message_pointer)

      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue).returns(1)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(message_pointer))

      consumer.subscribe(topic)

      results = consumer.poll_batch(100, max_items: 1)

      assert_equal(1, results.size)
      assert_kind_of(Rdkafka::RdkafkaError, results.first)
      assert_equal(20, results.first.rdkafka_response)
    end

    it "returns multiple error events from a batch in order" do
      msg1 = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 20 }
      msg2 = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 10 }
      ptr1 = msg1.to_ptr
      ptr2 = msg2.to_ptr
      buffer = FFI::MemoryPointer.new(:pointer, 2)
      buffer.put_pointer(0, ptr1)
      buffer.put_pointer(FFI::Pointer.size, ptr2)

      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue).returns(2)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr1))
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr2))

      consumer.subscribe(topic)

      results = consumer.poll_batch(100, max_items: 2)

      assert_equal(2, results.size)
      results.each { |result| assert_kind_of(Rdkafka::RdkafkaError, result) }
      assert_equal([20, 10], results.map(&:rdkafka_response))
    end

    it "returns messages and errors interleaved in arrival order" do
      err_msg = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 20 }
      ok_msg = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR }
      ptr_err = err_msg.to_ptr
      ptr_ok = ok_msg.to_ptr
      buffer = FFI::MemoryPointer.new(:pointer, 2)
      buffer.put_pointer(0, ptr_err)
      buffer.put_pointer(FFI::Pointer.size, ptr_ok)

      fake_message = Object.new
      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue).returns(2)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Consumer::Message.stubs(:new).returns(fake_message)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr_err))
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr_ok))

      consumer.subscribe(topic)

      results = consumer.poll_batch(100, max_items: 2)

      assert_equal(2, results.size)
      assert_kind_of(Rdkafka::RdkafkaError, results[0])
      assert_same(fake_message, results[1])
    end

    context "when consumer is closed" do
      before { consumer.close }

      it "raises ClosedConsumerError" do
        error = assert_raises(Rdkafka::ClosedConsumerError) do
          consumer.poll_batch(100, max_items: 10)
        end
        assert_match(/poll_batch/, error.message)
      end
    end
  end

  describe "#poll_batch_nb" do
    it "returns empty array if there is no subscription" do
      assert_equal([], consumer.poll_batch_nb(0, max_items: 10))
    end

    it "returns the same frozen empty array on every empty poll" do
      first = consumer.poll_batch_nb(0, max_items: 10)

      assert_empty(first)
      assert_predicate(first, :frozen?)
      assert_same(first, consumer.poll_batch_nb(0, max_items: 10))
    end

    it "returns empty array if there are no messages" do
      consumer.subscribe(topic)
      sleep 0.5

      assert_equal([], consumer.poll_batch_nb(0, max_items: 10))
    end

    it "defaults to timeout 0" do
      consumer.subscribe(topic)
      sleep 0.5

      assert_equal([], consumer.poll_batch_nb(max_items: 10))
    end

    it "returns messages if there are some" do
      topic = TestTopics.create

      3.times do |i|
        producer.produce(
          topic: topic,
          payload: "nb payload #{i}",
          key: "nb key #{i}"
        ).wait
      end

      consumer.subscribe(topic)

      # Wait for messages to arrive in the internal queue
      deadline = Time.now + 30
      first = nil
      while first.nil? && Time.now < deadline
        first = consumer.poll(1000)
      end

      refute_nil(first)

      sleep 1

      messages = consumer.poll_batch_nb(0, max_items: 10)

      messages.each do |message|
        assert_kind_of(Rdkafka::Consumer::Message, message)
      end
    end

    it "returns error events inline rather than raising" do
      message = Rdkafka::Bindings::Message.new.tap { |msg| msg[:err] = 20 }
      message_pointer = message.to_ptr
      buffer = FFI::MemoryPointer.new(:pointer, 1)
      buffer.put_pointer(0, message_pointer)

      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue_nb).returns(1)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(message_pointer))

      consumer.subscribe(topic)

      results = consumer.poll_batch_nb(0, max_items: 1)

      assert_equal(1, results.size)
      assert_kind_of(Rdkafka::RdkafkaError, results.first)
      assert_equal(20, results.first.rdkafka_response)
    end

    it "returns multiple error events from a batch in order" do
      msg1 = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 20 }
      msg2 = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 10 }
      ptr1 = msg1.to_ptr
      ptr2 = msg2.to_ptr
      buffer = FFI::MemoryPointer.new(:pointer, 2)
      buffer.put_pointer(0, ptr1)
      buffer.put_pointer(FFI::Pointer.size, ptr2)

      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue_nb).returns(2)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr1))
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr2))

      consumer.subscribe(topic)

      results = consumer.poll_batch_nb(0, max_items: 2)

      assert_equal(2, results.size)
      results.each { |result| assert_kind_of(Rdkafka::RdkafkaError, result) }
      assert_equal([20, 10], results.map(&:rdkafka_response))
    end

    it "returns messages and errors interleaved in arrival order" do
      err_msg = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 20 }
      ok_msg = Rdkafka::Bindings::Message.new.tap { |m| m[:err] = Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR }
      ptr_err = err_msg.to_ptr
      ptr_ok = ok_msg.to_ptr
      buffer = FFI::MemoryPointer.new(:pointer, 2)
      buffer.put_pointer(0, ptr_err)
      buffer.put_pointer(FFI::Pointer.size, ptr_ok)

      fake_message = Object.new
      Rdkafka::Bindings.expects(:rd_kafka_consume_batch_queue_nb).returns(2)
      consumer.stubs(batch_buffer: buffer, consumer_queue: FFI::Pointer::NULL)
      Rdkafka::Consumer::Message.stubs(:new).returns(fake_message)
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr_err))
      Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr_ok))

      consumer.subscribe(topic)

      results = consumer.poll_batch_nb(0, max_items: 2)

      assert_equal(2, results.size)
      assert_kind_of(Rdkafka::RdkafkaError, results[0])
      assert_same(fake_message, results[1])
    end

    context "when consumer is closed" do
      before { consumer.close }

      it "raises ClosedConsumerError" do
        error = assert_raises(Rdkafka::ClosedConsumerError) do
          consumer.poll_batch_nb(0, max_items: 10)
        end
        assert_match(/poll_batch_nb/, error.message)
      end
    end
  end

  describe "file descriptor access for fiber scheduler integration" do
    it "enables IO events on consumer queue" do
      consumer.subscribe(topic)

      signal_r, signal_w = IO.pipe
      consumer.enable_queue_io_events(signal_w.fileno)
      signal_r.close
      signal_w.close
    end

    it "enables IO events on background queue" do
      consumer.subscribe(topic)

      signal_r, signal_w = IO.pipe
      consumer.enable_background_queue_io_events(signal_w.fileno)
      signal_r.close
      signal_w.close
    end

    it "enables FD with payload option" do
      consumer.subscribe(topic)

      signal_r, signal_w = IO.pipe
      custom_payload = "hello"
      consumer.enable_queue_io_events(signal_w.fileno, custom_payload)
      signal_r.close
      signal_w.close
    end

    it "supports normal polling with IO events enabled" do
      consumer.subscribe(topic)

      # Setup IO event signaling
      signal_r, signal_w = IO.pipe
      consumer.enable_queue_io_events(signal_w.fileno)

      # Produce some messages
      producer.produce(topic: topic, payload: "test message 1")
      producer.produce(topic: topic, payload: "test message 2")
      producer.flush

      # Give consumer time to rebalance and fetch
      sleep 2

      # Try to poll messages directly
      messages = []
      10.times do
        msg = consumer.poll(100)
        messages << msg if msg
      end

      # We may or may not get messages depending on rebalancing, but should not error
      assert_kind_of(Array, messages)
      signal_r.close
      signal_w.close
    end

    context "when consumer is closed" do
      before { consumer.close }

      it "raises ClosedInnerError when enabling queue_io_events" do
        signal_r, signal_w = IO.pipe
        assert_raises(Rdkafka::ClosedInnerError) { consumer.enable_queue_io_events(signal_w.fileno) }
        signal_r.close
        signal_w.close
      end

      it "raises ClosedInnerError when enabling background_queue_io_events" do
        signal_r, signal_w = IO.pipe
        assert_raises(Rdkafka::ClosedInnerError) { consumer.enable_background_queue_io_events(signal_w.fileno) }
        signal_r.close
        signal_w.close
      end
    end
  end
end
