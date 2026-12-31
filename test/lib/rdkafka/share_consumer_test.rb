# frozen_string_literal: true

describe Rdkafka::ShareConsumer do
  let(:config) { rdkafka_share_consumer_config }
  let(:share_consumer) { config.share_consumer }

  after do
    share_consumer.close unless share_consumer.closed?
  end

  describe "share consumer creation" do
    it "creates a share consumer" do
      assert_kind_of(described_class, share_consumer)
      assert_same(false, share_consumer.closed?)
    end

    # Share consumers bypass `Config#build_native_client` (they own the native handle directly
    # instead of a NativeKafka wrapper), so registration has to happen in `Config#share_consumer`.
    # Without it `at_exit { Clients.close_all }` never sees them and librdkafka can be dlclosed
    # with a live share handle - the segfault the at_exit hook exists to prevent.
    it "registers itself so it is closed before Ruby shutdown finalization" do
      state = { active: true }
      registered = []

      # Mocha cannot call through to the real method and a prepended module cannot be removed,
      # so this records only while this test runs
      Rdkafka::Clients.singleton_class.prepend(
        Module.new do
          define_method(:register) do |client|
            registered << client if state[:active]
            super(client)
          end
        end
      )

      begin
        # Referencing the lazy `share_consumer` is what builds it, so the recorder has to be set
        # up first.
        built = share_consumer
      ensure
        state[:active] = false
      end

      assert_equal(1, registered.count { |client| client.equal?(built) })
    end

    it "raises ClientCreationError for properties librdkafka rejects for share consumers" do
      error = assert_raises(Rdkafka::Config::ClientCreationError) do
        rdkafka_share_consumer_config("enable.auto.commit": true).share_consumer
      end
      assert_match(/share consumer/, error.message)
    end

    it "raises ClientCreationError for auto.offset.reset" do
      error = assert_raises(Rdkafka::Config::ClientCreationError) do
        rdkafka_share_consumer_config("auto.offset.reset": "earliest").share_consumer
      end
      assert_match(/share consumer/, error.message)
    end

    it "raises ConfigError when a rebalance listener is set" do
      listener_config = rdkafka_share_consumer_config
      listener_config.consumer_rebalance_listener = Object.new

      error = assert_raises(Rdkafka::Config::ConfigError) do
        listener_config.share_consumer
      end
      assert_match(/rebalance/, error.message)
    end

    it "accepts the share-specific properties" do
      consumer = rdkafka_share_consumer_config(
        "share.acknowledgement.mode": "explicit",
        "max.poll.records": 100
      ).share_consumer

      assert_same(false, consumer.closed?)

      consumer.close
    end

    # Regression test for the bug where ShareConsumer#name was nil for the whole lifetime of a
    # share consumer unless OAuthBearer happened to be configured, which silently dropped every
    # share-consumer statistic and background error for downstreams (e.g. Karafka) that route the
    # global callbacks by matching the client name. The name must be derived from the native
    # handle like Consumer#name - available immediately, before any poll and without OAuth.
    it "exposes the librdkafka client name immediately after creation" do
      # Must be the real client name (e.g. "rdkafka#consumer-1"), matching what the statistics
      # and error callbacks carry - not the garbage rd_kafka_name returns for a raw share handle.
      assert_match(/\A\S+#consumer-\d+\z/, share_consumer.name)
    end

    it "keeps reporting its name after it is closed" do
      name = share_consumer.name
      share_consumer.close

      assert_equal(name, share_consumer.name)
    end
  end

  describe "#subscribe, #subscription and #unsubscribe" do
    it "raises ArgumentError for an empty subscribe instead of silently unsubscribing" do
      error = assert_raises(ArgumentError) do
        share_consumer.subscribe
      end
      assert_match(/empty subscribe/, error.message)
    end

    it "subscribes to topics and reads back the subscription" do
      share_consumer.subscribe("topic-a", "topic-b")

      assert_kind_of(Rdkafka::Consumer::TopicPartitionList, share_consumer.subscription)
      assert_equal(%w[topic-a topic-b], share_consumer.subscription.to_h.keys.sort)

      share_consumer.unsubscribe

      assert_empty(share_consumer.subscription.to_h)
    end
  end

  describe "#poll" do
    it "returns an empty array when there are no messages" do
      share_consumer.subscribe(TestTopics.non_existing)

      assert_equal([], share_consumer.poll(100))
    end

    it "raises when polling without a subscription" do
      error = assert_raises(Rdkafka::RdkafkaError) do
        share_consumer.poll(100)
      end
      assert_match(/subscribed/, error.message)
    end
  end

  describe "#events_poll and #events_poll_nb" do
    it "returns an event count without acquiring records when there is nothing to serve" do
      # Without a subscription nothing is fetched; events_poll just drains the main queue and
      # returns the number of events served (0 here), never records.
      assert_kind_of(Integer, share_consumer.events_poll(0))
      assert_kind_of(Integer, share_consumer.events_poll_nb(0))
    end

    it "does not raise when called without a subscription (unlike #poll)" do
      share_consumer.events_poll(0)
      share_consumer.events_poll_nb(0)
    end

    it "keeps the statistics callback firing while only events_poll is called (no record polling)" do
      received = []
      Rdkafka::Config.statistics_callback = ->(stats) { received << stats }

      # Rebuild with a low statistics interval so a callback is due within the loop below
      consumer = rdkafka_share_consumer_config("statistics.interval.ms": 100).share_consumer
      name = consumer.name

      begin
        consumer.subscribe(TestTopics.non_existing)

        # Never call #poll: only events_poll services the main queue here. If the statistics
        # callback still fires it proves events_poll drains the callbacks independently of
        # record acquisition.
        50.times do
          consumer.events_poll(100)
          break if received.any? { |s| s["name"] == name }
        end

        refute_empty(received)
        assert_includes(received.map { |s| s["name"] }, name)
      ensure
        consumer.close
        Rdkafka::Config.statistics_callback = nil
      end
    end
  end

  describe "#acknowledge" do
    # Minitest reserves `message`, so the record is the subject
    subject do
      stub(
        "share consumer message",
        topic: "topic",
        partition: 0,
        offset: 0
      )
    end

    it "raises ArgumentError for an unknown acknowledge type" do
      error = assert_raises(ArgumentError) do
        share_consumer.acknowledge(subject, :nack)
      end
      assert_match(/Unknown acknowledge type/, error.message)
    end

    it "raises RdkafkaError when acknowledging a record that was never delivered" do
      assert_raises(Rdkafka::RdkafkaError) do
        share_consumer.acknowledge(subject)
      end
    end
  end

  describe "#acknowledge_batch" do
    subject do
      [
        stub("first record", topic: "topic", partition: 0, offset: 0),
        stub("second record", topic: "topic", partition: 1, offset: 5)
      ]
    end

    it "raises ArgumentError for an unknown acknowledge type" do
      error = assert_raises(ArgumentError) do
        share_consumer.acknowledge_batch(subject, :nack)
      end
      assert_match(/Unknown acknowledge type/, error.message)
    end

    it "raises RdkafkaError naming the first record that was never delivered" do
      error = assert_raises(Rdkafka::RdkafkaError) do
        share_consumer.acknowledge_batch(subject)
      end
      assert_match(%r{Error acknowledging topic/0@0}, error.message)
    end

    it "returns nil for no records" do
      assert_nil(share_consumer.acknowledge_batch([]))
    end

    %i[topic partition offset].each do |missing|
      it "raises ArgumentError for an entry without ##{missing}" do
        entry = stub("entry", **{ topic: "topic", partition: 0, offset: 1 }.except(missing))

        error = assert_raises(ArgumentError) do
          share_consumer.acknowledge_batch([subject[0], entry])
        end
        assert_match(/Entry 1 is not a message to acknowledge/, error.message)
      end
    end

    it "raises ArgumentError naming the index of an entry that is not a message" do
      build_error = Rdkafka::RdkafkaError.new(
        Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE,
        details: { topic: "topic", partition: 0, offset: 1 }
      )

      error = assert_raises(ArgumentError) do
        share_consumer.acknowledge_batch([subject[0], build_error, subject[1]])
      end
      assert_match(/Entry 1 is not a message to acknowledge \(Rdkafka::RdkafkaError\)/, error.message)
    end

    it "raises ClosedConsumerError when the share consumer is closed" do
      share_consumer.close

      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.acknowledge_batch(subject) }
    end
  end

  describe "#commit_sync and #commit_async" do
    it "allows committing when there is nothing to commit" do
      share_consumer.commit_async
      share_consumer.commit_sync
    end
  end

  describe "#acknowledgement_commit_callback=" do
    it "raises TypeError for a non-callable callback" do
      assert_raises(TypeError) do
        share_consumer.acknowledgement_commit_callback = "not callable"
      end
    end

    it "accepts a callable and can be cleared with nil" do
      share_consumer.acknowledgement_commit_callback = ->(_results, _error) {}
      share_consumer.acknowledgement_commit_callback = nil
    end
  end

  describe "#close and #closed?" do
    it "closes the consumer and marks it closed" do
      share_consumer.close

      assert_same(true, share_consumer.closed?)
    end

    it "allows closing more than once" do
      share_consumer.close

      share_consumer.close
    end

    it "treats a share consumer inherited across fork as closed in the child, leaving teardown to the parent" do
      skip "Kernel#fork is not available" if defined?(JRUBY_VERSION)

      # librdkafka is not fork-safe: `fork` copies only the calling thread, so the broker/main
      # threads backing this handle do not exist in the child. An inherited share handle must
      # therefore report as closed in the child and `#close` must be a no-op there - never calling
      # `rd_kafka_share_destroy` on threads that no longer exist. Otherwise the child crashes
      # (SIGSEGV) when Ruby runs the inherited consumer's GC finalizer on exit.
      share_consumer # force creation in the parent so the child inherits a live, open handle

      pid = fork do
        ok = false
        begin
          # In the child the inherited handle belongs to another process. Exit 0 only when it reports
          # closed, its #close is a no-op leaving it closed, and a handle-touching call is rejected
          # (rather than dereferencing the inherited handle).
          inherited_reports_closed = share_consumer.closed?
          share_consumer.close
          rejected = begin
            share_consumer.poll(0)
            false
          rescue Rdkafka::ClosedConsumerError
            true
          end
          ok = inherited_reports_closed && share_consumer.closed? && rejected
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

      # A SIGSEGV here would mean the guard let the child destroy the handle
      assert_same(false, status.signaled?)
      assert_equal(0, status.exitstatus)

      # The parent created the handle, so it is unaffected: still open and usable.
      assert_same(false, share_consumer.closed?)
    end

    it "waits for an in-flight poll from another thread instead of crashing" do
      # Subscribing builds the consumer before the thread starts: `let` is not thread-safe
      share_consumer.subscribe(TestTopics.non_existing)

      poller = Thread.new do
        loop { share_consumer.poll(200) }
      rescue Rdkafka::ClosedConsumerError, Rdkafka::RdkafkaError
        :done
      end

      sleep(0.2)
      share_consumer.close

      assert_equal(:done, poller.join(15)&.value)
      assert_same(true, share_consumer.closed?)
    end

    context "when many threads use it at the same time" do
      let(:threads_count) { 16 }

      it "closes once the threads are done" do
        # Builds the consumer before the threads start: `let` is not thread-safe
        consumer = share_consumer
        barrier = Queue.new
        stop = false

        threads = Array.new(threads_count) do
          Thread.new do
            barrier.pop
            consumer.events_poll_nb(0) until stop
          end
        end

        threads_count.times { barrier << true }
        sleep(2)
        stop = true
        threads.each(&:join)

        closer = Thread.new { consumer.close }

        refute_nil(closer.join(5))
        assert_same(true, consumer.closed?)
      end
    end

    it "raises ClosedConsumerError for public methods after close" do
      share_consumer.close

      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.subscribe("topic") }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.unsubscribe }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.subscription }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.poll(0) }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.events_poll(0) }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.events_poll_nb(0) }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.acknowledge(nil) }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.commit_sync }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.commit_async }
      assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.acknowledgement_commit_callback = nil }
    end
  end

  describe "consuming with a share group" do
    let(:topic) { TestTopics.create(partitions: 2) }
    let(:group_id) { share_group_id }
    let(:share_consumer) { rdkafka_share_consumer_config("group.id": group_id).share_consumer }
    let(:producer) { rdkafka_producer_config.producer }

    after { producer.close }

    # share.auto.offset.reset is a broker-side group config (not a client property) and
    # defaults to latest, so it has to be set before the group first attaches to the
    # partitions for pre-produced records to be delivered. A loaded CI runner can take over 15s
    # to answer, and a wait timeout must not leave the admin emitting stats into later tests.
    def reset_share_group_to_earliest
      admin = rdkafka_config.admin
      admin.incremental_alter_configs(
        [
          {
            resource_type: Rdkafka::Bindings::RD_KAFKA_RESOURCE_GROUP,
            resource_name: group_id,
            configs: [{ name: "share.auto.offset.reset", value: "earliest", op_type: 0 }]
          }
        ]
      ).wait(max_wait_timeout_ms: 30_000)
    ensure
      admin&.close
    end

    def produce_and_wait(count, prefix)
      handles = count.times.map { |i| producer.produce(topic: topic, payload: "#{prefix}-#{i}") }
      handles.each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }
    end

    it "consumes produced messages with delivery counts" do
      reset_share_group_to_earliest

      handles = 10.times.map do |i|
        producer.produce(topic: topic, payload: "share-payload-#{i}", key: "share-key-#{i}")
      end
      handles.each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }

      share_consumer.subscribe(topic)

      messages = []
      30.times do
        messages.concat(share_consumer.poll(1_000))
        break if messages.size >= 10
      end

      assert_equal(10, messages.size)
      messages.each { |msg| assert_kind_of(Rdkafka::ShareConsumer::Message, msg) }
      assert_equal(10.times.map { |i| "share-payload-#{i}" }.sort, messages.map(&:payload).sort)
      assert_equal([1] * 10, messages.map(&:delivery_count))
      assert_same(true, messages.none?(&:error?))
      assert_kind_of(Time, messages.first.timestamp)
    end

    context "when acknowledging a poll batch with #acknowledge_batch" do
      let(:topic) { TestTopics.create(partitions: 1) }
      let(:share_consumer) do
        rdkafka_share_consumer_config(
          "group.id": group_id,
          "share.acknowledgement.mode": "explicit"
        ).share_consumer
      end

      before do
        reset_share_group_to_earliest
        produce_and_wait(10, "payload")
        share_consumer.subscribe(topic)
      end

      def first_batch
        30.times do
          batch = share_consumer.poll(1_000)
          return batch unless batch.empty?
        end

        []
      end

      it "acknowledges every record of the batch" do
        batch = first_batch

        assert_operator(batch.size, :>=, 3)
        assert_nil(share_consumer.acknowledge_batch(batch.reverse))

        results = share_consumer.commit_sync

        results.to_h.values.flatten.each do |partition|
          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, partition.err)
        end

        assert_kind_of(Array, share_consumer.poll(500))
      end

      it "keeps the records before a failed one acknowledged and leaves the rest" do
        batch = first_batch

        assert_operator(batch.size, :>=, 3)

        never_delivered = stub("never delivered", topic: topic, partition: 0, offset: 1_000)

        error = assert_raises(Rdkafka::RdkafkaError) do
          share_consumer.acknowledge_batch([batch[0], never_delivered, batch[1]])
        end
        assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE, error.rdkafka_response)
        assert_match(%r{Error acknowledging #{topic}/0@1000}, error.message)

        unacknowledged = assert_raises(Rdkafka::RdkafkaError) { share_consumer.poll(500) }
        assert_match(/#{batch.size - 1} records from previous poll have not been acknowledged/, unacknowledged.message)

        share_consumer.acknowledge_batch(batch.drop(1), :release)

        assert_kind_of(Array, share_consumer.poll(500))
      end

      it "acknowledges no record of a batch that holds an error entry" do
        batch = first_batch

        assert_operator(batch.size, :>=, 3)

        build_error = Rdkafka::RdkafkaError.new(
          Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE,
          details: { topic: topic, partition: 0, offset: 1_000 }
        )

        assert_raises(ArgumentError) do
          share_consumer.acknowledge_batch([batch[0], build_error, *batch.drop(1)])
        end

        unacknowledged = assert_raises(Rdkafka::RdkafkaError) { share_consumer.poll(500) }
        assert_match(/#{batch.size} records from previous poll have not been acknowledged/, unacknowledged.message)

        share_consumer.acknowledge_batch(batch, :release)

        assert_kind_of(Array, share_consumer.poll(500))
      end
    end

    context "when a message fails to build" do
      before do
        reset_share_group_to_earliest
        2.times { |i| producer.produce(topic: topic, payload: "payload-#{i}", partition: 1).wait }

        Rdkafka::Bindings.stubs(:rd_kafka_message_headers).returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE)
      end

      it "returns the error inline with the topic, partition and offset of the message" do
        share_consumer.subscribe(topic)

        results = []
        30.times do
          results.concat(share_consumer.poll(1_000))
          break if results.size >= 2
        end

        results.each { |result| assert_kind_of(Rdkafka::RdkafkaError, result) }
        results.each { |result| assert_match(/\AError reading message headers/, result.message) }
        assert_equal(
          [
            { topic: topic, partition: 1, offset: 0 },
            { topic: topic, partition: 1, offset: 1 }
          ],
          results.map(&:details)
        )
      end
    end

    context "when several async commits queue up for the same partition" do
      let(:topic) { TestTopics.create(partitions: 1) }
      let(:share_consumer) do
        rdkafka_share_consumer_config(
          "group.id": group_id,
          "share.acknowledgement.mode": "explicit"
        ).share_consumer
      end

      it "merges their acknowledgements in ascending offset order so the broker accepts them" do
        reset_share_group_to_earliest

        handles = 20.times.map { |i| producer.produce(topic: topic, payload: "payload-#{i}") }
        handles.each { |handle| handle.wait(max_wait_timeout_ms: 15_000) }

        results = Queue.new
        share_consumer.acknowledgement_commit_callback = ->(offsets, error) { results << [offsets, error] }
        share_consumer.subscribe(topic)

        # In explicit mode every delivered record must be acknowledged before the next poll, so
        # only the first non-empty batch is used
        messages = []
        30.times do
          messages = share_consumer.poll(1_000)
          break unless messages.empty?
        end

        assert_operator(messages.size, :>=, 8)

        # While the first async commit is in flight, the following ones are merged into the
        # batch pending for the partition. Acknowledging every fourth record per commit makes
        # those merged ranges interleave.
        messages.group_by.with_index { |_, i| i % 4 }.each_value do |slice|
          slice.each { |msg| share_consumer.acknowledge(msg, :accept) }
          share_consumer.commit_async
        end
        share_consumer.commit_sync

        acknowledged = []
        errors = []
        unsorted = []
        20.times do
          share_consumer.poll(500)

          until results.empty?
            offsets, error = results.pop
            errors << error if error
            offsets.each do |partition_offsets|
              acknowledged.concat(partition_offsets[:offsets])
              unsorted << partition_offsets[:offsets] unless partition_offsets[:offsets] == partition_offsets[:offsets].sort
            end
          end

          break if errors.any? || acknowledged.size >= messages.size
        end

        assert_empty(errors)
        assert_empty(unsorted)
        assert_equal(messages.map(&:offset).sort, acknowledged.sort)
      end
    end

    context "when unsubscribing while a share fetch is in flight" do
      let(:topic) { TestTopics.create(partitions: 1) }
      let(:member_config) { { "group.id": group_id, "share.acknowledgement.mode": "explicit" } }
      let(:share_consumer) { rdkafka_share_consumer_config(member_config).share_consumer }
      let(:other_consumer) { rdkafka_share_consumer_config(member_config).share_consumer }

      before { reset_share_group_to_earliest }

      after { other_consumer.close }

      it "releases what the fetch acquires so another member gets every record on its first delivery" do
        produce_and_wait(1, "first")

        share_consumer.subscribe(topic)
        first = []
        30.times do
          first = share_consumer.poll(500)
          break unless first.empty?
        end

        assert_equal(1, first.size)
        first.each { |msg| share_consumer.acknowledge(msg, :accept) }
        share_consumer.commit_sync
        # Nothing is left to fetch, so a long-polling ShareFetch stays in flight
        2.times { share_consumer.poll(500) }

        other_consumer.subscribe(topic)
        2.times { other_consumer.poll(300) }

        share_consumer.unsubscribe
        produce_and_wait(20, "payload")

        started = Time.now
        delivery_counts = []
        while delivery_counts.size < 20 && Time.now - started < 25
          other_consumer.poll(500).each do |msg|
            delivery_counts << msg.delivery_count
            other_consumer.acknowledge(msg, :accept)
          end
        end

        # Without releasing them, records acquired by the in-flight fetch reach the other member
        # only once their acquisition lock (30s by default) expires, as redeliveries
        assert_equal([1] * 20, delivery_counts)
        assert_operator(Time.now - started, :<, 10)
      end

      it "keeps fetching and acknowledging records after subscribing again" do
        produce_and_wait(5, "before")

        share_consumer.subscribe(topic)
        first = []
        30.times do
          first = share_consumer.poll(500)
          break unless first.empty?
        end

        refute_empty(first)
        first.each { |msg| share_consumer.acknowledge(msg, :accept) }
        share_consumer.commit_sync

        share_consumer.unsubscribe
        share_consumer.subscribe(topic)
        produce_and_wait(5, "after")

        callback_errors = []
        share_consumer.acknowledgement_commit_callback = ->(_offsets, error) { callback_errors << error if error }

        received = []
        60.times do
          share_consumer.poll(500).each do |msg|
            received << msg
            share_consumer.acknowledge(msg, :accept)
          end
          break if received.map(&:payload).count { |payload| payload.start_with?("after") } == 5
        end

        payloads = received.map(&:payload)

        5.times { |i| assert_includes(payloads, "after-#{i}") }
        received.each { |msg| assert_equal(1, msg.delivery_count) }

        results = share_consumer.commit_sync

        (results&.to_h || {}).values.flatten.map(&:err).each do |err|
          assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, err)
        end

        5.times { share_consumer.poll(200) }

        assert_empty(callback_errors)
      end
    end
  end

  describe "#with_native when the calling thread is interrupted" do
    before do
      skip "TracePoint core method events need --debug on JRuby" if defined?(JRUBY_VERSION)

      share_consumer.subscription
    end

    context "when raised before it takes the lock for the increment" do
      it "lets close finish" do
        parked = park_worker(:call, 1) { share_consumer.subscription }
        parked.thread.raise("interrupted")
        finish_parked_worker(parked)

        assert_close_finishes(share_consumer)
      end
    end

    context "when raised right after the increment" do
      it "lets close finish" do
        parked = park_worker(:return, 1) { share_consumer.subscription }
        parked.thread.raise("interrupted")
        finish_parked_worker(parked)

        assert_close_finishes(share_consumer)
      end
    end

    context "when raised before it takes the lock for the decrement" do
      it "lets close finish" do
        parked = park_worker(:call, 2) { share_consumer.subscription }
        parked.thread.raise("interrupted")
        finish_parked_worker(parked)

        assert_close_finishes(share_consumer)
      end
    end

    context "when raised at the first step of the release" do
      it "lets close finish" do
        parked = park_worker_at_line(
          described_class.instance_method(:with_native),
          "if counted"
        ) { share_consumer.subscription }
        parked.thread.raise("interrupted")
        finish_parked_worker(parked)

        assert_close_finishes(share_consumer)
      end
    end

    context "when killed before it takes the lock for the decrement" do
      it "lets close finish" do
        parked = park_worker(:call, 2) { share_consumer.subscription }
        parked.thread.kill
        finish_parked_worker(parked)

        assert_close_finishes(share_consumer)
      end
    end
  end

  # Real threads and no TracePoint, so this also runs on JRuby, which cannot stop a blocking native
  # call and delivers the kill only after the call returns
  describe "#with_native when the calling thread is killed in a blocking native call" do
    let(:entered) { Queue.new }
    let(:libc) do
      Module.new do
        extend FFI::Library

        ffi_lib FFI::Library::LIBC
        attach_function :sleep, [:uint], :uint, blocking: true
      end
    end

    before do
      # `let` is not thread-safe: build these before the workers share them
      share_consumer
      entered
      libc

      # Park each worker inside the native call `#subscription` makes, so the kill lands there
      Rdkafka::Bindings.stubs(:rd_kafka_share_subscription).with do |*|
        entered << true
        # long enough that entering all workers plus the wait below stays inside the call on a slow runner
        libc.sleep(3)
        true
      end.returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE)
    end

    it "lets close finish" do
      workers = Array.new(20) { Thread.new { share_consumer.subscription } }

      workers.size.times { assert_same(true, entered.pop(timeout: 5)) }
      # `entered` is filled just before the blocking call starts
      sleep(0.1)

      workers.each(&:kill)
      workers.each(&:join)
      # A killed thread has no value; a worker that finished the call raises instead
      assert_equal([nil] * 20, workers.map(&:value))

      assert_close_finishes(share_consumer)
    end
  end

  # Trap handlers run only on the main thread, so the example itself calls `#with_native` and a
  # TracePoint sends the signal at an exact point of it. Another thread that stays alive owns the
  # share consumer, so the calls of the main thread take the full protocol.
  describe "#with_native when a signal trap handler raises" do
    before do
      skip "TracePoint core method events need --debug on JRuby" if defined?(JRUBY_VERSION)

      consumer = share_consumer
      claimed = Queue.new
      @release_owner = Queue.new
      @owner = Thread.new do
        consumer.subscription
        claimed << true
        @release_owner.pop
      end
      claimed.pop
    end

    after do
      @release_owner&.push(true)
      @owner&.join
    end

    context "when it raises at the first step of the release" do
      it "lets close finish" do
        lines_trapped(described_class.instance_method(:with_native), ["if counted", 0]) do
          share_consumer.subscription
        end

        assert_close_finishes(share_consumer)
      end
    end

    # With `c_return` traced, MRI computes the decrement in a real `Integer#-` call, so an
    # interrupt can land after it returns and before the counter is written. The release has to
    # run again, exactly once.
    context "when it raises as the decrement is computed" do
      it "releases the call once" do
        method_trapped_at(Integer, :-, :return, [1]) { share_consumer.subscription }

        assert_equal(0, share_consumer.instance_variable_get(:@operations_in_progress))
        assert_close_finishes(share_consumer)
      end
    end

    context "when it raises before the lock for the decrement" do
      it "lets close finish" do
        method_trapped_at(Thread::Mutex, :synchronize, :call, [2]) { share_consumer.subscription }

        assert_close_finishes(share_consumer)
      end
    end

    context "when it raises before the lock for the decrement while close waits" do
      it "wakes close" do
        closer = nil

        wait_for_close = lambda do
          closer = Thread.new { share_consumer.close }
          sleep(0.01) until closer.status == "sleep"
        end

        method_trapped_at(Thread::Mutex, :synchronize, :call, [2], before_signal: wait_for_close) do
          share_consumer.subscription
        end

        refute_nil(closer.join(10))
      ensure
        closer&.kill
      end
    end

    context "when it raises after the decrement" do
      it "lets close finish" do
        method_trapped_at(Thread::Mutex, :synchronize, :return, [2]) { share_consumer.subscription }

        assert_close_finishes(share_consumer)
      end
    end

    context "when it raises again in the retried release" do
      it "lets close finish" do
        method_trapped_at(Thread::Mutex, :synchronize, :call, [2, 3]) { share_consumer.subscription }

        assert_close_finishes(share_consumer)
      end
    end

    context "when it raises before the decrement and again after the retried decrement" do
      it "lets close finish" do
        lines_trapped(
          described_class.instance_method(:with_native),
          ["@operations_in_progress, counted = @operations_in_progress - 1, false", 0],
          ["released = true", 1]
        ) { share_consumer.subscription }

        assert_close_finishes(share_consumer)
      end
    end
  end

  describe "#with_native single-owner fast path" do
    # How many calls hold the access mutex protocol and how many the owner's fast path, seen from
    # inside a call
    def counts_inside(consumer)
      consumer.send(:with_native, :subscription) do
        [
          consumer.instance_variable_get(:@operations_in_progress),
          consumer.instance_variable_get(:@owner_operations)
        ]
      end
    end

    before { skip "The fast path is MRI-only" unless RUBY_ENGINE == "ruby" }

    context "when used from one thread" do
      it "takes the full protocol only for the call that claims the consumer" do
        assert_equal([1, 0], counts_inside(share_consumer))
        assert_same(Thread.current, share_consumer.instance_variable_get(:@owner))

        500.times { share_consumer.subscription }

        assert_equal([0, 1], counts_inside(share_consumer))
      end

      it "takes neither the access mutex nor the interrupt mask" do
        share_consumer.subscription
        access_mutex = share_consumer.instance_variable_get(:@access_mutex)
        access_mutex.expects(:synchronize).never
        Thread.expects(:handle_interrupt).never

        share_consumer.subscription
      ensure
        access_mutex&.unstub(:synchronize)
        Thread.unstub(:handle_interrupt)
      end

      it "still raises when the consumer is closed" do
        share_consumer.subscription
        share_consumer.close

        assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.subscription }
        assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.events_poll_nb(0) }
      end

      it "drains the counter when the call raises" do
        share_consumer.subscription

        assert_raises(Rdkafka::RdkafkaError) { share_consumer.poll(0) }
        assert_equal(0, share_consumer.instance_variable_get(:@owner_operations))
      end
    end

    context "when another thread uses the same consumer" do
      it "takes the full protocol on that thread and keeps the owner" do
        consumer = share_consumer
        consumer.subscription

        seen = Array.new(4) { Thread.new { Array.new(10) { counts_inside(consumer) } } }.flat_map(&:value)

        assert_equal(40, seen.size)
        assert(seen.all? { |locked, owner| locked.positive? && owner.zero? })
        assert_same(Thread.current, consumer.instance_variable_get(:@owner))
        assert_equal(0, consumer.instance_variable_get(:@owner_operations))
        assert_equal(0, consumer.instance_variable_get(:@operations_in_progress))
      end

      it "releases the call on that thread without the interrupt mask" do
        consumer = share_consumer
        consumer.subscription
        Thread.expects(:handle_interrupt).never

        Thread.new { consumer.subscription }.join

        assert_equal(0, consumer.instance_variable_get(:@operations_in_progress))
      ensure
        Thread.unstub(:handle_interrupt)
      end
    end

    context "when the owner thread goes away" do
      it "hands ownership to the thread that takes over and drops the leftover count" do
        consumer = share_consumer
        first = Thread.new { consumer.subscription }
        first.join
        # What a `Thread#raise` landing between the increment and its `ensure` leaves behind
        consumer.instance_variable_set(:@owner_operations, 1)

        consumer.subscription

        assert_same(Thread.current, consumer.instance_variable_get(:@owner))
        assert_equal(0, consumer.instance_variable_get(:@owner_operations))
      end
    end

    context "when an owner call is in flight" do
      it "waits for it before closing" do
        consumer = share_consumer
        started = Queue.new
        finish = Queue.new
        holder = Thread.new do
          consumer.subscription
          consumer.send(:with_native, :subscription) do
            started << true
            finish.pop
          end
        end
        started.pop

        assert_equal(1, consumer.instance_variable_get(:@owner_operations))

        closer = Thread.new { consumer.close }

        assert_nil(closer.join(0.5))
        assert_same(false, consumer.closed?)

        finish << true

        refute_nil(closer.join(10))
        holder.join

        assert_same(true, consumer.closed?)
      end

      it "stops waiting when the owner died with a positive count" do
        consumer = share_consumer
        started = Queue.new
        victim = Thread.new do
          consumer.subscription
          consumer.send(:with_native, :subscription) do
            started << true
            sleep
          end
        end
        started.pop
        victim.kill
        victim.join
        # A kill runs the decrement in the `ensure`: put back what a skipped one leaves
        consumer.instance_variable_set(:@owner_operations, 1)

        closer = Thread.new { consumer.close }

        refute_nil(closer.join(10))
        assert_same(true, consumer.closed?)
      end

      it "logs once that it is still waiting, naming the owner" do
        stub_const("Rdkafka::Helpers::OwnerTracking::EXCLUSIVE_WAIT_WARN", 0.2)
        consumer = share_consumer
        started = Queue.new
        finish = Queue.new
        holder = Thread.new do
          consumer.subscription
          consumer.send(:with_native, :subscription) do
            started << true
            finish.pop
          end
        end
        started.pop
        Rdkafka::Config.logger.expects(:warn).with(regexp_matches(/\Awaiting to close the share consumer: #{Regexp.escape(holder.inspect)} has 1 operation/)).once

        closer = Thread.new { consumer.close }

        assert_nil(closer.join(0.6))

        finish << true

        refute_nil(closer.join(10))
        holder.join
      end
    end

    context "when close starts just before the owner's increment" do
      it "keeps the owner call off the handle until close has destroyed it" do
        consumer = share_consumer
        ran = false
        outcome = nil

        owner = park_worker_at_line(described_class.instance_method(:with_native), "@owner_operations += 1") do
          consumer.subscription
          consumer.send(:with_native, :subscription) { ran = true }
          outcome = :ran
        rescue Rdkafka::ClosedConsumerError
          outcome = :closed
        end

        closer = park_worker_on(:c_call, call: 1, client_call: -> { consumer.close }) do |tp|
          tp.method_id == :rd_kafka_share_destroy
        end

        owner.release << true

        assert_nil(owner.thread.join(0.5))
        assert_same(false, ran)

        finish_parked_worker(closer)

        refute_nil(owner.thread.join(10))
        owner.trace.disable

        assert_equal(:closed, outcome)
        assert_same(true, consumer.closed?)
      end
    end

    context "when a call holds the access mutex" do
      it "raises ClosedConsumerError when nothing owns the consumer yet" do
        access_mutex = share_consumer.instance_variable_get(:@access_mutex)

        access_mutex.synchronize do
          assert_raises(Rdkafka::ClosedConsumerError) { share_consumer.subscription }
        end
      end

      it "raises ClosedConsumerError when the owner has died" do
        consumer = share_consumer
        Thread.new { consumer.subscription }.join
        access_mutex = consumer.instance_variable_get(:@access_mutex)

        access_mutex.synchronize do
          assert_raises(Rdkafka::ClosedConsumerError) { consumer.subscription }
        end
      end
    end

    context "when a fiber scheduler runs the owner thread" do
      it "lets close from another fiber wait for an owner call suspended in the scheduler" do
        consumer = share_consumer
        closed = false

        runner = Thread.new do
          Fiber.set_scheduler(TestFiberScheduler.new)

          Fiber.schedule do
            consumer.subscription
            consumer.send(:with_native, :subscription) { sleep(0.2) }
          end

          Fiber.schedule do
            consumer.close
            closed = consumer.closed?
          end
        end

        refute_nil(runner.join(10))
        assert_same(true, closed)
      ensure
        runner&.kill
      end
    end

    context "when the owner calls while close waits for another thread" do
      it "waits for close and raises instead of using the handle" do
        consumer = share_consumer
        consumer.subscription
        started = Queue.new
        finish = Queue.new
        other = Thread.new do
          consumer.send(:with_native, :subscription) do
            started << true
            finish.pop
          end
        end
        started.pop
        closer = Thread.new { consumer.close }
        sleep(0.01) until consumer.instance_variable_get(:@closing)
        releaser = Thread.new do
          sleep(0.3)
          finish << true
        end

        assert_raises(Rdkafka::ClosedConsumerError) { consumer.subscription }
        refute_nil(closer.join(10))
        [other, releaser].each(&:join)
      end
    end

    context "when fibers of the owner thread use the consumer" do
      it "counts every fiber and drains when they finish" do
        share_consumer.subscription
        fibers = Array.new(2) { Fiber.new { share_consumer.send(:with_native, :subscription) { Fiber.yield } } }
        fibers.each(&:resume)

        assert_equal(2, share_consumer.instance_variable_get(:@owner_operations))

        fibers.each(&:resume)

        assert_equal(0, share_consumer.instance_variable_get(:@owner_operations))
      end

      it "waits for a fiber suspended inside a call before closing" do
        consumer = share_consumer
        consumer.subscription
        fiber = Fiber.new { consumer.send(:with_native, :subscription) { Fiber.yield } }
        fiber.resume

        closer = Thread.new { consumer.close }

        assert_nil(closer.join(0.5))

        fiber.resume

        refute_nil(closer.join(10))
        assert_same(true, consumer.closed?)
      end
    end

    context "when the owner closes from inside its own call" do
      it "waits as the full protocol does and leaves the handle alone" do
        consumer = share_consumer
        started = Queue.new
        owner = Thread.new do
          consumer.subscription
          consumer.send(:with_native, :subscription) do
            started << true
            consumer.close
          end
        end
        started.pop

        assert_nil(owner.join(0.5))
        assert_same(false, consumer.closed?)

        owner.kill
        owner.join

        closer = Thread.new { consumer.close }

        refute_nil(closer.join(10))
        assert_same(true, consumer.closed?)
      end
    end
  end

  describe "#with_native off MRI" do
    it "takes the full protocol for every call and claims no owner" do
      skip "MRI has the single-owner fast path" if RUBY_ENGINE == "ruby"

      3.times { share_consumer.subscription }

      assert_equal(1, share_consumer.send(:with_native, :subscription) { share_consumer.instance_variable_get(:@operations_in_progress) })
      assert_same(false, share_consumer.instance_variable_get(:@owner))
    end
  end

  # A signal trap handler runs on the main thread with blocking forbidden
  describe "#close from a signal trap handler" do
    before { skip "Depends on MRI's trap-context blocking restriction" if defined?(JRUBY_VERSION) }

    it "raises and leaves the handle alone while an owner call is in flight" do
      share_consumer.subscription

      result = share_consumer.send(:with_native, :subscription) do
        assert_equal(1, share_consumer.instance_variable_get(:@owner_operations))

        in_trap_context { share_consumer.close }
      end

      assert_equal(ThreadError, result)
      assert_same(false, share_consumer.closed?)

      share_consumer.close

      assert_same(true, share_consumer.closed?)
    end
  end

  describe "#close from a thread that already holds the access mutex" do
    it "raises and leaves the handle open" do
      access_mutex = share_consumer.instance_variable_get(:@access_mutex)

      assert_raises(ThreadError) { access_mutex.synchronize { share_consumer.close } }
      assert_same(false, share_consumer.closed?)
    end
  end
end
