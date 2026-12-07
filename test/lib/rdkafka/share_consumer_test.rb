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
        exit((inherited_reports_closed && share_consumer.closed? && rejected) ? 0 : 1)
      end

      _, status = Process.wait2(pid)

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
          "Thread.handle_interrupt(DEFER_INTERRUPTS) do"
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

  # Trap handlers run only on the main thread, so the example itself calls `#with_native` and a
  # TracePoint sends the signal at an exact point of it
  describe "#with_native when a signal trap handler raises" do
    before do
      skip "TracePoint core method events need --debug on JRuby" if defined?(JRUBY_VERSION)

      share_consumer.subscription
    end

    context "when it raises before the interrupt mask of the release" do
      it "lets close finish" do
        method_trapped_at(Thread.singleton_class, :handle_interrupt, :call, [1]) do
          share_consumer.subscription
        end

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
          ["@operations_in_progress -= 1", 0],
          ["released = true", 1]
        ) { share_consumer.subscription }

        assert_close_finishes(share_consumer)
      end
    end
  end
end
