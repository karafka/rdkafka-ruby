# frozen_string_literal: true

describe Rdkafka::NativeKafka do
  let(:opaque) { Rdkafka::Opaque.new }
  let(:thread) { mock("thread") }

  before do
    Rdkafka::Bindings.stubs(:rd_kafka_name).returns("producer-1")
    Thread.stubs(:new).returns(thread)
    thread.stubs(:name=).with("rdkafka.native_kafka#producer-1")
    thread.stubs(:[]=).with(:closing, anything)
    thread.stubs(:join)
    thread.stubs(:abort_on_exception=).with(anything)
  end

  after { client.close }

  let(:native) do
    config = rdkafka_producer_config
    config.send(:native_kafka, config.send(:native_config), :rd_kafka_producer)
  end

  let(:client) { described_class.new(native, run_polling_thread: true, opaque: opaque) }

  context "defaults" do
    it "sets the thread name" do
      thread.expects(:name=).with("rdkafka.native_kafka#producer-1")

      client
    end

    it "sets the thread to abort on exception" do
      thread.expects(:abort_on_exception=).with(true)

      client
    end

    it "sets the thread `closing` flag to false" do
      thread.expects(:[]=).with(:closing, false)

      client
    end
  end

  context "the polling thread" do
    it "is created" do
      Thread.expects(:new).returns(thread)

      client
    end
  end

  it "exposes the inner client" do
    client.with_inner do |inner|
      assert_equal(native, inner)
    end
  end

  context "when client was not yet closed (`nil`)" do
    it "is not closed" do
      refute_predicate(client, :closed?)
    end

    context "and attempt to close" do
      it "calls the `destroy` binding" do
        real_destroy = Rdkafka::Bindings.method(:rd_kafka_destroy)
        client
        Rdkafka::Bindings.expects(:rd_kafka_destroy).with(native)

        client.close
      ensure
        real_destroy&.call(native) if client.closed?
      end

      it "indicates to the polling thread that it is closing" do
        thread.expects(:[]=).with(:closing, true)

        client.close
      end

      it "joins the polling thread" do
        thread.expects(:join)

        client.close
      end

      it "closes and unassign the native client" do
        client.close

        assert_predicate(client, :closed?)
      end

      context "when an interrupt is delivered as the `destroy` binding returns" do
        before do
          @real_destroy = Rdkafka::Bindings.method(:rd_kafka_destroy)
          client
          Rdkafka::Bindings.stubs(:rd_kafka_destroy).raises(RuntimeError, "interrupted")
        end

        # The stub cannot call the real binding first, so the native client is destroyed here
        after { @real_destroy.call(native) }

        it "does not hand out the destroyed native client" do
          error = assert_raises(RuntimeError) { client.close }

          assert_equal("interrupted", error.message)
          assert_predicate(client, :closed?)
          assert_raises(Rdkafka::ClosedInnerError) { client.with_inner { |inner| inner } }
        end
      end
    end
  end

  context "when client was already closed" do
    before { client.close }

    it "is closed" do
      assert_predicate(client, :closed?)
    end

    context "and attempt to close again" do
      it "does not call the `destroy` binding" do
        Rdkafka::Bindings.expects(:rd_kafka_destroy).never

        client.close
      end

      it "does not indicate to the polling thread that it is closing" do
        thread.expects(:[]=).with(:closing, true).never

        client.close
      end

      it "does not join the polling thread" do
        thread.expects(:join).never

        client.close
      end

      it "does not close and unassign the native client again" do
        client.close

        assert_predicate(client, :closed?)
      end
    end
  end

  context "when the handle was inherited across fork" do
    before do
      client
      child_pid = Process.pid + 1
      Process.stubs(:pid).returns(child_pid)
    end

    context "and attempt to close" do
      it "does not call the `destroy` binding" do
        real_destroy = Rdkafka::Bindings.method(:rd_kafka_destroy)
        Rdkafka::Bindings.expects(:rd_kafka_destroy).never

        client.close
      ensure
        real_destroy&.call(native)
      end
    end
  end

  it "provides a finalizer that closes the native kafka client" do
    refute_predicate(client, :closed?)

    client.finalizer.call("some-ignored-object-id")

    assert_predicate(client, :closed?)
  end
end

# Separate describe block for FD API tests to avoid interference with mocked threading tests
describe Rdkafka::NativeKafka, "#enable_main_queue_io_events and #enable_background_queue_io_events" do
  let(:config) { rdkafka_producer_config }
  let(:native) { config.send(:native_kafka, config.send(:native_config), :rd_kafka_producer) }
  let(:opaque) { Rdkafka::Opaque.new }
  let(:client) { described_class.new(native, run_polling_thread: false, opaque: opaque, auto_start: false) }

  after { client.close unless client.closed? }

  it "allows IO events when polling thread is not active" do
    signal_r, signal_w = IO.pipe

    client.enable_main_queue_io_events(signal_w.fileno)
    client.enable_background_queue_io_events(signal_w.fileno)

    signal_r.close
    signal_w.close
  end

  it "accepts custom payload for IO events" do
    signal_r, signal_w = IO.pipe
    payload = "custom"

    client.enable_main_queue_io_events(signal_w.fileno, payload)

    signal_r.close
    signal_w.close
  end

  context "when client is closed" do
    before { client.close }

    it "raises ClosedInnerError when enabling main_queue_io_events" do
      signal_r, signal_w = IO.pipe
      assert_raises(Rdkafka::ClosedInnerError) { client.enable_main_queue_io_events(signal_w.fileno) }
      signal_r.close
      signal_w.close
    end

    it "raises ClosedInnerError when enabling background_queue_io_events" do
      signal_r, signal_w = IO.pipe
      assert_raises(Rdkafka::ClosedInnerError) { client.enable_background_queue_io_events(signal_w.fileno) }
      signal_r.close
      signal_w.close
    end
  end
end

# Separate describe block with real threads, which the mocked threading tests above stub out
describe Rdkafka::NativeKafka, "#with_inner from many threads" do
  context "when many threads use a producer" do
    let(:producer) { rdkafka_producer_config.producer }
    let(:threads_count) { 16 }

    # `let` is not thread-safe: build the producer before the threads share it
    before { producer }

    after { producer.close unless producer.closed? }

    it "closes once the threads are done" do
      barrier = Queue.new
      stop = false

      threads = Array.new(threads_count) do
        Thread.new do
          barrier.pop
          producer.queue_size until stop
        end
      end

      threads_count.times { barrier << true }
      sleep(2)
      stop = true
      threads.each(&:join)

      closer = Thread.new { producer.close }

      refute_nil(closer.join(5))
    end
  end

  context "when a callback on the polling thread uses the handle while close runs" do
    let(:producer) do
      rdkafka_producer_config(
        "bootstrap.servers": "127.0.0.1:9095",
        "message.timeout.ms": 1_000
      ).producer
    end

    after { producer.close unless producer.closed? }

    it "closes once the callback is done" do
      closing = Queue.new
      results = Queue.new

      producer.delivery_callback = lambda do |_report|
        closing << true
        sleep(0.5)

        results << producer.oauthbearer_set_token(
          token: "token",
          lifetime_ms: (Time.now.to_i + 900) * 1_000,
          principal_name: "kafka-cluster"
        )
      end

      producer.produce(topic: "produce_test_topic", payload: "payload")
      closing.pop

      closer = Thread.new { producer.close }

      refute_nil(closer.join(5))
      assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__STATE, results.pop)
    end
  end

  context "when a produce is in progress while close starts" do
    let(:producer) do
      rdkafka_producer_config(
        "bootstrap.servers": "127.0.0.1:9095",
        "message.timeout.ms": 1_000
      ).producer
    end
    let(:producing) { Queue.new }
    let(:delay_state) { { active: true } }

    # Mocha cannot call through to the real method and a prepended module cannot be removed, so
    # it delays the produce only while this test runs. `let` is not thread-safe: the producer is
    # built before the produce thread uses it
    before do
      state = delay_state
      queue = producing

      producer

      Rdkafka::Bindings.singleton_class.prepend(
        Module.new do
          define_method(:rd_kafka_producev) do |*args|
            if state[:active]
              queue << true
              sleep(0.5)
            end

            super(*args)
          end
        end
      )
    end

    after do
      delay_state[:active] = false
      producer.close unless producer.closed?
    end

    it "delivers its report before the handle is destroyed" do
      producer_thread = Thread.new do
        producer.produce(topic: "produce_test_topic", payload: "payload")
      end

      producing.pop
      producer.close
      report = producer_thread.value.wait(max_wait_timeout_ms: 1_000, raise_response_error: false)

      assert_equal(:msg_timed_out, report.error.code)
    end
  end

  context "when operations overlap so that one is always in progress" do
    let(:consumer) { rdkafka_consumer_config.consumer }

    # `let` is not thread-safe: build the consumer before the threads share it
    before { consumer }

    after { consumer.close unless consumer.closed? }

    it "does not start new operations while close waits" do
      threads = Array.new(2) do |i|
        Thread.new do
          sleep(0.025 * i)

          loop { consumer.poll(50) }
        rescue Rdkafka::ClosedConsumerError, Rdkafka::ClosedInnerError
          nil
        end
      end

      sleep(0.2)
      closer = Thread.new { consumer.close }

      refute_nil(closer.join(5))
      threads.each(&:join)
    end
  end
end

# Separate describe block with real threads parked by TracePoint, to deliver an interrupt at an
# exact point of `#with_inner`
describe Rdkafka::NativeKafka, "#with_inner when the calling thread is interrupted" do
  let(:producer) { rdkafka_producer_config.producer }
  let(:release) { Queue.new }
  let(:parked) { Queue.new }

  before do
    skip "TracePoint core method events need --debug on JRuby" if defined?(JRUBY_VERSION)

    producer.queue_size
    # `let` is not thread-safe: build the queues before the worker thread uses them
    release
    parked
  end

  after { producer.close unless producer.closed? }

  # Runs `producer.queue_size` in a new thread and parks it when the given `Mutex#synchronize`
  # call that `#with_inner` makes starts (`:call`) or ends (`:return`): the first takes the lock
  # for the increment, the second the lock for the decrement. `Mutex#synchronize` is a C method
  # before Ruby 4.0, so both kinds of events are traced.
  def park_worker(event, call)
    park_worker_on(event, :"c_#{event}", call: call) do |tp|
      tp.defined_class == Thread::Mutex && tp.method_id == :synchronize
    end
  end

  # Runs `producer.queue_size` in a new thread and parks it at the given line of
  # `lib/rdkafka/native_kafka.rb`, found by its code
  def park_worker_at_line(code)
    path = Rdkafka::NativeKafka.instance_method(:with_inner).source_location.first
    lineno = File.readlines(path).index { |line| line.strip == code } + 1

    park_worker_on(:line, call: 1) { |tp| tp.path == path && tp.lineno == lineno }
  end

  def park_worker_on(*events, call:, &matches)
    calls = 0
    worker = nil

    trace = TracePoint.new(*events) do |tp|
      next unless Thread.current == worker
      next unless matches.call(tp)

      calls += 1
      next unless calls == call

      parked << true
      release.pop
    end

    worker = Thread.new do
      Thread.stop
      producer.queue_size
    rescue
      nil
    end

    sleep(0.01) until worker.status == "sleep"
    trace.enable
    worker.run

    assert_same(true, parked.pop(timeout: 5))

    [worker, trace]
  end

  def assert_close_finishes(worker, trace)
    release << true
    worker.join(5)
    trace.disable

    closer = Thread.new { producer.close }

    refute_nil(closer.join(5))
  ensure
    closer&.kill
  end

  context "when raised before it takes the lock for the increment" do
    it "lets close finish" do
      worker, trace = park_worker(:call, 1)
      worker.raise("interrupted")

      assert_close_finishes(worker, trace)
    end
  end

  context "when raised right after the increment" do
    it "lets close finish" do
      worker, trace = park_worker(:return, 1)
      worker.raise("interrupted")

      assert_close_finishes(worker, trace)
    end
  end

  context "when raised before it takes the lock for the decrement" do
    it "lets close finish" do
      worker, trace = park_worker(:call, 2)
      worker.raise("interrupted")

      assert_close_finishes(worker, trace)
    end
  end

  context "when raised at the first step of the release" do
    it "lets close finish" do
      worker, trace = park_worker_at_line("Thread.handle_interrupt(DEFER_INTERRUPTS) do")
      worker.raise("interrupted")

      assert_close_finishes(worker, trace)
    end
  end

  context "when killed before it takes the lock for the decrement" do
    it "lets close finish" do
      worker, trace = park_worker(:call, 2)
      worker.kill

      assert_close_finishes(worker, trace)
    end
  end
end

# Separate describe block: trap handlers run only on the main thread, so the example itself calls
# `#with_inner` and a TracePoint sends the signal at an exact point of it
describe Rdkafka::NativeKafka, "#with_inner when a signal trap handler raises" do
  let(:producer) { rdkafka_producer_config.producer }
  let(:trapped) { Class.new(StandardError) }

  before do
    skip "TracePoint core method events need --debug on JRuby" if defined?(JRUBY_VERSION)

    producer.queue_size
  end

  after { producer.close unless producer.closed? }

  # Runs the block and raises from a `USR1` trap handler at each of the given matching events
  def trapped_at(events, calls, matches, before_signal: nil)
    error = trapped
    previous = trap("USR1") { raise error }
    seen = 0

    trace = TracePoint.new(*events) do |tp|
      next unless matches.call(tp)

      seen += 1
      next unless calls.include?(seen)

      before_signal&.call
      Process.kill("USR1", Process.pid)
      sleep(5)
    end

    assert_raises(error) { trace.enable { yield } }
  ensure
    trap("USR1", previous)
  end

  # Calls `producer.queue_size` and raises from a `USR1` trap handler at each of the given calls
  # of the method that `#with_inner` makes
  def queue_size_trapped_at(klass, method_id, event, calls, before_signal: nil)
    matches = ->(tp) { tp.defined_class == klass && tp.method_id == method_id }

    trapped_at([event, :"c_#{event}"], calls, matches, before_signal: before_signal) do
      producer.queue_size
    end
  end

  # Runs the block and raises from a `USR1` trap handler at the first run of each of the given
  # lines of `native_kafka.rb`, in order, given as `[stripped line, occurrence]`
  def lines_trapped(*lines, &)
    path = described_class.instance_method(:with_inner).source_location.first
    source = File.readlines(path).map(&:strip)

    linenos = lines.map do |text, occurrence|
      source.each_index.select { |index| source[index] == text }.fetch(occurrence) + 1
    end

    matches = ->(tp) { tp.path == path && linenos.include?(tp.lineno) }

    trapped_at([:line], (1..linenos.size).to_a, matches, &)
  end

  def assert_close_finishes(client = producer)
    closer = Thread.new { client.close }

    refute_nil(closer.join(5))
  ensure
    closer&.kill
  end

  context "when it raises before the interrupt mask of the release" do
    it "lets close finish" do
      queue_size_trapped_at(Thread.singleton_class, :handle_interrupt, :call, [1])

      assert_close_finishes
    end
  end

  context "when it raises before the lock for the decrement" do
    it "lets close finish" do
      queue_size_trapped_at(Thread::Mutex, :synchronize, :call, [2])

      assert_close_finishes
    end
  end

  context "when it raises before the lock for the decrement while close waits" do
    it "wakes close" do
      closer = nil

      wait_for_close = lambda do
        closer = Thread.new { producer.close }
        sleep(0.01) until closer.status == "sleep"
      end

      queue_size_trapped_at(Thread::Mutex, :synchronize, :call, [2], before_signal: wait_for_close)

      refute_nil(closer.join(5))
    ensure
      closer&.kill
    end
  end

  context "when it raises after the decrement" do
    it "lets close finish" do
      queue_size_trapped_at(Thread::Mutex, :synchronize, :return, [2])

      assert_close_finishes
    end
  end

  context "when it raises again in the retried release" do
    it "lets close finish" do
      queue_size_trapped_at(Thread::Mutex, :synchronize, :call, [2, 3])

      assert_close_finishes
    end
  end

  context "when it raises before the decrement and again after the retried decrement" do
    it "lets close finish" do
      lines_trapped(["@operations_in_progress -= 1", 1], ["released = true", 1]) do
        producer.queue_size
      end

      assert_close_finishes
    end
  end

  # `Consumer#close` calls `#with_inner` while it holds the lock
  context "when the call holds the lock" do
    let(:consumer) { rdkafka_consumer_config.consumer }

    # Build it first: building runs `#with_inner`, which the traps below must not catch
    before { consumer }

    after { consumer.close unless consumer.closed? }

    context "when it raises after the decrement" do
      it "lets close finish" do
        lines_trapped(["released = true", 0]) { consumer.close }

        assert_close_finishes(consumer)
      end
    end

    context "when it raises before the decrement and again after the retried decrement" do
      it "lets close finish" do
        lines_trapped(["@operations_in_progress -= 1", 0], ["released = true", 1]) do
          consumer.close
        end

        assert_close_finishes(consumer)
      end
    end
  end
end

# Separate describe block for the single-owner fast path of `#with_inner`. Uses real threads, and
# counts calls to `#slow_with_inner` to say which path a call took.
describe Rdkafka::NativeKafka, "#with_inner single-owner fast path" do
  # Counts the calls that took the full lock protocol
  SlowCounter = Module.new do
    def slow_with_inner(&block)
      @slow_calls = (@slow_calls || 0) + 1
      super
    end
  end

  # `let` memoization is not thread-safe, so anything a spawned thread touches is hoisted into a
  # local by the examples that spawn.
  def native_kafka_for(client)
    client.instance_variable_get(:@native_kafka).tap do |native_kafka|
      native_kafka.singleton_class.prepend(SlowCounter)
    end
  end

  def slow_calls(native_kafka)
    native_kafka.instance_variable_get(:@slow_calls) || 0
  end

  # `Queue#pop(5)` is a non-blocking pop, not a timeout
  def pop_within(queue, seconds)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + seconds

    loop do
      return queue.pop(true)
    rescue ThreadError
      return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep(0.01)
    end
  end

  # There is no fast path where there is no GVL to make one plain ivar write safe: `#with_inner` is
  # `#slow_with_inner` there, and the alias does not go through the counter prepended above anyway
  before { skip "The fast path is MRI-only" unless RUBY_ENGINE == "ruby" }

  context "when a consumer is used from one thread" do
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:native_kafka) { native_kafka_for(consumer) }

    after { consumer.close unless consumer.closed? }

    it "takes the slow path only for the call that claims the handle" do
      native_kafka.with_inner { |inner| inner }

      500.times { native_kafka.with_inner { |inner| inner } }

      assert_equal(1, slow_calls(native_kafka))
    end

    it "still raises when the handle is closed" do
      native_kafka.with_inner { |inner| inner }
      consumer.close

      assert_raises(Rdkafka::ClosedInnerError) { native_kafka.with_inner { |inner| inner } }
    end

    it "does not claim the handle for a call nested inside #synchronize" do
      native_kafka.synchronize { |inner| inner }

      assert_nil(native_kafka.instance_variable_get(:@owner))
    end

    it "claims the handle for the first call made outside #synchronize" do
      native_kafka.with_inner { |inner| inner }

      assert_same(Thread.current, native_kafka.instance_variable_get(:@owner))
    end

    it "works when #synchronize runs before anything else" do
      refute_nil(native_kafka.synchronize { |inner| inner })
    end
  end

  context "when a handle has a background polling thread" do
    let(:producer) { rdkafka_producer_config.producer }
    let(:native_kafka) { native_kafka_for(producer) }

    after { producer.close unless producer.closed? }

    it "never uses the fast path, because there is no single owner" do
      200.times { native_kafka.with_inner { |inner| inner } }

      assert_equal(200, slow_calls(native_kafka))
    end
  end

  context "when another thread uses the same consumer" do
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:native_kafka) { native_kafka_for(consumer) }

    after { consumer.close unless consumer.closed? }

    it "runs the block on the other thread and drains the counters" do
      nk = native_kafka
      nk.with_inner { |inner| inner }
      inner = nk.instance_variable_get(:@inner)
      seen = []

      threads = Array.new(4) { Thread.new { nk.with_inner { |i| seen << i } } }
      threads.each(&:join)

      assert_equal([inner] * 4, seen)
      assert_equal(0, nk.instance_variable_get(:@owner_operations))
      assert_equal(0, nk.instance_variable_get(:@operations_in_progress))
    end

    it "keeps the original owner" do
      nk = native_kafka
      nk.with_inner { |inner| inner }

      Thread.new { nk.with_inner { |inner| inner } }.join

      assert_same(Thread.current, nk.instance_variable_get(:@owner))
    end

    it "waits for an operation in flight on the owner thread before closing" do
      nk = native_kafka
      started = Queue.new
      holder = Thread.new {
        nk.with_inner {
          started << true
          sleep 0.6
        }
      }
      started.pop

      closed_after = nil
      closer = Thread.new do
        began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        consumer.close
        closed_after = Process.clock_gettime(Process::CLOCK_MONOTONIC) - began
      end

      refute_nil(closer.join(5))
      holder.join

      assert_operator(closed_after, :>=, 0.3)
    end
  end

  context "when an operation is left in flight" do
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:native_kafka) { native_kafka_for(consumer) }

    it "does not hang close when the thread that started it is gone" do
      nk = native_kafka
      started = Queue.new
      victim = Thread.new {
        nk.with_inner {
          started << true
          sleep 30
        }
      }
      started.pop
      victim.kill
      victim.join

      closer = Thread.new { consumer.close }

      refute_nil(closer.join(5))
    end

    it "waits for a long fast-path operation instead of giving up" do
      nk = native_kafka
      started = Queue.new
      # The thread that owns the handle is the one sitting in the long operation. A fast-path
      # operation may take as long as the native call it wraps - a `poll` with a large timeout, a
      # blocking commit - so close has to wait for it rather than give up on a timer.
      holder = Thread.new do
        nk.with_inner { |inner| inner }
        nk.with_inner do
          started << true
          sleep 3
        end
      end
      started.pop

      assert_equal(1, nk.instance_variable_get(:@owner_operations))

      closed_after = nil
      closer = Thread.new do
        began = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        consumer.close
        closed_after = Process.clock_gettime(Process::CLOCK_MONOTONIC) - began
      end

      refute_nil(closer.join(10))
      holder.join

      assert_operator(closed_after, :>=, 2)
    end

    it "waits for a count that does not drain instead of destroying the handle" do
      nk = native_kafka
      nk.with_inner { |inner| inner }
      # An asynchronous interrupt landing inside the `ensure` of the fast path would skip the
      # decrement. The window is a couple of bytecodes wide, so the resulting state is set up here
      # directly rather than raced for. Waiting is the only safe option: the owner is alive, so we
      # cannot tell a leaked count from a native call that is still running, and destroying the
      # handle under a live call is worse than waiting.
      nk.instance_variable_set(:@owner_operations, 1)

      closer = Thread.new { consumer.close }

      assert_nil(closer.join(1))

      nk.instance_variable_set(:@owner_operations, 0)

      refute_nil(closer.join(5))
    end
  end

  context "when fibers of the owner thread use the consumer" do
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:native_kafka) { native_kafka_for(consumer) }

    after { consumer.close unless consumer.closed? }

    it "counts every fiber and drains when they finish" do
      nk = native_kafka
      nk.with_inner { |inner| inner }
      fibers = Array.new(2) { Fiber.new { nk.with_inner { Fiber.yield } } }
      fibers.each(&:resume)

      assert_equal(2, nk.instance_variable_get(:@owner_operations))

      fibers.each(&:resume)

      assert_equal(0, nk.instance_variable_get(:@owner_operations))
    end

    it "waits for a fiber suspended inside an operation before closing" do
      nk = native_kafka
      nk.with_inner { |inner| inner }
      fiber = Fiber.new { nk.with_inner { Fiber.yield } }
      fiber.resume

      closer = Thread.new { consumer.close }

      assert_nil(closer.join(0.5))

      fiber.resume

      refute_nil(closer.join(5))
    end
  end

  context "when the owner thread goes away" do
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:native_kafka) { native_kafka_for(consumer) }

    after { consumer.close unless consumer.closed? }

    it "hands ownership to the thread that takes over" do
      nk = native_kafka
      first = Thread.new do
        nk.with_inner { |inner| inner }
        Thread.current
      end
      first.value
      first.join

      nk.with_inner { |inner| inner }

      assert_same(Thread.current, nk.instance_variable_get(:@owner))
      assert_equal(0, nk.instance_variable_get(:@owner_operations))
    end
  end

  context "when a thread uses the consumer while an exclusive block holds it" do
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:native_kafka) { native_kafka_for(consumer) }

    after { consumer.close unless consumer.closed? }

    it "does not start an operation while the handle is held exclusively" do
      nk = native_kafka
      entered = Queue.new
      release = Queue.new

      holder = Thread.new {
        nk.send(:exclusively) {
          entered << true
          release.pop
        }
      }

      refute_nil(pop_within(entered, 5))

      worker = Thread.new { nk.with_inner { |inner| inner } }
      sleep(0.2)

      assert_nil(worker.join(0), "the operation ran while the handle was held exclusively")

      release << true

      refute_nil(worker.join(5))
      holder.join
    end
  end
end

# Separate describe block: a signal trap handler runs on the main thread with blocking forbidden,
# which is also the context a GC finalizer can be run in. `#close` has to destroy the handle there
# anyway, because a librdkafka instance still running when Ruby exits takes the process down.
describe Rdkafka::NativeKafka, "#close from a context that cannot block" do
  let(:config) { rdkafka_producer_config }
  let(:native) { config.send(:native_kafka, config.send(:native_config), :rd_kafka_producer) }
  let(:opaque) { Rdkafka::Opaque.new }
  let(:client) { described_class.new(native, run_polling_thread: false, opaque: opaque) }

  after { client.close unless client.closed? }

  # The examples are about a caller that is not allowed to block, which is how MRI runs a signal
  # trap handler and therefore a GC finalizer
  before { skip "Depends on MRI's trap-context blocking restriction" if defined?(JRUBY_VERSION) }

  # Runs the block from a `USR1` trap handler and returns its error class, or `:ok` when it raised
  # nothing
  def in_trap_context
    result = nil
    previous = trap("USR1") do
      result = begin
        yield
        :ok
      rescue => error
        error.class
      end
    end
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5

    Process.kill("USR1", Process.pid)
    sleep(0.01) until result || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

    refute_nil(result, "the trap handler did not run")

    result
  ensure
    trap("USR1", previous)
  end

  it "destroys the handle, which is impossible with a mutex in a trap context" do
    # Built here, not in the handler: a trap context cannot start the threads the handle needs
    client

    assert_equal(:ok, in_trap_context { client.close })
    assert_predicate(client, :closed?)
  end

  it "leaves the handle to a closer that can wait when an operation is in flight" do
    result = client.with_inner { in_trap_context { client.close } }

    assert_equal(:ok, result)
    refute_predicate(client, :closed?)

    client.close

    assert_predicate(client, :closed?)
  end

  it "leaves the handle alone when the operation in flight is counted on the fast path" do
    # The first call claims the handle for this thread, so the one below is counted in
    # `@owner_operations`, outside `@access_mutex`, and not in `@operations_in_progress`
    client.with_inner { nil }

    result = client.with_inner { in_trap_context { client.close } }

    assert_equal(:ok, result)
    refute_predicate(client, :closed?)

    client.close

    assert_predicate(client, :closed?)
  end
end

# Separate describe block: a caller that holds the access mutex cannot wait for it either, but it is
# not a trap context. `#exclusively` has always raised there, and a close that quietly did nothing
# would leave the handle open without saying so.
describe Rdkafka::NativeKafka, "#close from a thread that already holds the access mutex" do
  let(:config) { rdkafka_producer_config }
  let(:native) { config.send(:native_kafka, config.send(:native_config), :rd_kafka_producer) }
  let(:opaque) { Rdkafka::Opaque.new }
  let(:client) { described_class.new(native, run_polling_thread: false, opaque: opaque) }

  after { client.close unless client.closed? }

  it "raises instead of leaving the handle open" do
    client

    assert_raises(ThreadError) { client.synchronize { client.close } }

    # The raise leaves the handle running with `@closing` already set, so `#close` will not take it
    # again. Destroying it here is not a detail of the example: a librdkafka instance still running
    # when the process exits takes the process down with it, and a leaked one in a spec file does it
    # to every other example in the same run.
    client.synchronize { client.send(:teardown) }

    assert_predicate(client, :closed?)
  end
end
