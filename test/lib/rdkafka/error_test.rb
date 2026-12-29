# frozen_string_literal: true

describe Rdkafka::RdkafkaError do
  it "raises a type error for a nil response" do
    assert_raises(TypeError) do
      described_class.new(nil)
    end
  end

  it "creates an error with a message prefix" do
    assert_equal("message prefix", described_class.new(10, "message prefix").message_prefix)
  end

  it "has empty frozen details by default" do
    error = described_class.new(10, "message prefix")

    assert_equal({}, error.details)
    assert_predicate(error.details, :frozen?)
  end

  it "creates an error with a broker message" do
    assert_equal("broker message", described_class.new(10, broker_message: "broker message").broker_message)
  end

  it "creates an error with an instance name" do
    assert_equal("rdkafka#producer-1", described_class.new(10, instance_name: "rdkafka#producer-1").instance_name)
  end

  it "defaults instance_name to nil" do
    assert_nil(described_class.new(10).instance_name)
  end

  describe "#code" do
    it "handles an invalid response" do
      assert_equal(:err_933975?, described_class.new(933975).code)
    end

    it "returns error messages from rdkafka" do
      assert_equal(:msg_size_too_large, described_class.new(10).code)
    end

    it "strips a leading underscore" do
      assert_equal(:partition_eof, described_class.new(-191).code)
    end
  end

  describe "#to_s" do
    it "handles an invalid response" do
      assert_equal("Err-933975? (err_933975?)", described_class.new(933975).to_s)
    end

    it "returns error messages from rdkafka" do
      assert_equal("Broker: Message size too large (msg_size_too_large)", described_class.new(10).to_s)
    end

    it "adds the message prefix if present" do
      assert_equal("Error explanation - Broker: Message size too large (msg_size_too_large)", described_class.new(10, "Error explanation").to_s)
    end

    it "adds the instance name if present" do
      assert_equal("Broker: Message size too large (msg_size_too_large) [rdkafka#producer-1]", described_class.new(10, instance_name: "rdkafka#producer-1").to_s)
    end

    it "adds both message prefix and instance name if present" do
      assert_equal("Error explanation - Broker: Message size too large (msg_size_too_large) [rdkafka#producer-1]", described_class.new(10, "Error explanation", instance_name: "rdkafka#producer-1").to_s)
    end
  end

  describe "#message" do
    it "handles an invalid response" do
      assert_equal("Err-933975? (err_933975?)", described_class.new(933975).message)
    end

    it "returns error messages from rdkafka" do
      assert_equal("Broker: Message size too large (msg_size_too_large)", described_class.new(10).message)
    end

    it "adds the message prefix if present" do
      assert_equal("Error explanation - Broker: Message size too large (msg_size_too_large)", described_class.new(10, "Error explanation").message)
    end

    it "adds the instance name if present" do
      assert_equal("Broker: Message size too large (msg_size_too_large) [rdkafka#producer-1]", described_class.new(10, instance_name: "rdkafka#producer-1").message)
    end
  end

  describe "#is_partition_eof?" do
    it "is false when not partition eof" do
      refute_predicate(described_class.new(933975), :is_partition_eof?)
    end

    it "is true when partition eof" do
      assert_predicate(described_class.new(-191), :is_partition_eof?)
    end
  end

  describe "#==" do
    let(:error) { described_class.new(10, "Error explanation") }

    it "equals another error with the same content" do
      assert_equal(described_class.new(10, "Error explanation"), error)
    end

    it "does not equal another error with a different error code" do
      refute_equal(described_class.new(20, "Error explanation"), error)
    end

    it "does not equal another error with a different message" do
      refute_equal(described_class.new(10, "Different error explanation"), error)
    end

    it "does not equal another error with no message" do
      refute_equal(described_class.new(10), error)
    end

    it "does not equal another error with a different instance name" do
      error_a = described_class.new(10, instance_name: "rdkafka#producer-1")
      error_b = described_class.new(10, instance_name: "rdkafka#producer-2")

      refute_equal(error_b, error_a)
    end

    it "equals another error with the same instance name" do
      error_a = described_class.new(10, instance_name: "rdkafka#producer-1")
      error_b = described_class.new(10, instance_name: "rdkafka#producer-1")

      assert_equal(error_b, error_a)
    end
  end

  describe "#fatal?" do
    let(:error_code) { Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH }

    it "returns false for errors created directly without fatal flag" do
      error = described_class.new(10)

      refute_predicate(error, :fatal?)
    end

    it "returns true when fatal flag is explicitly set" do
      error = described_class.new(error_code, fatal: true)

      assert_predicate(error, :fatal?)
    end

    it "returns false for error code -150 when created directly" do
      # Error code -150 is NAMED "fatal" but the flag defaults to false
      error = described_class.new(-150)

      assert_equal(:fatal, error.code)
      refute_predicate(error, :fatal?)
    end
  end

  describe "#retryable?" do
    it "returns false for errors created directly without retryable flag" do
      error = described_class.new(10)

      refute_predicate(error, :retryable?)
    end

    it "returns true when retryable flag is explicitly set" do
      error = described_class.new(10, retryable: true)

      assert_predicate(error, :retryable?)
    end
  end

  describe "#abortable?" do
    it "returns false for errors created directly without abortable flag" do
      error = described_class.new(10)

      refute_predicate(error, :abortable?)
    end

    it "returns true when abortable flag is explicitly set" do
      error = described_class.new(48, abortable: true)

      assert_predicate(error, :abortable?)
    end
  end

  describe ".build" do
    context "with a rd_kafka_error_t pointer" do
      let(:pointer) { FFI::Pointer.new(1) }

      before do
        Rdkafka::Bindings.stubs(:rd_kafka_error_code).with(same_address_as(pointer)).returns(10)
        Rdkafka::Bindings.stubs(
          rd_kafka_error_is_fatal: 0,
          rd_kafka_error_is_retriable: 0,
          rd_kafka_error_txn_requires_abort: 0,
          # NULL makes build_from_c fall back to err2str for the message; the fake pointer
          # must never reach the real accessor
          rd_kafka_error_string: FFI::Pointer::NULL
        )
        Rdkafka::Bindings.stubs(:rd_kafka_error_destroy)
      end

      it "forwards broker_message to the built error" do
        error = described_class.build(pointer, broker_message: "broker said no")

        assert_equal("broker said no", error.broker_message)
      end

      it "forwards instance_name to the built error" do
        error = described_class.build(pointer, instance_name: "rdkafka#producer-1")

        assert_equal("rdkafka#producer-1", error.instance_name)
      end
    end

    context "with a Bindings::Message struct" do
      # Minitest reserves `message`
      subject do
        Rdkafka::Bindings::Message.new.tap { |m| m[:err] = 10 }
      end

      it "forwards instance_name to the built error" do
        error = described_class.build(subject, instance_name: "rdkafka#consumer-1")

        assert_equal("rdkafka#consumer-1", error.instance_name)
      end
    end
  end

  describe ".build_fatal" do
    let(:config) { rdkafka_producer_config("enable.idempotence" => true) }
    let(:producer) { config.producer }
    let(:error_code) { Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH }

    after do
      producer.close
    end

    it "builds a fatal error from librdkafka's fatal error state" do
      # `trigger_test_fatal_error` comes from Rdkafka::Testing, included into Producer by the
      # test helper

      # Trigger a real fatal error using librdkafka's testing facility
      result = producer.trigger_test_fatal_error(error_code, "Test fatal error for build_fatal")

      assert_equal(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, result)

      # Build error from fatal error state
      producer.with_inner do |inner|
        error = described_class.build_fatal(inner)

        assert_kind_of(described_class, error)
        assert_equal(error_code, error.rdkafka_response)
        assert_equal(:invalid_producer_epoch, error.code)
        assert_predicate(error, :fatal?)
        assert_equal("test_fatal_error: Test fatal error for build_fatal", error.broker_message)
      end

      producer.close
    end

    it "uses fallback when no fatal error is present" do
      # Call build_fatal on a producer without a fatal error
      producer.with_inner do |inner|
        error = described_class.build_fatal(
          inner,
          fallback_error_code: 999,
          fallback_message: "Fallback message"
        )

        assert_kind_of(described_class, error)
        assert_equal(999, error.rdkafka_response)
        assert_predicate(error, :fatal?)
        assert_equal("Fallback message", error.broker_message)
      end
    end
  end

  describe ".validate! with integrated fatal error handling" do
    let(:config) { rdkafka_producer_config("enable.idempotence" => true) }
    let(:producer) { config.producer }
    let(:error_code) { Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH }

    after do
      # Only close if not already marked for cleanup (fatal error tests mark for cleanup)
      producer.close unless producer.closed?
    end

    it "discovers underlying fatal error when client_ptr provided" do
      producer.trigger_test_fatal_error(error_code, "Test fatal error for validate!")

      error = assert_raises(described_class) do
        producer.with_inner do |inner|
          described_class.validate!(-150, client_ptr: inner)
        end
      end

      assert_equal(error_code, error.rdkafka_response) # Remapped from -150
      assert_equal(:invalid_producer_epoch, error.code)
      assert_predicate(error, :fatal?)
      assert_equal("test_fatal_error: Test fatal error for validate!", error.broker_message)

      producer.close
    end

    it "raises fatal error without remapping when client_ptr not provided" do
      # Without client_ptr, -150 is raised as-is without remapping
      error = assert_raises(described_class) do
        described_class.validate!(-150)
      end

      assert_equal(-150, error.rdkafka_response)
      assert_equal(:fatal, error.code)
      refute_predicate(error, :fatal?) # Not marked as fatal without client_ptr
    end

    it "handles non-fatal errors normally without client_ptr" do
      error = assert_raises(described_class) do
        described_class.validate!(10, "Test prefix")
      end

      assert_equal(10, error.rdkafka_response)
      assert_equal(:msg_size_too_large, error.code)
      refute_predicate(error, :fatal?)
      assert_equal("Test prefix", error.message_prefix)
    end

    it "handles non-fatal errors normally with client_ptr" do
      error = assert_raises(described_class) do
        producer.with_inner do |inner|
          described_class.validate!(10, "Test prefix", client_ptr: inner)
        end
      end

      assert_equal(10, error.rdkafka_response)
      assert_equal(:msg_size_too_large, error.code)
      refute_predicate(error, :fatal?)
      assert_equal("Test prefix", error.message_prefix)
    end

    it "returns false when no error (with client_ptr)" do
      result = producer.with_inner do |inner|
        described_class.validate!(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR, client_ptr: inner)
      end

      assert_same(false, result)
    end

    it "returns false when no error (without client_ptr)" do
      result = described_class.validate!(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR)

      assert_same(false, result)
    end
  end
end

describe Rdkafka::LibraryLoadError do
  it "is a subclass of BaseError" do
    assert_kind_of(Rdkafka::BaseError, described_class.new)
  end

  it "accepts a message" do
    error = described_class.new("test message")

    assert_equal("test message", error.message)
  end
end
