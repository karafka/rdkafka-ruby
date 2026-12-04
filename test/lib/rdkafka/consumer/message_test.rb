# frozen_string_literal: true

describe Rdkafka::Consumer::Message do
  let(:native_client) { new_native_client }
  let(:native_topic) { new_native_topic(native_client: native_client) }
  let(:payload) { nil }
  let(:key) { nil }

  before do
    # mock headers, because it produces 'segmentation fault' while settings or reading headers for
    # a message which is created from scratch
    #
    # Code dump example:
    #
    # ```
    # frame #7: 0x000000010dacf5ab librdkafka.dylib`rd_list_destroy + 11
    # frame #8: 0x000000010dae5a7e librdkafka.dylib`rd_kafka_headers_destroy + 14
    # frame #9: 0x000000010da9ab40 librdkafka.dylib`rd_kafka_message_set_headers + 32
    # ```
    Rdkafka::Bindings
      .expects(:rd_kafka_message_headers)
      .returns(Rdkafka::Bindings::RD_KAFKA_RESP_ERR__NOENT)
  end

  after do
    Rdkafka::Bindings.rd_kafka_destroy(native_client)
  end

  let(:native_message) do
    Rdkafka::Bindings::Message.new.tap do |message|
      message[:rkt] = native_topic
      message[:partition] = 3
      message[:offset] = 100
      if payload
        ptr = FFI::MemoryPointer.new(:char, payload.bytesize)
        ptr.put_bytes(0, payload)
        message[:payload] = ptr
        message[:len] = payload.bytesize
      end
      if key
        ptr = FFI::MemoryPointer.new(:char, key.bytesize)
        ptr.put_bytes(0, key)
        message[:key] = ptr
        message[:key_len] = key.bytesize
      end
    end
  end

  subject { described_class.new(native_message) }

  it "has a topic" do
    assert_equal("topic_name", subject.topic)
  end

  it "has a partition" do
    assert_equal(3, subject.partition)
  end

  context "payload" do
    it "has a nil payload when none is present" do
      assert_nil(subject.payload)
    end

    context "present payload" do
      let(:payload) { "payload content" }

      it "has a payload" do
        assert_equal("payload content", subject.payload)
      end
    end
  end

  context "key" do
    it "has a nil key when none is present" do
      assert_nil(subject.key)
    end

    context "present key" do
      let(:key) { "key content" }

      it "has a key" do
        assert_equal("key content", subject.key)
      end
    end
  end

  it "has an offset" do
    assert_equal(100, subject.offset)
  end

  describe "#timestamp" do
    context "without a timestamp" do
      before do
        Rdkafka::Bindings.stubs(:rd_kafka_message_timestamp).returns(-1)
      end

      it "has a nil timestamp if not present" do
        assert_nil(subject.timestamp)
      end
    end

    context "with a timestamp" do
      before do
        Rdkafka::Bindings.stubs(:rd_kafka_message_timestamp).returns(1505069646250)
      end

      it "has timestamp if present" do
        assert_equal(Time.at(1505069646, 250_000), subject.timestamp)
      end
    end
  end

  describe "#to_s" do
    before { subject.stubs(:timestamp).returns(1000) }

    it "has a human readable representation" do
      assert_equal(
        "<Message in 'topic_name' with key '', payload '', partition 3, offset 100, timestamp 1000>",
        subject.to_s
      )
    end

    context "with key and payload" do
      let(:key) { "key" }
      let(:payload) { "payload" }

      it "has a human readable representation" do
        assert_equal(
          "<Message in 'topic_name' with key 'key', payload 'payload', partition 3, offset 100, timestamp 1000>",
          subject.to_s
        )
      end
    end

    context "with a very long key and payload" do
      let(:key) { "k" * 100_000 }
      let(:payload) { "p" * 100_000 }

      it "has a human readable representation" do
        assert_equal(
          "<Message in 'topic_name' with key 'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk...', payload 'pppppppppppppppppppppppppppppppppppppppp...', partition 3, offset 100, timestamp 1000>",
          subject.to_s
        )
      end
    end
  end
end
