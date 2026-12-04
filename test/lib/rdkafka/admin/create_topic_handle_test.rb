# frozen_string_literal: true

describe Rdkafka::Admin::CreateTopicHandle do
  let(:response) { 0 }
  let(:topic_name) { TestTopics.unique }

  let(:handle) do
    described_class.new.tap do |handle|
      handle[:pending] = pending_handle
      handle[:response] = response
      handle.result = Rdkafka::Admin::CreateTopicReport.new(
        FFI::Pointer::NULL,
        FFI::MemoryPointer.from_string(topic_name)
      )
    end
  end

  describe "#wait" do
    let(:pending_handle) { true }

    it "waits until the timeout and then raise an error" do
      error = assert_raises(Rdkafka::Admin::CreateTopicHandle::WaitTimeoutError) do
        handle.wait(max_wait_timeout_ms: 100)
      end

      assert_match(/create topic/, error.message)
    end

    context "when not pending anymore and no error" do
      let(:pending_handle) { false }

      it "returns a create topic report" do
        report = handle.wait

        assert_nil(report.error_string)
        assert_equal(topic_name, report.result_name)
      end

      it "waits without a timeout" do
        report = handle.wait(max_wait_timeout_ms: nil)

        assert_nil(report.error_string)
        assert_equal(topic_name, report.result_name)
      end
    end
  end

  describe "#raise_error" do
    let(:pending_handle) { false }

    before { handle[:response] = -1 }

    it "raises the appropriate error when there is an error" do
      error = assert_raises(Rdkafka::RdkafkaError) { handle.raise_error }

      assert_match(/Unknown broker error \(unknown\)/, error.message)
    end
  end
end
