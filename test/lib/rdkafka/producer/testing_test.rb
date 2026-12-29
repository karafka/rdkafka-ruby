# frozen_string_literal: true

describe Rdkafka::Testing do
  describe "#with_inner" do
    let(:producer) { rdkafka_producer_config.producer }
    let(:consumer) { rdkafka_consumer_config.consumer }
    let(:admin) { rdkafka_config.admin }

    after do
      producer.close
      consumer.close
      admin.close
    end

    it "yields the producer native handle and returns the block result" do
      name = producer.with_inner { |inner| Rdkafka::Bindings.rd_kafka_name(inner) }

      assert_equal(producer.name, name)
    end

    it "yields the consumer native handle and returns the block result" do
      name = consumer.with_inner { |inner| Rdkafka::Bindings.rd_kafka_name(inner) }

      assert_equal(consumer.name, name)
    end

    it "yields the admin native handle and returns the block result" do
      name = admin.with_inner { |inner| Rdkafka::Bindings.rd_kafka_name(inner) }

      assert_equal(admin.name, name)
    end

    it "raises when the client is closed" do
      producer.close

      assert_raises(Rdkafka::ClosedInnerError) { producer.with_inner { nil } }
    end
  end
end
