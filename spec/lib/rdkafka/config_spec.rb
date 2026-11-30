# frozen_string_literal: true

RSpec.describe Rdkafka::Config do
  context "logger" do
    it "has a default logger" do
      expect(described_class.logger).to be_a Logger
    end

    it "sets the logger" do
      logger = Logger.new($stdout)
      expect(described_class.logger).not_to eq logger
      described_class.logger = logger
      expect(described_class.logger).to eq logger
    end

    it "does not accept a nil logger" do
      expect {
        described_class.logger = nil
      }.to raise_error(Rdkafka::Config::NoLoggerError)
    end

    it "supports logging queue" do
      log = StringIO.new
      described_class.logger = Logger.new(log)
      described_class.ensure_log_thread

      described_class.log_queue << [Logger::FATAL, "I love testing"]
      20.times do
        break if log.string != ""
        sleep 0.05
      end

      expect(log.string).to include "FATAL -- : I love testing"
    end

    unless RUBY_PLATFORM == "java"
      it "expect to start new logger thread after fork and work" do
        reader, writer = IO.pipe

        pid = fork do
          $stdout.reopen(writer)
          described_class.logger = Logger.new($stdout)
          reader.close
          producer = rdkafka_producer_config(debug: "all").producer
          producer.close
          writer.close
          sleep(1)
        end

        writer.close
        Process.wait(pid)
        output = reader.read
        expect(output.split("\n").size).to be >= 20
      end
    end
  end

  context "partition count cache ttl" do
    let(:cache) { Rdkafka::Producer::PartitionCountCache.new }
    let!(:original_cache) { Rdkafka::Producer.partition_count_cache }

    before { Rdkafka::Producer.partition_count_cache = cache }

    after { Rdkafka::Producer.partition_count_cache = original_cache }

    it "defaults to the cache default" do
      expect(described_class.partition_count_cache_ttl_ms)
        .to eq(Rdkafka::Defaults::PARTITION_COUNT_CACHE_TTL_MS)
    end

    it "sets the ttl of the process-wide cache and keeps cached counts" do
      cache.set("topic", 5)
      described_class.partition_count_cache_ttl_ms = 60_000

      expect(cache.ttl_ms).to eq(60_000)
      expect(described_class.partition_count_cache_ttl_ms).to eq(60_000)
      expect(cache.to_h["topic"][1]).to eq(5)
    end

    it "rejects a non positive ttl" do
      expect { described_class.partition_count_cache_ttl_ms = 0 }.to raise_error(ArgumentError)
    end
  end

  context "statistics callback" do
    context "with a proc/lambda" do
      it "sets the callback" do
        expect {
          described_class.statistics_callback = lambda do |stats|
          end
        }.not_to raise_error
        expect(described_class.statistics_callback).to respond_to :call
      end
    end

    context "with a callable object" do
      it "sets the callback" do
        callback = Class.new do
          def call(stats)
          end
        end
        expect {
          described_class.statistics_callback = callback.new
        }.not_to raise_error
        expect(described_class.statistics_callback).to respond_to :call
      end
    end

    it "does not accept a callback that's not callable" do
      expect {
        described_class.statistics_callback = "a string"
      }.to raise_error(TypeError)
    end
  end

  context "error callback" do
    context "with a proc/lambda" do
      it "sets the callback" do
        expect {
          described_class.error_callback = lambda do |error|
          end
        }.not_to raise_error
        expect(described_class.error_callback).to respond_to :call
      end
    end

    context "with a callable object" do
      it "sets the callback" do
        callback = Class.new do
          def call(stats)
          end
        end
        expect {
          described_class.error_callback = callback.new
        }.not_to raise_error
        expect(described_class.error_callback).to respond_to :call
      end
    end

    it "does not accept a callback that's not callable" do
      expect {
        described_class.error_callback = "a string"
      }.to raise_error(TypeError)
    end

    it "accepts nil to clear the callback" do
      expect {
        described_class.error_callback = nil
      }.not_to raise_error
    end
  end

  context "oauthbearer calllback" do
    context "with a proc/lambda" do
      it "sets the callback" do
        expect {
          described_class.oauthbearer_token_refresh_callback = lambda do |config, client_name|
          end
        }.not_to raise_error
        expect(described_class.oauthbearer_token_refresh_callback).to respond_to :call
      end
    end

    context "with a callable object" do
      it "sets the callback" do
        callback = Class.new do
          def call(config, client_name)
          end
        end

        expect {
          described_class.oauthbearer_token_refresh_callback = callback.new
        }.not_to raise_error
        expect(described_class.oauthbearer_token_refresh_callback).to respond_to :call
      end
    end

    it "does not accept a callback that's not callable" do
      expect {
        described_class.oauthbearer_token_refresh_callback = "not a callback"
      }.to raise_error(TypeError)
    end
  end

  context "offset commit listener" do
    let(:opaque) { Rdkafka::Opaque.new }
    let(:listener) do
      Class.new do
        def on_offsets_commit_succeeded(list)
        end

        def offsets_commit_succeeded_listened?
          true
        end
      end.new
    end

    before do
      allow(listener).to receive(:respond_to?).and_call_original
      opaque.consumer_offset_commit_listener = listener
    end

    it "checks the listener methods only when the listener is set" do
      2.times do
        opaque.offsets_committed_listened?
        opaque.offsets_commit_failed_listened?
        opaque.offsets_commit_succeeded_listened?
        opaque.call_on_offsets_commit_succeeded(Rdkafka::Consumer::TopicPartitionList.new)
      end

      expect(listener).to have_received(:respond_to?).exactly(4).times
    end

    it "reports which commits the listener wants" do
      expect(opaque.offsets_committed_listened?).to be(false)
      expect(opaque.offsets_commit_failed_listened?).to be(false)
      expect(opaque.offsets_commit_succeeded_listened?).to be(true)
    end

    it "wants no commits without a listener" do
      opaque.consumer_offset_commit_listener = nil

      expect(opaque.offsets_committed_listened?).to be(false)
      expect(opaque.offsets_commit_failed_listened?).to be(false)
      expect(opaque.offsets_commit_succeeded_listened?).to be(false)
    end

    it "wants no commits before a listener is set" do
      fresh = Rdkafka::Opaque.new

      expect(fresh.offsets_committed_listened?).to be(false)
      expect(fresh.offsets_commit_failed_listened?).to be(false)
      expect(fresh.offsets_commit_succeeded_listened?).to be(false)
    end
  end

  describe "#describe_properties" do
    it "returns a Hash of property names to values" do
      config = described_class.new
      properties = config.describe_properties
      expect(properties).to be_a(Hash)
      expect(properties.size).to be > 0
    end

    it "contains known default properties" do
      config = described_class.new
      properties = config.describe_properties
      expect(properties).to have_key(:"client.id")
    end

    it "reflects user-set values" do
      config = described_class.new("client.id": "test-client")
      properties = config.describe_properties
      expect(properties[:"client.id"]).to eq("test-client")
    end
  end

  context "configuration" do
    it "stores configuration" do
      config = described_class.new
      config[:key] = "value"
      expect(config[:key]).to eq "value"
    end

    it "uses default configuration" do
      config = described_class.new
      expect(config[:"api.version.request"]).to be_nil
    end

    it "creates a consumer with valid config" do
      consumer = rdkafka_consumer_config.consumer
      expect(consumer).to be_a Rdkafka::Consumer
      consumer.close
    end

    it "creates a consumer with consumer_poll_set set to false" do
      config = rdkafka_consumer_config
      config.consumer_poll_set = false
      consumer = config.consumer
      expect(consumer).to be_a Rdkafka::Consumer
      consumer.close
    end

    it "raises an error when creating a consumer with invalid config" do
      config = described_class.new("invalid.key" => "value")
      expect {
        config.consumer
      }.to raise_error(Rdkafka::Config::ConfigError, "No such configuration property: \"invalid.key\"")
    end

    it "raises an error when creating a consumer with a nil key in the config" do
      config = described_class.new(nil => "value")
      expect {
        config.consumer
      }.to raise_error(Rdkafka::Config::ConfigError, "No such configuration property: \"\"")
    end

    it "treats a nil value as blank" do
      config = described_class.new("security.protocol" => nil)
      expect {
        config.consumer
        config.producer
      }.to raise_error(Rdkafka::Config::ConfigError, "Configuration property \"security.protocol\" cannot be set to empty value")
    end

    it "creates a producer with valid config" do
      producer = rdkafka_consumer_config.producer
      expect(producer).to be_a Rdkafka::Producer
      producer.close
    end

    it "raises an error when creating a producer with invalid config" do
      config = described_class.new("invalid.key" => "value")
      expect {
        config.producer
      }.to raise_error(Rdkafka::Config::ConfigError, "No such configuration property: \"invalid.key\"")
    end

    it "allows string partitioner key" do
      expect(Rdkafka::Producer).to receive(:new).with(kind_of(Rdkafka::NativeKafka), "murmur2").and_call_original
      config = described_class.new("partitioner" => "murmur2")
      config.producer.close
    end

    it "allows symbol partitioner key" do
      expect(Rdkafka::Producer).to receive(:new).with(kind_of(Rdkafka::NativeKafka), "murmur2").and_call_original
      config = described_class.new(partitioner: "murmur2")
      config.producer.close
    end

    it "allows configuring zstd compression" do
      config = described_class.new("compression.codec" => "zstd")
      begin
        producer = config.producer
        expect(producer).to be_a Rdkafka::Producer
        producer.close
      rescue Rdkafka::Config::ConfigError => ex
        pending "Zstd compression not supported on this machine"
        raise ex
      end
    end

    it "raises an error when client creation fails for a consumer" do
      config = described_class.new(
        "security.protocol" => "SSL",
        "ssl.ca.location" => "/nonsense"
      )
      expect {
        config.consumer
      }.to raise_error(Rdkafka::Config::ClientCreationError, /ssl.ca.location failed(.*)/)
    end

    it "raises an error when client creation fails for a producer" do
      config = described_class.new(
        "security.protocol" => "SSL",
        "ssl.ca.location" => "/nonsense"
      )
      expect {
        config.producer
      }.to raise_error(Rdkafka::Config::ClientCreationError, /ssl.ca.location failed(.*)/)
    end

    it "destroys the native handle when setup after client creation fails" do
      allow(Rdkafka::Bindings).to receive(:rd_kafka_queue_get_main).and_raise("setup failed")
      allow(Rdkafka::Bindings).to receive(:rd_kafka_destroy).and_call_original

      expect { described_class.new.producer }.to raise_error(RuntimeError, "setup failed")

      expect(Rdkafka::Bindings).to have_received(:rd_kafka_destroy).once
    end

    it "destroys the native handle when wrapping it fails" do
      allow(Rdkafka::NativeKafka).to receive(:new).and_raise("wrapper failed")
      allow(Rdkafka::Bindings).to receive(:rd_kafka_destroy).and_call_original

      expect { described_class.new.producer }.to raise_error(RuntimeError, "wrapper failed")

      expect(Rdkafka::Bindings).to have_received(:rd_kafka_destroy).once
    end

    it "raises the original error when destroying the native handle also fails" do
      allow(Rdkafka::NativeKafka).to receive(:new).and_raise("wrapper failed")
      allow(Rdkafka::Bindings).to receive(:rd_kafka_destroy).and_wrap_original do |original, *args|
        original.call(*args)
        raise "destroy failed"
      end
      allow(described_class.logger).to receive(:error)

      expect { described_class.new.producer }.to raise_error(RuntimeError, "wrapper failed")

      expect(described_class.logger).to have_received(:error).with(/destroy failed/)
    end

    %i[consumer producer admin].each do |client_type|
      it "closes the #{client_type} when starting it fails" do
        allow(Rdkafka::NativeKafka).to receive(:new).and_wrap_original do |original, *args, **kwargs|
          auto_start = kwargs.fetch(:auto_start, true)
          native_kafka = original.call(*args, **kwargs.merge(auto_start: false))
          allow(native_kafka).to receive(:start).and_raise("start failed")
          native_kafka.start if auto_start
          native_kafka
        end
        allow(Rdkafka::Bindings).to receive(:rd_kafka_destroy).and_call_original

        config = (client_type == :consumer) ? rdkafka_consumer_config : described_class.new
        expect { config.public_send(client_type) }.to raise_error(RuntimeError, "start failed")

        expect(Rdkafka::Bindings).to have_received(:rd_kafka_destroy).once
      end
    end

    it "destroys the native config when an invalid option aborts native_config" do
      created_conf = nil
      allow(Rdkafka::Bindings).to receive(:rd_kafka_conf_new).and_wrap_original do |original, *args|
        created_conf = original.call(*args)
      end
      allow(Rdkafka::Bindings).to receive(:rd_kafka_conf_destroy).and_call_original

      config = described_class.new("invalid.key" => "value")
      expect { config.consumer }.to raise_error(Rdkafka::Config::ConfigError)

      expect(Rdkafka::Bindings).to have_received(:rd_kafka_conf_destroy).with(created_conf)
    end

    it "destroys the native config when client creation fails" do
      created_conf = nil
      allow(Rdkafka::Bindings).to receive(:rd_kafka_conf_new).and_wrap_original do |original, *args|
        created_conf = original.call(*args)
      end
      allow(Rdkafka::Bindings).to receive(:rd_kafka_conf_destroy).and_call_original

      config = described_class.new(
        "security.protocol" => "SSL",
        "ssl.ca.location" => "/nonsense"
      )
      expect { config.consumer }.to raise_error(Rdkafka::Config::ClientCreationError)

      expect(Rdkafka::Bindings).to have_received(:rd_kafka_conf_destroy).with(created_conf)
    end
  end
end
