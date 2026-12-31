# frozen_string_literal: true

describe Rdkafka::Clients do
  it "closes every registered client" do
    client_class = Class.new do
      attr_reader :closed
      alias_method :closed?, :closed

      def close
        @closed = true
      end
    end
    clients = 3.times.map { described_class.register(client_class.new) }
    GC.compact if GC.respond_to?(:compact)

    described_class.close_all

    assert(clients.all?(&:closed?))
  end

  it "continues closing clients after a failure" do
    client_class = Class.new do
      attr_accessor :error
      attr_reader :closed
      alias_method :closed?, :closed

      def initialize(error = nil)
        @error = error
      end

      def close
        raise error if error
        @closed = true
      end
    end
    error = RuntimeError.new("close failed")
    failing_client = described_class.register(client_class.new(error))
    successful_client = described_class.register(client_class.new)

    raised = assert_raises(RuntimeError) { described_class.close_all }

    assert_same(error, raised)
    assert_predicate(successful_client, :closed?)

    failing_client.error = nil
    described_class.close_all
  end

  unless RUBY_PLATFORM == "java"
    it "starts a fresh registry after fork" do
      client_class = Class.new do
        attr_reader :closed
        alias_method :closed?, :closed

        def initialize
          @closed = false
        end

        def close
          @closed = true
        end
      end
      parent_client = described_class.register(client_class.new)
      reader, writer = IO.pipe

      pid = fork do
        reader.close
        ok = false
        begin
          child_client = described_class.register(client_class.new)
          described_class.close_all
          writer.write("#{parent_client.closed?.inspect}:#{child_client.closed?.inspect}")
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
        result = reader.read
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
      assert_equal("false:true", result)
      refute_predicate(parent_client, :closed?)

      described_class.close_all
    end

    it "destroys live clients before native shutdown" do
      fixture = File.expand_path("../../fixtures/client_cleanup.rb", __dir__)
      output = IO.popen([RbConfig.ruby, "-Ilib", fixture], err: [:child, :out], &:read)
      status = $?

      assert_predicate(status, :success?, output)
    end
  end
end
