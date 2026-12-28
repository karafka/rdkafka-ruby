# frozen_string_literal: true

module Rdkafka
  module Bindings
    LogCallback = FFI::Function.new(
      :void, [:pointer, :int, :string, :string]
    ) do |_client_ptr, level, _level_string, line|
      severity = case level
      when 0, 1, 2
        Logger::FATAL
      when 3
        Logger::ERROR
      when 4
        Logger::WARN
      when 5, 6
        Logger::INFO
      when 7
        Logger::DEBUG
      else
        Logger::UNKNOWN
      end

      Rdkafka::Config.ensure_log_thread
      Rdkafka::Config.log_queue << [severity, "rdkafka: #{line}"]
    end

    StatsCallback = FFI::Function.new(
      :int, [:pointer, :string, :int, :pointer]
    ) do |_client_ptr, json, _json_len, _opaque|
      # Read the callback once: another thread may clear it while this one runs
      statistics_callback = Rdkafka::Config.statistics_callback

      if statistics_callback
        # librdkafka can report two brokers under one name (e.g. "localhost:9093/bootstrap").
        # json 3.x raises on a duplicate key unless allowed; the last value wins, as in json 2.x
        stats = JSON.parse(json, allow_duplicate_key: true)

        # If user requested statistics callbacks, we can use the statistics data to get the
        # partitions count for each topic when this data is published. That way we do not have
        # to query this information when user is using `partition_key`. This takes around 0.02ms
        # every statistics interval period (most likely every 5 seconds) and saves us from making
        # any queries to the cluster for the partition count.
        #
        # One edge case is if user would set the `statistics.interval.ms` much higher than the
        # default current partition count refresh (30 seconds). This is taken care of as the lack
        # of reporting to the partitions cache will cause cache expire and blocking refresh.
        #
        # If user sets `topic.metadata.refresh.interval.ms` too high this is on the user.
        #
        # Since this cache is shared, having few consumers and/or producers in one process will
        # automatically improve the querying times even with low refresh times.
        (stats["topics"] || EMPTY_HASH).each do |topic_name, details|
          partition_count = details["partitions"].keys.count { |k| !(k == RD_KAFKA_PARTITION_UA_STR) }

          next unless partition_count.positive?

          Rdkafka::Producer.partition_count_cache.set(topic_name, partition_count)
        end

        statistics_callback.call(stats)
      end

      # Return 0 so librdkafka frees the json string
      RD_KAFKA_RESP_ERR_NO_ERROR
    rescue Exception => err
      # Served from the polling thread (abort_on_exception = true), where an escaping exception
      # crashes the process, or from a caller's thread that serves the handle's queue (`start`,
      # the poll methods, `events_poll_nb_each` without a polling thread, `flush`, `close`):
      # FFI rescues an exception escaping a callback and re-raises it in the serving thread
      # after the native call returns - but each later callback served during the same call
      # clears the stored exception, so it can be lost without ever reaching the caller.
      Rdkafka::Config.logger.error("Unhandled exception: #{err.class} - #{err.message}")

      RD_KAFKA_RESP_ERR_NO_ERROR
    end

    ErrorCallback = FFI::Function.new(
      :void, [:pointer, :int, :string, :pointer]
    ) do |client_ptr, err_code, reason, _opaque|
      error_callback = Rdkafka::Config.error_callback

      if error_callback
        instance_name = client_ptr.null? ? nil : Rdkafka::Bindings.rd_kafka_name(client_ptr)
        error = Rdkafka::RdkafkaError.new(err_code, broker_message: reason, instance_name: instance_name)
        error.set_backtrace(caller)
        error_callback.call(error)
      end
    end

    # The OAuth callback is currently global and contextless. This means that the callback will be
    # called for all instances, and the callback must be able to determine to which instance it is
    # associated. The instance name will be provided in the callback, allowing the callback to
    # reference the correct instance.
    #
    # An example of how to use the instance name in the callback is given below.
    # The `refresh_token` is configured as the `oauthbearer_token_refresh_callback`.
    # `instances` is a map of client names to client instances, maintained by the user.
    #
    # ```
    #   def refresh_token(config, client_name)
    #     client = instances[client_name]
    #     client.oauthbearer_set_token(
    #       token: 'new-token-value',
    #       lifetime_ms: token-lifetime-ms,
    #       principal_name: 'principal-name'
    #     )
    #   end
    # ```
    OAuthbearerTokenRefreshCallback = FFI::Function.new(
      :void, [:pointer, :string, :pointer]
    ) do |client_ptr, config, _opaque|
      refresh_callback = Rdkafka::Config.oauthbearer_token_refresh_callback

      if refresh_callback && !client_ptr.null?
        refresh_callback.call(config, Rdkafka::Bindings.rd_kafka_name(client_ptr))
      end
    end
  end
end
