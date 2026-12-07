# frozen_string_literal: true

# Defines one `error_code_<name>` method per librdkafka error, so tests name the error they use.
# The name is the one `Rdkafka::RdkafkaError#code` reports, for example `error_code_transport`
# or `error_code_topic_authorization_failed`. Code 0 has no name in `Admin.describe_errors`:
# use `Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR` for it.
module ErrorCodeHelpers
  extend self

  Rdkafka::Admin.describe_errors.each_value do |error|
    next if error[:name].empty?

    code = error[:code]

    define_method(:"error_code_#{error[:name].downcase.delete_prefix("_")}") { code }
  end
end
