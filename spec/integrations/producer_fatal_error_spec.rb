# frozen_string_literal: true

# This integration test verifies that fatal error handling works correctly in karafka-rdkafka.
# Fatal errors occur when librdkafka detects conditions that make the client instance unusable,
# primarily with idempotent and transactional producers when delivery guarantees cannot be maintained.
#
# Key concepts tested:
# - When librdkafka triggers error callback with RD_KAFKA_RESP_ERR__FATAL, we call rd_kafka_fatal_error()
# - rd_kafka_fatal_error() returns the actual underlying error code (e.g., RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH)
# - The error is properly remapped with the fatal flag set to true
# - Common fatal errors: RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH, 59 (unknown_producer_id),
#   45 (out_of_order_sequence_number), 90 (producer_fenced)
#
# Exit codes:
# - 0: All tests pass
# - 1: Test failures

require "rdkafka"
require "securerandom"
require_relative "support/testing"

$stdout.sync = true

# Prints a failed check; every scenario still runs, the spec fails at the end
#
# @param message [String] what failed, with the actual values
# @return [false]
def check_failed(message)
  puts "FAILED: #{message}"
  false
end

def test_fatal_error_remapping(producer, error_code, error_symbol, description)
  error_received = nil
  error_callback = lambda do |error|
    # Only capture the first error to avoid overwriting with subsequent broker errors
    error_received = error if error.fatal?
  end

  Rdkafka::Config.error_callback = error_callback

  # Trigger a test fatal error
  result = producer.trigger_test_fatal_error(error_code, description)

  # Should return RD_KAFKA_RESP_ERR_NO_ERROR (0) if successful
  unless result == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_NO_ERROR
    return check_failed("#{description}: trigger_test_fatal_error returned #{result}")
  end

  # Immediately check the fatal error details before any other errors can occur
  # This is important in environments without Kafka where broker connection errors
  # could trigger another fatal error and overwrite our test error
  fatal_details = producer.fatal_error

  unless fatal_details
    return check_failed("#{description}: fatal_error is nil after the trigger")
  end

  unless fatal_details[:error_code] == error_code
    return check_failed("#{description}: fatal_error code #{fatal_details[:error_code]}, expected #{error_code}")
  end

  # Give some time for the error callback to be triggered
  sleep 0.2

  # Verify the error callback was called
  unless error_received
    return check_failed("#{description}: error callback not called with a fatal error within 0.2s")
  end

  # The error should have the actual fatal error code, not RD_KAFKA_RESP_ERR__FATAL
  unless error_received.rdkafka_response == error_code
    return check_failed("#{description}: callback error code #{error_received.rdkafka_response}, expected #{error_code}")
  end

  unless error_received.code == error_symbol
    return check_failed("#{description}: callback error #{error_received.code.inspect}, expected #{error_symbol.inspect}")
  end

  # The fatal flag should be set
  unless error_received.fatal?
    return check_failed("#{description}: callback error is not fatal")
  end

  # The error message should contain our test reason
  unless error_received.broker_message.include?("test_fatal_error")
    return check_failed("#{description}: broker message without test_fatal_error: #{error_received.broker_message.inspect}")
  end

  unless error_received.broker_message.include?(description)
    return check_failed("#{description}: broker message without the reason: #{error_received.broker_message.inspect}")
  end

  true
end

def test_rd_kafka_fatal_error_function
  # Test 1: Should return nil when no fatal error has occurred
  config = Rdkafka::Config.new(
    "bootstrap.servers" => "localhost:9092",
    "enable.idempotence" => true
  )
  producer = config.producer

  result = producer.fatal_error

  unless result.nil?
    producer.close
    return check_failed("fatal_error before any fatal error: #{result.inspect}")
  end

  # Test 2: Should return error details after a fatal error is triggered
  producer.trigger_test_fatal_error(Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH, "Test fatal error")

  sleep 0.2

  # Now check for fatal error
  result = producer.fatal_error

  unless result
    producer.close
    return check_failed(
      "fatal_error is nil after trigger_test_fatal_error(#{Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH})"
    )
  end

  unless result[:error_code] == Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH
    producer.close
    return check_failed(
      "fatal_error code #{result[:error_code]}, expected #{Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH}"
    )
  end

  unless result[:error_string].include?("test_fatal_error")
    producer.close
    return check_failed("fatal_error string without test_fatal_error: #{result[:error_string].inspect}")
  end

  unless result[:error_string].include?("Test fatal error")
    producer.close
    return check_failed("fatal_error string without the reason: #{result[:error_string].inspect}")
  end

  # Mark for cleanup instead of closing (fatal error makes close hang/crash)
  producer.close
  true
end

# Main test execution
begin
  # Create producer with idempotent mode enabled (required for fatal errors in production)
  config = Rdkafka::Config.new(
    "bootstrap.servers" => "localhost:9092",
    "enable.idempotence" => true,
    "client.id" => "fatal-error-test-#{SecureRandom.uuid}"
  )

  producer = config.producer

  # Test fatal error remapping for common idempotent producer errors
  fatal_errors = [
    [Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH, :invalid_producer_epoch, "Producer epoch is invalid (producer fenced)"],
    [59, :unknown_producer_id, "Producer ID is no longer valid"],
    [45, :out_of_order_sequence_number, "Sequence number desynchronization"],
    [90, :producer_fenced, "Producer has been fenced by newer instance"]
  ]

  all_passed = true

  fatal_errors.each do |error_code, error_symbol, description|
    unless test_fatal_error_remapping(producer, error_code, error_symbol, description)
      all_passed = false
    end

    # Mark for cleanup instead of closing (fatal error makes close hang/crash)
    producer.close

    # Create a new producer for next test (can't reuse after fatal error)
    producer = config.producer
  end

  # Mark the last producer for cleanup
  producer.close

  # Test rd_kafka_fatal_error function
  unless test_rd_kafka_fatal_error_function
    all_passed = false
  end

  exit(all_passed ? 0 : 1)
rescue => e
  puts "FAILED: #{e.class}: #{e.message}\n  #{e.backtrace.first(5).join("\n  ")}"
  exit(1)
end
