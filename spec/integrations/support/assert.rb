# frozen_string_literal: true

# Assertions for the integration specs. A failed one prints what failed, where, and the values
# involved, then exits with 1, so a red CI run can be understood and reproduced from its log.

# Fails the integration spec unless the condition holds
#
# @param condition [Object] value that must be truthy
# @param message [String] what was expected, with the actual values that matter
# @param hard [Boolean] exit with exit! (no at_exit hooks or finalizers) for specs where a normal
#   exit could wait on an operation still in flight
def assert(condition, message, hard: false)
  return if condition

  fail_spec(message, hard: hard)
end

# Fails the integration spec unless the actual value equals the expected one
#
# @param expected [Object] expected value
# @param actual [Object] actual value
# @param message [String] what is compared
# @param hard [Boolean] see #assert
def assert_equal(expected, actual, message, hard: false)
  return if expected == actual

  fail_spec("#{message}\n  Expected: #{expected.inspect}\n  Got: #{actual.inspect}", hard: hard)
end

# Prints the failure with the spec line that raised it and exits with 1
#
# @param message [String] failure details
# @param hard [Boolean] see #assert
def fail_spec(message, hard: false)
  location = caller_locations.find { |frame| frame.path != __FILE__ }

  $stdout.puts "FAILED (#{File.basename(location.path)}:#{location.lineno}): #{message}"
  $stdout.flush

  hard ? exit!(1) : exit(1)
end
