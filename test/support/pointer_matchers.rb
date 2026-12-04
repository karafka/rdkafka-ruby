# frozen_string_literal: true

# Matches an FFI pointer by the address it points to. On JRuby an `FFI::MemoryPointer` and an
# `FFI::Pointer` to the same address are not `==`, so `with(pointer)` cannot match them.
#
# @example
#   Rdkafka::Bindings.expects(:rd_kafka_message_destroy).with(same_address_as(ptr))
module PointerMatchers
  # Mocha parameter matcher for {PointerMatchers#same_address_as}
  class SameAddressAs
    include Mocha::ParameterMatchers::BaseMethods

    # @param expected [FFI::Pointer] pointer whose address must match
    def initialize(expected)
      @expected = expected
    end

    # @param available_parameters [Array] parameters left to match
    # @return [Boolean] true when the next parameter points to the expected address
    def matches?(available_parameters)
      actual = available_parameters.shift
      actual.respond_to?(:address) && actual.address == @expected.address
    end

    # @return [String] matcher description for mocha failure messages
    def mocha_inspect
      "a pointer to address #{@expected.address}"
    end
  end

  # @param expected [FFI::Pointer] pointer whose address must match
  # @return [SameAddressAs] mocha parameter matcher
  def same_address_as(expected)
    SameAddressAs.new(expected)
  end
end
