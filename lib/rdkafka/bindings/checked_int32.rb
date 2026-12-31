# frozen_string_literal: true

module Rdkafka
  module Bindings
    # `int32` FFI argument type that rejects an Integer outside the 32-bit range. FFI on JRuby keeps
    # only the lower 32 bits of such an Integer instead of raising, so `2**33` would become `0`.
    module CheckedInt32
      extend FFI::DataConverter

      native_type FFI::Type::INT32

      # Smallest `int32_t`
      MIN = -2**31
      # Largest `int32_t`
      MAX = 2**31 - 1

      class << self
        # @param value [Object] the argument given to the native function
        # @param _context [Object, nil] unused FFI conversion context
        # @return [Object] the same value
        # @raise [RangeError] when an Integer does not fit in 32 bits
        def to_native(value, _context = nil)
          if value.is_a?(Integer) && (value > MAX || value < MIN)
            raise RangeError, "#{value} does not fit in a 32-bit integer"
          end

          value
        end
      end
    end
  end
end
