# frozen_string_literal: true

# Prints the objspace files `require "rdkafka"` loads, one per line. Used by
# test/lib/rdkafka_test.rb to assert the gem does not load the objspace library.

require "rdkafka"

puts $LOADED_FEATURES.grep(%r{/objspace\.\w+\z})
