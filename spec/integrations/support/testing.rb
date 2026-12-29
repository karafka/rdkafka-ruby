# frozen_string_literal: true

require "rdkafka"
require "rdkafka/producer/testing"

# Includes Rdkafka::Testing into the client classes for integration specs. lib/ never includes
# it, so a script that uses the module requires this file.
Rdkafka::Producer.include(Rdkafka::Testing)
Rdkafka::Consumer.include(Rdkafka::Testing)
Rdkafka::Admin.include(Rdkafka::Testing)
