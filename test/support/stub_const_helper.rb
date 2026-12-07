# frozen_string_literal: true

# Replaces an existing constant for one test. `StubConstHelper.cleanup!` restores the originals
# after each test, last stub first, so a constant stubbed twice gets its real value back.
module StubConstHelper
  # Stubbed constants as [parent, name, original value]
  CONST_REGISTRY = []

  # @param const_name [String] full constant name, e.g. "Rdkafka::Defaults::METADATA_MAX_RETRIES"
  # @param value [Object] value the constant has until the end of the test
  def stub_const(const_name, value)
    *parent_names, name = const_name.split("::")
    parent = parent_names.inject(Object) { |mod, part| mod.const_get(part, false) }
    original = parent.const_get(name, false)

    StubConstHelper.set(parent, name, value)
    CONST_REGISTRY << [parent, name, original]
  end

  class << self
    # Restores every constant stubbed in the current test
    def cleanup!
      CONST_REGISTRY.reverse_each { |parent, name, original| set(parent, name, original) }
      CONST_REGISTRY.clear
    end

    # Sets a constant without the "already initialized constant" warning, which the test helper
    # turns into an error
    #
    # @param parent [Module] owner of the constant
    # @param name [String] constant name
    # @param value [Object] new value
    def set(parent, name, value)
      verbose = $VERBOSE
      $VERBOSE = nil
      parent.const_set(name, value)
    ensure
      $VERBOSE = verbose
    end
  end
end
