# frozen_string_literal: true

describe Rdkafka::Bindings::CheckedInt32 do
  describe ".to_native" do
    [-2**31, -1, 0, 2**31 - 1].each do |value|
      it "returns #{value} unchanged" do
        assert_equal(value, described_class.to_native(value))
      end
    end

    [-2**32, -2**31 - 1, 2**31, 2**32, 2**32 + 1, 2**33, 2**70].each do |value|
      it "raises RangeError for #{value}" do
        error = assert_raises(RangeError) { described_class.to_native(value) }

        assert_equal("#{value} does not fit in a 32-bit integer", error.message)
      end
    end

    it "returns a value that is not an Integer unchanged" do
      convertible = stub(to_int: 1)

      assert_nil(described_class.to_native(nil))
      assert_in_delta(1.9, described_class.to_native(1.9))
      assert_same(convertible, described_class.to_native(convertible))
    end
  end
end
