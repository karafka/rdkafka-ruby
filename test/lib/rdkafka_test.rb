# frozen_string_literal: true

describe Rdkafka do
  it "does not load the objspace standard library when required" do
    fixture = File.expand_path("../fixtures/no_objspace_load.rb", __dir__)
    output = IO.popen([RbConfig.ruby, "-Ilib", fixture], err: [:child, :out], &:read)

    assert_predicate($?, :success?, output)
    assert_empty(output.lines.map(&:chomp), output)
  end
end
