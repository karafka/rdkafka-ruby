# frozen_string_literal: true

source "https://rubygems.org"

gemspec

group :development do
  gem "minitest"
  gem "mocha"
  gem "ostruct"
  # Coverage runs only on Ruby 4.1, so SimpleCov may drop support for older versions we test on
  gem "simplecov", install_if: -> { RUBY_ENGINE == "ruby" && RUBY_VERSION.start_with?("4.1.") }
  gem "warning"
end
