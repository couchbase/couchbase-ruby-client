# frozen_string_literal: true

#  Copyright 2020-2021 Couchbase, Inc.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

source "https://rubygems.org"
git_source(:github) { |repo_name| "https://github.com/#{repo_name}" }

gemspec
gemspec path: "couchbase-opentelemetry"

# grpc 1.85 publishes no x64-mingw-ucrt gem, and building it from source fails on Windows
gem "grpc", "< 1.85" if Gem::Platform.local.then { |p| p.cpu == "x64" && p.os == "mingw" }

gem "rake"

# bin/windows_crash_dumps_hook.rb runs in the test process. From Ruby 4.0 fiddle is a bundled gem,
# which Bundler loads only when the Gemfile names it. 1.1.8 is the one Ruby 4.0 bundles, so nothing compiles.
gem "fiddle", "= 1.1.8" if Gem.win_platform? && Gem::Version.new(RUBY_VERSION) >= Gem::Version.new("4.0")

group :fit_performer, :development do
  gem "grpc-tools", "~> 1.59"
  gem 'opentelemetry-exporter-otlp', '~> 0.31.1'
  gem "opentelemetry-exporter-otlp-metrics", '~> 0.6.1'
  gem "opentelemetry-metrics-sdk", "~> 0.11.2"
  gem "opentelemetry-sdk", "~> 1.10"
end

group :development do
  gem "activesupport", "~> 7.0.3"
  gem "drb"
  gem "faker"
  gem "flay"
  gem "flog"
  gem "gem-compiler"
  gem "heckle"
  gem "irb"
  gem "json", "< 3.0"
  # TODO(SA): review https://minite.st/docs/History_rdoc.html#label-6.0.0+-2F+2025-12-17
  gem "minitest", "~> 6.0"
  gem "minitest-mock"
  gem "minitest-reporters"
  gem "mutex_m"
  gem "rack"
  gem "reek"
  gem "rubocop", require: false
  gem "rubocop-minitest", require: false
  gem "rubocop-packaging", require: false
  gem "rubocop-performance", require: false
  gem "rubocop-rake", require: false
  gem "rubocop-thread_safety", require: false
  gem "ruby-lsp", require: false
  # test/test_helper.rb uses SimpleCov.skip, which 1.0 introduced.
  gem "simplecov", "~> 1.0"
  gem "simplecov-cobertura"
  gem "yard"
end
