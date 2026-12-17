# frozen_string_literal: true

#  Copyright 2026-Present Couchbase, Inc.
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

require_relative "test_helper"

require "open3"
require "tmpdir"

class LoggingDisabledWarningTest < Minitest::Test
  RUBY_WARNING = "couchbase-ruby-client: SDK logging is not enabled."
  CXX_WARNING = "couchbase-cxx-client: SDK logging is not enabled."
  DOCS_URL = "https://docs.couchbase.com/ruby-sdk/current/howtos/collecting-information-and-logging.html"

  def test_default_builtin_logger_does_not_warn
    stderr = run_connect_script("")

    refute_includes stderr, RUBY_WARNING
    refute_includes stderr, CXX_WARNING
  end

  def test_custom_logger_does_not_warn
    stderr = run_connect_script(
      "Couchbase.set_logger(Logger.new(IO::NULL), level: :info)",
      env: {"COUCHBASE_BACKEND_DONT_USE_BUILTIN_LOGGER" => "1"},
    )

    refute_includes stderr, RUBY_WARNING
    refute_includes stderr, CXX_WARNING
  end

  def test_builtin_logger_at_level_off_does_not_warn
    stderr = run_connect_script("Couchbase.log_level = :off")

    refute_includes stderr, RUBY_WARNING
    refute_includes stderr, CXX_WARNING
  end

  def test_set_logger_nil_warns_once_with_ruby_message
    stderr = run_connect_script("Couchbase.set_logger(nil)", connect_attempts: 2)

    assert_ruby_warning_once(stderr)
  end

  def test_set_logger_level_off_warns_with_ruby_message
    stderr = run_connect_script("Couchbase.set_logger(Logger.new(IO::NULL), level: :off)")

    assert_ruby_warning_once(stderr)
  end

  def test_disabled_builtin_logger_warns_with_ruby_message
    stderr = run_connect_script(
      "",
      env: {"COUCHBASE_BACKEND_DONT_USE_BUILTIN_LOGGER" => "1"},
    )

    assert_ruby_warning_once(stderr)
  end

  def test_unopenable_log_path_loads_and_warns_with_ruby_message
    Dir.mktmpdir("rcbc_log_path_") do |dir|
      # A regular file in place of the directory fails on every platform and for every user.
      blocker = File.join(dir, "blocker")
      File.write(blocker, "x")
      unopenable_path = File.join(blocker, "couchbase.log")
      stderr = run_connect_script(
        "",
        env: {"COUCHBASE_BACKEND_LOG_PATH" => unopenable_path},
      )

      assert_ruby_warning_once(stderr)
    end
  end

  def test_protocol_logger_does_not_suppress_warning_and_handles_unopenable_path
    Dir.mktmpdir("rcbc_proto_log_") do |dir|
      blocker = File.join(dir, "blocker")
      File.write(blocker, "x")
      valid_path = File.join(dir, "protocol.log")
      unopenable_path = File.join(blocker, "protocol.log")
      setup_code = <<~RUBY
        Couchbase::Backend.enable_protocol_logger_to_save_network_traffic_to_file(#{unopenable_path.inspect})
        Couchbase::Backend.enable_protocol_logger_to_save_network_traffic_to_file(#{valid_path.inspect})
      RUBY
      stderr = run_connect_script(
        setup_code,
        env: {"COUCHBASE_BACKEND_DONT_USE_BUILTIN_LOGGER" => "1"},
      )

      assert(Dir.children(dir).any? { |name| name.start_with?("protocol.log") },
             "expected protocol logger to create a file in #{dir}")
      assert_ruby_warning_once(stderr)
    end
  end

  private

  def assert_ruby_warning_once(stderr)
    ruby_lines = stderr.lines.select { |line| line.include?(RUBY_WARNING) }

    assert_equal 1, ruby_lines.size, "expected one Ruby warning on stderr, got:\n#{stderr}"
    assert_includes ruby_lines.first, "Couchbase.set_logger()"
    assert_includes ruby_lines.first, DOCS_URL
    refute_includes stderr, CXX_WARNING
  end

  def run_connect_script(setup_code, env: {}, connect_attempts: 1)
    script = <<~RUBY
      require "couchbase"
      require "logger"

      #{setup_code}

      #{connect_attempts}.times do
        begin
          Couchbase::Cluster.connect("couchbase://127.0.0.1:1?bootstrap_timeout=200", "Administrator", "password")
        rescue Couchbase::Error::CouchbaseError
          nil
        end
      end
    RUBY
    clean_env = {
      "COUCHBASE_BACKEND_DONT_WRITE_TO_STDERR" => nil,
      "COUCHBASE_BACKEND_DONT_USE_BUILTIN_LOGGER" => nil,
      "COUCHBASE_BACKEND_LOG_PATH" => nil,
      "COUCHBASE_BACKEND_LOG_LEVEL" => nil,
    }.merge(env)
    lib = File.expand_path("../lib", __dir__)
    _, stderr, status = Open3.capture3(clean_env, RbConfig.ruby, "-I", lib, "-e", script)

    assert_predicate status, :success?, stderr
    stderr
  end
end
