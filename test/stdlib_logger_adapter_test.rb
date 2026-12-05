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

require "test_helper"

require "logger"
require "stringio"
require "couchbase/utils/stdlib_logger_adapter"

class StdlibLoggerAdapterTest < Minitest::Test
  def log_through_adapter(level)
    io = StringIO.new
    Couchbase::Utils::StdlibLoggerAdapter.new(::Logger.new(io)).log(level, 42, 0, 0, "payload", nil, 0, nil)
    io.string
  end

  # The extension drops a StandardError raised by the adapter, so a failing adapter writes nothing.
  def test_writes_messages_with_mapped_severity
    {trace: "DEBUG", debug: "DEBUG", info: "INFO", warn: "WARN", error: "ERROR", critical: "FATAL"}.each do |level, severity|
      assert_match(/#{severity} -- cxxcbc#42: payload/, log_through_adapter(level))
    end
  end

  def test_does_not_write_messages_at_level_off
    assert_empty log_through_adapter(:off)
  end
end
