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

module Couchbase
  class GemspecTest < Minitest::Test
    def test_runtime_dependencies_include_logger_and_exclude_base64
      spec = begin
        Gem::Specification.find_by_name("couchbase")
      rescue Gem::MissingSpecError
        Gem::Specification.load(File.expand_path("../couchbase.gemspec", __dir__))
      end

      refute_nil spec
      runtime_dep_names = spec.runtime_dependencies.map(&:name)

      assert_includes runtime_dep_names, "logger"
      refute_includes runtime_dep_names, "base64"
    end
  end
end
