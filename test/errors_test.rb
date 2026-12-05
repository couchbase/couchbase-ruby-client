# frozen_string_literal: true

#  Copyright 2026. Couchbase, Inc.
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

require "couchbase/errors"

module Couchbase
  class ErrorsTest < Minitest::Test
    EXPECTED = 'msg, context={"a":1}, cause=inner'

    [Error::CouchbaseError, Error::InvalidArgument].each do |klass|
      name = klass.name.split("::").last

      define_method(:"test_#{name}_to_s_is_stable_for_unfrozen_message") do
        error = klass.new(+"msg", {"a" => 1}, "inner")
        3.times { error.to_s }

        assert_equal EXPECTED, error.to_s
        assert_equal EXPECTED, error.message
      end

      # couchbase2 builds errors from protobuf strings, which are frozen.
      define_method(:"test_#{name}_to_s_accepts_frozen_message") do
        error = klass.new("msg", {"a" => 1}, "inner")

        assert_equal EXPECTED, error.to_s
        assert_equal EXPECTED, error.to_s
      end
    end
  end
end
