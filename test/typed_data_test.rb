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

require "json"
require "objspace"

module Couchbase
  class TypedDataTest < Minitest::Test
    def test_all_typed_data_types_are_wb_protected_and_report_memsize
      backend = Backend.new
      chat_state = backend.conversational_query_attach_chat({chat_id: "test"}, nil)
      histogram = Utils::HdrHistogramC.new(1, 1000, 2)
      scan_result = CoreScanResult.new
      scheduler_hub = Backend::SchedulerHub.new

      objects = [backend, chat_state, histogram, scan_result, scheduler_hub]

      objects.each do |obj|
        dump = JSON.parse(ObjectSpace.dump(obj))
        slot_size = dump["slot_size"] || ObjectSpace.memsize_of(Object.new)

        assert dump.dig("flags", "wb_protected"), "Expected #{obj.class} to set RUBY_TYPED_WB_PROTECTED"
        assert_operator ObjectSpace.memsize_of(obj), :>, slot_size,
                        "Expected #{obj.class} to report non-zero wrapper struct memsize"
      end

      GC.compact if GC.respond_to?(:compact)

      assert_kind_of Backend::ConversationalChatState,
                     backend.conversational_query_attach_chat({chat_id: "after_compact"}, nil)
      assert_kind_of Backend::ConversationalChatState, chat_state
      histogram.record_value(42)

      assert_equal 1, histogram.get_percentiles_and_reset([50.0]).fetch(:total_count)
      refute_predicate scan_result, :cancelled?
    end
  end
end
