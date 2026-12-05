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
  class AnalyticsTest < Minitest::Test
    include TestUtilities

    def setup
      skip("#{name}: The analytics service is not supported in couchbase2 mode") if env.protostellar?
      connect
      skip("#{name}: CAVES does not support analytics service yet") if use_caves?
    end

    def teardown
      disconnect
    end

    # A duration stored as a raw count instead of an Integer reads back as a Float or crashes the process, most
    # often in the full GC below. Ten results make a run where every count reads back as an Integer unlikely.
    def test_metrics_durations_are_integers
      results = Array.new(10) { @cluster.analytics_query("SELECT 1 AS result") }
      GC.start(full_mark: true)

      results.each do |res|
        metrics = res.meta_data.metrics

        assert_kind_of Integer, metrics.elapsed_time
        assert_kind_of Integer, metrics.execution_time
      end
    end
  end

  class ScopeAnalyticsTest < Minitest::Test
    class RecordingBackend
      attr_reader :calls

      def initialize
        @calls = []
      end

      def document_analytics(*args)
        @calls << args
        {meta: {status: "success", request_id: "r", client_context_id: "c"}, rows: []}
      end
    end

    # Scope#analytics_query raised ArgumentError before sending a request, as it passed two arguments to a
    # backend method that takes three.
    def test_scope_analytics_query_passes_scope_and_observability_handler
      backend = RecordingBackend.new
      scope = Scope.new(backend, "travel-sample", "inventory", Observability::Wrapper.new)

      scope.analytics_query("SELECT 1 AS result")

      assert_equal 1, backend.calls.size
      statement, options, obs_handler = backend.calls.first

      assert_equal "SELECT 1 AS result", statement
      assert_equal "travel-sample", options[:bucket_name]
      assert_equal "inventory", options[:scope_name]
      refute_nil obs_handler
    end
  end
end
