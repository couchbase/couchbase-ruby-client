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
  class ScanObservabilityTest < Minitest::Test
    class RecordingSpan < Tracing::RequestSpan
      attr_reader :name, :attributes, :statuses, :finish_count

      def initialize(name)
        super()
        @name = name
        @attributes = {}
        @statuses = []
        @finish_count = 0
      end

      def set_attribute(key, value)
        @attributes[key] = value
      end

      def status=(code)
        @statuses << code
      end

      def finish(end_timestamp: nil) # rubocop:disable Lint/UnusedMethodArgument
        @finish_count += 1
      end
    end

    class RecordingTracer < Tracing::RequestTracer
      attr_reader :spans

      def initialize
        super
        @spans = []
      end

      def request_span(name, parent: nil, start_timestamp: nil) # rubocop:disable Lint/UnusedMethodArgument
        span = RecordingSpan.new(name)
        @spans << span
        span
      end
    end

    class FakeScanBackend
      def initialize(&block)
        @block = block
      end

      def cluster_labels
        {}
      end

      def document_scan_create(*)
        @block.call(*)
      end
    end

    class InterruptingCoreScanResult
      attr_reader :cancel_count, :finish_tracing_count

      def initialize(next_error: nil, finish_tracing_error: nil)
        @next_error = next_error
        @finish_tracing_error = finish_tracing_error
        @cancelled = false
        @cancel_count = 0
        @finish_tracing_count = 0
      end

      def next_item
        raise @next_error unless @next_error.nil?

        nil
      end

      def cancelled?
        @cancelled
      end

      def cancel
        @cancelled = true
        @cancel_count += 1
      end

      def finish_tracing(_handler)
        @finish_tracing_count += 1
        raise @finish_tracing_error unless @finish_tracing_error.nil?
      end
    end

    def test_scan_create_interrupt_finishes_span_with_error
      tracer = RecordingTracer.new
      interrupt = Interrupt.new("stopped")
      collection = build_collection(tracer) { raise interrupt }

      raised = assert_raises(Interrupt) { collection.scan(PrefixScan.new("x")) }

      assert_same interrupt, raised
      assert_equal 1, tracer.spans.size
      span = tracer.spans.first

      assert_equal 1, span.finish_count
      assert_equal [:error], span.statuses
    end

    def test_scan_create_throw_finishes_span_once
      tracer = RecordingTracer.new
      collection = build_collection(tracer) { throw :abort_scan, :stopped }

      caught = catch(:abort_scan) { collection.scan(PrefixScan.new("x")) }

      assert_equal :stopped, caught
      assert_equal 1, tracer.spans.size
      assert_equal 1, tracer.spans.first.finish_count
    end

    def test_scan_results_each_interrupt_cancels_and_marks_error
      tracer = RecordingTracer.new
      wrapper = Observability::Wrapper.new(tracer: tracer)
      obs_handler = wrapper.start_operation(Observability::OP_SCAN, nil, nil, :kv)
      interrupt = Interrupt.new("interrupted")
      core_result = InterruptingCoreScanResult.new(next_error: interrupt)
      results = Collection::ScanResults.new(
        core_scan_result: core_result,
        transcoder: JsonTranscoder.new,
        obs_handler: obs_handler,
      )

      raised = assert_raises(Interrupt) { results.each { nil } }

      assert_same interrupt, raised
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.size
      span = tracer.spans.first

      assert_equal 1, span.finish_count
      assert_equal [:error], span.statuses
    end

    def test_scan_results_finish_tracing_interrupt_marks_error
      tracer = RecordingTracer.new
      wrapper = Observability::Wrapper.new(tracer: tracer)
      obs_handler = wrapper.start_operation(Observability::OP_SCAN, nil, nil, :kv)
      interrupt = Interrupt.new("interrupted during finish_tracing")
      core_result = InterruptingCoreScanResult.new(finish_tracing_error: interrupt)
      results = Collection::ScanResults.new(
        core_scan_result: core_result,
        transcoder: JsonTranscoder.new,
        obs_handler: obs_handler,
      )

      raised = assert_raises(Interrupt) { results.each { nil } }

      assert_same interrupt, raised
      assert_equal 0, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.size
      span = tracer.spans.first

      assert_equal 1, span.finish_count
      assert_equal [:error], span.statuses
    end

    def test_core_scan_result_methods_safe_when_uninitialized
      core_result = Couchbase::CoreScanResult.new

      refute_predicate core_result, :cancelled?
      assert_nil core_result.next_item
      assert_nil core_result.finish_tracing(nil)

      core_result.cancel

      assert_predicate core_result, :cancelled?
      assert_nil core_result.next_item
    end

    private

    def build_collection(tracer, &)
      backend = FakeScanBackend.new(&)
      wrapper = Observability::Wrapper.new(backend: backend, tracer: tracer)
      Collection.new(backend, "bucket", "_default", "_default", wrapper)
    end
  end
end
