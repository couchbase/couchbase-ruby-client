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
  class ScanResultsTest < Minitest::Test
    class RecordingSpan < Tracing::RequestSpan
      attr_reader :statuses, :finish_count

      def initialize
        super
        @statuses = []
        @finish_count = 0
      end

      def set_attribute(_key, _value); end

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

      def request_span(_name, parent: nil, start_timestamp: nil) # rubocop:disable Lint/UnusedMethodArgument
        span = RecordingSpan.new
        @spans << span
        span
      end
    end

    class FakeCoreScanResult
      attr_reader :next_item_calls, :cancel_count, :finish_tracing_count

      def initialize(items, cancel_error: nil, finish_tracing_error: nil)
        @items = items.dup
        @cancel_error = cancel_error
        @finish_tracing_error = finish_tracing_error
        @cancelled = false
        @next_item_calls = 0
        @cancel_count = 0
        @finish_tracing_count = 0
      end

      def next_item
        @next_item_calls += 1
        return nil if @cancelled

        @items.shift
      end

      def cancelled?
        @cancelled
      end

      def cancel
        @cancelled = true
        @cancel_count += 1
        raise @cancel_error unless @cancel_error.nil?

        nil
      end

      def finish_tracing(_handler)
        @finish_tracing_count += 1
        raise @finish_tracing_error unless @finish_tracing_error.nil?

        nil
      end
    end

    def test_fresh_scan_results_not_closed
      results, core_result, = build_results(3)

      refute_predicate results, :closed?
      refute_predicate core_result, :cancelled?

      enumerator = results.each

      assert_instance_of Enumerator, enumerator
      refute_predicate results, :closed?
      assert_equal 0, core_result.cancel_count
    end

    def test_full_iteration_reports_closed_without_cancelling
      results, core_result, tracer = build_results(3)

      ids = results.map(&:id)

      assert_equal %w[doc-0 doc-1 doc-2], ids
      assert_predicate results, :closed?
      assert_nil results.instance_variable_get(:@core_scan_result)
      assert_equal 0, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:ok], tracer.spans.first.statuses
    end

    def test_empty_scan_reports_closed_without_cancelling
      results, core_result, = build_results(0)

      assert_empty results.to_a
      assert_predicate results, :closed?
      assert_equal 0, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
    end

    def test_early_exit_via_break_releases_scan_before_returning
      results, core_result, tracer = build_results(5)

      value = results.each { |item| break item.id if item.id == "doc-0" }

      assert_equal "doc-0", value
      assert_predicate results, :closed?
      assert_nil results.instance_variable_get(:@core_scan_result)
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.next_item_calls
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:ok], tracer.spans.first.statuses
    end

    def test_early_exit_via_first_n_releases_scan_before_returning
      results, core_result, = build_results(5)

      items = results.first(2)

      assert_equal %w[doc-0 doc-1], items.map(&:id)
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 2, core_result.next_item_calls
      assert_equal 1, core_result.finish_tracing_count
    end

    def test_early_exit_via_find_releases_scan_before_returning
      results, core_result, = build_results(5)

      found = results.find { |item| item.id == "doc-1" }

      assert_equal "doc-1", found.id
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 2, core_result.next_item_calls
    end

    def test_exception_in_block_releases_scan_and_propagates
      results, core_result, tracer = build_results(5)

      error = assert_raises(RuntimeError) do
        results.each { |item| raise "boom" if item.id == "doc-0" }
      end

      assert_equal "boom", error.message
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:error], tracer.spans.first.statuses
    end

    def test_stop_iteration_in_block_propagates_and_releases_scan
      results, core_result, tracer = build_results(5)
      other = [:a].each
      seen = []

      assert_raises(StopIteration) do
        results.each do |item|
          seen << [item.id, other.next]
        end
      end

      assert_equal [["doc-0", :a]], seen
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:error], tracer.spans.first.statuses
    end

    def test_throw_in_block_releases_scan
      results, core_result, tracer = build_results(5)

      caught = catch(:stop) do
        results.each { |item| throw :stop, item.id if item.id == "doc-0" }
      end

      assert_equal "doc-0", caught
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal [:ok], tracer.spans.first.statuses
    end

    def test_close_before_iteration_releases_scan_and_is_idempotent
      results, core_result, tracer = build_results(5)

      assert_nil results.close
      assert_predicate results, :closed?
      assert_nil results.instance_variable_get(:@core_scan_result)
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:ok], tracer.spans.first.statuses

      assert_nil results.close
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count

      assert_empty results.to_a
      assert_equal 0, core_result.next_item_calls
    end

    def test_close_after_full_iteration_is_idempotent_and_raises_nothing
      results, core_result, = build_results(2)

      assert_equal %w[doc-0 doc-1], results.map(&:id)
      assert_predicate results, :closed?

      assert_nil results.close
      assert_nil results.close
      assert_equal 0, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
    end

    def test_close_after_early_exit_is_idempotent
      results, core_result, = build_results(5)

      assert_equal ["doc-0"], results.first(1).map(&:id)
      assert_predicate results, :closed?

      assert_nil results.close
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
    end

    def test_close_inside_each_block_stops_iteration_without_extra_pull
      results, core_result, = build_results(5)
      seen = []

      results.each do |item|
        seen << item.id
        results.close
      end

      assert_equal ["doc-0"], seen
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.next_item_calls
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
    end

    def test_close_raises_nothing_when_finish_tracing_raises_standard_error
      results, core_result, tracer = build_results(3, finish_tracing_error: RuntimeError.new("tracer failed"))

      assert_nil results.close
      assert_predicate results, :closed?
      assert_nil results.instance_variable_get(:@core_scan_result)
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:error], tracer.spans.first.statuses
    end

    def test_close_raises_nothing_and_marks_span_error_when_cancel_raises_standard_error
      results, core_result, tracer = build_results(3, cancel_error: RuntimeError.new("cancel failed"))

      assert_nil results.close
      assert_predicate results, :closed?
      assert_nil results.instance_variable_get(:@core_scan_result)
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:error], tracer.spans.first.statuses
    end

    def test_close_propagates_interrupt_from_finish_tracing_and_marks_closed
      interrupt = Interrupt.new("interrupted in close")
      results, core_result, tracer = build_results(3, finish_tracing_error: interrupt)

      raised = assert_raises(Interrupt) { results.close }

      assert_same interrupt, raised
      assert_predicate results, :closed?
      assert_nil results.instance_variable_get(:@core_scan_result)
      assert_equal 1, core_result.cancel_count
      assert_equal 1, core_result.finish_tracing_count
      assert_equal 1, tracer.spans.first.finish_count
      assert_equal [:error], tracer.spans.first.statuses
    end

    def test_each_returns_self_when_open_and_when_closed
      results, = build_results(2)
      first_return = results.each { nil }
      second_return = results.each { nil }

      assert_same results, first_return
      assert_same results, second_return
    end

    def test_close_releases_abandoned_external_enumerator
      results, core_result, = build_results(5)
      enumerator = results.each

      assert_equal "doc-0", enumerator.next.id
      refute_predicate results, :closed?

      assert_nil results.close
      assert_predicate results, :closed?
      assert_predicate core_result, :cancelled?
      assert_equal 1, core_result.cancel_count

      assert_raises(StopIteration) { enumerator.next }
      assert_equal 1, core_result.next_item_calls
    end

    def test_second_each_after_full_iteration_yields_nothing_and_does_not_cancel
      results, core_result, = build_results(2)

      assert_equal %w[doc-0 doc-1], results.map(&:id)
      assert_empty results.to_a
      assert_equal 0, core_result.cancel_count
    end

    private

    def build_results(count, cancel_error: nil, finish_tracing_error: nil)
      items = Array.new(count) { |i| {id: "doc-#{i}", id_only: true} }
      core_result = FakeCoreScanResult.new(
        items,
        cancel_error: cancel_error,
        finish_tracing_error: finish_tracing_error,
      )
      tracer = RecordingTracer.new
      wrapper = Observability::Wrapper.new(tracer: tracer)
      obs_handler = wrapper.start_operation(Observability::OP_SCAN, nil, nil, :kv)
      results = Collection::ScanResults.new(
        core_scan_result: core_result,
        transcoder: JsonTranscoder.new,
        obs_handler: obs_handler,
      )
      [results, core_result, tracer]
    end
  end
end
