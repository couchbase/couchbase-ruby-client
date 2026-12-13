# frozen_string_literal: true

#  Copyright 2023 Couchbase, Inc.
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

require "securerandom"
require_relative "test_helper"
require_relative "utils/tracing"

module Couchbase
  class QueryIndexManagerTest < Minitest::Test
    include TestUtilities

    def setup
      return if use_caves?

      if env.protostellar?
        connect
      else
        @tracer = TestTracer.new
        connect(Couchbase::Options::Cluster.new(tracer: @tracer))
      end

      @bucket_name = "query-idx-#{SecureRandom.uuid[0..5]}"
      @cluster.buckets.create_bucket(
        Couchbase::Management::BucketSettings.new do |s|
          s.name = @bucket_name
          s.ram_quota_mb = 256
        end,
      )
      env.consistency.wait_until_bucket_present(@bucket_name)
      env.consistency.wait_until_bucket_present_in_indexes(@bucket_name)
      @idx_mgr = @cluster.query_indexes

      return if env.protostellar?

      @parent_span = @tracer.request_span("parent_span")
      @tracer.reset
    end

    def teardown
      return if use_caves?

      @cluster.buckets.drop_bucket(@bucket_name)
      disconnect
    end

    def test_get_all_indexes
      skip("#{name}: CAVES does not support query service yet") if use_caves?

      index_names = [uniq_id(:foo), uniq_id(:bar)]
      index_names.each do |idx_name|
        @idx_mgr.create_index(@bucket_name, idx_name, ["foo"], Management::Options::Query::CreateIndex.new(parent_span: @parent_span))
      end

      res = @idx_mgr.get_all_indexes(@bucket_name, Management::Options::Query::GetAllIndexes.new(parent_span: @parent_span))

      assert_predicate res.length, :positive?
      index_names.each do |idx_name|
        assert_includes(res.map(&:name), idx_name)
      end

      return if env.protostellar? # rubocop:disable Minitest/ReturnInTestMethod

      get_all_indexes_spans = @tracer.spans("manager_query_get_all_indexes")

      assert_equal 1, get_all_indexes_spans.size
      assert_compound_http_span(
        env,
        get_all_indexes_spans.first,
        "manager_query_get_all_indexes",
        @parent_span,
        service: "query",
        bucket_name: @bucket_name,
        child_count: 1,
      ) do |query_span|
        assert_http_span(
          env,
          query_span,
          "query",
          get_all_indexes_spans.first,
          service: "query",
        )
      end

      create_index_spans = @tracer.spans("manager_query_create_index")

      assert_equal 2, create_index_spans.size
      create_index_spans.each do |span|
        assert_compound_http_span(
          env,
          span,
          "manager_query_create_index",
          @parent_span,
          service: "query",
          bucket_name: @bucket_name,
          child_count: 1,
        ) do |query_span|
          assert_http_span(
            env,
            query_span,
            "query",
            span,
            service: "query",
          )
        end
      end
    end

    def test_query_indexes
      skip("#{name}: CAVES does not support query service yet") if use_caves?
      if env.protostellar?
        skip("#{name}: Failing for #{Couchbase::Protostellar::NAME} because of a CNG issue. Skipping until ING-1495 is resolved")
      end

      @idx_mgr.create_primary_index(@bucket_name, Management::Options::Query::CreatePrimaryIndex.new(parent_span: @parent_span))
      @idx_mgr.create_index(@bucket_name, "test_index", ["test"], Management::Options::Query::CreateIndex.new(parent_span: @parent_span))
      res1 = @idx_mgr.get_all_indexes(@bucket_name, Management::Options::Query::GetAllIndexes.new(parent_span: @parent_span))

      assert_empty %w[test_index #primary] - res1.map(&:name)
      assert_equal 2, res1.size

      @idx_mgr.create_index(@bucket_name, "test_index_deferred", ["something"],
                            Management::Options::Query::CreateIndex.new(deferred: true, parent_span: @parent_span))
      res2 = @idx_mgr.get_all_indexes(@bucket_name, Management::Options::Query::GetAllIndexes.new(parent_span: @parent_span))

      assert_equal 3, res2.size
      assert_equal :deferred, res2.find { |idx| idx.name == "test_index_deferred" }.state

      @idx_mgr.build_deferred_indexes(@bucket_name, Management::Options::Query::BuildDeferredIndexes.new(parent_span: @parent_span))
      @idx_mgr.watch_indexes(@bucket_name, ["test_index_deferred"], 50000,
                             Management::Options::Query::WatchIndexes.new(parent_span: @parent_span))
      res3 = @idx_mgr.get_all_indexes(@bucket_name, Management::Options::Query::GetAllIndexes.new(parent_span: @parent_span))

      assert_equal 3, res3.size
      assert_equal :online, res3.find { |idx| idx.name == "test_index_deferred" }.state

      assert_raises(Error::IndexNotFound) do
        @idx_mgr.watch_indexes(@bucket_name, ["non_existent_index"], 50000,
                               Management::Options::Query::WatchIndexes.new(parent_span: @parent_span))
      end

      @idx_mgr.drop_primary_index(@bucket_name, Management::Options::Query::DropPrimaryIndex.new(parent_span: @parent_span))
      @idx_mgr.drop_index(@bucket_name, "test_index_deferred", Management::Options::Query::DropIndex.new(parent_span: @parent_span))
      res4 = @idx_mgr.get_all_indexes(@bucket_name, Management::Options::Query::GetAllIndexes.new(parent_span: @parent_span))

      assert_equal 1, res4.size

      return if env.protostellar? # rubocop:disable Minitest/ReturnInTestMethod

      get_all_indexes_root_spans = @tracer.spans("manager_query_get_all_indexes", parent: @parent_span)

      assert_equal 4, get_all_indexes_root_spans.size
      get_all_indexes_root_spans.each do |span|
        assert_compound_http_span(
          env,
          span,
          "manager_query_get_all_indexes",
          @parent_span,
          service: "query",
          bucket_name: @bucket_name,
          child_count: 1,
        ) do |query_span|
          assert_http_span(
            env,
            query_span,
            "query",
            span,
            service: "query",
          )
        end
      end

      create_primary_index_spans = @tracer.spans("manager_query_create_primary_index", parent: @parent_span)

      assert_equal 1, create_primary_index_spans.size
      assert_compound_http_span(
        env,
        create_primary_index_spans.first,
        "manager_query_create_primary_index",
        @parent_span,
        service: "query",
        bucket_name: @bucket_name,
        child_count: 1,
      ) do |query_span|
        assert_http_span(
          env,
          query_span,
          "query",
          create_primary_index_spans.first,
          service: "query",
        )
      end

      create_index_spans = @tracer.spans("manager_query_create_index", parent: @parent_span)

      assert_equal 2, create_index_spans.size
      create_index_spans.each do |span|
        assert_compound_http_span(
          env,
          span,
          "manager_query_create_index",
          @parent_span,
          service: "query",
          bucket_name: @bucket_name,
          child_count: 1,
        ) do |query_span|
          assert_http_span(
            env,
            query_span,
            "query",
            span,
            service: "query",
          )
        end
      end

      build_deferred_indexes_spans = @tracer.spans("manager_query_build_deferred_indexes", parent: @parent_span)

      assert_equal 1, build_deferred_indexes_spans.size
      # TODO(DC): Re-enable this once the child spans for build_deferred are added in C++
      # assert_compound_http_span(
      #   env,
      #   build_deferred_indexes_spans.first,
      #   "manager_query_build_deferred_indexes",
      #   @parent_span,
      #   child_count: 0,
      #   service: "query",
      #   bucket_name: @bucket_name,
      # ) do |child_span, idx|
      #   if idx == 0
      #     assert_http_span(
      #       env,
      #       child_span,
      #       "manager_query_get_all_indexes",
      #       child_span,
      #       service: "query",
      #       bucket_name: @bucket_name,
      #       )
      #   end
      #   if idx == 1
      #     assert_http_span(
      #       env,
      #       child_span,
      #       "manager_query_build_indexes",
      #       child_span,
      #       service: "query",
      #       bucket_name: @bucket_name,
      #       )
      #   end
      # end

      watch_indexes_spans = @tracer.spans("manager_query_watch_indexes", parent: @parent_span)

      assert_equal 2, watch_indexes_spans.size

      watch_indexes_spans.each do |span|
        assert_compound_http_span(
          env,
          span,
          "manager_query_watch_indexes",
          @parent_span,
          child_count: nil, # Can have any number of child spans
          service: "query",
          bucket_name: @bucket_name,
        ) do |child_span|
          assert_compound_http_span(
            env,
            child_span,
            "manager_query_get_all_indexes",
            span,
            service: "query",
            bucket_name: @bucket_name,
            child_count: 1,
          ) do |query_span|
            assert_http_span(
              env,
              query_span,
              "query",
              child_span,
              service: "query",
            )
          end
        end
      end
    end
  end
end
