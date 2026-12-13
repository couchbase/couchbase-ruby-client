# frozen_string_literal: true

#  Copyright 2025-Present Couchbase, Inc.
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
require_relative "utils/tracing"

module Couchbase
  class TracingTest < Minitest::Test
    include TestUtilities

    def setup
      skip("#{name}: Tracing is not supported in couchbase2 mode") if env.protostellar?

      @tracer = TestTracer.new
      connect(Options::Cluster.new(tracer: @tracer))
      @bucket = @cluster.bucket(env.bucket)
      @scope = @bucket.default_scope
      @collection = @bucket.default_collection

      @parent_span = @tracer.request_span("parent_span")
    end

    def teardown
      disconnect
    end

    def test_get
      doc_id = uniq_id(:foo)
      assert_raises(Couchbase::Error::DocumentNotFound) do
        @collection.get(doc_id, Options::Get.new(parent_span: @parent_span))
      end

      spans = @tracer.spans("get")

      assert_equal 1, spans.size
      assert_kv_span env, spans[0], "get", @collection, @parent_span
    end

    def test_upsert
      doc_id = uniq_id(:foo)
      @collection.upsert(doc_id, {foo: "bar"}, Options::Upsert.new(parent_span: @parent_span))

      spans = @tracer.spans("upsert")

      assert_equal 1, spans.size
      assert_kv_span env, spans[0], "upsert", @collection, @parent_span
      assert_has_request_encoding_span env, spans[0]
    end

    def test_replace
      doc_id = uniq_id(:foo)
      assert_raises(Couchbase::Error::DocumentNotFound) do
        @collection.replace(doc_id, {foo: "bar"}, Options::Upsert.new(parent_span: @parent_span))
      end

      spans = @tracer.spans("replace")

      assert_equal 1, spans.size
      assert_kv_span env, spans[0], "replace", @collection, @parent_span
      assert_has_request_encoding_span env, spans[0]
    end

    def test_replace_durable
      doc_id = uniq_id(:foo)
      assert_raises(Couchbase::Error::DocumentNotFound) do
        @collection.replace(doc_id, {foo: "bar"}, Options::Replace.new(
                                                    parent_span: @parent_span,
                                                    durability_level: :persist_to_majority,
                                                  ))
      end

      spans = @tracer.spans("replace")

      assert_equal 1, spans.size
      assert_kv_span env, spans[0], "replace", @collection, @parent_span
      assert_has_request_encoding_span env, spans[0]
      assert_equal "persist_majority", spans[0].attributes["couchbase.durability"]
    end

    def test_append
      doc_id = uniq_id(:foo)
      @collection.upsert(doc_id, "foo", Options::Upsert.new(
                                          transcoder: RawBinaryTranscoder.new,
                                        ))
      @collection.binary.append(doc_id, "bar", Options::Append.new(
                                                 parent_span: @parent_span,
                                               ))

      spans = @tracer.spans("append")

      assert_equal 1, spans.size
      assert_kv_span env, spans[0], "append", @collection, @parent_span
    end

    def test_increment
      doc_id = uniq_id(:foo)
      res = @collection.binary.increment(doc_id, Options::Increment.new(
                                                   delta: 10,
                                                   initial: 0,
                                                   parent_span: @parent_span,
                                                 ))

      assert_equal 0, res.content

      res = @collection.binary.increment(doc_id, Options::Increment.new(
                                                   delta: 10,
                                                   parent_span: @parent_span,
                                                 ))

      assert_equal 10, res.content

      spans = @tracer.spans("increment")

      assert_equal 2, spans.size
      spans.each do |span|
        assert_kv_span env, span, "increment", @collection, @parent_span
      end
    end

    RANGE_SCAN_CONTINUE_KEYS = %w[range_scan_id item_limit byte_limit time_limit].freeze

    def assert_range_scan_tree(span, sampling_scan:)
      assert_span env, span, "range_scan", @parent_span
      assert_equal "range_scan", span.attributes["db.operation.name"]
      assert_equal "kv", span.attributes["couchbase.service"]
      assert_equal @collection.bucket_name, span.attributes["db.namespace"]
      assert_equal @collection.scope_name, span.attributes["couchbase.scope.name"]
      assert_equal @collection.name, span.attributes["couchbase.collection.name"]
      assert_equal(sampling_scan ? "sampling" : "range", span.attributes["scan_type"])
      assert_includes [true, false], span.attributes["without_content"]

      num_partitions = span.attributes["num_partitions"]

      assert_kind_of Integer, num_partitions
      assert_operator num_partitions, :>, 0

      if sampling_scan
        assert span.attributes.key?("limit")
        assert span.attributes.key?("seed")
      else
        assert span.attributes.key?("from_term")
        assert span.attributes.key?("to_term")
      end

      partitions = span.children.select { |c| c.name == "range_scan_partition" }
      others = span.children - partitions

      assert_operator others.size, :<=, 1
      others.each do |other|
        assert_equal "get_collection_id", other.name
        assert(other.children.any? { |c| c.name == "dispatch_to_server" })
      end

      refute_empty partitions
      if sampling_scan
        assert_operator partitions.size, :<=, num_partitions
      else
        assert_equal num_partitions, partitions.size
      end

      partitions.each do |partition|
        assert_equal "couchbase", partition.attributes["db.system.name"]
        assert partition.attributes.key?("partition_id")

        creates = partition.children.select { |c| c.name == "range_scan_create" }

        assert_equal 1, creates.size
        partition.children.each do |req|
          assert_includes %w[range_scan_create range_scan_continue range_scan_cancel], req.name
          assert_equal "couchbase", req.attributes["db.system.name"]
          assert(req.children.any? { |c| c.name == "dispatch_to_server" })
          case req.name
          when "range_scan_create"
            assert_equal(sampling_scan ? "sampling" : "range", req.attributes["scan_type"])
            assert_includes [true, false], req.attributes["without_content"]
            if sampling_scan
              assert req.attributes.key?("limit")
              assert req.attributes.key?("seed")
            else
              assert req.attributes.key?("from_term")
              assert req.attributes.key?("to_term")
              assert_includes [true, false], req.attributes["from_exclusive"]
              assert_includes [true, false], req.attributes["to_exclusive"]
            end
          when "range_scan_continue"
            missing = RANGE_SCAN_CONTINUE_KEYS.reject { |key| req.attributes.key?(key) }

            assert_empty missing, "Missing attributes on range_scan_continue: #{missing}"
          end
        end
      end
    end

    def test_range_scan
      skip("#{name}: CAVES does not support range scan") if use_caves?
      skip("#{name}: Server does not support range scan (#{env.server_version})") unless env.server_version.supports_range_scan?

      doc_id = uniq_id(:scan)
      res = @collection.upsert(doc_id, {foo: "bar"})
      mutation_state = MutationState.new(res.mutation_token)

      @collection.scan(
        PrefixScan.new(doc_id),
        Options::Scan.new(parent_span: @parent_span, mutation_state: mutation_state),
      ).to_a

      spans = @tracer.spans("range_scan")

      assert_equal 1, spans.size
      assert_range_scan_tree(spans[0], sampling_scan: false)
    end

    def test_range_scan_sampling
      skip("#{name}: CAVES does not support range scan") if use_caves?
      skip("#{name}: Server does not support range scan (#{env.server_version})") unless env.server_version.supports_range_scan?

      doc_id = uniq_id(:scan_sample)
      res = @collection.upsert(doc_id, {foo: "bar"})
      mutation_state = MutationState.new(res.mutation_token)

      @collection.scan(
        SamplingScan.new(5),
        Options::Scan.new(parent_span: @parent_span, mutation_state: mutation_state),
      ).to_a

      spans = @tracer.spans("range_scan")

      assert_equal 1, spans.size
      assert_range_scan_tree(spans[0], sampling_scan: true)
    end

    def test_get_all_replicas
      num_replicas = @cluster.buckets.get_bucket(env.bucket).num_replicas

      doc_id = uniq_id(:foo)
      @collection.upsert(doc_id, {"foo" => "bar"}, Options::Upsert.new(
                                                     durability_level: :majority,
                                                   ))

      res = @collection.get_all_replicas(doc_id, Options::GetAllReplicas.new(
                                                   parent_span: @parent_span,
                                                 ))

      res.each do |r|
        assert_equal({"foo" => "bar"}, r.content)
      end

      spans = @tracer.spans("get_all_replicas")

      assert_equal 1, spans.size
      assert_compound_kv_span(
        env, spans[0], "get_all_replicas", @collection, @parent_span,
        child_op_names: Array.new(1, "get") + Array.new(num_replicas, "get_replica"),
        enforce_child_ordering: false
      )
    end

    def test_analytics_query
      skip("#{name}: CAVES does not support analytics service yet") if use_caves?

      res = @cluster.analytics_query(
        "SELECT 1=1 AS result",
        Options::Analytics.new(
          parent_span: @parent_span,
        ),
      )

      assert_equal({"result" => true}, res.rows.first)

      spans = @tracer.spans("analytics")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "analytics", @parent_span,
        service: "analytics",
        statement: nil # No db.query.text attribute if no parameters are used
      )
    end

    def test_analytics_query_with_parameters
      skip("#{name}: CAVES does not support analytics service yet") if use_caves?

      res = @cluster.analytics_query(
        "SELECT $value AS result",
        Options::Analytics.new(
          named_parameters: {value: 10},
          parent_span: @parent_span,
        ),
      )

      assert_equal({"result" => 10}, res.rows.first)

      spans = @tracer.spans("analytics")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "analytics", @parent_span,
        service: "analytics",
        statement: "SELECT $value AS result"
      )
    end

    def test_analytics_manager_get_all_datasets
      skip("#{name}: CAVES does not support analytics service yet") if use_caves?

      res = @cluster.analytics_indexes.get_all_datasets(
        Management::Options::Analytics::GetAllDatasets.new(
          parent_span: @parent_span,
        ),
      )

      assert_kind_of Array, res

      spans = @tracer.spans("manager_analytics_get_all_datasets")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_analytics_get_all_datasets", @parent_span,
        service: "analytics"
      )
    end

    def test_get_all_buckets
      res = @cluster.buckets.get_all_buckets(
        Management::Options::Bucket::GetAllBuckets.new(
          parent_span: @parent_span,
        ),
      )

      assert(res.any? { |b| b.name == env.bucket })

      spans = @tracer.spans("manager_buckets_get_all_buckets")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_buckets_get_all_buckets", @parent_span,
        service: "management"
      )
    end

    def test_get_all_scopes
      res = @bucket.collections.get_all_scopes(
        Management::Options::Collection::GetAllScopes.new(
          parent_span: @parent_span,
        ),
      )

      assert(res.any? { |b| b.name == @scope.name })

      spans = @tracer.spans("manager_collections_get_all_scopes")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_collections_get_all_scopes", @parent_span,
        bucket_name: @bucket.name,
        service: "management"
      )
    end

    def test_get_scope
      res = @bucket.collections.get_scope(
        @scope.name,
        Management::Options::Collection::GetAllScopes.new(
          parent_span: @parent_span,
        ),
      )

      assert_equal @scope.name, res.name

      spans = @tracer.spans("manager_collections_get_scope")

      assert_equal 1, spans.size
      assert_compound_http_span(
        env, spans.first, "manager_collections_get_scope", @parent_span,
        bucket_name: @bucket.name,
        scope_name: @scope.name,
        service: "management",
        child_count: 1
      ) do |child_span|
        assert_http_span(
          env, child_span, "manager_collections_get_all_scopes", spans.first,
          bucket_name: @bucket.name,
          service: "management"
        )
      end
    end

    def test_drop_collection
      collection_name = uniq_id(:non_existent_collection)
      assert_raises Couchbase::Error::CollectionNotFound do
        @bucket.collections.drop_collection(
          @scope.name,
          collection_name,
          Management::Options::Collection::DropCollection.new(
            parent_span: @parent_span,
          ),
        )
      end

      spans = @tracer.spans("manager_collections_drop_collection")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_collections_drop_collection", @parent_span,
        bucket_name: @bucket.name,
        scope_name: @scope.name,
        collection_name: collection_name,
        service: "management"
      )
    end

    def test_query_indexes_get_all
      skip("#{name}: CAVES does not support query service") if use_caves?

      res = @cluster.query_indexes.get_all_indexes(
        env.bucket,
        Management::Options::Query::GetAllIndexes.new(
          parent_span: @parent_span,
        ),
      )

      assert_kind_of Array, res

      spans = @tracer.spans("manager_query_get_all_indexes")

      assert_equal 1, spans.size
      assert_compound_http_span(
        env, spans.first, "manager_query_get_all_indexes", @parent_span,
        service: "query",
        bucket_name: env.bucket,
        child_count: 1
      ) do |child_span|
        assert_http_span(
          env, child_span, "query", spans.first,
          service: "query"
        )
      end
    end

    def test_collection_query_indexes_get_all
      skip("#{name}: CAVES does not support query service") if use_caves?

      res = @collection.query_indexes.get_all_indexes(
        Management::Options::Query::GetAllIndexes.new(
          parent_span: @parent_span,
        ),
      )

      assert_kind_of Array, res

      spans = @tracer.spans("manager_query_get_all_indexes")

      assert_equal 1, spans.size
      assert_compound_http_span(
        env, spans.first, "manager_query_get_all_indexes", @parent_span,
        service: "query",
        bucket_name: @collection.bucket_name,
        scope_name: @collection.scope_name,
        collection_name: @collection.name,
        child_count: 1
      ) do |child_span|
        assert_http_span(
          env, child_span, "query", spans.first,
          service: "query",
          bucket_name: @collection.bucket_name,
          scope_name: @collection.scope_name
        )
      end
    end

    def test_query_indexes_watch_indexes
      skip("#{name}: CAVES does not support query service") if use_caves?

      index_name = uniq_id(:watch_idx)
      begin
        @cluster.query_indexes.create_index(
          env.bucket,
          index_name,
          ["fieldA"],
          Management::Options::Query::CreateIndex.new(ignore_if_exists: true),
        )

        @cluster.query_indexes.watch_indexes(
          env.bucket,
          [index_name],
          10_000,
          Management::Options::Query::WatchIndexes.new(parent_span: @parent_span),
        )

        spans = @tracer.spans("manager_query_watch_indexes")

        assert_equal 1, spans.size
        assert_compound_http_span(
          env, spans.first, "manager_query_watch_indexes", @parent_span,
          service: "query",
          bucket_name: env.bucket
        ) do |get_all_span|
          assert_compound_http_span(
            env, get_all_span, "manager_query_get_all_indexes", spans.first,
            service: "query",
            bucket_name: env.bucket,
            child_count: 1
          ) do |query_span|
            assert_http_span(
              env, query_span, "query", get_all_span,
              service: "query"
            )
          end
        end
      ensure
        @cluster.query_indexes.drop_index(
          env.bucket,
          index_name,
          Management::Options::Query::DropIndex.new(ignore_if_does_not_exist: true),
        )
      end
    end

    def test_cluster_level_query
      skip("#{name}: CAVES does not support query service") if use_caves?

      res = @cluster.query(
        "SELECT 1=1 AS result",
        Options::Query.new(
          parent_span: @parent_span,
        ),
      )

      assert_equal({"result" => true}, res.rows.first)

      spans = @tracer.spans("query")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "query", @parent_span,
        service: "query",
        statement: nil # No db.query.text attribute if no parameters are used
      )
    end

    def test_cluster_level_query_with_parameters
      skip("#{name}: CAVES does not support query service") if use_caves?

      res = @cluster.query(
        "SELECT $1 AS result",
        Options::Query.new(
          parent_span: @parent_span,
          positional_parameters: [10],
        ),
      )

      assert_equal({"result" => 10}, res.rows.first)

      spans = @tracer.spans("query")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "query", @parent_span,
        service: "query",
        statement: "SELECT $1 AS result"
      )
    end

    def test_scope_level_query
      skip("#{name}: CAVES does not support query service") if use_caves?

      res = @scope.query(
        "SELECT 1=1 AS result",
        Options::Query.new(
          parent_span: @parent_span,
        ),
      )

      assert_equal({"result" => true}, res.rows.first)

      spans = @tracer.spans("query")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "query", @parent_span,
        service: "query",
        statement: nil, # No db.query.text attribute if no parameters are used
        bucket_name: @scope.bucket_name,
        scope_name: @scope.name
      )
    end

    def test_scope_level_query_with_parameters
      skip("#{name}: CAVES does not support query service") if use_caves?

      res = @scope.query(
        "SELECT $1 AS result",
        Options::Query.new(
          parent_span: @parent_span,
          positional_parameters: [10],
        ),
      )

      assert_equal({"result" => 10}, res.rows.first)

      spans = @tracer.spans("query")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "query", @parent_span,
        service: "query",
        statement: "SELECT $1 AS result",
        bucket_name: @scope.bucket_name,
        scope_name: @scope.name
      )
    end

    def test_get_all_users
      res = @cluster.users.get_all_users(
        Management::Options::User::GetAllUsers.new(
          parent_span: @parent_span,
        ),
      )

      assert_kind_of Array, res

      spans = @tracer.spans("manager_users_get_all_users")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_users_get_all_users", @parent_span,
        service: "management"
      )
    end

    def test_cluster_level_search_get_all_indexes
      skip("#{name}: CAVES does not support FTS") if use_caves?

      res = @cluster.search_indexes.get_all_indexes(
        Management::Options::Search::GetAllIndexes.new(
          parent_span: @parent_span,
        ),
      )

      assert_kind_of Array, res

      spans = @tracer.spans("manager_search_get_all_indexes")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_search_get_all_indexes", @parent_span,
        service: "search"
      )
    end

    def test_scope_level_search_get_all_indexes
      skip("#{name}: CAVES does not support FTS") if use_caves?
      skip("#{name}: Server does not support scoped FTS indexes") unless env.server_version.supports_scoped_search_indexes?

      res = @scope.search_indexes.get_all_indexes(
        Management::Options::Search::GetAllIndexes.new(
          parent_span: @parent_span,
        ),
      )

      assert_kind_of Array, res

      spans = @tracer.spans("manager_search_get_all_indexes")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "manager_search_get_all_indexes", @parent_span,
        bucket_name: @scope.bucket_name,
        scope_name: @scope.name,
        service: "search"
      )
    end

    def test_cluster_level_search_query
      skip("#{name}: CAVES does not support FTS") if use_caves?

      assert_raises Couchbase::Error::IndexNotFound do
        @cluster.search(
          uniq_id(:non_existent_index),
          Couchbase::SearchRequest.new(Couchbase::SearchQuery.match_none),
          Options::Search.new(
            parent_span: @parent_span,
          ),
        )
      end

      spans = @tracer.spans("search")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "search", @parent_span,
        service: "search"
      )
    end

    def test_scope_level_search_query
      skip("#{name}: CAVES does not support FTS") if use_caves?
      skip("#{name}: Server does not support scoped FTS indexes") unless env.server_version.supports_scoped_search_indexes?

      assert_raises Couchbase::Error::IndexNotFound do
        @scope.search(
          uniq_id(:non_existent_index),
          Couchbase::SearchRequest.new(Couchbase::SearchQuery.match_none),
          Options::Search.new(
            parent_span: @parent_span,
          ),
        )
      end

      spans = @tracer.spans("search")

      assert_equal 1, spans.size
      assert_http_span(
        env, spans.first, "search", @parent_span,
        bucket_name: @scope.bucket_name,
        scope_name: @scope.name,
        service: "search"
      )
    end
  end
end
