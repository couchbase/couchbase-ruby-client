# frozen_string_literal: true

#  Copyright 2020-2021 Couchbase, Inc.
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

require_relative "../test_helper"

require "active_support"
require "logger"
require "open3"
require "rbconfig"

module Couchbase
  class CacheStoreTest < Minitest::Test
    include TestUtilities

    def setup
      ActiveSupport::Cache::Store.logger = Couchbase.logger || Logger.new($stderr)
      @cache = ActiveSupport::Cache.lookup_store(:couchbase_store, {
        connection_string: env.connection_string,
        username: env.username,
        password: env.password,
        bucket: env.bucket,
        mutation_tracking: :all,
      })
    end

    def teardown
      # TODO(DC): We might need to add a way to do this on the CouchbaseStore API
      cluster = @cache.instance_variable_get(:@cluster)
      cluster&.disconnect
    end

    def test_clear
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support consistent_with yet") if env.protostellar?
      skip("#{name}: CAVES does not support query service yet for clear in cache adapter") if use_caves?

      # clear uses N1QL and primary index by default
      ensure_primary_index!

      foo = uniq_id(:foo)
      @cache.write(foo, "value_foo")
      @cache.clear

      assert_nil @cache.read(foo)
    end

    def test_write
      assert @cache.write("name", "value")
    end

    def test_read
      @cache.write("name", "value")

      assert_equal "value", @cache.read("name")
    end

    def test_delete
      @cache.write("name", "value")

      assert @cache.delete("name")
      refute @cache.delete("name")
    end

    def test_increment
      @cache.write("name", 1, raw: true)

      assert_equal 2, @cache.increment("name")
      name2 = uniq_id(:name2)

      assert_nil @cache.increment(name2)
      name3 = uniq_id(:name3)

      assert_equal 42, @cache.increment(name3, initial: 42)
      assert_equal 43, @cache.increment(name3, initial: 42)
      assert_equal 45, @cache.increment(name3, 2, initial: 42)
      assert_equal 46, @cache.increment(name3, 1, expires_in: 10.5, initial: 42)
    end

    def test_decrement
      @cache.write("name", 100, raw: true)

      assert_equal 99, @cache.decrement("name")
      name2 = uniq_id(:name2)

      assert_nil @cache.decrement(name2)
      name3 = uniq_id(:name3)

      assert_equal 42, @cache.decrement(name3, initial: 42)
      assert_equal 41, @cache.decrement(name3, initial: 42)
      assert_equal 39, @cache.decrement(name3, 2, initial: 42)
      assert_equal 38, @cache.decrement(name3, 1, expires_in: 10.5, initial: 42)
    end

    def test_delete_matched
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support consistent_with yet") if env.protostellar?
      skip("#{name}: CAVES does not support query service yet for delete_matched in cache adapter") if use_caves?
      skip("#{name}: delete_matched is not stable on 6.x servers, version=#{env.server_version}") if env.server_version.mad_hatter?

      skip("The server #{env.server_version} does not support delete_matched") unless env.server_version.supports_regexp_matches?

      ensure_primary_index!

      foo = uniq_id(:foo)
      @cache.write(foo, "value_foo")
      bar = uniq_id(:bar)
      @cache.write(bar, "value_bar")
      total_deleted = 0
      loop do
        deleted = @cache.delete_matched(/foo/)
        break if deleted.zero?

        total_deleted += deleted
      end

      assert_predicate total_deleted, :positive?, "delete_matched performed #{total_deleted} mutations"

      assert_nil @cache.read(foo)
      assert_equal "value_bar", @cache.read(bar)
    end

    def test_delete_matched_after_write_multi
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support consistent_with yet") if env.protostellar?
      skip("#{name}: CAVES does not support query service yet for delete_matched in cache adapter") if use_caves?
      skip("The server #{env.server_version} does not support delete_matched") unless env.server_version.supports_regexp_matches?

      ensure_primary_index!

      foo = uniq_id(:foo)
      @cache.write_multi(foo => "value_foo", uniq_id(:bar) => "value_bar")

      assert_kind_of Integer, @cache.delete_matched(/#{foo}/)
    end

    def test_clear_after_delete_multi
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support consistent_with yet") if env.protostellar?
      skip("#{name}: CAVES does not support query service yet for clear in cache adapter") if use_caves?

      ensure_primary_index!

      foo = uniq_id(:foo)
      bar = uniq_id(:bar)
      @cache.write_multi(foo => "value_foo", bar => "value_bar")
      @cache.delete_multi([foo])

      assert_kind_of ::Couchbase::Cluster::QueryResult, @cache.clear
      assert_nil @cache.read(bar)
    end

    def test_delete_multi
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support multi ops") if env.protostellar?

      foo = uniq_id(:foo)
      @cache.write(foo, "value_foo")
      bar = uniq_id(:bar)
      @cache.write(bar, "value_bar")
      @cache.delete_multi([foo, bar])

      assert_nil @cache.read(foo)
      assert_nil @cache.read(bar)
    end

    def test_read_multi
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support multi ops") if env.protostellar?

      foo = uniq_id(:foo)
      @cache.write(foo, "value_foo")
      bar = uniq_id(:bar)
      @cache.write(bar, "value_bar")
      results = @cache.read_multi(foo, bar)

      assert_equal 2, results.size
      assert_equal "value_foo", results[foo]
      assert_equal "value_bar", results[bar]
    end

    def test_write_multi
      skip("#{name}: The #{Couchbase::Protostellar::NAME} protocol does not support multi ops") if env.protostellar?

      foo = uniq_id(:foo)
      bar = uniq_id(:bar)
      success_count = @cache.write_multi(foo => "value_foo", bar => "value_bar")

      assert_equal 2, success_count
      assert_equal "value_foo", @cache.read(foo)
      assert_equal "value_bar", @cache.read(bar)
    end

    def test_clear_with_use_flush_passes_bucket_name
      flushed = []
      fake_buckets = Object.new
      fake_buckets.define_singleton_method(:flush_bucket) { |name| flushed << name }
      fake_cluster = Object.new
      fake_cluster.define_singleton_method(:buckets) { fake_buckets }
      fake_cluster.define_singleton_method(:disconnect) { nil }

      store = ActiveSupport::Cache::CouchbaseStore.new(
        connection_string: env.connection_string,
        username: env.username,
        password: env.password,
        bucket: "cache_bucket",
      )
      store.instance_variable_set(:@cluster, fake_cluster)

      store.clear(use_flush: true)
      store.clear({use_flush: true})

      assert_equal %w[cache_bucket cache_bucket], flushed
    end

    def test_standalone_require_without_active_support_all
      lib_dir = File.expand_path("../../lib", __dir__)
      script = <<~RUBY
        require "active_support/cache/couchbase_store"
        store = ActiveSupport::Cache::CouchbaseStore.new(
          connection_string: "couchbase://localhost",
          username: "Administrator",
          password: "password",
          bucket: "default",
        )
        abort("expected 5.minutes") unless 5.minutes == 300
        abort("expected blank?") unless "".blank?
        abort("expected CouchbaseStore") unless store.is_a?(ActiveSupport::Cache::CouchbaseStore)
      RUBY

      out, status = Open3.capture2e(RbConfig.ruby, "-I#{lib_dir}", "-e", script)

      assert_predicate status, :success?, out
    end
  end
end
