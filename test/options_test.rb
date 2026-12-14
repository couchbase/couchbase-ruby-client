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

class OptionsTest < Minitest::Test
  def options_classes
    ObjectSpace.each_object(Class).select { |klass| klass < Couchbase::Options::Base }
  end

  def test_every_options_class_runs_its_block_once
    refute_empty options_classes

    options_classes.each do |klass|
      calls = 0
      klass.new { calls += 1 }

      assert_equal 1, calls, "#{klass.name}.new runs its block #{calls} times"
    end
  end

  def test_base_runs_its_block_once
    calls = 0
    Couchbase::Options::Base.new { calls += 1 }

    assert_equal 1, calls
  end

  def test_block_sees_subclass_defaults
    transcoders = []
    Couchbase::Options::Get.new { |options| transcoders << options.transcoder }

    assert_equal 1, transcoders.size
    assert_kind_of Couchbase::JsonTranscoder, transcoders.first
  end

  def test_block_can_call_builder_methods
    [Couchbase::Options::Analytics, Couchbase::Options::Query].each do |klass|
      options = klass.new { |o| o.raw("key", 1) }

      assert_equal({"key" => "1"}, options.to_backend[:raw_parameters], klass.name)
    end
  end

  def test_query_and_analytics_accept_positional_and_named_parameters
    [Couchbase::Options::Analytics, Couchbase::Options::Query].each do |klass|
      options = klass.new(positional_parameters: ["bar"], named_parameters: {"x" => "foo"})
      backend = options.to_backend

      assert_equal(['"bar"'], backend[:positional_parameters], klass.name)
      assert_equal({"x" => '"foo"'}, backend[:named_parameters], klass.name)
    end
  end

  def test_cluster_orphan_reporting_options
    defaults = Couchbase::Options::Cluster.new.to_backend

    assert_nil defaults[:enable_orphan_reporting]
    assert_nil defaults[:orphaned_emit_interval]
    assert_nil defaults[:orphaned_sample_size]

    opts = Couchbase::Options::Cluster.new(
      enable_orphan_reporting: false,
      orphaned_emit_interval: 2_500,
      orphaned_sample_size: 16,
    )

    assert_same false, opts.enable_orphan_reporting
    assert_equal 2_500, opts.orphaned_emit_interval
    assert_equal 16, opts.orphaned_sample_size

    backend = opts.to_backend

    assert_same false, backend[:enable_orphan_reporting]
    assert_equal 2_500, backend[:orphaned_emit_interval]
    assert_equal 16, backend[:orphaned_sample_size]

    block_opts = Couchbase::Options::Cluster.new do |o|
      o.enable_orphan_reporting = true
      o.orphaned_emit_interval = 5_000
      o.orphaned_sample_size = 32
    end
    block_backend = block_opts.to_backend

    assert_same true, block_backend[:enable_orphan_reporting]
    assert_equal 5_000, block_backend[:orphaned_emit_interval]
    assert_equal 32, block_backend[:orphaned_sample_size]
  end
end
