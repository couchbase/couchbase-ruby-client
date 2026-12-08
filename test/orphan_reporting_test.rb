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
require "logger"
require "stringio"

module Couchbase
  class OrphanReportingTest < Minitest::Test
    include TestUtilities

    def setup
      skip("#{name}: the protostellar backend does not use the extension") if env.protostellar?
    end

    def teardown
      disconnect
    end

    def capture_origin_options(options, connection_string: env.connection_string)
      io = StringIO.new
      logger = ::Logger.new(io, level: :debug)
      Couchbase.set_logger(logger, level: :debug)

      options.authenticate(env.username, env.password)
      @cluster = Cluster.connect(connection_string, options)
      env.wait_until_kv_ready(@cluster) if use_caves?
      disconnect

      match = io.string.match(/open cluster, id: "[^"]+", core version: "[^"]+", connection string: .*?, (\{.*\})$/)

      refute_nil match, "expected open cluster origin JSON in SDK debug log:\n#{io.string}"
      JSON.parse(match[1]).fetch("options")
    end

    def test_orphan_reporting_enabled_by_default
      origin_options = capture_origin_options(Options::Cluster.new)

      assert_same true, origin_options["enable_orphan_reporting"]
      assert_equal "10000ms", origin_options.dig("orphan_reporter_options", "emit_interval")
      assert_equal 64, origin_options.dig("orphan_reporter_options", "sample_size")
    end

    def test_orphan_reporting_can_be_disabled
      origin_options = capture_origin_options(Options::Cluster.new(enable_orphan_reporting: false))

      assert_same false, origin_options["enable_orphan_reporting"]
    end

    def test_orphan_reporting_interval_and_sample_size_reach_core
      options = Options::Cluster.new(
        enable_orphan_reporting: true,
        orphaned_emit_interval: 2_500,
        orphaned_sample_size: 16,
      )
      origin_options = capture_origin_options(options)

      assert_same true, origin_options["enable_orphan_reporting"]
      assert_equal "2500ms", origin_options.dig("orphan_reporter_options", "emit_interval")
      assert_equal 16, origin_options.dig("orphan_reporter_options", "sample_size")
    end

    def test_connection_string_overrides_enable_orphan_reporting
      sep = env.connection_string.include?("?") ? "&" : "?"

      disabled = capture_origin_options(
        Options::Cluster.new(enable_orphan_reporting: true),
        connection_string: "#{env.connection_string}#{sep}enable_orphan_reporting=false",
      )

      assert_same false, disabled["enable_orphan_reporting"]

      enabled = capture_origin_options(
        Options::Cluster.new(enable_orphan_reporting: false),
        connection_string: "#{env.connection_string}#{sep}enable_orphan_reporting=true",
      )

      assert_same true, enabled["enable_orphan_reporting"]
    end

    def test_kv_operations_work_when_orphan_reporting_disabled
      connect(Options::Cluster.new(enable_orphan_reporting: false))
      collection = @cluster.bucket(env.bucket).default_collection
      doc_id = uniq_id(:orphan_disabled)
      collection.upsert(doc_id, {"value" => 42})

      assert_equal({"value" => 42}, collection.get(doc_id).content)
    end

    def test_invalid_enable_orphan_reporting_raises_argument_error
      options = Options::Cluster.new(enable_orphan_reporting: "false")
      options.authenticate(env.username, env.password)

      error = assert_raises(ArgumentError) do
        Cluster.connect(env.connection_string, options)
      end
      assert_includes error.message, "enable_orphan_reporting"
    end

    def test_invalid_orphaned_sample_size_raises_argument_error
      options = Options::Cluster.new(orphaned_sample_size: "16")
      options.authenticate(env.username, env.password)

      error = assert_raises(ArgumentError) do
        Cluster.connect(env.connection_string, options)
      end
      assert_includes error.message, "orphaned_sample_size"
    end
  end
end
