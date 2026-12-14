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

require "test_helper"
require "couchbase/management/bucket_manager"
require "couchbase/protostellar/request_generator/admin/bucket"

module Couchbase
  module Protostellar
    class BucketRequestGeneratorTest < Minitest::Test
      def setup
        @generator = RequestGenerator::Admin::Bucket.new
      end

      def test_update_bucket_omits_unset_ram_quota_mb
        [nil, 0].each do |quota|
          settings = Couchbase::Management::BucketSettings.new do |s|
            s.name = "test_bucket"
            s.ram_quota_mb = quota
          end
          proto_req = @generator.update_bucket_request(
            settings,
            Couchbase::Management::Options::Bucket::UpdateBucket.new,
          ).proto_request

          assert_equal "test_bucket", proto_req.bucket_name
          refute_predicate proto_req, :has_ram_quota_mb?
        end
      end

      def test_update_bucket_includes_positive_ram_quota_mb
        settings = Couchbase::Management::BucketSettings.new do |s|
          s.name = "test_bucket"
          s.ram_quota_mb = 256
        end
        proto_req = @generator.update_bucket_request(
          settings,
          Couchbase::Management::Options::Bucket::UpdateBucket.new,
        ).proto_request

        assert_predicate proto_req, :has_ram_quota_mb?
        assert_equal 256, proto_req.ram_quota_mb
      end

      def test_create_bucket_includes_ram_quota_mb
        settings = Couchbase::Management::BucketSettings.new do |s|
          s.name = "test_bucket"
          s.ram_quota_mb = 128
        end
        proto_req = @generator.create_bucket_request(
          settings,
          Couchbase::Management::Options::Bucket::CreateBucket.new,
        ).proto_request

        assert_predicate proto_req, :has_ram_quota_mb?
        assert_equal 128, proto_req.ram_quota_mb
      end
    end
  end
end
