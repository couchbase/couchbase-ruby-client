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

require "google/protobuf/well_known_types"
require "couchbase/protostellar/error_handling"
require "couchbase/protostellar/request_generator/kv"
require "couchbase/options"

module Couchbase
  module Protostellar
    class ErrorHandlingTest < Minitest::Test
      def setup
        # The request is never sent; it only supplies the error context.
        @request = RequestGenerator::KV.new("default", "_default", "_default")
                                       .unlock_request("a_key", 42, Couchbase::Options::Unlock::DEFAULT)
      end

      def precondition_failure(type)
        detail = Google::Protobuf::Any.pack(
          Google::Rpc::PreconditionFailure.new(violations: [Google::Rpc::PreconditionFailure::Violation.new(type: type)]),
        )
        Google::Rpc::Status.new(code: Google::Rpc::Code::FAILED_PRECONDITION, message: "failed", details: [detail])
      end

      {
        "NOT_LOCKED" => Couchbase::Error::DocumentNotLocked,
        "VALUE_OUT_OF_RANGE" => Couchbase::Error::ValueInvalid,
        "PATH_VALUE_OUT_OF_RANGE" => Couchbase::Error::NumberTooBig,
        "DOC_TOO_DEEP" => Couchbase::Error::DocumentTooDeep,
      }.each do |type, error_class|
        define_method(:"test_precondition_#{type.downcase}") do
          assert_instance_of error_class, ErrorHandling.convert_rpc_status(precondition_failure(type), @request)
        end
      end

      def test_unknown_precondition_is_generic_error
        assert_instance_of Couchbase::Error::CouchbaseError,
                           ErrorHandling.convert_rpc_status(precondition_failure("SOMETHING_NEW"), @request)
      end

      def test_cancelled_before_deadline_returns_request_canceled
        req = RequestGenerator::KV.new("default", "_default", "_default")
                                  .get_request("a_key", Couchbase::Options::Get.new(timeout: 5_000))
        req.deadline
        status = Google::Rpc::Status.new(code: Google::Rpc::Code::CANCELLED, message: "cancelled")

        assert_instance_of Couchbase::Error::RequestCanceled, ErrorHandling.convert_rpc_status(status, req)
      end

      def test_cancelled_after_deadline_returns_unambiguous_timeout_for_idempotent_request
        req = RequestGenerator::KV.new("default", "_default", "_default")
                                  .get_request("a_key", Couchbase::Options::Get.new(timeout: 0))
        req.deadline
        status = Google::Rpc::Status.new(code: Google::Rpc::Code::CANCELLED, message: "Stream removed (RST_STREAM)")

        assert_instance_of Couchbase::Error::UnambiguousTimeout, ErrorHandling.convert_rpc_status(status, req)
      end

      def test_cancelled_after_deadline_returns_ambiguous_timeout_for_non_idempotent_request
        req = RequestGenerator::KV.new("default", "_default", "_default")
                                  .insert_request("a_key", {}, Couchbase::Options::Insert.new(timeout: 0))
        req.deadline
        status = Google::Rpc::Status.new(code: Google::Rpc::Code::CANCELLED, message: "Stream removed (RST_STREAM)")

        assert_instance_of Couchbase::Error::AmbiguousTimeout, ErrorHandling.convert_rpc_status(status, req)
      end
    end
  end
end
