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

begin
  require "grpc/health/v1/health_services_pb"
  require "couchbase/protostellar/bucket"
  require "couchbase/protostellar/client"
  require "couchbase/protostellar/cluster"
  require "couchbase/protostellar/timeouts"
  PROTOSTELLAR_GRPC_AVAILABLE = true
rescue LoadError
  PROTOSTELLAR_GRPC_AVAILABLE = false
end

module Couchbase
  module Protostellar
    class WaitUntilReadyTest < Minitest::Test
      if PROTOSTELLAR_GRPC_AVAILABLE
        class FakeHealthService < Grpc::Health::V1::Health::Service
          attr_reader :requests

          def initialize(&handler)
            super()
            @handler = handler
            @mutex = Mutex.new
            @requests = []
          end

          def check(req, call)
            count = @mutex.synchronize do
              @requests << {request: req, metadata: call.metadata.dup}
              @requests.size
            end
            @handler.call(req, call, count)
          end
        end
      end

      def setup
        skip("#{name}: grpc gem is not available on this platform") unless PROTOSTELLAR_GRPC_AVAILABLE
      end

      def teardown
        @client&.close
        @server&.stop
        @server_thread&.join(5)
      end

      def test_sends_empty_health_check_without_credentials_and_ignores_options
        service = start_health_server { Grpc::Health::V1::HealthCheckResponse.new(status: :SERVING) }
        options = Options::WaitUntilReady.new(desired_state: :online, service_types: [:kv, :query])

        assert_nil @cluster.wait_until_ready(5_000, options)
        assert_nil @bucket.wait_until_ready(5_000, options)

        assert_equal 2, service.requests.size
        service.requests.each do |entry|
          assert_equal Grpc::Health::V1::HealthCheckRequest.new, entry[:request]
          assert_equal "", entry[:request].service
          refute entry[:metadata].key?("authorization"), "health check must not send credentials"
        end
      end

      def test_retries_while_not_serving
        service = start_health_server do |_req, _call, count|
          status = count <= 2 ? :NOT_SERVING : :SERVING
          Grpc::Health::V1::HealthCheckResponse.new(status: status)
        end

        assert_nil @cluster.wait_until_ready(5_000)
        assert_equal 3, service.requests.size
      end

      def test_retries_while_unavailable
        service = start_health_server do |_req, _call, count|
          raise GRPC::Unavailable, "faked by test server" if count <= 2

          Grpc::Health::V1::HealthCheckResponse.new(status: :SERVING)
        end

        assert_nil @bucket.wait_until_ready(5_000)
        assert_equal 3, service.requests.size
      end

      def test_times_out_while_not_serving
        service = start_health_server { Grpc::Health::V1::HealthCheckResponse.new(status: :NOT_SERVING) }

        error = assert_raises(Error::UnambiguousTimeout) { @cluster.wait_until_ready(300) }

        assert_operator service.requests.size, :>, 1
        assert_includes error.to_s, "service_not_available"
        assert_includes error.to_s, "NOT_SERVING"
      end

      def test_times_out_while_unavailable
        service = start_health_server { raise GRPC::Unavailable, "faked by test server" }

        error = assert_raises(Error::UnambiguousTimeout) { @bucket.wait_until_ready(300) }

        assert_operator service.requests.size, :>, 1
        assert_includes error.to_s, "service_not_available"
        assert_includes error.to_s, "faked by test server"
      end

      def test_deadline_exceeded_in_flight_preserves_last_error
        start_health_server do |_req, _call, count|
          if count == 1
            Grpc::Health::V1::HealthCheckResponse.new(status: :NOT_SERVING)
          else
            sleep(0.5)
            Grpc::Health::V1::HealthCheckResponse.new(status: :SERVING)
          end
        end

        error = assert_raises(Error::UnambiguousTimeout) { @cluster.wait_until_ready(150) }

        assert_includes error.to_s, "service_not_available"
        assert_includes error.to_s, "NOT_SERVING"
      end

      def test_non_retryable_grpc_error_fails_immediately
        service = start_health_server { raise GRPC::Unimplemented, "health check unsupported" }

        assert_raises(Error::FeatureNotAvailable) { @cluster.wait_until_ready(5_000) }
        assert_equal 1, service.requests.size
      end

      def test_bare_grpc_errors_without_rich_details_fail_immediately
        [
          [GRPC::PermissionDenied, "denied", Error::PermissionDenied],
          [GRPC::NotFound, "unknown service", Error::CouchbaseError],
          [GRPC::FailedPrecondition, "not ready", Error::CouchbaseError],
        ].each do |grpc_error_class, detail, expected_sdk_error|
          service = start_health_server { raise grpc_error_class, detail }

          error = assert_raises(expected_sdk_error) { @cluster.wait_until_ready(5_000) }

          assert_equal 1, service.requests.size
          assert_includes error.message, detail
          teardown
        end
      end

      def test_timeout_validation_and_zero_timeout
        service = start_health_server { Grpc::Health::V1::HealthCheckResponse.new(status: :SERVING) }

        assert_raises(ArgumentError) { @cluster.wait_until_ready(nil) }
        assert_raises(Error::InvalidArgument) { @cluster.wait_until_ready(-1) }
        assert_raises(Error::UnambiguousTimeout) { @cluster.wait_until_ready(0) }
        assert_empty service.requests
      end

      def test_closed_client_raises_cluster_closed
        start_health_server { Grpc::Health::V1::HealthCheckResponse.new(status: :SERVING) }
        @cluster.disconnect

        assert_raises(Error::ClusterClosed) { @cluster.wait_until_ready(5_000) }
        assert_raises(Error::ClusterClosed) { @bucket.wait_until_ready(5_000) }
      end

      def test_disconnect_ends_pending_wait
        first_call = Queue.new
        start_health_server do |_req, _call, count|
          first_call.push(true) if count == 1
          Grpc::Health::V1::HealthCheckResponse.new(status: :NOT_SERVING)
        end

        waiter = Thread.new do # rubocop:disable ThreadSafety/NewThread
          Thread.current.report_on_exception = false
          @cluster.wait_until_ready(10_000)
        end

        first_call.pop
        @cluster.disconnect

        assert_raises(Error::ClusterClosed) { waiter.value }
      end

      private

      def start_health_server(&)
        service = FakeHealthService.new(&)
        @server = GRPC::RpcServer.new(pool_size: 2)
        port = @server.add_http2_port("127.0.0.1:0", :this_port_is_insecure)
        @server.handle(service)
        @server_thread = Thread.new { @server.run_till_terminated } # rubocop:disable ThreadSafety/NewThread
        @server.wait_till_running

        @client = Client.new(
          host: "127.0.0.1:#{port}",
          credentials: :this_channel_is_insecure,
          channel_args: {},
          call_metadata: {"authorization" => "Basic dXNlcjpwYXNz"},
          timeouts: Timeouts.new,
        )
        @cluster = Cluster.allocate
        @cluster.instance_variable_set(:@client, @client)
        @bucket = Bucket.new(@client, "default")
        service
      end
    end
  end
end
