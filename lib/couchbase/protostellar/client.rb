#  Copyright 2023. Couchbase, Inc.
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

# frozen_string_literal: true

require "grpc/health/v1/health_services_pb"
require "couchbase/utils/time"

require_relative "error_handling"
require_relative "request"

require_relative "generated/kv/v1/kv_services_pb"
require_relative "generated/query/v1/query_services_pb"
require_relative "generated/search/v1/search_services_pb"
require_relative "generated/analytics/v1/analytics_services_pb"
require_relative "generated/view/v1/view_services_pb"
require_relative "generated/admin/collection/v1/collection_services_pb"
require_relative "generated/admin/bucket/v1/bucket_services_pb"
require_relative "generated/admin/query/v1/query_services_pb"
require_relative "generated/admin/search/v1/search_services_pb"

module Couchbase
  module Protostellar
    # @api private
    class Client
      MAX_WAIT_UNTIL_READY_TIMEOUT_MS = 365 * 24 * 60 * 60 * 1000

      # Sent with every request; replaced by Cluster#update_authenticator.
      attr_writer :call_metadata

      def initialize(host:, credentials:, channel_args:, call_metadata:, timeouts:)
        @channel = GRPC::Core::Channel.new(host, channel_args, credentials)
        @call_metadata = call_metadata
        @timeouts = timeouts
        @close_mutex = Mutex.new
        @close_cv = ConditionVariable.new
        @closed = false

        @stubs = {
          kv: Generated::KV::V1::KvService::Stub.new(host, credentials, channel_override: @channel),
          query: Generated::Query::V1::QueryService::Stub.new(host, credentials, channel_override: @channel),
          search: Generated::Search::V1::SearchService::Stub.new(host, credentials, channel_override: @channel),
          analytics: Generated::Analytics::V1::AnalyticsService::Stub.new(host, credentials, channel_override: @channel),
          view: Generated::View::V1::ViewService::Stub.new(host, credentials, channel_override: @channel),
          bucket_admin: Generated::Admin::Bucket::V1::BucketAdminService::Stub.new(host, credentials, channel_override: @channel),
          collection_admin: Generated::Admin::Collection::V1::CollectionAdminService::Stub.new(host, credentials,
                                                                                               channel_override: @channel),
          query_admin: Generated::Admin::Query::V1::QueryAdminService::Stub.new(host, credentials, channel_override: @channel),
          search_admin: Generated::Admin::Search::V1::SearchAdminService::Stub.new(host, credentials, channel_override: @channel),
          health: Grpc::Health::V1::Health::Stub.new(host, credentials, channel_override: @channel),
        }
      end

      def close
        @close_mutex.synchronize do
          return if @closed

          @closed = true
          @close_cv.broadcast
        end
        @channel.close
      end

      def wait_until_ready(timeout, _options = nil)
        timeout_ms = extract_wait_timeout_ms(timeout)
        raise Couchbase::Error::ClusterClosed, "Cluster has been closed already" if closed?

        proto_request = Grpc::Health::V1::HealthCheckRequest.new
        request = Request.new(
          service: :health,
          rpc: :check,
          proto_request: proto_request,
          timeout: timeout_ms,
          idempotent: true,
        )
        raise Couchbase::Error::UnambiguousTimeout.new("wait_until_ready timed out", request.error_context) if timeout_ms.zero?

        deadline_mono = Process.clock_gettime(Process::CLOCK_MONOTONIC) + (timeout_ms / 1000.0)
        loop do
          raise Couchbase::Error::ClusterClosed, "Cluster has been closed already" if closed?

          remaining_secs = deadline_mono - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          if remaining_secs <= 0
            raise Couchbase::Error::UnambiguousTimeout.new(
              request.context[:last_error] || "wait_until_ready timed out",
              request.error_context,
            )
          end

          begin
            # SDK-RFC 77: health check omits service name and credentials.
            resp = @stubs[:health].check(proto_request, deadline: Time.now + remaining_secs, metadata: {})
          rescue GRPC::BadStatus => e
            handle_health_check_grpc_error(e, request, deadline_mono)
          rescue RuntimeError
            raise Couchbase::Error::ClusterClosed, "Cluster has been closed already" if closed?

            raise
          else
            return nil if resp.status == :SERVING

            retry_health_check(request, "couchbase2 server reported serving status #{resp.status}", deadline_mono)
          end
        end
      end

      def send_request(request)
        request.set_timeout_from_defaults(@timeouts)
        loop do
          resp = @stubs[request.service].public_send(request.rpc, request.proto_request, deadline: request.deadline,
                                                                                         metadata: @call_metadata)
          return resp unless resp.respond_to?(:next)

          # Streaming RPC - wrap it in an enumerator that handles any mid-stream errors
          return Enumerator.new do |y|
            loop do
              y << resp.next
            rescue GRPC::BadStatus => e
              request_behaviour = ErrorHandling.handle_grpc_error(e, request)
              raise request_behaviour.error unless request_behaviour.error.nil?

              unless request_behaviour.retry_duration.nil?
                raise Couchbase::Error::RequestCanceled.new("Error encountered mid-stream",
                                                            request.error_context)
              end

              next
            end
          end

        # Simple RPC - just return it
        rescue GRPC::BadStatus => e
          request_behaviour = ErrorHandling.handle_grpc_error(e, request)

          unless request_behaviour.error.nil? ^ request_behaviour.retry_duration.nil?
            raise Couchbase::Error::CouchbaseError, "Either the error or the retry duration can be set"
          end
          raise request_behaviour.error unless request_behaviour.error.nil?

          unless request_behaviour.retry_duration.nil?
            remaining_secs = request.remaining_timeout_secs
            raise ErrorHandling.timeout_error(e.details, request) if remaining_secs && remaining_secs <= 0

            sleep_secs = 0.001 * request_behaviour.retry_duration
            if remaining_secs && sleep_secs >= remaining_secs
              sleep(remaining_secs)
              raise ErrorHandling.timeout_error(e.details, request)
            end

            sleep(sleep_secs)
            next
          end
        end
      end

      private

      def closed?
        @close_mutex.synchronize { @closed }
      end

      def extract_wait_timeout_ms(timeout)
        timeout_ms = Utils::Time.extract_duration(timeout)
        raise ArgumentError, "timeout must be an Integer, but given #{timeout.inspect}" if timeout_ms.nil?

        if timeout_ms.negative? || timeout_ms > MAX_WAIT_UNTIL_READY_TIMEOUT_MS
          raise Couchbase::Error::InvalidArgument,
                "timeout must be between 0 and #{MAX_WAIT_UNTIL_READY_TIMEOUT_MS} milliseconds, but given #{timeout_ms}"
        end

        timeout_ms
      end

      def handle_health_check_grpc_error(grpc_error, request, deadline_mono)
        raise Couchbase::Error::ClusterClosed, "Cluster has been closed already" if closed?

        case grpc_error.code
        when GRPC::Core::StatusCodes::UNAVAILABLE
          retry_health_check(request, grpc_error.details, deadline_mono)
        when GRPC::Core::StatusCodes::DEADLINE_EXCEEDED
          request.context[:server] = grpc_error.details unless request.context.key?(:last_error)
          raise Couchbase::Error::UnambiguousTimeout.new(
            request.context[:last_error] || grpc_error.details,
            request.error_context,
          )
        else
          request_behaviour = ErrorHandling.handle_grpc_error(grpc_error, request)
          raise request_behaviour.error unless request_behaviour.error.nil?

          retry_health_check(request, grpc_error.details, deadline_mono)
        end
      end

      def retry_health_check(request, message, deadline_mono)
        request.context[:last_error] = message
        backoff_ms = Retry::Orchestrator.get_controlled_backoff(request)
        request.add_retry_attempt(Retry::Reason::SERVICE_NOT_AVAILABLE)

        remaining_secs = deadline_mono - Process.clock_gettime(Process::CLOCK_MONOTONIC)
        raise Couchbase::Error::UnambiguousTimeout.new(message, request.error_context) if remaining_secs <= 0

        sleep_secs = [backoff_ms / 1000.0, remaining_secs].min
        @close_mutex.synchronize do
          @close_cv.wait(@close_mutex, sleep_secs) unless @closed
          raise Couchbase::Error::ClusterClosed, "Cluster has been closed already" if @closed
        end
      end
    end
  end
end
