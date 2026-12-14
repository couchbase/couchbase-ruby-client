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
require "couchbase/protostellar/connect_options"

begin
  require "grpc"
  require "couchbase/protostellar/client"
  require "couchbase/protostellar/generated/kv/v1/kv_services_pb"
  require "couchbase/protostellar/request_generator/kv"
  PROTOSTELLAR_CONNECT_OPTIONS_GRPC_AVAILABLE = true
rescue LoadError
  PROTOSTELLAR_CONNECT_OPTIONS_GRPC_AVAILABLE = false
end

module Couchbase
  module Protostellar
    if PROTOSTELLAR_CONNECT_OPTIONS_GRPC_AVAILABLE
      class LargeValueFakeKvService < Generated::KV::V1::KvService::Service
        def initialize(payload)
          super()
          @payload = payload
        end

        def get(_req, _call)
          Generated::KV::V1::GetResponse.new(cas: 1, content_uncompressed: @payload)
        end
      end
    end

    class ConnectOptionsTest < Minitest::Test
      def test_default_max_receive_message_length
        args = ConnectOptions.new.grpc_channel_args

        assert_equal 25 * 1024 * 1024, args["grpc.max_receive_message_length"]
      end

      def test_channel_receives_payload_larger_than_grpc_default_4_mib
        skip("grpc gem is unavailable on this platform") unless PROTOSTELLAR_CONNECT_OPTIONS_GRPC_AVAILABLE

        begin
          payload = "x" * (5 * 1024 * 1024)
          server = GRPC::RpcServer.new(
            server_args: {
              "grpc.max_send_message_length" => -1,
            },
          )
          port = server.add_http2_port("127.0.0.1:0", :this_port_is_insecure)
          server.handle(LargeValueFakeKvService.new(payload))
          server_thread = Thread.new { server.run_till_terminated } # rubocop:disable ThreadSafety/NewThread
          server.wait_till_running

          client = Client.new(
            host: "127.0.0.1:#{port}",
            credentials: :this_channel_is_insecure,
            channel_args: ConnectOptions.new.grpc_channel_args,
            call_metadata: {},
            timeouts: Timeouts.new,
          )
          request = RequestGenerator::KV.new("default", "_default", "_default")
                                        .get_request("large_key", Couchbase::Options::Get::DEFAULT)
          resp = client.send_request(request)

          assert_equal payload.bytesize, resp.content_uncompressed.bytesize
        ensure
          client&.close
          server&.stop
          server_thread&.join(5)
        end
      end
    end
  end
end
