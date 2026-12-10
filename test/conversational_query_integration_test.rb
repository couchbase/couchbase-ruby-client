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

require "net/http"
require "socket"

require_relative "test_helper"

module Couchbase
  class ConversationalQueryIntegrationTest < Minitest::Test
    include TestUtilities

    class RecordingSpan < Tracing::RequestSpan
      attr_reader :name
      attr_reader :parent
      attr_reader :attributes
      attr_reader :children

      def initialize(name, parent: nil)
        super()
        @name = name
        @parent = parent
        @attributes = {}
        @children = []
        @parent.children << self if @parent.is_a?(RecordingSpan)
      end

      def set_attribute(key, value)
        @attributes[key] = value
      end

      attr_writer :status

      def finish(end_timestamp: nil)
        @finished = true
        @end_timestamp = end_timestamp
      end
    end

    class RecordingTracer < Tracing::RequestTracer
      attr_reader :spans

      def initialize
        super
        @spans = []
      end

      def request_span(name, parent: nil, start_timestamp: nil)
        _ = start_timestamp
        span = RecordingSpan.new(name, parent: parent)
        @spans << span
        span
      end
    end

    class MockLLMServer
      attr_reader :port

      def initialize(sql_statement)
        @sql_statement = sql_statement
        @server = TCPServer.new("0.0.0.0", 0)
        @port = @server.addr[1]
        @stopped = false
        @thread = Thread.new { serve_loop } # rubocop:disable ThreadSafety/NewThread
      end

      def base_url_for(host)
        "http://#{host}:#{@port}/"
      end

      def url_for(host)
        "#{base_url_for(host)}v1/chat/completions"
      end

      def stop
        @stopped = true
        @server.close unless @server.closed?
        @thread.join(2)
      end

      private

      def serve_loop
        until @stopped
          socket = begin
            @server.accept
          rescue IOError, Errno::EBADF
            break
          end
          handle_connection(socket)
        end
      end

      def handle_connection(socket)
        headers = +""
        while (line = socket.gets)
          headers << line
          break if line == "\r\n"
        end
        content_length = headers[/^Content-Length:\s*(\d+)/i, 1].to_i
        socket.read(content_length) if content_length.positive?

        body = JSON.generate(
          {
            id: "chatcmpl-ruby-test",
            object: "chat.completion",
            created: 0,
            model: "mock-model",
            choices: [
              {
                index: 0,
                message: {role: "assistant", content: "```sql\n#{@sql_statement}\n```"},
                finish_reason: "stop",
              },
            ],
            usage: {prompt_tokens: 11, completion_tokens: 7, total_tokens: 18},
          },
        )
        socket.write(
          "HTTP/1.1 200 OK\r\n" \
          "Content-Type: application/json\r\n" \
          "Connection: close\r\n" \
          "Content-Length: #{body.bytesize}\r\n\r\n#{body}",
        )
      rescue StandardError
        # Connection closed by peer
      ensure
        socket.close unless socket.closed?
      end
    end

    def setup
      skip("#{name}: CAVES does not support conversational query") if use_caves?
      skip("#{name}: couchbase2 does not support conversational query") if env.protostellar?

      @tracer = RecordingTracer.new
      connect(Options::Cluster.new(tracer: @tracer))
      @bucket = @cluster.bucket(env.bucket)
      @collection = @bucket.default_collection
      @keyspace = ConversationalKeyspace.from_collection(@collection)
    end

    def teardown
      disconnect
    end

    def test_chat_operations_fail_when_cluster_lacks_capability
      skip("#{name}: cluster supports conversationalQuery") if cluster_supports_conversational_query?

      cq = @cluster.conversational_query
      assert_raises(Error::FeatureNotAvailable) { cq.begin_chat([@keyspace]) }

      handle = ConversationalQueryChatHandle.from_json('{"chatId":"missing-cap","owner":null}')
      chat = cq.attach_chat(handle)

      assert_raises(Error::FeatureNotAvailable) { chat.ask("count documents") }
      assert_raises(Error::FeatureNotAvailable) { chat.pause }
      assert_raises(Error::FeatureNotAvailable) { chat.resume }
      assert_raises(Error::FeatureNotAvailable) { chat.end }
    end

    def test_chat_lifecycle_against_cluster
      skip("#{name}: cluster does not advertise conversationalQuery") unless cluster_supports_conversational_query?

      cq = @cluster.conversational_query
      query_metadata_existed = bucket_exists?("QUERY_METADATA")

      @tracer.spans.clear
      chat = cq.begin_chat([@keyspace])

      assert_span_recorded("conversational_query_begin_chat")

      begin
        handle_json = chat.handle.to_json

        refute_nil JSON.parse(handle_json)["owner"]

        reattached = cq.attach_chat(ConversationalQueryChatHandle.from_json(handle_json))

        @tracer.spans.clear
        pause_meta = reattached.pause(Options::ConversationalPause(summarize: false))

        assert_equal :success, pause_meta.status
        assert_nil JSON.parse(reattached.handle.to_json)["owner"]
        assert_span_recorded("conversational_query_pause")

        err = assert_raises(Error::ConversationalChatCurrentlyUnavailable) { reattached.ask("while paused") }

        assert_equal "ask", err.context[:operation] || err.context["operation"]
        assert err.context[:chat_id] || err.context["chat_id"]

        @tracer.spans.clear
        resume_meta = reattached.resume

        assert_equal :success, resume_meta.status
        refute_nil JSON.parse(reattached.handle.to_json)["owner"]
        assert_span_recorded("conversational_query_resume")

        @tracer.spans.clear
        end_meta = reattached.end

        assert_equal :success, end_meta.status
        assert_span_recorded("conversational_query_end")
        chat = nil

        assert_raises(Error::InvalidArgument) { reattached.handle }
        assert_raises(Error::InvalidArgument) { reattached.ask("after end") }
        assert_raises(Error::InvalidArgument) { reattached.pause }
        assert_raises(Error::InvalidArgument) { reattached.resume }
        assert_raises(Error::InvalidArgument) { reattached.end }
      ensure
        begin
          chat&.end
        rescue StandardError
          nil
        end
        drop_bucket_if_present("QUERY_METADATA") unless query_metadata_existed
      end
    end

    def test_one_shot_and_ask_with_mock_llm
      skip("#{name}: cluster does not advertise conversationalQuery") unless cluster_supports_conversational_query?

      sql = "SELECT 42 AS answer"
      external_endpoint = ENV.fetch("TEST_MOCK_LLM_ENDPOINT", nil)
      if external_endpoint
        llm = nil
        endpoint = external_endpoint
        base_url = "#{URI(endpoint).scheme}://#{URI(endpoint).host}:#{URI(endpoint).port}/"
      else
        mock_host = ENV.fetch("TEST_MOCK_LLM_HOST") { local_host_for_cluster }
        llm = MockLLMServer.new(sql)
        base_url = llm.base_url_for(mock_host)
        endpoint = llm.url_for(mock_host)
      end

      doc_id = uniq_id(:cq_sample)
      @collection.upsert(doc_id, {name: "ruby-cq-test"})
      reachable = true

      begin
        with_curl_allowlist(base_url) do
          model = Options::ConversationalModel(
            provider: "openai",
            name: "mock-model",
            endpoint: endpoint,
            moderation: false,
          )
          credential = ConversationalModelCredential.api_key("test-api-key")
          cq = @cluster.conversational_query
          unless wait_for_mock_llm(cq, model, credential)
            raise "Mock LLM endpoint #{endpoint} is not reachable by the cluster" if external_endpoint

            reachable = false
            next
          end

          # One-shot executed query
          @tracer.spans.clear
          res = cq.query(
            "return 42",
            [@keyspace],
            Options::ConversationalQuery(model: model, credential: credential, metrics: true),
          )

          assert_equal sql, res.generated_statement
          assert_equal [{"answer" => 42}], res.rows.to_a
          assert res.meta_data.generated_statement_executed
          assert res.meta_data.request_tokens
          assert_predicate res.meta_data.natural_language_processing_time, :positive?
          assert_span_recorded("conversational_query")

          # One-shot with execute: false
          no_exec = cq.query(
            "return 42",
            [@keyspace],
            Options::ConversationalQuery(model: model, credential: credential, execute: false, metrics: true),
          )

          assert_equal sql, no_exec.generated_statement
          assert_empty no_exec.rows.to_a
          refute no_exec.meta_data.generated_statement_executed

          # Chat ask with model and credential
          chat = cq.begin_chat([@keyspace], Options::ConversationalBeginChat(model: model, credential: credential))
          begin
            @tracer.spans.clear
            ask_res = chat.ask("return 42", Options::ConversationalAsk(metrics: true))

            assert_equal sql, ask_res.generated_statement
            assert_equal [{"answer" => 42}], ask_res.rows.to_a
            assert ask_res.meta_data.generated_statement_executed
            assert ask_res.meta_data.request_tokens
            assert_span_recorded("conversational_query_ask")
          ensure
            begin
              chat&.end
            rescue StandardError
              nil
            end
          end
        end
      ensure
        begin
          @collection.remove(doc_id)
        rescue Error::DocumentNotFound
          nil
        end
        llm&.stop
      end

      skip("#{name}: cluster cannot reach local mock LLM at #{endpoint}") unless reachable
    end

    private

    def assert_span_recorded(expected_name)
      op_span = @tracer.spans.find { |s| s.name == expected_name }

      refute_nil op_span, "expected span #{expected_name}, got #{@tracer.spans.map(&:name)}"
      assert(op_span.children.any? { |c| c.name == Observability::STEP_DISPATCH_TO_SERVER },
             "expected dispatch_to_server child span under #{expected_name}")
      @tracer.spans.each do |span|
        assert_nil span.attributes[Observability::ATTR_QUERY_STATEMENT], "unexpected db.query.text on #{span.name}"
        assert_nil span.attributes["db.statement"], "unexpected db.statement on #{span.name}"
      end
    end

    def local_host_for_cluster
      uri = URI(env.management_endpoint)
      TCPSocket.open(uri.hostname, uri.port) { |s| s.local_address.ip_address }
    rescue StandardError
      "127.0.0.1"
    end

    def wait_for_mock_llm(conversational_query, model, credential)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 20
      needed = 2 * query_node_count
      loop do
        needed.times do
          conversational_query.query(
            "warm up",
            [@keyspace],
            Options::ConversationalQuery(model: model, credential: credential, timeout: 5_000),
          )
        end
        return true
      rescue Error::Timeout, Error::InternalServerFailure => e
        if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
          return false if endpoint_unreachable_error?(e)

          raise
        end

        sleep(0.5)
      end
    end

    def endpoint_unreachable_error?(error)
      return true if error.is_a?(Error::Timeout)

      error.message.match?(/dial tcp|connection refused|no route to host|i\/o timeout/i)
    end

    def bucket_exists?(bucket_name)
      @cluster.buckets.get_bucket(bucket_name)
      true
    rescue Error::BucketNotFound
      false
    end

    def drop_bucket_if_present(bucket_name)
      @cluster.buckets.drop_bucket(bucket_name)
    rescue Error::BucketNotFound
      nil
    end

    def node_services_info
      uri = URI("#{env.management_endpoint}/pools/default/nodeServices")
      req = Net::HTTP::Get.new(uri)
      req.basic_auth(env.username, env.password)
      resp = Net::HTTP.start(uri.hostname, uri.port, use_ssl: uri.scheme == "https") { |http| http.request(req) }
      return nil unless resp.is_a?(Net::HTTPSuccess)

      JSON.parse(resp.body)
    rescue StandardError
      nil
    end

    def query_node_count
      nodes = node_services_info&.fetch("nodesExt", nil)
      return 1 unless nodes.is_a?(Array)

      count = nodes.count { |node| node.dig("services", "n1ql") || node.dig("services", "n1qlSSL") }
      count.positive? ? count : 1
    end

    def cluster_supports_conversational_query?
      caps = node_services_info&.dig("clusterCapabilities", "n1ql")
      caps.is_a?(Array) && caps.include?("conversationalQuery")
    end

    def with_curl_allowlist(url)
      uri = URI("#{env.management_endpoint}/settings/querySettings/curlWhitelist")
      get_req = Net::HTTP::Get.new(uri)
      get_req.basic_auth(env.username, env.password)
      resp = Net::HTTP.start(uri.hostname, uri.port, use_ssl: uri.scheme == "https") { |http| http.request(get_req) }
      raise "failed to read curlWhitelist: HTTP #{resp.code} #{resp.body}" unless resp.is_a?(Net::HTTPSuccess)

      original = JSON.parse(resp.body)
      updated = original.dup
      updated["allowed_urls"] = (Array(original["allowed_urls"]) + [url]).uniq

      post_allowlist(uri, updated)
      yield
    ensure
      post_allowlist(uri, original) if original
    end

    def post_allowlist(uri, payload)
      req = Net::HTTP::Post.new(uri)
      req.basic_auth(env.username, env.password)
      req["Content-Type"] = "application/json"
      req.body = JSON.generate(payload)
      resp = Net::HTTP.start(uri.hostname, uri.port, use_ssl: uri.scheme == "https") { |http| http.request(req) }
      raise "failed to update curlWhitelist: HTTP #{resp.code} #{resp.body}" unless resp.is_a?(Net::HTTPSuccess)

      resp
    end
  end
end
