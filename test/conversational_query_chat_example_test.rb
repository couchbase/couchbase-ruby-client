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

require "json"
require "net/http"
require "open3"
require "rbconfig"
require "socket"
require "stringio"
require "tmpdir"

require_relative "test_helper"
require_relative "../examples/conversational_query_chat/chat"

module Couchbase
  class ConversationalQueryChatExampleUnitTest < Minitest::Test
    SCRIPT_PATH = File.expand_path("../examples/conversational_query_chat/chat.rb", __dir__)

    class FakeChat
      attr_reader :calls

      def initialize(chat_id, owner, resume_error: nil, resume_owner: "node-2", end_error: nil)
        @chat_id = chat_id
        @owner = owner
        @resume_error = resume_error
        @resume_owner = resume_owner
        @end_error = end_error
        @calls = []
      end

      def handle
        ConversationalQueryChatHandle.from_json(JSON.generate({"chatId" => @chat_id, "owner" => @owner}))
      end

      def ask(prompt, options)
        @calls << [:ask, prompt, options]
        raise Error::ConversationalChatCurrentlyUnavailable, "chat paused on server" if prompt == "trigger_unavailable"
        raise Interrupt if prompt == "trigger_interrupt"

        build_result("SELECT city, COUNT(*) AS cnt FROM hotel GROUP BY city", options.execute != false)
      end

      def pause(options)
        @calls << [:pause, options]
        @owner = nil
        ConversationalMetaData.new { |m| m.status = :success }
      end

      def resume(options)
        @calls << [:resume, options]
        @owner = @resume_owner unless @resume_owner == :keep
        raise @resume_error if @resume_error

        ConversationalMetaData.new { |m| m.status = :success }
      end

      def end(options)
        @calls << [:end, options]
        raise @end_error if @end_error

        ConversationalMetaData.new { |m| m.status = :success }
      end

      private

      def build_result(sql, executed)
        ConversationalQueryResponseConverter.build_result(
          {
            generated_statement: sql,
            rows: executed ? ['{"city":"Paris","cnt":64}', '{"city":"London","cnt":67}', '{"city":"SF","cnt":132}'] : [],
            meta: {
              status: :success,
              request_id: "req-42",
              metrics: {elapsed_time: 25_000_000, execution_time: 12_500_000, result_count: executed ? 3 : 0},
              warnings: [{code: 5001, message: "sample warning"}],
              request_tokens: {prompt_tokens: 100, completion_tokens: 40, total_tokens: 140},
              chat_tokens: {prompt_tokens: 200, completion_tokens: 80, total_tokens: 280},
              natural_language_processing_time: 1_250_000_000,
              generated_statement_executed: executed,
            },
          },
          :json,
        )
      end
    end

    class FakeConversationalQuery
      attr_reader :chats
      attr_reader :one_shots

      def initialize(resume_error: nil, resume_owner: "node-2", end_error: nil)
        @chats = []
        @one_shots = []
        @resume_error = resume_error
        @resume_owner = resume_owner
        @end_error = end_error
      end

      def begin_chat(keyspaces, options)
        chat = FakeChat.new(
          "chat-#{@chats.size + 1}",
          "node-1",
          resume_error: @resume_error,
          resume_owner: @resume_owner,
          end_error: @end_error,
        )
        @chats << [:begin, keyspaces, options, chat]
        chat
      end

      def attach_chat(handle, options)
        parsed = JSON.parse(handle.to_json)
        chat = FakeChat.new(
          parsed["chatId"],
          parsed["owner"],
          resume_error: @resume_error,
          resume_owner: @resume_owner,
          end_error: @end_error,
        )
        @chats << [:attach, handle, options, chat]
        chat
      end

      def query(prompt, keyspaces, options)
        @one_shots << [prompt, keyspaces, options]
        FakeChat.new("oneshot", nil).ask(prompt, options)
      end
    end

    FakeCluster = Struct.new(:conversational_query)

    def clean_cb_env(overrides = {})
      ENV.keys.grep(/\ACB_/).to_h { |key| [key, nil] }.merge(overrides)
    end

    def test_help_flag_runs_cleanly_under_warnings
      stdout, stderr, status = Open3.capture3(clean_cb_env, RbConfig.ruby, "-w", SCRIPT_PATH, "--help")

      assert_predicate status, :success?, "expected --help to succeed, stderr: #{stderr}"
      assert_includes stdout, "Interactive IRB-style CLI chat"
      assert_includes stdout, "--handle-file"
      refute_includes stderr, "warning:"
    end

    def test_cli_exits_with_code_2_on_invalid_or_unexpected_arguments
      _, stderr, status = Open3.capture3(clean_cb_env, RbConfig.ruby, "-w", SCRIPT_PATH, "stray-arg")

      assert_equal 2, status.exitstatus
      assert_includes stderr, "Unexpected arguments: stray-arg"
      refute_includes stderr, "warning:"

      _, bad_flag_err, bad_flag_status = Open3.capture3(
        clean_cb_env,
        RbConfig.ruby,
        "-w",
        SCRIPT_PATH,
        "--api-key",
        "k",
        "--credential-name",
        "c",
      )

      assert_equal 2, bad_flag_status.exitstatus
      assert_includes bad_flag_err, "Specify only one credential method"

      [
        "Administrator:topsecret@localhost",
        "couchbase://user:topsecret@localhost",
        "couchbase://user:p/topsecret@localhost",
        "couchbase://user:topsecret@host1:11210,host2:11210",
      ].each do |connstr|
        _, url_err, url_status = Open3.capture3(clean_cb_env("CB_CONNECTION_STRING" => connstr), RbConfig.ruby, "-w", SCRIPT_PATH)

        assert_equal 2, url_status.exitstatus, "expected exit 2 for #{connstr}"
        assert_includes url_err, "must not embed credentials"
        refute_includes url_err, "topsecret"
      end
    end

    def test_option_parsing_flags_env_and_validation
      env = {
        "CB_CONNECTION_STRING" => "couchbase://env-host",
        "CB_KEYSPACES" => "travel-sample.inventory.hotel, default",
        "CB_LLM_PROVIDER" => "openai",
        "CB_LLM_MODEL" => "gpt-4o-mini",
        "CB_LLM_MODERATION" => "false",
        "CB_EXECUTE" => "false",
        "CB_OUTPUT" => "fts_sqlpp",
        "CB_MAX_ROWS" => "all",
      }
      argv = ["-c", "couchbase://cli-host", "--api-key", "sk-test", "--timeout", "15000"]
      argv_snapshot = argv.dup
      cfg = ConversationalQueryChatDemo::OptionParsing.parse(argv, env)

      assert_equal argv_snapshot, argv
      assert_equal "couchbase://cli-host", cfg.connection_string
      assert_equal ["travel-sample.inventory.hotel", "default"], cfg.keyspace_specs
      assert_equal "openai", cfg.provider
      assert_equal "gpt-4o-mini", cfg.model_name
      refute cfg.moderation
      refute cfg.execute
      assert_equal :fts_sqlpp, cfg.output
      assert_nil cfg.max_rows
      assert_equal 15_000, cfg.timeout

      assert_equal %w[default _default _default],
                   ConversationalQueryChatDemo::OptionParsing.parse_keyspace_tuple("default")
      assert_equal %w[b s c],
                   ConversationalQueryChatDemo::OptionParsing.parse_keyspace_tuple("b.s.c")

      assert_raises(ConversationalQueryChatDemo::CLIError) do
        ConversationalQueryChatDemo::OptionParsing.parse(["-k", "only.two"], {})
      end
      assert_raises(ConversationalQueryChatDemo::CLIError) do
        ConversationalQueryChatDemo::OptionParsing.parse(["--api-key", "k", "--credential-name", "c"], {})
      end
      assert_raises(ConversationalQueryChatDemo::CLIError) do
        ConversationalQueryChatDemo::OptionParsing.parse(["--capella-email", "u@example.com"], {})
      end
      assert_raises(ConversationalQueryChatDemo::CLIError) do
        ConversationalQueryChatDemo::OptionParsing.parse(["--timeout", "0"], {})
      end
      assert_raises(ConversationalQueryChatDemo::CLIError) do
        ConversationalQueryChatDemo::OptionParsing.parse(["--max-rows", "bogus"], {})
      end
      assert_raises(ConversationalQueryChatDemo::CLIError) do
        ConversationalQueryChatDemo::OptionParsing.parse(["unexpected"], {})
      end

      empty_env_cfg = ConversationalQueryChatDemo::OptionParsing.parse([], {"CB_EXECUTE" => "", "CB_MAX_ROWS" => ""})

      assert empty_env_cfg.execute
      assert_equal ConversationalQueryChatDemo::DEFAULT_MAX_ROWS, empty_env_cfg.max_rows

      query_param_cfg = ConversationalQueryChatDemo::OptionParsing.parse(["-c", "couchbase://localhost?x=a@b"], {})

      assert_equal "couchbase://localhost?x=a@b", query_param_cfg.connection_string
    end

    def test_formatting_and_config_redaction
      assert_equal "12.5ms", ConversationalQueryChatDemo::Formatting.format_duration_ns(12_500_000)
      assert_equal "1.25s", ConversationalQueryChatDemo::Formatting.format_duration_ns(1_250_000_000)

      usage = ConversationalTokenUsage.new(prompt_tokens: 10, completion_tokens: 5, total_tokens: 15)

      assert_equal "in=10/out=5/total=15", ConversationalQueryChatDemo::Formatting.format_tokens(usage)

      cfg = ConversationalQueryChatDemo::Config.new(
        connection_string: "couchbase://localhost",
        username: "Administrator",
        password: "cluster-secret-password",
        api_key: "sk-secret-key",
        capella_password: "capella-secret-password",
        endpoint: "https://user:ep-secret@llm.invalid/v1",
      )
      %w[cluster-secret-password sk-secret-key capella-secret-password ep-secret].each do |secret|
        refute_includes cfg.inspect, secret
        refute_includes cfg.to_s, secret
      end
    end

    def test_repl_session_commands_redaction_and_handle_persistence
      Dir.mktmpdir do |dir|
        handle_path = File.join(dir, "chat-handle.json")
        cq = FakeConversationalQuery.new
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse(
          [
            "--provider", "openai",
            "-m", "gpt-4o-mini",
            "--api-key", "sk-super-secret",
            "--endpoint", "https://user:epsecret@llm.invalid/v1/chat/completions",
            "--handle-file", handle_path,
            "--max-rows", "2"
          ],
          {},
        )

        input1 = StringIO.new(<<~COMMANDS)
          /help
          Top cities by hotel count
          /sql
          /meta
          /execute off
          List hotels in Paris
          /execute on
          /hint prefer LIMIT 5
          /output fts_sqlpp
          /rows all
          /once count all hotels
          trigger_unavailable
          /resume
          /pause summarize
          /exit
        COMMANDS
        output1 = StringIO.new

        ConversationalQueryChatDemo::Session.new(cfg, cluster: cluster, input: input1, output: output1, use_reline: false).run
        transcript1 = output1.string

        refute_includes transcript1, "sk-super-secret"
        refute_includes transcript1, "epsecret"
        assert_includes transcript1, "showing 2 of 3 rows"
        assert_includes transcript1, "(statement not executed)"
        assert_includes transcript1, "nlp=1.25s"
        assert_includes transcript1, "exec=12.5ms"
        assert_includes transcript1, "tokens=140 (chat=280)"
        assert_includes transcript1, "Warning 5001: sample warning"
        assert_includes transcript1, "Chat remains paused on the server."
        assert_path_exists handle_path
        assert_equal({"chatId" => "chat-1", "owner" => nil}, JSON.parse(File.read(handle_path)))
        assert_equal 1, cq.one_shots.size

        input2 = StringIO.new("Follow-up question\n/new\n/sql\n/handle\n/exit\n")
        output2 = StringIO.new
        ConversationalQueryChatDemo::Session.new(cfg, cluster: cluster, input: input2, output: output2, use_reline: false).run
        transcript2 = output2.string

        assert_includes transcript2, "Ruby SDK #{Couchbase::VERSION[:sdk]}"
        assert_includes transcript2, "Resumed paused chat chat-1"
        assert_includes transcript2, "Started new chat chat-3"
        assert_includes transcript2, "(no generated statement yet)"
        assert_includes transcript2, "Ended chat."
        refute_path_exists handle_path
      end
    end

    def test_startup_resume_timeout_persists_assigned_owner
      Dir.mktmpdir do |dir|
        handle_path = File.join(dir, "paused-handle.json")
        File.write(handle_path, '{"chatId":"chat-paused","owner":null}')
        cq = FakeConversationalQuery.new(resume_error: Error::Timeout.new("resume timed out"))
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse(["--handle-file", handle_path], {})

        assert_raises(Error::Timeout) do
          ConversationalQueryChatDemo::Session.new(
            cfg,
            cluster: cluster,
            input: StringIO.new,
            output: StringIO.new,
            use_reline: false,
          ).run
        end

        assert_equal({"chatId" => "chat-paused", "owner" => "node-2"}, JSON.parse(File.read(handle_path)))
      end
    end

    def test_interactive_resume_timeout_after_owner_assignment_marks_chat_live
      Dir.mktmpdir do |dir|
        handle_path = File.join(dir, "resume-handle.json")
        cq = FakeConversationalQuery.new(resume_error: Error::Timeout.new("resume timed out"))
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse(["--handle-file", handle_path], {})
        output = StringIO.new

        ConversationalQueryChatDemo::Session.new(
          cfg,
          cluster: cluster,
          input: StringIO.new("/pause\n/resume\nTop cities\n/exit\n"),
          output: output,
          use_reline: false,
        ).run

        assert_includes output.string, "Error (Couchbase::Error::Timeout): resume timed out"
        assert_includes output.string, "SELECT city, COUNT(*) AS cnt FROM hotel GROUP BY city"
        assert_includes output.string, "Ended chat."
      end
    end

    def test_failed_resume_keeps_session_paused_and_allows_new_chat
      [nil, :keep].each do |resume_owner|
        cq = FakeConversationalQuery.new(
          resume_error: Error::InternalServerFailure.new("resume failed"),
          resume_owner: resume_owner,
        )
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse([], {})
        output = StringIO.new

        ConversationalQueryChatDemo::Session.new(
          cfg,
          cluster: cluster,
          input: StringIO.new("trigger_unavailable\n/resume\n/help\n/new\n/exit\n"),
          output: output,
          use_reline: false,
        ).run

        first_chat = cq.chats[0][3]

        assert_includes output.string, "state=paused"
        assert_equal(2, cq.chats.count { |entry| entry[0] == :begin })
        refute(first_chat.calls.any? { |call| call[0] == :end })
      end
    end

    def test_new_command_aborts_when_ending_current_chat_fails
      Dir.mktmpdir do |dir|
        handle_path = File.join(dir, "live-handle.json")
        cq = FakeConversationalQuery.new(end_error: Error::Timeout.new("end timed out"))
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse(["--handle-file", handle_path], {})
        output = StringIO.new

        ConversationalQueryChatDemo::Session.new(
          cfg,
          cluster: cluster,
          input: StringIO.new("/new\n/exit\n"),
          output: output,
          use_reline: false,
        ).run

        assert_equal(1, cq.chats.count { |entry| entry[0] == :begin })
        assert_includes output.string, "Error (Couchbase::Error::Timeout): end timed out"
        assert_equal({"chatId" => "chat-1", "owner" => "node-1"}, JSON.parse(File.read(handle_path)))
      end
    end

    def test_interrupt_during_turn_preserves_chat_and_handle_file
      Dir.mktmpdir do |dir|
        handle_path = File.join(dir, "interrupt-handle.json")
        cq = FakeConversationalQuery.new
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse(["--handle-file", handle_path], {})
        output = StringIO.new

        ConversationalQueryChatDemo::Session.new(
          cfg,
          cluster: cluster,
          input: StringIO.new("trigger_interrupt\nTop cities\n/pause\n/exit\n"),
          output: output,
          use_reline: false,
        ).run

        first_chat = cq.chats[0][3]

        assert_includes output.string, "Interrupted. Chat is still live."
        assert_includes output.string, "SELECT city, COUNT(*) AS cnt FROM hotel GROUP BY city"
        refute(first_chat.calls.any? { |call| call[0] == :end })
        assert_path_exists handle_path
        assert_equal 0o600, File.stat(handle_path).mode & 0o777 unless Gem.win_platform?
      end
    end

    def test_resume_on_already_live_chat_is_noop
      cq = FakeConversationalQuery.new(resume_error: Error::InternalServerFailure.new("already active"), resume_owner: :keep)
      cluster = FakeCluster.new(cq)
      cfg = ConversationalQueryChatDemo::OptionParsing.parse([], {})
      output = StringIO.new

      ConversationalQueryChatDemo::Session.new(
        cfg,
        cluster: cluster,
        input: StringIO.new("/resume\nTop cities\n/exit\n"),
        output: output,
        use_reline: false,
      ).run

      first_chat = cq.chats[0][3]

      assert_includes output.string, "Chat is already live."
      assert_includes output.string, "SELECT city, COUNT(*) AS cnt FROM hotel GROUP BY city"
      assert_includes output.string, "Ended chat."
      refute(first_chat.calls.any? { |call| call[0] == :resume })
    end

    def test_corrupt_handle_file_raises_invalid_argument
      Dir.mktmpdir do |dir|
        handle_path = File.join(dir, "corrupt-handle.json")
        File.write(handle_path, "{not-valid-json")
        cq = FakeConversationalQuery.new
        cluster = FakeCluster.new(cq)
        cfg = ConversationalQueryChatDemo::OptionParsing.parse(["--handle-file", handle_path], {})

        assert_raises(Error::InvalidArgument) do
          ConversationalQueryChatDemo::Session.new(
            cfg,
            cluster: cluster,
            input: StringIO.new,
            output: StringIO.new,
            use_reline: false,
          ).run
        end
      end
    end
  end

  class ConversationalQueryChatExampleIntegrationTest < Minitest::Test
    include TestUtilities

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
            id: "chatcmpl-ruby-example-test",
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

      connect
      @bucket = @cluster.bucket(env.bucket)
      @collection = @bucket.default_collection
      @keyspace = ConversationalKeyspace.from_collection(@collection)
    end

    def teardown
      disconnect
    end

    def test_chat_example_end_to_end_with_mock_llm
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

      doc_id = uniq_id(:cq_example)
      @collection.upsert(doc_id, {name: "ruby-cq-example"})
      query_metadata_existed = bucket_exists?("QUERY_METADATA")
      reachable = true

      begin
        with_curl_allowlist(base_url) do
          model = Options::ConversationalModel(
            provider: "openai",
            name: "mock-model",
            endpoint: endpoint,
            moderation: false,
          )
          credential = ConversationalModelCredential.api_key("mock-example-secret-key")
          unless wait_for_mock_llm(@cluster.conversational_query, model, credential)
            raise "Mock LLM endpoint #{endpoint} is not reachable by the cluster" if external_endpoint

            reachable = false
            next
          end

          Dir.mktmpdir do |dir|
            handle_path = File.join(dir, "handle.json")
            config = ConversationalQueryChatDemo::OptionParsing.parse(
              [
                "-c", env.connection_string,
                "-u", env.username,
                "-p", env.password,
                "-k", "#{@keyspace.bucket_name}.#{@keyspace.scope_name}.#{@keyspace.collection_name}",
                "--provider", "openai",
                "-m", "mock-model",
                "--endpoint", endpoint,
                "--no-moderation",
                "--api-key", "mock-example-secret-key",
                "--handle-file", handle_path
              ],
              {},
            )

            input1 = StringIO.new(<<~COMMANDS)
              return 42
              /sql
              /meta
              /execute off
              return 42 without running
              /execute on
              /once return 42
              /pause
              /exit
            COMMANDS
            output1 = StringIO.new
            ConversationalQueryChatDemo::Session.new(config, cluster: @cluster, input: input1, output: output1, use_reline: false).run
            transcript1 = output1.string

            refute_includes transcript1, "mock-example-secret-key"
            assert_includes transcript1, sql
            assert_includes transcript1, '{"answer":42}'
            assert_includes transcript1, "(statement not executed)"
            assert_includes transcript1, "Chat paused."
            assert_includes transcript1, "Chat remains paused on the server."
            assert_path_exists handle_path
            assert_nil JSON.parse(File.read(handle_path))["owner"]

            input2 = StringIO.new("return 42 again\n/exit\n")
            output2 = StringIO.new
            ConversationalQueryChatDemo::Session.new(config, cluster: @cluster, input: input2, output: output2, use_reline: false).run
            transcript2 = output2.string

            assert_includes transcript2, "Resumed paused chat"
            assert_includes transcript2, '{"answer":42}'
            assert_includes transcript2, "Ended chat."
            refute_path_exists handle_path
          end
        end
      ensure
        begin
          @collection.remove(doc_id)
        rescue Error::DocumentNotFound
          nil
        end
        drop_bucket_if_present("QUERY_METADATA") unless query_metadata_existed
        llm&.stop
      end

      skip("#{name}: cluster cannot reach local mock LLM at #{endpoint}") unless reachable
    end

    private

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
