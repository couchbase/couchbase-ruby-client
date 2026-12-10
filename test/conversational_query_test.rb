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

require "open3"
require "rbconfig"

require_relative "test_helper"

module Couchbase
  class ConversationalQueryUnitTest < Minitest::Test
    def test_error_class_hierarchy
      assert_equal Error::CouchbaseError, Error::ConversationalChatCurrentlyUnavailable.superclass
    end

    def test_keyspace_construction_and_equality
      ks1 = ConversationalKeyspace.new("travel-sample", "inventory", "hotel")
      ks2 = ConversationalKeyspace.new("travel-sample", "inventory", "hotel")
      ks3 = ConversationalKeyspace.new("travel-sample", "inventory", "airline")

      assert_equal "travel-sample", ks1.bucket_name
      assert_equal "inventory", ks1.scope_name
      assert_equal "hotel", ks1.collection_name
      assert_equal ks1, ks2
      assert_equal ks1.hash, ks2.hash
      refute_equal ks1, ks3

      fake_collection = Struct.new(:bucket_name, :scope_name, :name).new("tenant.eu", "_default", "_default")
      from_col = ConversationalKeyspace.from_collection(fake_collection)

      assert_equal "tenant.eu", from_col.bucket_name
      assert_equal "_default", from_col.scope_name
      assert_equal "_default", from_col.collection_name
    end

    def test_keyspace_rejects_invalid_arguments
      assert_raises(Error::InvalidArgument) { ConversationalKeyspace.new(123, "s", "c") }
      assert_raises(Error::InvalidArgument) { ConversationalKeyspace.new("b", nil, "c") }
      assert_raises(Error::InvalidArgument) { ConversationalKeyspace.new("b", "s", :c) }
      assert_raises(Error::InvalidArgument) { ConversationalKeyspace.from_collection("not-a-collection") }
    end

    def test_model_credential_redaction
      secret = "super_secret_credential_value"

      capella = ConversationalModelCredential.capella("user@example.com", secret, "org-1")

      refute_includes capella.to_s, secret
      refute_includes capella.inspect, secret
      assert_includes capella.inspect, "user@example.com"

      api = ConversationalModelCredential.api_key(secret)

      refute_includes api.to_s, secret
      refute_includes api.inspect, secret

      store = ConversationalModelCredential.credential_store("my-store-cred")

      assert_includes store.inspect, "my-store-cred"
    end

    def test_model_credential_rejects_non_strings
      assert_raises(Error::InvalidArgument) { ConversationalModelCredential.capella("e", nil, "o") }
      assert_raises(Error::InvalidArgument) { ConversationalModelCredential.credential_store(42) }
      assert_raises(Error::InvalidArgument) { ConversationalModelCredential.api_key(:key) }
    end

    def test_model_options_redaction_and_raw
      secret = "secret_raw_model_value"
      endpoint_user_secret = "endpoint_user_secret"
      endpoint_query_secret = "endpoint_query_secret"
      endpoint = "https://user:#{endpoint_user_secret}@example.invalid/v1?api_key=#{endpoint_query_secret}"
      model = Options::ConversationalModel(
        provider: "openai",
        name: "gpt-4",
        endpoint: endpoint,
        output_token_limit: 256,
        moderation: false,
        raw: {"custom_secret" => secret},
      )
      model.raw("extra", {"nested" => secret})

      [secret, endpoint_user_secret, endpoint_query_secret, "example.invalid"].each do |leaked|
        refute_includes model.to_s, leaked
        refute_includes model.inspect, leaked
      end
      assert_includes model.inspect, "endpoint=<redacted>"
      assert_includes model.inspect, "custom_secret"

      unset_model = Options::ConversationalModel(provider: "openai")

      assert_includes unset_model.inspect, "endpoint=nil"

      query_opts = Options::ConversationalQuery(model: model, credential: ConversationalModelCredential.api_key(secret))

      [secret, endpoint_user_secret, endpoint_query_secret].each do |leaked|
        refute_includes query_opts.inspect, leaked
        refute_includes query_opts.to_s, leaked
      end

      begin_opts = Options::ConversationalBeginChat(model: model, credential: ConversationalModelCredential.capella("u", secret, "o"))

      [secret, endpoint_user_secret, endpoint_query_secret].each do |leaked|
        refute_includes begin_opts.inspect, leaked
        refute_includes begin_opts.to_s, leaked
      end

      attach_opts = Options::ConversationalAttachChat(model: model, credential: ConversationalModelCredential.api_key(secret))

      [secret, endpoint_user_secret, endpoint_query_secret].each do |leaked|
        refute_includes attach_opts.inspect, leaked
        refute_includes attach_opts.to_s, leaked
      end
    end

    def test_direct_require_without_full_sdk
      lib_dir = File.expand_path("../lib", __dir__)
      %w[couchbase/conversational_query_options couchbase/conversational_query].each do |feature|
        stdout, stderr, status = Open3.capture3(
          RbConfig.ruby,
          "-w",
          "-I#{lib_dir}",
          "-r#{feature}",
          "-e",
          "puts Couchbase::Options::ConversationalQuery.new.class",
        )

        assert_predicate status, :success?, "direct require of #{feature} failed: #{stderr}"
        assert_equal "Couchbase::Options::ConversationalQuery\n", stdout
        refute_includes stderr, "circular require", "unexpected circular require warning for #{feature}: #{stderr}"
      end
    end

    def test_options_builders_and_consistency_mutual_exclusion
      state = MutationState.new
      opts = Options::ConversationalQuery(scan_consistency: :request_plus, metrics: true, output: :js_udf, use_knowledge: true)

      assert_equal :request_plus, opts.scan_consistency
      assert opts.metrics
      assert_equal :js_udf, opts.output
      assert opts.use_knowledge

      opts.consistent_with(state)

      assert_nil opts.scan_consistency
      assert_equal state, opts.mutation_state

      opts.scan_consistency = :not_bounded

      assert_equal :not_bounded, opts.scan_consistency
      assert_nil opts.mutation_state

      opts.raw(:temperature, 0.5)

      assert_equal "0.5", opts.raw_parameters["temperature"]

      ask_opts = Options::ConversationalAsk(hint: "be brief", execute: false, output: :fts_sqlpp, profile: :timings)

      assert_equal "be brief", ask_opts.hint
      refute ask_opts.execute
      assert_equal :fts_sqlpp, ask_opts.output
      assert_equal :timings, ask_opts.profile

      begin_opts = Options::ConversationalBeginChat(inactivity_timeout: 1_001, use_knowledge: true, timeout: 5_000)

      assert_equal 1_001, begin_opts.to_backend[:inactivity_timeout]
      assert_equal 5_000, begin_opts.to_backend[:timeout]

      pause_opts = Options::ConversationalPause(summarize: false, timeout: 2_000)

      refute pause_opts.to_backend[:summarize]
      assert_equal 2_000, pause_opts.to_backend[:timeout]

      resume_opts = Options::ConversationalResume(timeout: 3_000)

      assert_equal 3_000, resume_opts.to_backend[:timeout]

      end_opts = Options::ConversationalEnd(timeout: 4_000)

      assert_equal 4_000, end_opts.to_backend[:timeout]
    end

    def test_chat_handle_json_roundtrip_and_validation
      handle = ConversationalQueryChatHandle.from_json('{"chatId":"chat-123","owner":"node-uuid-1","unrecognized":true}')
      parsed = JSON.parse(handle.to_json)

      assert_equal({"chatId" => "chat-123", "owner" => "node-uuid-1"}, parsed)

      paused = ConversationalQueryChatHandle.from_json('{"chatId":"chat-456","owner":null}')
      parsed_paused = JSON.parse(paused.to_json)

      assert_equal({"chatId" => "chat-456", "owner" => nil}, parsed_paused)

      assert_equal handle, ConversationalQueryChatHandle.from_json('{"chatId":"chat-123","owner":"node-uuid-1"}')
      refute_equal handle, paused

      invalid_inputs = [
        "not json",
        "{}",
        '{"owner":"node-uuid-1"}',
        '{"chatId":"chat-123"}',
        '{"chatId":"chat-123","owner":1}',
        '{"chatId":123,"owner":null}',
        "[]",
      ]

      invalid_inputs.each do |bad|
        assert_raises(Error::InvalidArgument, "expected InvalidArgument for #{bad}") do
          ConversationalQueryChatHandle.from_json(bad)
        end
      end

      assert_raises(Error::InvalidArgument) { ConversationalQueryChatHandle.from_json(nil) }
    end

    def test_attach_chat_local_validation_and_snapshot_isolation
      backend = Backend.new
      cq = ConversationalQuery.new(backend, Observability::Wrapper.new)
      handle = ConversationalQueryChatHandle.from_json('{"chatId":"chat-1","owner":"node-1"}')

      chat = cq.attach_chat(handle)

      assert_equal handle, chat.handle
      assert_equal "#<Couchbase::ConversationalQueryChat>", chat.inspect

      assert_raises(Error::InvalidArgument) { cq.attach_chat("not-a-handle") }

      empty_id = ConversationalQueryChatHandle.from_json('{"chatId":"","owner":null}')
      assert_raises(Error::InvalidArgument) { cq.attach_chat(empty_id) }

      # Forbidden raw model keys
      %w[cred_id api_key].each do |forbidden|
        model = Options::ConversationalModel(provider: "openai", name: "gpt-4", raw: {forbidden => "v"})
        assert_raises(Error::InvalidArgument, "expected InvalidArgument for raw key #{forbidden}") do
          cq.attach_chat(handle, Options::ConversationalAttachChat(model: model))
        end
      end

      # Capella-incompatible model options
      capella = ConversationalModelCredential.capella("user@example.com", "pw", "org")
      bad_models = [
        Options::ConversationalModel(provider: "openai", name: "gpt-4", endpoint: "https://example.invalid"),
        Options::ConversationalModel(provider: "openai", name: "gpt-4", output_token_limit: 128),
        Options::ConversationalModel(provider: "openai", name: "gpt-4", moderation: false),
        Options::ConversationalModel(provider: "openai", name: "gpt-4", raw: {"k" => 1}),
      ]

      bad_models.each do |bad_model|
        assert_raises(Error::InvalidArgument) do
          cq.attach_chat(handle, Options::ConversationalAttachChat(model: bad_model, credential: capella))
        end
      end

      # Valid Capella model (provider + name only) succeeds locally
      ok_model = Options::ConversationalModel(provider: "openai", name: "gpt-4")
      attached = cq.attach_chat(handle, Options::ConversationalAttachChat(model: ok_model, credential: capella))

      assert_equal handle, attached.handle
      refute_includes attached.inspect, "pw"

      # Empty keyspaces fail locally before reaching backend
      assert_raises(Error::InvalidArgument) { cq.query("count hotels", []) }
      assert_raises(Error::InvalidArgument) { cq.begin_chat([]) }
    end

    def test_result_and_metadata_accessors
      resp = {
        generated_statement: "SELECT 1 AS x",
        rows: ['{"x":1}', '{"x":2}'],
        meta: {
          status: :success,
          request_id: "req-1",
          client_context_id: "ctx-1",
          profile: '{"phase":"exec"}',
          metrics: {
            elapsed_time: 1000,
            execution_time: 900,
            sort_count: 0,
            result_count: 2,
            result_size: 16,
            mutation_count: 0,
            error_count: 0,
            warning_count: 1,
          },
          warnings: [{code: 5000, message: "sample warning"}],
          request_tokens: {prompt_tokens: 10, completion_tokens: 5, total_tokens: 15},
          chat_tokens: {prompt_tokens: 20, completion_tokens: 10, total_tokens: 30},
          natural_language_processing_time: 193_113_251,
          generated_statement_executed: true,
        },
      }
      result = ConversationalQueryResponseConverter.build_result(resp, :json)

      # Generated statement is available without iterating rows.
      assert_equal "SELECT 1 AS x", result.generated_statement
      assert_equal :success, result.meta_data.status
      assert_equal "req-1", result.meta_data.request_id
      assert_equal "ctx-1", result.meta_data.client_context_id
      assert_equal({"phase" => "exec"}, result.meta_data.profile)
      assert_equal 1000, result.meta_data.metrics.elapsed_time
      assert_equal 1, result.meta_data.warnings.size
      assert_equal 5000, result.meta_data.warnings.first.code
      assert_equal ConversationalTokenUsage.new(prompt_tokens: 10, completion_tokens: 5, total_tokens: 15),
                   result.meta_data.request_tokens
      assert_equal ConversationalTokenUsage.new(prompt_tokens: 20, completion_tokens: 10, total_tokens: 30),
                   result.meta_data.chat_tokens
      assert_equal 193_113_251, result.meta_data.natural_language_processing_time
      assert result.meta_data.generated_statement_executed
      assert_predicate result.meta_data, :generated_statement_executed?

      assert_equal [{"x" => 1}, {"x" => 2}], result.rows.to_a
    end

    def test_protostellar_cluster_raises_feature_not_available
      cluster = Protostellar::Cluster.allocate

      assert_raises(Error::FeatureNotAvailable) { cluster.conversational_query }
    end
  end
end
