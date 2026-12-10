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

require "couchbase/errors"
require "couchbase/options"
require "couchbase/utils/time"

module Couchbase
  module Options
    # Model configuration for Conversational Query operations.
    #
    # @since 3.10.0
    class ConversationalModel
      attr_accessor :provider # @return [String, nil]
      attr_accessor :name # @return [String, nil]
      attr_accessor :endpoint # @return [String, nil]
      attr_accessor :output_token_limit # @return [Integer, nil]
      attr_accessor :moderation # @return [Boolean, nil]

      # @param [String, nil] provider model provider identifier
      # @param [String, nil] name model name
      # @param [String, nil] endpoint provider-specific endpoint URL
      # @param [Integer, nil] output_token_limit maximum number of output tokens
      # @param [Boolean, nil] moderation whether moderation is enabled
      # @param [Hash<String, Object>, nil] raw additional +natural_config+ entries encoded as JSON
      #
      # @yieldparam [ConversationalModel] self
      def initialize(provider: nil,
                     name: nil,
                     endpoint: nil,
                     output_token_limit: nil,
                     moderation: nil,
                     raw: nil)
        @provider = provider
        @name = name
        @endpoint = endpoint
        @output_token_limit = output_token_limit
        @moderation = moderation
        @raw_options = {}
        unless raw.nil?
          raise Error::InvalidArgument, "raw model options must be a Hash" unless raw.is_a?(Hash)

          raw.each { |k, v| self.raw(k, v) }
        end
        yield self if block_given?
      end

      # Adds a raw JSON entry to +natural_config+.
      #
      # @param [String, Symbol] key the entry name, converted with +to_s+
      # @param [Object] value the value, encoded as JSON
      def raw(key, value)
        @raw_options[key.to_s] = JSON.generate(value)
      end

      # @api private
      # @return [Hash<String => String>]
      attr_reader :raw_options

      # @return [String] redacted representation excluding endpoint and raw option values
      def inspect
        parts = [
          "provider=#{@provider.inspect}",
          "name=#{@name.inspect}",
          "endpoint=#{@endpoint.nil? ? 'nil' : '<redacted>'}",
          "output_token_limit=#{@output_token_limit.inspect}",
          "moderation=#{@moderation.inspect}",
        ]
        parts << "raw_keys=#{@raw_options.keys.inspect}" unless @raw_options.empty?
        "#<#{self.class} #{parts.join(' ')}>"
      end
      alias to_s inspect

      # @api private
      def to_backend
        {
          provider: @provider,
          name: @name,
          endpoint: @endpoint,
          output_token_limit: @output_token_limit,
          moderation: @moderation,
          raw: @raw_options.empty? ? nil : @raw_options.dup,
        }
      end
    end

    # Shared query controls for {ConversationalQuery} and {ConversationalAsk}.
    #
    # @api private
    module ConversationalQueryControls
      attr_accessor :hint # @return [String, nil]
      attr_accessor :execute # @return [Boolean, nil]
      attr_accessor :output # @return [Symbol, nil] +:sqlpp+, +:fts_sqlpp+, or +:js_udf+
      attr_accessor :scan_wait # @return [Integer, #in_milliseconds, nil]
      attr_accessor :use_replica # @return [Boolean, nil]
      attr_accessor :client_context_id # @return [String, nil]
      attr_accessor :metrics # @return [Boolean]
      attr_accessor :profile # @return [Symbol, nil] +:off+, +:phases+, or +:timings+
      attr_accessor :transcoder # @return [Symbol, #call, #decode]

      # @api private
      # @return [Symbol, nil]
      attr_reader :scan_consistency

      # @api private
      # @return [MutationState, nil]
      attr_reader :mutation_state

      # @api private
      # @return [Hash<String => String>]
      attr_reader :raw_parameters

      # Adds a custom JSON Query request parameter.
      #
      # @param [String, Symbol] key parameter name, converted with +to_s+
      # @param [Object] value parameter value, encoded as JSON
      def raw(key, value)
        @raw_parameters[key.to_s] = JSON.generate(value)
      end

      # Sets scan consistency level and clears {#consistent_with}.
      #
      # @param [:not_bounded, :request_plus, nil] level
      def scan_consistency=(level)
        @mutation_state = nil if @mutation_state
        @scan_consistency = level
      end

      # Sets the mutation tokens this query must be consistent with and clears {#scan_consistency=}.
      #
      # @param [MutationState, nil] mutation_state
      def consistent_with(mutation_state)
        @scan_consistency = nil if @scan_consistency
        @mutation_state = mutation_state
      end

      private

      def init_query_controls(hint:,
                              execute:,
                              output:,
                              scan_consistency:,
                              consistent_with:,
                              mutation_state:,
                              scan_wait:,
                              use_replica:,
                              client_context_id:,
                              metrics:,
                              profile:,
                              transcoder:)
        @hint = hint
        @execute = execute
        @output = output
        @scan_consistency = scan_consistency
        @mutation_state = consistent_with || mutation_state
        @scan_consistency = nil if @mutation_state
        @scan_wait = scan_wait
        @use_replica = use_replica
        @client_context_id = client_context_id
        @metrics = metrics
        @profile = profile
        @transcoder = transcoder
        @raw_parameters = {}
      end

      def query_controls_to_backend
        {
          hint: @hint,
          execute: @execute,
          output: @output,
          scan_consistency: @scan_consistency,
          mutation_state: @mutation_state&.to_a,
          scan_wait: Utils::Time.extract_duration(@scan_wait),
          use_replica: @use_replica,
          client_context_id: @client_context_id,
          metrics: @metrics,
          profile: @profile,
          timeout: Utils::Time.extract_duration(@timeout),
          raw_parameters: @raw_parameters.empty? ? nil : @raw_parameters.dup,
        }
      end
    end

    # Options for {Couchbase::ConversationalQuery#query}.
    #
    # @since 3.10.0
    class ConversationalQuery < Base
      include ConversationalQueryControls

      attr_accessor :model # @return [ConversationalModel, nil]
      attr_accessor :credential # @return [ConversationalModelCredential, nil]
      attr_accessor :use_knowledge # @return [Boolean, nil]

      # @param [ConversationalModel, nil] model model configuration
      # @param [ConversationalModelCredential, nil] credential model provider credential
      # @param [String, nil] hint additional prompt hint
      # @param [Boolean, nil] execute whether Query should execute eligible generated statements
      # @param [:sqlpp, :fts_sqlpp, :js_udf, nil] output desired output kind
      # @param [Boolean, nil] use_knowledge whether to include Knowledge entries
      # @param [:not_bounded, :request_plus, nil] scan_consistency scan consistency level
      # @param [MutationState, nil] consistent_with mutation state to be consistent with
      # @param [MutationState, nil] mutation_state alias for +consistent_with+
      # @param [Integer, #in_milliseconds, nil] scan_wait maximum time to wait for index catch-up
      # @param [Boolean, nil] use_replica whether Query may use replica nodes for KV fetches
      # @param [String, nil] client_context_id custom client context identifier
      # @param [Boolean] metrics whether to request Query metrics
      # @param [:off, :phases, :timings, nil] profile Query profiling level
      # @param [Symbol, #call, #decode] transcoder row decoder (default +:json+)
      # @param [Integer, #in_milliseconds, nil] timeout operation timeout in milliseconds
      # @param [Symbol, nil] retry_strategy retry strategy
      # @param [Hash, nil] client_context client context data
      # @param [Span, nil] parent_span parent tracing span
      #
      # @yieldparam [ConversationalQuery] self
      def initialize(model: nil,
                     credential: nil,
                     hint: nil,
                     execute: nil,
                     output: nil,
                     use_knowledge: nil,
                     scan_consistency: nil,
                     consistent_with: nil,
                     mutation_state: nil,
                     scan_wait: nil,
                     use_replica: nil,
                     client_context_id: nil,
                     metrics: false,
                     profile: nil,
                     transcoder: :json,
                     timeout: nil,
                     retry_strategy: nil,
                     client_context: nil,
                     parent_span: nil)
        super(timeout: timeout, retry_strategy: retry_strategy, client_context: client_context, parent_span: parent_span)
        @model = model
        @credential = credential
        @use_knowledge = use_knowledge
        init_query_controls(
          hint: hint,
          execute: execute,
          output: output,
          scan_consistency: scan_consistency,
          consistent_with: consistent_with,
          mutation_state: mutation_state,
          scan_wait: scan_wait,
          use_replica: use_replica,
          client_context_id: client_context_id,
          metrics: metrics,
          profile: profile,
          transcoder: transcoder,
        )
        yield self if block_given?
      end

      # @api private
      def to_backend
        query_controls_to_backend.merge(
          model: @model&.to_backend,
          credential: @credential&.to_backend,
          use_knowledge: @use_knowledge,
        )
      end

      # @api private
      DEFAULT = ConversationalQuery.new.freeze
    end

    # Options for {Couchbase::ConversationalQuery#begin_chat}.
    #
    # @since 3.10.0
    class ConversationalBeginChat < Base
      attr_accessor :model # @return [ConversationalModel, nil]
      attr_accessor :credential # @return [ConversationalModelCredential, nil]
      attr_accessor :inactivity_timeout # @return [Integer, #in_milliseconds, nil]
      attr_accessor :use_knowledge # @return [Boolean, nil]

      # @param [ConversationalModel, nil] model model configuration retained by the returned chat
      # @param [ConversationalModelCredential, nil] credential model credential retained by the returned chat
      # @param [Integer, #in_milliseconds, nil] inactivity_timeout chat inactivity timeout in milliseconds
      # @param [Boolean, nil] use_knowledge whether the chat uses Knowledge entries
      # @param [Integer, #in_milliseconds, nil] timeout operation timeout in milliseconds
      # @param [Symbol, nil] retry_strategy retry strategy
      # @param [Hash, nil] client_context client context data
      # @param [Span, nil] parent_span parent tracing span
      #
      # @yieldparam [ConversationalBeginChat] self
      def initialize(model: nil,
                     credential: nil,
                     inactivity_timeout: nil,
                     use_knowledge: nil,
                     timeout: nil,
                     retry_strategy: nil,
                     client_context: nil,
                     parent_span: nil)
        super(timeout: timeout, retry_strategy: retry_strategy, client_context: client_context, parent_span: parent_span)
        @model = model
        @credential = credential
        @inactivity_timeout = inactivity_timeout
        @use_knowledge = use_knowledge
        yield self if block_given?
      end

      # @api private
      def to_backend
        {
          model: @model&.to_backend,
          credential: @credential&.to_backend,
          inactivity_timeout: Utils::Time.extract_duration(@inactivity_timeout),
          use_knowledge: @use_knowledge,
          timeout: Utils::Time.extract_duration(@timeout),
        }
      end

      # @api private
      DEFAULT = ConversationalBeginChat.new.freeze
    end

    # Options for {Couchbase::ConversationalQuery#attach_chat}.
    #
    # @since 3.10.0
    class ConversationalAttachChat
      attr_accessor :model # @return [ConversationalModel, nil]
      attr_accessor :credential # @return [ConversationalModelCredential, nil]

      # @param [ConversationalModel, nil] model model configuration retained by the attached chat
      # @param [ConversationalModelCredential, nil] credential model credential retained by the attached chat
      #
      # @yieldparam [ConversationalAttachChat] self
      def initialize(model: nil, credential: nil)
        @model = model
        @credential = credential
        yield self if block_given?
      end

      # @api private
      def to_backend
        {
          model: @model&.to_backend,
          credential: @credential&.to_backend,
        }
      end

      # @api private
      DEFAULT = ConversationalAttachChat.new.freeze
    end

    # Options for {Couchbase::ConversationalQueryChat#ask}.
    #
    # @since 3.10.0
    class ConversationalAsk < Base
      include ConversationalQueryControls

      # @param [String, nil] hint additional prompt hint
      # @param [Boolean, nil] execute whether Query should execute eligible generated statements
      # @param [:sqlpp, :fts_sqlpp, :js_udf, nil] output desired output kind
      # @param [:not_bounded, :request_plus, nil] scan_consistency scan consistency level
      # @param [MutationState, nil] consistent_with mutation state to be consistent with
      # @param [MutationState, nil] mutation_state alias for +consistent_with+
      # @param [Integer, #in_milliseconds, nil] scan_wait maximum time to wait for index catch-up
      # @param [Boolean, nil] use_replica whether Query may use replica nodes for KV fetches
      # @param [String, nil] client_context_id custom client context identifier
      # @param [Boolean] metrics whether to request Query metrics
      # @param [:off, :phases, :timings, nil] profile Query profiling level
      # @param [Symbol, #call, #decode] transcoder row decoder (default +:json+)
      # @param [Integer, #in_milliseconds, nil] timeout operation timeout in milliseconds
      # @param [Symbol, nil] retry_strategy retry strategy
      # @param [Hash, nil] client_context client context data
      # @param [Span, nil] parent_span parent tracing span
      #
      # @yieldparam [ConversationalAsk] self
      def initialize(hint: nil,
                     execute: nil,
                     output: nil,
                     scan_consistency: nil,
                     consistent_with: nil,
                     mutation_state: nil,
                     scan_wait: nil,
                     use_replica: nil,
                     client_context_id: nil,
                     metrics: false,
                     profile: nil,
                     transcoder: :json,
                     timeout: nil,
                     retry_strategy: nil,
                     client_context: nil,
                     parent_span: nil)
        super(timeout: timeout, retry_strategy: retry_strategy, client_context: client_context, parent_span: parent_span)
        init_query_controls(
          hint: hint,
          execute: execute,
          output: output,
          scan_consistency: scan_consistency,
          consistent_with: consistent_with,
          mutation_state: mutation_state,
          scan_wait: scan_wait,
          use_replica: use_replica,
          client_context_id: client_context_id,
          metrics: metrics,
          profile: profile,
          transcoder: transcoder,
        )
        yield self if block_given?
      end

      # @api private
      def to_backend
        query_controls_to_backend
      end

      # @api private
      DEFAULT = ConversationalAsk.new.freeze
    end

    # Options for {Couchbase::ConversationalQueryChat#pause}.
    #
    # @since 3.10.0
    class ConversationalPause < Base
      attr_accessor :summarize # @return [Boolean, nil]

      # @param [Boolean, nil] summarize whether Query may summarize the conversation before saving
      # @param [Integer, #in_milliseconds, nil] timeout operation timeout in milliseconds
      # @param [Symbol, nil] retry_strategy retry strategy
      # @param [Hash, nil] client_context client context data
      # @param [Span, nil] parent_span parent tracing span
      #
      # @yieldparam [ConversationalPause] self
      def initialize(summarize: nil,
                     timeout: nil,
                     retry_strategy: nil,
                     client_context: nil,
                     parent_span: nil)
        super(timeout: timeout, retry_strategy: retry_strategy, client_context: client_context, parent_span: parent_span)
        @summarize = summarize
        yield self if block_given?
      end

      # @api private
      def to_backend
        {
          summarize: @summarize,
          timeout: Utils::Time.extract_duration(@timeout),
        }
      end

      # @api private
      DEFAULT = ConversationalPause.new.freeze
    end

    # Options for {Couchbase::ConversationalQueryChat#resume}.
    #
    # @since 3.10.0
    class ConversationalResume < Base
      # @param [Integer, #in_milliseconds, nil] timeout operation timeout in milliseconds
      # @param [Symbol, nil] retry_strategy retry strategy
      # @param [Hash, nil] client_context client context data
      # @param [Span, nil] parent_span parent tracing span
      #
      # @yieldparam [ConversationalResume] self
      def initialize(timeout: nil,
                     retry_strategy: nil,
                     client_context: nil,
                     parent_span: nil)
        super
        yield self if block_given?
      end

      # @api private
      DEFAULT = ConversationalResume.new.freeze
    end

    # Options for {Couchbase::ConversationalQueryChat#end}.
    #
    # @since 3.10.0
    class ConversationalEnd < Base
      # @param [Integer, #in_milliseconds, nil] timeout operation timeout in milliseconds
      # @param [Symbol, nil] retry_strategy retry strategy
      # @param [Hash, nil] client_context client context data
      # @param [Span, nil] parent_span parent tracing span
      #
      # @yieldparam [ConversationalEnd] self
      def initialize(timeout: nil,
                     retry_strategy: nil,
                     client_context: nil,
                     parent_span: nil)
        super
        yield self if block_given?
      end

      # @api private
      DEFAULT = ConversationalEnd.new.freeze
    end

    module_function

    # rubocop:disable Naming/MethodName

    # Construct {ConversationalModel} options.
    #
    # @return [ConversationalModel]
    def ConversationalModel(**args, &)
      ConversationalModel.new(**args, &)
    end

    # Construct {ConversationalQuery} options for {Couchbase::ConversationalQuery#query}.
    #
    # @return [ConversationalQuery]
    def ConversationalQuery(**args, &)
      ConversationalQuery.new(**args, &)
    end

    # Construct {ConversationalBeginChat} options for {Couchbase::ConversationalQuery#begin_chat}.
    #
    # @return [ConversationalBeginChat]
    def ConversationalBeginChat(**args, &)
      ConversationalBeginChat.new(**args, &)
    end

    # Construct {ConversationalAttachChat} options for {Couchbase::ConversationalQuery#attach_chat}.
    #
    # @return [ConversationalAttachChat]
    def ConversationalAttachChat(**args, &)
      ConversationalAttachChat.new(**args, &)
    end

    # Construct {ConversationalAsk} options for {Couchbase::ConversationalQueryChat#ask}.
    #
    # @return [ConversationalAsk]
    def ConversationalAsk(**args, &)
      ConversationalAsk.new(**args, &)
    end

    # Construct {ConversationalPause} options for {Couchbase::ConversationalQueryChat#pause}.
    #
    # @return [ConversationalPause]
    def ConversationalPause(**args, &)
      ConversationalPause.new(**args, &)
    end

    # Construct {ConversationalResume} options for {Couchbase::ConversationalQueryChat#resume}.
    #
    # @return [ConversationalResume]
    def ConversationalResume(**args, &)
      ConversationalResume.new(**args, &)
    end

    # Construct {ConversationalEnd} options for {Couchbase::ConversationalQueryChat#end}.
    #
    # @return [ConversationalEnd]
    def ConversationalEnd(**args, &)
      ConversationalEnd.new(**args, &)
    end

    # rubocop:enable Naming/MethodName
  end
end
