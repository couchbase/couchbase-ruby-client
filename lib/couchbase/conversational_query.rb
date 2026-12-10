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
require "couchbase/query_options"
require "couchbase/conversational_query_options"
require "couchbase/utils/observability"

module Couchbase
  # Identifies a collection keyspace passed to Conversational Query operations.
  #
  # @since 3.10.0
  class ConversationalKeyspace
    # @return [String]
    attr_reader :bucket_name

    # @return [String]
    attr_reader :scope_name

    # @return [String]
    attr_reader :collection_name

    # @param [String] bucket_name bucket name
    # @param [String] scope_name scope name
    # @param [String] collection_name collection name
    #
    # @raise [Error::InvalidArgument] if any argument is not a String
    def initialize(bucket_name, scope_name, collection_name)
      unless bucket_name.is_a?(String) && scope_name.is_a?(String) && collection_name.is_a?(String)
        raise Error::InvalidArgument, "bucket_name, scope_name, and collection_name must be Strings"
      end

      @bucket_name = bucket_name.dup.freeze
      @scope_name = scope_name.dup.freeze
      @collection_name = collection_name.dup.freeze
      freeze
    end

    # Creates a keyspace from an existing {Collection}.
    #
    # @param [Collection] collection target collection
    #
    # @return [ConversationalKeyspace]
    # @raise [Error::InvalidArgument] if +collection+ does not expose bucket, scope, and collection names
    def self.from_collection(collection)
      unless collection.respond_to?(:bucket_name) && collection.respond_to?(:scope_name) && collection.respond_to?(:name)
        raise Error::InvalidArgument, "expected a Collection, but given #{collection.class}"
      end

      new(collection.bucket_name, collection.scope_name, collection.name)
    end

    def ==(other)
      other.is_a?(ConversationalKeyspace) &&
        @bucket_name == other.bucket_name &&
        @scope_name == other.scope_name &&
        @collection_name == other.collection_name
    end
    alias eql? ==

    def hash
      [@bucket_name, @scope_name, @collection_name].hash
    end

    # @api private
    def to_backend
      {
        bucket_name: @bucket_name,
        scope_name: @scope_name,
        collection_name: @collection_name,
      }
    end
  end

  # Authenticates Query's calls to a model provider for Conversational Query.
  #
  # @since 3.10.0
  class ConversationalModelCredential
    private_class_method :new

    # Authenticates via Capella iQ.
    #
    # @param [String] email Capella account email
    # @param [String] password Capella account password
    # @param [String] organization_id Capella organization identifier
    #
    # @return [ConversationalModelCredential]
    # @raise [Error::InvalidArgument] if any argument is not a String
    def self.capella(email, password, organization_id)
      unless email.is_a?(String) && password.is_a?(String) && organization_id.is_a?(String)
        raise Error::InvalidArgument, "email, password, and organization_id must be Strings"
      end

      new(
        type: :capella,
        email: email.dup.freeze,
        password: password.dup.freeze,
        organization_id: organization_id.dup.freeze,
      )
    end

    # Authenticates via a named entry in Query's credential store.
    #
    # @param [String] credential_name credential name in the credential store
    #
    # @return [ConversationalModelCredential]
    # @raise [Error::InvalidArgument] if +credential_name+ is not a String
    def self.credential_store(credential_name)
      raise Error::InvalidArgument, "credential_name must be a String" unless credential_name.is_a?(String)

      new(type: :credential_store, credential_name: credential_name.dup.freeze)
    end

    # Authenticates directly with a model provider API key.
    #
    # @param [String] key API key
    #
    # @return [ConversationalModelCredential]
    # @raise [Error::InvalidArgument] if +key+ is not a String
    def self.api_key(key)
      raise Error::InvalidArgument, "key must be a String" unless key.is_a?(String)

      new(type: :api_key, key: key.dup.freeze)
    end

    # @return [String] redacted representation excluding secrets
    def inspect
      case @type
      when :capella
        "#<#{self.class} capella email=#{@email.inspect} organization_id=#{@organization_id.inspect} password=[REDACTED]>"
      when :credential_store
        "#<#{self.class} credential_store=#{@credential_name.inspect}>"
      when :api_key
        "#<#{self.class} api_key=[REDACTED]>"
      else
        "#<#{self.class}>"
      end
    end
    alias to_s inspect

    # @api private
    def to_backend
      case @type
      when :capella
        {
          type: :capella,
          email: @email,
          password: @password,
          organization_id: @organization_id,
        }
      when :credential_store
        {
          type: :credential_store,
          credential_name: @credential_name,
        }
      when :api_key
        {
          type: :api_key,
          key: @key,
        }
      end
    end

    # @api private
    def initialize(type:, email: nil, password: nil, organization_id: nil, credential_name: nil, key: nil)
      @type = type
      @email = email
      @password = password
      @organization_id = organization_id
      @credential_name = credential_name
      @key = key
      freeze
    end
  end

  # Token counters reported by a Conversational Query response.
  #
  # @since 3.10.0
  class ConversationalTokenUsage
    # @return [Integer, nil]
    attr_reader :prompt_tokens

    # @return [Integer, nil]
    attr_reader :completion_tokens

    # @return [Integer, nil]
    attr_reader :total_tokens

    def initialize(prompt_tokens: nil, completion_tokens: nil, total_tokens: nil)
      @prompt_tokens = prompt_tokens
      @completion_tokens = completion_tokens
      @total_tokens = total_tokens
      freeze
    end

    def ==(other)
      other.is_a?(ConversationalTokenUsage) &&
        @prompt_tokens == other.prompt_tokens &&
        @completion_tokens == other.completion_tokens &&
        @total_tokens == other.total_tokens
    end
    alias eql? ==

    def hash
      [@prompt_tokens, @completion_tokens, @total_tokens].hash
    end
  end

  # Metadata returned by Conversational Query operations.
  #
  # @since 3.10.0
  class ConversationalMetaData
    # @return [String] request identifier
    attr_accessor :request_id

    # @return [String] client context identifier
    attr_accessor :client_context_id

    # @return [Symbol] query execution status
    attr_accessor :status

    # @return [Array<Cluster::QueryWarning>] warnings returned by the query engine
    attr_accessor :warnings

    # @return [Cluster::QueryMetrics, nil] query metrics, if enabled
    attr_accessor :metrics

    # @return [Hash, nil] profiling information decoded as JSON, if requested
    attr_accessor :profile

    # @return [ConversationalTokenUsage, nil] token usage for the current request
    attr_accessor :request_tokens

    # @return [ConversationalTokenUsage, nil] cumulative token usage for the chat
    attr_accessor :chat_tokens

    # @return [Integer, nil] time spent in natural language processing, in nanoseconds
    attr_accessor :natural_language_processing_time

    # @return [Boolean, nil] whether the generated statement was executed
    attr_accessor :generated_statement_executed

    alias generated_statement_executed? generated_statement_executed

    # @yieldparam [ConversationalMetaData] self
    def initialize
      @warnings = []
      yield self if block_given?
    end
  end

  # Result returned by {ConversationalQuery#query} and {ConversationalQueryChat#ask}.
  #
  # @since 3.10.0
  class ConversationalResult
    # @return [ConversationalMetaData] metadata associated with this request
    attr_accessor :meta_data

    # @return [String, nil] generated SQL++ or function statement, if present
    attr_accessor :generated_statement

    # @return [Symbol, #call, #decode] row decoder
    attr_accessor :transcoder

    # Returns all rows converted using a transcoder.
    #
    # @return [Enumerator::Lazy]
    def rows(transcoder = self.transcoder)
      @rows.lazy.map do |row|
        if transcoder == :json
          JSON.parse(row)
        elsif transcoder.respond_to?(:decode)
          transcoder.decode(row, 0)
        else
          transcoder.call(row)
        end
      end
    end

    # @yieldparam [ConversationalResult] self
    def initialize
      @rows = []
      @transcoder = :json
      yield self if block_given?
    end
  end

  # Serializable snapshot of the client state needed to continue and route a chat.
  #
  # A handle carries no model or credential configuration. Supply any needed model and
  # credential when reattaching with {ConversationalQuery#attach_chat}.
  #
  # @since 3.10.0
  class ConversationalQueryChatHandle
    private_class_method :new

    # Parses a handle JSON string created by {#to_json} or another Couchbase SDK.
    #
    # Unrecognized fields are ignored. Missing required fields or wrong types raise
    # {Error::InvalidArgument}.
    #
    # @param [String] json serialized handle
    #
    # @return [ConversationalQueryChatHandle]
    # @raise [Error::InvalidArgument] if +json+ is malformed or missing required fields
    def self.from_json(json)
      raise Error::InvalidArgument, "handle json must be a String" unless json.is_a?(String)

      parsed = Backend.conversational_query_handle_from_json(json)
      new(parsed[:chat_id], parsed[:owner])
    end

    # @api private
    def self.from_backend(hash)
      new(hash[:chat_id], hash[:owner])
    end

    # Serializes this handle as JSON (+{"chatId":...,"owner":...|null}+).
    #
    # @return [String]
    def to_json(*_args)
      Backend.conversational_query_handle_to_json(@chat_id, @owner)
    end

    def ==(other)
      other.is_a?(ConversationalQueryChatHandle) &&
        to_json == other.to_json
    end
    alias eql? ==

    def hash
      [@chat_id, @owner].hash
    end

    # @api private
    def to_backend
      {
        chat_id: @chat_id,
        owner: @owner,
      }
    end

    # @api private
    def initialize(chat_id, owner)
      @chat_id = chat_id.dup.freeze
      @owner = owner&.dup&.freeze
      freeze
    end
  end

  # Internal response conversion helpers for Conversational Query.
  #
  # @api private
  module ConversationalQueryResponseConverter
    module_function

    def build_token_usage(hash)
      return nil if hash.nil?

      ConversationalTokenUsage.new(
        prompt_tokens: hash[:prompt_tokens],
        completion_tokens: hash[:completion_tokens],
        total_tokens: hash[:total_tokens],
      )
    end

    def build_metrics(hash)
      return nil if hash.nil?

      Cluster::QueryMetrics.new do |metrics|
        metrics.elapsed_time = hash[:elapsed_time]
        metrics.execution_time = hash[:execution_time]
        metrics.sort_count = hash[:sort_count]
        metrics.result_count = hash[:result_count]
        metrics.result_size = hash[:result_size]
        metrics.mutation_count = hash[:mutation_count]
        metrics.error_count = hash[:error_count]
        metrics.warning_count = hash[:warning_count]
      end
    end

    def build_meta_data(hash)
      ConversationalMetaData.new do |meta|
        meta.status = hash[:status]
        meta.request_id = hash[:request_id]
        meta.client_context_id = hash[:client_context_id]
        meta.profile = JSON.parse(hash[:profile]) if hash[:profile]
        meta.metrics = build_metrics(hash[:metrics])
        meta.warnings = if hash[:warnings]
                          hash[:warnings].map { |w| Cluster::QueryWarning.new(w[:code], w[:message]) }
                        else
                          []
                        end
        meta.request_tokens = build_token_usage(hash[:request_tokens])
        meta.chat_tokens = build_token_usage(hash[:chat_tokens])
        meta.natural_language_processing_time = hash[:natural_language_processing_time]
        meta.generated_statement_executed = hash[:generated_statement_executed] if hash.key?(:generated_statement_executed)
      end
    end

    def build_result(resp, transcoder)
      ConversationalResult.new do |res|
        res.transcoder = transcoder
        res.generated_statement = resp[:generated_statement]
        res.meta_data = build_meta_data(resp[:meta])
        res.instance_variable_set(:@rows, resp[:rows])
      end
    end

    def extract_keyspaces(keyspaces)
      raise Error::InvalidArgument, "keyspaces must be an Array" unless keyspaces.is_a?(Array)
      raise Error::InvalidArgument, "keyspaces must not be empty" if keyspaces.empty?

      keyspaces.map do |k|
        raise Error::InvalidArgument, "each keyspace must be a ConversationalKeyspace" unless k.is_a?(ConversationalKeyspace)

        k.to_backend
      end
    end
  end

  # Represents a multi-turn Conversational Query chat.
  #
  # Applications must serialize {#pause}, {#resume}, and {#end} operations on the same chat.
  # Save an updated {#handle} after {#pause} or {#resume} when persisting chat state across
  # processes.
  #
  # @since 3.10.0
  class ConversationalQueryChat
    # @api private
    def initialize(backend, observability, chat_state)
      @backend = backend
      @observability = observability
      @chat_state = chat_state
    end

    # Submits a natural-language prompt within this chat.
    #
    # @param [String] prompt natural-language prompt
    # @param [Options::ConversationalAsk] options custom options for this turn
    #
    # @return [ConversationalResult]
    def ask(prompt, options = Options::ConversationalAsk::DEFAULT)
      @observability.record_operation(Observability::OP_CONVERSATIONAL_QUERY_ASK, options.parent_span, self, :query) do |obs_handler|
        resp = @backend.conversational_query_ask(@chat_state, prompt, options.to_backend, obs_handler)
        ConversationalQueryResponseConverter.build_result(resp, options.transcoder)
      end
    end

    # Pauses this chat and persists its server-side state.
    #
    # @param [Options::ConversationalPause] options custom options for pause
    #
    # @return [ConversationalMetaData]
    def pause(options = Options::ConversationalPause::DEFAULT)
      @observability.record_operation(Observability::OP_CONVERSATIONAL_QUERY_PAUSE, options.parent_span, self, :query) do |obs_handler|
        meta = @backend.conversational_query_pause(@chat_state, options.to_backend, obs_handler)
        ConversationalQueryResponseConverter.build_meta_data(meta)
      end
    end

    # Resumes this chat on a Query node.
    #
    # @param [Options::ConversationalResume] options custom options for resume
    #
    # @return [ConversationalMetaData]
    def resume(options = Options::ConversationalResume::DEFAULT)
      @observability.record_operation(Observability::OP_CONVERSATIONAL_QUERY_RESUME, options.parent_span, self, :query) do |obs_handler|
        meta = @backend.conversational_query_resume(@chat_state, options.to_backend, obs_handler)
        ConversationalQueryResponseConverter.build_meta_data(meta)
      end
    end

    # Ends this live chat and closes this handle wrapper.
    #
    # Further operations and {#handle} on this object fail locally with {Error::InvalidArgument}.
    #
    # @param [Options::ConversationalEnd] options custom options for end
    #
    # @return [ConversationalMetaData]
    def end(options = Options::ConversationalEnd::DEFAULT)
      @observability.record_operation(Observability::OP_CONVERSATIONAL_QUERY_END, options.parent_span, self, :query) do |obs_handler|
        meta = @backend.conversational_query_end(@chat_state, options.to_backend, obs_handler)
        ConversationalQueryResponseConverter.build_meta_data(meta)
      end
    end

    # Returns an immutable snapshot of this chat's current handle.
    #
    # @return [ConversationalQueryChatHandle]
    # @raise [Error::InvalidArgument] if this chat has already been ended
    def handle
      ConversationalQueryChatHandle.from_backend(@chat_state.handle)
    end

    # @return [String]
    def inspect
      "#<#{self.class}>"
    end
    alias to_s inspect
  end

  # Entry point for Conversational Query operations obtained from {Cluster#conversational_query}.
  #
  # @since 3.10.0
  class ConversationalQuery
    # @api private
    def initialize(backend, observability)
      @backend = backend
      @observability = observability
    end

    # Executes a one-shot natural-language query.
    #
    # @param [String] prompt natural-language prompt
    # @param [Array<ConversationalKeyspace>] keyspaces non-empty list of target keyspaces
    # @param [Options::ConversationalQuery] options custom options for this query
    #
    # @return [ConversationalResult]
    def query(prompt, keyspaces, options = Options::ConversationalQuery::DEFAULT)
      @observability.record_operation(Observability::OP_CONVERSATIONAL_QUERY, options.parent_span, self, :query) do |obs_handler|
        backend_keyspaces = ConversationalQueryResponseConverter.extract_keyspaces(keyspaces)
        resp = @backend.conversational_query(prompt, backend_keyspaces, options.to_backend, obs_handler)
        ConversationalQueryResponseConverter.build_result(resp, options.transcoder)
      end
    end

    # Starts a new multi-turn chat on a Query node.
    #
    # @param [Array<ConversationalKeyspace>] keyspaces non-empty list of target keyspaces
    # @param [Options::ConversationalBeginChat] options custom options for beginning the chat
    #
    # @return [ConversationalQueryChat]
    def begin_chat(keyspaces, options = Options::ConversationalBeginChat::DEFAULT)
      @observability.record_operation(Observability::OP_CONVERSATIONAL_QUERY_BEGIN_CHAT, options.parent_span, self, :query) do |obs_handler|
        backend_keyspaces = ConversationalQueryResponseConverter.extract_keyspaces(keyspaces)
        chat_state = @backend.conversational_query_begin_chat(backend_keyspaces, options.to_backend, obs_handler)
        ConversationalQueryChat.new(@backend, @observability, chat_state)
      end
    end

    # Attaches to an existing chat using a saved {ConversationalQueryChatHandle}.
    #
    # This is a local operation and performs no server I/O. Model and credential configuration
    # supplied in +options+ are captured for subsequent turns on the returned chat.
    #
    # @param [ConversationalQueryChatHandle] handle chat handle snapshot
    # @param [Options::ConversationalAttachChat] options model and credential options
    #
    # @return [ConversationalQueryChat]
    # @raise [Error::InvalidArgument] if +handle+ is invalid or model options fail validation
    def attach_chat(handle, options = Options::ConversationalAttachChat::DEFAULT)
      raise Error::InvalidArgument, "handle must be a ConversationalQueryChatHandle" unless handle.is_a?(ConversationalQueryChatHandle)

      chat_state = @backend.conversational_query_attach_chat(handle.to_backend, options.to_backend)
      ConversationalQueryChat.new(@backend, @observability, chat_state)
    end

    # @return [String]
    def inspect
      "#<#{self.class}>"
    end
    alias to_s inspect
  end
end
