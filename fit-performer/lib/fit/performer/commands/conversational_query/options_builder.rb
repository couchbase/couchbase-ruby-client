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

require 'fit/performer/commands/options_builder_base'

module FIT
  module Performer
    module Commands
      module ConversationalQuery
        class OptionsBuilder < OptionsBuilderBase
          OUTPUT_MAP = {
            SQLPP: :sqlpp,
            FTS_SQLPP: :fts_sqlpp,
            JS_UDF: :js_udf,
          }.freeze

          def self.build_keyspaces(proto_keyspaces)
            proto_keyspaces.map do |k|
              Couchbase::ConversationalKeyspace.new(k.bucket_name, k.scope_name, k.collection_name)
            end
          end

          def self.build_model(proto_model)
            model = Couchbase::Options::ConversationalModel.new
            model.provider = proto_model.provider if proto_model.has_provider?
            model.name = proto_model.name if proto_model.has_name?
            model.endpoint = proto_model.endpoint if proto_model.has_endpoint?
            model.output_token_limit = proto_model.output_token_limit if proto_model.has_output_token_limit?
            model.moderation = proto_model.moderation if proto_model.has_moderation?
            proto_model.raw.each do |k, v|
              model.raw_options[k] = v
            end
            model
          end

          def self.build_credential(proto_cred)
            case proto_cred.credential
            when :capella
              Couchbase::ConversationalModelCredential.capella(
                proto_cred.capella.email,
                proto_cred.capella.password,
                proto_cred.capella.organization_id,
              )
            when :credential_store
              Couchbase::ConversationalModelCredential.credential_store(proto_cred.credential_store)
            when :api_key
              Couchbase::ConversationalModelCredential.api_key(proto_cred.api_key)
            else
              raise PerformerError, "ModelCredential sets no credential"
            end
          end

          def set_model_and_credential
            @options.model = self.class.build_model(@raw_options.model) if @raw_options.has_model?
            @options.credential = self.class.build_credential(@raw_options.credential) if @raw_options.has_credential?
            self
          end

          def set_common_query_options(get_span_fn)
            @options.hint = @raw_options.hint if @raw_options.has_hint?
            @options.execute = @raw_options.execute if @raw_options.has_execute?
            if @raw_options.has_output?
              output = OUTPUT_MAP[@raw_options.output]
              raise PerformerError, "ConversationalQueryOutput #{@raw_options.output} not recognised" if output.nil?

              @options.output = output
            end
            @options.scan_consistency = @raw_options.scan_consistency.downcase if @raw_options.has_scan_consistency?
            set_consistent_with
            @options.scan_wait = @raw_options.scan_wait_millis if @raw_options.has_scan_wait_millis?
            @options.use_replica = @raw_options.use_replica if @raw_options.has_use_replica?
            @options.client_context_id = @raw_options.client_context_id if @raw_options.has_client_context_id?
            @options.metrics = @raw_options.metrics if @raw_options.has_metrics?
            @options.profile = @raw_options.profile.to_sym if @raw_options.has_profile?
            @raw_options.raw_parameters.each do |k, v|
              @options.raw_parameters[k] = v
            end
            set_timeout
            set_parent_span(get_span_fn)
            self
          end

          def set_use_knowledge
            @options.use_knowledge = @raw_options.use_knowledge if @raw_options.has_use_knowledge?
            self
          end

          def set_inactivity_timeout
            @options.inactivity_timeout = @raw_options.inactivity_timeout_millis if @raw_options.has_inactivity_timeout_millis?
            self
          end

          def set_summarize
            @options.summarize = @raw_options.summarize if @raw_options.has_summarize?
            self
          end
        end
      end
    end
  end
end
