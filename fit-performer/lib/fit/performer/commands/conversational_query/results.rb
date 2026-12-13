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

require 'google/protobuf/duration_pb'
require 'fit/protocol/sdk.cluster.conversational_query_pb'
require 'fit/performer/commands/shared_results'

module FIT
  module Performer
    module Commands
      module ConversationalQuery
        class Results < SharedResults
          CQProto = FIT::Protocol::SDK::Cluster::ConversationalQuery

          def self.as_query_result(return_result:, initiated:, content_as:)
            execute_timed(return_result: return_result, initiated: initiated) do
              result = yield
              to_query_result_pb(result, content_as)
            end
          end

          def self.as_handle_json(return_result:, initiated:)
            execute_timed(return_result: return_result, initiated: initiated) do
              handle_json = yield
              CQProto::Result.new(handle_json: handle_json)
            end
          end

          def self.as_meta_data(return_result:, initiated:)
            execute_timed(return_result: return_result, initiated: initiated) do
              meta = yield
              CQProto::Result.new(meta_data: to_meta_data_pb(meta))
            end
          end

          def self.execute_timed(return_result:, initiated:)
            begin
              start_time = Process.clock_gettime(Process::CLOCK_MONOTONIC)
              cq_result_pb = yield
              end_time = Process.clock_gettime(Process::CLOCK_MONOTONIC)
            rescue PerformerError
              raise
            rescue StandardError => e
              return to_exception(error: e, initiated: initiated, elapsed_nanos: elapsed_nanos_since(start_time))
            end
            nanos = ((end_time - start_time) * (10**9)).round
            if return_result
              create_run_result(
                sdk_result: FIT::Protocol::SDK::Result.new(conversational_query_result: cq_result_pb),
                initiated: initiated,
                elapsed_nanos: nanos,
              )
            else
              to_success(elapsed_nanos: nanos, initiated: initiated)
            end
          end

          def self.to_query_result_pb(result, content_as)
            # Read generated_statement before iterating rows, as required by RFC-0086 and the FIT proto.
            generated_statement = result.generated_statement
            query_result_pb = CQProto::ConversationalQueryResult.new(
              meta_data: to_meta_data_pb(result.meta_data),
            )
            query_result_pb.generated_statement = generated_statement unless generated_statement.nil?
            result.rows.each do |row|
              query_result_pb.content << get_content(content: row, content_as: content_as)
            end
            CQProto::Result.new(query_result: query_result_pb)
          end

          def self.to_meta_data_pb(meta)
            meta_pb = CQProto::ConversationalQueryMetaData.new(
              request_id: meta.request_id.to_s,
              client_context_id: meta.client_context_id.to_s,
              status: (meta.status || :unknown).upcase,
            )
            meta.warnings&.each do |warning|
              meta_pb.warnings << FIT::Protocol::SDK::Query::QueryWarning.new(
                code: warning.code,
                message: warning.message,
              )
            end
            unless meta.metrics.nil?
              meta_pb.metrics = FIT::Protocol::SDK::Query::QueryMetrics.new(
                elapsed_time: nanos_to_duration(meta.metrics.elapsed_time),
                execution_time: nanos_to_duration(meta.metrics.execution_time),
                sort_count: meta.metrics.sort_count,
                result_count: meta.metrics.result_count,
                result_size: meta.metrics.result_size,
                mutation_count: meta.metrics.mutation_count,
                error_count: meta.metrics.error_count,
                warning_count: meta.metrics.warning_count,
              )
            end
            meta_pb.profile = meta.profile.to_json.b unless meta.profile.nil?
            meta_pb.request_tokens = to_token_usage_pb(meta.request_tokens) unless meta.request_tokens.nil?
            meta_pb.chat_tokens = to_token_usage_pb(meta.chat_tokens) unless meta.chat_tokens.nil?
            unless meta.natural_language_processing_time.nil?
              meta_pb.natural_language_processing_time = nanos_to_duration(meta.natural_language_processing_time)
            end
            meta_pb.generated_statement_executed = meta.generated_statement_executed unless meta.generated_statement_executed.nil?
            meta_pb
          end

          def self.to_token_usage_pb(usage)
            pb = CQProto::TokenUsage.new
            pb.prompt_tokens = usage.prompt_tokens unless usage.prompt_tokens.nil?
            pb.completion_tokens = usage.completion_tokens unless usage.completion_tokens.nil?
            pb.total_tokens = usage.total_tokens unless usage.total_tokens.nil?
            pb
          end

          def self.nanos_to_duration(nanos)
            return nil if nanos.nil?

            seconds, rem_nanos = nanos.to_i.divmod(1_000_000_000)
            Google::Protobuf::Duration.new(seconds: seconds, nanos: rem_nanos)
          end
        end
      end
    end
  end
end
