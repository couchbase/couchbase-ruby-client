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

require_relative 'conversational_query/options_builder'
require_relative 'conversational_query/results'

module FIT
  module Performer
    module Commands
      module ConversationalQuery
        class Command
          def initialize(raw_cmd:, connection:, initiated:, return_result:, get_span_fn:)
            @raw_cmd = raw_cmd
            @connection = connection
            @initiated = initiated
            @return_result = return_result
            @get_span_fn = get_span_fn
          end

          def execute_command
            case @raw_cmd.command
            when :query
              execute_query(@raw_cmd.query)
            when :begin_chat
              execute_begin_chat(@raw_cmd.begin_chat)
            when :attach_chat
              execute_attach_chat(@raw_cmd.attach_chat)
            when :chat
              execute_chat_command(@raw_cmd.chat)
            else
              raise PerformerError, "Conversational query command `#{@raw_cmd.command}` not recognised"
            end
          end

          private

          def execute_query(query_cmd)
            Results.as_query_result(return_result: @return_result, initiated: @initiated, content_as: query_cmd.content_as) do
              keyspaces = OptionsBuilder.build_keyspaces(query_cmd.keyspaces)
              cq = @connection.cluster.conversational_query
              if query_cmd.has_options?
                builder = OptionsBuilder.new(
                  options: Couchbase::Options::ConversationalQuery.new,
                  raw_options: query_cmd.options,
                )
                builder.set_model_and_credential
                       .set_common_query_options(@get_span_fn)
                       .set_use_knowledge
                cq.query(query_cmd.prompt, keyspaces, builder.options)
              else
                cq.query(query_cmd.prompt, keyspaces)
              end
            end
          end

          def execute_begin_chat(begin_cmd)
            Results.as_handle_json(return_result: @return_result, initiated: @initiated) do
              keyspaces = OptionsBuilder.build_keyspaces(begin_cmd.keyspaces)
              cq = @connection.cluster.conversational_query
              chat =
                if begin_cmd.has_options?
                  builder = OptionsBuilder.new(
                    options: Couchbase::Options::ConversationalBeginChat.new,
                    raw_options: begin_cmd.options,
                  )
                  builder.set_model_and_credential
                         .set_inactivity_timeout
                         .set_use_knowledge
                         .set_timeout
                         .set_parent_span(@get_span_fn)
                  cq.begin_chat(keyspaces, builder.options)
                else
                  cq.begin_chat(keyspaces)
                end
              @connection.put_chat(begin_cmd.chat_ref, chat)
              chat.handle.to_json
            end
          end

          def execute_attach_chat(attach_cmd)
            Results.as_handle_json(return_result: @return_result, initiated: @initiated) do
              handle = Couchbase::ConversationalQueryChatHandle.from_json(attach_cmd.handle_json)
              cq = @connection.cluster.conversational_query
              chat =
                if attach_cmd.has_options?
                  builder = OptionsBuilder.new(
                    options: Couchbase::Options::ConversationalAttachChat.new,
                    raw_options: attach_cmd.options,
                  )
                  builder.set_model_and_credential
                  cq.attach_chat(handle, builder.options)
                else
                  cq.attach_chat(handle)
                end
              @connection.put_chat(attach_cmd.chat_ref, chat)
              chat.handle.to_json
            end
          end

          def execute_chat_command(chat_cmd)
            chat = @connection.get_chat(chat_cmd.chat_ref)
            case chat_cmd.command
            when :ask
              execute_ask(chat, chat_cmd.ask)
            when :pause
              execute_pause(chat, chat_cmd.pause)
            when :resume
              execute_resume(chat, chat_cmd.resume)
            when :end
              execute_end(chat, chat_cmd.end)
            when :handle
              Results.as_handle_json(return_result: @return_result, initiated: @initiated) do
                chat.handle.to_json
              end
            else
              raise PerformerError, "Conversational query chat command `#{chat_cmd.command}` not recognised"
            end
          end

          def execute_ask(chat, ask)
            Results.as_query_result(return_result: @return_result, initiated: @initiated, content_as: ask.content_as) do
              if ask.has_options?
                builder = OptionsBuilder.new(
                  options: Couchbase::Options::ConversationalAsk.new,
                  raw_options: ask.options,
                )
                builder.set_common_query_options(@get_span_fn)
                chat.ask(ask.prompt, builder.options)
              else
                chat.ask(ask.prompt)
              end
            end
          end

          def execute_pause(chat, pause)
            Results.as_meta_data(return_result: @return_result, initiated: @initiated) do
              if pause.has_options?
                builder = OptionsBuilder.new(
                  options: Couchbase::Options::ConversationalPause.new,
                  raw_options: pause.options,
                )
                builder.set_summarize
                       .set_timeout
                       .set_parent_span(@get_span_fn)
                chat.pause(builder.options)
              else
                chat.pause
              end
            end
          end

          def execute_resume(chat, resume)
            Results.as_meta_data(return_result: @return_result, initiated: @initiated) do
              if resume.has_options?
                builder = OptionsBuilder.new(
                  options: Couchbase::Options::ConversationalResume.new,
                  raw_options: resume.options,
                )
                builder.set_timeout
                       .set_parent_span(@get_span_fn)
                chat.resume(builder.options)
              else
                chat.resume
              end
            end
          end

          def execute_end(chat, end_cmd)
            Results.as_meta_data(return_result: @return_result, initiated: @initiated) do
              if end_cmd.has_options?
                builder = OptionsBuilder.new(
                  options: Couchbase::Options::ConversationalEnd.new,
                  raw_options: end_cmd.options,
                )
                builder.set_timeout
                       .set_parent_span(@get_span_fn)
                chat.end(builder.options)
              else
                chat.end
              end
            end
          end
        end

        def self.build_command(raw_cmd, connection, cmd_kwargs)
          Command.new(raw_cmd: raw_cmd, connection: connection, **cmd_kwargs)
        end
      end
    end
  end
end
