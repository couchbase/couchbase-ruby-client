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

require 'couchbase/management/user_manager'

require_relative 'user_manager/options_builder'
require_relative 'user_manager/results'

module FIT
  module Performer
    module Commands
      module UserManager
        class Command
          def initialize(raw_cmd:, cluster:, initiated:, return_result:, get_span_fn:)
            @raw_cmd = raw_cmd
            @manager = cluster.users
            @initiated = initiated
            @return_result = return_result
            @get_span_fn = get_span_fn
          end

          def execute_command
            cmd_type = @raw_cmd.command
            cmd = @raw_cmd.public_send(cmd_type)

            case cmd_type
            when :get_user
              execute_get_user(cmd)
            when :get_all_users
              execute_get_all_users(cmd)
            when :upsert_user
              execute_upsert_user(cmd)
            when :drop_user
              execute_drop_user(cmd)
            when :get_roles
              execute_get_roles(cmd)
            when :get_group
              execute_get_group(cmd)
            when :get_all_groups
              execute_get_all_groups(cmd)
            when :upsert_group
              execute_upsert_group(cmd)
            when :drop_group
              execute_drop_group(cmd)
            when :change_password
              execute_change_password(cmd)
            else
              raise PerformerError, "User management command `#{cmd_type}` not supported"
            end
          end

          private

          def execute_get_user(cmd)
            Results.as_get_user_result(return_result: @return_result, initiated: @initiated) do
              args = [cmd.username]
              args << build_domain_options(Couchbase::Management::Options::User::GetUser.new, cmd.options) if cmd.has_options?
              @manager.get_user(*args)
            end
          end

          def execute_get_all_users(cmd)
            Results.as_get_all_users_result(return_result: @return_result, initiated: @initiated) do
              args = []
              args << build_domain_options(Couchbase::Management::Options::User::GetAllUsers.new, cmd.options) if cmd.has_options?
              @manager.get_all_users(*args)
            end
          end

          def execute_upsert_user(cmd)
            SharedResults.as_success(initiated: @initiated) do
              args = [build_user(cmd.user)]
              args << build_domain_options(Couchbase::Management::Options::User::UpsertUser.new, cmd.options) if cmd.has_options?
              @manager.upsert_user(*args)
            end
          end

          def execute_drop_user(cmd)
            SharedResults.as_success(initiated: @initiated) do
              args = [cmd.username]
              args << build_domain_options(Couchbase::Management::Options::User::DropUser.new, cmd.options) if cmd.has_options?
              @manager.drop_user(*args)
            end
          end

          def execute_get_roles(cmd)
            Results.as_get_roles_result(return_result: @return_result, initiated: @initiated) do
              args = []
              args << build_base_options(Couchbase::Management::Options::User::GetRoles.new, cmd.options) if cmd.has_options?
              @manager.get_roles(*args)
            end
          end

          def execute_get_group(cmd)
            Results.as_get_group_result(return_result: @return_result, initiated: @initiated) do
              args = [cmd.group_name]
              args << build_base_options(Couchbase::Management::Options::User::GetGroup.new, cmd.options) if cmd.has_options?
              @manager.get_group(*args)
            end
          end

          def execute_get_all_groups(cmd)
            Results.as_get_all_groups_result(return_result: @return_result, initiated: @initiated) do
              args = []
              args << build_base_options(Couchbase::Management::Options::User::GetAllGroups.new, cmd.options) if cmd.has_options?
              @manager.get_all_groups(*args)
            end
          end

          def execute_upsert_group(cmd)
            SharedResults.as_success(initiated: @initiated) do
              args = [build_group(cmd.group)]
              args << build_base_options(Couchbase::Management::Options::User::UpsertGroup.new, cmd.options) if cmd.has_options?
              @manager.upsert_group(*args)
            end
          end

          def execute_drop_group(cmd)
            SharedResults.as_success(initiated: @initiated) do
              args = [cmd.group_name]
              args << build_base_options(Couchbase::Management::Options::User::DropGroup.new, cmd.options) if cmd.has_options?
              @manager.drop_group(*args)
            end
          end

          def execute_change_password(cmd)
            SharedResults.as_success(initiated: @initiated) do
              args = [cmd.new_password]
              args << build_base_options(Couchbase::Management::Options::User::ChangePassword.new, cmd.options) if cmd.has_options?
              @manager.change_password(*args)
            end
          end

          def build_base_options(options, raw_options)
            OptionsBuilder.new(options: options, raw_options: raw_options)
                          .set_timeout
                          .set_parent_span(@get_span_fn)
                          .options
          end

          def build_domain_options(options, raw_options)
            OptionsBuilder.new(options: options, raw_options: raw_options)
                          .set_timeout
                          .set_parent_span(@get_span_fn)
                          .set_domain
                          .options
          end

          def build_role(proto_role)
            Couchbase::Management::Role.new do |r|
              r.name = proto_role.name
              r.bucket = proto_role.bucket if proto_role.has_bucket?
              r.scope = proto_role.scope if proto_role.has_scope?
              r.collection = proto_role.collection if proto_role.has_collection?
            end
          end

          def build_user(proto_user)
            Couchbase::Management::User.new do |u|
              u.username = proto_user.username
              u.display_name = proto_user.display_name
              u.groups = proto_user.groups.to_a
              u.roles = proto_user.roles.map { |r| build_role(r) }
              u.password = proto_user.password if proto_user.has_password?
            end
          end

          def build_group(proto_group)
            Couchbase::Management::Group.new do |g|
              g.name = proto_group.name
              g.description = proto_group.description if proto_group.has_description?
              g.roles = proto_group.roles.map { |r| build_role(r) }
              g.ldap_group_reference = proto_group.ldap_group_reference if proto_group.has_ldap_group_reference?
            end
          end
        end

        def self.build_command(raw_cmd, cluster, cmd_kwargs)
          Command.new(raw_cmd: raw_cmd, cluster: cluster, **cmd_kwargs)
        end
      end
    end
  end
end
