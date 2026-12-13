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

require 'google/protobuf/timestamp_pb'

require_relative '../shared_results'

module FIT
  module Performer
    module Commands
      module UserManager
        class Results < SharedResults
          UM = Protocol::SDK::Cluster::UserManager

          def self.as_get_user_result(return_result:, initiated:, &)
            as_user_manager_result(
              return_result: return_result,
              initiated: initiated,
              formatter: lambda { |res|
                UM::Result.new(get_user_result: UM::GetUserResult.new(user: to_user_and_metadata(res)))
              },
              &
            )
          end

          def self.as_get_all_users_result(return_result:, initiated:, &)
            as_user_manager_result(
              return_result: return_result,
              initiated: initiated,
              formatter: lambda { |res|
                UM::Result.new(get_all_users_result: UM::GetAllUsersResult.new(users: res.map { |u| to_user_and_metadata(u) }))
              },
              &
            )
          end

          def self.as_get_roles_result(return_result:, initiated:, &)
            as_user_manager_result(
              return_result: return_result,
              initiated: initiated,
              formatter: lambda { |res|
                UM::Result.new(get_roles_result: UM::GetRolesResult.new(roles: res.map { |r| to_role_and_description(r) }))
              },
              &
            )
          end

          def self.as_get_group_result(return_result:, initiated:, &)
            as_user_manager_result(
              return_result: return_result,
              initiated: initiated,
              formatter: lambda { |res|
                UM::Result.new(get_group_result: UM::GetGroupResult.new(group: to_group(res)))
              },
              &
            )
          end

          def self.as_get_all_groups_result(return_result:, initiated:, &)
            as_user_manager_result(
              return_result: return_result,
              initiated: initiated,
              formatter: lambda { |res|
                UM::Result.new(get_all_groups_result: UM::GetAllGroupsResult.new(groups: res.map { |g| to_group(g) }))
              },
              &
            )
          end

          def self.as_user_manager_result(return_result:, initiated:, formatter:)
            begin
              start_time = Process.clock_gettime(Process::CLOCK_MONOTONIC)
              result = yield
              end_time = Process.clock_gettime(Process::CLOCK_MONOTONIC)
            rescue StandardError => e
              return to_exception(error: e, initiated: initiated)
            end
            nanos = ((end_time - start_time) * (10**9)).round
            if return_result
              create_run_result(
                sdk_result: Protocol::SDK::Result.new(user_manager_result: formatter.call(result)),
                initiated: initiated,
                elapsed_nanos: nanos,
              )
            else
              to_success(elapsed_nanos: nanos, initiated: initiated)
            end
          end

          def self.to_role(role)
            kwargs = {name: role.name}
            kwargs[:bucket] = role.bucket unless role.bucket.nil?
            kwargs[:scope] = role.scope unless role.scope.nil?
            kwargs[:collection] = role.collection unless role.collection.nil?
            UM::Role.new(**kwargs)
          end

          def self.to_role_and_description(role)
            UM::RoleAndDescription.new(
              role: to_role(role),
              display_name: role.display_name || "",
              description: role.description || "",
            )
          end

          def self.to_origin(origin)
            kwargs = {type: origin.type}
            kwargs[:name] = origin.name unless origin.name.nil?
            UM::Origin.new(**kwargs)
          end

          def self.to_role_and_origins(role)
            UM::RoleAndOrigins.new(
              role: to_role(role),
              origins: (role.origins || []).map { |o| to_origin(o) },
            )
          end

          def self.to_user_and_metadata(user)
            proto_user = UM::User.new(
              username: user.username,
              display_name: user.display_name || "",
              groups: user.groups || [],
              roles: (user.roles || []).map { |r| to_role(r) },
            )
            kwargs = {
              domain: user.domain.upcase,
              user: proto_user,
              effective_roles: (user.effective_roles || []).map { |r| to_role_and_origins(r) },
              external_groups: user.external_groups || [],
            }
            unless user.password_changed.nil?
              kwargs[:password_changed] = Google::Protobuf::Timestamp.new(
                seconds: user.password_changed.tv_sec,
                nanos: user.password_changed.tv_nsec,
              )
            end
            UM::UserAndMetadata.new(**kwargs)
          end

          def self.to_group(group)
            kwargs = {
              name: group.name,
              roles: (group.roles || []).map { |r| to_role(r) },
            }
            kwargs[:description] = group.description unless group.description.nil?
            kwargs[:ldap_group_reference] = group.ldap_group_reference unless group.ldap_group_reference.nil?
            UM::Group.new(**kwargs)
          end
        end
      end
    end
  end
end
