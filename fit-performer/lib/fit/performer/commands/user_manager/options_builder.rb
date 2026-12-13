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

require_relative '../options_builder_base'

module FIT
  module Performer
    module Commands
      module UserManager
        class OptionsBuilder < OptionsBuilderBase
          def set_timeout
            if @raw_options.has_timeout?
              duration = @raw_options.timeout
              @options.timeout = (duration.seconds * 1000) + (duration.nanos / 1_000_000)
            end
            self
          end

          def set_domain
            @options.domain = @raw_options.domain_name.downcase if @raw_options.has_domain_name?
            self
          end
        end
      end
    end
  end
end
