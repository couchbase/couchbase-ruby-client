# frozen_string_literal: true

#  Copyright 2020-2021 Couchbase, Inc.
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

require_relative "../test_helper"

require "rack"

require "active_support/all"
require "active_support/cache"
require "active_support/test_case"
require "active_support/testing/method_call_assertions"

require_relative "behaviors"

module Couchbase
  class CachingTest < ActiveSupport::TestCase
    include ActiveSupport::Testing::MethodCallAssertions
    include TestUtilities

    def lookup_store(options = {})
      ActiveSupport::Cache::Store.logger = Couchbase.logger || Logger.new($stderr)
      ActiveSupport::Cache.lookup_store(:couchbase_store, {
        connection_string: env.connection_string,
        username: env.username,
        password: env.password,
        bucket: env.bucket,
        namespace: @namespace,
        mutation_tracking: :all,
      }.merge(options))
    end

    def setup
      @namespace = "test-#{SecureRandom.hex}"

      @cache = lookup_store(expires_in: 300.seconds)
    end

    def teardown
      disconnect_store(@cache)
      disconnect_store(@peek) if defined?(@peek)
      disconnect_store(@store) if defined?(@store)
    end

    private

    # TODO(DC): We might need to add a way to do this on the CouchbaseStore API
    def disconnect_store(store)
      return unless store

      cluster = store.instance_variable_get(:@cluster)
      cluster&.disconnect
    end
  end

  class HealthyStoreTest < CachingTest
    include CacheDeleteMatchedBehavior
    include CacheIncrementDecrementBehavior
    include CacheInstrumentationBehavior
    include CacheStoreBehavior
    include CacheStoreCoderBehavior
    include CacheStoreVersionBehavior
    include EncodedKeyCacheBehavior
    include LocalCacheBehavior

    def setup
      super

      # for LocalCacheBehavior
      @peek = lookup_store(expires_in: 300.seconds)
    end
  end

  class UnavailableCouchbaseCluster < ::Couchbase::Cluster
    def self.connect(*)
      raise ::Couchbase::Error::UnambiguousTimeout
    end
  end

  class UnhealthyStoreTest < CachingTest
    include FailureSafetyBehavior

    private

    def emulating_unavailability
      old_client = ::Couchbase.send(:remove_const, :Cluster)
      ::Couchbase.const_set(:Cluster, UnavailableCouchbaseCluster)
      yield lookup_store
    ensure
      ::Couchbase.send(:remove_const, :Cluster)
      ::Couchbase.const_set(:Cluster, old_client)
    end
  end
end
