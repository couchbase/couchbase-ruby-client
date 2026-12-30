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

require "couchbase"
require "digest/sha2"
require "active_support/cache"
require "active_support/core_ext/numeric/time"
require "active_support/core_ext/object/blank"

module ActiveSupport
  module Cache
    # A cache store implementation which stores data in Couchbase: https://couchbase.com
    #
    # * Local cache. Hot in-memory primary cache within block/middleware scope.
    # * +read_multi+ and +write_multi+ support.
    # * +delete_matched+ support using N1QL queries.
    # * +clear+ for erasing whole collection (optionally can flush the bucket).
    #
    # To use this store, add the select it in application config
    #
    #     config.cache_store = :couchbase_store, {
    #       connection_string: "couchbase://localhost",
    #       username: "app_cache_user",
    #       password: "s3cret",
    #       bucket: "app_cache"
    #     }
    #
    # +delete_matched+ and +clear+ query with +consistent_with+ the store's writes.
    # By default that covers the last write only, which leaves earlier writes to
    # other vBuckets out of the query until the index catches up. With
    # +mutation_tracking: :all+ the store keeps the newest mutation token of every
    # vBucket it wrote to, so both see every earlier write. It also accepts an
    # object that responds to +record(*tokens)+ and +mutation_state+.
    #
    # @see https://guides.rubyonrails.org/caching_with_rails.html#cache-stores
    class CouchbaseStore < Store
      MAX_KEY_BYTESIZE = 250
      DEFAULT_ERROR_HANDLER = lambda do |method:, returning:, exception:, logger: CouchbaseStore.logger|
        logger&.error { "CouchbaseStore: #{method} failed, returned #{returning.inspect}: #{exception.class}: #{exception.message}" }
      end

      # Default +mutation_tracking+: the token of the last write.
      class LastMutation
        def initialize
          @token = nil
        end

        def record(*tokens)
          latest = tokens.compact.max_by(&:sequence_number)
          @token = latest if latest
        end

        def mutation_state
          token = @token
          token && ::Couchbase::MutationState.new(token)
        end
      end

      # +mutation_tracking: :all+: the newest token of every vBucket written to,
      # at most one per vBucket however many writes there were.
      class AllMutations
        def initialize
          @tokens = {}
          @lock = Mutex.new
        end

        def record(*tokens)
          @lock.synchronize do
            tokens.compact.each do |token|
              key = [token.bucket_name, token.partition_id]
              known = @tokens[key]
              # After a failover the partition_uuid changes and sequence numbers
              # do not compare across it, so the token recorded last is kept.
              next if known && known.partition_uuid == token.partition_uuid && known.sequence_number >= token.sequence_number

              @tokens[key] = token
            end
          end
        end

        def mutation_state
          tokens = @lock.synchronize { @tokens.values }
          ::Couchbase::MutationState.new(*tokens) unless tokens.empty?
        end
      end

      # Advertise cache versioning support.
      def self.supports_cache_versioning?
        true
      end

      prepend Strategy::LocalCache

      def initialize(options = nil)
        super
        @error_handler = @options.delete(:error_handler) { DEFAULT_ERROR_HANDLER }
        @couchbase_options = {}
        @couchbase_options[:connection_string] =
          @options.delete(:connection_string) do
            raise ArgumentError, "Missing connection string for Couchbase cache store. Use :connection_string in the store options"
          end
        @couchbase_options[:username] =
          @options.delete(:username) do
            raise ArgumentError, "Missing username for Couchbase cache store. Use :username in the store options"
          end
        @couchbase_options[:password] =
          @options.delete(:password) do
            raise ArgumentError, "Missing password for Couchbase cache store. Use :password in the store options"
          end
        @couchbase_options[:bucket] =
          @options.delete(:bucket) { raise ArgumentError, "Missing bucket for Couchbase cache store. Use :bucket in the store options" }
        @couchbase_options[:scope] = @options.delete(:scope) if @options.key?(:scope)
        @couchbase_options[:collection] = @options.delete(:collection) if @options.key?(:collection)
        @mutations =
          case (tracking = @options.delete(:mutation_tracking) { :last })
          when :last, "last" then LastMutation.new
          when :all, "all" then AllMutations.new
          else
            unless tracking.respond_to?(:record) && tracking.respond_to?(:mutation_state)
              raise ArgumentError, "mutation_tracking must be :last, :all, or respond to #record and #mutation_state"
            end

            tracking
          end
      end

      def collection
        @collection ||= build_collection
      end

      def cluster
        @cluster ||= build_cluster
      end

      def inspect
        "#<#{self.class} options=#{options.inspect} collection=#{@collection.inspect}>"
      end

      # Deletes all entries with keys matching the regular expression.
      #
      # The +matcher+ must be valid pattern for N1QL +REGEXP_MATCHES+ function. More info at
      # https://docs.couchbase.com/server/current/n1ql/n1ql-language-reference/patternmatchingfun.html#section_regex_matches
      #
      # The query is consistent with the writes this store recorded, as selected by
      # +mutation_tracking+. With the default +:last+, keys written shortly before the
      # last write to other vBuckets might not be deleted. Writes by other processes
      # are not covered.
      #
      # Also this method assumes, that primary index created on the target bucket
      def delete_matched(matcher, _options = nil)
        pattern =
          case matcher
          when Regexp
            matcher.inspect[1..-2]
          when String
            matcher.tr("?", ".").gsub("*", ".*")
          else
            raise NotImplementedError, "Unable to convert #{matcher.inspect} to Regexp pattern"
          end
        operation_options = ::Couchbase::Options::Query(named_parameters: {"pattern" => pattern}, metrics: true)
        mutation_state = @mutations.mutation_state
        operation_options.consistent_with(mutation_state) if mutation_state
        begin
          result = cluster.query("DELETE FROM #{scope_qualifier} cache_store_ WHERE REGEXP_MATCHES(META(cache_store_).id, $pattern)",
                                 operation_options)
          result.meta_data.metrics.mutation_count
        rescue ::Couchbase::Error::ParsingFailure, ::Couchbase::Error::ServiceNotAvailable
          raise NotImplementedError, "The server does not support delete_matched operation"
        end
      end

      # Increments an integer value in the cache.
      #
      # Note that it uses binary collection interface, therefore will fail if the value is not
      # represented as ASCII-encoded number using +:raw+.
      def increment(name, amount = 1, expires_in: nil, initial: nil, **options)
        key = normalize_key(name, options)
        expires_in = expires_in.ceil if expires_in.is_a?(Float)
        instrument :increment, key, amount: amount do
          failsafe :increment do
            res = collection.binary.increment(
              key, ::Couchbase::Options::Increment(delta: amount, expiry: expires_in, initial: initial)
            )
            @mutations.record(res.mutation_token)
            res.content
          end
        end
      end

      # Decrements an integer value in the cache.
      #
      # Note that it uses binary collection interface, therefore will fail if the value is not
      # represented as ASCII-encoded number using +:raw+.
      #
      # Note that the counter represented by non-negative number on the server, and it will not
      # cycle to maximum integer when decrementing zero.
      def decrement(name, amount = 1, expires_in: nil, initial: nil, **options)
        key = normalize_key(name, options)
        expires_in = expires_in.ceil if expires_in.is_a?(Float)
        instrument :decrement, key, amount: amount do
          failsafe :decrement do
            res = collection.binary.decrement(
              key, ::Couchbase::Options::Decrement(delta: amount, expiry: expires_in, initial: initial)
            )
            @mutations.record(res.mutation_token)
            res.content
          end
        end
      end

      # Clears the entire cache. Be careful with this method since it could
      # affect other processes if shared cache is being used.
      #
      # When +use_flush+ option set to +true+ it will flush the bucket. Otherwise, it uses N1QL query
      # and relies on default index.
      def clear(options = nil, use_flush: false, **_options)
        use_flush ||= options[:use_flush] if options.is_a?(Hash)
        failsafe(:clear) do
          if use_flush
            cluster.buckets.flush_bucket(@couchbase_options[:bucket])
          else
            operation_options = ::Couchbase::Options::Query.new
            mutation_state = @mutations.mutation_state
            operation_options.consistent_with(mutation_state) if mutation_state
            cluster.query("DELETE FROM #{scope_qualifier}", operation_options)
          end
        end
      end

      private

      def deserialize_entry(payload, raw: false, **)
        if payload && raw
          Entry.new(payload, compress: false)
        else
          super(payload)
        end
      end

      def serialize_entry(entry, raw: false, **)
        if raw
          entry.value.to_s
        else
          super(entry, **)
        end
      end

      def serialize_entries(entries, **options)
        entries.transform_values do |entry|
          serialize_entry(entry, **options)
        end
      end

      # Reads an entry from the cache
      def read_entry(key, **)
        deserialize_entry(read_serialized_entry(key, **), **)
      end

      def read_serialized_entry(key, **)
        failsafe(:read_entry, returning: nil) do
          res = collection.get(key, ::Couchbase::Options::Get(transcoder: nil))
          res.content
        end
      end

      # Reads multiple entries from the cache implementation. Subclasses MAY
      # implement this method.
      def read_multi_entries(names, **options)
        return {} if names.empty?

        keys = names.map { |name| normalize_key(name, options) }
        return_value = {}
        failsafe(:read_multi_entries, returning: return_value) do
          results = collection.get_multi(keys, ::Couchbase::Options::GetMulti(transcoder: nil))
          results.each_with_index do |result, index|
            next unless result.success?

            entry = deserialize_entry(result.content, raw: options[:raw])
            unless entry.nil? || entry.expired? || entry.mismatched?(normalize_version(names[index], options))
              return_value[names[index]] = entry.value
            end
          end
          return_value
        end
      end

      # Writes an entry to the cache
      def write_entry(key, entry, raw: false, **)
        write_serialized_entry(key, serialize_entry(entry, raw: raw, **), raw: raw, **)
      end

      def write_serialized_entry(key, payload, expires_in: nil, race_condition_ttl: nil, raw: false, **)
        if race_condition_ttl && expires_in&.positive? && !raw
          # Add few minutes to expiry in the future to support race condition TTLs on read
          expires_in += 5.minutes
        end
        expires_in = expires_in.ceil if expires_in.is_a?(Float)
        failsafe(:write_entry, returning: false) do
          res = collection.upsert(key, payload, ::Couchbase::Options::Upsert(transcoder: nil, expiry: expires_in))
          @mutations.record(res.mutation_token)
          true
        end
      end

      def write_multi_entries(entries, **options)
        return 0 if entries.empty?

        return super if local_cache

        expires_in = options[:expires_in]
        if options[:race_condition_ttl] && expires_in&.positive?
          # Add few minutes to expiry in the future to support race condition TTLs on read
          expires_in += 5.minutes
        end
        expires_in = expires_in.ceil if expires_in.is_a?(Float)
        operation_options = ::Couchbase::Options::UpsertMulti(transcoder: nil, expiry: expires_in)
        failsafe(:write_multi_entries, returning: nil) do
          successful = collection.upsert_multi(serialize_entries(entries, **options), operation_options).select(&:success?)
          return 0 if successful.empty?

          @mutations.record(*successful.map(&:mutation_token))
          successful.count
        end
      end

      # Deletes an entry from the cache implementation. Subclasses must
      # implement this method.
      def delete_entry(key, **_options)
        failsafe(:delete_entry, returning: false) do
          res = collection.remove(key)
          @mutations.record(res.mutation_token)
          true
        end
      end

      # Deletes multiple entries in the cache. Returns the number of entries deleted.
      def delete_multi_entries(entries, **_options)
        return if entries.empty?

        failsafe(:delete_multi_entries, returning: nil) do
          successful = collection.remove_multi(entries).select(&:success?)
          return 0 if successful.empty?

          @mutations.record(*successful.map(&:mutation_token))
          successful.count
        end
      end

      def failsafe(method, returning: nil)
        yield
      rescue ::Couchbase::Error::CouchbaseError => e
        ActiveSupport.error_reporter&.report(e, handled: true, severity: :warning)
        @error_handler&.call(method: method, exception: e, returning: returning)
        returning
      end

      # Truncate keys that exceed 250 characters
      def normalize_key(key, options)
        truncate_key super
      end

      def truncate_key(key)
        if key && key.bytesize > MAX_KEY_BYTESIZE
          suffix = ":sha2:#{::Digest::SHA2.hexdigest(key)}"
          truncate_at = MAX_KEY_BYTESIZE - suffix.bytesize
          "#{key.byteslice(0, truncate_at).scrub('')}#{suffix}"
        else
          key
        end
      end

      # Connects to the Couchbase cluster
      def build_cluster
        ::Couchbase::Cluster.connect(
          @couchbase_options[:connection_string],
          ::Couchbase::Options::Cluster(authenticator: ::Couchbase::PasswordAuthenticator.new(
            @couchbase_options[:username], @couchbase_options[:password]
          )),
        )
      end

      # Connects to the Couchbase cluster, opens specified bucket and returns collection object.
      def build_collection
        bucket = cluster.bucket(@couchbase_options[:bucket])
        if @couchbase_options[:scope] && @couchbase_options[:collection]
          bucket.scope(@couchbase_options[:scope]).collection(@couchbase_options[:collection])
        else
          bucket.default_collection
        end
      end

      def scope_qualifier
        if @couchbase_options[:scope] && @couchbase_options[:collection]
          "`#{@couchbase_options[:bucket]}`.#{@couchbase_options[:scope]}.#{@couchbase_options[:collection]}"
        else
          "`#{@couchbase_options[:bucket]}`"
        end
      end
    end
  end
end
