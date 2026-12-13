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

require "couchbase/errors"
require "couchbase/collection_options"
require "couchbase/binary_collection"
require "couchbase/key_value_scan"
require "couchbase/get_replica_strategy"

module Couchbase
  # Provides access to all collection APIs
  class Collection
    attr_reader :bucket_name
    attr_reader :scope_name
    attr_reader :name

    alias inspect to_s

    # @param [Couchbase::Backend] backend
    # @param [String] bucket_name name of the bucket
    # @param [String] scope_name name of the scope
    # @param [String] collection_name name of the collection
    # @param [Observability::Wrapper] observability wrapper containing tracer and meter
    #
    # @api private
    def initialize(backend, bucket_name, scope_name, collection_name, observability)
      @backend = backend
      @bucket_name = bucket_name
      @scope_name = scope_name
      @name = collection_name
      @observability = observability
    end

    # Provides access to the binary APIs, not used for JSON documents
    #
    # @return [BinaryCollection]
    def binary
      BinaryCollection.new(self)
    end

    # @return [Management::CollectionQueryIndexManager]
    def query_indexes
      Management::CollectionQueryIndexManager.new(@backend, @bucket_name, @scope_name, @name, @observability)
    end

    # Fetches the full document from the collection
    #
    # @param [String] id the document id which is used to uniquely identify it
    # @param [Options::Get] options request customization
    #
    # @example Get document contents
    #   res = collection.get("customer123")
    #   res.content["addresses"]
    #
    #   # {"billing"=>
    #   #   {"line1"=>"123 Any Street", "line2"=>"Anytown", "country"=>"United Kingdom"},
    #   #  "delivery"=>
    #   #   {"line1"=>"123 Any Street", "line2"=>"Anytown", "country"=>"United Kingdom"}}
    #
    # @example Get partial document using projections
    #   res = collection.get("customer123", Options::Get(projections: ["name", "addresses.billing"]))
    #   res.content
    #
    #   # {"addresses"=>
    #   #    {"billing"=>
    #   #      {"country"=>"United Kingdom",
    #   #       "line1"=>"123 Any Street",
    #   #       "line2"=>"Anytown"}},
    #   #   "name"=>"Douglas Reynholm"}
    #
    # @return [GetResult]
    def get(id, options = Options::Get::DEFAULT)
      @observability.record_operation(Observability::OP_GET, options.parent_span, self, :kv) do |obs_handler|
        resp = if options.need_projected_get?
                 @backend.document_get_projected(bucket_name, @scope_name, @name, id, options.to_backend, obs_handler)
               else
                 @backend.document_get(bucket_name, @scope_name, @name, id, options.to_backend, obs_handler)
               end
        GetResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.flags = resp[:flags]
          res.encoded = resp[:content]
          res.expiry = resp[:expiry] if resp.key?(:expiry)
        end
      end
    end

    # Fetches multiple documents from the collection.
    #
    # @note that it will not generate {Error::DocumentNotFound} exceptions in this case. The caller should check
    #  {GetResult#error} property of the result
    #
    # @param [Array<String>] ids the array of document identifiers
    # @param [Options::GetMulti] options request customization
    #
    # @example Fetch "foo" and "bar" in a batch
    #   res = collection.get(["foo", "bar"], Options::GetMulti(timeout: 3_000))
    #   res[0].content #=> content of "foo"
    #   res[1].content #=> content of "bar"
    #
    # @return [Array<GetResult>]
    def get_multi(ids, options = Options::GetMulti::DEFAULT)
      @observability.record_operation(Observability::OP_GET_MULTI, options.parent_span, self, :kv) do |_obs_handler|
        resp = @backend.document_get_multi(ids.map { |id| [bucket_name, @scope_name, @name, id] }, options.to_backend)
        resp.map do |entry|
          GetResult.new do |res|
            res.transcoder = options.transcoder
            res.id = entry[:id]
            res.cas = entry[:cas]
            res.flags = entry[:flags]
            res.encoded = entry[:content]
            res.error = entry[:error]
          end
        end
      end
    end

    # Fetches the full document and write-locks it for the given duration
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Integer, #in_seconds] lock_time how long to lock the document (values over 30 seconds will be capped)
    # @param [Options::GetAndLock] options request customization
    #
    # @example Retrieve document and lock for 10 seconds
    #   collection.get_and_lock("customer123", 10, Options::GetAndLock(timeout: 3_000))
    #
    # @example Update document pessimistically
    #   res = collection.get_and_lock("customer123", 10)
    #   user_data = res.content
    #   user_data["admin"] = true
    #   collection.replace("user", user_data, Options::Upsert(cas: res.cas))
    #
    # @return [GetResult]
    def get_and_lock(id, lock_time, options = Options::GetAndLock::DEFAULT)
      @observability.record_operation(Observability::OP_GET_AND_LOCK, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_get_and_lock(bucket_name, @scope_name, @name, id,
                                              lock_time.respond_to?(:in_seconds) ? lock_time.in_seconds : lock_time,
                                              options.to_backend, obs_handler)
        GetResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.flags = resp[:flags]
          res.encoded = resp[:content]
        end
      end
    end

    # Fetches a full document and resets its expiration time to the duration provided
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Integer, #in_seconds, Time] expiry the new expiration time for the document
    # @param [Options::GetAndTouch] options request customization
    #
    # @example Retrieve document and prolong its expiration for another 10 seconds
    #   collection.get_and_touch("customer123", 10)
    #
    # @return [GetResult]
    def get_and_touch(id, expiry, options = Options::GetAndTouch::DEFAULT)
      @observability.record_operation(Observability::OP_GET_AND_TOUCH, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_get_and_touch(bucket_name, @scope_name, @name, id,
                                               Utils::Time.extract_expiry_time(expiry),
                                               options.to_backend, obs_handler)
        GetResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.flags = resp[:flags]
          res.encoded = resp[:content]
        end
      end
    end

    # Reads from all available replicas and the active node and returns the results
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Options::GetAllReplicas] options request customization
    #
    # @return [Array<GetReplicaResult>]
    def get_all_replicas(id, options = Options::GetAllReplicas::DEFAULT)
      @observability.record_operation(Observability::OP_GET_ALL_REPLICAS, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_get_all_replicas(@bucket_name, @scope_name, @name, id, options.to_backend, obs_handler)
        resp.map do |entry|
          GetReplicaResult.new do |res|
            res.transcoder = options.transcoder
            res.cas = entry[:cas]
            res.flags = entry[:flags]
            res.encoded = entry[:content]
            res.is_replica = entry[:is_replica]
          end
        end
      end
    end

    # Reads the document from the replica the strategy selects.
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [GetReplicaStrategy] strategy selects the replica to read from
    # @param [Options::GetReplica] options request customization
    #
    # @example Read the document from the second replica
    #   res = collection.get_replica("airline_10", GetReplicaStrategy.from_index(:second))
    #   res.replica? #=> true
    #   res.content["name"]
    #
    # @raise [Error::DocumentNotFoundOnReplica] if the replica does not hold the document
    # @raise [Error::ReplicaIndexOutOfBounds] if the bucket is not configured with the requested replica
    # @raise [Error::ReplicaIndexCurrentlyUnavailable] if the vbucket map places the requested replica on no node
    # @raise [Error::UnambiguousTimeout] if the replica does not answer before the timeout
    # @raise [Error::FeatureNotAvailable] over +couchbase2://+, which does not carry the operation
    #
    # @since 3.9.0
    #
    # @return [GetReplicaResult]
    def get_replica(id, strategy, options = Options::GetReplica::DEFAULT)
      @observability.record_operation(Observability::OP_GET_REPLICA, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_get_replica(@bucket_name, @scope_name, @name, id, strategy.to_backend,
                                             options.to_backend, obs_handler)
        GetReplicaResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.flags = resp[:flags]
          res.encoded = resp[:content]
          res.is_replica = true
        end
      end
    end

    # Reads all available replicas and active, and returns the first found.
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Options::GetAnyReplica] options request customization
    #
    # @example Get document contents
    #   res = collection.get_any_replica("customer123")
    #   res.replica? #=> true when a replica answered first, false for the active copy
    #   res.content["addresses"]
    #
    #   # {"billing"=>
    #   #   {"line1"=>"123 Any Street", "line2"=>"Anytown", "country"=>"United Kingdom"},
    #   #  "delivery"=>
    #   #   {"line1"=>"123 Any Street", "line2"=>"Anytown", "country"=>"United Kingdom"}}
    #
    #
    # @return [GetReplicaResult]
    def get_any_replica(id, options = Options::GetAnyReplica::DEFAULT)
      @observability.record_operation(Observability::OP_GET_ANY_REPLICA, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_get_any_replica(@bucket_name, @scope_name, @name, id, options.to_backend, obs_handler)
        GetReplicaResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.flags = resp[:flags]
          res.encoded = resp[:content]
          res.is_replica = resp[:is_replica]
        end
      end
    end

    # Checks if the given document ID exists on the active partition.
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Options::Exists] options request customization
    #
    # @example Check if the document exists without fetching its contents
    #   res = collection.exists("customer123")
    #   res.exists? #=> true
    #
    # @return [ExistsResult]
    def exists(id, options = Options::Exists::DEFAULT)
      @observability.record_operation(Observability::OP_EXISTS, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_exists(bucket_name, @scope_name, @name, id, options.to_backend, obs_handler)
        ExistsResult.new do |res|
          res.deleted = resp[:deleted]
          res.exists = resp[:exists]
          res.expiry = resp[:expiry]
          res.flags = resp[:flags]
          res.sequence_number = resp[:sequence_number]
          res.datatype = resp[:datatype]
          res.cas = resp[:cas]
        end
      end
    end

    # Removes a document from the collection
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Options::Remove] options request customization
    #
    # @example Remove the document in collection
    #   res = collection.remove("customer123")
    #   res.cas #=> 241994216651798
    #
    # @example Remove the document in collection, but apply optimistic lock
    #   res = collection.upsert("mydoc", {"foo" => 42})
    #   res.cas #=> 7751414725654
    #
    #   begin
    #     res = collection.remove("mydoc", Options::Remove(cas: 3735928559))
    #   rescue Error::CasMismatch
    #     puts "Failed to remove the document, it might be changed by other application"
    #   end
    #
    # @return [MutationResult]
    def remove(id, options = Options::Remove::DEFAULT)
      @observability.record_operation(Observability::OP_REMOVE, options.parent_span, self, :kv) do |obs_handler|
        obs_handler.add_durability_level(options.durability_level)
        resp = @backend.document_remove(bucket_name, @scope_name, @name, id, options.to_backend, obs_handler)
        MutationResult.new do |res|
          res.cas = resp[:cas]
          res.mutation_token = extract_mutation_token(resp)
        end
      end
    end

    # Removes a list of the documents from the collection
    #
    # @note that it will not generate {Error::DocumentNotFound} or {Error::CasMismatch} exceptions in this case.
    #  The caller should check {MutationResult#error} property of the result
    #
    # @param [Array<String, Array>] ids the array of document ids, or ID/CAS pairs +[String,Integer]+
    # @param [Options::RemoveMulti] options request customization
    #
    # @example Remove two documents in collection. For "mydoc" apply optimistic lock
    #   res = collection.upsert("mydoc", {"foo" => 42})
    #   res.cas #=> 7751414725654
    #
    #   res = collection.remove_multi(["foo", ["mydoc", res.cas]])
    #   if res[1].error.is_a?(Error::CasMismatch)
    #     puts "Failed to remove the document, it might be changed by other application"
    #   end
    #
    # @return [Array<MutationResult>]
    def remove_multi(ids, options = Options::RemoveMulti::DEFAULT)
      @observability.record_operation(Observability::OP_REMOVE_MULTI, options.parent_span, self, :kv) do |obs_handler|
        obs_handler.add_durability_level(options.durability_level)
        resp = @backend.document_remove_multi(bucket_name, @scope_name, @name, ids.map do |id|
          case id
          when String
            [id, nil]
          when Array
            id
          else
            raise ArgumentError, "id argument of remove_multi must be a String or Array<String, Integer>, given: #{id.inspect}"
          end
        end, options.to_backend)
        resp.map do |entry|
          MutationResult.new do |res|
            res.cas = entry[:cas]
            res.mutation_token = extract_mutation_token(entry)
            res.error = entry[:error]
            res.id = entry[:id]
          end
        end
      end
    end

    # Inserts a full document which does not exist yet
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Object] content the document content to insert
    # @param [Options::Insert] options request customization
    #
    # @example Insert new document in collection
    #   res = collection.insert("mydoc", {"foo" => 42}, Options::Insert(expiry: 20))
    #   res.cas #=> 242287264414742
    #
    # @example Handle error when the document already exists
    #   collection.exists("mydoc").exists? #=> true
    #   begin
    #     res = collection.insert("mydoc", {"foo" => 42})
    #   rescue Error::DocumentExists
    #     puts "Failed to insert the document, it already exists in the collection"
    #   end
    #
    # @return [MutationResult]
    def insert(id, content, options = Options::Insert::DEFAULT)
      @observability.record_operation(Observability::OP_INSERT, options.parent_span, self, :kv) do |obs_handler|
        obs_handler.add_durability_level(options.durability_level)
        blob, flags = encode_content(content, options, obs_handler)
        resp = @backend.document_insert(bucket_name, @scope_name, @name, id, blob, flags, options.to_backend, obs_handler)
        MutationResult.new do |res|
          res.cas = resp[:cas]
          res.mutation_token = extract_mutation_token(resp)
        end
      end
    end

    # Upserts (inserts or updates) a full document which might or might not exist yet
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Object] content the document content to upsert
    # @param [Options::Upsert] options request customization
    #
    # @example Upsert new document in collection
    #   res = collection.upsert("mydoc", {"foo" => 42}, Options::Upsert(expiry: 20))
    #   res.cas #=> 242287264414742
    #
    # @return [MutationResult]
    def upsert(id, content, options = Options::Upsert::DEFAULT)
      @observability.record_operation(Observability::OP_UPSERT, options.parent_span, self, :kv) do |obs_handler|
        obs_handler.add_durability_level(options.durability_level)
        blob, flags = encode_content(content, options, obs_handler)
        resp = @backend.document_upsert(bucket_name, @scope_name, @name, id, blob, flags, options.to_backend, obs_handler)
        MutationResult.new do |res|
          res.cas = resp[:cas]
          res.mutation_token = extract_mutation_token(resp)
        end
      end
    end

    # Upserts (inserts or updates) a list of documents which might or might not exist yet
    #
    # @note that it will not generate exceptions in this case. The caller should check {MutationResult#error} property of the
    #  result
    #
    # @param [Array<Array>] id_content array of tuples +String,Object+, where first entry treated as document key,
    #   and the second as value to upsert.
    # @param [Options::UpsertMulti] options request customization
    #
    # @example Upsert two documents with IDs "foo" and "bar" into a collection
    #   res = collection.upsert_multi([
    #     "foo", {"foo" => 42},
    #     "bar", {"bar" => "some value"}
    #   ])
    #   res[0].cas #=> 7751414725654
    #   res[1].cas #=> 7751418925851
    #
    # @return [Array<MutationResult>]
    def upsert_multi(id_content, options = Options::UpsertMulti::DEFAULT)
      @observability.record_operation(Observability::OP_UPSERT, options.parent_span, self, :kv) do |obs_handler|
        encoded_id_content = encode_content_multi(id_content, options, obs_handler)
        resp = @backend.document_upsert_multi(bucket_name, @scope_name, @name, encoded_id_content, options.to_backend)
        resp.map do |entry|
          MutationResult.new do |res|
            res.cas = entry[:cas]
            res.mutation_token = extract_mutation_token(entry)
            res.error = entry[:error]
            res.id = entry[:id]
          end
        end
      end
    end

    # Replaces a full document which already exists
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Object] content the document content to upsert
    # @param [Options::Replace] options request customization
    #
    # @example Replace new document in collection with optimistic locking
    #   res = collection.get("mydoc")
    #   res = collection.replace("mydoc", {"foo" => 42}, Options::Replace(cas: res.cas))
    #   res.cas #=> 242287264414742
    #
    # @return [MutationResult]
    def replace(id, content, options = Options::Replace::DEFAULT)
      @observability.record_operation(Observability::OP_REPLACE, options.parent_span, self, :kv) do |obs_handler|
        obs_handler.add_durability_level(options.durability_level)
        blob, flags = encode_content(content, options, obs_handler)
        resp = @backend.document_replace(bucket_name, @scope_name, @name, id, blob, flags, options.to_backend, obs_handler)
        MutationResult.new do |res|
          res.cas = resp[:cas]
          res.mutation_token = extract_mutation_token(resp)
        end
      end
    end

    # Update the expiration of the document with the given id
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Integer, #in_seconds, Time] expiry new expiration time for the document
    # @param [Options::Touch] options request customization
    #
    # @example Reset expiration timer for document to 30 seconds
    #   res = collection.touch("customer123", 30)
    #
    # @return [MutationResult]
    def touch(id, expiry, options = Options::Touch::DEFAULT)
      @observability.record_operation(Observability::OP_TOUCH, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_touch(bucket_name, @scope_name, @name, id,
                                       Utils::Time.extract_expiry_time(expiry),
                                       options.to_backend, obs_handler)
        MutationResult.new do |res|
          res.cas = resp[:cas]
        end
      end
    end

    # Unlocks a document if it has been locked previously
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Integer] cas CAS value which is needed to unlock the document
    # @param [Options::Unlock] options request customization
    #
    # @example Lock (pessimistically) and unlock document
    #   res = collection.get_and_lock("customer123", 10)
    #   collection.unlock("customer123", res.cas)
    #
    # @return [void]
    #
    # @raise [Error::DocumentNotFound]
    def unlock(id, cas, options = Options::Unlock::DEFAULT)
      @observability.record_operation(Observability::OP_UNLOCK, options.parent_span, self, :kv) do |obs_handler|
        @backend.document_unlock(bucket_name, @scope_name, @name, id, cas, options.to_backend, obs_handler)
      end
    end

    # Performs lookups to document fragments
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Array<LookupInSpec>] specs the list of specifications which describe the types of the lookups to perform
    # @param [Options::LookupIn] options request customization
    #
    # @example Get list of IDs of completed purchases
    #   lookup_specs = [
    #     LookupInSpec::get("purchases.complete")
    #   ]
    #   collection.lookup_in("customer123", lookup_specs)
    #
    # @example Retrieve country name and check if pending purchases array is empty
    #   collection.lookup_in "customer123", [
    #     LookupInSpec.get("addresses.delivery.country"),
    #     LookupInSpec.exists("purchases.pending[-1]"),
    #   ]
    # @return [LookupInResult]
    def lookup_in(id, specs, options = Options::LookupIn::DEFAULT)
      @observability.record_operation(Observability::OP_LOOKUP_IN, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_lookup_in(
          bucket_name, @scope_name, @name, id,
          specs.map do |s|
            {
              opcode: s.type,
              xattr: s.xattr?,
              path: s.path,
            }
          end, options.to_backend, obs_handler
        )
        LookupInResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.deleted = resp[:deleted]
          res.encoded = resp[:fields].map do |field|
            SubDocumentField.new do |f|
              f.exists = field[:exists]
              f.index = field[:index]
              f.path = field[:path]
              f.value = field[:value]
              f.error = field[:error]
            end
          end
        end
      end
    end

    # Performs lookups to document fragments. Reads from the active node and all available replicas and returns the
    # first result found
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Array<LookupInSpec>] specs the list of specifications which describe the types of the lookups to perform
    # @param [Options::LookupInAnyReplica] options request customization
    #
    # @return [LookupInReplicaResult]
    #
    # @raise [Error::DocumentIrretrievable]
    # @raise [Error::Timeout]
    # @raise [Error::CouchbaseError]
    # @raise [Error::FeatureNotAvailable]
    def lookup_in_any_replica(id, specs, options = Options::LookupInAnyReplica::DEFAULT)
      @observability.record_operation(Observability::OP_LOOKUP_IN_ANY_REPLICA, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_lookup_in_any_replica(
          bucket_name, @scope_name, @name, id,
          specs.map do |s|
            {
              opcode: s.type,
              xattr: s.xattr?,
              path: s.path,
            }
          end, options.to_backend, obs_handler
        )
        extract_lookup_in_replica_result(resp, options)
      end
    end

    # Performs lookups to document fragments. Reads from the active node and all available replicas and returns all of
    # the results
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Array<LookupInSpec>] specs the list of specifications which describe the types of the lookups to perform
    # @param [Options::LookupInAllReplicas] options request customization
    #
    # @return [Array<LookupInReplicaResult>]
    #
    # @raise [Error::DocumentNotFound]
    # @raise [Error::Timeout]
    # @raise [Error::CouchbaseError]
    # @raise [Error::FeatureNotAvailable]
    def lookup_in_all_replicas(id, specs, options = Options::LookupInAllReplicas::DEFAULT)
      @observability.record_operation(Observability::OP_LOOKUP_IN_ALL_REPLICAS, options.parent_span, self, :kv) do |obs_handler|
        resp = @backend.document_lookup_in_all_replicas(
          bucket_name, @scope_name, @name, id,
          specs.map do |s|
            {
              opcode: s.type,
              xattr: s.xattr?,
              path: s.path,
            }
          end, options.to_backend, obs_handler
        )
        resp.map do |entry|
          extract_lookup_in_replica_result(entry, options)
        end
      end
    end

    # Performs mutations to document fragments
    #
    # @param [String] id the document id which is used to uniquely identify it.
    # @param [Array<MutateInSpec>] specs the list of specifications which describe the types of the lookups to perform
    # @param [Options::MutateIn] options request customization
    #
    # @example Append number into subarray of the document
    #   mutation_specs = [
    #     MutateInSpec::array_append("purchases.complete", [42])
    #   ]
    #   collection.mutate_in("customer123", mutation_specs, Options::MutateIn(expiry: 10))
    #
    # @example Write meta attribute, remove array entry and replace email field
    #   collection.mutate_in("customer123", [
    #     MutateInSpec.upsert("_framework.model_type", "Customer").xattr,
    #     MutateInSpec.remove("addresses.billing[2]"),
    #     MutateInSpec.replace("email", "dougr96@hotmail.com"),
    #   ])
    #
    # @return [MutateInResult]
    def mutate_in(id, specs, options = Options::MutateIn::DEFAULT)
      @observability.record_operation(Observability::OP_MUTATE_IN, options.parent_span, self, :kv) do |obs_handler|
        obs_handler.add_durability_level(options.durability_level)
        resp = @backend.document_mutate_in(
          bucket_name, @scope_name, @name, id,
          specs.map do |s|
            {
              opcode: s.type,
              path: s.path,
              param: s.param,
              xattr: s.xattr?,
              expand_macros: s.expand_macros?,
              create_path: s.create_path?,
            }
          end, options.to_backend, obs_handler
        )
        MutateInResult.new do |res|
          res.transcoder = options.transcoder
          res.cas = resp[:cas]
          res.deleted = resp[:deleted]
          res.mutation_token = extract_mutation_token(resp)
          res.encoded = resp[:fields].map do |field|
            SubDocumentField.new do |f|
              f.index = field[:index]
              f.path = field[:path]
              f.value = field[:value]
            end
          end
        end
      end
    end

    # Performs a key-value scan operation on the collection
    #
    # @param [RangeScan, PrefixScan, SamplingScan] scan_type the type of the scan
    # @param [Options::Scan] options request customization
    #
    # @return [ScanResults]
    #
    # @example Get a sample of up to 5 documents from the collection and store their IDs in an array
    #   result = collection.scan(SamplingScan.new(5), Options::Scan.new(ids_only: true))
    #   ids = result.map { |item| item.id }
    #
    # @example Get all documents whose ID starts with 'customer_1' and output their content
    #   result = collection.scan(PrefixScan.new("customer_1"))
    #   result.each { |item| puts item.content }
    #
    # @example Get all documents with ID between 'customer_1' and 'customer_2', excluding 'customer_2' and output their content
    #   result = collection.scan(RangeScan.new(
    #     from: ScanTerm.new("customer_1"),
    #     to: ScanTerm.new("customer_2", exclusive: true)
    #   ))
    #   result.each { |item| puts item.content }
    #
    # @note
    #   Use this API for low concurrency batch queries where latency is not a critical as the system may have to scan
    #   a lot of documents to find the matching documents. For low latency range queries, it is recommended that you use
    #   SQL++ with the necessary indexes.
    def scan(scan_type, options = Options::Scan::DEFAULT)
      obs_handler = @observability.start_operation(Observability::OP_SCAN, options.parent_span, self, :kv)
      transferred = false
      begin
        core_scan_result = @backend.document_scan_create(
          @bucket_name, @scope_name, @name, scan_type.to_backend, options.to_backend, obs_handler
        )
        res = ScanResults.new(
          core_scan_result: core_scan_result,
          transcoder: options.transcoder,
          obs_handler: obs_handler,
        )
        transferred = true
        res
      rescue Exception => e # rubocop:disable Lint/RescueException
        obs_handler.add_error(e)
        raise
      ensure
        obs_handler.finish unless transferred
      end
    end

    private

    def encode_content(content, options, obs_handler)
      return [content, 0] unless options.transcoder

      obs_handler.with_request_encoding_span do
        options.transcoder.encode(content)
      end
    end

    def encode_content_multi(id_content_pairs, options, obs_handler)
      unless options.transcoder
        return id_content_pairs.map do |(id, content)|
          [id, content, 0]
        end
      end

      obs_handler.with_request_encoding_span do
        id_content_pairs.map do |(id, content)|
          blob, flags = options.transcoder.encode(content)
          [id, blob, flags]
        end
      end
    end

    def extract_mutation_token(resp)
      return unless resp.key?(:mutation_token)

      MutationToken.new do |token|
        token.partition_id = resp[:mutation_token][:partition_id]
        token.partition_uuid = resp[:mutation_token][:partition_uuid]
        token.sequence_number = resp[:mutation_token][:sequence_number]
        token.bucket_name = resp[:mutation_token][:bucket_name]
      end
    end

    def extract_lookup_in_replica_result(resp, options)
      LookupInReplicaResult.new do |res|
        res.transcoder = options.transcoder
        res.cas = resp[:cas]
        res.deleted = resp[:deleted]
        res.is_replica = resp[:is_replica]
        res.encoded = resp[:fields].map do |field|
          SubDocumentField.new do |f|
            f.exists = field[:exists]
            f.index = field[:index]
            f.path = field[:path]
            f.value = field[:value]
            f.error = field[:error]
          end
        end
      end
    end
  end
end
