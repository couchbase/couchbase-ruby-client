/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2020-Present Couchbase, Inc.
 *
 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#include <core/cluster.hxx>
#include <core/document_id.hxx>

// TODO(DC): Compilation fails unless all operations that support legacy durability are included
// This is probably something we should address in the C++ core. Including them all for now.
#include <core/operations/document_append.hxx>
#include <core/operations/document_decrement.hxx>
#include <core/operations/document_get.hxx>
#include <core/operations/document_increment.hxx>
#include <core/operations/document_insert.hxx>
#include <core/operations/document_mutate_in.hxx>
#include <core/operations/document_prepend.hxx>
#include <core/operations/document_remove.hxx>
#include <core/operations/document_replace.hxx>
#include <core/operations/document_upsert.hxx>

#include <couchbase/cluster.hxx>
#include <couchbase/upsert_options.hxx>

#include <memory>
#include <vector>

#include <ruby.h>

#include "rcb_backend.hxx"
#include "rcb_utils.hxx"

namespace couchbase::ruby
{
namespace
{
void
cb_extract_array_of_ids(std::vector<core::document_id>& ids, VALUE arg)
{
  if (TYPE(arg) != T_ARRAY) {
    throw ruby_exception(
      rb_eArgError,
      cb_sprintf("Type of IDs argument must be an Array, but given %+" PRIsVALUE, arg));
  }
  auto num_of_ids = static_cast<std::size_t>(RARRAY_LEN(arg));
  if (num_of_ids < 1) {
    throw ruby_exception(rb_eArgError, "Array of IDs must not be empty");
  }
  ids.reserve(num_of_ids);
  for (std::size_t i = 0; i < num_of_ids; ++i) {
    VALUE entry = rb_ary_entry(arg, static_cast<long>(i));
    if (TYPE(entry) != T_ARRAY || RARRAY_LEN(entry) != 4) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("ID tuple must be represented as an Array[bucket, scope, "
                                      "collection, id], but given %+" PRIsVALUE,
                                      entry));
    }
    VALUE bucket = rb_ary_entry(entry, 0);
    if (TYPE(bucket) != T_STRING) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("Bucket must be a String, but given %+" PRIsVALUE, bucket));
    }
    VALUE scope = rb_ary_entry(entry, 1);
    if (TYPE(scope) != T_STRING) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("Scope must be a String, but given %+" PRIsVALUE, scope));
    }
    VALUE collection = rb_ary_entry(entry, 2);
    if (TYPE(collection) != T_STRING) {
      throw ruby_exception(
        rb_eArgError,
        cb_sprintf("Collection must be a String, but given %+" PRIsVALUE, collection));
    }
    VALUE id = rb_ary_entry(entry, 3);
    if (TYPE(id) != T_STRING) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("ID must be a String, but given %+" PRIsVALUE, id));
    }
    ids.emplace_back(
      cb_string_new(bucket), cb_string_new(scope), cb_string_new(collection), cb_string_new(id));
  }
}

void
cb_extract_array_of_id_content(
  std::vector<std::pair<core::document_id, couchbase::codec::encoded_value>>& id_content,
  VALUE bucket_name,
  VALUE scope_name,
  VALUE collection_name,
  VALUE tuples)
{
  cb_check_type(bucket_name, T_STRING);
  cb_check_type(scope_name, T_STRING);
  cb_check_type(collection_name, T_STRING);

  if (TYPE(tuples) != T_ARRAY) {
    throw ruby_exception(
      rb_eArgError,
      cb_sprintf("Type of ID/content tuples must be an Array, but given %+" PRIsVALUE, tuples));
  }

  auto num_of_tuples = static_cast<std::size_t>(RARRAY_LEN(tuples));
  if (num_of_tuples < 1) {
    throw ruby_exception(rb_eArgError, "Array of ID/content tuples must not be empty");
  }
  id_content.reserve(num_of_tuples);
  for (std::size_t i = 0; i < num_of_tuples; ++i) {
    VALUE entry = rb_ary_entry(tuples, static_cast<long>(i));
    if (TYPE(entry) != T_ARRAY || RARRAY_LEN(entry) != 3) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("ID/content tuple must be represented as an Array[id, "
                                      "content, flags], but given %+" PRIsVALUE,
                                      entry));
    }
    VALUE id = rb_ary_entry(entry, 0);
    if (TYPE(id) != T_STRING) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("ID must be a String, but given %+" PRIsVALUE, id));
    }
    VALUE content = rb_ary_entry(entry, 1);
    if (TYPE(content) != T_STRING) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("Content must be a String, but given %+" PRIsVALUE, content));
    }
    VALUE flags = rb_ary_entry(entry, 2);
    if (TYPE(flags) != T_FIXNUM) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("Flags must be an Integer, but given %+" PRIsVALUE, flags));
    }
    id_content.emplace_back(core::document_id{ cb_string_new(bucket_name),
                                               cb_string_new(scope_name),
                                               cb_string_new(collection_name),
                                               cb_string_new(id) },
                            couchbase::codec::encoded_value{
                              cb_binary_new(content),
                              cb_num2uint(flags),
                            });
  }
}

void
cb_extract_array_of_id_cas(std::vector<std::pair<core::document_id, couchbase::cas>>& id_cas,
                           VALUE bucket_name,
                           VALUE scope_name,
                           VALUE collection_name,
                           VALUE tuples)
{
  cb_check_type(bucket_name, T_STRING);
  cb_check_type(scope_name, T_STRING);
  cb_check_type(collection_name, T_STRING);

  if (TYPE(tuples) != T_ARRAY) {
    throw ruby_exception(
      rb_eArgError,
      cb_sprintf("Type of ID/CAS tuples must be an Array, but given %+" PRIsVALUE, tuples));
  }
  auto num_of_tuples = static_cast<std::size_t>(RARRAY_LEN(tuples));
  if (num_of_tuples < 1) {
    throw ruby_exception(rb_eArgError, "Array of ID/CAS tuples must not be empty");
  }
  id_cas.reserve(num_of_tuples);
  for (std::size_t i = 0; i < num_of_tuples; ++i) {
    VALUE entry = rb_ary_entry(tuples, static_cast<long>(i));
    if (TYPE(entry) != T_ARRAY || RARRAY_LEN(entry) != 2) {
      throw ruby_exception(
        rb_eArgError,
        cb_sprintf(
          "ID/content tuple must be represented as an Array[id, CAS], but given %+" PRIsVALUE,
          entry));
    }
    VALUE id = rb_ary_entry(entry, 0);
    if (TYPE(id) != T_STRING) {
      throw ruby_exception(rb_eArgError,
                           cb_sprintf("ID must be a String, but given %+" PRIsVALUE, id));
    }
    couchbase::cas cas_val{};
    if (VALUE cas = rb_ary_entry(entry, 1); !NIL_P(cas)) {
      cb_extract_cas(cas_val, cas);
    }

    id_cas.emplace_back(core::document_id{ cb_string_new(bucket_name),
                                           cb_string_new(scope_name),
                                           cb_string_new(collection_name),
                                           cb_string_new(id) },
                        cas_val);
  }
}

VALUE
cb_Backend_document_get_multi(VALUE self, VALUE keys, VALUE options)
{
  auto cluster = cb_backend_to_core_api_cluster(self);

  try {
    std::chrono::milliseconds timeout{ 0 };
    cb_extract_timeout(timeout, options);
    auto retry_strategy = cb_extract_retry_strategy(options);

    std::vector<core::document_id> ids{};
    cb_extract_array_of_ids(ids, keys);

    auto num_of_ids = ids.size();
    auto detached_counter = cb_backend_detached_counter(self);
    std::vector<std::shared_ptr<cb_completion_state<core::operations::get_response>>> states;
    states.reserve(num_of_ids);

    for (auto& id : ids) {
      core::operations::get_request req{ std::move(id), {}, {}, {}, { retry_strategy } };
      if (timeout.count() > 0) {
        req.timeout = timeout;
      }
      auto state = std::make_shared<cb_completion_state<core::operations::get_response>>();
      states.push_back(state);
      cb_completer<core::operations::get_response> complete{ std::move(state) };
      cluster.execute(req, [complete = std::move(complete)](auto&& resp) mutable {
        complete(std::forward<decltype(resp)>(resp));
      });
    }

    VALUE res = rb_ary_new_capa(static_cast<long>(num_of_ids));
    for (std::size_t idx = 0; idx < states.size(); ++idx) {
      try {
        auto resp = cb_await_state(states[idx], detached_counter);
        VALUE entry = rb_hash_new();
        if (resp.ctx.ec()) {
          rb_hash_aset(entry,
                       rb_id2sym(rb_intern("error")),
                       cb_map_error(resp.ctx, "unable to (multi)fetch document"));
        }
        rb_hash_aset(entry, rb_id2sym(rb_intern("id")), cb_str_new(resp.ctx.id()));
        rb_hash_aset(entry, rb_id2sym(rb_intern("content")), cb_str_new(resp.value));
        rb_hash_aset(entry, rb_id2sym(rb_intern("cas")), cb_cas_to_num(resp.cas));
        rb_hash_aset(entry, rb_id2sym(rb_intern("flags")), UINT2NUM(resp.flags));
        rb_ary_push(res, entry);
      } catch (...) {
        for (std::size_t rem = idx + 1; rem < states.size(); ++rem) {
          states[rem]->detach(detached_counter);
        }
        throw;
      }
    }

    return res;
  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

VALUE
cb_Backend_document_upsert_multi(VALUE self,
                                 VALUE bucket,
                                 VALUE scope,
                                 VALUE collection,
                                 VALUE id_content,
                                 VALUE options)
{
  auto cluster = cb_backend_to_core_api_cluster(self);

  cb_check_type(bucket, T_STRING);
  cb_check_type(scope, T_STRING);
  cb_check_type(collection, T_STRING);
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  try {
    std::vector<std::pair<core::document_id, couchbase::codec::encoded_value>> tuples{};
    cb_extract_array_of_id_content(tuples, bucket, scope, collection, id_content);
    auto retry_strategy = cb_extract_retry_strategy(options);

    auto num_of_tuples = tuples.size();
    auto detached_counter = cb_backend_detached_counter(self);
    std::vector<std::pair<std::string,
                          std::shared_ptr<cb_completion_state<core::operations::upsert_response>>>>
      states;
    states.reserve(num_of_tuples);

    for (auto& [id, content] : tuples) {
      core::operations::upsert_request req{
        id, std::move(content.data), {}, {}, 0, 0, couchbase::durability_level::none,
        {}, { retry_strategy },
      };
      req.flags = content.flags;
      cb_extract_timeout(req, options);
      cb_extract_expiry(req, options);
      cb_extract_durability_level(req, options);
      cb_extract_preserve_expiry(req, options);

      auto state = std::make_shared<cb_completion_state<core::operations::upsert_response>>();
      states.emplace_back(id.key(), state);
      cb_completer<core::operations::upsert_response> complete{ std::move(state) };

      if (const auto legacy_durability = extract_legacy_durability_constraints(options);
          legacy_durability.has_value()) {
        cluster.execute(
          core::operations::upsert_request_with_legacy_durability{
            std::move(req),
            legacy_durability.value().first,
            legacy_durability.value().second,
          },
          [complete = std::move(complete)](auto&& resp) mutable {
            complete(std::forward<decltype(resp)>(resp));
          });
      } else {
        cluster.execute(std::move(req), [complete = std::move(complete)](auto&& resp) mutable {
          complete(std::forward<decltype(resp)>(resp));
        });
      }
    }

    VALUE res = rb_ary_new_capa(static_cast<long>(num_of_tuples));
    for (std::size_t idx = 0; idx < states.size(); ++idx) {
      try {
        auto resp = cb_await_state(states[idx].second, detached_counter);
        VALUE entry;
        if (resp.ctx.ec()) {
          entry = rb_hash_new();
          static const auto sym_error = rb_id2sym(rb_intern("error"));
          rb_hash_aset(entry, sym_error, cb_map_error(resp.ctx, "unable (multi)upsert"));
        } else {
          entry = cb_create_mutation_result(resp);
        }
        static const auto sym_id = rb_id2sym(rb_intern("id"));
        rb_hash_aset(entry, sym_id, cb_str_new(states[idx].first));
        rb_ary_push(res, entry);
      } catch (...) {
        for (std::size_t rem = idx + 1; rem < states.size(); ++rem) {
          states[rem].second->detach(detached_counter);
        }
        throw;
      }
    }
    return res;

  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

VALUE
cb_Backend_document_remove_multi(VALUE self,
                                 VALUE bucket,
                                 VALUE scope,
                                 VALUE collection,
                                 VALUE id_cas,
                                 VALUE options)
{
  auto cluster = cb_backend_to_core_api_cluster(self);

  cb_check_type(bucket, T_STRING);
  cb_check_type(scope, T_STRING);
  cb_check_type(collection, T_STRING);
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  try {
    std::vector<std::pair<core::document_id, couchbase::cas>> tuples{};
    cb_extract_array_of_id_cas(tuples, bucket, scope, collection, id_cas);
    auto retry_strategy = cb_extract_retry_strategy(options);

    auto num_of_tuples = tuples.size();
    auto detached_counter = cb_backend_detached_counter(self);
    std::vector<std::pair<std::string,
                          std::shared_ptr<cb_completion_state<core::operations::remove_response>>>>
      states;
    states.reserve(num_of_tuples);

    for (const auto& [id, cas] : tuples) {
      core::operations::remove_request req{
        id, {}, {}, {}, couchbase::durability_level::none, {}, { retry_strategy },
      };
      cb_extract_timeout(req, options);
      cb_extract_durability_level(req, options);
      req.cas = cas;

      auto state = std::make_shared<cb_completion_state<core::operations::remove_response>>();
      states.emplace_back(id.key(), state);
      cb_completer<core::operations::remove_response> complete{ std::move(state) };

      if (const auto legacy_durability = extract_legacy_durability_constraints(options);
          legacy_durability.has_value()) {
        cluster.execute(
          core::operations::remove_request_with_legacy_durability{
            std::move(req),
            legacy_durability.value().first,
            legacy_durability.value().second,
          },
          [complete = std::move(complete)](auto&& resp) mutable {
            complete(std::forward<decltype(resp)>(resp));
          });
      } else {
        cluster.execute(std::move(req), [complete = std::move(complete)](auto&& resp) mutable {
          complete(std::forward<decltype(resp)>(resp));
        });
      }
    }

    VALUE res = rb_ary_new_capa(static_cast<long>(num_of_tuples));
    for (std::size_t idx = 0; idx < states.size(); ++idx) {
      try {
        auto resp = cb_await_state(states[idx].second, detached_counter);
        VALUE entry;
        if (resp.ctx.ec()) {
          entry = rb_hash_new();
          static const auto sym_error = rb_id2sym(rb_intern("error"));
          rb_hash_aset(entry, sym_error, cb_map_error(resp.ctx, "unable (multi)remove"));
        } else {
          entry = cb_create_mutation_result(resp);
        }
        static const auto sym_id = rb_id2sym(rb_intern("id"));
        rb_hash_aset(entry, sym_id, cb_str_new(states[idx].first));
        rb_ary_push(res, entry);
      } catch (...) {
        for (std::size_t rem = idx + 1; rem < states.size(); ++rem) {
          states[rem].second->detach(detached_counter);
        }
        throw;
      }
    }
    return res;

  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

} // namespace

void
init_multi(VALUE cBackend)
{
  rb_define_method(
    cBackend, "document_get_multi", cb_method<cb_Backend_document_get_multi>::invoke, 2);
  rb_define_method(
    cBackend, "document_remove_multi", cb_method<cb_Backend_document_remove_multi>::invoke, 5);
  rb_define_method(
    cBackend, "document_upsert_multi", cb_method<cb_Backend_document_upsert_multi>::invoke, 5);
}
} // namespace couchbase::ruby
