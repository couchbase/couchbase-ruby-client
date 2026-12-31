/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2026-Present Couchbase, Inc.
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
#include <core/conversational_query/component.hxx>
#include <core/conversational_query/encoding.hxx>
#include <core/conversational_query/handle.hxx>
#include <core/conversational_query/response.hxx>
#include <core/conversational_query/stream.hxx>
#include <core/conversational_query/types.hxx>
#include <core/impl/chat_state.hxx>
#include <couchbase/error_codes.hxx>

#include <spdlog/fmt/bundled/core.h>

#include <gsl/narrow>

#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ruby.h>

#include "rcb_backend.hxx"
#include "rcb_conversational_query.hxx"
#include "rcb_exceptions.hxx"
#include "rcb_observability.hxx"
#include "rcb_utils.hxx"

namespace couchbase::ruby
{
namespace
{
namespace cq = couchbase::core::conversational_query;

VALUE cConversationalChatState;

struct cb_conversational_chat_state_data {
  std::shared_ptr<core::impl::chat_state> state;
};

void
cb_ConversationalChatState_free(void* ptr)
{
  delete static_cast<cb_conversational_chat_state_data*>(ptr);
}

std::size_t
cb_ConversationalChatState_memsize(const void* ptr)
{
  const auto* data = static_cast<const cb_conversational_chat_state_data*>(ptr);
  return sizeof(*data);
}

const rb_data_type_t cb_conversational_chat_state_type = []() constexpr {
  rb_data_type_t type{};
  type.wrap_struct_name = "Couchbase/Backend/ConversationalChatState";
  type.function.dfree = cb_ConversationalChatState_free;
  type.function.dsize = cb_ConversationalChatState_memsize;
  type.flags = RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED;
  return type;
}();

auto
wrap_chat_state(std::shared_ptr<core::impl::chat_state> state) -> VALUE
{
  auto* data = new cb_conversational_chat_state_data{ std::move(state) };
  return TypedData_Wrap_Struct(cConversationalChatState, &cb_conversational_chat_state_type, data);
}

auto
unwrap_chat_state(VALUE obj) -> std::shared_ptr<core::impl::chat_state>
{
  cb_conversational_chat_state_data* data = nullptr;
  TypedData_Get_Struct(
    obj, cb_conversational_chat_state_data, &cb_conversational_chat_state_type, data);
  if (data == nullptr || !data->state) {
    throw ruby_exception(exc_invalid_argument(),
                         "conversational query chat state is uninitialized");
  }
  return data->state;
}

auto
chat_handle_to_rb(const cq::chat_handle& handle) -> VALUE
{
  VALUE res = rb_hash_new();
  rb_hash_aset(res, rb_id2sym(rb_intern("chat_id")), cb_str_new(handle.chat_id));
  if (handle.owner) {
    rb_hash_aset(res, rb_id2sym(rb_intern("owner")), cb_str_new(handle.owner.value()));
  } else {
    rb_hash_aset(res, rb_id2sym(rb_intern("owner")), Qnil);
  }
  return res;
}

VALUE
cb_ConversationalChatState_handle(VALUE self)
{
  auto state = unwrap_chat_state(self);
  auto [ec, snapshot] = state->snapshot();
  if (ec) {
    cb_throw_error_code(ec, "conversational query chat is closed");
  }
  return chat_handle_to_rb(snapshot.first);
}

auto
extract_keyspaces(VALUE keyspaces_val) -> std::vector<cq::keyspace>
{
  if (!RB_TYPE_P(keyspaces_val, T_ARRAY)) {
    throw ruby_exception(
      exc_invalid_argument(),
      cb_sprintf("keyspaces must be an Array, but given %+" PRIsVALUE, keyspaces_val));
  }
  const auto count = static_cast<std::size_t>(RARRAY_LEN(keyspaces_val));
  if (count == 0) {
    throw ruby_exception(exc_invalid_argument(), "keyspaces must not be empty");
  }
  std::vector<cq::keyspace> out;
  out.reserve(count);
  static const VALUE sym_bucket_name = rb_id2sym(rb_intern("bucket_name"));
  static const VALUE sym_scope_name = rb_id2sym(rb_intern("scope_name"));
  static const VALUE sym_collection_name = rb_id2sym(rb_intern("collection_name"));
  for (std::size_t i = 0; i < count; ++i) {
    VALUE entry = rb_ary_entry(keyspaces_val, static_cast<long>(i));
    if (!RB_TYPE_P(entry, T_HASH)) {
      throw ruby_exception(
        exc_invalid_argument(),
        cb_sprintf("keyspace entry must be a Hash, but given %+" PRIsVALUE, entry));
    }
    VALUE bucket = rb_hash_aref(entry, sym_bucket_name);
    VALUE scope = rb_hash_aref(entry, sym_scope_name);
    VALUE collection = rb_hash_aref(entry, sym_collection_name);
    if (!RB_TYPE_P(bucket, T_STRING) || !RB_TYPE_P(scope, T_STRING) ||
        !RB_TYPE_P(collection, T_STRING)) {
      throw ruby_exception(exc_invalid_argument(),
                           "keyspace bucket_name, scope_name, and collection_name must be Strings");
    }
    out.push_back({ cb_string_new(bucket), cb_string_new(scope), cb_string_new(collection) });
  }
  return out;
}

auto
extract_output(VALUE options) -> std::optional<cq::output>
{
  if (NIL_P(options)) {
    return std::nullopt;
  }
  VALUE val = rb_hash_aref(options, rb_id2sym(rb_intern("output")));
  if (NIL_P(val)) {
    return std::nullopt;
  }
  if (!RB_TYPE_P(val, T_SYMBOL)) {
    throw ruby_exception(exc_invalid_argument(),
                         cb_sprintf("output must be a Symbol, but given %+" PRIsVALUE, val));
  }
  const ID mode = rb_sym2id(val);
  if (mode == rb_intern("sqlpp")) {
    return cq::output::sqlpp;
  }
  if (mode == rb_intern("fts_sqlpp")) {
    return cq::output::fts_sqlpp;
  }
  if (mode == rb_intern("js_udf")) {
    return cq::output::js_udf;
  }
  throw ruby_exception(exc_invalid_argument(),
                       cb_sprintf("unexpected conversational output %+" PRIsVALUE, val));
}

auto
extract_model_options(VALUE model_val) -> cq::model_options
{
  if (!RB_TYPE_P(model_val, T_HASH)) {
    throw ruby_exception(exc_invalid_argument(),
                         cb_sprintf("model must be a Hash, but given %+" PRIsVALUE, model_val));
  }
  cq::model_options model{};
  cb_extract_option_string(model.provider, model_val, "provider");
  cb_extract_option_string(model.name, model_val, "name");
  cb_extract_option_string(model.endpoint, model_val, "endpoint");
  cb_extract_option_bool(model.moderation, model_val, "moderation");
  if (VALUE limit = rb_hash_aref(model_val, rb_id2sym(rb_intern("output_token_limit")));
      !NIL_P(limit)) {
    if (!RB_INTEGER_TYPE_P(limit)) {
      throw ruby_exception(
        exc_invalid_argument(),
        cb_sprintf("output_token_limit must be an Integer, but given %+" PRIsVALUE, limit));
    }
    std::uint64_t val = 0;
    if (int sign = rb_integer_pack(limit,
                                   &val,
                                   1,
                                   sizeof(val),
                                   0,
                                   INTEGER_PACK_LSWORD_FIRST | INTEGER_PACK_NATIVE_BYTE_ORDER);
        sign < 0 || sign > 1) {
      throw ruby_exception(exc_invalid_argument(),
                           "output_token_limit must be a non-negative 64-bit Integer");
    }
    model.output_token_limit = val;
  }
  if (VALUE raw = rb_hash_aref(model_val, rb_id2sym(rb_intern("raw"))); !NIL_P(raw)) {
    if (!RB_TYPE_P(raw, T_HASH)) {
      throw ruby_exception(exc_invalid_argument(), "model raw options must be a Hash");
    }
    std::map<std::string, std::string> raw_strings{};
    cb_extract_string_hash(raw_strings, raw, "model raw");
    for (auto& [key, json] : raw_strings) {
      model.raw.emplace(std::move(key), core::json_string{ std::move(json) });
    }
  }
  return model;
}

auto
extract_model_credential(VALUE cred_val) -> cq::model_credential
{
  if (!RB_TYPE_P(cred_val, T_HASH)) {
    throw ruby_exception(exc_invalid_argument(), "credential must be a Hash");
  }
  VALUE type = rb_hash_aref(cred_val, rb_id2sym(rb_intern("type")));
  if (!RB_TYPE_P(type, T_SYMBOL)) {
    throw ruby_exception(exc_invalid_argument(), "credential type must be a Symbol");
  }
  const ID kind = rb_sym2id(type);
  if (kind == rb_intern("capella")) {
    VALUE email = rb_hash_aref(cred_val, rb_id2sym(rb_intern("email")));
    VALUE password = rb_hash_aref(cred_val, rb_id2sym(rb_intern("password")));
    VALUE org_id = rb_hash_aref(cred_val, rb_id2sym(rb_intern("organization_id")));
    if (!RB_TYPE_P(email, T_STRING) || !RB_TYPE_P(password, T_STRING) ||
        !RB_TYPE_P(org_id, T_STRING)) {
      throw ruby_exception(
        exc_invalid_argument(),
        "capella credential email, password, and organization_id must be Strings");
    }
    return cq::capella_credential{ cb_string_new(email),
                                   cb_string_new(password),
                                   cb_string_new(org_id) };
  }
  if (kind == rb_intern("credential_store")) {
    VALUE name = rb_hash_aref(cred_val, rb_id2sym(rb_intern("credential_name")));
    if (!RB_TYPE_P(name, T_STRING)) {
      throw ruby_exception(exc_invalid_argument(), "credential_name must be a String");
    }
    return cq::credential_store_credential{ cb_string_new(name) };
  }
  if (kind == rb_intern("api_key")) {
    VALUE key = rb_hash_aref(cred_val, rb_id2sym(rb_intern("key")));
    if (!RB_TYPE_P(key, T_STRING)) {
      throw ruby_exception(exc_invalid_argument(), "api_key must be a String");
    }
    return cq::api_key_credential{ cb_string_new(key) };
  }
  throw ruby_exception(exc_invalid_argument(),
                       cb_sprintf("unexpected credential type %+" PRIsVALUE, type));
}

auto
extract_model_inputs(VALUE options) -> cq::model_inputs
{
  cq::model_inputs inputs{};
  if (NIL_P(options)) {
    return inputs;
  }
  if (VALUE model_val = rb_hash_aref(options, rb_id2sym(rb_intern("model"))); !NIL_P(model_val)) {
    inputs.model = extract_model_options(model_val);
  }
  if (VALUE cred_val = rb_hash_aref(options, rb_id2sym(rb_intern("credential")));
      !NIL_P(cred_val)) {
    inputs.credential = extract_model_credential(cred_val);
  }
  return inputs;
}

auto
extract_optional_timeout(VALUE options, const char* name)
  -> std::optional<std::chrono::milliseconds>
{
  if (NIL_P(options)) {
    return std::nullopt;
  }
  VALUE val = rb_hash_aref(options, rb_id2sym(rb_intern(name)));
  if (NIL_P(val)) {
    return std::nullopt;
  }
  return cb_to_timeout(val, name);
}

auto
extract_query_controls(VALUE options, VALUE backend_self)
  -> std::pair<cq::query_controls, std::shared_ptr<core::tracing::wrapper_sdk_span>>
{
  cq::query_controls controls{};
  if (!NIL_P(options)) {
    cb_extract_option_string(controls.client_context_id, options, "client_context_id");
    cb_extract_option_bool(controls.metrics, options, "metrics");
    cb_extract_option_bool(controls.use_replica, options, "use_replica");
    controls.scan_wait = extract_optional_timeout(options, "scan_wait");
    controls.timeout = extract_optional_timeout(options, "timeout");

    if (VALUE profile = rb_hash_aref(options, rb_id2sym(rb_intern("profile"))); !NIL_P(profile)) {
      if (!RB_TYPE_P(profile, T_SYMBOL)) {
        throw ruby_exception(
          exc_invalid_argument(),
          cb_sprintf("profile must be a Symbol, but given %+" PRIsVALUE, profile));
      }
      const ID mode = rb_sym2id(profile);
      if (mode == rb_intern("phases")) {
        controls.profile = couchbase::query_profile::phases;
      } else if (mode == rb_intern("timings")) {
        controls.profile = couchbase::query_profile::timings;
      } else if (mode == rb_intern("off")) {
        controls.profile = couchbase::query_profile::off;
      } else {
        throw ruby_exception(exc_invalid_argument(),
                             cb_sprintf("unexpected query profile %+" PRIsVALUE, profile));
      }
    }

    if (VALUE scan_consistency = rb_hash_aref(options, rb_id2sym(rb_intern("scan_consistency")));
        !NIL_P(scan_consistency)) {
      if (!RB_TYPE_P(scan_consistency, T_SYMBOL)) {
        throw ruby_exception(exc_invalid_argument(),
                             cb_sprintf("scan_consistency must be a Symbol, but given %+" PRIsVALUE,
                                        scan_consistency));
      }
      const ID mode = rb_sym2id(scan_consistency);
      if (mode == rb_intern("not_bounded")) {
        controls.scan_consistency = couchbase::query_scan_consistency::not_bounded;
      } else if (mode == rb_intern("request_plus")) {
        controls.scan_consistency = couchbase::query_scan_consistency::request_plus;
      } else {
        throw ruby_exception(
          exc_invalid_argument(),
          cb_sprintf("unexpected scan_consistency %+" PRIsVALUE, scan_consistency));
      }
    }

    if (VALUE mutation_state = rb_hash_aref(options, rb_id2sym(rb_intern("mutation_state")));
        !NIL_P(mutation_state)) {
      cb_check_type(mutation_state, T_ARRAY);
      const auto state_size = static_cast<std::size_t>(RARRAY_LEN(mutation_state));
      controls.mutation_state.reserve(state_size);
      for (std::size_t i = 0; i < state_size; ++i) {
        VALUE token = rb_ary_entry(mutation_state, static_cast<long>(i));
        cb_check_type(token, T_HASH);
        VALUE bucket_name = rb_hash_aref(token, rb_id2sym(rb_intern("bucket_name")));
        cb_check_type(bucket_name, T_STRING);
        VALUE partition_id = rb_hash_aref(token, rb_id2sym(rb_intern("partition_id")));
        cb_check_type(partition_id, T_FIXNUM);
        VALUE partition_uuid = rb_hash_aref(token, rb_id2sym(rb_intern("partition_uuid")));
        if (!RB_TYPE_P(partition_uuid, T_FIXNUM) && !RB_TYPE_P(partition_uuid, T_BIGNUM)) {
          throw ruby_exception(exc_invalid_argument(), "partition_uuid must be an Integer");
        }
        VALUE sequence_number = rb_hash_aref(token, rb_id2sym(rb_intern("sequence_number")));
        if (!RB_TYPE_P(sequence_number, T_FIXNUM) && !RB_TYPE_P(sequence_number, T_BIGNUM)) {
          throw ruby_exception(exc_invalid_argument(), "sequence_number must be an Integer");
        }
        controls.mutation_state.emplace_back(
          cb_num2ull(partition_uuid),
          cb_num2ull(sequence_number),
          gsl::narrow_cast<std::uint16_t>(cb_num2uint(partition_id)),
          cb_string_new(bucket_name));
      }
    }

    if (VALUE raw_params = rb_hash_aref(options, rb_id2sym(rb_intern("raw_parameters")));
        !NIL_P(raw_params)) {
      cb_check_type(raw_params, T_HASH);
      std::map<std::string, std::string> raw_strings{};
      cb_extract_string_hash(raw_strings, raw_params, "raw_parameters");
      for (auto& [key, json] : raw_strings) {
        controls.raw.emplace(std::move(key), core::json_string{ std::move(json) });
      }
    }
  }
  auto parent_span = cb_create_parent_span(controls, backend_self);
  return { std::move(controls), std::move(parent_span) };
}

auto
extract_lifecycle_controls(VALUE options, VALUE backend_self)
  -> std::pair<cq::lifecycle_controls, std::shared_ptr<core::tracing::wrapper_sdk_span>>
{
  cq::lifecycle_controls controls{};
  controls.timeout = extract_optional_timeout(options, "timeout");
  auto parent_span = cb_create_parent_span(controls, backend_self);
  return { std::move(controls), std::move(parent_span) };
}

auto
format_conversational_error(const char* prefix,
                            const core::error_context::conversational_query& ctx) -> std::string
{
  if (ctx.base.first_error_code > 0 && !ctx.base.first_error_message.empty()) {
    return fmt::format(
      "{} ({}: {})", prefix, ctx.base.first_error_code, ctx.base.first_error_message);
  }
  return prefix;
}

auto
token_usage_to_rb(const cq::token_usage& usage) -> VALUE
{
  VALUE res = rb_hash_new();
  if (usage.prompt_tokens) {
    rb_hash_aset(res, rb_id2sym(rb_intern("prompt_tokens")), ULL2NUM(usage.prompt_tokens.value()));
  }
  if (usage.completion_tokens) {
    rb_hash_aset(
      res, rb_id2sym(rb_intern("completion_tokens")), ULL2NUM(usage.completion_tokens.value()));
  }
  if (usage.total_tokens) {
    rb_hash_aset(res, rb_id2sym(rb_intern("total_tokens")), ULL2NUM(usage.total_tokens.value()));
  }
  return res;
}

auto
meta_to_rb(const core::operations::query_response::query_meta_data& meta,
           const cq::response_fields& fields) -> VALUE
{
  VALUE out = rb_hash_new();
  const std::string& status = meta.status.empty() ? std::string{ "unknown" } : meta.status;
  rb_hash_aset(out,
               rb_id2sym(rb_intern("status")),
               rb_id2sym(rb_intern2(status.data(), static_cast<long>(status.size()))));
  rb_hash_aset(out, rb_id2sym(rb_intern("request_id")), cb_str_new(meta.request_id));
  rb_hash_aset(out, rb_id2sym(rb_intern("client_context_id")), cb_str_new(meta.client_context_id));
  if (meta.profile) {
    rb_hash_aset(out, rb_id2sym(rb_intern("profile")), cb_str_new(meta.profile.value()));
  }
  if (meta.metrics) {
    VALUE metrics = rb_hash_new();
    rb_hash_aset(out, rb_id2sym(rb_intern("metrics")), metrics);
    rb_hash_aset(
      metrics, rb_id2sym(rb_intern("elapsed_time")), ULL2NUM(meta.metrics->elapsed_time.count()));
    rb_hash_aset(metrics,
                 rb_id2sym(rb_intern("execution_time")),
                 ULL2NUM(meta.metrics->execution_time.count()));
    rb_hash_aset(
      metrics, rb_id2sym(rb_intern("result_count")), ULL2NUM(meta.metrics->result_count));
    rb_hash_aset(metrics, rb_id2sym(rb_intern("result_size")), ULL2NUM(meta.metrics->result_size));
    rb_hash_aset(metrics, rb_id2sym(rb_intern("sort_count")), ULL2NUM(meta.metrics->sort_count));
    rb_hash_aset(
      metrics, rb_id2sym(rb_intern("mutation_count")), ULL2NUM(meta.metrics->mutation_count));
    rb_hash_aset(metrics, rb_id2sym(rb_intern("error_count")), ULL2NUM(meta.metrics->error_count));
    rb_hash_aset(
      metrics, rb_id2sym(rb_intern("warning_count")), ULL2NUM(meta.metrics->warning_count));
  }
  if (meta.warnings && !meta.warnings->empty()) {
    VALUE warnings = rb_ary_new_capa(static_cast<long>(meta.warnings->size()));
    for (const auto& w : meta.warnings.value()) {
      VALUE warning = rb_hash_new();
      rb_hash_aset(warning, rb_id2sym(rb_intern("code")), ULL2NUM(w.code));
      rb_hash_aset(warning, rb_id2sym(rb_intern("message")), cb_str_new(w.message));
      rb_ary_push(warnings, warning);
    }
    rb_hash_aset(out, rb_id2sym(rb_intern("warnings")), warnings);
  }
  if (fields.request_tokens) {
    rb_hash_aset(out,
                 rb_id2sym(rb_intern("request_tokens")),
                 token_usage_to_rb(fields.request_tokens.value()));
  }
  if (fields.chat_tokens) {
    rb_hash_aset(
      out, rb_id2sym(rb_intern("chat_tokens")), token_usage_to_rb(fields.chat_tokens.value()));
  }
  if (fields.natural_language_processing_time) {
    rb_hash_aset(out,
                 rb_id2sym(rb_intern("natural_language_processing_time")),
                 LL2NUM(fields.natural_language_processing_time.value().count()));
  }
  if (fields.generated_statement_executed) {
    rb_hash_aset(out,
                 rb_id2sym(rb_intern("generated_statement_executed")),
                 fields.generated_statement_executed.value() ? Qtrue : Qfalse);
  }
  return out;
}

auto
buffered_result_to_rb(const cq::buffered_result& result) -> VALUE
{
  VALUE res = rb_hash_new();
  VALUE rows = rb_ary_new_capa(static_cast<long>(result.rows.size()));
  for (const auto& row : result.rows) {
    rb_ary_push(rows, cb_str_new(row));
  }
  rb_hash_aset(res, rb_id2sym(rb_intern("rows")), rows);
  if (result.fields.generated_statement) {
    rb_hash_aset(res,
                 rb_id2sym(rb_intern("generated_statement")),
                 cb_str_new(result.fields.generated_statement.value()));
  }
  rb_hash_aset(res, rb_id2sym(rb_intern("meta")), meta_to_rb(result.meta, result.fields));
  return res;
}

struct stream_cancel_handle {
  std::mutex mutex{};
  std::optional<cq::stream> stream{};
  bool cancelled{ false };

  auto attach(cq::stream s) -> bool
  {
    std::lock_guard<std::mutex> lock(mutex);
    if (cancelled) {
      return false;
    }
    stream = std::move(s);
    return true;
  }

  void clear()
  {
    std::lock_guard<std::mutex> lock(mutex);
    stream.reset();
  }

  void cancel()
  {
    std::optional<cq::stream> to_cancel{};
    {
      std::lock_guard<std::mutex> lock(mutex);
      cancelled = true;
      to_cancel = std::move(stream);
      stream.reset();
    }
    if (to_cancel) {
      to_cancel->cancel();
    }
  }
};

VALUE
cb_Backend_conversational_query(VALUE self,
                                VALUE prompt,
                                VALUE keyspaces,
                                VALUE options,
                                VALUE observability_handler)
{
  auto cluster = cb_backend_to_core_api_cluster(self);

  cb_check_type(prompt, T_STRING);
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  try {
    cq::one_shot_request req{};
    req.prompt = cb_string_new(prompt);
    req.keyspaces = extract_keyspaces(keyspaces);
    req.model = extract_model_inputs(options);
    if (const auto ec = cq::validate(req.model); ec) {
      cb_throw_error_code(ec, "invalid conversational query model options");
    }
    if (!NIL_P(options)) {
      cb_extract_option_string(req.hint, options, "hint");
      cb_extract_option_bool(req.execute, options, "execute");
      req.output_kind = extract_output(options);
      cb_extract_option_bool(req.use_knowledge, options, "use_knowledge");
    }
    auto [controls, parent_span] = extract_query_controls(options, self);
    req.controls = std::move(controls);

    auto cancel_handle = std::make_shared<stream_cancel_handle>();
    auto resp = cb_await<cq::buffered_result>(
      [&](auto complete) {
        cluster.conversational_query(
          std::move(req),
          [complete = std::move(complete), cancel_handle](
            cq::stream stream, core::error_context::conversational_query ctx) mutable {
            if (ctx.base.ec) {
              cq::buffered_result res{};
              res.ctx = std::move(ctx);
              complete(std::move(res));
              return;
            }
            if (complete.is_detached() || !cancel_handle->attach(stream)) {
              stream.cancel();
              cq::buffered_result res{};
              complete(std::move(res));
              return;
            }
            cq::drain(
              std::move(stream),
              [complete = std::move(complete), cancel_handle](cq::buffered_result res) mutable {
                cancel_handle->clear();
                complete(std::move(res));
              });
          });
      },
      cb_backend_detached_counter(self),
      [cancel_handle] {
        cancel_handle->cancel();
      });
    cb_add_core_spans(observability_handler, std::move(parent_span), resp.ctx.base.retry_attempts);
    if (resp.ctx.base.ec) {
      cb_throw_error(
        resp.ctx, format_conversational_error("unable to execute conversational query", resp.ctx));
    }
    return buffered_result_to_rb(resp);
  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

VALUE
cb_Backend_conversational_query_begin_chat(VALUE self,
                                           VALUE keyspaces,
                                           VALUE options,
                                           VALUE observability_handler)
{
  auto cluster = cb_backend_to_core_api_cluster(self);

  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  try {
    auto extracted_keyspaces = extract_keyspaces(keyspaces);
    auto model_inputs = extract_model_inputs(options);
    if (const auto ec = cq::validate(model_inputs); ec) {
      cb_throw_error_code(ec, "invalid conversational query model options");
    }

    cq::begin_chat_request req{};
    req.keyspaces = std::move(extracted_keyspaces);
    if (!NIL_P(options)) {
      req.inactivity_timeout = extract_optional_timeout(options, "inactivity_timeout");
      cb_extract_option_bool(req.use_knowledge, options, "use_knowledge");
    }
    auto [controls, parent_span] = extract_lifecycle_controls(options, self);
    req.controls = std::move(controls);

    auto resp = cb_await_drain<cq::lifecycle_result>([&](auto complete) {
      cluster.conversational_query_begin_chat(
        std::move(req), [complete = std::move(complete)](cq::lifecycle_result r) mutable {
          complete(std::move(r));
        });
    });
    cb_add_core_spans(observability_handler, std::move(parent_span), resp.ctx.base.retry_attempts);
    if (resp.ctx.base.ec) {
      cb_throw_error(resp.ctx,
                     format_conversational_error("unable to begin conversational chat", resp.ctx));
    }
    return wrap_chat_state(std::make_shared<core::impl::chat_state>(std::move(resp.next_handle),
                                                                    std::move(model_inputs)));
  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

VALUE
cb_Backend_conversational_query_attach_chat(VALUE /* self */, VALUE handle_val, VALUE options)
{
  if (!RB_TYPE_P(handle_val, T_HASH)) {
    throw ruby_exception(exc_invalid_argument(), "handle must be a Hash");
  }
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  VALUE chat_id_val = rb_hash_aref(handle_val, rb_id2sym(rb_intern("chat_id")));
  if (!RB_TYPE_P(chat_id_val, T_STRING)) {
    throw ruby_exception(exc_invalid_argument(), "chat_id must be a String");
  }
  cq::chat_handle handle{};
  handle.chat_id = cb_string_new(chat_id_val);
  if (handle.chat_id.empty()) {
    throw ruby_exception(exc_invalid_argument(), "chat_id must not be empty");
  }
  VALUE owner_val = rb_hash_aref(handle_val, rb_id2sym(rb_intern("owner")));
  if (!NIL_P(owner_val)) {
    if (!RB_TYPE_P(owner_val, T_STRING)) {
      throw ruby_exception(exc_invalid_argument(), "owner must be a String or nil");
    }
    handle.owner = cb_string_new(owner_val);
  }

  auto model_inputs = extract_model_inputs(options);
  if (const auto ec = cq::validate(model_inputs); ec) {
    cb_throw_error_code(ec, "invalid conversational query model options");
  }

  return wrap_chat_state(
    std::make_shared<core::impl::chat_state>(std::move(handle), std::move(model_inputs)));
}

VALUE
cb_Backend_conversational_query_ask(VALUE self,
                                    VALUE chat_state_val,
                                    VALUE prompt,
                                    VALUE options,
                                    VALUE observability_handler)
{
  auto cluster = cb_backend_to_core_api_cluster(self);
  auto state = unwrap_chat_state(chat_state_val);

  cb_check_type(prompt, T_STRING);
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  auto [snap_ec, snapshot] = state->snapshot();
  if (snap_ec) {
    cb_throw_error_code(snap_ec, "conversational query chat is closed");
  }

  try {
    cq::ask_request req{ std::move(snapshot.first),
                         std::move(snapshot.second),
                         cb_string_new(prompt) };
    if (!NIL_P(options)) {
      cb_extract_option_string(req.hint, options, "hint");
      cb_extract_option_bool(req.execute, options, "execute");
      req.output_kind = extract_output(options);
    }
    auto [controls, parent_span] = extract_query_controls(options, self);
    req.controls = std::move(controls);

    auto cancel_handle = std::make_shared<stream_cancel_handle>();
    auto resp = cb_await<cq::buffered_result>(
      [&](auto complete) {
        cluster.conversational_query_ask(
          std::move(req),
          [complete = std::move(complete), cancel_handle](
            cq::stream stream, core::error_context::conversational_query ctx) mutable {
            if (ctx.base.ec) {
              cq::buffered_result res{};
              res.ctx = std::move(ctx);
              complete(std::move(res));
              return;
            }
            if (complete.is_detached() || !cancel_handle->attach(stream)) {
              stream.cancel();
              cq::buffered_result res{};
              complete(std::move(res));
              return;
            }
            cq::drain(
              std::move(stream),
              [complete = std::move(complete), cancel_handle](cq::buffered_result res) mutable {
                cancel_handle->clear();
                complete(std::move(res));
              });
          });
      },
      cb_backend_detached_counter(self),
      [cancel_handle] {
        cancel_handle->cancel();
      });
    cb_add_core_spans(observability_handler, std::move(parent_span), resp.ctx.base.retry_attempts);
    if (resp.ctx.base.ec) {
      cb_throw_error(resp.ctx,
                     format_conversational_error("unable to execute conversational ask", resp.ctx));
    }
    return buffered_result_to_rb(resp);
  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

template<typename Request>
VALUE
run_chat_lifecycle(VALUE self,
                   VALUE chat_state_val,
                   VALUE options,
                   VALUE observability_handler,
                   Request req,
                   const cq::chat_handle& expected,
                   void (core::cluster::*dispatch)(Request, cq::lifecycle_handler&&) const,
                   bool close_on_success,
                   const char* error_prefix)
{
  auto cluster = cb_backend_to_core_api_cluster(self);
  auto state = unwrap_chat_state(chat_state_val);

  try {
    auto [controls, parent_span] = extract_lifecycle_controls(options, self);
    req.controls = std::move(controls);

    auto resp = cb_await_drain<cq::lifecycle_result>([&](auto complete) {
      (cluster.*dispatch)(std::move(req),
                          [state, expected, close_on_success, complete = std::move(complete)](
                            cq::lifecycle_result r) mutable {
                            state->apply(expected, r.next_handle);
                            if (close_on_success && !r.ctx.base.ec) {
                              state->close();
                            }
                            complete(std::move(r));
                          });
    });
    cb_add_core_spans(observability_handler, std::move(parent_span), resp.ctx.base.retry_attempts);
    if (resp.ctx.base.ec) {
      cb_throw_error(resp.ctx, format_conversational_error(error_prefix, resp.ctx));
    }
    return meta_to_rb(resp.meta, resp.fields);
  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

VALUE
cb_Backend_conversational_query_pause(VALUE self,
                                      VALUE chat_state_val,
                                      VALUE options,
                                      VALUE observability_handler)
{
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }
  auto state = unwrap_chat_state(chat_state_val);
  auto [snap_ec, snapshot] = state->snapshot();
  if (snap_ec) {
    cb_throw_error_code(snap_ec, "conversational query chat is closed");
  }
  const auto expected = snapshot.first;
  cq::pause_request req{ std::move(snapshot.first), std::move(snapshot.second) };
  if (!NIL_P(options)) {
    cb_extract_option_bool(req.summarize, options, "summarize");
  }
  return run_chat_lifecycle(self,
                            chat_state_val,
                            options,
                            observability_handler,
                            std::move(req),
                            expected,
                            &core::cluster::conversational_query_pause,
                            false,
                            "unable to pause conversational chat");
}

VALUE
cb_Backend_conversational_query_resume(VALUE self,
                                       VALUE chat_state_val,
                                       VALUE options,
                                       VALUE observability_handler)
{
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }
  auto state = unwrap_chat_state(chat_state_val);
  auto [snap_ec, snapshot] = state->snapshot();
  if (snap_ec) {
    cb_throw_error_code(snap_ec, "conversational query chat is closed");
  }
  const auto expected = snapshot.first;
  cq::resume_request req{ std::move(snapshot.first) };
  return run_chat_lifecycle(self,
                            chat_state_val,
                            options,
                            observability_handler,
                            std::move(req),
                            expected,
                            &core::cluster::conversational_query_resume,
                            false,
                            "unable to resume conversational chat");
}

VALUE
cb_Backend_conversational_query_end(VALUE self,
                                    VALUE chat_state_val,
                                    VALUE options,
                                    VALUE observability_handler)
{
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }
  auto state = unwrap_chat_state(chat_state_val);
  auto [snap_ec, snapshot] = state->snapshot();
  if (snap_ec) {
    cb_throw_error_code(snap_ec, "conversational query chat is closed");
  }
  const auto expected = snapshot.first;
  cq::end_request req{ std::move(snapshot.first) };
  return run_chat_lifecycle(self,
                            chat_state_val,
                            options,
                            observability_handler,
                            std::move(req),
                            expected,
                            &core::cluster::conversational_query_end,
                            true,
                            "unable to end conversational chat");
}

VALUE
cb_Backend_s_conversational_query_handle_to_json(VALUE /* klass */, VALUE chat_id, VALUE owner)
{
  if (!RB_TYPE_P(chat_id, T_STRING)) {
    throw ruby_exception(exc_invalid_argument(), "chat_id must be a String");
  }
  cq::chat_handle handle{};
  handle.chat_id = cb_string_new(chat_id);
  if (!NIL_P(owner)) {
    if (!RB_TYPE_P(owner, T_STRING)) {
      throw ruby_exception(exc_invalid_argument(), "owner must be a String or nil");
    }
    handle.owner = cb_string_new(owner);
  }
  return cb_str_new(cq::to_json(handle));
}

VALUE
cb_Backend_s_conversational_query_handle_from_json(VALUE /* klass */, VALUE json)
{
  if (!RB_TYPE_P(json, T_STRING)) {
    throw ruby_exception(exc_invalid_argument(), "handle json must be a String");
  }
  auto [ec, handle] = cq::chat_handle_from_json(cb_string_new(json));
  if (ec) {
    cb_throw_error_code(ec, "invalid conversational query chat handle JSON");
  }
  return chat_handle_to_rb(handle);
}
} // namespace

void
init_conversational_query(VALUE cBackend)
{
  cConversationalChatState = rb_define_class_under(cBackend, "ConversationalChatState", rb_cObject);
  rb_undef_alloc_func(cConversationalChatState);
  rb_define_method(
    cConversationalChatState, "handle", cb_method<cb_ConversationalChatState_handle>::invoke, 0);

  rb_define_method(
    cBackend, "conversational_query", cb_method<cb_Backend_conversational_query>::invoke, 4);
  rb_define_method(cBackend,
                   "conversational_query_begin_chat",
                   cb_method<cb_Backend_conversational_query_begin_chat>::invoke,
                   3);
  rb_define_method(cBackend,
                   "conversational_query_attach_chat",
                   cb_method<cb_Backend_conversational_query_attach_chat>::invoke,
                   2);
  rb_define_method(cBackend,
                   "conversational_query_ask",
                   cb_method<cb_Backend_conversational_query_ask>::invoke,
                   4);
  rb_define_method(cBackend,
                   "conversational_query_pause",
                   cb_method<cb_Backend_conversational_query_pause>::invoke,
                   3);
  rb_define_method(cBackend,
                   "conversational_query_resume",
                   cb_method<cb_Backend_conversational_query_resume>::invoke,
                   3);
  rb_define_method(cBackend,
                   "conversational_query_end",
                   cb_method<cb_Backend_conversational_query_end>::invoke,
                   3);

  rb_define_singleton_method(cBackend,
                             "conversational_query_handle_to_json",
                             cb_method<cb_Backend_s_conversational_query_handle_to_json>::invoke,
                             2);
  rb_define_singleton_method(cBackend,
                             "conversational_query_handle_from_json",
                             cb_method<cb_Backend_s_conversational_query_handle_from_json>::invoke,
                             1);
}
} // namespace couchbase::ruby
