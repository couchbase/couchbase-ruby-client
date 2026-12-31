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

#include <couchbase/cluster.hxx>

#include <core/agent_group.hxx>
#include <core/agent_group_config.hxx>
#include <core/cluster.hxx>
#include <core/platform/base64.h>
#include <core/range_scan_options.hxx>
#include <core/range_scan_orchestrator.hxx>
#include <core/range_scan_orchestrator_options.hxx>
#include <core/scan_result.hxx>
#include <core/tracing/constants.hxx>
#include <core/tracing/wrapper_sdk_tracer.hxx>
#include <couchbase/error_codes.hxx>

#include <spdlog/fmt/bundled/core.h>

#include <limits>
#include <new>
#include <optional>
#include <random>

#include <gsl/util>
#include <ruby.h>

#include "rcb_backend.hxx"
#include "rcb_observability.hxx"
#include "rcb_range_scan.hxx"
#include "rcb_utils.hxx"

namespace couchbase::ruby
{
namespace
{
struct cb_core_scan_result_data {
  // The orchestrator behind scan_result holds the cluster's io_context by reference. This copy
  // keeps the io_context alive until scan_result is destroyed, even after Cluster#disconnect or
  // when the GC frees the backend first.
  std::unique_ptr<couchbase::cluster> cluster;
  std::unique_ptr<couchbase::core::scan_result> scan_result;
  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> parent_span;
  std::shared_ptr<couchbase::core::range_scan_span_tracker> span_tracker;
  std::shared_ptr<cb_completion_state<std::error_code>> spans_done;
  bool cancelled{ false };
};

void
cb_CoreScanResult_free(void* ptr)
{
  auto* data = static_cast<cb_core_scan_result_data*>(ptr);
  if (data->span_tracker) {
    data->span_tracker->finish(couchbase::errc::common::request_canceled);
  }
  if (data->scan_result != nullptr && !data->scan_result->is_cancelled()) {
    data->scan_result->cancel();
  }
  data->scan_result.reset();
  data->span_tracker.reset();
  data->spans_done.reset();
  data->parent_span.reset();
  data->cluster.reset();
  data->~cb_core_scan_result_data();
  ruby_xfree(data);
}

std::size_t
cb_CoreScanResult_memsize(const void* ptr)
{
  const auto* data = static_cast<const cb_core_scan_result_data*>(ptr);
  return sizeof(*data);
}

const rb_data_type_t cb_core_scan_result_type = []() constexpr {
  rb_data_type_t type{};
  type.wrap_struct_name = "Couchbase/Backend/CoreScanResult";
  type.function.dfree = cb_CoreScanResult_free;
  type.function.dsize = cb_CoreScanResult_memsize;
  type.flags = RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED;
  return type;
}();

VALUE
cb_CoreScanResult_allocate(VALUE klass)
{
  cb_core_scan_result_data* data = nullptr;
  VALUE obj =
    TypedData_Make_Struct(klass, cb_core_scan_result_data, &cb_core_scan_result_type, data);
  new (data) cb_core_scan_result_data();
  return obj;
}

VALUE
cb_CoreScanResult_is_cancelled(VALUE self)
{
  cb_core_scan_result_data* data = nullptr;
  TypedData_Get_Struct(self, cb_core_scan_result_data, &cb_core_scan_result_type, data);
  if (data->cancelled || (data->scan_result != nullptr && data->scan_result->is_cancelled())) {
    return Qtrue;
  }
  return Qfalse;
}

VALUE
cb_CoreScanResult_cancel(VALUE self)
{
  cb_core_scan_result_data* data = nullptr;
  TypedData_Get_Struct(self, cb_core_scan_result_data, &cb_core_scan_result_type, data);
  data->cancelled = true;
  if (data->span_tracker) {
    data->span_tracker->finish(couchbase::errc::common::request_canceled);
  }
  if (data->scan_result != nullptr) {
    data->scan_result->cancel();
  }
  return Qnil;
}

VALUE
cb_CoreScanResult_finish_tracing(VALUE self, VALUE observability_handler)
{
  cb_core_scan_result_data* data = nullptr;
  TypedData_Get_Struct(self, cb_core_scan_result_data, &cb_core_scan_result_type, data);
  if (!data->parent_span) {
    return Qnil;
  }
  if (data->span_tracker) {
    data->span_tracker->finish(couchbase::errc::common::request_canceled);
  }
  if (data->scan_result != nullptr) {
    if (data->scan_result->is_cancelled()) {
      data->cancelled = true;
    }
    // Release the orchestrator before waiting so idle partition streams close their spans.
    data->scan_result.reset();
  }
  if (data->spans_done) {
    (void)cb_await_state_drain(data->spans_done);
  }
  data->span_tracker.reset();
  data->spans_done.reset();
  auto parent_span = std::move(data->parent_span);
  if (!NIL_P(observability_handler)) {
    cb_add_core_spans(observability_handler, std::move(parent_span), std::nullopt, true);
  }
  return Qnil;
}

VALUE
cb_CoreScanResult_next_item(VALUE self)
{
  try {
    cb_core_scan_result_data* data = nullptr;
    TypedData_Get_Struct(self, cb_core_scan_result_data, &cb_core_scan_result_type, data);
    if (data->scan_result == nullptr) {
      return Qnil;
    }
    auto resp = cb_await<tl::expected<couchbase::core::range_scan_item, std::error_code>>(
      [&](auto complete) {
        data->scan_result->next(
          [complete = std::move(complete)](couchbase::core::range_scan_item item,
                                           std::error_code ec) mutable {
            if (ec) {
              complete(tl::unexpected(ec));
              return;
            }
            complete(std::move(item));
          });
      },
      cb_backend_detached_counter(rb_ivar_get(self, rb_intern("@backend"))),
      [data] {
        if (data->scan_result != nullptr) {
          data->scan_result->cancel();
        }
      });
    if (!resp.has_value()) {
      // If the error code is range_scan_completed return nil without raising an exception (nil
      // signifies that there are no more items)
      if (resp.error() != couchbase::errc::key_value::range_scan_completed) {
        if (data->span_tracker) {
          data->span_tracker->finish(resp.error());
        }
        cb_throw_error_code(resp.error(), "unable to fetch next scan item");
      }
      if (data->span_tracker) {
        data->span_tracker->finish({});
      }
      return Qnil;
    }
    auto item = resp.value();
    VALUE res = rb_hash_new();
    rb_hash_aset(res, rb_id2sym(rb_intern("id")), cb_str_new(item.key));
    if (item.body.has_value()) {
      auto body = item.body.value();
      rb_hash_aset(res, rb_id2sym(rb_intern("id")), cb_str_new(item.key));
      rb_hash_aset(res, rb_id2sym(rb_intern("encoded")), cb_str_new(body.value));
      rb_hash_aset(res, rb_id2sym(rb_intern("cas")), cb_cas_to_num(body.cas));
      rb_hash_aset(res, rb_id2sym(rb_intern("flags")), UINT2NUM(body.flags));
      rb_hash_aset(res, rb_id2sym(rb_intern("expiry")), UINT2NUM(body.expiry));
      rb_hash_aset(res, rb_id2sym(rb_intern("id_only")), Qfalse);
    } else {
      rb_hash_aset(res, rb_id2sym(rb_intern("id_only")), Qtrue);
    }
    return res;
  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

VALUE cCoreScanResult;

VALUE
cb_Backend_document_scan_create(VALUE self,
                                VALUE bucket,
                                VALUE scope,
                                VALUE collection,
                                VALUE scan_type,
                                VALUE options,
                                VALUE observability_handler)
{
  auto public_cluster = cb_backend_to_public_api_cluster(self);
  auto cluster = couchbase::core::get_core_cluster(public_cluster);

  cb_check_type(bucket, T_STRING);
  cb_check_type(scope, T_STRING);
  cb_check_type(collection, T_STRING);
  cb_check_type(scan_type, T_HASH);
  if (!NIL_P(options)) {
    cb_check_type(options, T_HASH);
  }

  try {
    couchbase::core::range_scan_orchestrator_options orchestrator_options{};
    cb_extract_timeout(orchestrator_options, options);
    cb_extract_option_bool(orchestrator_options.ids_only, options, "ids_only");
    cb_extract_option_number(orchestrator_options.batch_item_limit, options, "batch_item_limit");
    cb_extract_option_number(orchestrator_options.batch_byte_limit, options, "batch_byte_limit");
    cb_extract_option_number(orchestrator_options.concurrency, options, "concurrency");

    // Extracting the mutation state
    if (VALUE mutation_state = rb_hash_aref(options, rb_id2sym(rb_intern("mutation_state")));
        !NIL_P(mutation_state)) {
      cb_check_type(mutation_state, T_ARRAY);
      auto state_size = static_cast<std::size_t>(RARRAY_LEN(mutation_state));

      if (state_size > 0) {
        auto core_mut_state = couchbase::core::mutation_state{};
        core_mut_state.tokens.reserve(state_size);
        for (std::size_t i = 0; i < state_size; ++i) {
          VALUE token = rb_ary_entry(mutation_state, static_cast<long>(i));
          cb_check_type(token, T_HASH);
          VALUE bucket_name = rb_hash_aref(token, rb_id2sym(rb_intern("bucket_name")));
          cb_check_type(bucket_name, T_STRING);
          VALUE partition_id = rb_hash_aref(token, rb_id2sym(rb_intern("partition_id")));
          cb_check_type(partition_id, T_FIXNUM);
          VALUE partition_uuid = rb_hash_aref(token, rb_id2sym(rb_intern("partition_uuid")));
          switch (TYPE(partition_uuid)) {
            case T_FIXNUM:
            case T_BIGNUM:
              break;
            default:
              throw ruby_exception(rb_eArgError, "partition_uuid must be an Integer");
          }
          VALUE sequence_number = rb_hash_aref(token, rb_id2sym(rb_intern("sequence_number")));
          switch (TYPE(sequence_number)) {
            case T_FIXNUM:
            case T_BIGNUM:
              break;
            default:
              throw ruby_exception(rb_eArgError, "sequence_number must be an Integer");
          }
          core_mut_state.tokens.emplace_back(
            cb_num2ull(partition_uuid),
            cb_num2ull(sequence_number),
            gsl::narrow_cast<std::uint16_t>(cb_num2uint(partition_id)),
            cb_string_new(bucket_name));
        }

        orchestrator_options.consistent_with = core_mut_state;
      }
    }

    auto bucket_name = cb_string_new(bucket);
    auto scope_name = cb_string_new(scope);
    auto collection_name = cb_string_new(collection);

    // Getting the operation agent
    auto agent_group = couchbase::core::agent_group(
      cluster.io_context(), couchbase::core::agent_group_config{ { cluster } });
    auto err = agent_group.open_bucket(bucket_name);
    if (err) {
      cb_throw_error_code(err, "unable to open bucket for range scan");
    }
    auto agent = agent_group.get_agent(bucket_name);
    if (!agent.has_value()) {
      throw ruby_exception(exc_couchbase_error(),
                           "Cannot perform scan operation. Unable to get operation agent");
    }

    // Getting the vbucket map
    auto config = cb_await<tl::expected<couchbase::core::topology::configuration, std::error_code>>(
      [&](auto complete) {
        cluster.with_bucket_configuration(
          bucket_name,
          [complete = std::move(complete)](std::error_code ec, const auto& cfg) mutable {
            if (ec) {
              complete(tl::unexpected(ec));
              return;
            }
            complete(*cfg);
          });
      },
      cb_backend_detached_counter(self));
    if (!config.has_value()) {
      throw ruby_exception(exc_couchbase_error(),
                           "Cannot perform scan operation. Unable to get bucket configuration");
    }
    if (!config->capabilities.supports_range_scan()) {
      throw ruby_exception(exc_feature_not_available(),
                           "Server does not support key-value scan operations");
    }
    auto vbucket_map = config->vbmap;
    if (!vbucket_map || vbucket_map->empty()) {
      throw ruby_exception(exc_couchbase_error(),
                           "Cannot perform scan operation. Unable to get vbucket map");
    }

    // Constructing the scan type
    std::variant<std::monostate,
                 couchbase::core::range_scan,
                 couchbase::core::prefix_scan,
                 couchbase::core::sampling_scan>
      core_scan_type{};
    ID scan_type_id = cb_sym2id(rb_hash_aref(scan_type, rb_id2sym(rb_intern("scan_type"))));
    if (scan_type_id == rb_intern("range")) {
      auto range_scan = couchbase::core::range_scan{};

      VALUE from_hash = rb_hash_aref(scan_type, rb_id2sym(rb_intern("from")));
      VALUE to_hash = rb_hash_aref(scan_type, rb_id2sym(rb_intern("to")));

      if (!NIL_P(from_hash)) {
        cb_check_type(from_hash, T_HASH);
        range_scan.from = couchbase::core::scan_term{};
        cb_extract_option_string(range_scan.from->term, from_hash, "term");
        cb_extract_option_bool(range_scan.from->exclusive, from_hash, "exclusive");
      }
      if (!NIL_P(to_hash)) {
        cb_check_type(to_hash, T_HASH);
        range_scan.to = couchbase::core::scan_term{};
        cb_extract_option_string(range_scan.to->term, to_hash, "term");
        cb_extract_option_bool(range_scan.to->exclusive, to_hash, "exclusive");
      }
      core_scan_type = range_scan;
    } else if (scan_type_id == rb_intern("prefix")) {
      auto prefix_scan = couchbase::core::prefix_scan{};
      cb_extract_option_string(prefix_scan.prefix, scan_type, "prefix");
      core_scan_type = prefix_scan;
    } else if (scan_type_id == rb_intern("sampling")) {
      auto sampling_scan = couchbase::core::sampling_scan{};
      cb_extract_option_number(sampling_scan.limit, scan_type, "limit");
      cb_extract_option_number(sampling_scan.seed, scan_type, "seed");
      if (!sampling_scan.seed.has_value()) {
        std::mt19937_64 rng{ std::random_device{}() };
        std::uniform_int_distribution<std::uint64_t> dist{
          0,
          static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()),
        };
        sampling_scan.seed = dist(rng);
      }
      core_scan_type = sampling_scan;
    } else {
      throw ruby_exception(exc_invalid_argument(), "Invalid scan operation type");
    }

    auto parent_span = std::make_shared<couchbase::core::tracing::wrapper_sdk_span>();
    parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::num_partitions,
                         vbucket_map->size());
    parent_span->add_bool_tag(couchbase::core::tracing::attributes::range_scan::without_content,
                              orchestrator_options.ids_only);
    if (const auto range = couchbase::core::resolve_range(core_scan_type); range.has_value()) {
      parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::scan_type, "range");
      parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::from_term,
                           couchbase::core::base64::encode(range->first.term));
      parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::to_term,
                           couchbase::core::base64::encode(range->second.term));
    } else {
      const auto& sampling = std::get<couchbase::core::sampling_scan>(core_scan_type);
      parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::scan_type, "sampling");
      parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::limit, sampling.limit);
      if (sampling.seed.has_value()) {
        parent_span->add_tag(couchbase::core::tracing::attributes::range_scan::seed,
                             sampling.seed.value());
      }
    }

    auto spans_done = std::make_shared<cb_completion_state<std::error_code>>();
    auto spans_done_completer = cb_completer<std::error_code>{ spans_done };
    auto span_tracker = std::make_shared<couchbase::core::range_scan_span_tracker>(
      [complete = std::move(spans_done_completer)](std::error_code ec) mutable {
        complete(ec);
      });

    orchestrator_options.parent_span = parent_span;
    orchestrator_options.tracer = cluster.tracer();
    orchestrator_options.span_tracker = span_tracker;

    auto orchestrator = couchbase::core::range_scan_orchestrator(cluster.io_context(),
                                                                 agent.value(),
                                                                 vbucket_map.value(),
                                                                 scope_name,
                                                                 collection_name,
                                                                 core_scan_type,
                                                                 orchestrator_options);

    // Start the scan
    auto resp = orchestrator.scan();
    if (!resp.has_value()) {
      span_tracker->finish(resp.error());
      (void)cb_await_state_drain(spans_done);
      if (!NIL_P(observability_handler)) {
        cb_add_core_spans(observability_handler, std::move(parent_span), std::nullopt, true);
      }
      cb_throw_error_code(resp.error(), "unable to start scan");
    }

    // Wrap core scan_result inside Ruby ScanResult
    // Creating a Ruby CoreScanResult object *after* checking that no error occurred during
    // orchestrator.scan()
    VALUE core_scan_result_obj = Qnil;
    cb_protect([&core_scan_result_obj] {
      core_scan_result_obj = rb_class_new_instance(0, nullptr, cCoreScanResult);
    });
    rb_ivar_set(core_scan_result_obj, rb_intern("@backend"), self);
    cb_core_scan_result_data* data = nullptr;
    TypedData_Get_Struct(
      core_scan_result_obj, cb_core_scan_result_data, &cb_core_scan_result_type, data);
    data->cluster = std::make_unique<couchbase::cluster>(std::move(public_cluster));
    data->scan_result = std::make_unique<couchbase::core::scan_result>(resp.value());
    data->parent_span = std::move(parent_span);
    data->span_tracker = std::move(span_tracker);
    data->spans_done = std::move(spans_done);
    return core_scan_result_obj;

  } catch (const std::system_error& se) {
    throw ruby_exception(cb_map_error_code(
      se.code(), fmt::format("failed to perform {}: {}", __func__, se.what()), false));
  }
  return Qnil;
}

} // namespace

void
init_range_scan(VALUE mCouchbase, VALUE cBackend)
{
  rb_define_method(
    cBackend, "document_scan_create", cb_method<cb_Backend_document_scan_create>::invoke, 6);

  cCoreScanResult = rb_define_class_under(mCouchbase, "CoreScanResult", rb_cObject);
  rb_define_alloc_func(cCoreScanResult, cb_CoreScanResult_allocate);
  rb_define_method(cCoreScanResult, "next_item", cb_method<cb_CoreScanResult_next_item>::invoke, 0);
  rb_define_method(cCoreScanResult, "cancelled?", cb_CoreScanResult_is_cancelled, 0);
  rb_define_method(cCoreScanResult, "cancel", cb_CoreScanResult_cancel, 0);
  rb_define_method(
    cCoreScanResult, "finish_tracing", cb_method<cb_CoreScanResult_finish_tracing>::invoke, 1);
}
} // namespace couchbase::ruby
