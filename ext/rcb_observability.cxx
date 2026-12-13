/* -*- Mode: C++; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 *   Copyright 2025-Present Couchbase, Inc.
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

#include "rcb_observability.hxx"

#include "rcb_backend.hxx"
#include "rcb_utils.hxx"

#include <core/cluster.hxx>
#include <core/cluster_label_listener.hxx>
#include <core/tracing/wrapper_sdk_tracer.hxx>

#include <ruby.h>

#include <chrono>
#include <memory>

namespace couchbase::ruby
{
namespace
{
VALUE
core_span_attributes_to_rb_hash(
  const std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span>& core_span)
{
  VALUE attributes = rb_hash_new();

  for (const auto& [key, value] : core_span->uint_tags()) {
    rb_hash_aset(attributes, cb_str_new(key), ULL2NUM(value));
  }

  for (const auto& [key, value] : core_span->string_tags()) {
    rb_hash_aset(attributes, cb_str_new(key), cb_str_new(value));
  }

  for (const auto& [key, value] : core_span->bool_tags()) {
    rb_hash_aset(attributes, cb_str_new(key), value ? Qtrue : Qfalse);
  }

  return attributes;
}

VALUE
core_span_to_rb_hash(const std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span>& core_span)
{
  VALUE res = rb_hash_new();

  static VALUE sym_name = rb_id2sym(rb_intern("name"));
  static VALUE sym_attributes = rb_id2sym(rb_intern("attributes"));
  static VALUE sym_start_timestamp = rb_id2sym(rb_intern("start_timestamp"));
  static VALUE sym_end_timestamp = rb_id2sym(rb_intern("end_timestamp"));
  static VALUE sym_children = rb_id2sym(rb_intern("children"));

  VALUE attributes = core_span_attributes_to_rb_hash(core_span);

  rb_hash_aset(res, sym_name, cb_str_new(core_span->name()));
  rb_hash_aset(res, sym_attributes, attributes);
  rb_hash_aset(res,
               sym_start_timestamp,
               LL2NUM(std::chrono::duration_cast<std::chrono::microseconds>(
                        core_span->start_time().time_since_epoch())
                        .count()));
  rb_hash_aset(res,
               sym_end_timestamp,
               LL2NUM(std::chrono::duration_cast<std::chrono::microseconds>(
                        core_span->end_time().time_since_epoch())
                        .count()));

  const auto child_spans = core_span->children();
  VALUE children = rb_ary_new_capa(static_cast<long>(child_spans.size()));
  for (const auto& child : child_spans) {
    rb_ary_push(children, core_span_to_rb_hash(child));
  }
  rb_hash_aset(res, sym_children, children);

  return res;
}
} // namespace

void
cb_add_core_spans(VALUE observability_handler,
                  std::shared_ptr<couchbase::core::tracing::wrapper_sdk_span> parent_span,
                  std::optional<std::size_t> retry_attempts,
                  bool include_parent_attributes)
{
  const auto children = parent_span->children();
  VALUE spans = rb_ary_new_capa(static_cast<long>(children.size()));

  for (const auto& child : children) {
    rb_ary_push(spans, core_span_to_rb_hash(child));
  }

  VALUE parent_attributes =
    include_parent_attributes ? core_span_attributes_to_rb_hash(parent_span) : Qnil;

  cb_protect([observability_handler, spans, retry_attempts, parent_attributes] {
    if (!NIL_P(parent_attributes)) {
      static ID add_backend_attrs_func = rb_intern("add_attributes_from_backend");
      rb_funcall(observability_handler, add_backend_attrs_func, 1, parent_attributes);
    }

    static ID add_backend_spans_func = rb_intern("add_spans_from_backend");
    rb_funcall(observability_handler, add_backend_spans_func, 1, spans);

    if (retry_attempts.has_value()) {
      static ID add_retries_func = rb_intern("add_retries");
      rb_funcall(observability_handler, add_retries_func, 1, ULONG2NUM(retry_attempts.value()));
    }
  });
}

namespace
{
VALUE
cb_Backend_cluster_labels(VALUE self)
{
  VALUE res = rb_hash_new();
  {
    auto cluster = cb_backend_to_core_api_cluster(self);
    auto labels = cluster.cluster_label_listener()->cluster_labels();

    static const auto sym_cluster_name = rb_id2sym(rb_intern("cluster_name"));
    static const auto sym_cluster_uuid = rb_id2sym(rb_intern("cluster_uuid"));

    if (labels.cluster_name.has_value()) {
      rb_hash_aset(res, sym_cluster_name, cb_str_new(labels.cluster_name.value()));
    } else {
      rb_hash_aset(res, sym_cluster_name, Qnil);
    }
    if (labels.cluster_uuid.has_value()) {
      rb_hash_aset(res, sym_cluster_uuid, cb_str_new(labels.cluster_uuid.value()));
    } else {
      rb_hash_aset(res, sym_cluster_uuid, Qnil);
    }
  }
  return res;
}
} // namespace

void
init_observability(VALUE cBackend)
{
  rb_define_method(cBackend, "cluster_labels", cb_method<cb_Backend_cluster_labels>::invoke, 0);
}
} // namespace couchbase::ruby
