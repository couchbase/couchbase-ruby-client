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

#ifndef COUCHBASE_RUBY_RCB_LOGGER_HXX
#define COUCHBASE_RUBY_RCB_LOGGER_HXX

#include <ruby/internal/value.h>

namespace couchbase::ruby
{
void
install_terminate_handler();

// Creates the core logger: with the sink installed by set_logger if there is one, otherwise the
// built-in logger configured from the environment.
void
init_logger();

// Writes a one-time Ruby warning to stderr when no core logger is installed. Call before
// couchbase::cluster::connect() so the warning names the Ruby SDK API.
void
warn_if_logging_disabled();

void
flush_logger();

// Flushes like flush_logger, but returns the rb_protect state of a failed logger call instead of
// re-raising it. The caller jumps with it once its own C++ objects are destroyed.
int
try_flush_logger();

// Like try_flush_logger, but accepts asynchronous interrupts while the logger runs, even inside
// Thread.handle_interrupt(Object => :never). An interrupt delivered there ends the flush as a
// failed logger call and is returned as its rb_protect state. One deferred before the call is
// delivered at the first logger call, and stays deferred when nothing is queued.
int
try_flush_logger_interruptible();

void
init_logger_methods(VALUE cBackend);

} // namespace couchbase::ruby

#endif
