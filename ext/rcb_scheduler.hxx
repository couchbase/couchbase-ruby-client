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

#ifndef COUCHBASE_RUBY_RCB_SCHEDULER_HXX
#define COUCHBASE_RUBY_RCB_SCHEDULER_HXX

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>

#include <ruby/internal/value.h>

#include "rcb_exceptions.hxx"

namespace couchbase::ruby
{
class scheduler_hub_state;

enum class cb_wait_mode {
  detach_on_interrupt,
  drain_on_interrupt,
};

using detached_counter_ptr = std::shared_ptr<std::atomic<std::size_t>>;

class cb_completion_base
{
public:
  cb_completion_base() = default;
  cb_completion_base(const cb_completion_base&) = delete;
  cb_completion_base(cb_completion_base&&) = delete;
  auto operator=(const cb_completion_base&) -> cb_completion_base& = delete;
  auto operator=(cb_completion_base&&) -> cb_completion_base& = delete;
  virtual ~cb_completion_base() = default;

  [[nodiscard]] auto is_done_fast() const noexcept -> bool
  {
    // Acquire pairs with the release store in complete_locked() / fail_broken(), publishing the
    // stored result or broken flag to the Ruby thread.
    return done_fast_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto is_detached() const noexcept -> bool
  {
    // Acquire pairs with the release store in detach(), allowing streaming callbacks to cancel
    // early when the waiting fiber has already unwound.
    return detached_fast_.load(std::memory_order_acquire);
  }

  [[nodiscard]] auto is_broken() const noexcept -> bool
  {
    return broken_;
  }

  auto attach(std::shared_ptr<scheduler_hub_state> hub, std::uint64_t waiter_id) -> bool;

  void clear_hub();

  void detach(detached_counter_ptr counter);

  void wait_blocking();

  void fail_broken();

protected:
  void finish_and_notify(std::unique_lock<std::mutex>& lock);

  std::mutex mutex_{};
  std::condition_variable cv_{};
  std::shared_ptr<scheduler_hub_state> hub_{};
  std::uint64_t waiter_id_{ 0 };
  detached_counter_ptr detached_counter_{};
  bool done_{ false };
  bool detached_{ false };
  bool broken_{ false };
  std::atomic<bool> done_fast_{ false };
  std::atomic<bool> detached_fast_{ false };
};

template<typename T>
class cb_completion_state : public cb_completion_base
{
public:
  template<typename U>
  void complete(U&& value)
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (done_) {
      return;
    }
    if (!detached_) {
      result_.emplace(std::forward<U>(value));
    }
    finish_and_notify(lock);
  }

  auto take_result() -> T
  {
    if (broken_) {
      throw ruby_exception(
        cb_exc_new(exc_couchbase_error(), "unable to wait for the operation result: broken state"));
    }
    return std::move(*result_);
  }

private:
  std::optional<T> result_{};
};

template<>
class cb_completion_state<void> : public cb_completion_base
{
public:
  void complete()
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (done_) {
      return;
    }
    finish_and_notify(lock);
  }

  void take_result()
  {
    if (broken_) {
      throw ruby_exception(
        cb_exc_new(exc_couchbase_error(), "unable to wait for the operation result: broken state"));
    }
  }
};

// Copyable completion callable wrapping a shared completion state. If the last copy is destroyed
// without fulfilling the state, the guard completes the state as broken so any waiter unblocks.
template<typename T>
class cb_completer
{
public:
  explicit cb_completer(std::shared_ptr<cb_completion_state<T>> state)
    : guard_(std::make_shared<fulfillment_guard>(std::move(state)))
  {
  }

  template<typename U = T, std::enable_if_t<!std::is_void_v<U>, int> = 0>
  void operator()(U&& value) const
  {
    guard_->state->complete(std::forward<U>(value));
  }

  template<typename U = T, std::enable_if_t<std::is_void_v<U>, int> = 0>
  void operator()() const
  {
    guard_->state->complete();
  }

  [[nodiscard]] auto is_detached() const noexcept -> bool
  {
    return guard_->state->is_detached();
  }

private:
  struct fulfillment_guard {
    std::shared_ptr<cb_completion_state<T>> state;

    explicit fulfillment_guard(std::shared_ptr<cb_completion_state<T>> s)
      : state(std::move(s))
    {
    }

    ~fulfillment_guard()
    {
      if (state && !state->is_done_fast()) {
        state->fail_broken();
      }
    }
  };

  std::shared_ptr<fulfillment_guard> guard_;
};

void
cb_await_base(const std::shared_ptr<cb_completion_base>& state,
              cb_wait_mode mode,
              detached_counter_ptr detached_counter = nullptr,
              const std::function<void()>& on_interrupt = nullptr);

template<typename T>
inline auto
cb_await_state(const std::shared_ptr<cb_completion_state<T>>& state,
               detached_counter_ptr detached_counter = nullptr,
               const std::function<void()>& on_interrupt = nullptr) -> T
{
  cb_await_base(
    state, cb_wait_mode::detach_on_interrupt, std::move(detached_counter), on_interrupt);
  return state->take_result();
}

template<typename T>
inline auto
cb_await_state_drain(const std::shared_ptr<cb_completion_state<T>>& state,
                     const std::function<void()>& on_interrupt = nullptr) -> T
{
  cb_await_base(state, cb_wait_mode::drain_on_interrupt, nullptr, on_interrupt);
  return state->take_result();
}

template<typename T, typename Dispatch>
inline auto
cb_await(Dispatch&& dispatch,
         detached_counter_ptr detached_counter = nullptr,
         const std::function<void()>& on_interrupt = nullptr) -> T
{
  auto state = std::make_shared<cb_completion_state<T>>();
  dispatch(cb_completer<T>{ state });
  return cb_await_state<T>(state, std::move(detached_counter), on_interrupt);
}

template<typename T, typename Dispatch>
inline auto
cb_await_drain(Dispatch&& dispatch, const std::function<void()>& on_interrupt = nullptr) -> T
{
  auto state = std::make_shared<cb_completion_state<T>>();
  dispatch(cb_completer<T>{ state });
  return cb_await_state_drain<T>(state, on_interrupt);
}

void
notify_fork_scheduler_hubs_child();

void
init_scheduler(VALUE cBackend);
} // namespace couchbase::ruby

#endif
