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

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>

#include <fcntl.h>

namespace couchbase::ruby::win32_wakeup
{
// Native WinSock2 helpers live above <ruby.h>, which redefines socket/send/recv/etc. to
// rb_w32_* CRT-descriptor wrappers.
inline auto
create_loopback_pair(SOCKET& read_sock, SOCKET& write_sock) -> bool
{
  read_sock = INVALID_SOCKET;
  write_sock = INVALID_SOCKET;

  SOCKET listener = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (listener == INVALID_SOCKET) {
    return false;
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;

  if (::bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR ||
      ::listen(listener, 1) == SOCKET_ERROR) {
    ::closesocket(listener);
    return false;
  }

  int addr_len = sizeof(addr);
  if (::getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &addr_len) == SOCKET_ERROR) {
    ::closesocket(listener);
    return false;
  }

  SOCKET writer = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (writer == INVALID_SOCKET) {
    ::closesocket(listener);
    return false;
  }

  if (::connect(writer, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
    ::closesocket(writer);
    ::closesocket(listener);
    return false;
  }

  SOCKET reader = ::accept(listener, nullptr, nullptr);
  ::closesocket(listener);
  if (reader == INVALID_SOCKET) {
    ::closesocket(writer);
    return false;
  }

  int nodelay = 1;
  ::setsockopt(
    writer, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&nodelay), sizeof(nodelay));
  u_long nonblock = 1;
  if (::ioctlsocket(writer, FIONBIO, &nonblock) == SOCKET_ERROR ||
      ::ioctlsocket(reader, FIONBIO, &nonblock) == SOCKET_ERROR) {
    ::closesocket(writer);
    ::closesocket(reader);
    return false;
  }

  read_sock = reader;
  write_sock = writer;
  return true;
}

inline void
write_byte(SOCKET sock)
{
  if (sock == INVALID_SOCKET) {
    return;
  }
  const char byte = 1;
  (void)::send(sock, &byte, 1, 0);
}

inline void
drain_socket(SOCKET sock)
{
  if (sock == INVALID_SOCKET) {
    return;
  }
  char buf[64];
  while (::recv(sock, buf, sizeof(buf), 0) > 0) {
  }
}

inline void
close_socket(SOCKET& sock)
{
  if (sock != INVALID_SOCKET) {
    ::closesocket(sock);
    sock = INVALID_SOCKET;
  }
}
} // namespace couchbase::ruby::win32_wakeup
#else
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/eventfd.h>
#endif
#endif

#include <core/logger/logger.hxx>

#include <algorithm>
#include <atomic>
#include <deque>
#include <memory>
#include <mutex>
#include <new>
#include <utility>
#include <vector>

#include <ruby.h>
#include <ruby/fiber/scheduler.h>
#include <ruby/io.h>
#include <ruby/thread.h>

#include "rcb_logger.hxx"
#include "rcb_scheduler.hxx"
#include "rcb_utils.hxx"

namespace couchbase::ruby
{
class scheduler_hub_state
{
public:
  scheduler_hub_state() = default;
  scheduler_hub_state(const scheduler_hub_state&) = delete;
  scheduler_hub_state(scheduler_hub_state&&) = delete;
  auto operator=(const scheduler_hub_state&) -> scheduler_hub_state& = delete;
  auto operator=(scheduler_hub_state&&) -> scheduler_hub_state& = delete;

  ~scheduler_hub_state()
  {
    close_fds();
  }

  auto open(int& ruby_read_fd) -> bool
  {
#if defined(__linux__)
    int fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
      return false;
    }
    event_fd_ = fd;
    owner_pid_ = ::getpid();
    ruby_read_fd = fd;
    return true;
#elif defined(_WIN32)
    SOCKET r_sock = INVALID_SOCKET;
    SOCKET w_sock = INVALID_SOCKET;
    if (!win32_wakeup::create_loopback_pair(r_sock, w_sock)) {
      return false;
    }
    int fd =
      rb_w32_wrap_io_handle(reinterpret_cast<HANDLE>(r_sock), O_RDONLY | O_BINARY | O_NONBLOCK);
    if (fd < 0) {
      win32_wakeup::close_socket(r_sock);
      win32_wakeup::close_socket(w_sock);
      return false;
    }
    read_sock_ = r_sock;
    write_sock_ = w_sock;
    ruby_read_fd = fd;
    return true;
#else
    int fds[2]{ -1, -1 };
    if (::pipe(fds) != 0) {
      return false;
    }
    auto configure_fd = [](int fd) -> bool {
      int flags = ::fcntl(fd, F_GETFD);
      if (flags < 0 || ::fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0) {
        return false;
      }
      int status = ::fcntl(fd, F_GETFL);
      if (status < 0 || ::fcntl(fd, F_SETFL, status | O_NONBLOCK) < 0) {
        return false;
      }
      return true;
    };
    if (!configure_fd(fds[0]) || !configure_fd(fds[1])) {
      ::close(fds[0]);
      ::close(fds[1]);
      return false;
    }
    read_fd_ = fds[0];
    write_fd_ = fds[1];
    owner_pid_ = ::getpid();
    ruby_read_fd = fds[0];
    return true;
#endif
  }

  [[nodiscard]] auto is_valid_for_current_process() const noexcept -> bool
  {
#if !defined(_WIN32)
    if (owner_pid_ != ::getpid()) {
      return false;
    }
#endif
    return !closed_.load(std::memory_order_acquire);
  }

  // Called from Asio worker threads without the GVL.
  void notify_ready(std::uint64_t waiter_id)
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (closed_.load(std::memory_order_acquire)) {
      return;
    }
    ready_ids_.push_back(waiter_id);
    if (!signaled_) {
      signaled_ = true;
      write_wakeup_locked();
    }
  }

  // Called only on the owning Ruby thread with the GVL held.
  void requeue_ready(std::deque<std::uint64_t>& pending)
  {
    if (pending.empty()) {
      return;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (closed_.load(std::memory_order_acquire)) {
      return;
    }
    ready_ids_.insert(ready_ids_.begin(), pending.begin(), pending.end());
    pending.clear();
    if (!signaled_) {
      signaled_ = true;
      write_wakeup_locked();
    }
  }

  // Called only on the owning Ruby thread with the GVL held.
  void drain_wakeup_and_take_ready(std::deque<std::uint64_t>& out)
  {
    drain_fd();
    std::lock_guard<std::mutex> lock(mutex_);
    signaled_ = false;
    out.swap(ready_ids_);
  }

  // Called only when no other thread can access this hub: from the destructor after the last
  // shared_ptr expires, or from the single-threaded child immediately after fork(2).
  void close_fds() noexcept
  {
    closed_.store(true, std::memory_order_release);
#if defined(__linux__)
    if (event_fd_ >= 0) {
      ::close(event_fd_);
      event_fd_ = -1;
    }
#elif defined(_WIN32)
    // read_sock_ is owned and closed by the Ruby IO wrapper created via rb_w32_wrap_io_handle.
    read_sock_ = INVALID_SOCKET;
    win32_wakeup::close_socket(write_sock_);
#else
    if (read_fd_ >= 0) {
      ::close(read_fd_);
      read_fd_ = -1;
    }
    if (write_fd_ >= 0) {
      ::close(write_fd_);
      write_fd_ = -1;
    }
#endif
  }

  // Accessed only on the owning Ruby thread with the GVL held.
  auto allocate_waiter_id() noexcept -> std::uint64_t
  {
    auto id = next_waiter_id_++;
    if (id == 0) {
      id = next_waiter_id_++;
    }
    return id;
  }

  std::size_t active_awaits_{ 0 };
  bool has_leader_{ false };

private:
  void write_wakeup_locked()
  {
#if defined(__linux__)
    if (event_fd_ < 0) {
      return;
    }
    const std::uint64_t one = 1;
    ssize_t rc = 0;
    do {
      rc = ::write(event_fd_, &one, sizeof(one));
    } while (rc < 0 && errno == EINTR);
#elif defined(_WIN32)
    win32_wakeup::write_byte(write_sock_);
#else
    if (write_fd_ < 0) {
      return;
    }
    const char byte = 1;
    ssize_t rc = 0;
    do {
      rc = ::write(write_fd_, &byte, 1);
    } while (rc < 0 && errno == EINTR);
#endif
  }

  void drain_fd()
  {
#if defined(__linux__)
    if (event_fd_ < 0) {
      return;
    }
    std::uint64_t value = 0;
    for (;;) {
      ssize_t rc = ::read(event_fd_, &value, sizeof(value));
      if (rc > 0) {
        continue;
      }
      if (rc < 0 && errno == EINTR) {
        continue;
      }
      break;
    }
#elif defined(_WIN32)
    win32_wakeup::drain_socket(read_sock_);
#else
    if (read_fd_ < 0) {
      return;
    }
    char buf[64];
    for (;;) {
      ssize_t rc = ::read(read_fd_, buf, sizeof(buf));
      if (rc > 0) {
        continue;
      }
      if (rc < 0 && errno == EINTR) {
        continue;
      }
      break;
    }
#endif
  }

  std::mutex mutex_{};
  std::deque<std::uint64_t> ready_ids_{};
  bool signaled_{ false };
  std::atomic<bool> closed_{ false };
  std::uint64_t next_waiter_id_{ 1 };
#if defined(__linux__)
  int event_fd_{ -1 };
  pid_t owner_pid_{ 0 };
#elif defined(_WIN32)
  SOCKET read_sock_{ INVALID_SOCKET };
  SOCKET write_sock_{ INVALID_SOCKET };
#else
  int read_fd_{ -1 };
  int write_fd_{ -1 };
  pid_t owner_pid_{ 0 };
#endif
};

auto
cb_completion_base::attach(std::shared_ptr<scheduler_hub_state> hub, std::uint64_t waiter_id)
  -> bool
{
  std::lock_guard<std::mutex> lock(mutex_);
  if (done_) {
    return false;
  }
  hub_ = std::move(hub);
  waiter_id_ = waiter_id;
  return true;
}

void
cb_completion_base::clear_hub()
{
  std::lock_guard<std::mutex> lock(mutex_);
  hub_.reset();
  waiter_id_ = 0;
}

void
cb_completion_base::detach(detached_counter_ptr counter)
{
  std::size_t detached_count = 0;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    hub_.reset();
    waiter_id_ = 0;
    if (!done_ && !detached_) {
      detached_ = true;
      detached_fast_.store(true, std::memory_order_release);
      if (counter) {
        detached_count = counter->fetch_add(1, std::memory_order_relaxed) + 1;
        detached_counter_ = std::move(counter);
      }
    }
  }
  if (detached_count >= 64 && (detached_count & (detached_count - 1)) == 0) {
    CB_LOG_WARNING("high number of detached in-flight operations after interrupted waits: {}",
                   detached_count);
  }
}

void
cb_completion_base::wait_blocking()
{
  std::unique_lock<std::mutex> lock(mutex_);
  cv_.wait(lock, [this] {
    return done_;
  });
}

void
cb_completion_base::fail_broken()
{
  std::unique_lock<std::mutex> lock(mutex_);
  if (done_) {
    return;
  }
  broken_ = true;
  finish_and_notify(lock);
}

void
cb_completion_base::finish_and_notify(std::unique_lock<std::mutex>& lock)
{
  done_ = true;
  done_fast_.store(true, std::memory_order_release);
  auto hub = std::move(hub_);
  auto waiter_id = waiter_id_;
  waiter_id_ = 0;
  bool was_detached = detached_;
  auto counter = std::move(detached_counter_);
  lock.unlock();

  cv_.notify_one();
  if (hub && waiter_id != 0) {
    hub->notify_ready(waiter_id);
  }
  if (was_detached && counter) {
    counter->fetch_sub(1, std::memory_order_relaxed);
  }
}

namespace
{
class hub_registry
{
public:
  void add(const std::shared_ptr<scheduler_hub_state>& hub)
  {
    std::lock_guard<std::mutex> lock(mutex_);
    hubs_.erase(std::remove_if(hubs_.begin(),
                               hubs_.end(),
                               [](const std::weak_ptr<scheduler_hub_state>& w) {
                                 return w.expired();
                               }),
                hubs_.end());
    hubs_.emplace_back(hub);
  }

  void close_all_in_child()
  {
    // Runs single-threaded in the forked child after fork(2).
    std::vector<std::shared_ptr<scheduler_hub_state>> live{};
    {
      std::lock_guard<std::mutex> lock(mutex_);
      for (const auto& weak : hubs_) {
        if (auto hub = weak.lock()) {
          live.push_back(std::move(hub));
        }
      }
      hubs_.clear();
    }
    for (const auto& hub : live) {
      hub->close_fds();
    }
  }

private:
  std::mutex mutex_{};
  std::vector<std::weak_ptr<scheduler_hub_state>> hubs_{};
};

hub_registry registered_hubs;

struct cb_scheduler_hub_data {
  std::shared_ptr<scheduler_hub_state> state;
};

void
cb_SchedulerHub_free(void* ptr)
{
  auto* data = static_cast<cb_scheduler_hub_data*>(ptr);
  data->~cb_scheduler_hub_data();
  ruby_xfree(data);
}

auto
cb_SchedulerHub_memsize(const void* ptr) -> size_t
{
  const auto* data = static_cast<const cb_scheduler_hub_data*>(ptr);
  size_t total = sizeof(*data);
  if (data->state) {
    total += sizeof(scheduler_hub_state);
  }
  return total;
}

const rb_data_type_t cb_scheduler_hub_type = []() constexpr {
  rb_data_type_t type{};
  type.wrap_struct_name = "Couchbase/Backend/SchedulerHub";
  type.function.dfree = cb_SchedulerHub_free;
  type.function.dsize = cb_SchedulerHub_memsize;
  type.flags = RUBY_TYPED_FREE_IMMEDIATELY | RUBY_TYPED_WB_PROTECTED;
  return type;
}();

VALUE cSchedulerHub = Qnil;
ID id_thread_hub = 0;
ID id_ivar_read_io = 0;
ID id_ivar_waiters = 0;
ID id_ivar_blocker = 0;
ID id_ivar_scheduler = 0;

VALUE
cb_SchedulerHub_allocate(VALUE klass)
{
  cb_scheduler_hub_data* data = nullptr;
  VALUE obj = TypedData_Make_Struct(klass, cb_scheduler_hub_data, &cb_scheduler_hub_type, data);
  new (data) cb_scheduler_hub_data();
  return obj;
}

auto
is_ruby_exception(VALUE val) -> bool
{
  return RB_TYPE_P(val, T_OBJECT) && rb_obj_is_kind_of(val, rb_eException) == Qtrue;
}

void
restore_exception_errinfo(VALUE interrupt)
{
  if (is_ruby_exception(interrupt)) {
    rb_set_errinfo(interrupt);
  }
}

void
record_jump_state(int next_state, bool preserve_existing, int& jump_state, VALUE& interrupt)
{
  if (next_state == 0) {
    return;
  }
  // Keep the original jump when it is an Exception that restore_exception_errinfo() can reinstate.
  // Non-Exception jump payloads (such as TAG_FATAL from Thread#kill/Fiber#kill) live in ec->errinfo
  // as internal T_IMEMO objects; if a later rb_protect overwrote ec->errinfo, adopt the new tag so
  // rb_jump_tag() always matches ec->errinfo.
  if (!preserve_existing || jump_state == 0 || !is_ruby_exception(interrupt)) {
    jump_state = next_state;
    interrupt = rb_errinfo();
  }
}

auto
get_or_create_thread_hub(VALUE scheduler, std::shared_ptr<scheduler_hub_state>& out_state) -> VALUE
{
  VALUE thread = rb_thread_current();
  // Stored on the Thread object itself (not rb_thread_local_aref, which is Fiber-local) so all
  // fibers executing on this Ruby thread share one SchedulerHub and one wakeup channel.
  VALUE hub_obj = rb_ivar_get(thread, id_thread_hub);
  if (!NIL_P(hub_obj) && rb_typeddata_is_kind_of(hub_obj, &cb_scheduler_hub_type) != 0) {
    // Reuse the hub while idle (@scheduler == nil) or bound to the same scheduler. When a
    // different scheduler replaces one that aborted with active waiters, retire the old hub so
    // abandoned fibers and their pending wakeups remain isolated from the new scheduler.
    VALUE prev_scheduler = rb_ivar_get(hub_obj, id_ivar_scheduler);
    if (NIL_P(prev_scheduler) || prev_scheduler == scheduler) {
      cb_scheduler_hub_data* data = nullptr;
      TypedData_Get_Struct(hub_obj, cb_scheduler_hub_data, &cb_scheduler_hub_type, data);
      if (data->state && data->state->is_valid_for_current_process()) {
        out_state = data->state;
        return hub_obj;
      }
    }
  }

  auto state = std::make_shared<scheduler_hub_state>();
  int ruby_read_fd = -1;
  if (!state->open(ruby_read_fd)) {
    throw ruby_exception(
      cb_exc_new(exc_couchbase_error(), "unable to create fiber scheduler wakeup channel"));
  }

  VALUE new_hub = Qnil;
  cb_protect([&] {
    new_hub = cb_SchedulerHub_allocate(cSchedulerHub);
#if defined(_WIN32)
    constexpr int io_mode = FMODE_READABLE | FMODE_BINMODE;
#else
    constexpr int io_mode = FMODE_READABLE | FMODE_BINMODE | FMODE_EXTERNAL;
#endif
    VALUE read_io = rb_io_open_descriptor(rb_cIO, ruby_read_fd, io_mode, Qnil, Qnil, nullptr);
    VALUE waiters = rb_hash_new();
    VALUE blocker = rb_obj_freeze(rb_obj_alloc(rb_cObject));
    rb_ivar_set(new_hub, id_ivar_read_io, read_io);
    rb_ivar_set(new_hub, id_ivar_waiters, waiters);
    rb_ivar_set(new_hub, id_ivar_blocker, blocker);
    rb_ivar_set(new_hub, id_ivar_scheduler, Qnil);
  });

  cb_scheduler_hub_data* data = nullptr;
  TypedData_Get_Struct(new_hub, cb_scheduler_hub_data, &cb_scheduler_hub_type, data);
  data->state = state;
  registered_hubs.add(state);

  cb_protect([&] {
    rb_ivar_set(thread, id_thread_hub, new_hub);
  });

  out_state = std::move(state);
  return new_hub;
}

void
await_blocking_without_gvl(const std::shared_ptr<cb_completion_base>& state,
                           bool preserve_existing_interrupt,
                           int& jump_state,
                           VALUE& interrupt)
{
  struct blocking_pack {
    cb_completion_base* state;
    bool done{ false };

    static auto wait(void* param) -> void*
    {
      auto* pack = static_cast<blocking_pack*>(param);
      pack->state->wait_blocking();
      pack->done = true;
      return nullptr;
    }

    static auto protected_wait(VALUE param) -> VALUE
    {
      rb_thread_call_without_gvl(
        wait,
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast,performance-no-int-to-ptr)
        reinterpret_cast<void*>(param),
        nullptr,
        nullptr);
      return Qnil;
    }
  } pack{ state.get() };

  while (!pack.done) {
    int next = 0;
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    rb_protect(blocking_pack::protected_wait, reinterpret_cast<VALUE>(&pack), &next);
    record_jump_state(next, preserve_existing_interrupt, jump_state, interrupt);
  }
}

auto
unblock_fiber(VALUE scheduler, VALUE blocker, VALUE fiber, int& jump_state, VALUE& interrupt)
  -> bool
{
  struct unblock_args {
    VALUE scheduler;
    VALUE blocker;
    VALUE fiber;
  } args{ scheduler, blocker, fiber };

  int state = 0;
  rb_protect(
    [](VALUE param) noexcept -> VALUE {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
      const auto* a = reinterpret_cast<const unblock_args*>(param);
      return rb_fiber_scheduler_unblock(a->scheduler, a->blocker, a->fiber);
    },
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    reinterpret_cast<VALUE>(&args),
    &state);
  if (state != 0) {
    record_jump_state(state, true, jump_state, interrupt);
    return false;
  }
  return true;
}

void
unblock_ready_waiters(VALUE scheduler,
                      VALUE blocker,
                      VALUE waiters,
                      scheduler_hub_state& hub,
                      std::deque<std::uint64_t>& ready_ids,
                      std::uint64_t self_id,
                      int& jump_state,
                      VALUE& interrupt)
{
  while (!ready_ids.empty()) {
    auto rid = ready_ids.front();
    ready_ids.pop_front();
    if (rid == self_id) {
      continue;
    }
    VALUE key = ULL2NUM(rid);
    VALUE fiber = rb_hash_delete(waiters, key);
    if (NIL_P(fiber)) {
      continue;
    }
    if (!unblock_fiber(scheduler, blocker, fiber, jump_state, interrupt)) {
      rb_hash_aset(waiters, key, fiber);
      ready_ids.push_front(rid);
      hub.requeue_ready(ready_ids);
      return;
    }
  }
}

auto
pop_first_waiter(VALUE waiters, VALUE& out_key, VALUE& out_fiber) -> bool
{
  struct first_entry {
    VALUE key{ Qundef };
    VALUE fiber{ Qnil };
  } found{};
  rb_hash_foreach(
    waiters,
    [](VALUE key, VALUE val, VALUE arg) -> int {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
      auto* entry = reinterpret_cast<first_entry*>(arg);
      entry->key = key;
      entry->fiber = val;
      return ST_STOP;
    },
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    reinterpret_cast<VALUE>(&found));
  if (found.key == Qundef) {
    return false;
  }
  rb_hash_delete(waiters, found.key);
  out_key = found.key;
  out_fiber = found.fiber;
  return true;
}

void
promote_next_follower(VALUE scheduler,
                      VALUE blocker,
                      VALUE waiters,
                      int& jump_state,
                      VALUE& interrupt)
{
  VALUE key = Qnil;
  VALUE fiber = Qnil;
  if (!pop_first_waiter(waiters, key, fiber)) {
    return;
  }
  if (!unblock_fiber(scheduler, blocker, fiber, jump_state, interrupt)) {
    rb_hash_aset(waiters, key, fiber);
  }
}

void
cleanup_on_interrupt(const std::shared_ptr<cb_completion_base>& state,
                     cb_wait_mode mode,
                     detached_counter_ptr detached_counter,
                     const std::function<void()>& on_interrupt,
                     int& jump_state,
                     VALUE& interrupt)
{
  if (on_interrupt) {
    on_interrupt();
  }
  if (mode == cb_wait_mode::drain_on_interrupt) {
    state->clear_hub();
    if (!state->is_done_fast()) {
      await_blocking_without_gvl(state, true, jump_state, interrupt);
    }
  } else {
    state->detach(std::move(detached_counter));
  }
}
} // namespace

void
cb_await_base(const std::shared_ptr<cb_completion_base>& state,
              cb_wait_mode mode,
              detached_counter_ptr detached_counter,
              const std::function<void()>& on_interrupt)
{
  if (state->is_done_fast()) {
    cb_protect([] {
      flush_logger();
    });
    return;
  }

  VALUE scheduler = rb_fiber_scheduler_current();
  if (NIL_P(scheduler)) {
    int jump_state = 0;
    VALUE interrupt = Qnil;
    await_blocking_without_gvl(state, false, jump_state, interrupt);
    if (jump_state != 0) {
      restore_exception_errinfo(interrupt);
      throw ruby_jump(jump_state);
    }
    cb_protect([] {
      flush_logger();
    });
    return;
  }

  std::shared_ptr<scheduler_hub_state> hub{};
  VALUE hub_obj = Qnil;
  try {
    hub_obj = get_or_create_thread_hub(scheduler, hub);
  } catch (const ruby_jump& e) {
    int jump_state = e.state();
    VALUE interrupt = rb_errinfo();
    cleanup_on_interrupt(
      state, mode, std::move(detached_counter), on_interrupt, jump_state, interrupt);
    RB_GC_GUARD(interrupt);
    restore_exception_errinfo(interrupt);
    throw ruby_jump(jump_state);
  } catch (...) {
    int ignored_jump = 0;
    VALUE ignored_interrupt = Qnil;
    cleanup_on_interrupt(
      state, mode, std::move(detached_counter), on_interrupt, ignored_jump, ignored_interrupt);
    RB_GC_GUARD(ignored_interrupt);
    throw;
  }
  VALUE read_io = rb_ivar_get(hub_obj, id_ivar_read_io);
  VALUE waiters = rb_ivar_get(hub_obj, id_ivar_waiters);
  VALUE blocker = rb_ivar_get(hub_obj, id_ivar_blocker);

  const auto waiter_id = hub->allocate_waiter_id();
  if (!state->attach(hub, waiter_id)) {
    cb_protect([] {
      flush_logger();
    });
    return;
  }

  if (rb_ivar_get(hub_obj, id_ivar_scheduler) != scheduler) {
    rb_ivar_set(hub_obj, id_ivar_scheduler, scheduler);
  }
  ++hub->active_awaits_;

  int jump_state = 0;
  VALUE interrupt = Qnil;

  while (!state->is_done_fast() && jump_state == 0) {
    if (!hub->has_leader_) {
      hub->has_leader_ = true;
      while (!state->is_done_fast() && jump_state == 0) {
        std::deque<std::uint64_t> ready_ids{};
        hub->drain_wakeup_and_take_ready(ready_ids);
        if (!ready_ids.empty()) {
          unblock_ready_waiters(
            scheduler, blocker, waiters, *hub, ready_ids, waiter_id, jump_state, interrupt);
        }
        if (state->is_done_fast() || jump_state != 0) {
          break;
        }
        struct io_wait_args {
          VALUE scheduler;
          VALUE io;
        } args{ scheduler, read_io };
        rb_protect(
          [](VALUE param) noexcept -> VALUE {
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
            const auto* a = reinterpret_cast<const io_wait_args*>(param);
            return rb_fiber_scheduler_io_wait_readable(a->scheduler, a->io);
          },
          // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
          reinterpret_cast<VALUE>(&args),
          &jump_state);
        if (jump_state != 0) {
          interrupt = rb_errinfo();
        }
      }
      if (jump_state == 0) {
        std::deque<std::uint64_t> ready_ids{};
        hub->drain_wakeup_and_take_ready(ready_ids);
        if (!ready_ids.empty()) {
          unblock_ready_waiters(
            scheduler, blocker, waiters, *hub, ready_ids, waiter_id, jump_state, interrupt);
        }
      }
      hub->has_leader_ = false;
    } else {
      struct register_args {
        VALUE waiters;
        std::uint64_t id;
      } reg_args{ waiters, waiter_id };
      rb_protect(
        [](VALUE param) noexcept -> VALUE {
          // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
          const auto* a = reinterpret_cast<const register_args*>(param);
          rb_hash_aset(a->waiters, ULL2NUM(a->id), rb_fiber_current());
          return Qnil;
        },
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        reinterpret_cast<VALUE>(&reg_args),
        &jump_state);
      if (jump_state != 0) {
        interrupt = rb_errinfo();
        break;
      }
      if (state->is_done_fast()) {
        rb_hash_delete(waiters, ULL2NUM(waiter_id));
        break;
      }

      struct block_args {
        VALUE scheduler;
        VALUE blocker;
      } blk_args{ scheduler, blocker };
      rb_protect(
        [](VALUE param) noexcept -> VALUE {
          // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
          const auto* a = reinterpret_cast<const block_args*>(param);
          return rb_fiber_scheduler_block(a->scheduler, a->blocker, Qnil);
        },
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        reinterpret_cast<VALUE>(&blk_args),
        &jump_state);
      if (jump_state != 0) {
        interrupt = rb_errinfo();
      }
      rb_hash_delete(waiters, ULL2NUM(waiter_id));
    }
  }

  if (hub->active_awaits_ > 0) {
    --hub->active_awaits_;
  }
  if (!hub->has_leader_) {
    promote_next_follower(scheduler, blocker, waiters, jump_state, interrupt);
  }
  if (hub->active_awaits_ == 0 && !hub->has_leader_ && RHASH_EMPTY_P(waiters)) {
    rb_ivar_set(hub_obj, id_ivar_scheduler, Qnil);
  }

  RB_GC_GUARD(hub_obj);
  RB_GC_GUARD(read_io);
  RB_GC_GUARD(waiters);
  RB_GC_GUARD(blocker);
  RB_GC_GUARD(scheduler);
  RB_GC_GUARD(interrupt);

  if (jump_state != 0) {
    cleanup_on_interrupt(
      state, mode, std::move(detached_counter), on_interrupt, jump_state, interrupt);
    restore_exception_errinfo(interrupt);
    throw ruby_jump(jump_state);
  }

  cb_protect([] {
    flush_logger();
  });
}

void
notify_fork_scheduler_hubs_child()
{
  registered_hubs.close_all_in_child();
}

void
init_scheduler(VALUE cBackend)
{
  cSchedulerHub = rb_define_class_under(cBackend, "SchedulerHub", rb_cObject);
  rb_gc_register_address(&cSchedulerHub);
  rb_define_alloc_func(cSchedulerHub, cb_SchedulerHub_allocate);
  id_thread_hub = rb_intern("@__couchbase_scheduler_hub");
  id_ivar_read_io = rb_intern("@read_io");
  id_ivar_waiters = rb_intern("@waiters");
  id_ivar_blocker = rb_intern("@blocker");
  id_ivar_scheduler = rb_intern("@scheduler");
}
} // namespace couchbase::ruby
