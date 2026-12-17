---
applyTo: "ext/**"
---

# Native Extension (`ext/`) Review Guidelines

Applies to the C++ bridge (`ext/*.{cxx,hxx}`) that marshals between Ruby
`VALUE`s and the embedded C++ core (`ext/couchbase/`).

## Boundary and safety invariants

- **C++ / Ruby unwind safety**: Never allow a Ruby `longjmp` (`rb_raise`,
  `rb_funcall`, `rb_sprintf`, `NUM2*`, etc.) to unwind across live C++ objects
  with non-trivial destructors. Never allow a C++ exception to escape into Ruby
  C frames. Route Ruby entry points through `cb_method` / `cb_protect` (see
  `ext/rcb_utils.hxx` and `ext/rcb_exceptions.hxx`), never throw or raise inside
  `rb_hash_foreach` callbacks, and preserve `ec->errinfo` between catching a
  Ruby jump and resuming it with `rb_jump_tag`.
- **GVL release and interrupt safety**: Release the GVL around blocking waits on
  C++ futures via `cb_wait_for_future` / `rb_thread_call_without_gvl`. Never let
  C++ exceptions escape without-GVL callbacks. Handle Ruby interrupts
  (`Timeout`, `Thread#raise`, `Thread#kill`, signals) without leaking in-flight
  C++ state. Never invoke Ruby C APIs without holding the GVL (including from
  Asio threads).
- **GC and `TypedData` lifetimes**: Guard native handles wrapped with
  `TypedData` against use-after-close, keep C++ objects alive across async
  completions, and never store unmarked Ruby `VALUE`s in C++ structs or caches.
- **Fork safety**: Native cluster instances, background threads, and logger
  sinks must participate in the SDK's `_fork` hooks (`:prepare`, `:parent`,
  `:child`) with interrupts deferred and user-configured logger state preserved
  across `Process.fork`.
- **C++ core submodule (`ext/couchbase/`)**: Keep networking, protocol framing,
  retries, timeouts, compression, TLS, and error contexts in `ext/couchbase/`.
  Do not propose direct code edits inside `ext/couchbase/` in a Ruby SDK PR.
