---
applyTo: "lib/couchbase/protostellar/**"
---

# Protostellar (`couchbase2://`) Transport Guidelines

Applies to the pure-Ruby gRPC transport under `lib/couchbase/protostellar/`.

## Transport invariants

- **Pure-Ruby dispatch**: `couchbase2://` runs directly over the Ruby `grpc` gem
  and does not call `Couchbase::Backend` or the `ext/couchbase/` C++ core. Do
  not assume C++ core options, loggers, or error mappings apply automatically.
- **Generated code**: Do not hand-edit files under
  `lib/couchbase/protostellar/generated/`. Regenerate them via the Rake tasks in
  `task/grpc.rake`.
- **Error mapping and deadlines**: Preserve `ErrorHandling.handle_grpc_error`
  mappings (for example, `DOC_TOO_DEEP` -> `Error::DocumentTooDeep`, expired
  `CANCELLED` -> `UnambiguousTimeout` / `AmbiguousTimeout` by idempotency).
  Track deadlines with `Process.clock_gettime(Process::CLOCK_MONOTONIC)` and
  bound retry backoff sleeps to the remaining deadline.
- **Channel limits and metadata**: Keep `grpc.max_receive_message_length` at
  25 MiB (SDK-RFC 77) in `ConnectOptions#grpc_channel_args`. Omit credentials
  and service names on `grpc.health.v1.Health/Check` calls.
- **API consistency**: Keep public method signatures, options, and error classes
  aligned with the core Ruby SDK (`lib/couchbase/`) where both transports
  support the operation.
