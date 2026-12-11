# Couchbase Ruby Client: Copilot Instructions

Instructions for Copilot code review and coding agents working on this
repository.

## Sources of truth

Do not restate or guess what the repository's own docs and configs specify—read
them directly when relevant:

- [README.md](../README.md): build, test, lint, packaging, and documentation
  commands.
- [CONTRIBUTING.md](../CONTRIBUTING.md): issue tracker and contributor workflow.
- [.gitmodules](../.gitmodules): authoritative list of git submodules, including
  the C++ core library (`ext/couchbase/`).
- [.rubocop.yml](../.rubocop.yml) and [.rubocop_todo.yml](../.rubocop_todo.yml):
  Ruby style, target version, plugins, and exclusions.
- [couchbase.gemspec](../couchbase.gemspec), [Rakefile](../Rakefile),
  [ext/extconf.rb](../ext/extconf.rb), and
  [ext/CMakeLists.txt](../ext/CMakeLists.txt): supported Ruby versions, gem
  packaging manifests, native extension build configuration, and dependency
  caching.
- [.github/workflows/linters.yml](workflows/linters.yml) and
  [.github/workflows/tests.yml](workflows/tests.yml): active lint, static
  analysis, build, packaging, and test matrices.
- [test/test_helper.rb](../test/test_helper.rb): test harness conventions,
  mock vs real cluster selection, server capability helpers, and log capture.
- [docs/dev/](../docs/dev/): platform-specific build and native crash debugging
  guides.

## Architecture and C++ core submodule

This repository pairs a Ruby SDK layer with a C++ native extension backed by
the C++ client library (`couchbase-cxx-client`) as a git submodule:

- **Ruby layer (`lib/`)**: public Ruby API, options normalization, transcoding,
  observability wrappers, error hierarchy, fork hooks, framework integrations,
  and any pure-Ruby transports. Most operations delegate to the native
  extension; check the actual dispatch path before assuming whether a transport
  goes through C++ or Ruby.
- **Native extension (`ext/`)**: C++ bridge (`libcouchbase`) built with CMake
  via `ext/extconf.rb` that marshals between Ruby `VALUE`s and the C++ core.
- **C++ core submodule (`ext/couchbase/`, see `.gitmodules`)**: implements
  networking (Asio), wire protocols, TLS, cluster topology and config polling,
  retries, timeouts, compression, logging, redaction, and error contexts.
  - Check `ext/couchbase/` before claiming that protocol handling, retry logic,
    timeout enforcement, validation, or redaction is missing in Ruby.
  - Do not propose direct code edits inside `ext/couchbase/` in a Ruby SDK PR;
    C++ core changes land upstream and enter this repository only via submodule
    pointer updates.
- **Companion subprojects and generated code**: companion gems (such as
  `couchbase-opentelemetry/`), test performers (such as `fit-performer/`), and
  additional submodules listed in `.gitmodules` may have their own gemspecs,
  Rakefiles, and linter configs. Do not hand-edit generated protobuf/gRPC files;
  check `Rakefile`, `task/`, and `.rubocop.yml` exclusions to identify
  generated code and its regeneration tasks.
- **Tests (`test/`)**: Minitest suite. Runs against the mock cluster (CAVES) by
  default when `TEST_CONNECTION_STRING` is unset, or against a real cluster /
  gateway when `TEST_CONNECTION_STRING` is set.

## Scope and verification

### For code review

- **Abstain from nitpicking and scope expansion.** Review only defects
  introduced or exposed by the diff. Do not suggest refactoring surrounding
  code, splitting existing methods or functions, renaming untouched
  identifiers, cleaning up pre-existing code, adding defensive guards for
  unreachable states, or widening the feature or API scope of the change.
- **Leave style and mechanical checks to CI.**
  [.github/workflows/linters.yml](workflows/linters.yml) already runs Ruby
  linting (RuboCop), C++ formatting (`clang-format`), C++ static analysis, and
  CI/workflow/version checks. Do not police line length, indentation,
  whitespace, include sorting, RuboCop style preferences, naming taste, or flag
  literals as "magic numbers".
- **Verify every claim in the tree — never report hypothetical issues.** Before
  posting a finding, trace the actual call path across the Ruby layer, the
  native extension, and the `ext/couchbase/` submodule. Do not speculate
  ("might fail if...", "could potentially...", "what if the backend
  doesn't..."). Confirm the failure path is reachable and not already handled
  in Ruby or `ext/couchbase/`. If you cannot verify the premise against actual
  code, abstain from posting.
- **Every suggested change requires a minimal reproducer, a concrete solution,
  and a verification test design.** Whenever you report a defect or suggest a
  code, extension, build, or packaging change, include all three:
  1. **Minimal reproducer**: the concrete Ruby call, inputs/options, extension
     call path, interrupt/fork sequence, or build/gem command that fails
     against the diff as written.
  2. **Proposed solution**: working code (patch or snippet) fixing the defect,
     or—when the fix spans layers or depends on C++ core details—clear
     pseudocode and a concrete action plan naming the files and symbols to
     change.
  3. **Acceptance and verification test**: a Minitest design (or exact
     build/packaging check) naming the venue (clusterless unit test, mock
     cluster, real server, or gateway), preconditions, action, and
     distinguishing assertion that fails before the fix and passes after it.

  A comment, YARD docstring, or pull-request description that contradicts the
  code is the one exception, and must quote both the prose and the
  contradicting code. If you cannot verify the claim and state a concrete
  reproducer, solution, and falsifiable check, abstain from posting the comment.

### For coding and fixing agents

- **Write a minimal reproducer first and watch it fail.** Every bug fix or
  behavioural change needs a Minitest case (in `test/` or the relevant
  subproject) whose assertion fails against the unpatched code and passes with
  the fix. Prefer clusterless unit tests when the bug lives in Ruby option
  handling, transcoding, error mapping, or native argument validation; use the
  mock cluster or a real server only when server behaviour is required.
- **Keep fixes minimal; do not expand scope.** Change only what is needed to
  fix the stated issue and pass its test. Do not refactor adjacent code, rename
  unrelated symbols, hand-edit generated code, or edit files inside
  `ext/couchbase/` directly in a Ruby PR. When a review comment is out of
  scope, hypothetical, or already handled in Ruby or `ext/couchbase/`, answer
  with concrete evidence from the tree rather than making unrelated edits.
- **Run local checks.** Run the relevant checks documented in
  [README.md](../README.md) and
  [.github/workflows/linters.yml](workflows/linters.yml): RuboCop and targeted
  Minitest runs for Ruby edits; native extension compile and `clang-format`
  checks for `ext/` edits; YARD doc generation when changing public
  documentation.

## Architecture invariants

- **Ruby vs C++ core responsibility**: Keep networking, protocol framing,
  retries, timeouts, compression, and TLS in the C++ core (`ext/couchbase/`).
  Keep `ext/` as a thin marshalling layer and `lib/` focused on idiomatic Ruby
  APIs, options, transcoding, observability, and framework integrations
  (except where a transport is intentionally implemented in pure Ruby).
- **C++ / Ruby unwind safety (`ext/`)**: Never allow a Ruby `longjmp`
  (`rb_raise`, `rb_funcall`, `rb_sprintf`, `NUM2*`, etc.) to unwind across live
  C++ objects with non-trivial destructors, and never allow a C++ exception to
  cross into Ruby C frames. Use the extension's wrapper and protection helpers
  (see `ext/rcb_utils.hxx` and `ext/rcb_exceptions.hxx`, such as `cb_method`
  and `cb_protect`), never throw or raise inside `rb_hash_foreach` callbacks,
  and do not run Ruby code that can overwrite `ec->errinfo` between catching a
  Ruby jump and resuming it via `rb_jump_tag`.
- **GVL release and interrupt safety (`ext/`)**: Release the GVL around
  blocking waits on C++ futures (via `rb_thread_call_without_gvl` /
  `cb_wait_for_future`), never let C++ exceptions escape without-GVL callbacks,
  handle Ruby interrupts (`Timeout`, `Thread#raise`, `Thread#kill`, signals)
  without leaking in-flight C++ state or responses, and never invoke Ruby C
  APIs without holding the GVL (including from Asio threads).
- **Fork safety**: Native cluster instances, background threads, and logger
  sinks must participate cleanly in the SDK's `_fork` hooks (`:prepare`,
  `:parent`, `:child`) with interrupts properly deferred and user-configured
  logger state preserved across `Process.fork`.
- **GC and `TypedData` lifetime (`ext/`)**: Native handles wrapped with
  `TypedData` must guard against use-after-close, keep C++ objects alive across
  async completions, and never hold unmarked Ruby `VALUE`s in C++ structs or
  caches.
- **Error hierarchy**: Most SDK errors inherit from
  `Couchbase::Error::CouchbaseError < StandardError`, whereas
  `Couchbase::Error::InvalidArgument` inherits from `ArgumentError`. Do not
  assume `rescue Couchbase::Error::CouchbaseError` catches `InvalidArgument`.
  Preserve error contexts from the C++ core and keep `Error#to_s` non-mutating.
- **Options, loading, and redaction**: Option classes yield `self` only after
  their own defaults are initialized. Keep files loadable via standalone
  `require` under `ruby -w` without circular require warnings. Redact
  credentials, tokens, and sensitive endpoints in `inspect` output and logs.
- **Observability**: Wrap operations so spans and metrics close on every
  completion path, including errors, and keep sibling entry points consistent
  (for example, `Cluster` vs `Scope` operations).
- **Repository hygiene**: Never commit planning, scratch, or AI-convention
  files (`PLAN.md`, `GEMINI.md`, `AGENTS.md`, etc.).

## Reviewing build, extension, and gem packaging code

Review changes to gemspecs, `Rakefile`, `ext/extconf.rb`, `ext/CMakeLists.txt`,
and CI/packaging scripts to the same standard as Ruby and C++ code. A defect
here breaks installation across every supported Ruby version or platform.

Check [.github/workflows/tests.yml](workflows/tests.yml) and
[.github/workflows/linters.yml](workflows/linters.yml) to verify what PR CI
actually exercises—green PR CI does not cover every packaging or runtime path
(for example: release publishing scripts, offline `gem install --platform=ruby`
builds against cached C++ dependencies, sanitizer or `DEBUG=1` extension
builds, scheduled FIT suites, or real-server integration tests on platforms
that only run mock or build jobs on PRs).

Durable packaging invariants to check on relevant diffs:

- **Gem manifests and vendored C++ cache**: New source files under `lib/` or
  `ext/` must match `couchbase.gemspec`. When `ext/couchbase/` adds or updates
  C++ third-party dependencies, check that the offline dependency cache logic
  in `Rakefile` and `ext/extconf.rb` still packages everything CMake needs.
- **Linux symbol isolation (`ext/CMakeLists.txt`)**: Ruby loads native
  extensions with `RTLD_GLOBAL`. Keep static archive symbols (such as
  `libstdc++`, `libgcc`, and BoringSSL) hidden (`LINKER:--exclude-libs,ALL`) so
  they do not interpose on other C++ gems in the process.
- **Windows MinGW link order (`ext/CMakeLists.txt`)**: Keep `ws2_32` ahead of
  Ruby's import library on MinGW so Ruby's `rb_w32_*` wrappers do not hijack
  Asio's Winsock calls (`WSAENOTSOCK`).
- **Source vs precompiled fat gems**: Precompiled binary gems bundle multiple
  Ruby ABIs behind a generated loader. Changes to extension output names,
  `DLEXT` handling, `require_paths`, or `ext/extconf.rb` must preserve both
  local `rake compile` / `gem install --platform=ruby` and fat-gem
  repackaging.
- **Submodule updates (`ext/couchbase/`)**: When the submodule pointer moves,
  check whether CMake flags in `ext/extconf.rb`, dependency cache globs in
  `Rakefile`, `couchbase.gemspec` file patterns, or C++ call sites in `ext/`
  need matching updates.

## Review the same diff from several angles

Pass over the diff for the specialist concerns that apply to it, skip those
that do not, and name the concern that produced each finding:

- **Public Ruby API and compatibility**: breaking method signatures, keyword
  arguments, defaults, option block-yield order, return attributes, or
  exception inheritance (`Error::InvalidArgument < ArgumentError` vs
  `Error::CouchbaseError`).
- **Ruby / C++ boundary and unwind safety (`ext/`)**: unprotected Ruby C API
  calls across live C++ objects; C++ exceptions escaping into Ruby C frames,
  `rb_protect`, `rb_thread_call_without_gvl`, or `rb_hash_foreach`; Ruby code
  overwriting `ec->errinfo` before `rb_jump_tag`.
- **GVL, concurrency, GC, and fork safety**: blocking waits holding the GVL;
  Ruby C API calls without the GVL or from Asio threads; `TypedData`
  use-after-close or unmarked `VALUE`s; shared mutable Ruby state; fork hooks
  and logger state across `Process.fork`.
- **C++ core submodule (`ext/couchbase/`)**: duplicating logic already handled
  by `couchbase-cxx-client`, mismatching C++ core types/error codes/defaults,
  or claiming a Ruby gap without checking `ext/couchbase/`.
- **Transport and sibling entry-point consistency**: drift between sibling
  entry points (such as `Cluster` vs `Scope`) or between supported transports
  when a change applies to both.
- **Errors, security, and observability**: error contexts preserved;
  credentials, tokens, and sensitive endpoints redacted in `inspect` and logs;
  spans and metrics closed on every path.
- **Portability and packaging**: supported Ruby versions and platforms declared
  in `couchbase.gemspec` and `.github/workflows/tests.yml` (Linux glibc/musl,
  macOS, Windows MinGW); gemspecs, dependency cache globs, `ext/extconf.rb`,
  `ext/CMakeLists.txt`, and companion gems.
- **False specifications in comments, YARD docs, and prose**: a comment, YARD
  tag (`@param`, `@return`, `@raise`, `@since`), commit message, or PR body
  that contradicts what the diff actually implements. Flag direct
  contradictions; do not critique prose style or ask for narrative comments.
- **Tests**: check test diffs for falsifiability—ask what would have to break
  in production code for the assertion to fail, and flag tests whose answer is
  "nothing" or tests whose skip guards prevent them from running on any CI
  venue.

## What makes a review finding useful here

- **Verify the premise before reporting — no hypothetical findings.** Check
  where a rule is configured, trace the actual call path across Ruby, `ext/`,
  and `ext/couchbase/`, and confirm the failure is reachable.
- **Check `ext/couchbase/` before claiming missing core logic.** Networking,
  retries, timeouts, TLS, compression, and wire protocol handling live in the
  C++ submodule.
- **A path that appears only as a deletion is usually a rename.** Check paths
  against the branch rather than a single diff hunk before reporting missing
  files or targets.
- **State a concrete failure, reproducer, proposed solution, and test.** "This
  could be a problem" cannot be actioned or refuted. Pair every finding with
  its minimal reproducer, a concrete solution (code, or pseudocode and an
  action plan), and a verification test design as required above.
- **Prefer the root cause to the instance.** If one mistake appears at several
  call sites, report the shared cause once rather than repeating comments.
- **Suppressed findings are still findings.** Collapsed blocks are read and
  answered like the rest; do not use them to bypass the no-nitpick rule or the
  reproducer, solution, and test requirement.
- **Do not repeat a declined finding without new evidence.** A finding answered
  with a measurement or code trace is closed unless new facts contradict it.
- **Re-read the current diff.** Check the latest revision before posting so you
  do not ask for something the change already implements.
