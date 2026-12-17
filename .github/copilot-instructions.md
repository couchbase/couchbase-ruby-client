# Couchbase Ruby Client: Copilot Instructions

Instructions for Copilot code review and coding agents working on this
repository.

## Sources of truth

Read the repository's own docs and configs directly instead of guessing:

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
- [.github/workflows/linters.yml](workflows/linters.yml),
  [.github/workflows/tests.yml](workflows/tests.yml), and
  [.github/workflows/copilot-code-review.yml](workflows/copilot-code-review.yml):
  active lint, static analysis, build, packaging, test matrices, and the
  Copilot code review environment setup.
- Path-scoped review checklists in [.github/instructions/](instructions/):
  [ext-cpp.instructions.md](instructions/ext-cpp.instructions.md),
  [packaging.instructions.md](instructions/packaging.instructions.md), and
  [protostellar.instructions.md](instructions/protostellar.instructions.md).
- [test/test_helper.rb](../test/test_helper.rb): test harness conventions,
  mock vs real cluster selection, server capability helpers, and log capture.
- [docs/dev/](../docs/dev/): platform-specific build and native crash debugging
  guides.

## Architecture and C++ core submodule

This repository pairs a Ruby SDK layer with a C++ native extension backed by
`couchbase-cxx-client` as a git submodule:

- **Ruby layer (`lib/`)**: public Ruby API, options normalization, transcoding,
  observability wrappers, error hierarchy, fork hooks, framework integrations,
  and pure-Ruby transports (`lib/couchbase/protostellar/`). Check the actual
  dispatch path before assuming whether a transport goes through C++ or Ruby.
- **Native extension (`ext/`)**: C++ bridge (`libcouchbase`) built with CMake
  via `ext/extconf.rb` that marshals between Ruby `VALUE`s and the C++ core.
- **C++ core submodule (`ext/couchbase/`, see `.gitmodules`)**: implements
  networking (Asio), wire protocols, TLS, cluster topology and config polling,
  retries, timeouts, compression, logging, redaction, and error contexts.
  - Check `ext/couchbase/` when populated before claiming that protocol
    handling, retry logic, timeout enforcement, validation, or redaction is
    missing in Ruby.
  - When `ext/couchbase/` is empty in the checkout or its gitlink diff is
    omitted, do not flag the absent submodule or downgrade the verdict. Rely on
    `.github/workflows/tests.yml` for C++ core build compatibility, review the
    visible files in this repository, and abstain from speculating about C++
    core code you cannot inspect.
  - Do not propose direct code edits inside `ext/couchbase/` in a Ruby SDK PR;
    C++ core changes land upstream and enter this repository only via submodule
    pointer updates.
- **Companion subprojects and generated code**: companion gems
  (`couchbase-opentelemetry/`), test performers (`fit-performer/`), and
  additional submodules listed in `.gitmodules` have their own manifests and
  linters. Do not hand-edit generated protobuf/gRPC files; check `Rakefile`,
  `task/`, and `.rubocop.yml` exclusions.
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
  [.github/workflows/linters.yml](workflows/linters.yml) already runs RuboCop,
  `clang-format`, C++ static analysis, `actionlint`, `zizmor`, and action-pin /
  version checks. Do not police formatting, include sorting, RuboCop style
  preferences, naming taste, or "magic numbers".
- **Verify every claim in the tree — never report hypothetical issues.** Trace
  the actual call path across the Ruby layer, `ext/`, and `ext/couchbase/`
  (when populated) before posting. Do not speculate ("might fail if...", "could
  potentially..."). If you cannot verify the premise against actual code,
  abstain from posting.
- **Every suggested change requires a minimal reproducer, a concrete solution,
  and a verification test design.** Include all three whenever reporting a
  defect or suggesting a code, extension, build, or packaging change:
  1. **Minimal reproducer**: concrete Ruby call, inputs/options, extension call
     path, interrupt/fork sequence, or build/gem command that fails against the
     diff.
  2. **Proposed solution**: working patch/snippet, or clear pseudocode and
     action plan naming files and symbols to change.
  3. **Acceptance and verification test**: Minitest design (or exact
     build/packaging check) naming the venue, preconditions, action, and
     distinguishing assertion that fails before the fix and passes after it.

  A comment, YARD docstring, or PR description that contradicts the code is the
  one exception, and must quote both the prose and the contradicting code.

### For coding and fixing agents

- **Write a minimal reproducer first and watch it fail.** Prefer clusterless
  unit tests for Ruby option handling, transcoding, error mapping, or native
  argument validation; use CAVES or a real server only when server behaviour is
  required.
- **Keep fixes minimal; do not expand scope.** Change only what is needed to
  fix the stated issue and pass its test. Do not edit files inside
  `ext/couchbase/` directly in a Ruby PR.
- **Run local checks.** Run RuboCop and targeted Minitest runs for Ruby edits,
  native extension compile and `clang-format` checks for `ext/` edits, and YARD
  doc generation when changing public documentation.

## Core Ruby invariants

Specialist invariants for `ext/`, packaging, and `lib/couchbase/protostellar/`
live in [.github/instructions/](instructions/). Repository-wide invariants:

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
  (`Cluster` vs `Scope`).
- **Repository hygiene**: Never commit planning, scratch, or AI-convention
  files (`PLAN.md`, `GEMINI.md`, `AGENTS.md`, etc.).

## Review angles

Pass over the diff for the specialist concerns that apply, skip the rest, and
name the concern that produced each finding:

- **Public Ruby API and compatibility**: method signatures, keyword arguments,
  defaults, option block-yield order, return attributes, exception inheritance.
- **Transport and sibling entry-point consistency**: drift between `Cluster` vs
  `Scope`, or between core and `couchbase2://` where both apply.
- **Errors, security, and observability**: error contexts preserved, secrets
  redacted in `inspect` and logs, spans/metrics closed on every path.
- **False specifications in comments, YARD docs, and prose**: comments, YARD
  tags (`@param`, `@return`, `@raise`, `@since`), commit messages, or PR bodies
  that contradict the diff. Do not critique prose style or ask for narrative
  comments.
- **Tests**: check test diffs for falsifiability—what must break in production
  code for the assertion to fail—and flag skip guards that prevent a test from
  running on any CI venue.
- **Specialist areas**: apply the matching file under
  [.github/instructions/](instructions/) for `ext/`, packaging, and
  `protostellar/`.

## Review output discipline

- **A path that appears only as a deletion is usually a rename.** Check the
  branch before reporting missing files or targets.
- **Prefer the root cause to the instance.** Report a shared mistake once rather
  than repeating comments across call sites.
- **Suppressed findings are still findings.** Apply the same no-nitpick and
  reproducer/solution/test standard to collapsed blocks.
- **Do not repeat a declined finding without new evidence.**
- **Re-read the current diff** before posting so you do not ask for changes the
  branch already implements.
