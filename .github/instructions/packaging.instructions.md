---
applyTo: "Rakefile,couchbase.gemspec,ext/extconf.rb,ext/CMakeLists.txt"
---

# Build, Extension, and Gem Packaging Guidelines

Applies to gem manifests, native build configuration, and dependency caching.
A defect here breaks installation across supported Ruby versions or platforms.

Check `.github/workflows/tests.yml` and `.github/workflows/linters.yml` to see
what PR CI covers—green PR CI does not exercise release publishing scripts,
offline `gem install --platform=ruby` builds against cached C++ dependencies,
sanitizer or `DEBUG=1` extension builds, or scheduled FIT suites.

## Durable packaging invariants

- **Gem manifests and vendored C++ cache**: New source files under `lib/` or
  `ext/` must match `couchbase.gemspec`. When `ext/couchbase/` adds or updates
  C++ third-party dependencies, check that the offline cache globs in `Rakefile`
  (`:cache_cxx_dependencies`) and flags in `ext/extconf.rb` still package and
  configure everything CMake needs without symlink traversal.
- **Linux symbol isolation (`ext/CMakeLists.txt`)**: Ruby loads native
  extensions with `RTLD_GLOBAL`. Keep static archive symbols (`libstdc++`,
  `libgcc`, BoringSSL, Asio) hidden (`LINKER:--exclude-libs,ALL`) so they do not
  interpose on other C++ gems in the process.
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
  need matching updates. If `ext/couchbase/` is not populated in the checkout,
  review only those visible files and rely on CI to verify the C++ core build.
