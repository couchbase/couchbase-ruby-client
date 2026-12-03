# Building and testing on Windows

The extension builds with the MSYS2 toolchain that RubyInstaller manages through `ridk`. On
Windows, `ext/extconf.rb` always links BoringSSL and the C++ standard library statically, so no
OpenSSL package is needed.

The `build_windows_x64` and `build_windows_arm64` jobs in `.github/workflows/tests.yml` install
the same packages on `windows-2022` and `windows-11-arm`. They are the reference when this page
falls behind.

## Machine

A Windows virtual machine image is available from
https://developer.microsoft.com/en-us/windows/downloads/virtual-machines/.

Install the [scoop](https://scoop.sh/) package manager:

```powershell
Set-ExecutionPolicy RemoteSigned -Scope CurrentUser
iwr -useb get.scoop.sh | iex
```

Install Git and Ruby:

```powershell
scoop install git ruby
```

## Toolchain

Install the MSYS2 base system and the development toolchain:

```powershell
ridk install 1
ridk install 3
```

Install the packages the build needs. On arm64, set `$PREFIX` to `mingw-w64-clang-aarch64` and
leave out `nasm`, which assembles BoringSSL on x64 only:

```powershell
$PREFIX = "mingw-w64-ucrt-x86_64"
ridk exec pacman --sync --noconfirm --needed patch "$PREFIX-cmake" "$PREFIX-go" "$PREFIX-ninja" "$PREFIX-toolchain" "$PREFIX-nasm"
```

`$PREFIX-ccache` is optional and speeds up rebuilds.

On x64, MSYS2's gcc 16.2.0-7 and later builds an extension that crashes on its first connection:
it emits aligned SSE moves, and one object is not aligned for them. Until that is fixed, the CI
build installs the 16.2.0-6 packages, and the same works locally:

```powershell
ridk exec ruby bin/windows-toolchain-pin.rb gcc-16.2.0-6
```

## Build

Clone with the submodules, which carry the C++ core:

```powershell
git clone --recurse-submodules https://github.com/couchbase/couchbase-ruby-client
cd couchbase-ruby-client
bundle install
bundle exec rake compile
```

`DEBUG=1` builds the extension with debug information; see [Crash dumps](crash-dumps.md).

## Test

The tests start the [CAVES](https://github.com/couchbaselabs/gocaves) mock cluster, downloading it
on first use. Windows may ask to allow it through the firewall.

```powershell
bundle exec rake test
```

Against a Couchbase Server instead of the mock:

```powershell
$env:TEST_CONNECTION_STRING = "couchbase://127.0.0.1"
$env:TEST_USERNAME = "Administrator"
$env:TEST_PASSWORD = "password"
bundle exec rake test
```
