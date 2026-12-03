# Crash dumps

How to get a native stack when a Ruby process using the extension dies with `SIGSEGV`, an access
violation, or an abort, instead of a Ruby exception.

The extension runs C++ code on threads Ruby does not own: the I/O threads of the C++ core. On
Windows the C runtime keeps the `SIGSEGV` action per thread, so a fault on such a thread does not
reach Ruby's handler and Ruby prints no `[BUG]` report. The process dies, and from `rake test` the
only sign is:

```
rake aborted!
SignalException: SIGSEGV (SignalException)
```

A dump of the process is the record of where it died.

## Symbols

Released gems and CI builds are `Release` builds with no symbol table. A debugger names a frame
in them after the nearest exported symbol, which says nothing about the function:

```
libcouchbase!Init_libcouchbase+0x3bc4b8
libcouchbase!llhttp_should_keep_alive+0x7fd0df
```

Function names need a build with debug information. `DEBUG` set to any value makes
`ext/extconf.rb` configure a CMake `Debug` build:

```console
$ DEBUG=1 bundle exec rake compile
```

In PowerShell:

```powershell
$env:DEBUG = "1"
bundle exec rake compile
```

`gdb` and `lldb` read the DWARF debug information this produces and name frames directly. `cdb`
reads only PDB files, which the MinGW toolchain does not write, so on Windows a `Debug` build
still shows `Init_libcouchbase+0x...` frames. Turning such a frame into a function and line takes
`addr2line`; see [Reading a frame without symbols](#reading-a-frame-without-symbols).

A `Debug` build changes timing and code layout, so it may not reproduce a crash the `Release`
build has. In that case the offsets of the `Release` binary still identify the instruction.

## Windows

### In CI

The `mock_windows_x64` and `mock_windows_arm64` jobs in `.github/workflows/tests.yml` collect
dumps with `bin/windows-crash-dumps.rb`:

| Step | What it does |
|---|---|
| Enable crash dumps | Sets the Windows Error Reporting [`LocalDumps`] keys, so a crashing process leaves a full dump in `crash-dumps/`. First crashes a child ruby to check that a dump appears, and warns if not. |
| Test | Runs with `CB_WINDOWS_CRASH_DUMPS=1`, so `test/test_helper.rb` loads `bin/windows_crash_dumps_hook.rb`. |
| Print the stacks of crash dumps | After a failed test step, prints each dump's faulting stack, every thread's stack and the module list with `cdb`. |
| Upload logs | The `<job>-<attempt>-<ruby>-logs` artifact carries `crash-dumps/`: the `.dmp` files and the `libcouchbase.so` that the report step's ruby loads, which in CI is the one the tests loaded. |

`cdb` comes with the Windows Driver Kit, which `windows-2022` has and `windows-11-arm` does not.
On arm64 the dump is only uploaded.

[`LocalDumps`]: https://learn.microsoft.com/en-us/windows/win32/wer/collecting-user-mode-dumps

### Why Ruby needs the hook

Ruby's startup, `rb_w32_sysinit` in `win32/win32.c`, calls:

```c
SetErrorMode(SEM_FAILCRITICALERRORS|SEM_NOGPFAULTERRORBOX);
```

A process with `SEM_NOGPFAULTERRORBOX` faults without reaching Windows Error Reporting, so
`LocalDumps` writes nothing for it. `bin/windows_crash_dumps_hook.rb` clears that flag in the
process that loads it, and prints the mode it found:

```
error mode 0x0003, SEM_NOGPFAULTERRORBOX cleared
```

The flag has to be cleared in the process that crashes, because each ruby sets it again at
startup. On a desktop, a crash with the flag cleared opens the WER dialog and waits for it to be
closed, unless `DontShowUI` is set:

```console
> reg add "HKLM\SOFTWARE\Microsoft\Windows\Windows Error Reporting" /v DontShowUI /t REG_DWORD /d 1 /f
```

### On a local machine

In an elevated PowerShell, point `LocalDumps` at a directory, then run the tests with the hook:

```powershell
ruby bin\windows-crash-dumps.rb enable C:\dumps
$env:CB_WINDOWS_CRASH_DUMPS = "1"
bundle exec rake test
```

The keys apply to every process on the machine and stay set until removed:

```console
> reg delete "HKLM\SOFTWARE\Microsoft\Windows\Windows Error Reporting\LocalDumps" /f
```

### Reading a dump

`cdb` and WinDbg ship with the [Windows SDK and WDK](https://learn.microsoft.com/en-us/windows-hardware/drivers/debugger/).
The commands `bin/windows-crash-dumps.rb report` runs:

```console
> cdb -z ruby.exe.6748.dmp -c ".symfix+ C:\symbols; .reload; .ecxr; kn 64; ~* kn 32; lm; q"
```

| Command | Output |
|---|---|
| `.symfix+ C:\symbols; .reload` | Microsoft's symbol server, so system DLL frames have names when the server is reachable |
| `.ecxr` | Switches to the faulting thread and its register state at the fault |
| `kn 64` | The faulting thread's stack |
| `~* kn 32` | Every thread's stack |
| `lm` | Each module's load address, needed to turn a frame address into an offset in the binary |

The first lines after `.ecxr` show the faulting instruction and the address it touched:

```
libcouchbase!Init_libcouchbase+0x3bc4b8:
00007fff`1e53d7a8 0f297018        movaps  xmmword ptr [rax+18h],xmm6 ds:000001c7`6640ac38=...
```

`movaps` requires a 16-byte aligned address and `0x...ac38` is 8-byte aligned. Windows reports a
misaligned SSE access as an access violation, `c0000005`, like a bad pointer.

### Reading a frame without symbols

A frame's offset in the binary is its address minus the module's load address from `lm`:

```
00007fff`1e180000 00007fff`1f495000   libcouchbase   (export symbols)   libcouchbase.so
```

`0x7fff1e53d7a8 - 0x7fff1e180000` is offset `0x3bd7a8`. In the `libcouchbase.so` from the same
artifact, the instruction is at the image base plus the offset, `0x2026f0000 + 0x3bd7a8 =
0x202aad7a8`:

```console
$ llvm-objdump -p libcouchbase.so | grep ImageBase
ImageBase               00000002026f0000
$ llvm-objdump -d --start-address=0x202aad780 --stop-address=0x202aad7b0 libcouchbase.so
202aad783: e8 68 e8 ff ff              	callq	0x202aabff0 <Init_libcouchbase+0x3bad00>
...
202aad7a4: 0f 11 40 08                 	movups	%xmm0, 0x8(%rax)
202aad7a8: 0f 29 70 18                 	movaps	%xmm6, 0x18(%rax)
```

`llvm-objdump` labels every address after the nearest export, here `Init_libcouchbase`. A start
address in the middle of an instruction decodes as garbage until the next boundary, so start a
little earlier if the first lines make no sense.

The surrounding instructions, string references and calls are often enough to find the source
function. When a `Debug` binary crashed, the address computed the same way from its own dump and
image base gives the function and line:

```console
$ addr2line -f -C -i -e libcouchbase.so 0x202aad7a8
```

## Linux

The kernel writes a core file when the core size limit allows it:

```console
$ ulimit -c unlimited
$ cat /proc/sys/kernel/core_pattern
```

If `core_pattern` pipes to `systemd-coredump`, the core goes to the journal:

```console
$ coredumpctl list ruby
$ coredumpctl gdb <pid>
```

If it pipes to `apport`, as on Ubuntu, the crash goes to `/var/crash`. Otherwise the core is a
file named by the pattern, usually in the working directory:

```console
$ gdb "$(which ruby)" core
(gdb) bt
(gdb) thread apply all bt
(gdb) info sharedlibrary
```

A crash on a Ruby thread prints Ruby's `[BUG]` report with a C backtrace before the process
exits. A crash on a C++ core thread may not.

## macOS

Every crash leaves a report in `~/Library/Logs/DiagnosticReports/`, named after the process,
with each thread's stack and the binary images with their load addresses:

```console
$ ls -t ~/Library/Logs/DiagnosticReports/ruby-*.ips | head -1
```

A core file needs the core size limit raised, and lands in `/cores/core.<pid>`:

```console
$ ulimit -c unlimited
$ lldb "$(which ruby)" -c /cores/core.12345
(lldb) bt all
(lldb) image list
```

`/cores` has to be writable by the user. Core files of a full Ruby process with the extension run
to gigabytes.
