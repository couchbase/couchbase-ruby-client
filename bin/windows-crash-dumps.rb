#!/usr/bin/env ruby
# frozen_string_literal: true

#  Copyright 2026-Present Couchbase, Inc.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

# Crash dumps for the Windows test jobs. The runner images leave Windows Error Reporting on with
# its UI off and write no local dumps, so a process that faults leaves only its exit status.
#
#   bin/windows-crash-dumps.rb enable DIR  # before the tests
#   bin/windows-crash-dumps.rb report DIR  # after a failure, under bundle exec
#
# enable crashes a child ruby with WER writing to DIR/self-check and warns if no dump appears,
# then has WER write a full dump of any crashing process into DIR. A ruby reaches WER only once it
# loads bin/windows_crash_dumps_hook.rb; test/test_helper.rb does when CB_WINDOWS_CRASH_DUMPS is
# set. report prints the stacks of each dump in DIR with cdb, where the runner has it
# (windows-2022 does, windows-11-arm does not), and copies the loaded extension binary beside the
# dumps, so the uploaded artifact resolves libcouchbase offsets offline.
#
# https://learn.microsoft.com/en-us/windows/win32/wer/collecting-user-mode-dumps

require "English"
require "fileutils"
require "rbconfig"
require "tmpdir"

module WindowsCrashDumps
  LOCAL_DUMPS = 'HKLM\SOFTWARE\Microsoft\Windows\Windows Error Reporting\LocalDumps'
  FULL_DUMP = "2"

  # The child restores the CRT's default SIGSEGV action, so its fault bypasses Ruby's handler, as
  # the crash without a [BUG] report did. Fiddle rejects only address 0, so the write faults.
  CRASH = <<~CHILD
    require "fiddle"
    signal = Fiddle::Function.new(Fiddle.dlopen("ucrtbase.dll")["signal"],
                                  [Fiddle::TYPE_INT, Fiddle::TYPE_VOIDP], Fiddle::TYPE_VOIDP)
    signal.call(11, nil) # SIGSEGV, SIG_DFL
    Fiddle::Pointer.new(8)[0] = 1
  CHILD

  module_function

  def windows_path(path)
    File.expand_path(path).tr("/", "\\")
  end

  def dumps(dir)
    Dir.glob(File.join(dir, "*.dmp"))
  end

  # Called from native ruby, not bash, so MSYS does not rewrite the /v and /d switches.
  def reg_add(name, type, value)
    system("reg", "add", LOCAL_DUMPS, "/v", name, "/t", type, "/d", value, "/f", out: File::NULL, exception: true)
  end

  def dump_to(dir)
    FileUtils.mkdir_p(dir)
    reg_add("DumpFolder", "REG_EXPAND_SZ", windows_path(dir))
  end

  HOOK = File.expand_path("windows_crash_dumps_hook.rb", __dir__)

  def enable(dir)
    reg_add("DumpType", "REG_DWORD", FULL_DUMP)
    reg_add("DumpCount", "REG_DWORD", "3")
    check(File.join(dir, "self-check"))
    dump_to(dir)
    puts "WER writes a full dump of a crashing process to #{windows_path(dir)}"
  end

  def check(dir)
    dump_to(dir)
    system(RbConfig.ruby, "-r#{HOOK}", "-e", CRASH)
    status = $CHILD_STATUS
    created = []
    # Bounded, in case WER finishes the dump after the child has exited.
    30.times do
      created = dumps(dir)
      break unless created.empty?

      sleep 1
    end
    if created.empty?
      puts "::warning title=No crash dump::a crashing ruby (#{status.inspect}) left no dump in #{dir}"
    else
      puts "ok: a crashing ruby (#{status.inspect}) left #{File.basename(created.first)}"
    end
    FileUtils.rm_rf(dir)
  end

  def cdb
    arch = RbConfig::CONFIG["host_cpu"].match?(/aarch64|arm64/) ? "arm64" : "x64"
    path = File.join(ENV.fetch("ProgramFiles(x86)", 'C:\Program Files (x86)'),
                     "Windows Kits", "10", "Debuggers", arch, "cdb.exe")
    path if File.exist?(path)
  end

  # The binary this Ruby loads, not every ABI's copy in the gem.
  def copy_extension(dir)
    require "couchbase"
    $LOADED_FEATURES.grep(/libcouchbase\.(so|dll)\z/).each { |path| FileUtils.cp(path, dir) }
  rescue LoadError => e
    puts "::warning title=Extension not copied::#{e.message}"
  end

  def report(dir)
    found = dumps(dir)
    return puts("no crash dumps in #{dir}") if found.empty?

    copy_extension(dir)
    debugger = cdb
    symbols = windows_path(File.join(Dir.tmpdir, "symbols"))
    found.each do |dump|
      puts "::error title=Crash dump::#{File.basename(dump)}"
      next puts("cdb is not installed on this runner; the dump is in the uploaded logs") unless debugger

      # The faulting thread's stack first, then every thread, then the module bases.
      system(debugger, "-z", windows_path(dump), "-c",
             ".symfix+ #{symbols}; .reload; .ecxr; kn 64; ~* kn 32; lm; q")
    end
  end
end

if $PROGRAM_NAME == __FILE__
  case ARGV[0]
  when "enable" then WindowsCrashDumps.enable(ARGV.fetch(1))
  when "report" then WindowsCrashDumps.report(ARGV.fetch(1))
  else abort "usage: #{$PROGRAM_NAME} enable DIR | report DIR"
  end
end
