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

# Lets a crash of this ruby reach Windows Error Reporting. Ruby's startup (rb_w32_sysinit) sets
# SEM_NOGPFAULTERRORBOX in every process, and a process with that error mode faults without
# WER, so LocalDumps writes nothing. Loaded by test/test_helper.rb when CB_WINDOWS_CRASH_DUMPS is
# set, and by bin/windows-crash-dumps.rb for its self-check.

module WindowsCrashDumpsHook
  SEM_NOGPFAULTERRORBOX = 0x0002

  module_function

  # Returns the error mode before the change.
  def allow_error_reporting
    require "fiddle"
    kernel32 = Fiddle.dlopen("kernel32.dll")
    get = Fiddle::Function.new(kernel32["GetErrorMode"], [], -Fiddle::TYPE_INT)
    set = Fiddle::Function.new(kernel32["SetErrorMode"], [-Fiddle::TYPE_INT], -Fiddle::TYPE_INT)
    mode = get.call
    set.call(mode & ~SEM_NOGPFAULTERRORBOX)
    mode
  end
end

if RUBY_PLATFORM.include?("mingw")
  mode = WindowsCrashDumpsHook.allow_error_reporting
  warn format("error mode 0x%<mode>04x, SEM_NOGPFAULTERRORBOX cleared", mode: mode)
end
