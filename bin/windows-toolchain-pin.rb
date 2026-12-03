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

# Replaces installed MSYS2 toolchain packages with fixed versions from repo.msys2.org, then prints
# the toolchain versions. Runs under `ridk exec`, which puts pacman on PATH.
#
#   ridk exec ruby bin/windows-toolchain-pin.rb [SET]
#
# Without SET it only prints the versions. Only packages already installed are replaced.
#
# gcc-16.2.0-6: up to this release MSYS2's gcc defaulted to -mno-align-vector-insn and emitted
# unaligned SSE moves only. From 16.2.0-7 it emits aligned ones, and the x64 extension faults on a
# movaps to an object that is 8-byte aligned where its type requires 16.

PREFIX = ENV.fetch("MINGW_PACKAGE_PREFIX", "mingw-w64-ucrt-x86_64")
REPO = "https://repo.msys2.org/mingw/#{PREFIX.sub('mingw-w64-', '').sub('-x86_64', '64')}".freeze

# Each set maps a pattern on the installed version to the version to install instead.
SETS = {
  "gcc-16.2.0-6" => {/\A16\.2\.0-/ => "16.2.0-6", /\A2\.47-/ => "2.47-4"},
}.freeze

def installed
  `pacman -Q`.lines.map(&:split).select { |name, _| name.start_with?("#{PREFIX}-") }
end

def show
  installed.each do |name, version|
    puts "#{name} #{version}" if version.match?(/\A(16\.2\.0|2\.47|14\.0\.0\.r)/)
  end
  system("gcc", "--version", exception: true)
end

def pin(set)
  rules = SETS.fetch(set) { abort "unknown set #{set}, known: #{SETS.keys.join(', ')}" }
  # A newer gcc or binutils would match no pattern and be left in place, so the build would not be pinned.
  rules.each_key do |pattern|
    abort "#{set}: no installed package matches #{pattern.source}" if installed.none? { |_, version| version.match?(pattern) }
  end
  urls = installed.filter_map do |name, version|
    _, target = rules.find { |pattern, _| version.match?(pattern) }
    "#{REPO}/#{name}-#{target}-any.pkg.tar.zst" if target && target != version
  end
  abort "#{set}: nothing to replace" if urls.empty?
  puts urls
  system("pacman", "--upgrade", "--noconfirm", *urls, exception: true)
end

pin(ARGV[0]) if ARGV[0]
show
