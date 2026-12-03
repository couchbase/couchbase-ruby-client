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

# The SDK version of a FIT performer snapshot build:
# <version.rb>.<commits>.g<hash>, e.g. 3.10.0.snapshot.4.g17869db, where version.rb
# holds a .snapshot version and git describe counts the commits since the last
# release tag, as the tests workflow numbers the snapshot gem. RubyGems
# orders it after the previous release and before the next one. When version.rb
# holds a release, there is none, and the version is kept.
#
#   bin/fit-performer-version.rb write [DIR]          # fit-performer/Dockerfile
#   bin/fit-performer-version.rb tag IMAGE@DIGEST [DIR] # publish-fit-performer.yml
#   bin/fit-performer-version.rb selftest
#
# write puts the version into DIR/lib/couchbase/version.rb, so the performer reports
# it. tag adds it as a second tag on the pushed digest. Both derive it from the
# same commit, fetching the history and tags of a shallow checkout first; a failed
# fetch fails the build rather than publish a version the tag would not match.
#
# publish-fit-performer.yml runs tag on branch pushes only, where the checkout is
# the workflow's own commit.

require "open3"

module FitPerformerVersion
  # A .snapshot version, limited to characters valid both in an image tag and in
  # the string literal of version.rb.
  SNAPSHOT = /\A[0-9][0-9A-Za-z.]*\.snapshot\z/
  # The tail of git describe --long: -<commits>-g<hash>.
  DESCRIBE = /-(?<commits>[0-9]+)-g(?<hash>[0-9a-f]+)\z/
  PINNED_IMAGE = /\A(?<name>ghcr\.io\/[a-z0-9._\/-]+)@sha256:[0-9a-f]{64}\z/
  VERSION_FILE = "lib/couchbase/version.rb"
  SDK_VERSION = /^(\s*VERSION\.update\(:sdk => ")([^"]*)("\))/

  module_function

  # The build's version, or nil when version.rb holds a release or describe has no
  # commit count.
  def snapshot(base, describe)
    match = DESCRIBE.match(describe)
    return nil unless base.match?(SNAPSHOT) && match && match[:commits] != "0"

    "#{base}.#{match[:commits]}.g#{match[:hash]}"
  end

  def sdk_version(source)
    source[SDK_VERSION, 2] or abort "#{VERSION_FILE} has no :sdk version"
  end

  # The content of version.rb with its SDK version replaced.
  def with_version(source, version)
    sdk_version(source)
    source.sub(SDK_VERSION) { "#{Regexp.last_match(1)}#{version}#{Regexp.last_match(3)}" }
  end

  # git describe of HEAD, or nil when dir is not a git work tree (a Docker build
  # context without .git).
  def describe(dir)
    return nil unless git(dir, "rev-parse", "--is-inside-work-tree", allow_failure: true) == "true"

    if git(dir, "rev-parse", "--is-shallow-repository") == "true"
      git(dir, "fetch", "--quiet", "--unshallow", "--tags", "--no-recurse-submodules", "origin")
    end
    # A fixed hash length: the default grows with the object count.
    git(dir, "describe", "--tags", "--always", "--long", "--abbrev=7", "--match", "[0-9]*", "HEAD")
  end

  def git(dir, *args, allow_failure: false)
    out, err, status = Open3.capture3("git", "-C", dir, *args)
    return out.strip if status.success?
    return nil if allow_failure

    abort "git #{args.join(' ')} failed: #{err.strip}"
  end

  # [version or nil, reason when nil]
  def resolve(dir)
    base = sdk_version(File.read(File.join(dir, VERSION_FILE)))
    return [nil, "#{VERSION_FILE} holds #{base}, not a .snapshot version"] unless base.match?(SNAPSHOT)

    described = describe(dir)
    return [nil, "not a git work tree"] if described.nil?

    version = snapshot(base, described)
    [version, version ? nil : "git describe gave #{described.inspect}, with no commits since a release tag"]
  end

  def write(dir)
    version, reason = resolve(dir)
    return puts("#{reason}; keeping the version") if version.nil?

    path = File.join(dir, VERSION_FILE)
    File.write(path, with_version(File.read(path), version))
    puts "SDK version #{version}"
  end

  def tag(pinned, dir)
    image = PINNED_IMAGE.match(pinned)
    abort "not a pinned ghcr.io image: #{pinned.inspect}" if image.nil?

    version, reason = resolve(dir)
    return puts("#{reason}; not tagging") if version.nil?

    tagged = "#{image[:name]}:#{version}"
    # --prefer-index=false: the tag points at the pushed digest itself, not at a new index.
    system("docker", "buildx", "imagetools", "create", "--prefer-index=false", "--tag", tagged, pinned,
           exception: true)
    summary = ENV.fetch("GITHUB_STEP_SUMMARY", nil)
    File.write(summary, "🔖 `#{tagged}`\n", mode: "a") if summary
    puts "tagged #{tagged}"
  end

  def selftest
    cases = {
      ["3.10.0.snapshot", "3.9.1-5-g17869db"] => "3.10.0.snapshot.5.g17869db",
      ["3.11.0.beta.1.snapshot", "3.11.0.beta.1-2-gabc1234"] => "3.11.0.beta.1.snapshot.2.gabc1234",
      ["3.10.0.snapshot", "3.9.1-0-g18481d0"] => nil,
      ["3.10.0.snapshot", "17869db"] => nil,
      ["3.9.1", "3.9.1-4-g17869db"] => nil,
      ["3.10.0\"; x.snapshot", "3.9.1-5-g17869db"] => nil,
    }
    failed = cases.reject { |(base, describe), want| snapshot(base, describe) == want }
    failed.each { |args, want| warn "snapshot#{args.inspect}: want #{want.inspect}, got #{snapshot(*args).inspect}" }
    abort "selftest failed: snapshot" unless failed.empty?

    # RubyGems orders snapshots by commit count, between the two releases.
    order = ["3.9.1", snapshot("3.10.0.snapshot", "3.9.1-5-g17869db"),
             snapshot("3.10.0.snapshot", "3.9.1-12-gad2a891"), "3.10.0"].map { |v| Gem::Version.new(v) }
    abort "selftest failed: order" unless order.each_cons(2).all? { |a, b| a < b }

    # The real version.rb: exactly one line changes, and the result still parses.
    source = File.read(File.join(__dir__, "..", VERSION_FILE))
    patched = with_version(source, "3.10.0.snapshot.5.g17869db")
    changed = source.lines.zip(patched.lines).reject { |before, after| before == after }
    abort "selftest failed: with_version" unless changed.size == 1 && sdk_version(patched) == "3.10.0.snapshot.5.g17869db"
    RubyVM::InstructionSequence.compile(patched)
    puts "ok"
  end
end

if $PROGRAM_NAME == __FILE__
  case ARGV[0]
  when "write" then FitPerformerVersion.write(ARGV[1] || ".")
  when "tag" then FitPerformerVersion.tag(ARGV.fetch(1), ARGV[2] || ".")
  when "selftest" then FitPerformerVersion.selftest
  else abort "usage: #{$PROGRAM_NAME} write [DIR] | tag IMAGE@DIGEST [DIR] | selftest"
  end
end
