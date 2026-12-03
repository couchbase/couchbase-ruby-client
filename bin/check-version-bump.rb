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

# Checks the version files against the release tags on origin:
#
# * a version that is tagged on another commit fails: after a release, the next
#   change has to start the next version's development (e.g. "3.10.0.snapshot")
#   before anything else lands. The tagged release commit itself passes.
# * on a tag push (GITHUB_REF refs/tags/<tag>), every version has to equal the
#   tag, so a snapshot cannot be released by tagging it.
#
# Tags are read with git ls-remote, so a shallow checkout without tags is
# enough. shortcut: origin is the fork on a fork's own push runs, so those check
# against the fork's tags; they gate nothing.
#
#   bin/check-version-bump.rb    # from the repository root

require "open3"

module CheckVersionBump
  # path => pattern capturing the version string, anchored on the code line
  VERSION_FILES = {
    "lib/couchbase/version.rb" => /^\s*VERSION\.update\(:sdk => "([^"]+)"\)/,
    "couchbase-opentelemetry/lib/couchbase/opentelemetry/version.rb" => /^\s*VERSION = "([^"]+)"/,
  }.freeze

  module_function

  def git(*args)
    out, err, status = Open3.capture3("git", *args)
    abort "git #{args.join(' ')} failed: #{err.strip}" unless status.success?
    out
  end

  # The commit a tag points at, or nil when origin has no such tag.
  def tagged_commit(tag)
    refs = git("ls-remote", "--tags", "origin", "refs/tags/#{tag}", "refs/tags/#{tag}^{}").lines.to_h do |line|
      sha, ref = line.split
      [ref, sha]
    end
    # An annotated tag lists the tag object and, with ^{}, the commit it points at.
    refs["refs/tags/#{tag}^{}"] || refs["refs/tags/#{tag}"]
  end

  # The development version that follows a release: the next patch, or the
  # release itself when the tag was a pre-release such as 3.11.0.beta.1.
  def next_snapshot(version)
    parsed = Gem::Version.new(version)
    major, minor, patch = parsed.release.segments
    patch = patch.to_i + 1 unless parsed.prerelease?
    "#{major}.#{minor}.#{patch.to_i}.snapshot"
  rescue ArgumentError
    "<next version>.snapshot"
  end

  # Writes a workflow command: GitHub shows it as an error annotation on the line.
  def error(path, line, title, message)
    puts "::error file=#{path},line=#{line},title=#{title}::#{message}"
  end

  def run
    head = git("rev-parse", "HEAD").strip
    ref = ENV.fetch("GITHUB_REF", "")
    pushed_tag = ref.delete_prefix("refs/tags/") if ref.start_with?("refs/tags/")
    failed = false
    VERSION_FILES.each do |path, pattern|
      lines = File.readlines(path)
      index = lines.index { |l| l.match?(pattern) } or abort "#{path}: no version found"
      version = lines[index][pattern, 1]
      if pushed_tag
        next if version == pushed_tag

        error(path, index + 1, "Version does not match the tag",
              "#{version} is tagged as #{pushed_tag}. Set the version to #{pushed_tag} before tagging.")
      else
        commit = tagged_commit(version)
        next if commit.nil? || commit == head

        error(path, index + 1, "Version already released",
              "#{version} is tagged on #{commit[0, 12]}. Start the next version's development first, " \
              "e.g. #{next_snapshot(version)}. If main already has, update this branch from main.")
      end
      failed = true
    end
    exit 1 if failed
    puts "ok: the version files agree with the release tags"
  end
end

CheckVersionBump.run if $PROGRAM_NAME == __FILE__
