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

# Builds, verifies, pushes, tags, and comments on pull-request FIT performer images.
#
#   bin/fit-performer-pr.rb resolve-tag [OPTIONS]
#   bin/fit-performer-pr.rb build DEST_TAR [OPTIONS]
#   bin/fit-performer-pr.rb prepare META_DIR [OPTIONS]
#   bin/fit-performer-pr.rb push IMAGE_TAR [OPTIONS]
#   bin/fit-performer-pr.rb comment [OPTIONS]
#   bin/fit-performer-pr.rb --self-test
#
# Uses only the Ruby standard library plus docker, skopeo, and gh on the runner.

require "fileutils"
require "json"
require "open3"
require "optparse"
require "stringio"
require "tmpdir"
require "uri"

Encoding.default_external = Encoding::UTF_8

class FitPerformerPr
  class Error < StandardError; end

  MARKER = "<!-- pr-fit-performer -->"
  DEFAULT_SERVER_URL = "https://github.com"
  DEFAULT_BOT_LOGIN = "github-actions[bot]"
  DEFAULT_WORKFLOW_INPUT = "performer_tag"
  SHORT_SHA_LENGTH = 12
  ARTIFACT_BYTE_LIMIT = 4096
  TRUSTED_FORK_ASSOCIATIONS = %w[OWNER MEMBER].freeze

  TICKET_PREFIX = /\A[A-Z][A-Z0-9]+\z/
  TICKET_TAG = /\A[A-Z][A-Z0-9]+-[0-9]+\z/
  PR_NUMBER = /\A[1-9][0-9]*\z/
  RUN_ID = /\A[1-9][0-9]*\z/
  COMMIT_SHA = /\A[0-9a-fA-F]{7,40}\z/
  FULL_SHA = /\A[0-9a-fA-F]{40}\z/
  DIGEST = /\Asha256:[0-9a-f]{64}\z/
  SDK_NAME = /\A[a-z][a-z0-9-]*\z/
  REPO_SEGMENT = /(?!\.\.?\z)[A-Za-z0-9_.-]+/
  REPOSITORY = /\A#{REPO_SEGMENT}\/#{REPO_SEGMENT}\z/
  WORKFLOW_FILE = /\A(?!\.\.?\z)[A-Za-z0-9._-]+\.ya?ml\z/
  WORKFLOW_INPUT = /\A[A-Za-z_][A-Za-z0-9_-]*\z/
  DOCKERFILE = /\A(?!\/)(?!.*\.\.)[A-Za-z0-9._\/-]+\z/
  SERVER_URL = /\Ahttps:\/\/[A-Za-z0-9.-]+(?::[0-9]+)?\z/
  IMAGE_SEGMENT = /[a-z0-9](?:[a-z0-9._-]*[a-z0-9])?/
  IMAGE_OWNER = /\A#{IMAGE_SEGMENT}\z/
  IMAGE_REPO = /ghcr\.io\/(?:#{IMAGE_SEGMENT}\/)+(?<package>#{IMAGE_SEGMENT})/
  TAGGED_IMAGE = /\A(?<name>#{IMAGE_REPO}):(?<tag>[A-Z][A-Z0-9]+-[0-9]+)\z/
  UNSAFE_ARCHIVE_PATH = /[,":\r\n]/

  CAPTURE_RUNNER = lambda do |argv, stdin_data: nil|
    out, err, status = Open3.capture3(*argv, **{stdin_data: stdin_data}.compact)
    [out, err, status.success?]
  rescue Errno::ENOENT => e
    raise Error, "required command not found: #{e.message}"
  end

  STREAM_RUNNER = lambda do |argv|
    result = system(*argv)
    raise Error, "required command not found: #{argv.first}" if result.nil?

    result
  end

  class << self
    # Returns a stripped non-empty String, or nil when absent, blank, or not a String.
    def presence(value)
      return nil unless value.is_a?(String)

      stripped = value.strip
      stripped.empty? ? nil : stripped
    end

    def validate!(value, pattern, label)
      text = presence(value)
      raise Error, "invalid #{label}: #{value.inspect}" unless text && pattern.match?(text)

      text
    end

    def validate_server_url!(url)
      text = presence(url) or raise Error, "invalid server URL: #{url.inspect}"
      validate!(text.sub(/\/+\z/, ""), SERVER_URL, "server URL")
    end

    def capture_cmd(runner, argv, stdin_data: nil)
      stdout, stderr, ok = runner.call(argv, stdin_data: stdin_data)
      return stdout if ok

      detail = presence(stderr) || presence(stdout) || "no output"
      raise Error, "#{argv.first(4).join(' ')} failed: #{detail}"
    end

    def stream_cmd(streamer, argv)
      return if streamer.call(argv)

      raise Error, "#{argv.first(4).join(' ')} failed"
    end

    def gh_api_prefix(server_url)
      host = URI.parse(server_url).host
      host && host != "github.com" ? ["gh", "api", "--hostname", host] : %w[gh api]
    end

    # Reads an untrusted artifact file without following symlinks and scrubs invalid UTF-8 bytes.
    def read_artifact_file(dir, name, max_bytes: ARTIFACT_BYTE_LIMIT)
      path = File.join(dir, name)
      stat = File.lstat(path)
      return nil unless stat.file?
      return "" if stat.zero?

      flags = File::RDONLY | File::BINARY
      flags |= File::NOFOLLOW if defined?(File::NOFOLLOW)
      raw = File.open(path, flags) { |file| file.read(max_bytes) }
      return "" if raw.nil?

      raw.force_encoding(Encoding::UTF_8).scrub
    rescue Errno::ENOENT, Errno::ENOTDIR, Errno::ELOOP
      nil
    end

    def validate_archive_path!(path, label)
      target = presence(path) or raise Error, "missing #{label}"
      raise Error, "invalid #{label}: #{path.inspect}" if target.match?(UNSAFE_ARCHIVE_PATH)

      target
    end

    def ensure_regular_nonempty_file!(path, label)
      target = validate_archive_path!(path, label)
      stat = File.lstat(target)
      raise Error, "#{label} must be a regular non-empty file: #{target}" unless stat.file? && !stat.zero?

      target
    rescue Errno::ENOENT, Errno::ENOTDIR, Errno::ELOOP
      raise Error, "#{label} not found: #{target}"
    end

    def with_ghcr_auth(actor:, token:)
      valid_actor = presence(actor) or raise Error, "missing GHCR actor"
      valid_token = presence(token) or raise Error, "missing GHCR token"
      raise Error, "invalid GHCR actor: #{actor.inspect}" if valid_actor.match?(/[:\r\n]/)
      raise Error, "invalid GHCR token" if valid_token.match?(/[\r\n]/)

      encoded = ["#{valid_actor}:#{valid_token}"].pack("m0")
      payload = JSON.generate({"auths" => {"ghcr.io" => {"auth" => encoded}}})

      Dir.mktmpdir("fit-pr-auth") do |dir|
        auth_path = File.join(dir, "auth.json")
        File.open(auth_path, File::WRONLY | File::CREAT | File::EXCL, 0o600) { |file| file.write(payload) }
        yield auth_path
      end
    end

    def extract_ticket(text, prefix)
      valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
      return nil unless text.is_a?(String)

      match = text.match(/(?<![A-Za-z0-9])#{Regexp.escape(valid_prefix)}-([0-9]+)(?![A-Za-z0-9])/i)
      match && "#{valid_prefix}-#{match[1]}"
    end

    def resolve_ticket(prefix:, title: nil, branch: nil)
      valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
      extract_ticket(title, valid_prefix) || extract_ticket(branch, valid_prefix)
    end

    def write_outputs(path, pairs)
      target = presence(path)
      return unless target

      File.open(target, "a") do |file|
        pairs.each do |key, value|
          raise Error, "output value for #{key} must be a String" unless value.is_a?(String)
          raise Error, "output value for #{key} contains a newline" if value.match?(/[\r\n]/)

          file.puts("#{key}=#{value}")
        end
      end
    end

    def append_summary(path, line)
      target = presence(path)
      return unless target

      File.open(target, "a") { |file| file.puts(line) }
    end

    def skip_build(reason, outputs: {}, github_output: nil, step_summary: nil, out: $stdout)
      out.puts("Skipping FIT performer image build: #{reason}")
      write_outputs(github_output, outputs.merge("skip" => "true", "tag" => ""))
      append_summary(step_summary, "Skipped FIT performer image build: #{reason}.")
      0
    end

    def resolve_tag(prefix:, title: nil, branch: nil, pr_number: nil, commit_sha: nil,
                    github_output: nil, step_summary: nil, out: $stdout)
      valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
      outputs = {}
      if (pr = presence(pr_number))
        outputs["pr-number"] = validate!(pr, PR_NUMBER, "pull request number")
      end
      if (sha = presence(commit_sha))
        outputs["commit-sha"] = validate!(sha, COMMIT_SHA, "commit SHA").downcase
      end

      tag = resolve_ticket(prefix: valid_prefix, title: title, branch: branch)
      if tag.nil?
        reason = "no `#{valid_prefix}-<digits>` ticket key found in PR title or branch name"
        return skip_build(reason, outputs: outputs, github_output: github_output, step_summary: step_summary, out: out)
      end

      out.puts("Resolved FIT performer tag: #{tag}")
      write_outputs(github_output, outputs.merge("skip" => "false", "tag" => tag))
      0
    end

    # Builds a single-manifest OCI archive using an isolated docker-container Buildx builder.
    def build_oci_archive(dest:, sdk:, dockerfile:, repository:, pr_number:, commit_sha:, run_id:,
                          server_url: DEFAULT_SERVER_URL, streamer: STREAM_RUNNER, out: $stdout)
      target = validate_archive_path!(dest, "output archive path")
      valid_sdk = validate!(sdk, SDK_NAME, "SDK name")
      valid_dockerfile = validate!(dockerfile, DOCKERFILE, "Dockerfile path")
      valid_repo = validate!(repository, REPOSITORY, "repository")
      valid_pr = validate!(pr_number, PR_NUMBER, "pull request number")
      valid_sha = validate!(commit_sha, FULL_SHA, "commit SHA").downcase
      valid_run_id = validate!(run_id, RUN_ID, "workflow run ID")
      valid_server = validate_server_url!(server_url)

      FileUtils.mkdir_p(File.dirname(target))
      builder = "fit-pr-#{Process.pid}"
      build_cmd = [
        "docker", "buildx", "build",
        "--builder", builder,
        "--file", valid_dockerfile,
        "--build-arg", "SDK=#{valid_sdk}",
        "--provenance=false",
        "--sbom=false",
        "--label", "com.couchbase.github.actions.run=#{valid_server}/#{valid_repo}/actions/runs/#{valid_run_id}",
        "--label", "org.opencontainers.image.revision=#{valid_sha}",
        "--label", "org.opencontainers.image.source=#{valid_server}/#{valid_repo}",
        "--label", "com.couchbase.pr=#{valid_server}/#{valid_repo}/pull/#{valid_pr}",
        "--output", "type=oci,dest=#{target}",
        "."
      ]
      stream_cmd(streamer, ["docker", "buildx", "create", "--name", builder, "--driver", "docker-container"])
      begin
        stream_cmd(streamer, build_cmd)
      ensure
        streamer.call(["docker", "buildx", "rm", "--force", builder])
      end

      out.puts("Exported OCI image archive to #{target}")
      0
    end

    def fetch_pull_request(repository:, pr_number:, server_url:, runner:)
      stdout = capture_cmd(runner, [*gh_api_prefix(server_url), "/repos/#{repository}/pulls/#{pr_number}"])
      parsed = JSON.parse(stdout)
      raise Error, "expected JSON object for pull request, got #{parsed.class}" unless parsed.is_a?(Hash)

      parsed
    rescue JSON::ParserError => e
      raise Error, "failed to parse GitHub pull request JSON: #{e.message}"
    end

    def trusted_pull_request?(pull_request:, repository:, actor:, triggering_actor:)
      return true if pull_request.dig("head", "repo", "full_name") == repository

      author = presence(pull_request.dig("user", "login"))
      return false unless author

      TRUSTED_FORK_ASSOCIATIONS.include?(pull_request["author_association"]) &&
        pull_request.dig("head", "repo", "owner", "login") == author &&
        presence(actor) == author &&
        presence(triggering_actor) == author
    end

    def pr_skip_reason(pull_request:, pr_number:, repository:, head_sha:, head_repo:, head_branch:, actor:, triggering_actor:)
      return "PR ##{pr_number} is not open" unless pull_request["state"] == "open"

      actual_sha = presence(pull_request.dig("head", "sha"))
      moved = "PR ##{pr_number} head moved past #{head_sha[0, SHORT_SHA_LENGTH]}"
      return moved if actual_sha.nil?
      return moved unless actual_sha.downcase == head_sha

      unless pull_request.dig("head", "repo", "full_name") == head_repo && pull_request.dig("head", "ref") == head_branch
        return "PR ##{pr_number} head repository or branch does not match triggering run"
      end

      return if trusted_pull_request?(
        pull_request: pull_request, repository: repository, actor: actor, triggering_actor: triggering_actor,
      )

      "PR ##{pr_number} is from an untrusted fork or actor"
    end

    # Verifies a workflow_run artifact against live GitHub PR state and trust policy before resolving the ticket tag.
    def prepare_workflow_run(meta_dir:, prefix:, repository:, head_sha:, head_repo:, head_branch:,
                             actor:, triggering_actor:,
                             server_url: DEFAULT_SERVER_URL, github_output: nil, step_summary: nil,
                             runner: CAPTURE_RUNNER, out: $stdout)
      valid_prefix = validate!(prefix, TICKET_PREFIX, "ticket prefix")
      valid_repo = validate!(repository, REPOSITORY, "repository")
      valid_sha = validate!(head_sha, FULL_SHA, "head SHA").downcase
      valid_server = validate_server_url!(server_url)
      skip = lambda do |reason|
        skip_build(reason, github_output: github_output, step_summary: step_summary, out: out)
      end

      expected_repo = presence(head_repo)
      expected_branch = presence(head_branch)
      return skip.call("triggering workflow run has no head repository or branch") unless expected_repo && expected_branch

      pr_number = presence(read_artifact_file(meta_dir, "pr-number", max_bytes: 32))
      return skip.call("missing or malformed pr-number metadata artifact") unless pr_number && PR_NUMBER.match?(pr_number)

      pull_request = fetch_pull_request(repository: valid_repo, pr_number: pr_number, server_url: valid_server, runner: runner)
      reason = pr_skip_reason(
        pull_request: pull_request, pr_number: pr_number, repository: valid_repo,
        head_sha: valid_sha, head_repo: expected_repo, head_branch: expected_branch,
        actor: actor, triggering_actor: triggering_actor
      )
      return skip.call(reason) if reason

      resolve_tag(
        prefix: valid_prefix,
        title: pull_request["title"],
        branch: pull_request.dig("head", "ref"),
        pr_number: pr_number,
        commit_sha: valid_sha,
        github_output: github_output,
        step_summary: step_summary,
        out: out,
      )
    end

    def inspect_archive_revision(tar_path:, runner:)
      stdout = capture_cmd(runner, ["skopeo", "inspect", "--config", "oci-archive:#{tar_path}"])
      parsed = JSON.parse(stdout)
      raise Error, "expected JSON object from skopeo inspect, got #{parsed.class}" unless parsed.is_a?(Hash)

      config = parsed["config"]
      labels = config.is_a?(Hash) ? config["Labels"] : nil
      labels.is_a?(Hash) ? presence(labels["org.opencontainers.image.revision"]) : nil
    rescue JSON::ParserError => e
      raise Error, "failed to parse OCI config JSON: #{e.message}"
    end

    # Pushes an OCI archive to GHCR under sha-<12> and <TICKET_TAG> using skopeo without loading into Docker.
    def push_oci_archive(tar_path:, owner:, sdk:, commit_sha:, tag:, actor:, token:,
                         github_output: nil, step_summary: nil, runner: CAPTURE_RUNNER, out: $stdout)
      archive = ensure_regular_nonempty_file!(tar_path, "OCI image archive")
      raw_owner = presence(owner) or raise Error, "invalid repository owner: #{owner.inspect}"
      valid_owner = validate!(raw_owner.downcase, IMAGE_OWNER, "repository owner")
      valid_sdk = validate!(sdk, SDK_NAME, "SDK name")
      valid_sha = validate!(commit_sha, FULL_SHA, "commit SHA").downcase
      valid_tag = validate!(tag, TICKET_TAG, "ticket tag")

      revision = inspect_archive_revision(tar_path: archive, runner: runner)
      raise Error, "OCI archive missing org.opencontainers.image.revision label" if revision.nil?

      unless revision.downcase == valid_sha
        raise Error, "OCI archive revision #{revision.inspect} does not match verified head #{valid_sha}"
      end

      image_repo = "ghcr.io/#{valid_owner}/#{valid_sdk}-fit-performer"
      sha_ref = "#{image_repo}:sha-#{valid_sha[0, SHORT_SHA_LENGTH]}"
      ticket_ref = "#{image_repo}:#{valid_tag}"

      digest, pinned = with_ghcr_auth(actor: actor, token: token) do |authfile|
        Dir.mktmpdir("fit-pr-digest") do |dir|
          digest_file = File.join(dir, "image.digest")
          push_cmd = [
            "skopeo", "copy",
            "--retry-times", "3",
            "--authfile", authfile,
            "--digestfile", digest_file,
            "oci-archive:#{archive}",
            "docker://#{sha_ref}"
          ]
          capture_cmd(runner, push_cmd)
          pushed_digest = validate!(read_artifact_file(dir, "image.digest", max_bytes: 128), DIGEST, "pushed image digest")
          pinned_ref = "#{image_repo}@#{pushed_digest}"
          tag_cmd = [
            "skopeo", "copy",
            "--retry-times", "3",
            "--preserve-digests",
            "--authfile", authfile,
            "docker://#{pinned_ref}",
            "docker://#{ticket_ref}"
          ]
          capture_cmd(runner, tag_cmd)
          [pushed_digest, pinned_ref]
        end
      end

      out.puts("Pushed #{sha_ref} and #{ticket_ref} (#{digest})")
      write_outputs(github_output, {"pinned-image" => pinned, "image" => ticket_ref})
      append_summary(step_summary, "🔖 `#{sha_ref}`\n🔖 `#{ticket_ref}`\n📌 `#{pinned}`")
      0
    end

    def render_comment(image:, commit_sha:, repository:, fit_workflow:,
                       fit_workflow_input: DEFAULT_WORKFLOW_INPUT, server_url: DEFAULT_SERVER_URL)
      ref = validate!(image, TAGGED_IMAGE, "ticket-tagged ghcr.io image")
      parts = TAGGED_IMAGE.match(ref)
      short_sha = validate!(commit_sha, COMMIT_SHA, "commit SHA").downcase[0, SHORT_SHA_LENGTH]
      valid_repo = validate!(repository, REPOSITORY, "repository")
      valid_workflow = validate!(fit_workflow, WORKFLOW_FILE, "workflow file")
      valid_input = validate!(fit_workflow_input, WORKFLOW_INPUT, "workflow input name")
      valid_server = validate_server_url!(server_url)

      performer = "#{parts[:package]}:#{parts[:tag]}"
      workflow_url = "#{valid_server}/#{valid_repo}/actions/workflows/#{valid_workflow}"

      <<~MARKDOWN
        #{MARKER}
        ### FIT performer image

        Published for `#{short_sha}`:
        ```sh
        #{ref}
        ```

        Run FIT locally against this PR:

        ```sh
        fit run preset --performer #{performer} <preset-name>
        ```

        Or run it from the workflow [here](#{workflow_url}) with `#{valid_input}: #{parts[:tag]}`.

        > [!NOTE]
        > _Each push to this PR replaces the image and edits this comment. The image is deleted 7 days after the last push._
      MARKDOWN
    end

    def marker_comment?(comment, bot_login:)
      return false unless comment.is_a?(Hash)

      body = comment["body"]
      return false unless body.is_a?(String)

      first_line = body.lines.first
      return false if first_line.nil?
      return false unless first_line.chomp == MARKER

      login = presence(bot_login)
      login.nil? || comment.dig("user", "login") == login
    end

    def find_existing_comment_id(repository:, pr_number:, server_url:, bot_login:, runner:)
      path = "/repos/#{repository}/issues/#{pr_number}/comments?per_page=100"
      parsed = JSON.parse(capture_cmd(runner, [*gh_api_prefix(server_url), "--paginate", "--slurp", path]))
      raise Error, "expected JSON array of comments, got #{parsed.class}" unless parsed.is_a?(Array)

      comments = parsed.first.is_a?(Array) ? parsed.flatten(1) : parsed
      existing = comments.reverse_each.find { |comment| marker_comment?(comment, bot_login: bot_login) }
      return nil unless existing

      id = existing["id"]
      raise Error, "existing comment has invalid id: #{id.inspect}" unless id.is_a?(Integer) && id.positive?

      id
    rescue JSON::ParserError => e
      raise Error, "failed to parse GitHub comments JSON: #{e.message}"
    end

    def upsert_comment(image:, pr_number:, commit_sha:, repository:, fit_workflow:,
                       fit_workflow_input: DEFAULT_WORKFLOW_INPUT,
                       server_url: DEFAULT_SERVER_URL, bot_login: DEFAULT_BOT_LOGIN,
                       runner: CAPTURE_RUNNER, out: $stdout)
      valid_pr = validate!(pr_number, PR_NUMBER, "pull request number")
      valid_repo = validate!(repository, REPOSITORY, "repository")
      valid_server = validate_server_url!(server_url)
      body = render_comment(
        image: image, commit_sha: commit_sha, repository: valid_repo,
        fit_workflow: fit_workflow, fit_workflow_input: fit_workflow_input, server_url: valid_server
      )

      comment_id = find_existing_comment_id(
        repository: valid_repo, pr_number: valid_pr, server_url: valid_server,
        bot_login: bot_login, runner: runner
      )

      method, path, verb = if comment_id
                             ["PATCH", "/repos/#{valid_repo}/issues/comments/#{comment_id}", "Updated comment #{comment_id}"]
                           else
                             ["POST", "/repos/#{valid_repo}/issues/#{valid_pr}/comments", "Created comment"]
                           end
      capture_cmd(
        runner,
        [*gh_api_prefix(valid_server), "-X", method, path, "--input", "-", "--silent"],
        stdin_data: JSON.generate({"body" => body}),
      )
      out.puts("#{verb} on PR ##{valid_pr}")
      0
    end

    def parse_options(argv, env, banner, specs)
      opts = {}
      OptionParser.new do |parser|
        parser.banner = banner
        specs.each do |key, flag, env_key, default, desc|
          val = env.fetch(env_key, nil)
          opts[key] = default && (val.nil? || val.empty?) ? default : val
          parser.on(flag, desc) { |value| opts[key] = value }
        end
      end.parse!(argv)
      opts
    end

    def run_resolve_tag(argv, env: ENV, out: $stdout)
      specs = [
        [:prefix, "--ticket-prefix PREFIX", "TICKET_PREFIX", nil, "Jira project key prefix"],
        [:title, "--pr-title TITLE", "PR_TITLE", nil, "Pull request title"],
        [:branch, "--branch-name BRANCH", "BRANCH_NAME", nil, "Pull request head branch name"],
        [:pr_number, "--pr-number N", "PR_NUMBER", nil, "Pull request number"],
        [:commit_sha, "--commit-sha SHA", "COMMIT_SHA", nil, "Pull request head commit SHA"],
        [:github_output, "--github-output PATH", "GITHUB_OUTPUT", nil, "Path to GITHUB_OUTPUT"],
        [:step_summary, "--step-summary PATH", "GITHUB_STEP_SUMMARY", nil, "Path to GITHUB_STEP_SUMMARY"],
      ]
      opts = parse_options(argv, env, "usage: bin/fit-performer-pr.rb resolve-tag [OPTIONS]", specs)
      raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

      resolve_tag(**opts, out: out)
    end

    def run_build(argv, env: ENV, streamer: STREAM_RUNNER, out: $stdout)
      banner = "usage: bin/fit-performer-pr.rb build DEST_TAR [OPTIONS]"
      specs = [
        [:sdk, "--sdk NAME", "SDK_NAME", nil, "Short SDK name (e.g. cxx, ruby, php)"],
        [:dockerfile, "--dockerfile PATH", "DOCKERFILE", nil, "Path to performer Dockerfile"],
        [:repository, "--repository OWNER/REPO", "GITHUB_REPOSITORY", nil, "GitHub repository"],
        [:pr_number, "--pr-number N", "PR_NUMBER", nil, "Pull request number"],
        [:commit_sha, "--commit-sha SHA", "COMMIT_SHA", nil, "Pull request head commit SHA"],
        [:run_id, "--run-id ID", "GITHUB_RUN_ID", nil, "GitHub Actions run ID"],
        [:server_url, "--server-url URL", "GITHUB_SERVER_URL", DEFAULT_SERVER_URL, "GitHub server URL"],
      ]
      opts = parse_options(argv, env, banner, specs)
      raise Error, banner unless argv.size == 1

      build_oci_archive(dest: argv[0], **opts, streamer: streamer, out: out)
    end

    def run_prepare(argv, env: ENV, runner: CAPTURE_RUNNER, out: $stdout)
      banner = "usage: bin/fit-performer-pr.rb prepare META_DIR [OPTIONS]"
      specs = [
        [:prefix, "--ticket-prefix PREFIX", "TICKET_PREFIX", nil, "Jira project key prefix"],
        [:repository, "--repository OWNER/REPO", "GITHUB_REPOSITORY", nil, "GitHub repository"],
        [:head_sha, "--head-sha SHA", "HEAD_SHA", nil, "Expected PR head commit SHA"],
        [:head_repo, "--head-repo OWNER/REPO", "HEAD_REPO", nil, "Expected PR head repository"],
        [:head_branch, "--head-branch BRANCH", "HEAD_BRANCH", nil, "Expected PR head branch"],
        [:actor, "--actor LOGIN", "RUN_ACTOR", nil, "Actor login from workflow_run"],
        [:triggering_actor, "--triggering-actor LOGIN", "TRIGGERING_ACTOR", nil, "Triggering actor login"],
        [:server_url, "--server-url URL", "GITHUB_SERVER_URL", DEFAULT_SERVER_URL, "GitHub server URL"],
        [:github_output, "--github-output PATH", "GITHUB_OUTPUT", nil, "Path to GITHUB_OUTPUT"],
        [:step_summary, "--step-summary PATH", "GITHUB_STEP_SUMMARY", nil, "Path to GITHUB_STEP_SUMMARY"],
      ]
      opts = parse_options(argv, env, banner, specs)
      raise Error, banner unless argv.size == 1

      prepare_workflow_run(meta_dir: argv[0], **opts, runner: runner, out: out)
    end

    def run_push(argv, env: ENV, runner: CAPTURE_RUNNER, out: $stdout)
      banner = "usage: bin/fit-performer-pr.rb push IMAGE_TAR [OPTIONS]"
      specs = [
        [:owner, "--owner OWNER", "GITHUB_REPOSITORY_OWNER", nil, "GHCR owner / org"],
        [:sdk, "--sdk NAME", "SDK_NAME", nil, "Short SDK name (e.g. cxx, ruby, php)"],
        [:commit_sha, "--commit-sha SHA", "COMMIT_SHA", nil, "Verified PR head commit SHA"],
        [:tag, "--tag TAG", "TICKET_TAG", nil, "Validated Jira ticket tag"],
        [:actor, "--actor LOGIN", "GH_ACTOR", nil, "GHCR login username"],
        [:token, "--token TOKEN", "GH_TOKEN", nil, "GHCR login token"],
        [:github_output, "--github-output PATH", "GITHUB_OUTPUT", nil, "Path to GITHUB_OUTPUT"],
        [:step_summary, "--step-summary PATH", "GITHUB_STEP_SUMMARY", nil, "Path to GITHUB_STEP_SUMMARY"],
      ]
      opts = parse_options(argv, env, banner, specs)
      raise Error, banner unless argv.size == 1

      push_oci_archive(tar_path: argv[0], **opts, runner: runner, out: out)
    end

    def run_comment(argv, env: ENV, runner: CAPTURE_RUNNER, out: $stdout)
      specs = [
        [:image, "--image IMAGE", "IMAGE", nil, "Full tagged image URI (ghcr.io/...:<TAG>)"],
        [:pr_number, "--pr-number N", "PR_NUMBER", nil, "Pull request number"],
        [:commit_sha, "--commit-sha SHA", "COMMIT_SHA", nil, "Pull request head commit SHA"],
        [:repository, "--repository OWNER/REPO", "GITHUB_REPOSITORY", nil, "GitHub repository"],
        [:fit_workflow, "--fit-workflow FILE", "FIT_WORKFLOW", nil, "FIT workflow filename"],
        [:fit_workflow_input, "--fit-workflow-input NAME", "FIT_WORKFLOW_INPUT", DEFAULT_WORKFLOW_INPUT, "FIT workflow tag input name"],
        [:server_url, "--server-url URL", "GITHUB_SERVER_URL", DEFAULT_SERVER_URL, "GitHub server URL"],
        [:bot_login, "--bot-login LOGIN", "BOT_LOGIN", nil, "Comment author login filter"],
      ]
      opts = parse_options(argv, env, "usage: bin/fit-performer-pr.rb comment [OPTIONS]", specs)
      opts[:bot_login] = DEFAULT_BOT_LOGIN if opts[:bot_login].nil?
      raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

      upsert_comment(**opts, runner: runner, out: out)
    end

    def main(argv)
      return SelfTest.new.run if argv == ["--self-test"]

      case argv.shift
      when "resolve-tag" then run_resolve_tag(argv)
      when "build" then run_build(argv)
      when "prepare" then run_prepare(argv)
      when "push" then run_push(argv)
      when "comment" then run_comment(argv)
      else
        raise Error, "usage: bin/fit-performer-pr.rb {resolve-tag | build | prepare | push | comment | --self-test}"
      end
    rescue OptionParser::ParseError, Error => e
      warn e.message
      1
    end
  end

  class SelfTest
    SHA = "0123456789abcdef0123456789abcdef01234567"
    DIGEST_HEX = "a" * 64

    def initialize
      @failures = []
      @io = StringIO.new
    end

    def run
      test_ticket_extraction
      test_resolve_tag
      test_build_oci_archive
      test_prepare_workflow_run
      test_push_oci_archive
      test_validation
      test_comment_rendering
      test_comment_upsert
      test_cli_and_errors
      puts @failures.empty? ? "ok" : "#{@failures.size} failures"
      @failures.empty? ? 0 : 1
    end

    private

    def assert(name, cond)
      return if cond

      warn "FAIL: #{name}"
      @failures << name
    end

    def assert_error(name)
      yield
      assert(name, false)
    rescue Error
      assert(name, true)
    end

    def sample_pr(overrides = {})
      {
        "state" => "open",
        "title" => "CXXCBC-1407: publish PR FIT performer",
        "author_association" => "MEMBER",
        "user" => {"login" => "avsej"},
        "head" => {
          "sha" => SHA,
          "ref" => "fix-branch",
          "repo" => {"full_name" => "avsej/couchbase-cxx-client", "owner" => {"login" => "avsej"}},
        },
      }.merge(overrides)
    end

    def test_ticket_extraction
      {
        ["CXXCBC", "CXXCBC-1234: implement feature"] => "CXXCBC-1234",
        ["CXXCBC", "[cxxcbc-42] lowercase title"] => "CXXCBC-42",
        ["CXXCBC", "Fix crash (CxxCbc-900)"] => "CXXCBC-900",
        ["CXXCBC", "CXXCBC-100 and CXXCBC-200: multiple"] => "CXXCBC-100",
        ["CXXCBC", "docs: update README"] => nil,
        ["CXXCBC", "NCBC-4484: wrong project key"] => nil,
        ["CXXCBC", "MYCXXCBC-123: partial prefix"] => nil,
        ["CXXCBC", "CXXCBC-123abc: trailing letters"] => nil,
        ["CXXCBC", "CXXCBC-: missing digits"] => nil,
        ["RCBC", "RCBC-555: Ruby ticket"] => "RCBC-555",
        ["PCBC", "pcbc-77: PHP ticket"] => "PCBC-77",
      }.each do |(prefix, title), expected|
        assert("title #{prefix}/#{title}", FitPerformerPr.extract_ticket(title, prefix) == expected)
      end

      {
        ["CXXCBC", "chore: no ticket", "30-CXXCBC-915-fit-performer-caps"] => "CXXCBC-915",
        ["CXXCBC", "fix build", "avsej/cxxcbc-1234"] => "CXXCBC-1234",
        ["CXXCBC", "fix build", "feature_cxxcbc-77_retry"] => "CXXCBC-77",
        ["CXXCBC", "NCBC-4484: wrong key", "avsej/cxxcbc-88-fix"] => "CXXCBC-88",
        ["CXXCBC", "CXXCBC-10: title wins", "avsej/cxxcbc-20-branch"] => "CXXCBC-10",
        ["CXXCBC", "chore: docs", "main"] => nil,
      }.each do |(prefix, title, branch), expected|
        assert("resolve #{title}/#{branch}", FitPerformerPr.resolve_ticket(prefix: prefix, title: title, branch: branch) == expected)
      end
    end

    def test_resolve_tag
      Dir.mktmpdir("fit-performer-pr-test") do |dir|
        out_file = File.join(dir, "output")
        sum_file = File.join(dir, "summary")
        rc = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "CXXCBC-1399: add PR image", branch: "main",
          pr_number: "42", commit_sha: SHA.upcase,
          github_output: out_file, step_summary: sum_file, out: @io
        )
        out_text = File.read(out_file)
        assert("resolve_tag matched", rc.zero? && out_text.include?("skip=false\n") &&
                                      out_text.include?("tag=CXXCBC-1399\n") &&
                                      out_text.include?("pr-number=42\n") &&
                                      out_text.include?("commit-sha=#{SHA}\n") &&
                                      !File.exist?(sum_file))

        skip_out = File.join(dir, "skip_output")
        skip_sum = File.join(dir, "skip_summary")
        rc_skip = FitPerformerPr.resolve_tag(
          prefix: "CXXCBC", title: "docs: fix typo", branch: "avsej/typo",
          pr_number: "  ", commit_sha: " ", github_output: skip_out, step_summary: skip_sum, out: @io
        )
        assert("resolve_tag skipped", rc_skip.zero? && File.read(skip_out).include?("skip=true\n") &&
                                      File.read(skip_sum).include?("CXXCBC-<digits>"))

        assert_error("write_outputs rejects newline") { FitPerformerPr.write_outputs(File.join(dir, "bad"), {"k" => "a\nb"}) }
      end
    end

    def test_build_oci_archive
      Dir.mktmpdir("fit-performer-pr-build") do |dir|
        dest = File.join(dir, "nested", "image.tar")
        calls = []
        streamer = lambda do |argv|
          calls << argv
          true
        end
        rc = FitPerformerPr.build_oci_archive(
          dest: dest, sdk: "cxx", dockerfile: "tools/fit_performer/Dockerfile.Release",
          repository: "couchbase/couchbase-cxx-client", pr_number: "1408",
          commit_sha: SHA, run_id: "52713294398", streamer: streamer, out: @io
        )
        assert("build creates, builds, removes builder",
               rc.zero? && calls.size == 3 &&
               calls[0].include?("docker-container") &&
               calls[1].include?("--provenance=false") &&
               calls[1].include?("--sbom=false") &&
               calls[1].include?("org.opencontainers.image.revision=#{SHA}") &&
               calls[1].include?("org.opencontainers.image.source=https://github.com/couchbase/couchbase-cxx-client") &&
               calls[1].include?("com.couchbase.pr=https://github.com/couchbase/couchbase-cxx-client/pull/1408") &&
               calls[1].include?("type=oci,dest=#{dest}") &&
               calls[2][0..3] == %w[docker buildx rm --force])

        assert_error("build rejects comma in dest") do
          FitPerformerPr.build_oci_archive(
            dest: File.join(dir, "bad,name.tar"), sdk: "cxx", dockerfile: "tools/fit_performer/Dockerfile.Release",
            repository: "couchbase/couchbase-cxx-client", pr_number: "1408",
            commit_sha: SHA, run_id: "52713294398", streamer: streamer, out: @io
          )
        end

        create_fail_calls = []
        create_fail_streamer = lambda do |argv|
          create_fail_calls << argv
          false
        end
        assert_error("build skips rm when create fails") do
          FitPerformerPr.build_oci_archive(
            dest: dest, sdk: "cxx", dockerfile: "tools/fit_performer/Dockerfile.Release",
            repository: "couchbase/couchbase-cxx-client", pr_number: "1408",
            commit_sha: SHA, run_id: "52713294398",
            streamer: create_fail_streamer, out: @io
          )
        end
        assert("no rm after create error", create_fail_calls.size == 1)

        fail_calls = []
        fail_streamer = lambda do |argv|
          fail_calls << argv
          !argv.include?("build")
        end
        assert_error("build cleans up builder on failure") do
          FitPerformerPr.build_oci_archive(
            dest: dest, sdk: "cxx", dockerfile: "tools/fit_performer/Dockerfile.Release",
            repository: "couchbase/couchbase-cxx-client", pr_number: "1408",
            commit_sha: SHA, run_id: "52713294398", streamer: fail_streamer, out: @io
          )
        end
        assert("builder removed after build error", fail_calls.last[0..3] == %w[docker buildx rm --force])
      end
    end

    def test_prepare_workflow_run
      same_repo_head = sample_pr["head"].merge(
        "repo" => {"full_name" => "couchbase/couchbase-cxx-client", "owner" => {"login" => "couchbase"}},
      )
      shared_fork_head = sample_pr["head"].merge(
        "repo" => {"full_name" => "shared/couchbase-cxx-client", "owner" => {"login" => "shared"}},
      )

      cases = [
        ["member personal fork", {}, {"pr-number" => "1407\n"}, {}, false],
        ["empty pr-number", {}, {"pr-number" => ""}, {}, true],
        ["owner personal fork", {"author_association" => "OWNER"}, {"pr-number" => "1407\n"}, {}, false],
        [
          "same-repo PR",
          {"author_association" => "CONTRIBUTOR", "head" => same_repo_head},
          {"pr-number" => "1407\n"},
          {head_repo: "couchbase/couchbase-cxx-client", actor: "anyone", triggering_actor: "anyone"},
          false,
        ],
        ["non-personal fork", {"head" => shared_fork_head}, {"pr-number" => "1407\n"}, {head_repo: "shared/couchbase-cxx-client"}, true],
        ["collaborator fork", {"author_association" => "COLLABORATOR"}, {"pr-number" => "1407\n"}, {}, true],
        ["mismatched actor", {}, {"pr-number" => "1407\n"}, {actor: "other"}, true],
        ["mismatched triggering_actor", {}, {"pr-number" => "1407\n"}, {triggering_actor: "other"}, true],
        ["superseded SHA", {}, {"pr-number" => "1407\n"}, {head_sha: "f" * 40}, true],
        ["mismatched head repo", {}, {"pr-number" => "1407\n"}, {head_repo: "evil/couchbase-cxx-client"}, true],
        ["mismatched head branch", {}, {"pr-number" => "1407\n"}, {head_branch: "other-branch"}, true],
        ["empty head repo", {}, {"pr-number" => "1407\n"}, {head_repo: ""}, true],
        ["closed PR", {"state" => "closed"}, {"pr-number" => "1407\n"}, {}, true],
        ["malformed pr-number", {}, {"pr-number" => "abc\n"}, {}, true],
        ["invalid UTF-8 pr-number", {}, {"pr-number" => "\xFF\xFE".b}, {}, true],
      ]

      Dir.mktmpdir("fit-performer-pr-prepare") do |dir|
        cases.each_with_index do |(name, pr_overrides, meta_files, call_overrides, expect_skip), idx|
          meta_dir = File.join(dir, "case_#{idx}")
          Dir.mkdir(meta_dir)
          meta_files.each { |key, value| File.binwrite(File.join(meta_dir, key), value) }
          out_file = File.join(dir, "case_#{idx}.out")
          runner = lambda { |_, **_| [JSON.generate(sample_pr(pr_overrides)), "", true] }
          rc = FitPerformerPr.prepare_workflow_run(
            meta_dir: meta_dir, prefix: "CXXCBC", repository: "couchbase/couchbase-cxx-client",
            head_sha: SHA, head_repo: "avsej/couchbase-cxx-client",
            head_branch: "fix-branch", actor: "avsej", triggering_actor: "avsej",
            github_output: out_file, runner: runner, out: @io, **call_overrides
          )
          assert("prepare #{name}", rc.zero? && File.read(out_file).include?("skip=#{expect_skip}\n"))
        end

        symlink_dir = File.join(dir, "symlink")
        Dir.mkdir(symlink_dir)
        target = File.join(dir, "secret")
        File.write(target, "1407\n")
        File.symlink(target, File.join(symlink_dir, "pr-number"))
        sym_out = File.join(dir, "symlink.out")
        no_call = lambda { |_, **_| raise "should not invoke gh" }
        rc_sym = FitPerformerPr.prepare_workflow_run(
          meta_dir: symlink_dir, prefix: "CXXCBC", repository: "couchbase/couchbase-cxx-client",
          head_sha: SHA, head_repo: "avsej/couchbase-cxx-client", head_branch: "fix-branch",
          actor: "avsej", triggering_actor: "avsej", github_output: sym_out,
          runner: no_call, out: @io
        )
        assert("prepare ignores symlinks", rc_sym.zero? && File.read(sym_out).include?("skip=true\n"))
      end
    end

    def test_push_oci_archive
      Dir.mktmpdir("fit-performer-pr-push") do |dir|
        tar = File.join(dir, "image.tar")
        File.binwrite(tar, "oci-bytes")
        out_file = File.join(dir, "output")
        sum_file = File.join(dir, "summary")
        auth_modes = []
        auth_paths = []
        auth_creds = []
        calls = []

        runner = lambda do |argv, **_|
          calls << argv
          if argv[1] == "inspect"
            [JSON.generate({"config" => {"Labels" => {"org.opencontainers.image.revision" => SHA}}}), "", true]
          else
            auth_path = argv[argv.index("--authfile") + 1]
            auth_paths << auth_path
            auth_modes << (File.stat(auth_path).mode & 0o777)
            decoded = JSON.parse(File.read(auth_path)).dig("auths", "ghcr.io", "auth")
            auth_creds << decoded.unpack1("m0")
            if (idx = argv.index("--digestfile"))
              File.write(argv[idx + 1], "sha256:#{DIGEST_HEX}\n")
            end
            ["", "", true]
          end
        end

        rc = FitPerformerPr.push_oci_archive(
          tar_path: tar, owner: "Couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
          actor: "avsej", token: "secret-token", github_output: out_file, step_summary: sum_file,
          runner: runner, out: @io
        )
        pinned = "ghcr.io/couchbase/cxx-fit-performer@sha256:#{DIGEST_HEX}"
        assert("push exit 0 and 3 skopeo calls", rc.zero? && calls.size == 3)
        assert("push copies oci-archive to sha-<12>",
               calls[1].include?("oci-archive:#{tar}") &&
               calls[1].include?("docker://ghcr.io/couchbase/cxx-fit-performer:sha-#{SHA[0, 12]}"))
        assert("push applies ticket tag with --preserve-digests",
               calls[2].include?("--preserve-digests") &&
               calls[2].include?("docker://#{pinned}") &&
               calls[2].include?("docker://ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1408"))
        assert("push authfile mode 0600, credentials, and cleanup",
               auth_modes == [0o600, 0o600] && auth_creds == ["avsej:secret-token", "avsej:secret-token"] &&
               !File.exist?(auth_paths.first))
        out_text = File.read(out_file)
        assert("push outputs pinned-image and image",
               out_text.include?("pinned-image=#{pinned}\n") &&
               out_text.include?("image=ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1408\n"))
        assert("push summary", File.read(sum_file).include?(pinned))

        mismatch_runner = lambda do |_, **_|
          [JSON.generate({"config" => {"Labels" => {"org.opencontainers.image.revision" => "f" * 40}}}), "", true]
        end
        assert_error("push rejects mismatched OCI revision") do
          FitPerformerPr.push_oci_archive(
            tar_path: tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "tok", runner: mismatch_runner, out: @io
          )
        end

        bad_config_runner = lambda { |_, **_| ['{"config":"not-a-hash"}', "", true] }
        assert_error("push rejects non-hash OCI config") do
          FitPerformerPr.push_oci_archive(
            tar_path: tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "tok", runner: bad_config_runner, out: @io
          )
        end

        assert_error("push rejects colon in actor") do
          FitPerformerPr.push_oci_archive(
            tar_path: tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "bad:actor", token: "tok", runner: runner, out: @io
          )
        end

        assert_error("push rejects newline in token") do
          FitPerformerPr.push_oci_archive(
            tar_path: tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "bad\ntok", runner: runner, out: @io
          )
        end

        failed_auth_path = nil
        copy_fail_runner = lambda do |argv, **_|
          if argv[1] == "inspect"
            [JSON.generate({"config" => {"Labels" => {"org.opencontainers.image.revision" => SHA}}}), "", true]
          else
            failed_auth_path = argv[argv.index("--authfile") + 1]
            ["", "registry error", false]
          end
        end
        assert_error("push cleans authfile on skopeo failure") do
          FitPerformerPr.push_oci_archive(
            tar_path: tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "tok", runner: copy_fail_runner, out: @io
          )
        end
        assert("authfile deleted after skopeo error", failed_auth_path && !File.exist?(failed_auth_path))

        bad_digest_runner = lambda do |argv, **_|
          if argv[1] == "inspect"
            [JSON.generate({"config" => {"Labels" => {"org.opencontainers.image.revision" => SHA}}}), "", true]
          else
            if (idx = argv.index("--digestfile"))
              File.write(argv[idx + 1], "not-a-digest\n")
            end
            ["", "", true]
          end
        end
        assert_error("push rejects malformed digest") do
          FitPerformerPr.push_oci_archive(
            tar_path: tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "tok", runner: bad_digest_runner, out: @io
          )
        end

        assert_error("push rejects missing archive") do
          FitPerformerPr.push_oci_archive(
            tar_path: File.join(dir, "missing.tar"), owner: "couchbase", sdk: "cxx", commit_sha: SHA,
            tag: "CXXCBC-1408", actor: "avsej", token: "tok", runner: runner, out: @io
          )
        end

        assert_error("push rejects colon in archive path") do
          FitPerformerPr.push_oci_archive(
            tar_path: File.join(dir, "bad:name.tar"), owner: "couchbase", sdk: "cxx", commit_sha: SHA,
            tag: "CXXCBC-1408", actor: "avsej", token: "tok", runner: runner, out: @io
          )
        end

        empty_tar = File.join(dir, "empty.tar")
        File.binwrite(empty_tar, "")
        assert_error("push rejects empty archive") do
          FitPerformerPr.push_oci_archive(
            tar_path: empty_tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "tok", runner: runner, out: @io
          )
        end

        sym_tar = File.join(dir, "sym.tar")
        File.symlink(tar, sym_tar)
        assert_error("push rejects symlink archive") do
          FitPerformerPr.push_oci_archive(
            tar_path: sym_tar, owner: "couchbase", sdk: "cxx", commit_sha: SHA, tag: "CXXCBC-1408",
            actor: "avsej", token: "tok", runner: runner, out: @io
          )
        end
      end
    end

    def test_validation
      [
        ["non-ghcr image", "docker.io/foo/bar:CXXCBC-1", TAGGED_IMAGE],
        ["single-segment image", "ghcr.io/foo:CXXCBC-1", TAGGED_IMAGE],
        ["traversal image", "ghcr.io/a/../b:CXXCBC-1", TAGGED_IMAGE],
        ["leading-dot owner", ".bad", IMAGE_OWNER],
        ["dot repository", "../..", REPOSITORY],
        ["lowercase tag", "cxxcbc-123", TICKET_TAG],
        ["tag suffix", "CXXCBC-123-extra", TICKET_TAG],
        ["zero PR number", "0", PR_NUMBER],
        ["non-string PR number", 42, PR_NUMBER],
        ["nil PR number", nil, PR_NUMBER],
        ["invalid SHA", "not-a-sha", COMMIT_SHA],
        ["traversal Dockerfile", "../Dockerfile", DOCKERFILE],
      ].each do |label, val, pat|
        assert_error("reject #{label}") { FitPerformerPr.validate!(val, pat, label) }
      end
    end

    def test_comment_rendering
      body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234",
        commit_sha: SHA,
        repository: "couchbase/couchbase-cxx-client",
        fit_workflow: "fit-test.yml",
      )
      assert("comment marker", body.start_with?("#{MARKER}\n"))
      assert("comment short sha", body.include?("Published for `#{SHA[0, 12]}`:"))
      assert("comment full image", body.include?("\nghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234\n"))
      assert("comment performer", body.include?("fit run preset --performer cxx-fit-performer:CXXCBC-1234 <preset-name>"))
      expected_link = "[here](https://github.com/couchbase/couchbase-cxx-client/actions/workflows/fit-test.yml) " \
                      "with `performer_tag: CXXCBC-1234`."
      assert("comment workflow link", body.include?(expected_link))
      assert("comment retention note", body.include?("> [!NOTE]") && body.include?("7 days after the last push"))

      ruby_body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/ruby-fit-performer:RCBC-555",
        commit_sha: "fedcba9876543210",
        repository: "couchbase/couchbase-ruby-client",
        fit_workflow: "fit-tests.yml",
      )
      assert("ruby comment parameterized",
             ruby_body.include?("fit run preset --performer ruby-fit-performer:RCBC-555 <preset-name>") &&
             ruby_body.include?("/actions/workflows/fit-tests.yml"))

      php_body = FitPerformerPr.render_comment(
        image: "ghcr.io/couchbase/php-fit-performer:PCBC-88",
        commit_sha: "fedcba9876543210",
        repository: "couchbase/couchbase-php-client",
        fit_workflow: "fit-test.yml",
        fit_workflow_input: "performer_image",
      )
      assert("php comment custom workflow input", php_body.include?("with `performer_image: PCBC-88`."))
    end

    def test_comment_upsert
      common = {
        image: "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-1234",
        pr_number: "99",
        commit_sha: "0123456789abcdef",
        repository: "couchbase/couchbase-cxx-client",
        fit_workflow: "fit-test.yml",
        out: @io,
      }

      empty_calls = []
      empty_runner = lambda do |argv, **_|
        empty_calls << argv
        [argv.include?("--slurp") ? "[[]]" : "{}", "", true]
      end
      assert("upsert empty POST", FitPerformerPr.upsert_comment(**common, runner: empty_runner).zero? && empty_calls[1].include?("POST"))

      spoof_calls = []
      spoof_json = JSON.generate([[{"id" => 111, "user" => {"login" => "user"}, "body" => "#{MARKER}\nspoof"}]])
      spoof_runner = lambda do |argv, **_|
        spoof_calls << argv
        [argv.include?("--slurp") ? spoof_json : "{}", "", true]
      end
      assert("upsert ignores non-bot marker",
             FitPerformerPr.upsert_comment(**common, runner: spoof_runner).zero? && spoof_calls[1].include?("POST"))

      patch_calls = []
      pages = [
        [{"id" => 10, "user" => {"login" => DEFAULT_BOT_LOGIN}, "body" => "#{MARKER}\nolder"}],
        [{"id" => 777, "user" => {"login" => DEFAULT_BOT_LOGIN}, "body" => "#{MARKER}\nnewest"}],
      ]
      patch_runner = lambda do |argv, **_|
        patch_calls << argv
        [argv.include?("--slurp") ? JSON.generate(pages) : "{}", "", true]
      end
      rc_patch = FitPerformerPr.upsert_comment(**common, server_url: "https://ghe.example.com", runner: patch_runner)
      assert("upsert paginated PATCH picks newest",
             rc_patch.zero? && patch_calls[1].include?("PATCH") && patch_calls[1].include?("--hostname") &&
             patch_calls[1].include?("/repos/couchbase/couchbase-cxx-client/issues/comments/777"))

      bad_id_json = JSON.generate([[{"id" => 0, "user" => {"login" => DEFAULT_BOT_LOGIN}, "body" => "#{MARKER}\nbad"}]])
      bad_id_runner = lambda { |_, **_| [bad_id_json, "", true] }
      assert_error("upsert rejects non-positive comment id") do
        FitPerformerPr.upsert_comment(**common, runner: bad_id_runner)
      end

      obj_runner = lambda { |_, **_| ['{"message":"Not Found"}', "", true] }
      assert_error("upsert rejects JSON object") do
        FitPerformerPr.upsert_comment(**common, runner: obj_runner)
      end

      test_stub_gh_executable
    end

    def test_stub_gh_executable
      Dir.mktmpdir("fit-performer-pr-gh") do |dir|
        log_file = File.join(dir, "gh.log")
        gh_stub = File.join(dir, "gh")
        File.write(gh_stub, <<~SH)
          #!/bin/sh
          printf 'ARGS:%s\\n' "$*" >> "#{log_file}"
          case "$*" in
            *--slurp*)
              printf '%s\\n' '[[{"id":505,"user":{"login":"github-actions[bot]"},"body":"<!-- pr-fit-performer -->\\nold"}]]'
              ;;
            *)
              cat > "#{File.join(dir, 'payload.json')}"
              ;;
          esac
        SH
        File.chmod(0o755, gh_stub)

        old_path = ENV.fetch("PATH", "")
        begin
          ENV["PATH"] = "#{dir}#{File::PATH_SEPARATOR}#{old_path}"
          rc = FitPerformerPr.upsert_comment(
            image: "ghcr.io/couchbase/php-fit-performer:PCBC-88",
            pr_number: "12", commit_sha: "1234567890abcdef",
            repository: "couchbase/couchbase-php-client", fit_workflow: "fit-test.yml", out: @io
          )
          assert("stub gh PATCH",
                 rc.zero? && File.read(log_file).include?("PATCH /repos/couchbase/couchbase-php-client/issues/comments/505"))
          assert("stub gh payload", JSON.parse(File.read(File.join(dir, "payload.json")))["body"].include?("php-fit-performer:PCBC-88"))
        ensure
          ENV["PATH"] = old_path
        end
      end
    end

    def test_cli_and_errors
      assert("CLI resolve-tag",
             FitPerformerPr.run_resolve_tag(["--ticket-prefix", "CXXCBC", "--pr-title", "CXXCBC-7: ok"], env: {}, out: @io).zero?)

      Dir.mktmpdir("fit-performer-pr-cli") do |dir|
        File.write(File.join(dir, "pr-number"), "1407\n")
        pr_runner = lambda { |_, **_| [JSON.generate(sample_pr), "", true] }
        rc_prep = FitPerformerPr.run_prepare(
          [dir],
          env: {
            "TICKET_PREFIX" => "CXXCBC", "GITHUB_REPOSITORY" => "couchbase/couchbase-cxx-client",
            "HEAD_SHA" => SHA, "HEAD_REPO" => "avsej/couchbase-cxx-client",
            "HEAD_BRANCH" => "fix-branch", "RUN_ACTOR" => "avsej", "TRIGGERING_ACTOR" => "avsej"
          },
          runner: pr_runner, out: @io
        )
        assert("CLI prepare", rc_prep.zero?)

        tar = File.join(dir, "image.tar")
        ok_streamer = lambda { |_| true }
        rc_build = FitPerformerPr.run_build(
          [tar],
          env: {
            "SDK_NAME" => "cxx", "DOCKERFILE" => "tools/fit_performer/Dockerfile.Release",
            "GITHUB_REPOSITORY" => "couchbase/couchbase-cxx-client", "PR_NUMBER" => "1407",
            "COMMIT_SHA" => SHA, "GITHUB_RUN_ID" => "99"
          },
          streamer: ok_streamer, out: @io
        )
        assert("CLI build", rc_build.zero?)

        File.binwrite(tar, "oci-bytes")
        push_mock = lambda do |argv, **_|
          if argv[1] == "inspect"
            [JSON.generate({"config" => {"Labels" => {"org.opencontainers.image.revision" => SHA}}}), "", true]
          else
            if (idx = argv.index("--digestfile"))
              File.write(argv[idx + 1], "sha256:#{DIGEST_HEX}\n")
            end
            ["", "", true]
          end
        end
        rc_push = FitPerformerPr.run_push(
          [tar],
          env: {
            "GITHUB_REPOSITORY_OWNER" => "couchbase", "SDK_NAME" => "cxx",
            "COMMIT_SHA" => SHA, "TICKET_TAG" => "CXXCBC-1407",
            "GH_ACTOR" => "avsej", "GH_TOKEN" => "tok"
          },
          runner: push_mock, out: @io
        )
        assert("CLI push", rc_push.zero?)
      end

      comment_args = [
        "--image", "ghcr.io/couchbase/cxx-fit-performer:CXXCBC-7", "--pr-number", "3",
        "--commit-sha", "abcdef1", "--repository", "couchbase/couchbase-cxx-client", "--fit-workflow", "fit-test.yml"
      ]

      calls = []
      mock = lambda do |argv, **_|
        calls << argv
        [argv.include?("--slurp") ? "[[]]" : "{}", "", true]
      end
      rc_comment = FitPerformerPr.run_comment(comment_args.dup, env: {"GITHUB_SERVER_URL" => ""}, runner: mock, out: @io)
      assert("CLI comment empty GITHUB_SERVER_URL", rc_comment.zero? && calls.size == 2)

      open_calls = []
      user_marker = JSON.generate([[{"id" => 321, "user" => {"login" => "other"}, "body" => "#{MARKER}\nmanual"}]])
      open_mock = lambda do |argv, **_|
        open_calls << argv
        [argv.include?("--slurp") ? user_marker : "{}", "", true]
      end
      rc_open = FitPerformerPr.run_comment(comment_args.dup, env: {"BOT_LOGIN" => ""}, runner: open_mock, out: @io)
      assert("CLI comment BOT_LOGIN='' disables filter",
             rc_open.zero? && open_calls[1].include?("PATCH") &&
             open_calls[1].include?("/repos/couchbase/couchbase-cxx-client/issues/comments/321"))

      assert_error("missing capture binary raises Error") { CAPTURE_RUNNER.call(["definitely-nonexistent-binary-fit-pr-test"]) }
      assert_error("missing stream binary raises Error") { STREAM_RUNNER.call(["definitely-nonexistent-binary-fit-pr-test"]) }
    end
  end
end

exit FitPerformerPr.main(ARGV) if $PROGRAM_NAME == __FILE__
