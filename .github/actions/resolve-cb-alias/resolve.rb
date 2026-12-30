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

# Resolves a couchbaselabs/cb-alias product alias (<minor>-<channel>) to a
# concrete product version using curl and Ruby's built-in YAML library.
#
# Usage:
#   PRODUCT=couchbase-server SERVER_ALIAS=8.0-release ruby resolve.rb
#   ruby resolve.rb --self-test
#
# Environment overrides:
#   CB_ALIAS_URL                     Primary catalog URL (disables default fallback)
#   CB_ALIAS_FALLBACK_URL            Fallback catalog URL (empty disables fallback)
#   CB_ALIAS_MAX_ATTEMPTS            Primary attempt cap (default: 6)
#   CB_ALIAS_FALLBACK_MAX_ATTEMPTS   Fallback attempt cap (default: 3)
#   CB_ALIAS_CONNECT_TIMEOUT         Per-attempt curl connect timeout in seconds (default: 15)
#   CB_ALIAS_MAX_TIME                Per-attempt curl transfer timeout in seconds (default: 30)
#   CB_ALIAS_RETRY_MAX_TIME          Primary total retry budget in seconds (default: 120)
#   CB_ALIAS_FALLBACK_RETRY_MAX_TIME Fallback total retry budget in seconds (default: 45)
#   CB_ALIAS_BACKOFF_BASE            Initial exponential backoff delay in seconds (default: 1)
#   CB_ALIAS_MAX_BACKOFF             Maximum sleep between retries in seconds (default: 30)

require "open3"
require "time"
require "tmpdir"
require "yaml"

# Fetches products.yml with bounded retries and resolves a product alias to a concrete version.
module ResolveCbAlias
  DEFAULT_PRIMARY_URL = "https://raw.githubusercontent.com/couchbaselabs/cb-alias/master/products.yml"
  DEFAULT_FALLBACK_URL = "https://api.github.com/repos/couchbaselabs/cb-alias/contents/products.yml"
  GITHUB_API_PREFIX = "https://api.github.com/"

  class Error < StandardError; end
  class NonTransientError < Error; end
  class TransientError < Error; end

  # Runtime parameters loaded from environment variables.
  class Config
    NUMERIC_DEFAULTS = {
      max_attempts: ["CB_ALIAS_MAX_ATTEMPTS", 6],
      fallback_max_attempts: ["CB_ALIAS_FALLBACK_MAX_ATTEMPTS", 3],
      connect_timeout: ["CB_ALIAS_CONNECT_TIMEOUT", 15],
      max_time: ["CB_ALIAS_MAX_TIME", 30],
      retry_max_time: ["CB_ALIAS_RETRY_MAX_TIME", 120],
      fallback_retry_max_time: ["CB_ALIAS_FALLBACK_RETRY_MAX_TIME", 45],
      backoff_base: ["CB_ALIAS_BACKOFF_BASE", 1],
      max_backoff: ["CB_ALIAS_MAX_BACKOFF", 30],
    }.freeze

    attr_reader :product, :server_alias, :primary_url, :fallback_url, :max_attempts,
                :fallback_max_attempts, :connect_timeout, :max_time, :retry_max_time,
                :fallback_retry_max_time, :backoff_base, :max_backoff, :token,
                :github_output, :runner_temp

    def initialize(attrs)
      attrs.each { |key, value| instance_variable_set(:"@#{key}", value) }
    end

    def self.from_env(env = ENV)
      primary, fallback = resolve_urls(env)
      attrs = NUMERIC_DEFAULTS.transform_values { |(key, default)| parse_non_negative_int(env, key, default) }
      new(
        attrs.merge(
          product: env.fetch("PRODUCT", "couchbase-server").to_s,
          server_alias: env.fetch("SERVER_ALIAS", "").to_s,
          primary_url: primary,
          fallback_url: fallback,
          token: read_token(env),
          github_output: env["GITHUB_OUTPUT"].to_s,
          runner_temp: env["RUNNER_TEMP"].to_s
        )
      )
    end

    def self.resolve_urls(env)
      override = env["CB_ALIAS_URL"].to_s
      primary = override.empty? ? DEFAULT_PRIMARY_URL : override
      fallback =
        if env.key?("CB_ALIAS_FALLBACK_URL")
          env["CB_ALIAS_FALLBACK_URL"].to_s
        elsif !override.empty?
          ""
        else
          DEFAULT_FALLBACK_URL
        end
      [primary, fallback]
    end

    def self.read_token(env)
      token = env["GITHUB_TOKEN"].to_s
      token.empty? ? env["GH_TOKEN"].to_s : token
    end

    def self.parse_non_negative_int(env, key, default)
      raw = env[key]
      return default if raw.nil? || raw.empty?
      raise NonTransientError, "#{key} must be a non-negative integer, got '#{raw}'" unless raw.match?(/\A\d+\z/)

      raw.to_i
    end

    def split_alias
      raise NonTransientError, "Product name must not be empty" if product.empty?

      unless server_alias.include?("-")
        raise NonTransientError,
              "Alias '#{server_alias}' must be in the form <minor>-<channel> (e.g. 7.6-release)"
      end

      minor, _, channel = server_alias.rpartition("-")
      if minor.empty? || channel.empty?
        raise NonTransientError,
              "Alias '#{server_alias}' must have non-empty minor and channel components"
      end

      [minor, channel]
    end

    def temp_parent
      (!runner_temp.empty? && Dir.exist?(runner_temp)) ? runner_temp : nil
    end
  end

  # Parses HTTP headers dumped by curl -D, isolating the final response after redirects.
  module Headers
    module_function

    def parse_final(raw_headers)
      headers = {}
      raw_headers.each_line do |line|
        stripped = line.chomp
        if stripped.match?(/\AHTTP\/\S+/i)
          headers.clear
          next
        end
        name, value = stripped.split(":", 2)
        headers[name.strip.downcase] = value.strip if name && value
      end
      headers
    end

    def retry_after_seconds(headers, now: Time.now)
      raw = headers["retry-after"]
      return nil if raw.nil? || raw.empty?
      return raw.to_i if raw.match?(/\A\d+\z/)

      delta = (Time.httpdate(raw) - now).ceil
      delta.positive? ? delta : 0
    rescue ArgumentError
      nil
    end
  end

  # Computes jittered exponential backoff and validates Retry-After against remaining retry budget.
  module Backoff
    module_function

    # Returns the integer sleep duration in seconds, or nil when waiting cannot leave >= 1s for a retry.
    def compute(attempt, retry_after, remaining, backoff_base:, max_backoff:)
      max_sleep = remaining - 1.0
      return nil if max_sleep.negative?

      exp_delay = exponential(attempt, backoff_base: backoff_base, max_backoff: max_backoff)
      delay = retry_after ? [exp_delay, retry_after].max : exp_delay
      return nil if delay > max_sleep

      [delay, 0].max
    end

    def exponential(attempt, backoff_base:, max_backoff:)
      return 0 unless backoff_base.positive?

      base = [backoff_base * (1 << [attempt - 1, 10].min), max_backoff].min
      jitter = base / 2
      jitter.positive? ? [base + rand(jitter + 1), max_backoff].min : base
    end
  end

  # Parses products.yml payloads and looks up <product>.<minor>.<channel>.
  module Catalog
    module_function

    # Returns the concrete version string, or nil when the YAML is valid but the alias is absent.
    # Raises TransientError when the body is empty, non-UTF-8, malformed, or not a YAML mapping.
    def resolve_version(yaml_text, product, minor, channel)
      data = load_mapping(yaml_text)
      prod_map = lookup_key(data, product)
      minor_map = lookup_key(prod_map, minor)
      value = lookup_key(minor_map, channel)
      return nil unless value.is_a?(String) || value.is_a?(Numeric)

      value.to_s.delete_suffix("\r")
    end

    def load_mapping(yaml_text)
      raise TransientError, "HTTP 200 returned non-UTF-8 payload" if yaml_text && !yaml_text.valid_encoding?
      raise TransientError, "HTTP 200 returned empty payload" if yaml_text.nil? || yaml_text.strip.empty?

      data = YAML.safe_load(yaml_text)
      raise TransientError, "HTTP 200 returned non-mapping YAML (#{data.class})" unless data.is_a?(Hash)

      data
    rescue Psych::Exception => e
      raise TransientError, "HTTP 200 returned invalid YAML (#{e.message.lines.first.to_s.strip})"
    end

    def lookup_key(mapping, key)
      return nil unless mapping.is_a?(Hash)
      return mapping[key] if mapping.key?(key)

      _, value = mapping.find { |k, _| k.to_s == key }
      value
    end
  end

  # Invokes curl for a single HTTP request and parses the final response headers.
  module CurlClient
    CURL_WRITE_OUT = "%{http_code}" # rubocop:disable Style/FormatStringToken

    module_function

    def get(url, config, headers_path, body_path, is_github_api:, use_auth:, max_time: config.max_time)
      connect_timeout = config.connect_timeout.positive? ? [config.connect_timeout, max_time].min : max_time
      args = [
        "-sS", "-L",
        "--connect-timeout", connect_timeout.to_s,
        "--max-time", max_time.to_s,
        "-D", headers_path,
        "-o", body_path,
        "-w", CURL_WRITE_OUT
      ]
      args += github_api_headers(config.token, use_auth) if is_github_api
      args << url
      Open3.capture3("curl", *args)
    rescue Errno::ENOENT
      raise NonTransientError, "curl is required to fetch products.yml"
    end

    def github_api_headers(token, use_auth)
      headers = [
        "-H", "Accept: application/vnd.github.raw+json",
        "-H", "X-GitHub-Api-Version: 2022-11-28"
      ]
      headers += ["-H", "Authorization: Bearer #{token}"] if use_auth
      headers
    end

    def read_headers(headers_path)
      return {} unless File.exist?(headers_path)

      Headers.parse_final(File.binread(headers_path).encode(Encoding::UTF_8, Encoding::ISO_8859_1))
    end

    def format_error(status, stderr)
      detail = stderr.tr("\r\n", "  ").strip
      detail.empty? ? "curl exit #{status.exitstatus}" : "curl exit #{status.exitstatus} (#{detail})"
    end
  end

  # Executes bounded curl fetches against one endpoint with retry classification and backoff.
  class Fetcher
    RETRYABLE_HTTP_CODES = ["408", "429"].freeze
    AUTH_RETRY_CODES = ["401", "403"].freeze

    def initialize(config, minor, channel, err_io:)
      @config = config
      @minor = minor
      @channel = channel
      @err_io = err_io
    end

    def fetch(url, max_attempts:, budget:)
      raise NonTransientError, "max_attempts must be at least 1" if max_attempts < 1

      is_github_api = url.start_with?(GITHUB_API_PREFIX)
      use_auth = is_github_api && !@config.token.empty?

      Dir.mktmpdir("cb-alias-", @config.temp_parent) do |dir|
        run_attempts(url, dir, max_attempts: max_attempts, budget: budget, is_github_api: is_github_api, use_auth: use_auth)
      end
    end

    private

    def run_attempts(url, dir, max_attempts:, budget:, is_github_api:, use_auth:)
      headers_path = File.join(dir, "headers")
      body_path = File.join(dir, "products.yml")
      start = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      deadline = budget.positive? ? start + budget : nil
      attempt = 1

      while attempt <= max_attempts
        attempt_timeout = bounded_timeout(url, attempt, max_attempts, start, deadline)
        outcome, value, retry_after = single_attempt(
          url, headers_path, body_path, is_github_api: is_github_api, use_auth: use_auth, max_time: attempt_timeout
        )
        return value if outcome == :ok

        if outcome == :retry_without_auth
          use_auth = false
          next
        end

        pause_before_retry(url, attempt, max_attempts, start, deadline, value, retry_after)
        attempt += 1
      end
    end

    def bounded_timeout(url, attempt, max_attempts, start, deadline)
      return @config.max_time if deadline.nil?

      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      remaining = deadline - now
      if remaining < 1.0
        raise TransientError, "Retry budget exhausted before attempt #{attempt}/#{max_attempts} for #{url} (#{(now - start).round(1)}s)"
      end

      @config.max_time.positive? ? [@config.max_time, remaining.floor].min : remaining.floor
    end

    def single_attempt(url, headers_path, body_path, is_github_api:, use_auth:, max_time:)
      File.write(headers_path, "")
      File.write(body_path, "")

      stdout, stderr, status = CurlClient.get(
        url, @config, headers_path, body_path, is_github_api: is_github_api, use_auth: use_auth, max_time: max_time
      )
      return [:transient, CurlClient.format_error(status, stderr), nil] unless status.success?

      headers = CurlClient.read_headers(headers_path)
      classify_http_response(url, stdout.strip, headers, body_path, is_github_api: is_github_api, use_auth: use_auth)
    end

    def classify_http_response(url, http_code, headers, body_path, is_github_api:, use_auth:)
      return parse_body_response(body_path) if http_code == "200"

      if rate_limited?(http_code, headers, is_github_api)
        return [:transient, "HTTP 403 (rate limited)", Headers.retry_after_seconds(headers)]
      end
      return drop_auth_and_retry(http_code) if retry_without_auth?(http_code, is_github_api, use_auth)
      return [:transient, "HTTP #{http_code}", Headers.retry_after_seconds(headers)] if retryable_http?(http_code)

      raise NonTransientError, "Failed to fetch #{url}: HTTP #{http_code}"
    end

    def drop_auth_and_retry(http_code)
      @err_io.puts "GitHub API returned HTTP #{http_code} with token; retrying unauthenticated"
      [:retry_without_auth, nil, nil]
    end

    def parse_body_response(body_path)
      body = File.exist?(body_path) ? File.binread(body_path).force_encoding(Encoding::UTF_8) : ""
      [:ok, Catalog.resolve_version(body, @config.product, @minor, @channel), nil]
    rescue TransientError => e
      [:transient, e.message, nil]
    end

    def pause_before_retry(url, attempt, max_attempts, start, deadline, reason, retry_after)
      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      elapsed = now - start
      remaining = deadline ? deadline - now : Float::INFINITY
      delay = compute_retry_delay(attempt, max_attempts, remaining, retry_after)
      if delay.nil?
        raise TransientError,
              "Failed to fetch #{url} after #{attempt}/#{max_attempts} attempts (#{elapsed.round(1)}s): #{reason}"
      end

      @err_io.puts "Attempt #{attempt}/#{max_attempts} for #{url} failed (#{reason}); retrying in #{delay}s"
      sleep(delay) if delay.positive?
    end

    def compute_retry_delay(attempt, max_attempts, remaining, retry_after)
      return nil if attempt >= max_attempts || remaining < 1.0

      Backoff.compute(attempt, retry_after, remaining, backoff_base: @config.backoff_base, max_backoff: @config.max_backoff)
    end

    def retry_without_auth?(code, is_github_api, use_auth)
      is_github_api && use_auth && AUTH_RETRY_CODES.include?(code)
    end

    def retryable_http?(code)
      RETRYABLE_HTTP_CODES.include?(code) || code.match?(/\A5\d\d\z/)
    end

    def rate_limited?(code, headers, is_github_api)
      is_github_api && code == "403" && (headers["x-ratelimit-remaining"] == "0" || !Headers.retry_after_seconds(headers).nil?)
    end
  end

  module_function

  def resolve(config, out_io: $stdout, err_io: $stderr)
    minor, channel = config.split_alias
    fetcher = Fetcher.new(config, minor, channel, err_io: err_io)
    version = fetch_with_fallback(fetcher, config, err_io)
    validate_version!(version, config, minor, channel)
    emit_result(version, config, out_io)
    version
  end

  def fetch_with_fallback(fetcher, config, err_io)
    fetcher.fetch(config.primary_url, max_attempts: config.max_attempts, budget: config.retry_max_time)
  rescue TransientError => e
    raise if config.fallback_url.empty?

    err_io.puts e.message
    err_io.puts "Primary endpoint failed; trying fallback #{config.fallback_url}"
    fetcher.fetch(config.fallback_url, max_attempts: config.fallback_max_attempts, budget: config.fallback_retry_max_time)
  end

  def validate_version!(version, config, minor, channel)
    if version.nil? || version.empty? || version == "null"
      raise NonTransientError,
            "Could not resolve alias '#{config.server_alias}' for product '#{config.product}' " \
            "(minor=#{minor}, channel=#{channel})"
    end

    return unless version.include?("\n") || version.include?("\r")

    raise NonTransientError, "Resolved version for '#{config.server_alias}' contains invalid line breaks"
  end

  def emit_result(version, config, out_io)
    out_io.puts "Resolved #{config.product} #{config.server_alias} to #{version}"
    return if config.github_output.empty?

    File.open(config.github_output, "a") { |f| f.puts("version=#{version}") }
  end

  # Minimal stdlib TCPServer HTTP fixture used by --self-test.
  class MockServer
    attr_reader :counts

    def initialize(scenarios, default_body:)
      require "socket"
      @scenarios = scenarios
      @default_body = default_body
      @counts = Hash.new(0)
      @mutex = Mutex.new
      @server = TCPServer.new("127.0.0.1", 0)
      @running = true
      @thread = Thread.new { accept_loop }
    end

    def base_url
      "http://127.0.0.1:#{@server.addr[1]}"
    end

    def close
      @running = false
      @server.close
      @thread.join(2)
    end

    private

    def accept_loop
      while @running
        client = accept_client
        break if client.nil?

        Thread.new(client) { |sock| handle_client(sock) }
      end
    end

    def accept_client
      @server.accept
    rescue IOError, Errno::EBADF
      nil
    end

    def handle_client(sock)
      path = read_request_path(sock)
      return if path.nil?

      action, payload = next_action(path)
      respond(sock, action, payload)
    rescue IOError, Errno::EPIPE, Errno::ECONNRESET
      nil
    ensure
      sock.close unless sock.closed?
    end

    def read_request_path(sock)
      req_line = sock.gets
      return nil if req_line.nil?

      while (hdr = sock.gets)
        break if ["\r\n", "\n"].include?(hdr)
      end
      req_line.split[1].to_s
    end

    def next_action(path)
      n = @mutex.synchronize { @counts[path] += 1 }
      seq = @scenarios.fetch(path, [[:ok, @default_body]])
      seq[[n - 1, seq.length - 1].min]
    end

    def respond(sock, action, payload)
      case action
      when :reset
        sock.close
      when :slow
        sleep(payload)
        write_http(sock, 200, {}, @default_body)
      when :status
        write_http(sock, *payload)
      when :ok
        write_http(sock, 200, {}, payload)
      end
    end

    def write_http(sock, code, hdrs, body)
      bytes = body.to_s.b
      lines = ["HTTP/1.1 #{code} Test", "Content-Length: #{bytes.bytesize}", "Connection: close"]
      hdrs.each { |k, v| lines << "#{k}: #{v}" }
      sock.write("#{lines.join("\r\n")}\r\n\r\n")
      sock.write(bytes)
    end
  end

  # Fixture catalog and fault-injection sequences for --self-test.
  module SelfTestFixtures
    VALID_YAML = <<~YAML
      ---
      couchbase-server:
        '8.0':
          release: '8.0.4' # latest
          stable: '8.0.5-6800'
        8.1:
          release: 8.1.2
      couchbase-operator:
        '2.0':
          release: '2.0.1'
    YAML

    SCENARIOS = {
      "/flaky503" => [
        [:status, [503, {}, "Service Unavailable"]],
        [:status, [503, {}, "Service Unavailable"]],
        [:ok, VALID_YAML],
      ],
      "/flaky503_unbounded" => [
        [:status, [503, {}, "Service Unavailable"]],
        [:ok, VALID_YAML],
      ],
      "/multi5xx" => [
        [:status, [500, {}, "err"]],
        [:status, [502, {}, "err"]],
        [:status, [504, {}, "err"]],
        [:status, [429, {"Retry-After" => "1"}, "slow down"]],
        [:ok, VALID_YAML],
      ],
      "/corrupt200" => [
        [:ok, ""],
        [:ok, "<html><body>503 Backend Fetch Failed</body></html>"],
        [:ok, "\xFF\xFE\x00\x01".b],
        [:ok, "::::\n  - [unclosed"],
        [:ok, VALID_YAML],
      ],
      "/neterr" => [
        [:reset, nil],
        [:slow, 2.5],
        [:ok, VALID_YAML],
      ],
      "/redir" => [
        [:status, [302, {"Retry-After" => "60", "Location" => "/redir_target"}, ""]],
      ],
      "/redir_target" => [
        [:status, [503, {}, "busy"]],
        [:ok, VALID_YAML],
      ],
      "/dead503" => [[:status, [503, {}, "down"]]],
      "/throttle60" => [[:status, [429, {"Retry-After" => "60"}, "throttled"]]],
      "/always_slow" => [[:slow, 5.0]],
      "/fallback" => [[:ok, VALID_YAML]],
      "/missing404" => [[:status, [404, {}, "Not Found"]]],
      "/shouldnotcall" => [[:ok, VALID_YAML]],
      "/valid" => [[:ok, VALID_YAML]],
      "/always503" => [[:status, [503, {}, "down"]]],
    }.freeze
  end

  # Built-in fault-injection suite invoked via `ruby resolve.rb --self-test`.
  module SelfTest
    module_function

    def assert_eq(actual, expected, msg)
      raise "FAIL (#{msg}): expected #{expected.inspect}, got #{actual.inspect}" unless actual == expected
    end

    def assert_true(cond, msg)
      raise "FAIL (#{msg})" unless cond
    end

    def run_case(env_extra)
      require "stringio"
      Dir.mktmpdir("cb-alias-test-") do |dir|
        gh_out = File.join(dir, "gh_out")
        runner_tmp = File.join(dir, "tmp")
        Dir.mkdir(runner_tmp)

        env = {
          "GITHUB_OUTPUT" => gh_out, "RUNNER_TEMP" => runner_tmp, "CB_ALIAS_BACKOFF_BASE" => "0",
          "CB_ALIAS_CONNECT_TIMEOUT" => "2", "CB_ALIAS_MAX_TIME" => "2", "CB_ALIAS_RETRY_MAX_TIME" => "30"
        }.merge(env_extra)
        version, error = execute_case(env)
        assert_eq(Dir.children(runner_tmp), [], "temp dir leaked files")
        [version, error, File.exist?(gh_out) ? File.read(gh_out) : ""]
      end
    end

    def execute_case(env)
      [ResolveCbAlias.resolve(Config.from_env(env), out_io: StringIO.new, err_io: StringIO.new), nil]
    rescue ResolveCbAlias::Error => e
      [nil, e]
    end

    def run_all
      server = MockServer.new(SelfTestFixtures::SCENARIOS, default_body: SelfTestFixtures::VALID_YAML)
      begin
        verify_transient_recovery(server.base_url, server.counts)
        verify_fallback_and_redirects(server.base_url, server.counts)
        verify_http_404_and_unknown_alias(server.base_url, server.counts)
        verify_malformed_and_exhausted(server.base_url, server.counts)
        SelfTestBudget.verify(server.base_url, server.counts)
      ensure
        server.close
      end
      puts "resolve.rb --self-test: OK"
    end

    def verify_transient_recovery(base, counts)
      ver, err, gho = run_case("SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/flaky503")
      assert_eq([err, ver, gho, counts["/flaky503"]], [nil, "8.0.4", "version=8.0.4\n", 3], "flaky503")

      t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      ver, err, gho = run_case("SERVER_ALIAS" => "8.0-stable", "CB_ALIAS_URL" => "#{base}/multi5xx")
      dt = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      assert_eq([err, ver, gho, counts["/multi5xx"]], [nil, "8.0.5-6800", "version=8.0.5-6800\n", 5], "multi5xx")
      assert_true(dt >= 0.9, "Retry-After honored (#{dt.round(2)}s)")

      ver, err, _gho = run_case("SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/corrupt200")
      assert_eq([err, ver, counts["/corrupt200"]], [nil, "8.0.4", 5], "corrupt200")

      ver, err, gho = run_case("SERVER_ALIAS" => "8.1-release", "CB_ALIAS_URL" => "#{base}/neterr", "CB_ALIAS_MAX_TIME" => "1")
      assert_eq([err, ver, gho, counts["/neterr"]], [nil, "8.1.2", "version=8.1.2\n", 3], "neterr")
    end

    def verify_fallback_and_redirects(base, counts)
      t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      ver, err, _gho = run_case("SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/redir")
      dt = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      assert_eq([err, ver], [nil, "8.0.4"], "redir")
      assert_true(dt < 5.0, "redirect Retry-After ignored (#{dt.round(2)}s)")

      ver, err, gho = run_case(
        "PRODUCT" => "couchbase-operator",
        "SERVER_ALIAS" => "2.0-release",
        "CB_ALIAS_URL" => "#{base}/dead503",
        "CB_ALIAS_FALLBACK_URL" => "#{base}/fallback",
        "CB_ALIAS_MAX_ATTEMPTS" => "3"
      )
      assert_eq([err, ver, gho, counts["/dead503"], counts["/fallback"]], [nil, "2.0.1", "version=2.0.1\n", 3, 1], "fallback")
    end

    def verify_http_404_and_unknown_alias(base, counts)
      _ver, err, gho = run_case(
        "SERVER_ALIAS" => "8.0-release",
        "CB_ALIAS_URL" => "#{base}/missing404",
        "CB_ALIAS_FALLBACK_URL" => "#{base}/shouldnotcall"
      )
      assert_true(err.is_a?(NonTransientError) && err.message.include?("HTTP 404"), "404 error")
      assert_eq([counts["/missing404"], counts["/shouldnotcall"], gho], [1, 0, ""], "404 no retry or fallback")

      _ver, err, _gho = run_case("SERVER_ALIAS" => "9.9-release", "CB_ALIAS_URL" => "#{base}/valid")
      expected_msg = "Could not resolve alias '9.9-release' for product 'couchbase-server' (minor=9.9, channel=release)"
      assert_true(err.is_a?(NonTransientError) && err.message.include?(expected_msg), "unknown alias error")
      assert_eq(counts["/valid"], 1, "unknown alias single fetch")
    end

    def verify_malformed_and_exhausted(base, counts)
      ["", "8.0", "-release", "8.0-"].each do |bad|
        _ver, err, _gho = run_case("SERVER_ALIAS" => bad, "CB_ALIAS_URL" => "#{base}/valid")
        assert_true(err.is_a?(NonTransientError), "malformed '#{bad}'")
      end
      assert_eq(counts["/valid"], 1, "malformed alias makes no HTTP request")

      _ver, err, _gho = run_case("SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/always503", "CB_ALIAS_MAX_ATTEMPTS" => "3")
      assert_true(err.is_a?(TransientError) && err.message.include?("3/3") && err.message.include?("HTTP 503"), "always503")
      assert_eq(counts["/always503"], 3, "always503 attempts")
    end
  end

  # Retry-budget, Retry-After, and GitHub secondary rate-limit assertions for --self-test.
  module SelfTestBudget
    module_function

    def verify(base, counts)
      verify_backoff_rules
      verify_live_budget(base, counts)
      verify_github_secondary_rate_limit
    end

    def verify_backoff_rules
      now = Time.utc(2026, 12, 25, 12, 0, 0)
      SelfTest.assert_eq(Headers.retry_after_seconds({"retry-after" => "Fri, 25 Dec 2026 12:00:07 GMT"}, now: now), 7, "HTTP-date")
      SelfTest.assert_eq(Backoff.compute(1, 60, 120.0, backoff_base: 1, max_backoff: 30), 60, "Retry-After > max_backoff")
      SelfTest.assert_eq(Backoff.compute(1, 60, 45.0, backoff_base: 1, max_backoff: 30), nil, "Retry-After > budget")
      SelfTest.assert_eq(Backoff.compute(1, 60, Float::INFINITY, backoff_base: 1, max_backoff: 30), 60, "unbounded budget")
      SelfTest.assert_eq(Backoff.compute(1, nil, 120.0, backoff_base: 60, max_backoff: 30), 30, "exp capped at max_backoff")
    end

    def verify_live_budget(base, counts)
      t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      ver, err, _gho = SelfTest.run_case(
        "SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/throttle60",
        "CB_ALIAS_FALLBACK_URL" => "#{base}/fallback", "CB_ALIAS_RETRY_MAX_TIME" => "5"
      )
      dt = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      SelfTest.assert_eq([err, ver, counts["/throttle60"]], [nil, "8.0.4", 1], "throttle60 immediate failover")
      SelfTest.assert_true(dt < 3.0, "throttle60 did not sleep early (#{dt.round(2)}s)")

      t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      _ver, err, _gho = SelfTest.run_case(
        "SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/always_slow",
        "CB_ALIAS_MAX_TIME" => "3", "CB_ALIAS_RETRY_MAX_TIME" => "4", "CB_ALIAS_MAX_ATTEMPTS" => "4"
      )
      dt = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
      SelfTest.assert_true(err.is_a?(TransientError) && dt < 5.5, "budget caps curl --max-time (#{dt.round(2)}s)")

      ver, err, _gho = SelfTest.run_case(
        "SERVER_ALIAS" => "8.0-release", "CB_ALIAS_URL" => "#{base}/flaky503_unbounded", "CB_ALIAS_RETRY_MAX_TIME" => "0"
      )
      SelfTest.assert_eq([err, ver, counts["/flaky503_unbounded"]], [nil, "8.0.4", 2], "zero budget keeps attempt cap")
    end

    def verify_github_secondary_rate_limit
      fetcher = Fetcher.new(Config.from_env({"SERVER_ALIAS" => "8.0-release"}), "8.0", "release", err_io: StringIO.new)
      sec_headers = {"x-ratelimit-remaining" => "50", "retry-after" => "10"}
      [true, false].each do |auth|
        res = fetcher.send(:classify_http_response, DEFAULT_FALLBACK_URL, "403", sec_headers, "", is_github_api: true, use_auth: auth)
        SelfTest.assert_eq(res, [:transient, "HTTP 403 (rate limited)", 10], "secondary 403 rate limit auth=#{auth}")
      end
      res = fetcher.send(:classify_http_response, DEFAULT_FALLBACK_URL, "403", {"x-ratelimit-remaining" => "50"}, "",
                         is_github_api: true, use_auth: true)
      SelfTest.assert_eq(res, [:retry_without_auth, nil, nil], "non-rate-limit 403 drops auth")
    end
  end
end

if $PROGRAM_NAME == __FILE__
  if ARGV == ["--self-test"]
    ResolveCbAlias::SelfTest.run_all
  else
    begin
      ResolveCbAlias.resolve(ResolveCbAlias::Config.from_env(ENV))
    rescue ResolveCbAlias::Error => e
      warn e.message
      exit 1
    end
  end
end
