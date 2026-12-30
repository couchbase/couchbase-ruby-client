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

# Downloads and verifies a pinned ccache release binary for Linux (x86_64 or
# aarch64 musl-static) or macOS (universal arm64/x86_64), installs ccache, and
# appends its directory to GITHUB_PATH.
#
#   bin/install-ccache.rb [--dest-dir DIR] [--target TARGET]
#   bin/install-ccache.rb --self-test

require "digest"
require "fileutils"
require "net/http"
require "open3"
require "optparse"
require "rbconfig"
require "stringio"
require "tmpdir"
require "uri"

class InstallCcache
  class Error < StandardError; end

  VERSION = "4.14.4"
  # Official SHA256 digests from the ccache/ccache v4.14.4 GitHub release.
  CHECKSUMS = {
    "darwin" => "de1429cbcd37d761c5b01153aa99f6f7df7b9a6796d0bd6661bea72782954c72",
    "linux-x86_64-musl-static" => "0bc8e7d2f7f23a9c31d824955d51e6b61eb4ffbe32ae2615696769d87c3a07a2",
    "linux-aarch64-musl-static" => "9d0232495e07dc10ba498b33a3650db339b8970ed022f254af6d8270250be490",
  }.freeze

  MAX_ATTEMPTS = 5
  MAX_REDIRECTS = 5

  class << self
    def presence(value)
      return nil unless value.is_a?(String)

      stripped = value.strip
      stripped.empty? ? nil : stripped
    end

    def detect_target(host_os: RbConfig::CONFIG["host_os"], host_cpu: RbConfig::CONFIG["host_cpu"])
      os = presence(host_os) or raise Error, "cannot detect host OS"
      cpu = presence(host_cpu) or raise Error, "cannot detect host CPU"
      lower_os = os.downcase
      lower_cpu = cpu.downcase

      return "darwin" if lower_os.include?("darwin")

      if lower_os.include?("linux")
        return "linux-aarch64-musl-static" if lower_cpu.match?(/aarch64|arm64/)
        return "linux-x86_64-musl-static" if lower_cpu.match?(/x86_64|amd64/)
      end

      raise Error, "unsupported platform for ccache binary: #{os}/#{cpu}"
    end

    def archive_basename(target, version: VERSION)
      "ccache-#{version}-#{target}"
    end

    def download_uri(target, version: VERSION)
      URI.parse("https://github.com/ccache/ccache/releases/download/v#{version}/#{archive_basename(target, version: version)}.tar.gz")
    end

    def verify_sha256!(file_path, expected_hex)
      actual = Digest::SHA256.file(file_path).hexdigest
      raise Error, "SHA256 mismatch for #{file_path}: expected #{expected_hex}, got #{actual}" unless actual.casecmp?(expected_hex)

      actual
    end

    def fetch_with_redirects(uri, dest_path, limit: MAX_REDIRECTS)
      raise Error, "too many HTTP redirects for #{uri}" if limit <= 0
      raise Error, "refusing non-HTTPS download URL: #{uri}" unless uri.is_a?(URI::HTTPS)

      Net::HTTP.start(uri.host, uri.port, use_ssl: true, open_timeout: 30, read_timeout: 120) do |http|
        request = Net::HTTP::Get.new(uri)
        request["User-Agent"] = "couchbase-ruby-client-ci"
        http.request(request) do |response|
          case response
          when Net::HTTPRedirection
            location = presence(response["location"]) or raise Error, "redirect without Location header from #{uri}"
            return fetch_with_redirects(URI.join(uri, location), dest_path, limit: limit - 1)
          when Net::HTTPSuccess
            File.open(dest_path, "wb") do |file|
              response.read_body { |chunk| file.write(chunk) }
            end
          else
            raise Error, "HTTP #{response.code} downloading #{uri}"
          end
        end
      end
    end

    def download_with_retries(uri, dest_path, attempts: MAX_ATTEMPTS, sleep_base: 3)
      last_error = nil
      attempts.times do |attempt|
        fetch_with_redirects(uri, dest_path)
        return dest_path
      rescue StandardError => e
        last_error = e
        warn "download attempt #{attempt + 1}/#{attempts} failed: #{e.message}"
        sleep(sleep_base * (attempt + 1)) if attempt + 1 < attempts
      end
      raise Error, "failed to download #{uri} after #{attempts} attempts: #{last_error}"
    end

    def extract_binary(archive_path, member_path, dest_file)
      FileUtils.mkdir_p(File.dirname(dest_file))
      Dir.mktmpdir("ccache-extract-") do |tmp|
        _, stderr, status = Open3.capture3("tar", "-xzf", "-", member_path, chdir: tmp, stdin_data: File.binread(archive_path))
        unless status.success?
          detail = presence(stderr) || "exit #{status.exitstatus}"
          raise Error, "tar failed extracting #{member_path} from #{archive_path}: #{detail}"
        end

        extracted = File.join(tmp, member_path)
        stat = File.lstat(extracted)
        raise Error, "extracted binary missing or empty: #{extracted}" unless stat.file? && !stat.zero?

        FileUtils.cp(extracted, dest_file)
        File.chmod(0o755, dest_file)
      end
    rescue Errno::ENOENT
      raise Error, "extracted binary missing: #{member_path}"
    end

    def append_github_path(github_path, dir)
      path_file = presence(github_path)
      return unless path_file

      File.open(path_file, "ab") { |file| file.write("#{dir}\n") }
    end

    def install!(dest_dir:, target: nil, version: VERSION, github_path: ENV.fetch("GITHUB_PATH", nil), out: $stdout)
      resolved_target = presence(target) || detect_target
      expected_sha = CHECKSUMS[resolved_target]
      raise Error, "no pinned SHA256 for target #{resolved_target.inspect}" if expected_sha.nil?

      expanded_dir = File.expand_path(dest_dir)
      dest_bin = File.join(expanded_dir, "ccache")
      uri = download_uri(resolved_target, version: version)
      member = "#{archive_basename(resolved_target, version: version)}/ccache"

      Dir.mktmpdir("ccache-download-") do |tmp|
        archive = File.join(tmp, "#{archive_basename(resolved_target, version: version)}.tar.gz")
        out.puts("Downloading #{uri}")
        download_with_retries(uri, archive)
        verify_sha256!(archive, expected_sha)
        extract_binary(archive, member, dest_bin)
      end

      append_github_path(github_path, expanded_dir)
      out.puts("Installed ccache #{version} (#{resolved_target}) at #{dest_bin}")
      dest_bin
    end

    def main(argv, env: ENV, out: $stdout)
      return SelfTest.new.run if argv == ["--self-test"]

      home = presence(env.fetch("HOME", nil)) || "."
      options = {
        dest_dir: File.join(home, ".local", "bin"),
        target: nil,
      }

      OptionParser.new do |parser|
        parser.banner = "usage: bin/install-ccache.rb [--dest-dir DIR] [--target TARGET] | --self-test"
        parser.on("--dest-dir DIR", "Directory to install ccache into") { |dir| options[:dest_dir] = dir }
        parser.on("--target TARGET", "Release target name") { |target| options[:target] = target }
      end.parse!(argv)
      raise Error, "unexpected arguments: #{argv.join(' ')}" unless argv.empty?

      install!(dest_dir: options[:dest_dir], target: options[:target], github_path: env.fetch("GITHUB_PATH", nil), out: out)
      0
    rescue OptionParser::ParseError, Error => e
      warn e.message
      1
    end
  end

  class SelfTest
    def initialize
      @failures = []
    end

    def run
      test_target_detection
      test_download_uri
      test_checksum_and_extraction
      test_https_guard
      test_github_path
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

    def test_target_detection
      assert("darwin arm64", InstallCcache.detect_target(host_os: "darwin24", host_cpu: "arm64") == "darwin")
      assert("darwin x86_64", InstallCcache.detect_target(host_os: "darwin23", host_cpu: "x86_64") == "darwin")
      assert("linux x86_64", InstallCcache.detect_target(host_os: "linux-gnu", host_cpu: "x86_64") == "linux-x86_64-musl-static")
      assert("linux aarch64", InstallCcache.detect_target(host_os: "linux-gnu", host_cpu: "aarch64") == "linux-aarch64-musl-static")
      assert_error("unsupported os") { InstallCcache.detect_target(host_os: "freebsd", host_cpu: "x86_64") }
      assert_error("unsupported cpu") { InstallCcache.detect_target(host_os: "linux-gnu", host_cpu: "mips") }
      assert_error("nil os") { InstallCcache.detect_target(host_os: nil, host_cpu: "x86_64") }
    end

    def test_download_uri
      uri = InstallCcache.download_uri("darwin")
      assert("https scheme", uri.is_a?(URI::HTTPS))
      assert("release path", uri.path == "/ccache/ccache/releases/download/v#{VERSION}/ccache-#{VERSION}-darwin.tar.gz")
    end

    def test_checksum_and_extraction
      Dir.mktmpdir("install-ccache-test-") do |tmp|
        sample = File.join(tmp, "sample.bin")
        File.binwrite(sample, "ccache-fixture")
        good_sha = Digest::SHA256.hexdigest("ccache-fixture")
        assert("accepts matching SHA256", InstallCcache.verify_sha256!(sample, good_sha) == good_sha)
        assert_error("rejects mismatched SHA256") { InstallCcache.verify_sha256!(sample, "0" * 64) }

        pkg_dir = File.join(tmp, "pkg")
        member = "ccache-test/ccache"
        FileUtils.mkdir_p(File.join(pkg_dir, "ccache-test"))
        payload = (0..255).to_a.pack("C*") * 64
        File.binwrite(File.join(pkg_dir, member), payload)
        tarball = File.join(tmp, "ccache-test.tar.gz")
        statuses = Open3.pipeline(["tar", "-czf", "-", member], chdir: pkg_dir, out: [tarball, "wb"])
        assert("created fixture tarball", statuses.all?(&:success?))

        dest_bin = File.join(tmp, "out", "ccache")
        InstallCcache.extract_binary(tarball, member, dest_bin)
        assert("extracted binary matches", File.binread(dest_bin) == payload && File.executable?(dest_bin))
        assert_error("missing member raises") { InstallCcache.extract_binary(tarball, "ccache-test/missing", dest_bin) }
      end
    end

    def test_https_guard
      assert_error("rejects non-HTTPS URI") { InstallCcache.fetch_with_redirects(URI.parse("http://example.com/a.tar.gz"), "/tmp/x") }
    end

    def test_github_path
      Dir.mktmpdir("install-ccache-path-") do |tmp|
        path_file = File.join(tmp, "github_path")
        InstallCcache.append_github_path(path_file, "/opt/ccache/bin")
        assert("appends to GITHUB_PATH", File.read(path_file) == "/opt/ccache/bin\n")
      end
    end
  end
end

exit InstallCcache.main(ARGV) if $PROGRAM_NAME == __FILE__
