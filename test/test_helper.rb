# frozen_string_literal: true

#  Copyright 2020-2021 Couchbase, Inc.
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

library_directory = File.expand_path("../lib", __dir__)
if File.directory?(library_directory)
  $LOAD_PATH.unshift(library_directory)
else
  warn("using system library path")
end

begin
  require "simplecov"
  require "simplecov-cobertura"
  SimpleCov.formatter = SimpleCov::Formatter::CoberturaFormatter
  # Runs with different COVERAGE_NAME values merge into one report, as long as
  # each is less than merge_timeout seconds old.
  SimpleCov.command_name(ENV.fetch("COVERAGE_NAME", "tests"))
  SimpleCov.merge_timeout(3 * 60 * 60)
  # Only the Ruby code of the two gems in this repository.
  SimpleCov.skip do |source|
    !source.filename.start_with?("#{SimpleCov.root}/lib/", "#{SimpleCov.root}/couchbase-opentelemetry/lib/")
  end
  SimpleCov.start
rescue LoadError
  warn("running tests without coverage")
end

# The Windows test jobs set this so that a crash leaves a dump (bin/windows-crash-dumps.rb).
require_relative "../bin/windows_crash_dumps_hook" if ENV["CB_WINDOWS_CRASH_DUMPS"]

require "rubygems/version"

require_relative 'utils/consistency_helper'

require "couchbase/management"

class ServerVersion
  def initialize(version_string, developer_preview: false)
    @version = Gem::Version.create(version_string.sub(/-\w+$/, ""))
    @developer_preview = developer_preview
  end

  def to_s
    "version=#{@version}, dev=#{@developer_preview}"
  end

  def supports_gcccp?
    mad_hatter? || cheshire_cat?
  end

  def alice?
    @version >= Gem::Version.create("6.0.0") && @version < Gem::Version.create("6.5.0")
  end

  def mad_hatter?
    @version >= Gem::Version.create("6.5.0") && @version < Gem::Version.create("7.0.0")
  end

  def cheshire_cat?
    @version >= Gem::Version.create("7.0.0")
  end

  def elixir?
    @version >= Gem::Version.create("7.5.0")
  end

  def trinity?
    @version >= Gem::Version.create("7.6.0")
  end

  def supports_collections?
    cheshire_cat?
  end

  def supports_sync_replication?
    mad_hatter? || cheshire_cat?
  end

  def supports_scoped_queries?
    cheshire_cat?
  end

  def supports_create_as_deleted?
    cheshire_cat? || @version >= Gem::Version.create("6.6.0")
  end

  def supports_regexp_matches?
    mad_hatter? || cheshire_cat?
  end

  def supports_preserve_expiry?
    cheshire_cat?
  end

  def supports_mad_hatter_subdoc_macros?
    mad_hatter? || cheshire_cat?
  end

  def is_rcbc_408_applicable?
    @version < Gem::Version.create("7.0.0")
  end

  def supports_range_scan?
    elixir?
  end

  def supports_subdoc_read_from_replica?
    elixir?
  end

  def supports_history_retention?
    @version >= Gem::Version.create("7.2.0")
  end

  def supports_update_collection?
    @version >= Gem::Version.create("7.2.0")
  end

  def supports_update_collection_max_expiry?
    trinity?
  end

  def supports_collection_max_expiry_set_to_no_expiry?
    trinity?
  end

  def supports_scoped_search_indexes?
    trinity?
  end

  def supports_vector_search?
    trinity?
  end

  def supports_multiple_xattr_keys_mutation?
    trinity?
  end

  def supports_server_group_replica_reads?
    @version >= Gem::Version.create("7.6.2")
  end

  def supports_cluster_labels?
    @version >= Gem::Version.create("7.6.4")
  end
end

require "couchbase"
require "couchbase/protostellar"
require "English"
require "json"
require "securerandom"
require "tempfile"

require "minitest/autorun"

require_relative "mock_helper"

module Couchbase
  class TestEnvironment
    attr_writer :connection_string

    def connection_string
      @connection_string ||= ENV.fetch("TEST_CONNECTION_STRING", nil)
    end

    def want_caves?
      connection_string.nil? || connection_string.empty?
    end

    def username
      @username ||= ENV.fetch("TEST_USERNAME", nil) || "Administrator"
    end

    def password
      @password ||= ENV.fetch("TEST_PASSWORD", nil) || "password"
    end

    def bucket
      @bucket ||= ENV.fetch("TEST_BUCKET", nil) || "default"
    end

    # CAVES starts a cluster per test. Its KV endpoints must answer before the first operation;
    # the bootstrap itself is already awaited by Cluster#bucket.
    def wait_until_kv_ready(cluster)
      cluster.bucket(bucket).wait_until_ready(10_000, Options::WaitUntilReady.new(service_types: [:kv]))
    end

    def management_endpoint
      @management_endpoint ||= ENV.fetch("TEST_MANAGEMENT_ENDPOINT") do
        if connection_string
          parsed = Couchbase::Backend.parse_connection_string(connection_string)
          first_node_address = parsed[:nodes].first[:address]
          scheme = parsed[:tls] ? "https" : "http"
          port = parsed[:tls] ? 18091 : 8091
          "#{scheme}://#{first_node_address}:#{port}"
        end
      end
    end

    def jenkins?
      ENV.key?("JENKINS_HOME")
    end

    def developer_preview?
      unless defined?(@developer_preview)
        @developer_preview = ENV.key?("TEST_DEVELOPER_PREVIEW") && ENV.fetch("TEST_DEVELOPER_PREVIEW",
                                                                             nil) == "yes"
      end
      @developer_preview
    end

    def server_version
      @server_version ||= ServerVersion.new(ENV.fetch("TEST_SERVER_VERSION", nil) || "6.6.0", developer_preview: developer_preview?)
    end

    def protostellar?
      Couchbase::Protostellar::SCHEMES.any? { |s| !connection_string[s].nil? }
    end

    def consistency
      @consistency ||=
        if ENV.fetch("TEST_CONNECTION_STRING", nil) && !protostellar?
          TestUtilities::ConsistencyHelper.new(management_endpoint, username, password)
        else
          TestUtilities::MockConsistencyHelper.new
        end
    end

    def cluster_name
      fetch_cluster_labels if @cluster_labels.nil?
      @cluster_labels[:cluster_name]
    end

    def cluster_uuid
      fetch_cluster_labels if @cluster_labels.nil?
      @cluster_labels[:cluster_uuid]
    end

    private

    def fetch_cluster_labels
      uri = URI("#{management_endpoint}/pools/default/nodeServices")
      req = Net::HTTP::Get.new(uri)
      req.basic_auth(username, password)
      resp = Net::HTTP.start(uri.hostname, uri.port) { |http| http.request(req) }
      body = JSON.parse(resp.body)

      @cluster_labels = {
        cluster_name: body["clusterName"],
        cluster_uuid: body["clusterUUID"],
      }
    end
  end

  module ThreadStacks
    # Every thread's stack of +pid+ from gdb, or from sample(1) on macOS, which has no gdb. The tool is
    # killed after 10 seconds. Empty when neither is installed.
    def self.of(pid)
      Tempfile.create("stacks") do |file|
        command, output =
          if installed?("gdb")
            [["gdb", "-p", pid.to_s, "-batch", "-ex", "thread apply all bt"], file]
          elsif installed?("sample")
            # sample writes its report to the -file path itself.
            [["sample", pid.to_s, "1", "-mayDie", "-file", file.path], File::NULL]
          end
        return "" unless command

        tool = Process.spawn(*command, out: output, err: output)
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
        sleep 0.1 until (exited = Process.waitpid(tool, Process::WNOHANG)) || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        unless exited
          Process.kill("KILL", tool)
          Process.waitpid(tool)
        end
        File.read(file.path)
      end
    end

    def self.installed?(name)
      ENV["PATH"].split(File::PATH_SEPARATOR).any? { |dir| File.executable?(File.join(dir, name)) }
    end
  end

  # Collects SDK and Ruby log messages of the running test, and what it prints, so a failed test can
  # report them.
  # Not installed with COUCHBASE_BACKEND_LOG_PATH, because set_logger replaces the file logger.
  module TestLogCapture
    MUTEX = Mutex.new
    BUFFER = String.new(encoding: Encoding::BINARY)
    PID = Process.pid
    STREAMS = [$stdout, $stderr].freeze

    # Stands in for $stdout or $stderr during a test. A forked child writes to the stream it replaces.
    class Output
      def initialize(stream)
        @stream = stream
      end

      def write(*messages)
        return @stream.write(*messages) unless Process.pid == PID

        TestLogCapture.write(*messages)
        messages.sum { |m| m.to_s.bytesize }
      end

      def <<(message)
        write(message)
        self
      end

      def flush
        self
      end

      # Logger treats an object that answers write and close as an IO, anything else as a file name.
      def close; end

      def tty?
        false
      end
      alias isatty tty?
    end

    def self.write(*messages)
      if Process.pid == PID
        MUTEX.synchronize { messages.each { |m| BUFFER << m.to_s.b } }
      else
        # A forked child's buffer is never reported, so it writes info and above to stderr, as the built-in logger does by default.
        messages.each { |m| $stderr.write(m) unless m.to_s.start_with?("D, ") }
      end
    end

    def self.close; end

    def self.take
      MUTEX.synchronize { BUFFER.slice!(0..).force_encoding(Encoding::UTF_8).scrub }
    end

    LOGGER = ::Logger.new(self, level: :debug)

    def self.install
      return unless ENV.fetch("COUCHBASE_BACKEND_LOG_PATH", "").empty?

      Couchbase.set_logger(LOGGER, level: ENV.fetch("TEST_LOG_LEVEL", "trace").to_sym)
    end

    install

    # Installing the logger again flushes the messages still queued from the previous test's
    # background threads, so take discards them instead of the next flush attributing them to this test.
    def before_setup
      TestLogCapture.install
      TestLogCapture.take
      $stdout, $stderr = STREAMS.map { |stream| Output.new(stream) }
      super
    end

    # Prepended to TestUtilities, so this runs after its after_teardown. Installing the logger again
    # flushes the messages queued by clusters the test left open.
    def after_teardown
      super
    ensure
      $stdout, $stderr = STREAMS
      TestLogCapture.install
      log = TestLogCapture.take
      metadata[:log] = log unless ($ERROR_INFO.nil? && failures.all?(Minitest::Skip)) || log.empty?
    end
  end

  module TestUtilities
    def env
      @env ||= begin
        e = TestEnvironment.new
        if e.want_caves?
          @caves = Caves.new
          @caves.start
          @cluster_id = SecureRandom.uuid
          e.connection_string = @caves.create_cluster(@cluster_id)
          # FIXME: CAVES does not support Snappy
          e.connection_string += "?enable_compression=false"
        end
        e
      end
    end

    # Each test owns a CAVES process. Its cluster is closed before that process stops, as forks reopen it (servers: RCBC-564).
    def after_teardown
      super
      disconnect if @caves
      @caves&.stop(remove_logs: failures.all?(Minitest::Skip))
    end

    def use_caves?
      env
      defined? @caves
    end

    def use_server?
      !use_caves?
    end

    def connect(options = Options::Cluster.new)
      options.authenticate(env.username, env.password)
      (@cluster = Cluster.connect(env.connection_string, options)).tap { |c| env.wait_until_kv_ready(c) if use_caves? }
    end

    def ensure_primary_index!
      @cluster ||= connect
      index_manager = @cluster.query_indexes
      index_manager.create_primary_index(env.bucket, Management::Options::Query::CreatePrimaryIndex.new(ignore_if_exists: true))
      sleep 0.1 while index_manager.get_all_indexes(env.bucket).none? { |idx| idx.name == "#primary" && idx.state == :online }
    end

    FORK_CHILD_TIMEOUT = 30

    # Polls for +pid+ to exit, killing it and failing the test if it doesn't within
    # +timeout+ seconds, instead of blocking forever like Process.wait2 would.
    def wait_for_child_or_kill(pid, timeout: FORK_CHILD_TIMEOUT)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

      loop do
        _, status = Process.waitpid2(pid, Process::WNOHANG)
        return status if status

        if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          stacks = ""
          begin
            stacks = ThreadStacks.of(pid)
          rescue StandardError => e
            stacks = "stack capture failed: #{e.message}"
          ensure
            Process.kill("KILL", pid)
            Process.waitpid2(pid)
          end

          flunk "Child process (pid #{pid}) did not exit within #{timeout}s after fork.\n#{stacks}"
        end

        sleep 0.1
      end
    end

    def disconnect
      return unless defined?(@cluster) && @cluster

      @cluster.disconnect
      @cluster = nil
    end

    # @param [Float] duration in seconds with fractions
    def time_travel(duration)
      if use_caves?
        @caves.time_travel_cluster(@cluster_id, (duration * 1_000).to_i)
      else
        sleep(duration)
      end
    end

    def uniq_id(name)
      parent = caller_locations&.first
      prefix = "#{File.basename(parent&.path, '.rb')}_#{parent&.lineno}"
      "#{prefix}_#{name}_#{Time.now.to_f.to_s.reverse}".sub(".", "-")
    end

    def load_raw_test_dataset(dataset)
      File.read(File.join(__dir__, "..", "test_data", "#{dataset}.json"))
    end

    def load_json_test_dataset(dataset)
      JSON.parse(load_raw_test_dataset(dataset))
    end

    def retry_for_duration(expected_errors:, duration: 10, backoff: 1)
      deadline = Time.now + duration
      begin
        yield
      rescue StandardError => e
        raise e unless expected_errors.include?(e.class) && Time.now < deadline

        sleep(backoff)
        retry
      end
    end

    def retry_until_error(error:, duration: 10, backoff: 1)
      deadline = Time.now + duration
      begin
        yield
      rescue StandardError => e
        return if e.is_a?(error)

        raise "Did not get error #{error} within #{duration} seconds" unless Time.now < deadline

        sleep(backoff)
        retry
      end
    end
  end

  TestUtilities.prepend(TestLogCapture)
end

unless ENV['RM_INFO']
  require "minitest/reporters"

  # Prints each test's name and UTC start time when it starts, and its result
  # when it ends. A log keeps a line only once it ends, so a test still running
  # after STALL_AFTER seconds gets its line ended by a watchdog thread. No such
  # line in a hung run means the process stopped while holding the GVL.
  class StartTimeSpecReporter < Minitest::Reporters::SpecReporter
    STALL_AFTER = 60

    def start
      super
      @running = nil
      Thread.new do # rubocop:disable ThreadSafety/NewThread
        loop do
          sleep 5
          running = @running
          next if running.nil? || running[:reported] || Time.now - running[:started] < STALL_AFTER

          running[:reported] = true
          puts " still running after #{STALL_AFTER}s"
          io.flush
        end
      end
    end

    def before_test(test)
      super
      @running = {started: Time.now, reported: false}
      print pad_test(test.name.gsub(/^test_: /, "test:"))
      print @running[:started].utc.strftime("%H:%M:%S.%L ")
      io.flush
    end

    def record(test)
      @running = nil
      Minitest::Reporters::BaseReporter.instance_method(:record).bind_call(self, test)
      print_colored_status(test)
      print(format(" (%.2fs)", test.time)) unless test.time.nil?
      puts
      record_print_failures_if_any(test) unless @suppress_inline_failure_output
      return unless (log = test.metadata[:log])

      puts "--- Log of #{test.klass}##{test.name} ---", log, "--- end of log ---"
    end
  end

  class LogJUnitReporter < Minitest::Reporters::JUnitReporter
    def message_for(test)
      log = test.metadata[:log]
      log ? "#{super}\nLog:\n#{log}" : super
    end
  end

  Minitest::Reporters.use!(
    [
      StartTimeSpecReporter.new(print_failure_summary: true),
      LogJUnitReporter.new(Minitest::Reporters::JUnitReporter::DEFAULT_REPORTS_DIR, true, include_timestamp: true),
    ],
  )
end
