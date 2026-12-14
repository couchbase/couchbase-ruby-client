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

require_relative "test_helper"

require "open3"

module Couchbase
  class ForkHooksTest < Minitest::Test
    include TestUtilities

    def setup
      skip("Forking not supported on Windows") if Gem.win_platform?
      skip("Forking not supported") unless Process.respond_to?(:fork)
    end

    # Catches a fork that turns the built-in logger back on after set_logger(nil), in the child or the parent. The
    # script runs in its own process, as set_logger(nil) detaches the logger of the whole process.
    def test_fork_keeps_the_logger_off_after_set_logger_nil
      script = <<~RUBY
        require "couchbase"

        def log_something
          Couchbase::Cluster.connect("couchbase://127.0.0.1:1?bootstrap_timeout=1000", "Administrator", "password")
        rescue Couchbase::Error::CouchbaseError
          nil
        end

        Couchbase.set_logger(nil)
        _, child = Process.wait2(Process.fork { log_something; exit!(0) })
        abort("child failed: \#{child.inspect}") unless child.success?
        log_something
      RUBY
      env = {
        "COUCHBASE_BACKEND_DONT_WRITE_TO_STDERR" => nil,
        "COUCHBASE_BACKEND_DONT_USE_BUILTIN_LOGGER" => nil,
        "COUCHBASE_BACKEND_LOG_PATH" => nil,
        "COUCHBASE_BACKEND_LOG_LEVEL" => nil,
      }
      lib = File.expand_path("../lib", __dir__)
      _, stderr, status = Open3.capture3(env, RbConfig.ruby, "-I", lib, "-e", script)

      assert_predicate status, :success?, stderr
      assert_empty stderr.lines.grep(/\A\[\d{4}-\d\d-\d\d /), "the extension logged after set_logger(nil)"
    end

    # Catches a child notified as the parent, which restarts the I/O it inherited and reads from the
    # parent's connections.
    def test_fork_notifies_the_child_as_the_child
      events = []
      child_events = in_fork(events) { Process._fork }

      assert_equal "prepare,child", child_events
      assert_equal [:prepare, :parent], events
    end

    # Catches an interrupt during :prepare that leaves the instances stopped, or that still forks a
    # child the caller cannot wait on.
    def test_interrupt_during_prepare_restarts_the_instances_without_forking
      events = []
      notify = lambda do |event|
        events << event
        Thread.current.raise(Interrupt) if event == :prepare
      end
      reader, writer = IO.pipe

      with_stubs(notify, nil) do
        assert_raises(Interrupt) do
          Process.fork do
            writer.write("forked")
            exit!(0)
          end
        end
      end
      writer.close
      forked = reader.read
      reader.close

      assert_empty forked
      assert_equal [:prepare, :parent], events
    end

    # Catches an interrupt raised after the fork that notifies the child as the parent.
    def test_interrupt_after_fork_still_notifies_the_child
      events = []
      child_events = in_fork(events) do |original_fork, child_pid|
        Process.singleton_class.send(:define_method, :_fork) do
          child_pid << original_fork.bind_call(Process)
          Thread.current.raise(Interrupt)
        end
        assert_raises(Interrupt) { Process._fork }
      end

      assert_equal "prepare,child", child_events
      assert_equal [:prepare, :parent], events
    end

    # Catches the fork deadlock of CXXCBC-1215: the logger callback in :prepare runs GC, which closes abandoned
    # clusters while their I/O is stopped. The script runs in its own process, as a deadlocked fork cannot be unwound.
    def test_fork_completes_when_gc_in_prepare_closes_a_cluster
      skip("Cannot use gRPC before and after fork (unless GRPC_ENABLE_FORK_SUPPORT is set)") if env.protostellar?

      script = <<~RUBY
        require "couchbase"
        require "logger"

        logger = Logger.new($stderr)
        gc_on_log = false
        logger.define_singleton_method(:format_message) do |*args|
          GC.start(full_mark: true, immediate_sweep: true) if gc_on_log
          gc_on_log = false
          super(*args)
        end
        Couchbase.set_logger(logger, level: :trace)

        connstr, username, password, bucket = ARGV
        keep = Couchbase::Cluster.connect(connstr, username, password)
        keep.bucket(bucket).default_collection.upsert("gc-in-prepare", {})
        4.times { Couchbase::Cluster.connect(connstr, username, password) }

        gc_on_log = true
        _, child = Process.wait2(Process.fork { exit!(0) })
        abort("child failed: \#{child.inspect}") unless child.success?
        keep.disconnect
      RUBY
      lib = File.expand_path("../lib", __dir__)
      pid = Process.spawn(RbConfig.ruby, "-I", lib, "-e", script, env.connection_string, env.username, env.password, env.bucket,
                          err: File::NULL)

      assert_predicate wait_for_child_or_kill(pid), :success?
    end

    # Catches the forked-child exit hang of CXXCBC-1223: a surviving CoreScanResult keeps a
    # disconnected cluster's cluster_impl alive across Process.fork, so destroying it during normal
    # child exit hangs on Linux if close() left Asio's resolver work thread running.
    def test_fork_child_exits_cleanly_with_surviving_scan_result_after_disconnect
      skip("CAVES does not support range scan") if use_caves?
      skip("Server does not support range scan (#{env.server_version})") unless env.server_version.supports_range_scan?
      skip("Cannot use gRPC before and after fork (unless GRPC_ENABLE_FORK_SUPPORT is set)") if env.protostellar?

      cluster = Cluster.connect(env.connection_string, env.username, env.password)
      collection = cluster.bucket(env.bucket).default_collection
      # Keep CoreScanResult alive across disconnect and fork so the child inherits its cluster_impl.
      scan_result = collection.scan(SamplingScan.new(1))
      kept = [scan_result.instance_variable_get(:@core_scan_result)]

      assert_instance_of CoreScanResult, kept.first
      scan_result.to_a
      cluster.disconnect

      pid = Process.fork do
        # Clear and finalize before normal exit (without exit!) so CoreScanResult destroys the
        # inherited cluster_impl in the child.
        kept.clear
        GC.start(full_mark: true, immediate_sweep: true)
      end

      assert_predicate wait_for_child_or_kill(pid), :success?
      refute_empty kept
    end

    # Catches a Linux test environment where gdb is missing or ptrace is restricted, leaving hung fork
    # children without native backtraces.
    def test_thread_stacks_captures_backtrace_on_linux
      skip("Linux-specific gdb stack capture check") unless RUBY_PLATFORM.include?("linux")
      skip_unless_linux_gdb_available unless ENV["CI"]

      stacks = with_blocking_forked_child { |pid| ThreadStacks.of(pid) }

      assert_match(/^Thread \d+/, stacks)
      assert_match(/^#0\s+/, stacks)
      refute_match(/Operation not permitted|Could not attach/i, stacks)
    end

    private

    def skip_unless_linux_gdb_available
      skip("gdb is not installed") unless ThreadStacks.installed?("gdb")
      ptrace_scope = "/proc/sys/kernel/yama/ptrace_scope"
      return unless File.readable?(ptrace_scope) && File.read(ptrace_scope).strip != "0"

      skip("kernel.yama.ptrace_scope restricts sibling ptrace")
    end

    def with_blocking_forked_child
      reader, writer = IO.pipe
      ready_r, ready_w = IO.pipe
      pid = Process.fork do
        writer.close
        ready_r.close
        ready_w.write("ready")
        ready_w.close
        reader.read
        exit!(0)
      end
      reader.close
      ready_w.close
      ready_r.read
      ready_r.close
      yield pid
    ensure
      writer&.close
      reap_child(pid) if pid
    end

    def reap_child(pid)
      Process.kill("KILL", pid)
    rescue Errno::ESRCH
      nil
    ensure
      begin
        Process.waitpid2(pid)
      rescue Errno::ECHILD
        nil
      end
    end

    # Runs the block, which forks, with Backend.notify_fork recording into +events+. Returns the events
    # the child recorded. The child always exits here, whatever the block raised in it.
    def in_fork(events)
      parent_pid = Process.pid
      child_pid = []
      reader, writer = IO.pipe
      with_stubs(lambda { |event| events << event }, nil) do |original_fork|
        pid = yield(original_fork, child_pid)
        child_pid << pid if pid.is_a?(Integer)
      ensure
        unless Process.pid == parent_pid
          writer.puts(events.join(","))
          exit!(0)
        end
      end
      writer.close
      child_events = reader.read.strip
      reader.close
      Process.wait(child_pid.first)
      child_events
    end

    def with_stubs(notify, fork_impl)
      original_notify = Backend.method(:notify_fork)
      original_fork = Process.singleton_class.instance_method(:_fork).super_method
      Backend.define_singleton_method(:notify_fork, &notify)
      Process.singleton_class.send(:define_method, :_fork, &fork_impl) if fork_impl
      yield original_fork
    ensure
      Process.singleton_class.send(:define_method, :_fork, original_fork) if original_fork
      Backend.define_singleton_method(:notify_fork, original_notify) if original_notify
    end
  end
end
