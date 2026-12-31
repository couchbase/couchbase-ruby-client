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

require "English"
require "open3"
require "rbconfig"
require "timeout"

# Regression tests for RCBC-568: a logger callback that raises an exception which is not a StandardError
# must not leave the logger sink locked, and the messages queued behind it must still be delivered.
class LoggerTest < Minitest::Test
  include Couchbase::TestUtilities

  class CallbackAdapter
    def initialize(callback, **)
      @callback = callback
    end

    def log(_level, _thread_id, seconds, nanoseconds, *)
      @callback.call(seconds + (nanoseconds / 1e9))
    end
  end

  Child = Struct.new(:cluster, :collection, :writer, :hook) do
    def arm
      hook[:armed] = true
    end

    def mark(label)
      writer.puts("mark #{label}")
    end
  end

  def setup
    skip("Forking not supported on Windows") if Gem.win_platform?
    skip("Forking not supported") unless Process.respond_to?(:fork)
    skip("Cannot use gRPC before and after fork (unless GRPC_ENABLE_FORK_SUPPORT is set)") if env.protostellar?
  end

  def test_exception_requeues_messages_for_the_next_flush
    failure = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
    events = run_with_failing_logger(failure) do |child|
      child.arm
      begin
        child.cluster.disconnect
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:raised)
      end
      Couchbase::Cluster.connect(env.connection_string, env.username, env.password).disconnect
      child.mark(:next)
    end

    assert_stopped_at_failure(events, :raised)
    assert_requeued_delivered(events, :raised, :next)
  end

  def test_interrupt_requeues_messages_for_exit
    events = run_with_failing_logger(lambda { raise Interrupt }) do |child|
      child.arm
      begin
        child.cluster.disconnect
      rescue Interrupt
        child.mark(:raised)
      end
    end

    assert_stopped_at_failure(events, :raised)
    assert_requeued_delivered(events, :raised)
  end

  def test_timeout_requeues_messages_for_set_logger
    events = run_with_failing_logger(lambda { sleep }) do |child|
      child.arm
      begin
        Timeout.timeout(5) { child.cluster.disconnect }
      rescue Timeout::Error
        child.mark(:raised)
      end
      Couchbase.set_logger(lambda { |_time| }, adapter_class: CallbackAdapter, level: :debug)
      child.mark(:replaced)
    end

    assert_stopped_at_failure(events, :raised)
    assert_requeued_delivered(events, :raised, :replaced)
  end

  def test_thread_kill_terminates_thread_and_requeues_messages
    entered = Queue.new
    failure = lambda {
      entered << true
      sleep
    }
    events = run_with_failing_logger(failure) do |child|
      child.arm
      thread = Thread.new { child.cluster.disconnect } # rubocop:disable ThreadSafety/NewThread
      raise "logger callback was not entered" unless entered.pop(timeout: 10)

      thread.kill
      child.mark(:killed) if thread.join(10) && thread.status == false
      Couchbase::Cluster.connect(env.connection_string, env.username, env.password).disconnect
      child.mark(:next)
    end

    assert_stopped_at_failure(events, :killed)
    assert_requeued_delivered(events, :killed, :next)
  end

  def test_exception_in_operation_flush_is_raised_and_next_operation_succeeds
    failure = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
    events = run_with_failing_logger(failure, level: :trace) do |child|
      child.arm
      begin
        child.collection.upsert(uniq_id(:logger), {})
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:raised)
      end
      child.collection.upsert(uniq_id(:logger), {})
      child.mark(:next)
      child.cluster.disconnect
    end

    assert_stopped_at_failure(events, :raised)
    assert_requeued_delivered(events, :raised, :next)
  end

  def test_exception_in_fork_prepare_flush_keeps_cluster_working
    failure = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
    events = run_with_failing_logger(failure, level: :trace) do |child|
      child.arm
      begin
        child.collection.upsert(uniq_id(:logger), {})
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:raised)
      end
      child.arm
      begin
        Process.wait(Process.fork { exit!(0) })
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:fork_raised)
      end
      child.collection.upsert(uniq_id(:logger), {})
      child.mark(:next)
      child.cluster.disconnect
    end

    assert_includes events, [:mark, "fork_raised"]
    assert_includes events, [:mark, "next"]
  end

  def test_timeout_interrupts_logger_blocking_in_fork_prepare_flush
    failure = lambda { sleep }
    events = run_with_failing_logger(failure, level: :trace) do |child|
      child.arm
      begin
        Timeout.timeout(1) { Process.wait(Process.fork { exit!(0) }) }
      rescue Timeout::Error
        child.mark(:fork_timed_out)
      end
      child.collection.upsert(uniq_id(:logger), {})
      child.mark(:next)
      child.cluster.disconnect
    end

    assert_stopped_at_failure(events, :fork_timed_out)
    assert_requeued_delivered(events, :fork_timed_out, :next)
  end

  def test_exception_during_set_logger_installs_the_new_logger
    failure = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
    events = run_with_failing_logger(failure) do |child|
      child.arm
      begin
        child.cluster.disconnect
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:raised)
      end
      new_logger = lambda { |time| child.writer.puts("new #{time}") }
      child.arm
      begin
        Couchbase.set_logger(new_logger, adapter_class: CallbackAdapter, level: :debug)
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:set_logger_raised)
      end
      Couchbase::Cluster.connect(env.connection_string, env.username, env.password).disconnect
      child.mark(:next)
    end

    assert_includes events, [:mark, "set_logger_raised"]
    # The set_logger flush retries the message that failed during disconnect, so that message is consumed.
    assert_requeued_delivered(events, :set_logger_raised, :next, kind: :new, failed_retried: false)
    fail_time = events.reverse.find { |kind, _| kind == :fail }[1]

    assert_operator events.count { |kind, time| kind == :new && time > fail_time }, :>, 0,
                    "messages logged after set_logger did not reach the new logger"
  end

  def test_exit_flush_retry_keeps_the_exit_error_info
    failure = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
    events = run_with_failing_logger(failure) do |child|
      child.arm
      begin
        child.cluster.disconnect
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:raised)
      end
      child.hook[:each] = lambda { child.mark("errinfo #{$ERROR_INFO.inspect}") }
      child.arm
    end

    assert_operator events.count([:mark, "errinfo nil"]), :>, 1
    assert_equal [[:mark, "errinfo nil"]], events.select { |kind, label| kind == :mark && label.start_with?("errinfo") }.uniq
  end

  def test_signal_during_exit_flush_terminates_the_process
    failure = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
    events = run_with_failing_logger(failure, signal: "TERM") do |child|
      child.arm
      begin
        child.cluster.disconnect
      rescue Exception # rubocop:disable Lint/RescueException
        child.mark(:raised)
      end
      child.hook[:each] = lambda {
        child.mark(:exit_flush)
        sleep
      }
    end

    assert_equal 1, events.count([:mark, "exit_flush"])
  end

  def test_failed_fork_keeps_cluster_working
    events = run_with_failing_logger(lambda {}) do |child|
      Process.singleton_class.send(:define_method, :_fork) { raise Errno::EAGAIN }
      begin
        Process.fork { exit!(0) }
      rescue Errno::EAGAIN
        child.mark(:fork_raised)
      end
      child.collection.upsert(uniq_id(:logger), {})
      child.mark(:next)
      child.cluster.disconnect
    end

    assert_includes events, [:mark, "fork_raised"]
    assert_includes events, [:mark, "next"]
  end

  def test_killed_fork_keeps_cluster_working
    entered = Queue.new
    events = run_with_failing_logger(lambda {}) do |child|
      Process.singleton_class.send(:define_method, :_fork) do
        entered << true
        sleep
      end
      thread = Thread.new { Process.fork { exit!(0) } } # rubocop:disable ThreadSafety/NewThread
      raise "Process._fork was not entered" unless entered.pop(timeout: 10)

      thread.kill
      child.mark(:killed) if thread.join(10) && thread.status == false
      child.collection.upsert(uniq_id(:logger), {})
      child.mark(:next)
      child.cluster.disconnect
    end

    assert_includes events, [:mark, "killed"]
    assert_includes events, [:mark, "next"]
  end

  def test_set_logger_nil_detaches_the_logger
    events = run_with_failing_logger(lambda {}) do |child|
      Couchbase.set_logger(nil)
      child.mark(:detached)
      child.collection.upsert(uniq_id(:logger), {})
      child.cluster.disconnect
      child.mark(:next)
    end

    detached = events.index([:mark, "detached"])

    refute_nil detached, "set_logger(nil) raised"
    assert_includes events, [:mark, "next"]
    assert_equal 0, events[detached..].count { |kind, _| kind == :log }, "the detached logger still received messages"
  end

  # A fork must not replace the sink installed by set_logger with the built-in logger, in either process, and must
  # keep the level set with log_level= after set_logger.
  def test_set_logger_receives_messages_after_fork
    events = run_with_failing_logger(lambda {}, level: :warn) do |child|
      Couchbase.log_level = :debug
      pid = Process.fork do
        child.mark(:forked_child)
        child.collection.upsert(uniq_id(:logger), {})
        child.cluster.disconnect
        child.mark(:forked_child_done)
        exit!(0)
      end
      status = wait_for_child_or_kill(pid, timeout: FORK_CHILD_TIMEOUT / 3)

      assert_predicate status, :success?, "Forked grandchild failed with #{status}"
      child.mark(:parent)
      child.collection.upsert(uniq_id(:logger), {})
      child.cluster.disconnect
      child.mark(:next)
    end

    {forked_child: :forked_child_done, parent: :next}.each do |from, to|
      assert_includes events, [:mark, to.to_s]
      range = events.index([:mark, from.to_s])..events.index([:mark, to.to_s])

      assert events[range].any? { |kind, _| kind == :log }, "no message reached the logger in the #{from} after the fork"
    end
  end

  def test_logger_failing_on_every_message_does_not_block_exit
    events = run_with_failing_logger(lambda {}) do |child|
      child.hook[:each] = lambda { raise Exception, "logger failure" } # rubocop:disable Lint/RaiseException
      begin
        child.cluster.disconnect
      rescue Exception # rubocop:disable Lint/RescueException
        # Raised only when a message reached the Ruby sink before the flush in #disconnect; the
        # core logs asynchronously, so the queue can still be empty there.
        nil
      end
      child.mark(:disconnected)
    end

    # run_with_failing_logger also asserts that the child exited successfully.
    assert_includes events, [:mark, "disconnected"]
  end

  def test_standard_error_is_rescued_and_messages_are_written_in_the_same_flush
    events = run_with_failing_logger(lambda { raise StandardError, "logger failure" }) do |child|
      child.arm
      child.cluster.disconnect
      child.mark(:returned)
    end

    fail_index = events.index { |kind, _| kind == :fail }

    refute_nil fail_index
    assert_operator events[fail_index...events.index([:mark, "returned"])].count { |kind, _| kind == :log }, :>, 0
  end

  private

  # No log call runs between the failing callback and the point where the caller sees its result.
  def assert_stopped_at_failure(events, outcome)
    fail_index = events.index { |kind, _| kind == :fail }
    outcome_index = events.index([:mark, outcome.to_s])

    refute_nil fail_index, "the logger callback did not fail"
    refute_nil outcome_index, "the failure did not reach the caller as #{outcome}"
    assert_equal 0, events[fail_index...outcome_index].count { |kind, _| kind == :log }, "the logger kept running after the failure"
  end

  # Messages produced before the failure reach a logger (+kind+) after it, before +until_mark+ or by process exit.
  # With +failed_retried+, so does the message whose callback failed.
  def assert_requeued_delivered(events, outcome, until_mark = nil, kind: :log, failed_retried: true)
    from = events.index([:mark, outcome.to_s])
    fail_time = events[0...from].reverse.find { |event, _| event == :fail }[1]
    to = until_mark ? events.index([:mark, until_mark.to_s]) : events.size

    refute_nil to, "#{until_mark} was not reached"
    assert_operator events[from...to].count { |event, time| event == kind && time < fail_time }, :>, 0,
                    "no message produced before the failure arrived after it: the queued messages were lost, " \
                    "or the failing message was the last of its batch"
    return unless failed_retried

    failed_time = events[0...from].reverse.find { |event, _| event == :failed }[1]

    assert_includes events[from...to], [kind, failed_time], "the message whose callback failed was not retried"
  end

  # Runs the block in a forked child with a logger that writes every call to a pipe, and fails the first call after
  # +arm+ with +failure+. A sink left locked hangs the child with the GVL held, so the parent kills it. With +signal+,
  # the parent sends it once the child marks +exit_flush+, and expects the child to die by it.
  def run_with_failing_logger(failure, level: :debug, signal: nil)
    reader, writer = IO.pipe
    pid = Process.fork do
      reader.close
      writer.sync = true
      hook = {armed: false}
      Couchbase.set_logger(lambda { |time|
        hook[:each]&.call
        # A callback that rescues internally clears $!, which must not affect re-raising an earlier failure.
        begin
          raise "rescued inside the logger"
        rescue StandardError
          nil
        end
        if hook[:armed]
          hook[:armed] = false
          writer.puts("fail #{Process.clock_gettime(Process::CLOCK_REALTIME)}")
          writer.puts("failed #{time}")
          failure.call
        end
        writer.puts("log #{time}")
      }, adapter_class: CallbackAdapter, level: level)
      cluster = Couchbase::Cluster.connect(env.connection_string, env.username, env.password)
      collection = cluster.bucket(env.bucket).default_collection
      collection.upsert(uniq_id(:logger), {})
      yield Child.new(cluster, collection, writer, hook)
    end
    writer.close
    output = +""
    # Read while the child runs: a child blocked on a full pipe would otherwise look hung to the watchdog.
    drain = Thread.new do # rubocop:disable ThreadSafety/NewThread
      Thread.current.report_on_exception = false # #join re-raises it
      reader.each_line do |line|
        output << line
        Process.kill(signal, pid) if signal && line == "mark exit_flush\n"
      end
    end
    begin
      status = wait_for_child_or_kill(pid)
      # Bounded: a process other than the child that still holds the write end would block the read.
      drain.join(FORK_CHILD_TIMEOUT) or flunk("The pipe stayed open after child process #{pid} exited")
    ensure
      reader.close
    end

    if signal
      assert_equal Signal.list[signal], status.termsig, "Child process was not terminated by SIG#{signal}: #{status}"
    else
      assert_predicate status, :success?, "Child process failed with #{status}"
    end
    output.lines.map do |line|
      kind, value = line.split(" ", 2)
      kind == "mark" ? [:mark, value.strip] : [kind.to_sym, Float(value)]
    end
  end
end

class LoggerCompactionTest < Minitest::Test
  def test_flush_after_gc_compaction_delivers_messages
    skip("GC compaction is unavailable") unless GC.respond_to?(:verify_compaction_references)

    run_compaction_script(<<~RUBY)
      io = StringIO.new
      addr_before = on_clean_stack do
        install_logger_and_address(Logger.new(io), level: :trace)
      end

      GC.verify_compaction_references(expand_heap: true, toward: :empty)
      addr_after = logger_shim_address
      raise "Expected GC compaction to relocate @__logger_shim (\#{addr_before})" if addr_before == addr_after

      trigger_core_logs
      raise "Expected flushed log output after compaction" if io.string.empty?
    RUBY
  end

  def test_install_logger_shim_after_gc_compaction_flushes_previous_sink
    skip("GC compaction is unavailable") unless GC.respond_to?(:verify_compaction_references)

    run_compaction_script(<<~RUBY)
      received = []
      addr_before = on_clean_stack do
        addr = install_logger_and_address(received, adapter_class: ThrowOnceAdapter, level: :trace)
        result = catch(:stop_flush) { trigger_core_logs }
        raise "Expected :stop_flush to fire, got \#{result.inspect}" unless result == :stopped

        addr
      end

      GC.verify_compaction_references(expand_heap: true, toward: :empty)
      addr_after = logger_shim_address
      raise "Expected GC compaction to relocate @__logger_shim (\#{addr_before})" if addr_before == addr_after

      Couchbase.set_logger(Logger.new(StringIO.new), level: :info)
      raise "Expected previous sink to flush messages on replacement" if received.empty?
    RUBY
  end

  def test_detach_logger_after_gc_compaction_flushes_previous_sink
    skip("GC compaction is unavailable") unless GC.respond_to?(:verify_compaction_references)

    run_compaction_script(<<~RUBY)
      received = []
      addr_before = on_clean_stack do
        addr = install_logger_and_address(received, adapter_class: ThrowOnceAdapter, level: :trace)
        result = catch(:stop_flush) { trigger_core_logs }
        raise "Expected :stop_flush to fire, got \#{result.inspect}" unless result == :stopped

        addr
      end

      GC.verify_compaction_references(expand_heap: true, toward: :empty)
      addr_after = logger_shim_address
      raise "Expected GC compaction to relocate @__logger_shim (\#{addr_before})" if addr_before == addr_after

      Couchbase.set_logger(nil)
      raise "Expected previous sink to flush messages on detach" if received.empty?
    RUBY
  end

  def test_gc_compact_inside_logger_callback_delivers_remaining_messages
    skip("GC.compact is unavailable") unless GC.respond_to?(:compact)

    run_compaction_script(<<~RUBY)
      class CompactingAdapter
        def initialize(received, **)
          @received = received
          @compacted = false
        end

        def log(_level, _thread_id, _seconds, _nanoseconds, message, *)
          unless @compacted
            @compacted = true
            Couchbase.set_logger(nil)
            GC.compact
          end
          @received << message
        end
      end

      received = []
      Couchbase.set_logger(received, adapter_class: CompactingAdapter, level: :trace)
      trigger_core_logs
      raise "Expected multiple messages across callback compaction, got \#{received.size}" unless received.size > 1
    RUBY
  end

  def test_set_logger_on_frozen_backend
    run_compaction_script(<<~RUBY)
      io = StringIO.new
      Couchbase.set_logger(Logger.new(io), level: :trace)
      Couchbase::Backend.freeze

      raised = false
      begin
        Couchbase.set_logger(Logger.new(StringIO.new), level: :info)
      rescue FrozenError
        raised = true
      end
      raise "Expected FrozenError when setting logger on frozen Backend" unless raised

      trigger_core_logs
      raise "Expected existing logger to keep receiving logs after failed set_logger" if io.string.empty?
    RUBY
  end

  private

  def run_compaction_script(body)
    script = <<~RUBY
      require "couchbase"
      require "json"
      require "logger"
      require "objspace"
      require "stringio"

      class ThrowOnceAdapter
        def initialize(received, **)
          @received = received
          @threw = false
        end

        def log(_level, _thread_id, _seconds, _nanoseconds, message, *)
          unless @threw
            @threw = true
            throw :stop_flush, :stopped
          end
          @received << message
        end
      end

      def on_clean_stack(&block)
        Thread.new(&block).value
      end

      def logger_shim_address
        JSON.parse(ObjectSpace.dump(Couchbase::Backend.instance_variable_get(:@__logger_shim))).fetch("address")
      end

      def install_logger_and_address(logger, adapter_class: nil, level: :trace)
        Couchbase.set_logger(logger, adapter_class: adapter_class, level: level)
        logger_shim_address
      end

      def trigger_core_logs
        opts = Couchbase::Options::Cluster.new
        opts.authenticate("u", "p")
        opts.bootstrap_timeout = 50
        opts.connect_timeout = 50
        Couchbase::Cluster.connect("couchbase://127.0.0.1:1", opts)
      rescue Couchbase::Error::CouchbaseError
        nil
      end

      #{body}
    RUBY
    clean_env = {
      "COUCHBASE_BACKEND_DONT_WRITE_TO_STDERR" => nil,
      "COUCHBASE_BACKEND_DONT_USE_BUILTIN_LOGGER" => nil,
      "COUCHBASE_BACKEND_LOG_PATH" => nil,
      "COUCHBASE_BACKEND_LOG_LEVEL" => nil,
    }
    lib = File.expand_path("../lib", __dir__)
    stdout, stderr, status = Open3.capture3(clean_env, RbConfig.ruby, "-I", lib, "-e", script)

    assert_predicate status, :success?, "stdout:\n#{stdout}\nstderr:\n#{stderr}"
  end
end
