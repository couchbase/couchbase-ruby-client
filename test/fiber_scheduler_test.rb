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

require "socket"
require "timeout"

module Couchbase
  # Minimal in-repo Fiber::Scheduler exercising io_wait, block, unblock, kernel_sleep,
  # timeout_after, and fiber_interrupt without external gem dependencies.
  class TestFiberScheduler
    def initialize(on_select: nil, on_unblock: nil)
      @readable = {}
      @writable = {}
      @blocked = {}
      @timers = []
      @ready = []
      @on_select = on_select
      @on_unblock = on_unblock
      @closed = false
    end

    def fiber(&)
      f = Fiber.new(blocking: false, &)
      f.resume
      f
    end

    def block(_blocker, timeout = nil)
      f = Fiber.current
      @blocked[f] = true
      schedule_timer(timeout, f) if timeout
      Fiber.yield
    ensure
      @blocked.delete(f)
    end

    def unblock(_blocker, fiber)
      @on_unblock&.call(fiber)
      return unless @blocked.delete(fiber)

      @ready << fiber
    end

    def kernel_sleep(duration = nil)
      block(:sleep, duration)
    end

    def io_wait(io, events, timeout)
      f = Fiber.current
      if events.anybits?(IO::READABLE)
        raise "duplicate readable waiter on #{io.inspect}" if @readable.key?(io)

        @readable[io] = f
      end
      if events.anybits?(IO::WRITABLE)
        raise "duplicate writable waiter on #{io.inspect}" if @writable.key?(io)

        @writable[io] = f
      end
      schedule_timer(timeout, f) if timeout
      Fiber.yield
    ensure
      @readable.delete(io) if @readable[io] == f
      @writable.delete(io) if @writable[io] == f
    end

    def timeout_after(duration, exception_class, *exception_arguments)
      f = Fiber.current
      deadline = monotonic_now + duration
      timer = [deadline, f, exception_class, exception_arguments]
      @timers << timer
      begin
        yield(duration)
      ensure
        @timers.delete(timer)
      end
    end

    def fiber_interrupt(fiber, exception)
      @blocked.delete(fiber)
      @readable.delete_if { |_, f| f == fiber }
      @writable.delete_if { |_, f| f == fiber }
      @ready << [fiber, exception]
    end

    def schedule_after(delay, &callback)
      @timers << [monotonic_now + delay, callback]
    end

    def close
      return if @closed

      @closed = true
      loop do
        drain_ready
        fire_due_timers
        next unless @ready.empty?
        break if @readable.empty? && @writable.empty? && @timers.empty?

        @on_select&.call
        wait_for_io
      end
      raise "scheduler closed with #{@blocked.size} stranded blocked fiber(s)" unless @blocked.empty?
    end

    private

    def monotonic_now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    def schedule_timer(duration, fiber)
      @timers << [monotonic_now + duration, fiber]
    end

    def drain_ready
      while (item = @ready.shift)
        if item.is_a?(Array)
          fiber, exc = item
          fiber.raise(exc) if fiber.alive?
        elsif item.alive?
          item.resume
        end
      end
    end

    def fire_due_timers
      now = monotonic_now
      due, @timers = @timers.partition { |entry| entry[0] <= now }
      due.each do |entry|
        if entry.size == 4
          _, fiber, exc_class, exc_args = entry
          next unless fiber.alive?

          @blocked.delete(fiber)
          @readable.delete_if { |_, f| f == fiber }
          @writable.delete_if { |_, f| f == fiber }
          exc = exc_class.is_a?(Exception) ? exc_class : exc_class.new(*exc_args)
          @ready << [fiber, exc]
        elsif entry[1].is_a?(Proc)
          entry[1].call
        elsif entry[1].alive?
          @blocked.delete(entry[1])
          @ready << entry[1]
        end
      end
    end

    def wait_for_io
      timeout = @timers.empty? ? nil : [@timers.map(&:first).min - monotonic_now, 0].max
      r, w = IO.select(@readable.keys, @writable.keys, nil, timeout)
      r&.each do |io|
        fiber = @readable.delete(io)
        @ready << fiber if fiber&.alive?
      end
      w&.each do |io|
        fiber = @writable.delete(io)
        @ready << fiber if fiber&.alive?
      end
    end
  end

  class FiberSchedulerTest < Minitest::Test
    include TestUtilities

    def setup
      skip("#{name}: #{Couchbase::Protostellar::NAME} uses gRPC") if env.protostellar?
    end

    # Falsifiable negative control: N concurrent 250 ms connects on a single Ruby thread must
    # multiplex in ~1 RTT rather than serializing in N * 250 ms.
    def test_concurrent_connects_multiplex_on_single_thread
      with_silent_tcp_server do |port|
        fiber_count = 6
        errors = []
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

        with_scheduler do
          fiber_count.times do
            Fiber.schedule do
              Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=250", "Administrator", "password")
            rescue Error::CouchbaseError => e
              errors << e
            end
          end
        end

        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

        assert_equal fiber_count, errors.size
        assert_operator elapsed, :<, 1.0,
                        "Expected #{fiber_count} x 250ms fibers to multiplex under 1.0s, took #{elapsed.round(3)}s"
      end
    end

    def test_concurrent_kv_and_multi_operations_on_single_thread
      connect
      collection = @cluster.bucket(env.bucket).default_collection
      fiber_count = 30
      results = {}
      multi_results = []

      with_scheduler do
        fiber_count.times do |i|
          Fiber.schedule do
            key = uniq_id("fiber_kv_#{i}")
            payload = {"idx" => i, "tag" => "fiber"}
            collection.upsert(key, payload)
            fetched = collection.get(key)
            results[i] = fetched.content
          end
        end

        Fiber.schedule do
          keys = Array.new(5) { |j| uniq_id("fiber_multi_#{j}") }
          upserts = collection.upsert_multi(keys.map.with_index { |k, j| [k, {"m" => j}] })
          gets = collection.get_multi(keys)
          removes = collection.remove_multi(keys)
          multi_results << {
            upserts: upserts.map(&:error),
            values: gets.map { |r| r.content["m"] },
            removes: removes.map(&:error),
          }
        end

        Fiber.schedule do
          ping_res = @cluster.ping
          diag_res = @cluster.diagnostics
          results[:ping_ok] = !ping_res.id.nil? && !diag_res.id.nil?
        end
      end

      fiber_count.times do |i|
        assert_equal({"idx" => i, "tag" => "fiber"}, results[i])
      end
      assert results[:ping_ok]
      assert_equal 1, multi_results.size
      assert_equal Array.new(5, nil), multi_results.first[:upserts]
      assert_equal [0, 1, 2, 3, 4], multi_results.first[:values]
      assert_equal Array.new(5, nil), multi_results.first[:removes]
    ensure
      disconnect
    end

    def test_bounded_fd_usage_under_high_fiber_concurrency
      skip("FD inspection requires /dev/fd or /proc/self/fd") unless open_fd_count

      connect
      begin
        collection = @cluster.bucket(env.bucket).default_collection
        doc_id = uniq_id(:fiber_fd_stress)
        collection.upsert(doc_id, {"v" => 1})

        # Warm up the thread's SchedulerHub once before snapshotting open FDs.
        with_scheduler do
          Fiber.schedule { collection.get(doc_id) }
        end
        before_fds = open_fd_count

        completed = 0
        peak_fds = before_fds
        with_scheduler do
          150.times do
            Fiber.schedule do
              res = collection.get(doc_id)
              completed += 1 if res.content == {"v" => 1}
            end
          end
          peak_fds = [peak_fds, open_fd_count].max
        end
        after_fds = open_fd_count

        assert_equal 150, completed
        assert_operator (peak_fds - before_fds), :<=, 6,
                        "Expected bounded FD growth during 150 concurrent fibers (before=#{before_fds}, peak=#{peak_fds})"
        assert_operator (after_fds - before_fds), :<=, 4,
                        "Expected no leaked FDs after 150 concurrent fibers (before=#{before_fds}, after=#{after_fds})"
      ensure
        disconnect
      end
    end

    def test_timeout_detaches_rpc_promptly_and_subsequent_ops_succeed
      connect
      collection = @cluster.bucket(env.bucket).default_collection
      locked_id = uniq_id(:locked_for_timeout)
      collection.upsert(locked_id, {"v" => 1})
      locked = collection.get_and_lock(locked_id, 5)

      timed_out = false
      elapsed = nil

      with_scheduler do
        Fiber.schedule do
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          begin
            Timeout.timeout(0.08) do
              collection.upsert(locked_id, {"v" => 2}, Options::Upsert.new(timeout: 5_000))
            end
          rescue Timeout::Error
            timed_out = true
          end
          elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
        end
      end

      assert timed_out, "Expected Timeout::Error under Fiber::Scheduler"
      assert_operator elapsed, :<, 1.0, "Expected immediate detach far below 5s timeout, took #{elapsed.round(3)}s"

      collection.unlock(locked_id, locked.cas)
      doc_id = uniq_id(:after_detach)
      collection.upsert(doc_id, {"ok" => true})

      assert_equal({"ok" => true}, collection.get(doc_id).content)
    ensure
      disconnect
    end

    def test_leader_interrupt_hands_off_to_waiting_followers
      connect
      collection = @cluster.bucket(env.bucket).default_collection
      locked_id = uniq_id(:locked_for_leader)
      collection.upsert(locked_id, {"v" => 1})
      locked = collection.get_and_lock(locked_id, 5)

      with_silent_tcp_server do |port|
        leader_error = nil
        follower_errors = []

        scheduler = TestFiberScheduler.new
        Fiber.set_scheduler(scheduler)
        begin
          leader = Fiber.schedule do
            collection.upsert(locked_id, {"v" => 2}, Options::Upsert.new(timeout: 5_000))
          rescue RuntimeError => e
            leader_error = e
          end

          3.times do
            Fiber.schedule do
              Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=200", "Administrator", "password")
            rescue Error::CouchbaseError => e
              follower_errors << e
            end
          end

          scheduler.schedule_after(0.04) do
            scheduler.fiber_interrupt(leader, RuntimeError.new("cancel leader")) if leader.alive?
          end
        ensure
          Fiber.set_scheduler(nil)
        end

        collection.unlock(locked_id, locked.cas)

        assert_equal "cancel leader", leader_error&.message
        assert_equal 3, follower_errors.size, "All follower fibers must complete after leader interrupt"
      end
    ensure
      disconnect
    end

    def test_fiber_kill_does_not_spin_or_strand_siblings
      connect
      collection = @cluster.bucket(env.bucket).default_collection
      locked_id = uniq_id(:locked_for_kill)
      collection.upsert(locked_id, {"v" => 1})
      locked = collection.get_and_lock(locked_id, 5)

      with_silent_tcp_server do |port|
        sibling_done = 0
        scheduler = TestFiberScheduler.new
        Fiber.set_scheduler(scheduler)
        begin
          # Ordinary detachable RPC victim
          rpc_victim = Fiber.schedule do
            collection.upsert(locked_id, {"v" => 2}, Options::Upsert.new(timeout: 5_000))
          end

          # Lifecycle drain victim (verifies anti-spin condvar fallback on Fiber#kill)
          drain_victim = Fiber.schedule do
            Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=150", "Administrator", "password")
          rescue Error::CouchbaseError
            nil
          end

          2.times do
            Fiber.schedule do
              @cluster.ping
              sibling_done += 1
            end
          end

          scheduler.schedule_after(0.03) do
            rpc_victim.kill if rpc_victim.alive?
            drain_victim.kill if drain_victim.alive?
          end
        ensure
          Fiber.set_scheduler(nil)
        end

        collection.unlock(locked_id, locked.cas)

        assert_equal 2, sibling_done
      end
    ensure
      disconnect
    end

    def test_thread_kill_terminates_scheduled_thread_cleanly
      connect
      collection = @cluster.bucket(env.bucket).default_collection
      locked_id = uniq_id(:locked_for_thread_kill)
      collection.upsert(locked_id, {"v" => 1})
      locked = collection.get_and_lock(locked_id, 5)
      entered = Queue.new

      worker = Thread.new do # rubocop:disable ThreadSafety/NewThread
        with_scheduler do
          Fiber.schedule do
            entered << true
            collection.upsert(locked_id, {"v" => 2}, Options::Upsert.new(timeout: 5_000))
          end
        end
      end

      assert entered.pop(timeout: 5)
      sleep(0.03)
      worker.kill

      assert worker.join(5), "Scheduled thread should terminate cleanly on Thread#kill"

      collection.unlock(locked_id, locked.cas)
      doc_id = uniq_id(:after_thread_kill)
      with_scheduler do
        Fiber.schedule { collection.upsert(doc_id, {"alive" => true}) }
      end

      assert_equal({"alive" => true}, collection.get(doc_id).content)
    ensure
      disconnect
    end

    def test_gc_compaction_while_fibers_are_suspended
      skip("GC.compact not supported") unless GC.respond_to?(:compact)

      connect
      begin
        collection = @cluster.bucket(env.bucket).default_collection
        compacted = false
        results = {}

        on_select = lambda do
          next if compacted

          compacted = true
          GC.compact
          GC.verify_compaction_references(expand_heap: true, toward: :empty) if GC.respond_to?(:verify_compaction_references)
        end

        with_scheduler(on_select: on_select) do
          20.times do |i|
            Fiber.schedule do
              key = uniq_id("gc_compact_#{i}")
              collection.upsert(key, {"n" => i})
              results[i] = collection.get(key).content["n"]
            end
          end
        end

        assert compacted
        20.times { |i| assert_equal i, results[i] }
      ensure
        disconnect
      end
    end

    def test_fork_creates_independent_scheduler_hub_in_child
      skip("Forking not supported on Windows") if Gem.win_platform?
      skip("Forking not supported") unless Process.respond_to?(:fork)

      with_silent_tcp_server do |port|
        # Initialize parent's SchedulerHub before fork.
        with_scheduler do
          Fiber.schedule do
            Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=80", "Administrator", "password")
          rescue Error::CouchbaseError
            nil
          end
        end

        pid = Process.fork do
          child_errors = 0
          with_scheduler do
            4.times do
              Fiber.schedule do
                Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=120", "Administrator", "password")
              rescue Error::CouchbaseError
                child_errors += 1
              end
            end
          end
          exit!(child_errors == 4 ? 0 : 1)
        end

        parent_errors = 0
        with_scheduler do
          4.times do
            Fiber.schedule do
              Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=120", "Administrator", "password")
            rescue Error::CouchbaseError
              parent_errors += 1
            end
          end
        end

        status = wait_for_child_or_kill(pid)

        assert_predicate status, :success?, "Child scheduled fiber operations failed after fork"
        assert_equal 4, parent_errors
      end
    end

    def test_killed_connect_closes_observability_once
      tracer_closes = 0
      meter_closes = 0
      tracer = Tracing::NoopTracer.new
      tracer.define_singleton_method(:close) { tracer_closes += 1 }
      meter = Metrics::NoopMeter.new
      meter.define_singleton_method(:close) { meter_closes += 1 }

      with_silent_tcp_server do |port|
        started = Queue.new
        thread = Thread.new do # rubocop:disable ThreadSafety/NewThread
          options = Options::Cluster.new(
            authenticator: PasswordAuthenticator.new("Administrator", "password"),
            tracer: tracer,
            meter: meter,
          )
          started << true
          Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=250", options)
        end
        started.pop
        sleep(0.05)
        thread.kill
        thread.join
      end

      assert_equal 1, tracer_closes
      assert_equal 1, meter_closes
    end

    def test_failed_connect_closes_observability_threads
      with_silent_tcp_server do |port|
        # Warm up once to establish baseline Ruby threads.
        begin
          Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=80", "Administrator", "password")
        rescue Error::CouchbaseError
          nil
        end
        GC.start
        baseline_threads = Thread.list.size

        5.times do
          Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=80", "Administrator", "password")
        rescue Error::CouchbaseError
          nil
        end

        assert_operator Thread.list.size, :<=, baseline_threads + 1,
                        "Expected failed Cluster.connect calls not to leak tracer/meter threads"
      end
    end

    def test_new_scheduler_recovers_after_previous_scheduler_aborted_during_close
      with_silent_tcp_server do |port|
        broken_scheduler = TestFiberScheduler.new(on_select: lambda { raise "scheduler crashed" })
        Fiber.set_scheduler(broken_scheduler)
        Fiber.schedule do
          Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=150", "Administrator", "password")
        rescue Error::CouchbaseError
          nil
        end
        assert_raises(RuntimeError) { Fiber.set_scheduler(nil) }

        errors = []
        with_scheduler do
          3.times do
            Fiber.schedule do
              Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=120", "Administrator", "password")
            rescue Error::CouchbaseError => e
              errors << e
            end
          end
        end

        assert_equal 3, errors.size
      end
    end

    def test_promoted_sole_follower_retains_single_leader_when_new_op_arrives
      with_silent_tcp_server do |port|
        short_ops_done = 0
        long_op_done = false

        with_scheduler do
          Fiber.schedule do
            begin
              Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=60", "Administrator", "password")
            rescue Error::CouchbaseError
              short_ops_done += 1
            end

            sleep(0.02)

            begin
              Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=100", "Administrator", "password")
            rescue Error::CouchbaseError
              short_ops_done += 1
            end
          end

          Fiber.schedule do
            Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=200", "Administrator", "password")
          rescue Error::CouchbaseError
            long_op_done = true
          end
        end

        assert_equal 2, short_ops_done
        assert long_op_done, "Promoted sole follower must remain the sole leader and complete"
      end
    end

    def test_unblock_error_propagates_and_follower_still_completes
      with_silent_tcp_server do |port|
        raised_once = false
        leader_error = nil
        follower_done = false

        on_unblock = lambda do |_fiber|
          next if raised_once

          raised_once = true
          raise "unblock failed"
        end

        with_scheduler(on_unblock: on_unblock) do
          Fiber.schedule do
            Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=300", "Administrator", "password")
          rescue RuntimeError => e
            leader_error = e
          rescue Error::CouchbaseError
            nil
          end

          Fiber.schedule do
            Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=50", "Administrator", "password")
          rescue Error::CouchbaseError
            follower_done = true
          end
        end

        assert raised_once
        assert_equal "unblock failed", leader_error&.message
        assert follower_done, "Follower must still finish after an initial unblock failure"
      end
    end

    def test_repeated_follower_waits_under_long_leader_do_not_grow_waiters
      with_silent_tcp_server do |port|
        leader_done = false
        follower_ops = 0
        max_waiters = 0

        with_scheduler do
          Fiber.schedule do
            Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=350", "Administrator", "password")
          rescue Error::CouchbaseError
            leader_done = true
          end

          Fiber.schedule do
            5.times do
              begin
                Cluster.connect("couchbase://127.0.0.1:#{port}?bootstrap_timeout=30", "Administrator", "password")
              rescue Error::CouchbaseError
                follower_ops += 1
              end
              hub = Thread.current.instance_variable_get(:@__couchbase_scheduler_hub)
              waiters = hub&.instance_variable_get(:@waiters)
              max_waiters = [max_waiters, waiters.size].max if waiters
            end
          end
        end

        assert leader_done
        assert_equal 5, follower_ops
        assert_operator max_waiters, :<=, 1
      end
    end

    private

    def with_scheduler(on_select: nil, on_unblock: nil)
      scheduler = TestFiberScheduler.new(on_select: on_select, on_unblock: on_unblock)
      Fiber.set_scheduler(scheduler)
      yield scheduler
    ensure
      Fiber.set_scheduler(nil)
    end

    def with_silent_tcp_server
      server = TCPServer.new("127.0.0.1", 0)
      port = server.addr[1]
      accepted = []
      acceptor = Thread.new do # rubocop:disable ThreadSafety/NewThread
        loop { accepted << server.accept }
      rescue IOError, Errno::EBADF
        nil
      end
      yield port
    ensure
      server&.close
      accepted&.each do |sock|
        sock.close
      rescue IOError
        nil
      end
      acceptor&.kill
      acceptor&.join(1)
    end

    def open_fd_count
      dir = if File.directory?("/proc/self/fd")
              "/proc/self/fd"
            elsif File.directory?("/dev/fd")
              "/dev/fd"
            end
      return nil unless dir

      Dir.children(dir).size
    end
  end
end
