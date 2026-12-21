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

require "fileutils"
require "json"
require "optparse"

begin
  require "reline"
rescue LoadError
  # Fall back to standard IO when reline is unavailable.
end

module ConversationalQueryChatDemo
  REDACTED_CONFIG_FIELDS = [:password, :api_key, :capella_password, :endpoint].freeze

  Config = Struct.new(
    :connection_string,
    :username,
    :password,
    :keyspace_specs,
    :provider,
    :model_name,
    :endpoint,
    :output_token_limit,
    :moderation,
    :api_key,
    :credential_name,
    :capella_email,
    :capella_password,
    :capella_org_id,
    :handle_file,
    :execute,
    :output,
    :hint,
    :use_knowledge,
    :timeout,
    :inactivity_timeout,
    :max_rows,
    keyword_init: true,
  ) do
    def inspect
      attrs = to_h.map do |key, value|
        shown = REDACTED_CONFIG_FIELDS.include?(key) && !value.nil? ? "[REDACTED]" : value.inspect
        "#{key}=#{shown}"
      end
      "#<#{self.class} #{attrs.join(' ')}>"
    end
    alias_method :to_s, :inspect
  end

  OUTPUT_MODES = {
    "sqlpp" => :sqlpp,
    "fts_sqlpp" => :fts_sqlpp,
    "js_udf" => :js_udf,
  }.freeze

  DEFAULT_KEYSPACE = "travel-sample.inventory.hotel"
  DEFAULT_MAX_ROWS = 20

  class CLIError < StandardError; end

  class OptionParsing
    def self.parse(argv, env = ENV)
      new(env).parse(argv)
    end

    def self.parse_keyspace_tuple(spec)
      parts = spec.split(".", -1)
      case parts.size
      when 1
        bucket = parts[0]
        raise CLIError, "Invalid keyspace #{spec.inspect}: bucket name cannot be empty" if bucket.empty?

        [bucket, "_default", "_default"]
      when 3
        raise CLIError, "Invalid keyspace #{spec.inspect}: expected bucket.scope.collection" if parts.any?(&:empty?)

        parts
      else
        raise CLIError, "Invalid keyspace #{spec.inspect}: expected bucket or bucket.scope.collection"
      end
    end

    def self.parse_max_rows(raw)
      str = raw.to_s.strip.downcase
      return nil if %w[all 0].include?(str)

      value = Integer(str, 10)
      raise CLIError, "--max-rows must be a non-negative integer or 'all'" if value.negative?

      value
    rescue ArgumentError
      raise CLIError, "Invalid --max-rows value #{raw.inspect}: expected a non-negative integer or 'all'"
    end

    def initialize(env = ENV)
      @env = env
    end

    def parse(argv)
      config = default_config(@env)
      cli_keyspaces = []

      parser = OptionParser.new do |opts|
        opts.banner = "Usage: #{$PROGRAM_NAME} [options]"
        opts.separator ""
        opts.separator "Interactive IRB-style CLI chat backed by Couchbase Conversational Query."
        opts.separator ""
        opts.separator "Cluster options:"

        opts.on("-c", "--connection-string URL", "Cluster connection string (env: CB_CONNECTION_STRING)") do |v|
          config.connection_string = v
        end
        opts.on("-u", "--username USER", "Cluster username (env: CB_USERNAME)") do |v|
          config.username = v
        end
        opts.on("-p", "--password PASS", "Cluster password (env: CB_PASSWORD)") do |v|
          config.password = v
        end
        opts.on("-k", "--keyspace SPEC",
                "Target keyspace as bucket.scope.collection or bucket; repeatable (env: CB_KEYSPACES)") do |v|
          cli_keyspaces.concat(split_keyspaces(v))
        end

        opts.separator ""
        opts.separator "Model options:"

        opts.on("--provider NAME", "Model provider, e.g. openai, anthropic, google (env: CB_LLM_PROVIDER)") do |v|
          config.provider = v
        end
        opts.on("-m", "--model NAME", "Model name, e.g. gpt-4o-mini (env: CB_LLM_MODEL)") do |v|
          config.model_name = v
        end
        opts.on("--endpoint URL", "Custom provider endpoint URL (env: CB_LLM_ENDPOINT)") do |v|
          config.endpoint = v
        end
        opts.on("--output-token-limit N", Integer, "Maximum output tokens (env: CB_LLM_OUTPUT_TOKEN_LIMIT)") do |v|
          config.output_token_limit = v
        end
        opts.on("--[no-]moderation", "Enable or disable model moderation (env: CB_LLM_MODERATION)") do |v|
          config.moderation = v
        end

        opts.separator ""
        opts.separator "Model credential options (choose at most one method):"

        opts.on("--api-key KEY", "Provider API key (env: CB_LLM_API_KEY)") do |v|
          config.api_key = v
        end
        opts.on("--credential-name NAME", "Named credential in Query credential store (env: CB_LLM_CREDENTIAL_NAME)") do |v|
          config.credential_name = v
        end
        opts.on("--capella-email EMAIL", "Capella iQ account email (env: CB_CAPELLA_EMAIL)") do |v|
          config.capella_email = v
        end
        opts.on("--capella-password PASS", "Capella iQ account password (env: CB_CAPELLA_PASSWORD)") do |v|
          config.capella_password = v
        end
        opts.on("--capella-org-id ID", "Capella iQ organization ID (env: CB_CAPELLA_ORG_ID)") do |v|
          config.capella_org_id = v
        end

        opts.separator ""
        opts.separator "Chat and query options:"

        opts.on("--handle-file PATH", "Load or persist chat handle JSON at PATH (env: CB_CHAT_HANDLE_FILE)") do |v|
          config.handle_file = v
        end
        opts.on("--[no-]execute", "Execute generated statements automatically (default: true; env: CB_EXECUTE)") do |v|
          config.execute = v
        end
        opts.on("--output MODE", OUTPUT_MODES.keys, "Output kind: #{OUTPUT_MODES.keys.join(', ')} (env: CB_OUTPUT)") do |v|
          config.output = OUTPUT_MODES.fetch(v)
        end
        opts.on("--hint TEXT", "Initial prompt hint sent on each turn (env: CB_HINT)") do |v|
          config.hint = v
        end
        opts.on("--[no-]use-knowledge", "Include Knowledge entries (env: CB_USE_KNOWLEDGE)") do |v|
          config.use_knowledge = v
        end
        opts.on("--timeout MS", Integer, "Per-operation timeout in milliseconds (env: CB_TIMEOUT)") do |v|
          config.timeout = v
        end
        opts.on("--inactivity-timeout MS", Integer, "Chat inactivity timeout in milliseconds (env: CB_INACTIVITY_TIMEOUT)") do |v|
          config.inactivity_timeout = v
        end
        opts.on("--max-rows N", "Maximum rows printed per turn, or 'all' (default: #{DEFAULT_MAX_ROWS}; env: CB_MAX_ROWS)") do |v|
          config.max_rows = self.class.parse_max_rows(v)
        end
        opts.on("-h", "--help", "Show this help message") do
          puts opts
          exit 0
        end
      end

      remaining = parser.parse(argv)
      raise CLIError, "Unexpected arguments: #{remaining.join(' ')}" unless remaining.empty?

      config.keyspace_specs = cli_keyspaces unless cli_keyspaces.empty?
      validate!(config)
      config
    rescue OptionParser::ParseError => e
      raise CLIError, e.message
    end

    def default_config(env)
      raw_keyspaces = env["CB_KEYSPACES"]
      keyspace_specs = raw_keyspaces && !raw_keyspaces.strip.empty? ? split_keyspaces(raw_keyspaces) : [DEFAULT_KEYSPACE]

      Config.new(
        connection_string: env_string(env, "CB_CONNECTION_STRING") || "couchbase://localhost",
        username: env_string(env, "CB_USERNAME") || "Administrator",
        password: env_string(env, "CB_PASSWORD") || "password",
        keyspace_specs: keyspace_specs,
        provider: env_string(env, "CB_LLM_PROVIDER"),
        model_name: env_string(env, "CB_LLM_MODEL"),
        endpoint: env_string(env, "CB_LLM_ENDPOINT"),
        output_token_limit: env_integer(env, "CB_LLM_OUTPUT_TOKEN_LIMIT"),
        moderation: env_boolean(env, "CB_LLM_MODERATION"),
        api_key: env_string(env, "CB_LLM_API_KEY"),
        credential_name: env_string(env, "CB_LLM_CREDENTIAL_NAME"),
        capella_email: env_string(env, "CB_CAPELLA_EMAIL"),
        capella_password: env_string(env, "CB_CAPELLA_PASSWORD"),
        capella_org_id: env_string(env, "CB_CAPELLA_ORG_ID"),
        handle_file: env_string(env, "CB_CHAT_HANDLE_FILE"),
        execute: env_string(env, "CB_EXECUTE") ? env_boolean(env, "CB_EXECUTE") : true,
        output: env_output_mode(env, "CB_OUTPUT"),
        hint: env_string(env, "CB_HINT"),
        use_knowledge: env_boolean(env, "CB_USE_KNOWLEDGE"),
        timeout: env_integer(env, "CB_TIMEOUT"),
        inactivity_timeout: env_integer(env, "CB_INACTIVITY_TIMEOUT"),
        max_rows: env_string(env, "CB_MAX_ROWS") ? self.class.parse_max_rows(env["CB_MAX_ROWS"]) : DEFAULT_MAX_ROWS,
      )
    end

    def validate!(config)
      validate_connection_string!(config.connection_string)
      validate_credentials!(config)
      validate_positive_integer!("--output-token-limit", config.output_token_limit)
      validate_positive_integer!("--timeout", config.timeout)
      validate_positive_integer!("--inactivity-timeout", config.inactivity_timeout)
      config.keyspace_specs.each { |spec| self.class.parse_keyspace_tuple(spec) }
    end

    def validate_connection_string!(connection_string)
      return unless connection_string.match?(/\A(?:[a-z][a-z0-9+.-]*:\/\/)?[^?]*@/i)

      raise CLIError,
            "Connection string must not embed credentials; use --username/--password or CB_USERNAME/CB_PASSWORD instead"
    end

    def validate_credentials!(config)
      capella_fields = [config.capella_email, config.capella_password, config.capella_org_id]
      capella_present = capella_fields.any?
      if capella_present && capella_fields.any?(&:nil?)
        raise CLIError, "Capella credentials require --capella-email, --capella-password, and --capella-org-id together"
      end

      methods = []
      methods << "API key" if config.api_key
      methods << "credential store" if config.credential_name
      methods << "Capella iQ" if capella_present
      return unless methods.size > 1

      raise CLIError, "Specify only one credential method (got: #{methods.join(', ')})"
    end

    def validate_positive_integer!(flag, value)
      return if value.nil?
      raise CLIError, "#{flag} must be a positive integer" unless value.is_a?(Integer) && value.positive?
    end

    def split_keyspaces(raw)
      raw.split(",").map(&:strip).reject(&:empty?)
    end

    def env_string(env, key)
      val = env[key]
      return nil if val.nil? || val.empty?

      val
    end

    def env_integer(env, key)
      val = env_string(env, key)
      return nil if val.nil?

      Integer(val, 10)
    rescue ArgumentError
      raise CLIError, "Environment variable #{key} must be an integer (got #{val.inspect})"
    end

    def env_boolean(env, key)
      val = env_string(env, key)
      return nil if val.nil?

      case val.downcase
      when "1", "true", "yes", "on"
        true
      when "0", "false", "no", "off"
        false
      else
        raise CLIError, "Environment variable #{key} must be a boolean (got #{val.inspect})"
      end
    end

    def env_output_mode(env, key)
      val = env_string(env, key)
      return nil if val.nil?

      OUTPUT_MODES.fetch(val.downcase) do
        raise CLIError, "Environment variable #{key} must be one of #{OUTPUT_MODES.keys.join(', ')} (got #{val.inspect})"
      end
    end
  end

  module Formatting
    module_function

    def format_duration_ns(nanoseconds)
      return nil if nanoseconds.nil?

      ms = nanoseconds / 1_000_000.0
      if ms >= 1000.0
        format("%.2fs", ms / 1000.0)
      else
        format("%.1fms", ms)
      end
    end

    def format_tokens(usage)
      return nil if usage.nil?

      parts = []
      parts << "in=#{usage.prompt_tokens}" unless usage.prompt_tokens.nil?
      parts << "out=#{usage.completion_tokens}" unless usage.completion_tokens.nil?
      parts << "total=#{usage.total_tokens}" unless usage.total_tokens.nil?
      parts.empty? ? nil : parts.join("/")
    end

    def handle_id_and_owner(handle)
      parsed = JSON.parse(handle.to_json)
      [parsed["chatId"], parsed["owner"]]
    end
  end

  class Session
    COMMANDS = [
      ["/help", "Show available commands and current settings"],
      ["/sql", "Print the last generated SQL++ statement"],
      ["/meta", "Show metadata and token usage for the last turn"],
      ["/execute [on|off]", "Toggle automatic execution of generated statements"],
      ["/hint [text|clear]", "Show, set, or clear the prompt hint"],
      ["/output [sqlpp|fts_sqlpp|js_udf|default]", "Show or set the desired output kind"],
      ["/rows [N|all]", "Show or set maximum rows printed per turn"],
      ["/once <prompt>", "Run a stateless one-shot query outside the chat"],
      ["/pause [summarize]", "Pause and save the chat on the server"],
      ["/resume", "Resume a paused chat"],
      ["/handle [path]", "Print the current chat handle JSON, or write it to path"],
      ["/new", "End the current chat and start a new one"],
      ["/exit", "End a live chat (or keep a paused one) and exit"],
    ].freeze

    def initialize(config, cluster:, input: $stdin, output: $stdout, use_reline: nil)
      @config = config
      @cluster = cluster
      @cq = cluster.conversational_query
      @input = input
      @output = output
      @use_reline = use_reline.nil? ? (defined?(Reline) && @input.tty?) : use_reline
      @keyspaces = build_keyspaces(config)
      @model = build_model(config)
      @credential = build_credential(config)
      @chat = nil
      @state = :none
      @turn = 0
      @last_result = nil
      @execute = config.execute
      @output_mode = config.output
      @hint = config.hint
      @max_rows = config.max_rows
    end

    def run
      start_or_attach_chat
      print_banner
      repl_loop
    ensure
      cleanup_chat
    end

    private

    def build_keyspaces(config)
      config.keyspace_specs.map do |spec|
        bucket, scope, collection = OptionParsing.parse_keyspace_tuple(spec)
        Couchbase::ConversationalKeyspace.new(bucket, scope, collection)
      end
    end

    def build_model(config)
      fields = {
        provider: config.provider,
        name: config.model_name,
        endpoint: config.endpoint,
        output_token_limit: config.output_token_limit,
        moderation: config.moderation,
      }.compact
      return nil if fields.empty?

      Couchbase::Options::ConversationalModel(**fields)
    end

    def build_credential(config)
      if config.api_key
        Couchbase::ConversationalModelCredential.api_key(config.api_key)
      elsif config.credential_name
        Couchbase::ConversationalModelCredential.credential_store(config.credential_name)
      elsif config.capella_email
        Couchbase::ConversationalModelCredential.capella(
          config.capella_email,
          config.capella_password,
          config.capella_org_id,
        )
      end
    end

    def start_or_attach_chat
      if @config.handle_file && File.exist?(@config.handle_file)
        attach_from_file(@config.handle_file)
      else
        begin_new_chat
      end
    end

    def begin_new_chat
      opts = Couchbase::Options::ConversationalBeginChat(
        model: @model,
        credential: @credential,
        inactivity_timeout: @config.inactivity_timeout,
        use_knowledge: @config.use_knowledge,
        timeout: @config.timeout,
      )
      @chat = @cq.begin_chat(@keyspaces, opts)
      @state = :live
      @turn = 0
      @last_result = nil
      persist_handle_if_configured
    end

    def attach_from_file(path)
      raw_json = File.read(path).strip
      handle = Couchbase::ConversationalQueryChatHandle.from_json(raw_json)
      opts = Couchbase::Options::ConversationalAttachChat(
        model: @model,
        credential: @credential,
      )
      @chat = @cq.attach_chat(handle, opts)
      chat_id, owner = Formatting.handle_id_and_owner(@chat.handle)
      if owner.nil?
        begin
          @chat.resume(Couchbase::Options::ConversationalResume(timeout: @config.timeout))
          @state = :live
          @output.puts "Resumed paused chat #{chat_id} from #{path}"
        ensure
          persist_handle_if_configured
        end
      else
        @state = :live
        @output.puts "Attached to live chat #{chat_id} from #{path}"
      end
    end

    def print_banner
      chat_id, = Formatting.handle_id_and_owner(@chat.handle)
      sdk_version = defined?(Couchbase::VERSION) ? " (Ruby SDK #{Couchbase::VERSION[:sdk]})" : ""
      @output.puts "Couchbase Conversational Query Chat#{sdk_version}"
      @output.puts "  Cluster:    #{@config.connection_string}"
      @output.puts "  Keyspaces:  #{@keyspaces.map { |k| "#{k.bucket_name}.#{k.scope_name}.#{k.collection_name}" }.join(', ')}"
      @output.puts "  Model:      #{@model ? @model.inspect : '(server default)'}"
      @output.puts "  Credential: #{@credential ? @credential.inspect : '(server default)'}"
      @output.puts "  Chat ID:    #{chat_id}"
      @output.puts "Type a question in plain English, or /help for commands."
      @output.puts ""
    end

    def repl_loop
      loop do
        line = read_line
        break if line.nil?

        text = line.strip
        next if text.empty?

        begin
          if text.start_with?("/")
            break if handle_command(text) == :exit
          else
            handle_prompt(text)
          end
        rescue Interrupt
          @output.puts "\nInterrupted. Chat is still #{@state}."
        end
      end
    end

    def read_line
      prompt = format("cq(%<state>s):%<turn>03d> ", state: @state, turn: @turn + 1)
      if @use_reline
        Reline.readline(prompt, true)
      elsif @input.tty?
        @output.print(prompt)
        @output.flush
        @input.gets&.chomp
      else
        line = @input.gets&.chomp
        @output.puts "#{prompt}#{line}" unless line.nil?
        line
      end
    rescue Interrupt
      @output.puts ""
      ""
    end

    def handle_prompt(prompt)
      unless @state == :live
        @output.puts "Chat is #{@state}. Use /resume to continue or /new to start a new chat."
        return
      end

      options = build_ask_options
      result = @chat.ask(prompt, options)
      @turn += 1
      @last_result = result
      render_result(result)
    rescue Couchbase::Error::ConversationalChatCurrentlyUnavailable => e
      @state = :paused
      @output.puts "Chat is currently unavailable on its Query node: #{e.message}"
      @output.puts "Run /resume to reload it, or /new to start a fresh chat."
    rescue Couchbase::Error::CouchbaseError, ArgumentError => e
      @output.puts "Error (#{e.class}): #{e.message}"
    end

    def handle_command(line)
      command, arg = line.split(/\s+/, 2)
      case command
      when "/help", "/?"
        print_help
      when "/sql"
        print_last_sql
      when "/meta"
        print_last_meta
      when "/execute"
        handle_execute_command(arg)
      when "/hint"
        handle_hint_command(arg)
      when "/output"
        handle_output_command(arg)
      when "/rows"
        handle_rows_command(arg)
      when "/once"
        handle_once_command(arg)
      when "/pause"
        handle_pause_command(arg)
      when "/resume"
        handle_resume_command
      when "/handle"
        handle_handle_command(arg)
      when "/new"
        handle_new_command
      when "/exit", "/quit"
        return :exit
      else
        @output.puts "Unknown command #{command.inspect}. Type /help for available commands."
      end
      nil
    rescue Couchbase::Error::CouchbaseError, ArgumentError, CLIError, SystemCallError => e
      @output.puts "Error (#{e.class}): #{e.message}"
      nil
    end

    def print_help
      @output.puts "Commands:"
      width = COMMANDS.map { |cmd, _| cmd.length }.max
      COMMANDS.each do |cmd, desc|
        @output.puts format("  %-#{width}s  %s", cmd, desc)
      end
      @output.puts ""
      @output.puts "Current settings:"
      @output.puts "  state=#{@state} execute=#{@execute} output=#{@output_mode || 'default'} " \
                   "max_rows=#{@max_rows || 'all'} hint=#{@hint.inspect}"
    end

    def print_last_sql
      if @last_result.nil? || @last_result.generated_statement.nil?
        @output.puts "(no generated statement yet)"
        return
      end

      @output.puts @last_result.generated_statement
    end

    def print_last_meta
      if @last_result.nil?
        @output.puts "(no results yet)"
        return
      end

      meta = @last_result.meta_data
      @output.puts "Status:      #{meta.status}"
      @output.puts "Request ID:  #{meta.request_id}"
      @output.puts "Executed:    #{meta.generated_statement_executed}" unless meta.generated_statement_executed.nil?
      if meta.natural_language_processing_time
        @output.puts "NLP time:    #{Formatting.format_duration_ns(meta.natural_language_processing_time)}"
      end
      if meta.metrics
        @output.puts "Elapsed:     #{Formatting.format_duration_ns(meta.metrics.elapsed_time)}"
        @output.puts "Execution:   #{Formatting.format_duration_ns(meta.metrics.execution_time)}"
        @output.puts "Result rows: #{meta.metrics.result_count}"
      end
      req_tokens = Formatting.format_tokens(meta.request_tokens)
      chat_tokens = Formatting.format_tokens(meta.chat_tokens)
      @output.puts "Turn tokens: #{req_tokens}" if req_tokens
      @output.puts "Chat tokens: #{chat_tokens}" if chat_tokens
      meta.warnings.each do |w|
        @output.puts "Warning #{w.code}: #{w.message}"
      end
    end

    def handle_execute_command(arg)
      if arg.nil?
        @output.puts "execute=#{@execute}"
        return
      end

      case arg.strip.downcase
      when "on", "true", "1"
        @execute = true
      when "off", "false", "0"
        @execute = false
      else
        @output.puts "Usage: /execute [on|off]"
        return
      end
      @output.puts "execute=#{@execute}"
    end

    def handle_hint_command(arg)
      if arg.nil?
        @output.puts "hint=#{@hint.inspect}"
      elsif arg.strip.downcase == "clear"
        @hint = nil
        @output.puts "Hint cleared."
      else
        @hint = arg
        @output.puts "Hint set to #{@hint.inspect}."
      end
    end

    def handle_output_command(arg)
      if arg.nil?
        @output.puts "output=#{@output_mode || 'default'}"
        return
      end

      normalized = arg.strip.downcase
      if normalized == "default"
        @output_mode = nil
      elsif OUTPUT_MODES.key?(normalized)
        @output_mode = OUTPUT_MODES.fetch(normalized)
      else
        @output.puts "Usage: /output [#{OUTPUT_MODES.keys.join('|')}|default]"
        return
      end
      @output.puts "output=#{@output_mode || 'default'}"
    end

    def handle_rows_command(arg)
      if arg.nil?
        @output.puts "max_rows=#{@max_rows || 'all'}"
        return
      end

      @max_rows = OptionParsing.parse_max_rows(arg)
      @output.puts "max_rows=#{@max_rows || 'all'}"
    end

    def handle_once_command(prompt)
      if prompt.nil? || prompt.strip.empty?
        @output.puts "Usage: /once <prompt>"
        return
      end

      options = Couchbase::Options::ConversationalQuery(
        model: @model,
        credential: @credential,
        hint: @hint,
        execute: @execute,
        output: @output_mode,
        use_knowledge: @config.use_knowledge,
        metrics: true,
        timeout: @config.timeout,
      )
      result = @cq.query(prompt, @keyspaces, options)
      @last_result = result
      render_result(result)
    end

    def handle_pause_command(arg)
      unless @state == :live
        @output.puts "Chat is not live (current state: #{@state})."
        return
      end

      summarize = case arg&.strip&.downcase
                  when nil, ""
                    nil
                  when "summarize", "true", "on"
                    true
                  when "false", "off"
                    false
                  else
                    @output.puts "Usage: /pause [summarize]"
                    return
                  end

      @chat.pause(Couchbase::Options::ConversationalPause(summarize: summarize, timeout: @config.timeout))
      @state = :paused
      handle_json = @chat.handle.to_json
      persist_handle_if_configured
      @output.puts "Chat paused."
      @output.puts "Handle: #{handle_json}"
      @output.puts "Saved handle to #{@config.handle_file}" if @config.handle_file
    end

    def handle_resume_command
      if @chat.nil? || @state == :ended
        @output.puts "No chat to resume. Use /new to start a new chat."
        return
      end
      if @state == :live
        @output.puts "Chat is already live."
        return
      end

      _, previous_owner = Formatting.handle_id_and_owner(@chat.handle)
      resumed = false
      begin
        @chat.resume(Couchbase::Options::ConversationalResume(timeout: @config.timeout))
        resumed = true
        chat_id, = Formatting.handle_id_and_owner(@chat.handle)
        @output.puts "Chat #{chat_id} resumed."
      ensure
        # A timeout after activation assigns a new handle owner; a failed resume that clears or leaves a stale owner stays paused.
        _, current_owner = Formatting.handle_id_and_owner(@chat.handle)
        live_now = resumed || (!current_owner.nil? && current_owner != previous_owner)
        @state = live_now ? :live : :paused
        persist_handle_if_configured
      end
    end

    def handle_handle_command(path)
      if @chat.nil? || @state == :ended
        @output.puts "No active handle (chat state: #{@state})."
        return
      end

      handle_json = @chat.handle.to_json
      if path && !path.strip.empty?
        write_handle_file(path.strip, handle_json)
        @output.puts "Wrote handle to #{path.strip}"
      else
        @output.puts handle_json
      end
    end

    def handle_new_command
      if @state == :paused && @chat
        @output.puts "Previous chat remains paused on the server (Handle: #{@chat.handle.to_json})."
      else
        end_live_chat(quiet: true, raise_on_error: true)
      end
      begin_new_chat
      chat_id, = Formatting.handle_id_and_owner(@chat.handle)
      @output.puts "Started new chat #{chat_id}."
    end

    def build_ask_options
      Couchbase::Options::ConversationalAsk(
        hint: @hint,
        execute: @execute,
        output: @output_mode,
        metrics: true,
        timeout: @config.timeout,
      )
    end

    def render_result(result)
      meta = result.meta_data
      if result.generated_statement && !result.generated_statement.empty?
        @output.puts "SQL++:"
        result.generated_statement.each_line do |sql_line|
          @output.puts "  #{sql_line.rstrip}"
        end
      end

      rows = result.rows.to_a
      if meta.generated_statement_executed == false
        @output.puts "(statement not executed)"
      elsif rows.empty?
        @output.puts "(0 rows)"
      else
        limit = @max_rows || rows.size
        rows.first(limit).each_with_index do |row, idx|
          @output.puts format("  %<index>d. %<row>s", index: idx + 1, row: JSON.generate(row))
        end
        @output.puts "  ... (showing #{limit} of #{rows.size} rows; use /rows all to show more)" if rows.size > limit
      end

      summary = ["status=#{meta.status}"]
      if meta.natural_language_processing_time
        nlp = Formatting.format_duration_ns(meta.natural_language_processing_time)
        summary << "nlp=#{nlp}"
      end
      summary << "exec=#{Formatting.format_duration_ns(meta.metrics.execution_time)}" if meta.metrics&.execution_time
      summary << "rows=#{rows.size}" if meta.generated_statement_executed != false
      if meta.request_tokens&.total_tokens
        token_info = "tokens=#{meta.request_tokens.total_tokens}"
        token_info += " (chat=#{meta.chat_tokens.total_tokens})" if meta.chat_tokens&.total_tokens
        summary << token_info
      end
      @output.puts "[#{summary.join(' | ')}]"

      meta.warnings.each do |warning|
        @output.puts "Warning #{warning.code}: #{warning.message}"
      end
      @output.puts ""
    end

    def persist_handle_if_configured
      return unless @config.handle_file && @chat && @state != :ended

      write_handle_file(@config.handle_file, @chat.handle.to_json)
    end

    def write_handle_file(path, handle_json)
      dir = File.dirname(path)
      FileUtils.mkdir_p(dir) unless dir == "."
      File.write(path, "#{handle_json}\n", perm: 0o600)
      File.chmod(0o600, path) unless Gem.win_platform?
    end

    def end_live_chat(quiet: false, raise_on_error: false)
      return unless @chat && @state == :live

      @chat.end(Couchbase::Options::ConversationalEnd(timeout: @config.timeout))
      @state = :ended
      FileUtils.rm_f(@config.handle_file) if @config.handle_file
      @output.puts "Ended chat." unless quiet
    rescue Couchbase::Error::CouchbaseError => e
      raise if raise_on_error

      @output.puts "Warning: failed to end chat cleanly: #{e.message}" unless quiet
    end

    def cleanup_chat
      case @state
      when :live
        end_live_chat
      when :paused
        handle_json = @chat.handle.to_json
        persist_handle_if_configured
        @output.puts "Chat remains paused on the server."
        @output.puts "Handle: #{handle_json}"
        @output.puts "Resume later with: --handle-file #{@config.handle_file}" if @config.handle_file
      end
    rescue Couchbase::Error::CouchbaseError => e
      @output.puts "Warning during cleanup: #{e.message}"
    end
  end

  module_function

  def run(argv = ARGV, env = ENV)
    begin
      config = OptionParsing.parse(argv, env)
    rescue CLIError => e
      warn "Error: #{e.message}"
      warn "Run with --help for usage."
      exit 2
    end

    require "couchbase"
    run_with_sdk(config)
  end

  def run_with_sdk(config)
    cluster_options = Couchbase::Options::Cluster.new
    cluster_options.authenticate(config.username, config.password)
    cluster = Couchbase::Cluster.connect(config.connection_string, cluster_options)
    begin
      Session.new(config, cluster: cluster).run
    ensure
      cluster&.disconnect
    end
  rescue Couchbase::Error::FeatureNotAvailable => e
    warn "Conversational Query is not available on this cluster: #{e.message}"
    warn "Verify that the cluster runs Couchbase Server 8.5+ with the Query service over couchbase:// or couchbases://."
    exit 1
  rescue Couchbase::Error::InvalidArgument => e
    warn "Invalid configuration or handle: #{e.message}"
    exit 2
  rescue Couchbase::Error::CouchbaseError, SystemCallError => e
    warn "Error (#{e.class}): #{e.message}"
    exit 1
  rescue Interrupt
    warn "\nInterrupted."
    exit 130
  end
end

ConversationalQueryChatDemo.run if __FILE__ == $PROGRAM_NAME
