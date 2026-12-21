# Conversational Query CLI Chat Demo

An IRB-style terminal chat built on Couchbase Conversational Query (`Cluster#conversational_query`).
[`chat.rb`](chat.rb) is self-contained and uses only the `couchbase` gem and the Ruby standard library.

## Table of Contents

- [Quick Start](#quick-start)
- [Prerequisites](#prerequisites)
- [Cluster Setup](#cluster-setup)
- [SDK Setup](#sdk-setup)
- [Model Providers](#model-providers)
  - [Local and Free Providers](#local-and-free-providers)
  - [Managed and Paid Providers](#managed-and-paid-providers)
  - [Note on GitHub Models](#note-on-github-models)
- [Interactive Usage](#interactive-usage)
  - [Example Session](#example-session)
  - [Multiple Keyspaces](#multiple-keyspaces)
  - [Persisting and Resuming Chats](#persisting-and-resuming-chats)
  - [Slash Commands](#slash-commands)
- [Configuration Reference](#configuration-reference)
- [Troubleshooting](#troubleshooting)

## Quick Start

1. Confirm your Couchbase Server 8.5+ cluster has `travel-sample` loaded and allows outbound HTTP to your model endpoint ([Cluster Setup](#cluster-setup)).
2. Install the `couchbase` gem or compile this checkout ([SDK Setup](#sdk-setup)).
3. Export your provider settings (for example OpenAI) and start the chat:

```bash
export CB_CONNECTION_STRING="couchbase://localhost"
export CB_USERNAME="Administrator"
export CB_PASSWORD="password"
export CB_LLM_PROVIDER="openai"
export CB_LLM_MODEL="gpt-4o-mini"
export CB_LLM_API_KEY="sk-..."

bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

If you installed the `couchbase` gem instead of cloning this repository, run `ruby chat.rb` directly.
Pass secrets via environment variables rather than CLI flags to keep them out of `ps` listings.
Inline `export` and `VAR=...` commands still enter shell history.
On shared shells, load secrets from a protected file or secret manager instead.
Use `couchbases://` (TLS) for non-local clusters so cluster passwords and API keys stay encrypted in transit.

## Prerequisites

- **Couchbase Server 8.5+** with Data, Index, and Query services running.
- **Classic protocol**: connect over `couchbase://` (local development) or `couchbases://` (recommended for remote clusters). The SDK rejects `couchbase2://` with `Couchbase::Error::FeatureNotAvailable`.
- **Ruby 3.2+** with the `couchbase` gem (3.10.0+) or a compiled checkout of this repository.
- **Model access**: a local OpenAI-compatible server (such as Ollama), a provider API key, a Query credential store entry, or Capella iQ credentials.

## Cluster Setup

### 1. Verify Conversational Query capability

Check that `clusterCapabilities.n1ql` includes `"conversationalQuery"`:

```bash
curl -sS -u Administrator:password \
  http://localhost:8091/pools/default/nodeServices \
  | ruby -rjson -e 'p JSON.parse($stdin.read).dig("clusterCapabilities", "n1ql")'
```

### 2. Load the `travel-sample` bucket

The script defaults to `travel-sample.inventory.hotel`.
Load `travel-sample` in the Couchbase Web Console (**Settings -> Sample Buckets**) or via REST:

```bash
curl -sS -u Administrator:password -X POST \
  http://localhost:8091/sampleBuckets/install \
  -d '["travel-sample"]'
```

Wait until the bucket finishes loading and its indexes come online.

### 3. Allow Query to reach your model provider

The Query service calls the model provider directly from the Couchbase server node.
Add your provider's base URL (listed in [Model Providers](#model-providers)) to Query's curl allowlist:

```bash
ALLOWED_URL="https://api.openai.com/"

curl -sS -u Administrator:password -X POST \
  -H "Content-Type: application/json" \
  http://localhost:8091/settings/querySettings/curlWhitelist \
  -d "{\"all_access\": false, \"allowed_urls\": [\"${ALLOWED_URL}\"]}"
```

Inspect the active allowlist at any time with:

```bash
curl -sS -u Administrator:password \
  http://localhost:8091/settings/querySettings/curlWhitelist
```

### 4. Reserve RAM for `/pause` and `/resume`

Pausing a chat stores its server-side state in the `QUERY_METADATA` bucket.
Couchbase Server creates `QUERY_METADATA` automatically on first pause if unallocated memory is available.
Leave at least 100 MiB of free Data RAM quota when testing `/pause` and `/resume`.

## SDK Setup

**From a repository checkout:**

```bash
bin/setup
bundle exec rake compile
bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb --help
```

**With an installed `couchbase` gem (3.10.0+):**

```bash
gem install couchbase -v '>= 3.10.0'
ruby examples/conversational_query_chat/chat.rb --help
```

## Model Providers

Any OpenAI-compatible provider works with `CB_LLM_PROVIDER="openai"` and `CB_LLM_MODERATION="false"`.
Allowlist the provider's base URL in Query (`ALLOWED_URL` in [Cluster Setup](#3-allow-query-to-reach-your-model-provider)) before launching the chat.
All commands below default to `couchbase://localhost` (`Administrator` / `password`); set `CB_CONNECTION_STRING`, `CB_USERNAME`, and `CB_PASSWORD` to override.

| Provider | Cost / Limits | `CB_LLM_ENDPOINT` | Example `CB_LLM_MODEL` | `curlWhitelist` Base URL |
| --- | --- | --- | --- | --- |
| Ollama (local) | Free, no account, no rate limits | `http://<host-ip>:11434/v1/chat/completions` | `qwen2.5-coder:7b` | `http://<host-ip>:11434/` |
| Google AI Studio | Free tier, no credit card | `https://generativelanguage.googleapis.com/v1beta/openai/chat/completions` | `gemini-2.5-flash` | `https://generativelanguage.googleapis.com/` |
| Groq | Free tier, fast inference | `https://api.groq.com/openai/v1/chat/completions` | `llama-3.3-70b-versatile` | `https://api.groq.com/` |
| OpenRouter | Free tier (`:free` router) | `https://openrouter.ai/api/v1/chat/completions` | `openrouter/free` | `https://openrouter.ai/` |
| OpenAI | Paid API key | Default (omit `CB_LLM_ENDPOINT`) | `gpt-4o-mini` | `https://api.openai.com/` |

### Local and Free Providers

#### Ollama (local, zero signup)

Bind Ollama to an interface reachable from the Couchbase Query node and pull a code-capable model.
On shared networks, bind to a specific bridge or host IP; `0.0.0.0` exposes Ollama on every interface:

```bash
OLLAMA_HOST=0.0.0.0 ollama serve &
ollama pull qwen2.5-coder:7b
```

Set `ALLOWED_URL="http://<host-ip>:11434/"` in `curlWhitelist`, then run the chat.
The `CB_HINT` below prevents `qwen2.5-coder` from emitting ` ```sql++` fences that Query rejects as a syntax error:

```bash
CB_LLM_PROVIDER="openai" \
CB_LLM_MODEL="qwen2.5-coder:7b" \
CB_LLM_ENDPOINT="http://<host-ip>:11434/v1/chat/completions" \
CB_LLM_API_KEY="ollama" \
CB_LLM_MODERATION="false" \
CB_HINT='Return only raw SQL++ inside a ```sql code fence (not ```sql++), with a newline after ```sql.' \
  bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

#### Google AI Studio (Gemini free tier)

Create a free API key at https://aistudio.google.com/ and allowlist `https://generativelanguage.googleapis.com/`.
Prompts on the free tier may be used by Google to improve models.

```bash
CB_LLM_PROVIDER="openai" \
CB_LLM_MODEL="gemini-2.5-flash" \
CB_LLM_ENDPOINT="https://generativelanguage.googleapis.com/v1beta/openai/chat/completions" \
CB_LLM_API_KEY="<your-gemini-api-key>" \
CB_LLM_MODERATION="false" \
  bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

#### Groq (free tier)

Create a free API key at https://console.groq.com/ and allowlist `https://api.groq.com/`:

```bash
CB_LLM_PROVIDER="openai" \
CB_LLM_MODEL="llama-3.3-70b-versatile" \
CB_LLM_ENDPOINT="https://api.groq.com/openai/v1/chat/completions" \
CB_LLM_API_KEY="gsk_..." \
CB_LLM_MODERATION="false" \
  bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

#### OpenRouter (free tier)

Create a free API key at https://openrouter.ai/settings/keys and allowlist `https://openrouter.ai/`:

```bash
CB_LLM_PROVIDER="openai" \
CB_LLM_MODEL="openrouter/free" \
CB_LLM_ENDPOINT="https://openrouter.ai/api/v1/chat/completions" \
CB_LLM_API_KEY="sk-or-v1-..." \
CB_LLM_MODERATION="false" \
  bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

### Managed and Paid Providers

#### OpenAI API key

Allowlist `https://api.openai.com/` and omit `CB_LLM_ENDPOINT`:

```bash
CB_LLM_PROVIDER="openai" \
CB_LLM_MODEL="gpt-4o-mini" \
CB_LLM_API_KEY="sk-..." \
  bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

#### Query credential store

Reference a named credential stored on the Query service instead of passing a raw key:

```bash
CB_LLM_PROVIDER="openai" \
CB_LLM_MODEL="gpt-4o-mini" \
CB_LLM_CREDENTIAL_NAME="my-openai-cred" \
  bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

#### Capella iQ

The SDK validates Capella iQ credentials against `--provider` and `--model` only.
Combining Capella credentials with `--endpoint`, `--output-token-limit`, or `--moderation` raises `Couchbase::Error::InvalidArgument`.

```bash
export CB_LLM_PROVIDER="openai"
export CB_LLM_MODEL="gpt-4o-mini"
export CB_CAPELLA_EMAIL="user@example.com"
export CB_CAPELLA_PASSWORD="..."
export CB_CAPELLA_ORG_ID="<organization-uuid>"

bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb
```

### Note on GitHub Models

GitHub retired GitHub Models (`models.github.ai` and `models.inference.ai.azure.com`) on July 30, 2026.
For a hosted catalog, use [Microsoft Azure AI Foundry](https://ai.azure.com/) with an OpenAI-compatible endpoint.
Alternatively, choose one of the active free providers above.

## Interactive Usage

### Example Session

```text
Couchbase Conversational Query Chat (Ruby SDK 3.10.0)
  Cluster:    couchbase://localhost
  Keyspaces:  travel-sample.inventory.hotel
  Model:      #<Couchbase::Options::ConversationalModel provider="openai" name="gpt-4o-mini" endpoint=nil output_token_limit=nil moderation=nil>
  Credential: #<Couchbase::ConversationalModelCredential api_key=[REDACTED]>
  Chat ID:    9f2e1c4a-...
Type a question in plain English, or /help for commands.

cq(live):001> Which 3 cities have the most hotels?
SQL++:
  SELECT city, COUNT(*) AS hotel_count
  FROM `travel-sample`.`inventory`.`hotel`
  WHERE city IS NOT MISSING
  GROUP BY city
  ORDER BY hotel_count DESC
  LIMIT 3
  1. {"city":"San Francisco","hotel_count":132}
  2. {"city":"London","hotel_count":67}
  3. {"city":"Paris","hotel_count":64}
[status=success | nlp=1.42s | exec=14.6ms | rows=3 | tokens=412 (chat=412)]

cq(live):002> Filter that to pet-friendly hotels only.
SQL++:
  SELECT city, COUNT(*) AS hotel_count
  FROM `travel-sample`.`inventory`.`hotel`
  WHERE city IS NOT MISSING AND pets_ok = true
  GROUP BY city
  ORDER BY hotel_count DESC
  LIMIT 3
  1. {"city":"San Francisco","hotel_count":65}
  2. {"city":"Paris","hotel_count":39}
  3. {"city":"London","hotel_count":37}
[status=success | nlp=1.18s | exec=11.3ms | rows=3 | tokens=468 (chat=880)]

cq(live):003> /execute off
execute=false
cq(live):003> Show hotels in Paris with free breakfast and Wi-Fi
SQL++:
  SELECT name, address
  FROM `travel-sample`.`inventory`.`hotel`
  WHERE city = "Paris" AND free_breakfast = true AND free_internet = true
(statement not executed)
[status=success | nlp=1.05s | tokens=509 (chat=1389)]

cq(live):004> /pause
Chat paused.
Handle: {"chatId":"9f2e1c4a-...","owner":null}
cq(paused):004> /exit
Chat remains paused on the server.
Handle: {"chatId":"9f2e1c4a-...","owner":null}
```

### Multiple Keyspaces

Pass `-k` repeatedly or set `CB_KEYSPACES` to a comma-separated list:

```bash
bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb \
  -k travel-sample.inventory.hotel \
  -k travel-sample.inventory.airline \
  -k travel-sample.inventory.airport
```

A single bucket name expands to `bucket._default._default`.

### Persisting and Resuming Chats

Pass `--handle-file` to a path you own to save chat handles (mode `0600` on POSIX) and reattach across runs:

```bash
# Session 1: run a few turns, then /pause and /exit
bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb \
  --handle-file ./cq-chat.json

# Session 2: reattaches from ./cq-chat.json and calls chat.resume automatically
bundle exec ruby -Ilib examples/conversational_query_chat/chat.rb \
  --handle-file ./cq-chat.json
```

Exiting while the chat is live calls `chat.end` and deletes the handle file.
Exiting after `/pause` keeps the chat persisted on the server and retains the handle file.

### Slash Commands

| Command | Action |
| --- | --- |
| `/help`, `/?` | Show commands and current session settings. |
| `/sql` | Print the generated SQL++ statement from the last turn. |
| `/meta` | Show status, request ID, timings, token usage, and warnings for the last turn. |
| `/execute [on\|off]` | Toggle whether Query executes generated statements. |
| `/hint [text\|clear]` | Show, set, or clear the prompt hint sent on each turn. |
| `/output [sqlpp\|fts_sqlpp\|js_udf\|default]` | Show or set the desired output kind. |
| `/rows [N\|all]` | Show or set the maximum number of rows printed per turn. |
| `/once <prompt>` | Run a stateless one-shot `ConversationalQuery#query` outside the chat history. |
| `/pause [summarize\|true\|false]` | Pause the chat on the server and print the updated handle JSON (`summarize`/`true`/`on` requests summarization; `false`/`off` disables it). |
| `/resume` | Resume a paused chat. |
| `/handle [path]` | Print the current chat handle JSON, or write it to `path`. |
| `/new` | End a live chat (or print the handle of a paused chat and leave it on the server) and begin a new chat. |
| `/exit`, `/quit` | Exit the REPL (ends a live chat; preserves a paused chat). |

## Configuration Reference

CLI flags override environment variables.

| CLI Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `-c`, `--connection-string URL` | `CB_CONNECTION_STRING` | `couchbase://localhost` | Cluster connection string. |
| `-u`, `--username USER` | `CB_USERNAME` | `Administrator` | Cluster username. |
| `-p`, `--password PASS` | `CB_PASSWORD` | `password` | Cluster password. |
| `-k`, `--keyspace SPEC` | `CB_KEYSPACES` | `travel-sample.inventory.hotel` | Target keyspace (`bucket.scope.collection` or `bucket`). Repeatable. |
| `--provider NAME` | `CB_LLM_PROVIDER` | Server default | Model provider identifier (for example `openai`). |
| `-m`, `--model NAME` | `CB_LLM_MODEL` | Server default | Model name (for example `gpt-4o-mini`). |
| `--endpoint URL` | `CB_LLM_ENDPOINT` | None | Custom provider endpoint URL. |
| `--output-token-limit N` | `CB_LLM_OUTPUT_TOKEN_LIMIT` | None | Maximum output tokens. |
| `--[no-]moderation` | `CB_LLM_MODERATION` | None | Enable or disable model moderation. |
| `--api-key KEY` | `CB_LLM_API_KEY` | None | Model provider API key. |
| `--credential-name NAME` | `CB_LLM_CREDENTIAL_NAME` | None | Named entry in Query's credential store. |
| `--capella-email EMAIL` | `CB_CAPELLA_EMAIL` | None | Capella iQ account email. |
| `--capella-password PASS` | `CB_CAPELLA_PASSWORD` | None | Capella iQ account password. |
| `--capella-org-id ID` | `CB_CAPELLA_ORG_ID` | None | Capella iQ organization ID. |
| `--handle-file PATH` | `CB_CHAT_HANDLE_FILE` | None | File path for saving and reattaching chat handle JSON. |
| `--[no-]execute` | `CB_EXECUTE` | `true` | Execute eligible generated statements. |
| `--output MODE` | `CB_OUTPUT` | None | Desired output kind (`sqlpp`, `fts_sqlpp`, or `js_udf`). |
| `--hint TEXT` | `CB_HINT` | None | Initial prompt hint. |
| `--[no-]use-knowledge` | `CB_USE_KNOWLEDGE` | None | Include Knowledge entries. |
| `--timeout MS` | `CB_TIMEOUT` | SDK default | Per-operation timeout in milliseconds. |
| `--inactivity-timeout MS` | `CB_INACTIVITY_TIMEOUT` | Server default | Chat inactivity timeout in milliseconds. |
| `--max-rows N` | `CB_MAX_ROWS` | `20` | Maximum rows printed per turn (`all` or `0` for unlimited). |

## Troubleshooting

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| `Couchbase::Error::FeatureNotAvailable` | Pre-8.5 server, missing Query service, or `couchbase2://` URI. | Connect over `couchbase://` or `couchbases://` to Couchbase Server 8.5+ with Query enabled. |
| Connection or curl allowlist error | Query node cannot reach the model host, or base URL is missing from `curlWhitelist`. | Verify connectivity from the Query node and add the base URL to `/settings/querySettings/curlWhitelist`. |
| Query error `19214` (`near '+'`) with local models | Model emitted a ` ```sql++` fence instead of ` ```sql`. | Pass `CB_HINT` instructing the model to use ` ```sql` fences (see [Ollama](#ollama-local-zero-signup)). |
| `Couchbase::Error::ConversationalChatCurrentlyUnavailable` | Chat is paused or timed out from inactivity. | Run `/resume` to reload the chat on a Query node. |
| `/pause` fails to create `QUERY_METADATA` | Insufficient free Data RAM quota on the cluster. | Free or add at least 100 MiB of Data RAM quota. |
