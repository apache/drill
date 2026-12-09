# Prospector - AI Assistant for Apache Drill

## Overview

Prospector is a chat-based AI assistant, hosted on the project Conversations page, that helps users explore data, generate SQL queries, create visualizations, and build dashboards using natural language. It connects to LLM providers (OpenAI, Anthropic Claude, Ollama, OAuth2-gateway-fronted models, and custom enterprise APIs) through a backend proxy that keeps API keys secure.

## Architecture

```
Browser (React)                    Drill Backend (Java)              LLM Provider
+-------------------+             +----------------------+          +------------+
| ProspectorPanel   |--POST SSE-->| ProspectorResources  |--HTTP--> | OpenAI     |
| useProspector hook|             | LlmProviderRegistry  |          | Anthropic  |
| Tool Executor     |             | OpenAiCompatProvider  |          | Ollama     |
| Quick Actions     |             | AnthropicProvider     |          +------------+
+-------------------+             | AiConfigResources     |
                                  | PersistentStore       |
                                  +----------------------+
```

**Key design decisions:**
- Backend proxy holds API keys; the frontend never sees them
- SSE streaming via JAX-RS `StreamingOutput` for real-time responses
- Tool calls are returned to the frontend for execution using existing API functions
- No new Maven or npm dependencies (uses OkHttp, Jackson, react-markdown already in the project)
- Configuration stored in `PersistentStoreProvider` (same pattern as visualizations/dashboards)

## Setup & Configuration

### 1. Access Prospector Settings

Click the robot icon in the top navigation bar to open the Prospector Settings modal.

### 2. Configure a Provider

| Provider | API Endpoint | API Key Required | Example Models |
|----------|-------------|-----------------|----------------|
| **OpenAI Compatible** | `https://api.openai.com/v1` (default) | Yes | `gpt-4o`, `gpt-4o-mini` |
| **Anthropic Claude** | `https://api.anthropic.com` (default) | Yes | `claude-sonnet-4-20250514`, `claude-haiku-4-5-20251001` |
| **Ollama (local)** | `http://localhost:11434/v1` | No | `llama3`, `mistral`, `codellama` |
| **Azure OpenAI** | Your Azure endpoint | Yes | Your deployed model name |
| **OAuth2 Gateway** | Your gateway chat endpoint | OAuth2 client-credentials + optional mTLS | OpenAI-compatible model behind an enterprise gateway |
| **Enterprise (Custom API)** | Your API URL | Custom | Proprietary request/response format via templates |

For OAuth2 Gateway and Enterprise setup (proxy, mTLS/PEM, custom headers, token fetch), see
[Enterprise AI Provider Configuration](ai/ENTERPRISE_PROVIDERS.md).

### 3. Required Settings

- **Provider**: Select from the dropdown
- **API Key**: Enter your API key (stored securely on the server, never sent to the browser)
- **Model**: Enter the model name
- **Enable Prospector**: Toggle on

### 4. Optional Settings

- **API Endpoint**: Override the default endpoint (useful for Ollama, Azure, or custom proxies)
- **Max Tokens**: Maximum response length (default: 4096)
- **Temperature**: Controls randomness (0 = deterministic, 2 = creative; default: 0.7)
- **Custom System Prompt**: Additional instructions appended to the default system prompt

### 5. Test Connection

Click "Test Connection" to validate your configuration before saving. The probe sends the same
shape of request as a real chat (streaming, with `stream_options`), so a gateway that treats
streaming calls differently fails here too. The result always includes a **What was sent** panel
with the masked request and response — see [Debugging AI requests](#debugging-ai-requests).

## Usage

### Opening Prospector

Prospector lives on the project Conversations page (`/projects/:id/chat`), reached from the project's Conversations entry in the sidebar. There is no floating button or drawer. SQL Lab and Logs have Ask Prospector controls that open a new conversation in the current project, or in the user's personal Scratch project when there is none, with a first turn already written. See [`ui/pages/conversations.md`](ui/pages/conversations.md).

### Asking Questions

Type a question or request in the chat input and press Enter (or click Send). Examples:

- "What tables are available in the dfs.tmp schema?"
- "Write a query to find the top 10 customers by revenue"
- "Explain this SQL query"
- "Create a bar chart showing sales by month"
- "Fix the error in my query"

### Quick Actions

Quick action buttons appear above the chat input, depending on context:

- **Suggest Queries**: Suggest queries for exploring the current data
- **Explain Query**: Explain the SQL currently in the editor (shown when editor has SQL)
- **Fix Error**: Fix the current query error (shown when there's an error)
- **Suggest Chart**: Suggest a visualization for the current results (shown when results exist)
- **Generate Report**: Ask for a standalone report that can be saved as a wiki page

### Tool Capabilities

Prospector has access to the following tools:

| Tool | Description |
|------|-------------|
| `execute_sql` | Execute SQL queries against Drill. Also carries a short `title` that names the query tab it opens |
| `get_schema_info` | Browse schemas, tables, and columns |
| `create_visualization` | Create chart visualizations, each with a one-line `description` shown under the chart's title |
| `create_dashboard` | Create dashboards; panels may be `visualization`, `executiveSummary` or `markdown`, and a dashboard leads with an executive summary |
| `get_dashboard` | Read a dashboard's name, description and panels back |
| `update_dashboard` | Change an existing dashboard: rename it or replace its panel list. Changing a dashboard goes through this, never a second `create_dashboard` |
| `save_query` | Save SQL queries. Inside a project the tool also adds the saved query to the project so it shows in the Saved Queries tab; only the project owner can, so a member's result carries `addedToProject: false` and a `projectError` that tells the model not to retry |
| `create_workflow` | Create a scheduled workflow (query, schedule, actions). Always created paused; the user activates it from the Workflows page, or from the Activate control under the workflow's card on surfaces that render artifact cards (only the Conversations page today). The tool result points the model at the Workflows page, which exists everywhere. The query is given as `sql` (saved into the project by the tool) or `savedQueryId` |
| `write_wiki_page` | Create a project wiki page (default folder `Reports`), or replace one by `pageId`. Optional `includeTranscript` appends the SQL run in the conversation; the Prospector provenance footer is always written |
| `get_available_functions` | Look up Drill SQL functions by name or description, with signatures |

#### Conversations are project artifacts, not tab state

A Prospector conversation belongs to a project and is stored server-side (see the
Conversations page doc, [`ui/pages/conversations.md`](ui/pages/conversations.md)). It is not
tied to a SQL Lab tab: the per-tab conversation, its `/api/v1/tabs/{id}/conversation`
endpoints and its `drill.sqllab.tab_conversations` store were removed. Existing tab
conversations were dropped, not migrated; see [`TabPersistence.md`](TabPersistence.md).

**Stores.** `ConversationStore` keeps two `PersistentStore`s on purpose: metadata records
(`id`, `projectId`, `owner`, `name`, `createdAt`, `updatedAt`, `messageCount`, `version`) in
`drill.sqllab.conversations`, and message bodies in `drill.sqllab.conversation_messages`.
Listing conversations must not carry chat history. Message bodies are capped at
`MAX_CONVERSATION_BYTES` (512 KB of serialized messages), half of ZooKeeper's default 1 MB
znode limit, because the default store writes straight into a znode.

**Ownership.** A conversation is private to the user who made it. The owner is taken from the
authenticated principal, never from the request body; list returns only the caller's
conversations, and any other user gets 403 on read, write, rename or delete. A conversation
requested under a different project than its own is 404.

**REST** (`ConversationResources`, base `/api/v1/projects/{projectId}/conversations`):

| Method | Path | Notes |
|---|---|---|
| GET | `/` | The caller's conversations in the project. |
| POST | `/` | Create. Body `{name?}`, default name "New conversation". 201 with the record. |
| GET | `/{cid}` | `{record, messages}`. |
| PUT | `/{cid}` | Rename, body `{name}`. 400 for a blank name. Does not change `version`. |
| PUT | `/{cid}/messages` | Replace all messages, body `{messages, version}`. 409 if `version` is stale, 413 over the 512 KB cap. Returns the new `{version}`. |
| DELETE | `/{cid}` | Delete the record and its messages. 204. |

`PUT .../messages` is optimistic: the client holds the `version` it loaded, a write bumps it,
and a second device writing from the old version gets 409. The client hook turns 409 into
the `conflict` save status and 413 into `too-large`, which is a hard stop for the
conversation (see the page doc). `GET /api/v1/projects/scratch` returns the caller's
personal Scratch project, creating it on first call (id `scratch_<owner>`, hidden from the
project list); it is the home for conversations started outside any project.

**Deletion.** Deleting a project moves it to trash and leaves its conversations alone, so a restore brings them back. Permanent removal cascades: `purgeProject`, and the auto-purge of an expired trashed project in `listTrash`, call `ConversationStore.deleteForProject` before deleting the project, which removes every member's conversations and their messages (not just the owner's, since each member's are private). The cascade runs first so a failure leaves a retryable project instead of unreachable transcripts; in the auto-purge sweep a failure is logged and the sweep continues.

#### Function lookup and descriptions

`get_available_functions` is backed by `GET /api/v1/metadata/functions`:

| Query param | Effect |
|---|---|
| *(none)* | Bare name array, used by SQL Lab autocomplete. Shape is load-bearing — do not change it. |
| `detail=true` | Adds `details[]` with `signatures`, `description` and `source` per function |
| `search=<term>` | Case-insensitive substring match on name **and** description |

Overloads are grouped under one name. Results are capped (`MAX_FUNCTION_DETAILS`, `MAX_SIGNATURES_PER_FUNCTION` in `MetadataResources.java`) and the response sets `truncated` when the cap was hit. All registry jars are scanned, so dynamically loaded UDFs appear alongside built-ins.

Descriptions come from the optional `desc` attribute on `@FunctionTemplate`:

```java
@FunctionTemplate(name = "split_part", scope = FunctionScope.SIMPLE,
    desc = "Splits a string on a delimiter and returns the part at the given 1-based index.")
```

The attribute already existed on the annotation but was never read; it now flows through `FunctionAttributes.getDesc()` → `DrillFuncHolder.getDesc()` → the REST API. When a name has several overloads, the first non-empty description wins, so only one overload needs to declare it. Every UDF in `contrib/udfs` carries one; most built-ins do not yet, and a function without a description still reports its signatures.

> **A `desc` must not contain parentheses or apostrophes.**
> `FunctionInitializer.convertToCompilationUnit` strips annotations with the regex `@\w+(?:\([^\\]*?\))?` before handing the source to Janino for runtime code generation. The match is non-greedy and ends at the **first** close paren, so a parenthesis inside a `desc` truncates the strip and leaves stray tokens behind. Janino then fails the entire compilation unit with `FUNCTION ERROR: Failure reading Function class` — at query time, not build time, and for *every* function declared in that file, not just the annotated one. An apostrophe trips Janino's scanner separately as a character literal.
>
> Nothing in the normal build catches this: the Java is valid and compiles fine. `TestUdfDescriptions.testDescriptionsAvoidCharactersThatBreakJanino` enforces it.

**Conversation mode.** When `ChatContext.conversationMode` is true (the Conversations page sets it), `buildMessages` swaps the shared "create visualizations, dashboards and saved queries ONLY when the user explicitly asks" rule for `CONVERSATION_MODE_NOTES`. That text names the canvas as where the work appears, tells the model to run queries with `execute_sql` instead of handing back SQL to paste, to build rather than describe, and spells out the `create_workflow` facts that the tool as built requires: pass `sql` and never call `save_query` first (a `savedQueryId` is accepted only if that query is in the project, which `save_query` achieves for the project owner but not for other members; when a `save_query` result says `addedToProject` is true the model passes its id instead of `sql`, so the query is not saved twice), the workflow is always created paused, and the model points the user at the `viewPath` in the result. The shared wiki rule that follows covers `write_wiki_page` (`includeTranscript` true for a findings report, `pageId` to update, `get_project_docs` to find the id of a page it did not write). `conversationMode` coexists with the other surface flags rather than replacing them: the logs and dashboard blocks are emitted unchanged. The old notebook-tab block and its `notebook*` fields were removed; `ChatContext` ignores unknown fields, so an older browser that still sends them is not rejected.

The system prompt also carries a hand-written Drill dialect section (`DRILL_SQL_DIALECT_NOTES` in `ProspectorResources.java`) covering the places Drill diverges from MySQL/Postgres, which signatures alone cannot express. It includes quoting of reserved-word column names (`MIN(\`timestamp\`)`), and how to query packet captures: the `sessionizeTCPStreams` table-function option for one row per TCP session, and the `parsed_protocol` / `parsed_data` / `decode_error` decoder columns. These notes are always sent, not detected from the current SQL, because users ask about sessions before writing any.

When Prospector uses a tool, you'll see a collapsible panel showing the tool name, arguments, and results. Tool calls are executed automatically and Prospector uses the results to continue the conversation.

### Conversation Context

Prospector automatically receives context about your current state:
- The SQL in the editor
- The selected schema
- Available schemas
- Current query error (if any)
- Query result summary (row count, column names and types)

### Project Context

When a chat originates inside a project, the browser sets `context.projectId` and
the server loads that project (and the saved queries it references) and injects a
capped summary into the system prompt: project name, description, tags,
saved-query names/descriptions/SQL, and wiki page **titles only**. This lets
Prospector answer from the user's own description of the work instead of
guessing.

- The whole block is capped at 2000 characters (`PROJECT_BLOCK_MAX_CHARS` in
  `ProspectorResources`); each saved query's SQL is separately capped at 500
  characters first (`SAVED_QUERY_SQL_MAX_CHARS`). Content cut by either cap is
  suffixed with `...[truncated]`.
- Wiki page **bodies** are never inlined — a page can be tens of KB, and the
  whole system prompt is re-sent on every tool round (up to `maxToolRounds`).
  Instead, the model calls the `get_project_docs` tool to read one page in full
  when it needs to (see [`ui/components/prospector.md`](ui/components/prospector.md)).
- **`projectId` is client-supplied, so the load path authorizes it.** `loadProject`
  enforces exactly what `GET /api/v1/projects/{id}` enforces — soft-deleted projects
  (`deletedAt > 0`) are invisible, and the requester must satisfy
  `ProjectResources.canRead` (owner, or public, or in `sharedWith` or `viewers`). Saved queries are
  authorized individually via `SavedQueryResources.canRead` (owner or public), because a
  readable project can reference another user's private query. Both predicates are reused
  from the resource that owns them rather than copied: a divergent second copy is how
  this class of bug comes back. Without these checks, any user could name another user's
  private project id and have its description, wiki titles, and saved-query SQL read back
  out of the system prompt.
- Loading is best-effort: an unreachable project store, a missing project, an
  unauthorized or deleted project, or any other lookup failure all simply mean no project
  block is injected — the chat still proceeds normally rather than failing. Unauthorized
  is deliberately indistinguishable from missing, so a chat cannot be used to probe which
  project ids exist.

### Project Schema Cache

Each project keeps a server-side cache of the tables and columns exposed by the
data sources (datasets) it has added, in a `PersistentStore` named
`drill.sqllab.schema_cache` keyed by project id (`ProjectSchemaCache`). It backs
three consumers: Prospector's system prompt, the schema tree, and SQL
autocomplete, so all three read pre-scanned metadata instead of issuing live
`INFORMATION_SCHEMA` queries.

Files in a project's upload folder are not visible to `INFORMATION_SCHEMA`; they enter the cache through a separate file-scan path, described in [FileUploads.md](FileUploads.md#schema-cache).

- **Populated on add.** When a dataset is added to a project (`POST
  /api/v1/projects/{id}/datasets`), its schema is scanned inline (two
  `INFORMATION_SCHEMA` queries — `TABLES` and `COLUMNS`) and the result is
  cached. The scan is best-effort: a failure is logged and does not fail the
  add.
- **Refreshed on access when stale.** The schema tree and autocomplete
  (`MetadataResources` `getTables`/`getColumns`, when called with a
  `projectId`) serve a cached entry as-is while it is fresh, and transparently
  rescan it inline once it is older than the staleness interval (~5 minutes).
  There is no background poller — a stale entry is only rescanned the next
  time it's read.
- **Refreshed manually.** A "Refresh schema cache" button on the Project Data
  Sources page calls `POST /api/v1/projects/{id}/schema-cache/refresh` to
  rescan every scannable schema in the project; `GET
  /api/v1/projects/{id}/schema-cache` returns the cached entries (with
  `scannedAt` / `truncated` per schema) and drives the page's "last scanned"
  indicator.
- **HTTP and GoogleSheets plugins are never scanned.** Their schemas cannot be
  enumerated cheaply (HTTP "tables" are just URL-tail arguments; GoogleSheets
  enumeration requires a Google Drive API round-trip), so they always fall
  through to today's live `INFORMATION_SCHEMA` discovery instead of being
  cached.
- **How Prospector uses it.** For each dataset schema of the (already
  authorized) project, `ProspectorResources` peeks the cache — a read-only
  lookup that never triggers a scan, since a chat request must not run
  queries — and injects the known tables/columns into the system prompt
  (capped, same budget discipline as the rest of the project block). The
  instruction that used to tell the model to *always* call `get_schema_info`
  before writing SQL is softened to a fallback: use the schema already listed,
  and only call `get_schema_info` for anything not listed (e.g. a truncated
  schema, or a source that could not be cached).
- **Access control.** The cache is per-project — the same schema added to two
  projects is scanned and stored twice, so a cached entry never crosses a
  project boundary. It is served only to a requester who passes the same
  `canRead(project)` check (owner, public, `sharedWith` or `viewers`) enforced by the
  project's own endpoints.

## REST API Reference

### Status Endpoint

```
GET /api/v1/ai/status
```

Returns whether Prospector is enabled and configured.

**Response:**
```json
{
  "enabled": true,
  "configured": true
}
```

### Chat Endpoint

```
POST /api/v1/ai/chat
Content-Type: application/json
```

Streams AI responses via Server-Sent Events (SSE).

**Request body:**
```json
{
  "messages": [
    { "role": "user", "content": "What tables are in dfs.tmp?" }
  ],
  "tools": [...],
  "context": {
    "feature": "sql_lab_chat",
    "currentSql": "SELECT * FROM ...",
    "currentSchema": "dfs.tmp",
    "availableSchemas": ["dfs", "dfs.tmp", "sys"],
    "error": null,
    "resultSummary": { "rowCount": 10, "columns": ["id", "name"], "columnTypes": ["INT", "VARCHAR"] }
  }
}
```

`context.feature` tags which UI feature originated the call and drives the
analytics dashboard's per-feature breakdown (see
[`ui/pages/ai-analytics.md`](ui/pages/ai-analytics.md)). Every caller must set
it; calls without one are recorded as `prospector_chat`. Do not log AI calls
from the browser — the server records every call to `/api/v1/ai/chat` with
real token counts, so there is no client-side event log to keep in sync.

**SSE Events:**
```
event: delta
data: {"type":"content","content":"The tables in dfs.tmp are..."}

event: delta
data: {"type":"tool_call_start","id":"call_1","name":"get_schema_info"}

event: delta
data: {"type":"tool_call_delta","id":"call_1","arguments":"{\"schema\":\"dfs.tmp\"}"}

event: delta
data: {"type":"tool_call_end","id":"call_1"}

event: done
data: {"finish_reason":"tool_calls"}

event: error
data: {"message":"API key invalid"}
```

### Configuration Endpoints (Admin Only)

```
GET    /api/v1/ai/config           - Get config (API key redacted)
PUT    /api/v1/ai/config           - Update config (partial updates supported)
POST   /api/v1/ai/config/test      - Test configuration (result includes the captured exchanges)
GET    /api/v1/ai/config/providers  - List available providers
GET    /api/v1/ai/config/debug/requests - Recent captured AI HTTP exchanges (debug mode)
DELETE /api/v1/ai/config/debug/requests - Clear them
```

## File Structure

### Backend (Java)

```
exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/
  ai/
    LlmProvider.java            - Provider interface
    LlmConfig.java              - Config POJO (PersistentStore)
    ChatMessage.java            - Normalized chat message
    ToolDefinition.java         - Tool schema definition
    ToolCall.java               - Tool call from LLM
    ValidationResult.java       - Config validation result
    OpenAiCompatibleProvider.java - OpenAI/Ollama provider (base for OAuth2 gateway)
    AnthropicProvider.java       - Anthropic Claude provider
    EnterpriseProvider.java      - Custom request/response templates
    OAuth2GatewayProvider.java   - OAuth2 client-credentials + mTLS gateway
    HttpClientFactory.java       - Proxy, SSL/TLS, PEM mTLS, custom headers
    AiHttpTraceInterceptor.java  - Debug-mode capture of each exchange (app + network level)
    AiConnectionEventListener.java - Logs each connection step / failure to drillbit.log
    DiagnosticTrustManager.java - Logs the server chain when a certificate is rejected
    AiHttpTraceLog.java          - In-memory ring buffer of captured exchanges; per-thread scopes
    AiHttpExchange.java          - Captured exchange DTO
    SecretMasker.java            - Masks keys/tokens (fingerprint) and passwords in captures
    LlmProviderRegistry.java    - Provider registry
  ProspectorResources.java      - Chat SSE endpoint
  AiConfigResources.java        - Admin config endpoint
```

### Frontend (TypeScript/React)

```
webapp/src/
  types/ai.ts                   - TypeScript type definitions
  api/ai.ts                     - API client functions
  hooks/useProspector.ts        - Core chat hook with tool execution
  components/prospector/
    ProspectorPanel.tsx          - Chat panel (hosted by the Conversations page)
    ChatMessageList.tsx          - Scrollable message list
    ChatMessageBubble.tsx        - Individual message with markdown
    ToolCallDisplay.tsx          - Collapsible tool call panels
    QuickActionBar.tsx           - Quick action buttons
    ChatInput.tsx                - Text input with send/stop
    AskProspectorButton.tsx      - Link into a conversation from other pages
    SaveReportModal.tsx          - Save a report to a project wiki
    ProspectorSettingsModal.tsx  - Admin settings dialog
    index.ts                     - Barrel exports
```

## Troubleshooting

### Prospector is unavailable
- Check that Prospector is enabled in settings
- Verify an API key and model are configured
- Check the Drill logs for configuration errors

### "Prospector is not enabled" error
- Open Prospector Settings and ensure "Enable Prospector" is toggled on
- Make sure you've saved the configuration after enabling

### Streaming stops or errors
- Check that the API key is valid
- For Ollama, verify the server is running and the model is pulled
- Check Drill server logs for detailed error messages
- Read which side failed. `Drill rejected the chat request (HTTP …)` means Drill's own
  `/api/v1/ai/chat` endpoint refused the browser (session, CSRF, permissions) and nothing was
  sent to the AI. `The AI provider returned HTTP …` means the provider refused it.

### Debugging AI requests

Prospector Settings → **Debug** → **Capture AI requests** (`LlmConfig.debugMode`) installs
`AiHttpTraceInterceptor` on every AI HTTP client. Each exchange — chat, workflow `ai_summary`,
the OAuth2 token call, Test Connection — is recorded in `AiHttpTraceLog` and shown under
**Recent AI requests**:

- the request Drill built: method, URL, headers, JSON body (pretty-printed, capped at 128 KB);
- per network attempt ("hop"): headers as sent on the wire (including `Host`, `User-Agent`,
  `Accept-Encoding` added by OkHttp), the proxy used, the resolved remote address, HTTP protocol,
  TLS version / cipher and the server's certificate chain. Several hops means a redirect — note
  OkHttp drops `Authorization` on a cross-host redirect, a classic cause of a 401;
- the response status, headers and body (capped at 64 KB). Successful streamed bodies are not
  captured, so the user's chat isn't delayed; error bodies always are;
- for a call that never got a response, the exception cause chain;
- the effective client settings (proxy, truststore, client cert, verifySSL, timeouts, Java version).

**Masking.** `SecretMasker` shows keys and tokens as a fingerprint — first/last four characters,
length, and a SHA-256 prefix (`sk-a…wxyz [51 chars, sha256:1a2b3c4d]`) — so you can tell whether
the credential sent is the one you expect (`printf %s "$KEY" | shasum -a 256 | cut -c1-8`).
Values under 20 characters, and all passwords, are fully redacted. Basic auth is decoded to show
the username. Header names containing key/token/secret/auth/etc., JSON fields such as
`access_token`, and every configured secret wherever it appears are masked.

**Scope.** The log holds the last 25 exchanges, in memory, on the Drillbit that made the call —
it is not persisted or shared across a cluster. Bodies can contain prompts and query data, so
the endpoint is admin-only. Turn capture off when you are done. Exchanges are grouped by
`AiHttpTraceLog.open(label)` scopes (`test`, `chat`, `workflow`); this relies on provider calls
being synchronous (`Call.execute()`), so keep it that way or pass the scope explicitly.

### Connection logging in drillbit.log

Separate from the debug capture above, every AI HTTP client gets `AiConnectionEventListener`
(an OkHttp `EventListener`) and, when certificates are verified, a `DiagnosticTrustManager`.
Both log to `drillbit.log`, so a failure is on record even if capture was off. Lines for one
call share an `ai-call-N` id.

| Level | Logger | What |
|---|---|---|
| WARN (always) | `AiConnectionEventListener` | One line per failed call: the step that failed (DNS lookup, TCP connect, TLS handshake, sending the request, waiting for the response headers, reading the response body), elapsed time, proxy, resolved address, the cause chain, and a likely cause. |
| WARN (always) | `DiagnosticTrustManager` | A rejected server certificate: the chain the server presented (subject, issuer, validity, SHA-256) and the truststore checked against, with a hint (self-signed, missing intermediate, TLS inspection). |
| WARN (always) | `HttpClientFactory` | An expired or not-yet-valid client certificate, a keystore with no private key, an empty truststore, SSL verification turned off. |
| DEBUG | `AiConnectionEventListener` | Each step with timings, and a summary when the call ends. |
| DEBUG | `HttpClientFactory` | Effective client settings, truststore contents, the client certificate being presented, JVM/environment proxy settings that are ignored. |
| DEBUG | `SensitiveHeaderRedactor` | The masked request line and headers. |
| DEBUG | `DiagnosticTrustManager` | The chain of every accepted server certificate. |

To get the DEBUG lines, set `org.apache.drill.exec.server.rest.ai` to DEBUG under
Preferences → **Log Levels**. Clients are built per call, so it takes effect on the next request.
All of it goes through `SecretMasker`. `describeSettings` (shown in both the log and the debug
capture) also lists `-Dhttps.proxyHost` / `HTTPS_PROXY` and the like when set, because Prospector
does not use them: "curl works from this host but Drill does not" is often one of these.

### Tool calls fail
- Ensure the Drill cluster is running and accessible
- Check that schemas referenced in queries exist
- Verify the user has permissions for the operations
