/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.drill.exec.server.rest;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.apache.drill.exec.exception.StoreException;
import org.apache.drill.exec.server.rest.ai.AiEvent;
import org.apache.drill.exec.server.rest.ai.AiEventLogger;
import org.apache.drill.exec.server.rest.ai.AiHttpTraceLog;
import org.apache.drill.exec.server.rest.ai.AiPricing;
import org.apache.drill.exec.server.rest.ai.ChatMessage;
import org.apache.drill.exec.server.rest.ai.LlmCallResult;
import org.apache.drill.exec.server.rest.ai.LlmConfig;
import org.apache.drill.exec.server.rest.ai.ToolCall;
import org.apache.drill.exec.server.rest.ai.LlmProvider;
import org.apache.drill.exec.server.rest.ai.LlmProviderRegistry;
import org.apache.drill.exec.server.rest.ai.ToolDefinition;
import org.apache.drill.exec.server.rest.ai.UsageObserver;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.store.sys.PersistentStore;
import org.apache.drill.exec.store.sys.PersistentStoreConfig;
import org.apache.drill.exec.store.sys.PersistentStoreProvider;
import org.apache.drill.exec.work.WorkManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import jakarta.ws.rs.core.StreamingOutput;
import java.security.Principal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * REST resource for the Prospector chat endpoint.
 * Provides streaming SSE responses by proxying to the configured LLM provider.
 */
@Path("/api/v1/ai")
@Tag(name = "Prospector", description = "AI assistant for Apache Drill SQL Lab")
@RolesAllowed(DrillUserPrincipal.AUTHENTICATED_ROLE)
public class ProspectorResources {

  private static final Logger logger = LoggerFactory.getLogger(ProspectorResources.class);
  private static final String CONFIG_STORE_NAME = "drill.sqllab.ai_config";
  private static final String CONFIG_KEY = "default";
  private static final String DEFAULT_FEATURE = "prospector_chat";
  private static final String PROJECTS_STORE_NAME = "drill.sqllab.projects";
  private static final String SAVED_QUERIES_STORE_NAME = "drill.sqllab.saved_queries";
  private static final int PROJECT_BLOCK_MAX_CHARS = 2000;
  // The schema listing is the high-value payload for tool-free SQL help, so it gets a
  // somewhat larger budget than the project block, but the whole system prompt is
  // re-sent on every tool round, so this still bounds it rather than leaving it uncapped.
  static final int SCHEMA_CACHE_BLOCK_MAX_CHARS = 4000;
  private static final int SAVED_QUERY_SQL_MAX_CHARS = 500;

  @Inject
  WorkManager workManager;

  @Inject
  PersistentStoreProvider storeProvider;

  private static volatile PersistentStore<LlmConfig> cachedStore;
  private static volatile PersistentStore<ProjectResources.Project> cachedProjectStore;
  private static volatile PersistentStore<SavedQueryResources.SavedQuery> cachedSavedQueryStore;

  // ==================== Request/Response Models ====================

  public static class AiStatusResponse {
    @JsonProperty
    public boolean enabled;

    @JsonProperty
    public boolean configured;

    /**
     * Whether the deployment permits sample data to be sent to the model. Mirrored
     * here from {@link LlmConfig} because this status endpoint is readable by every
     * authenticated user, whereas /api/v1/ai/config is admin-only — a non-admin's
     * browser has no other way to learn the setting, and a client that cannot read it
     * cannot honour it. It is a privacy policy flag, not a secret.
     */
    @JsonProperty
    public boolean sendDataToAi;

    public AiStatusResponse(boolean enabled, boolean configured, boolean sendDataToAi) {
      this.enabled = enabled;
      this.configured = configured;
      this.sendDataToAi = sendDataToAi;
    }
  }

  public static class ChatRequest {
    @JsonProperty
    public List<ChatMessage> messages;

    @JsonProperty
    public List<ToolDefinition> tools;

    @JsonProperty
    public ChatContext context;

    public ChatRequest() {
    }

    @JsonCreator
    public ChatRequest(
        @JsonProperty("messages") List<ChatMessage> messages,
        @JsonProperty("tools") List<ToolDefinition> tools,
        @JsonProperty("context") ChatContext context) {
      this.messages = messages;
      this.tools = tools;
      this.context = context;
    }
  }

  /**
   * Context the browser attaches to a chat call. Every field is an optional
   * enhancement, so an unknown one is ignored rather than rejected: the browser may
   * be running newer assets than the Drillbit (or a cached older build), and losing
   * one hint is survivable where failing the whole chat is not.
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class ChatContext {
    /** Active project, when the call originates inside one. */
    @JsonProperty
    public String projectId;

    /**
     * True when the call comes from a project conversation, where the answer is built
     * with tools and appears on the canvas beside the chat.
     */
    @JsonProperty
    public boolean conversationMode;

    @JsonProperty
    public String currentSql;

    /** Which UI feature originated this call; used for analytics attribution. */
    @JsonProperty
    public String feature;

    @JsonProperty
    public String currentSchema;

    @JsonProperty
    public List<String> availableSchemas;

    @JsonProperty
    public String error;

    @JsonProperty
    public ResultSummary resultSummary;

    @JsonProperty
    public boolean logAnalysisMode;

    @JsonProperty
    public String logFileName;

    @JsonProperty
    public List<String> logLines;

    @JsonProperty
    public boolean dashboardSummaryMode;

    @JsonProperty
    public List<DashboardDataContext> dashboardData;

    @JsonProperty
    public boolean dashboardQnAMode;

    @JsonProperty
    public boolean dashboardNlFilterMode;

    @JsonProperty
    public boolean dashboardAlertMode;

    @JsonProperty
    public String dashboardTone;

    @JsonProperty
    public boolean dashboardAnomalyFocus;

    @JsonProperty
    public String previousSummary;

    @JsonProperty
    public List<ProjectDatasetRef> projectDatasets;

    public ChatContext() {
    }

    @JsonCreator
    public ChatContext(
        @JsonProperty("currentSql") String currentSql,
        @JsonProperty("currentSchema") String currentSchema,
        @JsonProperty("availableSchemas") List<String> availableSchemas,
        @JsonProperty("error") String error,
        @JsonProperty("resultSummary") ResultSummary resultSummary,
        @JsonProperty("logAnalysisMode") boolean logAnalysisMode,
        @JsonProperty("logFileName") String logFileName,
        @JsonProperty("logLines") List<String> logLines,
        @JsonProperty("dashboardSummaryMode") boolean dashboardSummaryMode,
        @JsonProperty("dashboardData") List<DashboardDataContext> dashboardData,
        @JsonProperty("dashboardQnAMode") boolean dashboardQnAMode,
        @JsonProperty("dashboardNlFilterMode") boolean dashboardNlFilterMode,
        @JsonProperty("dashboardAlertMode") boolean dashboardAlertMode,
        @JsonProperty("dashboardTone") String dashboardTone,
        @JsonProperty("dashboardAnomalyFocus") boolean dashboardAnomalyFocus,
        @JsonProperty("previousSummary") String previousSummary,
        @JsonProperty("projectDatasets") List<ProjectDatasetRef> projectDatasets) {
      this.currentSql = currentSql;
      this.currentSchema = currentSchema;
      this.availableSchemas = availableSchemas;
      this.error = error;
      this.resultSummary = resultSummary;
      this.logAnalysisMode = logAnalysisMode;
      this.logFileName = logFileName;
      this.logLines = logLines;
      this.dashboardSummaryMode = dashboardSummaryMode;
      this.dashboardData = dashboardData;
      this.dashboardQnAMode = dashboardQnAMode;
      this.dashboardNlFilterMode = dashboardNlFilterMode;
      this.dashboardAlertMode = dashboardAlertMode;
      this.dashboardTone = dashboardTone;
      this.dashboardAnomalyFocus = dashboardAnomalyFocus;
      this.previousSummary = previousSummary;
      this.projectDatasets = projectDatasets;
    }
  }

  public static class ProjectDatasetRef {
    @JsonProperty
    public String type;

    @JsonProperty
    public String schema;

    @JsonProperty
    public String table;

    @JsonProperty
    public String label;

    public ProjectDatasetRef() {
    }

    @JsonCreator
    public ProjectDatasetRef(
        @JsonProperty("type") String type,
        @JsonProperty("schema") String schema,
        @JsonProperty("table") String table,
        @JsonProperty("label") String label) {
      this.type = type;
      this.schema = schema;
      this.table = table;
      this.label = label;
    }
  }

  public static class DashboardDataContext {
    @JsonProperty
    public String panelName;

    @JsonProperty
    public String sql;

    @JsonProperty
    public List<String> columns;

    @JsonProperty
    public List<String> columnTypes;

    @JsonProperty
    public int rowCount;

    @JsonProperty
    public List<Map<String, Object>> sampleRows;

    public DashboardDataContext() {
    }

    @JsonCreator
    public DashboardDataContext(
        @JsonProperty("panelName") String panelName,
        @JsonProperty("sql") String sql,
        @JsonProperty("columns") List<String> columns,
        @JsonProperty("columnTypes") List<String> columnTypes,
        @JsonProperty("rowCount") int rowCount,
        @JsonProperty("sampleRows") List<Map<String, Object>> sampleRows) {
      this.panelName = panelName;
      this.sql = sql;
      this.columns = columns;
      this.columnTypes = columnTypes;
      this.rowCount = rowCount;
      this.sampleRows = sampleRows;
    }
  }

  public static class ResultSummary {
    @JsonProperty
    public int rowCount;

    @JsonProperty
    public List<String> columns;

    @JsonProperty
    public List<String> columnTypes;

    public ResultSummary() {
    }

    @JsonCreator
    public ResultSummary(
        @JsonProperty("rowCount") int rowCount,
        @JsonProperty("columns") List<String> columns,
        @JsonProperty("columnTypes") List<String> columnTypes) {
      this.rowCount = rowCount;
      this.columns = columns;
      this.columnTypes = columnTypes;
    }
  }

  public static class ErrorResponse {
    @JsonProperty
    public String message;

    public ErrorResponse(String message) {
      this.message = message;
    }
  }

  // ==================== Endpoints ====================

  @GET
  @Path("/status")
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Get Prospector status",
      description = "Returns whether Prospector is enabled and configured")
  public AiStatusResponse getStatus() {
    try {
      LlmConfig config = getConfig();
      if (config == null) {
        return new AiStatusResponse(false, false, false);
      }
      boolean configured = config.getApiKey() != null && !config.getApiKey().isEmpty()
          && config.getModel() != null && !config.getModel().isEmpty();
      return new AiStatusResponse(config.isEnabled() && configured, configured,
          config.isSendDataToAi());
    } catch (Exception e) {
      logger.error("Error checking AI status", e);
      // Unknown status reports the privacy-preserving value, not the permissive one.
      return new AiStatusResponse(false, false, false);
    }
  }

  @POST
  @Path("/chat")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces("text/event-stream")
  @Operation(summary = "Stream AI chat completion",
      description = "Sends messages to the LLM and streams back SSE events")
  public Response chat(ChatRequest request, @Context SecurityContext sc) {
    String username = resolveUser(sc);
    String feature = request != null && request.context != null ? request.context.feature : null;
    // Declared outside the try so the outer catch can still attribute provider/model
    // when the config loaded fine and a later step (buildMessages, pricing) threw.
    LlmConfig config = null;
    try {
      config = getConfig();
      if (config == null || !config.isEnabled()) {
        recordSetupFailure(config, username, feature,
            "ProspectorDisabled", "Prospector is not enabled");
        return Response.status(Response.Status.SERVICE_UNAVAILABLE)
            .entity(new ErrorResponse("Prospector is not enabled"))
            .type(MediaType.APPLICATION_JSON)
            .build();
      }

      LlmProvider provider = LlmProviderRegistry.get(config.getProvider());
      if (provider == null) {
        recordSetupFailure(config, username, feature,
            "UnknownProvider", "Unknown LLM provider: " + config.getProvider());
        return Response.status(Response.Status.BAD_REQUEST)
            .entity(new ErrorResponse("Unknown LLM provider: " + config.getProvider()))
            .type(MediaType.APPLICATION_JSON)
            .build();
      }

      // Build the full message list with system prompt
      List<ChatMessage> fullMessages = buildMessages(config, request, username);
      List<ToolDefinition> tools = request.tools != null ? request.tools : new ArrayList<>();

      String userMessage = lastUserMessage(request);
      String fullPrompt = renderFullPrompt(fullMessages);
      LlmConfig snapshot = config;

      // Pricing for the configured model — looked up once per call. Used to
      // enrich usage SSE events with a server-computed cost so the client can
      // render a live "tokens · $cost" pill without exposing pricing config.
      AiPricing pricing = AiPricingResources
          .snapshot(workManager, storeProvider)
          .get(AiPricing.key(snapshot.getProvider(), snapshot.getModel()));

      StreamingOutput stream = out -> {
        long start = System.currentTimeMillis();
        LlmCallResult callResult = null;
        Exception failure = null;
        UsageObserver observer = (in, outTokens) -> emitUsageEvent(out, pricing, in, outTokens);
        try {
          try (AiHttpTraceLog.Scope trace = AiHttpTraceLog.open("chat")) {
            callResult = provider.streamChatCompletion(snapshot, fullMessages, tools, out, observer);
          }
        } catch (Exception e) {
          failure = e;
          logger.error("Error during AI chat streaming", e);
          try {
            ObjectMapper mapper = new ObjectMapper();
            String errorData = "{\"message\":" + mapper.writeValueAsString(e.getMessage()) + "}";
            String sse = "event: error\ndata: " + errorData + "\n\n";
            out.write(sse.getBytes("UTF-8"));
            out.flush();
          } catch (Exception writeErr) {
            logger.error("Error writing error event", writeErr);
          }
        } finally {
          recordEvent(snapshot, username, feature, userMessage, fullPrompt,
              callResult, failure, System.currentTimeMillis() - start);
        }
      };

      return Response.ok(stream)
          .header("Content-Type", "text/event-stream")
          .header("Cache-Control", "no-cache")
          .header("Connection", "keep-alive")
          .header("X-Accel-Buffering", "no")
          .build();
    } catch (Exception e) {
      logger.error("Error initiating AI chat", e);
      recordSetupFailure(config, username, feature, e.getClass().getSimpleName(), e.getMessage());
      return Response.serverError()
          .entity(new ErrorResponse("Failed to initiate chat: " + e.getMessage()))
          .type(MediaType.APPLICATION_JSON)
          .build();
    }
  }

  /**
   * Writes a normalized "usage" SSE event with cumulative token counts and a
   * server-computed cost (when pricing is configured for the active model).
   * Best-effort — IO errors during emission are swallowed since the client may
   * have already disconnected, which is not a chat failure.
   */
  private static void emitUsageEvent(java.io.OutputStream out, AiPricing pricing,
      Integer promptTokens, Integer responseTokens) {
    try {
      ObjectMapper mapper = new ObjectMapper();
      java.util.Map<String, Object> payload = new java.util.LinkedHashMap<>();
      if (promptTokens != null) {
        payload.put("promptTokens", promptTokens);
      }
      if (responseTokens != null) {
        payload.put("responseTokens", responseTokens);
      }
      int total = (promptTokens != null ? promptTokens : 0)
          + (responseTokens != null ? responseTokens : 0);
      payload.put("totalTokens", total);
      if (pricing != null) {
        double inputCost = ((promptTokens != null ? promptTokens : 0) / 1_000_000.0)
            * pricing.getInputPricePerMTokens();
        double outputCost = ((responseTokens != null ? responseTokens : 0) / 1_000_000.0)
            * pricing.getOutputPricePerMTokens();
        payload.put("costUsd", round4(inputCost + outputCost));
        payload.put("currency", pricing.getCurrency());
      }
      String sse = "event: usage\ndata: " + mapper.writeValueAsString(payload) + "\n\n";
      out.write(sse.getBytes("UTF-8"));
      out.flush();
    } catch (Exception ignored) {
      // Stream may already be closed by the client — non-fatal.
    }
  }

  private static double round4(double v) {
    return Math.round(v * 10000.0) / 10000.0;
  }

  /**
   * Resolves the authenticated username for AI analytics events, falling back to
   * "anonymous" when there is no principal (e.g. auth disabled) so that dashboard
   * grouping by user is never broken by a null value.
   */
  static String resolveUser(SecurityContext sc) {
    if (sc == null) {
      return "anonymous";
    }
    Principal p = sc.getUserPrincipal();
    if (p == null || p.getName() == null || p.getName().isEmpty()) {
      return "anonymous";
    }
    return p.getName();
  }

  private static String lastUserMessage(ChatRequest request) {
    if (request == null || request.messages == null) {
      return null;
    }
    for (int i = request.messages.size() - 1; i >= 0; i--) {
      ChatMessage m = request.messages.get(i);
      if ("user".equals(m.getRole()) && m.getContent() != null) {
        return m.getContent();
      }
    }
    return null;
  }

  static String renderFullPrompt(List<ChatMessage> messages) {
    if (messages == null) {
      return null;
    }
    StringBuilder sb = new StringBuilder();
    for (ChatMessage m : messages) {
      sb.append("[").append(m.getRole()).append("]\n");
      if (m.getContent() != null) {
        sb.append(m.getContent());
      }
      // An assistant's tool calls live in toolCalls, not content. Rendering only
      // content drops every tool invocation from the recorded prompt, which hides
      // exactly the behaviour the analytics log is consulted to explain.
      if (m.getToolCalls() != null) {
        for (ToolCall tc : m.getToolCalls()) {
          sb.append("[tool_call] ").append(tc.getName())
              .append("(").append(tc.getArguments()).append(")\n");
        }
      }
      sb.append("\n\n");
    }
    return sb.toString();
  }

  private static void recordEvent(LlmConfig config, String username, String feature,
      String userMessage, String fullPrompt, LlmCallResult callResult, Exception failure,
      long durationMs) {
    try {
      AiEventLogger.log(buildEvent(config, username, feature, userMessage, fullPrompt,
          callResult, failure, durationMs));
    } catch (Exception logErr) {
      logger.warn("Failed to record AI usage event", logErr);
    }
  }

  /**
   * Builds a token-free event for an AI interaction whose outcome is already decided —
   * a setup failure that never reached the provider, or a non-streaming call such as
   * the admin config test that reports its own success. Package-private and side-effect
   * free so the recorded fields can be asserted directly.
   *
   * <p>Success semantics for most recorded events live here and in {@link #buildEvent};
   * callers should prefer these builders over hand-rolling AiEvent construction, since
   * "no exception thrown" is not generally the same as "the call succeeded". A caller
   * may still hand-roll construction when its own success signal is a thrown exception
   * rather than an error-carrying result — see TranspileResources.logTranspile.
   */
  static AiEvent buildOutcomeEvent(LlmConfig config, String username, String feature,
      boolean success, String errorClass, String message, long durationMs) {
    AiEvent event = buildEvent(config, username, feature, null, null, null, null, durationMs);
    event.success = success;
    event.cancelled = false;
    event.errorClass = success ? null : errorClass;
    event.error = success ? null : message;
    return event;
  }

  /**
   * Builds the event for a failure that never reached the provider. Package-private
   * and side-effect free so the recorded fields can be asserted directly.
   */
  static AiEvent buildSetupFailureEvent(LlmConfig config, String username, String feature,
      String errorClass, String message) {
    return buildOutcomeEvent(config, username, feature, false, errorClass, message, 0L);
  }

  /** Records a setup failure that never reached the provider. */
  private static void recordSetupFailure(LlmConfig config, String username, String feature,
      String errorClass, String message) {
    try {
      AiEventLogger.log(buildSetupFailureEvent(config, username, feature, errorClass, message));
    } catch (Exception logErr) {
      logger.warn("Failed to record AI setup failure", logErr);
    }
  }

  /**
   * Builds the event for a single LLM call. Package-private and side-effect free
   * so the recorded fields can be asserted directly.
   */
  static AiEvent buildEvent(LlmConfig config, String username, String feature,
      String userMessage, String fullPrompt, LlmCallResult callResult, Exception failure,
      long durationMs) {
    AiEvent event = new AiEvent();
    event.ts = AiEventLogger.nowIso();
    event.user = username;
    event.feature = (feature == null || feature.trim().isEmpty()) ? DEFAULT_FEATURE : feature;
    event.source = "server";
    event.provider = config != null ? config.getProvider() : null;
    event.model = config != null ? config.getModel() : null;
    event.durationMs = durationMs;
    // A missing callResult means no completed call, even when nothing was thrown:
    // an Error escapes the streaming catch(Exception) but still runs its finally.
    event.success = failure == null && callResult != null;
    event.cancelled = AiEventLogger.isClientCancellation(failure);
    if (failure != null) {
      event.errorClass = event.cancelled
          ? "ClientCancelled"
          : failure.getClass().getSimpleName();
      event.error = failure.getMessage();
    }
    if (callResult != null) {
      event.promptTokens = callResult.getPromptTokens();
      event.responseTokens = callResult.getResponseTokens();
      event.totalTokens = callResult.getTotalTokens();
      event.response = AiEventLogger.truncate(callResult.getResponseText());
    }
    event.userMessage = AiEventLogger.truncate(userMessage);
    event.prompt = AiEventLogger.truncate(fullPrompt);
    return event;
  }

  // ==================== Helper Methods ====================

  /**
   * @param username the authenticated requester, used to authorize the client-supplied
   *     projectId before any project metadata reaches the prompt
   */
  /**
   * Drill dialect guidance for the system prompt.
   *
   * <p>Models default to MySQL/Postgres habits when writing Drill SQL, and the resulting
   * queries fail in ways the model cannot diagnose from the error text. This block covers
   * only the places where Drill actually differs from that default — listing functions Drill
   * shares with every other engine would burn tokens teaching the model what it knows.
   *
   * <p>The full function catalog is reachable through the get_available_functions tool; this
   * is the subset the model gets wrong when it does not think to look.
   */
  private static final String DRILL_SQL_DIALECT_NOTES =
      "\nDRILL SQL DIALECT — this is NOT MySQL or Postgres. Differences that matter:\n\n"

      + "Identifiers and sources:\n"
      + "- Quote identifiers with backticks, not double quotes: `my column`.\n"
      + "- Column names that are SQL reserved words MUST be backtick-quoted or the query is a\n"
      + "  parse error: timestamp, date, time, value, user, year, month, day, hour, count.\n"
      + "  Write MIN(`timestamp`), not MIN(timestamp); t.`date`, not t.date.\n"
      + "- Files and directories are queried directly as tables:\n"
      + "  SELECT * FROM dfs.`/data/sales.parquet`\n"
      + "  A directory reads every file under it: FROM dfs.`/logs/2024` scans the whole tree.\n"
      + "- Schemas are hierarchical: plugin.workspace.table (e.g. dfs.tmp.`x`, mysql.store.orders).\n"
      + "- Implicit file columns exist but are only returned when named explicitly:\n"
      + "  filename, filepath, suffix, fqn. They never appear in SELECT *.\n\n"

      + "Dates and times:\n"
      + "- Format patterns are JODA, not strftime. Use TO_DATE(s, 'yyyy-MM-dd'),\n"
      + "  NOT TO_DATE(s, '%Y-%m-%d'). Common: yyyy MM dd HH mm ss (HH is 24-hour).\n"
      + "- TO_DATE, TO_TIMESTAMP, TO_CHAR all take Joda patterns.\n"
      + "- Date math uses INTERVAL or DATE_ADD/DATE_SUB with an interval:\n"
      + "  ts + INTERVAL '1' DAY, DATE_ADD(d, 7), DATE_SUB(d, INTERVAL '2' MONTH)\n"
      + "- DATE_TRUNC('month', ts) works; EXTRACT(YEAR FROM ts) works.\n"
      + "- There is no NOW(); use CURRENT_TIMESTAMP, CURRENT_DATE, LOCALTIMESTAMP.\n\n"

      + "Nested and schema-free data (Drill's real specialty):\n"
      + "- Access nested fields with dots and array subscripts: t.address.city, t.items[0].sku\n"
      + "  Always alias the table when reaching into nested fields — Drill needs the prefix.\n"
      + "- FLATTEN(arrayCol) turns one row with an N-element array into N rows. This is how\n"
      + "  you unnest; there is no LATERAL/UNNEST-style join for it.\n"
      + "- KVGEN(mapCol) converts a map into repeated key/value pairs, for when field names\n"
      + "  are data. Usually combined: SELECT f.`key`, f.`value` FROM (SELECT FLATTEN(KVGEN(m)) f FROM ...)\n"
      + "- REPEATED_COUNT(arrayCol) gives array length.\n"
      + "- CONVERT_FROM(col, 'JSON') parses a JSON string column into real nested structure.\n"
      + "  CONVERT_TO(col, 'JSON') goes the other way. Also used for binary encodings\n"
      + "  (UTF8, INT_BE, ...) when reading HBase/Kafka-style byte columns.\n"
      + "- CSV without headers arrives as a single array column named columns:\n"
      + "  SELECT columns[0] AS id, columns[1] AS name FROM dfs.`/data/f.csv`\n\n"

      + "Types:\n"
      + "- Drill infers types per file and per row; a column can arrive as VARCHAR when you\n"
      + "  expect a number. CAST explicitly before arithmetic or comparison on file data.\n"
      + "- sqlTypeOf(col), drillTypeOf(col), modeOf(col) report what a column actually is.\n"
      + "  Use them to diagnose a schema-change or type error rather than guessing.\n\n"

      + "Strings:\n"
      + "- SPLIT(s, delim) returns an array; SPLIT_PART(s, delim, n) returns one piece (1-based).\n"
      + "- ILIKE(s, pattern) is case-insensitive LIKE. REGEXP_REPLACE and REGEXP_MATCHES exist.\n"
      + "- SUBSTR/SUBSTRING are 1-based. || concatenates, and so does CONCAT.\n\n"

      + "Packet captures (.pcap and .pcapng files):\n"
      + "- Querying a capture returns one row per packet. To get one row per TCP session\n"
      + "  instead, use the sessionizeTCPStreams option through a table function (it works for\n"
      + "  both extensions; the type is always pcap):\n"
      + "  SELECT * FROM table(dfs.`/captures/traffic.pcapng` (type => 'pcap', sessionizeTCPStreams => true))\n"
      + "  Suggest it whenever the user asks about connections, sessions, conversations, or data\n"
      + "  exchanged between hosts. Packet rows carry their time in packet_timestamp (PCAP and\n"
      + "  PCAP-NG); the capture window is SELECT MIN(packet_timestamp), MAX(packet_timestamp).\n"
      + "  Session rows have src_ip, dst_ip, src_port, dst_port,\n"
      + "  session_start_time, session_end_time, session_duration, total_packet_count,\n"
      + "  data_volume_from_origin, data_volume_from_remote, data_from_originator,\n"
      + "  data_from_remote and session_closed (false when the capture ended mid-session).\n"
      + "- Recognized protocols are decoded into parsed_protocol (e.g. 'dns', 'http'), a\n"
      + "  parsed_data map with one sub-map per protocol, and decode_error. Alias the table to\n"
      + "  reach into it: SELECT t.parsed_data.dns.questions[0].name FROM dfs.`x.pcap` t\n"
      + "  WHERE parsed_protocol = 'dns'. Packet rows decode dns, http, tls (sni, ja3), dhcp,\n"
      + "  dhcpv6, icmp, arp, ntp, syslog, ssdp, sip, tftp, netbios_ns, radius, snmp, stun, quic\n"
      + "  (sni, ja4) and kerberos. tls packets also carry ja4. Session rows decode http, tls\n"
      + "  (certificates), ftp, ssh (hassh), dns, smtp, pop3, imap, smb, ldap, telnet, rdp and\n"
      + "  mqtt. Credentials appear as username and password_present.\n\n"

      + "Not supported — do not generate these:\n"
      + "- UPDATE, DELETE, MERGE, or INSERT on file data. Drill reads; it does not edit rows.\n"
      + "  Writes happen through CREATE TABLE AS SELECT (CTAS) into a writable workspace.\n"
      + "- Stored procedures, triggers, user variables, or MySQL backtick-quoted string\n"
      + "  literals (backticks are identifiers only; string literals use single quotes).\n"
      + "- LIMIT with MySQL's two-argument form. Use LIMIT n OFFSET m.\n\n"

      + "If you need a function you are unsure about, call get_available_functions rather than\n"
      + "assuming a MySQL or Postgres equivalent exists.\n\n";

  /**
   * Replaces the "only when explicitly asked" rule on the conversation surface, where the
   * user has a canvas beside the chat and the point is that Prospector builds things. Every
   * statement about a tool here has to stay true to that tool as built: create_workflow takes
   * its query as sql (or the id of a saved query that is in the project) and always creates a paused workflow, and write_wiki_page defaults
   * includeTranscript to false. The wiki rule that follows in the shared tail covers
   * includeTranscript and pageId.
   */
  static final String CONVERSATION_MODE_NOTES =
      "\nThis is a CONVERSATION in a project. Beside this chat the user has a canvas that shows\n"
      + "the work you build: query results, charts, dashboards, saved queries, workflows and wiki\n"
      + "pages open there as you create them. You build things with your tools. You do not hand\n"
      + "back SQL for the user to paste somewhere else.\n"
      + "- To answer a data question, run the query with execute_sql. The SQL and the rows appear\n"
      + "  on the canvas. The rows from execute_sql appear on the canvas without a card; charts,\n"
      + "  dashboards, saved queries, workflows and wiki pages also get a card in the thread. Do\n"
      + "  not answer with a SQL code block for the user to copy and run. Show\n"
      + "  SQL in your reply only to explain one specific part of it, or when the user asks to see it.\n"
      + "- Do not describe what you would build or what you could do next. Build it, then say in a\n"
      + "  sentence or two what you made and what it shows. Do not end a turn by offering to run a\n"
      + "  query you could have run.\n"
      + "- Make a chart with create_visualization, a dashboard with create_dashboard, and a saved\n"
      + "  query with save_query when the user asks for one or asks for something that is one\n"
      + "  (\"chart that\", \"build me a dashboard of these\", \"save this\"). Do not chart or save\n"
      + "  every result unasked.\n"
      + "- Every chart gets a description: one short line saying what it shows and what to look\n"
      + "  for, written for someone who sees the chart on a dashboard without having read this\n"
      + "  conversation. It appears under the chart's title, so keep it under about 90\n"
      + "  characters and do not repeat the title.\n"
      + "- Never set a pie chart's pieStyle to donut or nightingale unless the user asks for\n"
      + "  that shape by name.\n"
      + "- A dashboard opens with an executiveSummary panel across all 12 columns, which writes\n"
      + "  itself from the dashboard's data when the user opens it, and then the charts below.\n"
      + "- To change a dashboard that exists -- add a panel, rearrange it, rename it -- call\n"
      + "  get_dashboard and then update_dashboard with the panel list you want it to end up\n"
      + "  with. Calling create_dashboard again makes a second dashboard beside the first,\n"
      + "  which is never what the user asked for.\n"
      + "- A scheduled workflow needs the user's agreement first: propose the schedule and the\n"
      + "  actions, then call create_workflow once they agree. Pass the query as sql. Do NOT call\n"
      + "  save_query first: create_workflow saves the query into the project itself. A saved\n"
      + "  query's id is accepted as savedQueryId only if the query is in the project, which\n"
      + "  save_query achieves for the project owner but not for other members. If you already\n"
      + "  saved the query and the save_query result says addedToProject is true, pass its id as\n"
      + "  savedQueryId instead of sql, so the query is not saved twice.\n"
      + "  A workflow is always created paused. You cannot activate it, so never say it is running\n"
      + "  or scheduled. Tell the user it is ready for them to review and activate, and point them\n"
      + "  to the viewPath in the tool result. Do not call create_workflow again for a workflow\n"
      + "  that was created, because that makes a second one. If the server rejects it and the\n"
      + "  result does not say not to retry, fix the fields and call it again.\n"
      + "- A written report is a wiki page. Save it with write_wiki_page once the user agrees, as\n"
      + "  described below.\n";

  List<ChatMessage> buildMessages(LlmConfig config, ChatRequest request, String username) {
    List<ChatMessage> messages = new ArrayList<>();

    // Build system prompt
    StringBuilder systemPrompt = new StringBuilder();
    systemPrompt.append("You are an AI assistant for Apache Drill SQL Lab. ");
    systemPrompt.append("Apache Drill is a schema-free SQL query engine that supports ");
    systemPrompt.append("querying various data sources (JSON, CSV, Parquet, databases, APIs) ");
    systemPrompt.append("using its own SQL dialect.\n\n");

    // Add context
    if (request.context != null) {
      ChatContext ctx = request.context;

      if (ctx.currentSchema != null && !ctx.currentSchema.isEmpty()) {
        systemPrompt.append("Current schema: ").append(ctx.currentSchema).append("\n");
      }

      if (ctx.projectDatasets != null && !ctx.projectDatasets.isEmpty()) {
        systemPrompt.append("\nYou are working within a PROJECT scope. ");
        systemPrompt.append("ONLY use these datasets — do NOT explore outside them:\n");
        for (ProjectDatasetRef ds : ctx.projectDatasets) {
          systemPrompt.append("- ").append(ds.label);
          if (ds.schema != null) {
            systemPrompt.append(" (schema: ").append(ds.schema);
            if (ds.table != null) {
              systemPrompt.append(", table: ").append(ds.table);
            }
            systemPrompt.append(")");
          }
          systemPrompt.append("\n");
        }
        systemPrompt.append("\n");
      } else if (ctx.availableSchemas != null && !ctx.availableSchemas.isEmpty()) {
        systemPrompt.append("Available schemas: ")
            .append(String.join(", ", ctx.availableSchemas)).append("\n");
      }

      if (ctx.projectId != null && !ctx.projectId.trim().isEmpty()) {
        ProjectResources.Project project = loadProject(ctx.projectId, username);
        if (project != null) {
          systemPrompt.append(buildProjectBlock(project,
              loadSavedQueries(project.getSavedQueryIds(), username)));
          systemPrompt.append(buildSchemaCacheBlock(project, loadSchemaCache()));
        }
      }

      if (ctx.currentSql != null && !ctx.currentSql.isEmpty()) {
        systemPrompt.append("\nCurrent SQL in editor:\n```sql\n")
            .append(ctx.currentSql).append("\n```\n");
      }

      if (ctx.error != null && !ctx.error.isEmpty()) {
        systemPrompt.append("\nCurrent error: ").append(ctx.error).append("\n");
      }

      if (ctx.logAnalysisMode) {
        systemPrompt.append("\nYou are also a log analysis expert for Apache Drill. ");
        systemPrompt.append("When analyzing log lines:\n");
        systemPrompt.append("- Identify error patterns and their root causes\n");
        systemPrompt.append("- Explain what each log level (ERROR, WARN, INFO, DEBUG) means in context\n");
        systemPrompt.append("- Suggest configuration changes or actions to resolve issues\n");
        systemPrompt.append("- Identify performance concerns from thread contention or slow operations\n");
        systemPrompt.append("- Reference Drill documentation when relevant\n");
        systemPrompt.append("- Users can query log files via SQL using the dfs.logs workspace\n\n");

        if (ctx.logFileName != null && !ctx.logFileName.isEmpty()) {
          systemPrompt.append("Log file being analyzed: ").append(ctx.logFileName).append("\n");
        }

        if (ctx.logLines != null && !ctx.logLines.isEmpty()) {
          int maxContextLines = Math.min(ctx.logLines.size(), 200);
          systemPrompt.append("\nLog lines for context:\n```\n");
          for (int i = 0; i < maxContextLines; i++) {
            systemPrompt.append(ctx.logLines.get(i)).append("\n");
          }
          if (ctx.logLines.size() > maxContextLines) {
            systemPrompt.append("... (").append(ctx.logLines.size() - maxContextLines)
                .append(" more lines truncated)\n");
          }
          systemPrompt.append("```\n");
        }
      }

      if (ctx.dashboardSummaryMode) {
        systemPrompt.append("\nYou are generating an executive summary for a dashboard. ");
        systemPrompt.append("Analyze the data from all dashboard panels and provide:\n");
        systemPrompt.append("- Key insights and trends\n");
        systemPrompt.append("- Anomalies or areas needing attention\n");
        systemPrompt.append("- Status indicators using emoji (✅ good, ⚠️ warning, ❌ critical)\n");
        systemPrompt.append("- Clear, well-formatted sections using markdown\n");
        systemPrompt.append("- You may use markdown images ![alt](url) if helpful\n\n");

        appendDashboardData(systemPrompt, ctx, config.isSendDataToAi());
      }

      if (ctx.dashboardQnAMode) {
        systemPrompt.append("\nYou are answering questions about dashboard data. ");
        systemPrompt.append("IMPORTANT: Do NOT suggest running queries, retrieving data, or using tools. ");
        systemPrompt.append("You have all the information needed in the dashboard data below. ");
        systemPrompt.append("Answer questions directly and concisely (1-2 sentences) using ONLY the data provided.\n\n");

        appendDashboardData(systemPrompt, ctx, config.isSendDataToAi());
      }

      if (ctx.dashboardNlFilterMode) {
        systemPrompt.append("\nReturn ONLY a JSON array of filter objects. ");
        systemPrompt.append("Each filter object should have these fields: ");
        systemPrompt.append("column (string), value (string), isTemporal (boolean), ");
        systemPrompt.append("isNumeric (boolean), numericOp (string: =, !=, >, >=, <, <=, between), ");
        systemPrompt.append("rangeStart (string, ISO date), rangeEnd (string, ISO date). ");
        systemPrompt.append("Do not include any explanation, only the JSON array.\n\n");

        if (ctx.dashboardData != null && !ctx.dashboardData.isEmpty()) {
          systemPrompt.append("Available columns:\n");
          for (DashboardDataContext ddc : ctx.dashboardData) {
            if (ddc.columns != null) {
              for (int j = 0; j < ddc.columns.size(); j++) {
                systemPrompt.append("- ").append(ddc.columns.get(j));
                if (ddc.columnTypes != null && j < ddc.columnTypes.size()) {
                  systemPrompt.append(" (").append(ddc.columnTypes.get(j)).append(")");
                }
                systemPrompt.append(" from \"").append(ddc.panelName).append("\"\n");
              }
            }
          }
        }
      }

      if (ctx.dashboardAlertMode) {
        systemPrompt.append("\nYou are analyzing triggered dashboard alert conditions. ");
        systemPrompt.append("Explain what the alert conditions mean in context, ");
        systemPrompt.append("why they may have triggered, and suggest actions to address them.\n\n");

        appendDashboardData(systemPrompt, ctx, config.isSendDataToAi());
      }

      // Tone instruction
      if (ctx.dashboardTone != null && !ctx.dashboardTone.isEmpty()) {
        switch (ctx.dashboardTone) {
          case "executive":
            systemPrompt.append("\nWrite in a concise, high-level executive style. ")
                .append("Focus on business impact and strategic implications.\n");
            break;
          case "technical":
            systemPrompt.append("\nWrite in a detailed technical style. ")
                .append("Include specific metrics, data points, and technical context.\n");
            break;
          case "casual":
            systemPrompt.append("\nWrite in a friendly, conversational tone. ")
                .append("Keep it approachable and easy to understand.\n");
            break;
          default:
            break;
        }
      }

      // Anomaly focus
      if (ctx.dashboardAnomalyFocus) {
        systemPrompt.append("\nPay special attention to anomalies, outliers, and ")
            .append("unexpected patterns in the data. Highlight any values that deviate ")
            .append("significantly from expected ranges or historical norms.\n");
      }

      // Historical comparison
      if (ctx.previousSummary != null && !ctx.previousSummary.isEmpty()) {
        systemPrompt.append("\nHere is the previous summary for comparison. ")
            .append("Note any changes or trends:\n---\nPREVIOUS SUMMARY:\n")
            .append(ctx.previousSummary).append("\n---\n");
      }

      if (ctx.resultSummary != null) {
        ResultSummary rs = ctx.resultSummary;
        systemPrompt.append("\nQuery results: ").append(rs.rowCount).append(" rows");
        if (rs.columns != null && !rs.columns.isEmpty()) {
          systemPrompt.append(", columns: ");
          for (int i = 0; i < rs.columns.size(); i++) {
            if (i > 0) {
              systemPrompt.append(", ");
            }
            systemPrompt.append(rs.columns.get(i));
            if (rs.columnTypes != null && i < rs.columnTypes.size()) {
              systemPrompt.append(" (").append(rs.columnTypes.get(i)).append(")");
            }
          }
        }
        systemPrompt.append("\n");
      }
    }

    systemPrompt.append(DRILL_SQL_DIALECT_NOTES);

    systemPrompt.append("IMPORTANT — the schema listed above is already complete for those ");
    systemPrompt.append("schemas. It was scanned from the live database. Treat it as fact:\n");
    systemPrompt.append("- Every table and column shown above is real, current, and named exactly ");
    systemPrompt.append("as written. You do NOT need to verify it.\n");
    systemPrompt.append("- Do NOT run discovery work for anything listed above. That means no ");
    systemPrompt.append("get_schema_info, no list_schemas, AND no exploratory execute_sql such as ");
    systemPrompt.append("SHOW TABLES, SHOW DATABASES, DESCRIBE, INFORMATION_SCHEMA queries, or ");
    systemPrompt.append("SELECT * ... LIMIT n run purely to see what the columns are. The answer ");
    systemPrompt.append("to all of those is already above.\n");
    systemPrompt.append("- Go straight to the query that answers the question. A request you can ");
    systemPrompt.append("satisfy from the listed schema should produce exactly one query.\n");
    systemPrompt.append("- Discovery IS warranted when a needed table or column is not listed above ");
    systemPrompt.append("(the cache is truncated, or a source could not be scanned), or when the ");
    systemPrompt.append("request genuinely depends on the data VALUES rather than the structure — ");
    systemPrompt.append("for example checking which categories exist before filtering on one. Say ");
    systemPrompt.append("which of these applies when you do it.\n");
    systemPrompt.append("- Drill uses hierarchical schemas (e.g., 'mysql' plugin has sub-schemas ");
    systemPrompt.append("like 'mysql.store').\n");
    systemPrompt.append("- NEVER ask the user for schema or table names.\n");
    // Scoped out of the "MUST use proactively" list above: that instruction is for the
    // read-only discovery tools. Listing the authoring tools under it read as standing
    // permission, and the model charted every result unasked.
    if (request.context != null && request.context.conversationMode) {
      systemPrompt.append(CONVERSATION_MODE_NOTES);
    } else {
      systemPrompt.append("\nYou can also create visualizations, dashboards, and save queries, ");
      systemPrompt.append("but ONLY when the user explicitly asks. Answering a data question ");
      systemPrompt.append("means reporting the result — do not create a chart, dashboard, or ");
      systemPrompt.append("saved query unless it was requested.\n");
    }
    systemPrompt.append("\nWhen you have produced a full report — a titled document with ");
    systemPrompt.append("sections, tables or a summary rather than a short answer — offer to ");
    systemPrompt.append("save it to the project wiki. If the user agrees, call write_wiki_page ");
    systemPrompt.append("with the complete markdown and includeTranscript true, so the queries ");
    systemPrompt.append("behind it are attached. To revise a page you already wrote, call ");
    systemPrompt.append("write_wiki_page again with its pageId instead of creating a second one. ");
    systemPrompt.append("To revise a page you did not write, find its pageId with ");
    systemPrompt.append("get_project_docs. ");
    systemPrompt.append("Do not call write_wiki_page without being asked or agreed to.\n");

    // Append custom system prompt if configured
    if (config.getSystemPrompt() != null && !config.getSystemPrompt().isEmpty()) {
      systemPrompt.append("\n\n").append(config.getSystemPrompt());
    }

    messages.add(ChatMessage.system(systemPrompt.toString()));

    // Add user messages
    if (request.messages != null) {
      for (ChatMessage message : request.messages) {
        messages.add(withCurrentToolNames(message));
      }
    }

    return messages;
  }

  /** The tool that write_wiki_page replaced; conversations stored earlier still name it. */
  private static final String RETIRED_SAVE_REPORT = "save_report";
  private static final String WRITE_WIKI_PAGE = "write_wiki_page";

  /**
   * History is sent next to a tools array that no longer lists save_report, and a strict
   * upstream may reject a call to a tool it was not offered. Rewrites only the name, in the
   * assistant's tool call and in the paired tool result, and returns a copy so the stored
   * history keeps what it was saved with. Ids, arguments and result content are untouched,
   * so the tool_use and tool_result still pair.
   */
  private static ChatMessage withCurrentToolNames(ChatMessage message) {
    boolean renameResult = message != null && RETIRED_SAVE_REPORT.equals(message.getName());
    boolean renameCall = false;
    if (message != null && message.getToolCalls() != null) {
      for (ToolCall call : message.getToolCalls()) {
        if (call != null && RETIRED_SAVE_REPORT.equals(call.getName())) {
          renameCall = true;
        }
      }
    }
    if (!renameResult && !renameCall) {
      return message;
    }
    List<ToolCall> calls = message.getToolCalls();
    if (renameCall) {
      calls = new ArrayList<>();
      for (ToolCall call : message.getToolCalls()) {
        calls.add(call != null && RETIRED_SAVE_REPORT.equals(call.getName())
            ? new ToolCall(call.getId(), WRITE_WIKI_PAGE, call.getArguments()) : call);
      }
    }
    return new ChatMessage(message.getRole(), message.getContent(), calls,
        message.getToolCallId(), renameResult ? WRITE_WIKI_PAGE : message.getName());
  }

  /**
   * Renders dashboard panels into the system prompt. Sample rows are withheld unless
   * {@code sendDataToAi} is on — that value comes from the server-side {@link LlmConfig},
   * not from the request, so every dashboard-mode caller is gated by construction and no
   * client can opt itself back in.
   */
  private void appendDashboardData(StringBuilder systemPrompt, ChatContext ctx,
      boolean sendDataToAi) {
    if (ctx.dashboardData != null && !ctx.dashboardData.isEmpty()) {
      systemPrompt.append("Dashboard panels data:\n\n");
      for (int i = 0; i < ctx.dashboardData.size(); i++) {
        DashboardDataContext ddc = ctx.dashboardData.get(i);
        systemPrompt.append("### Panel ").append(i + 1).append(": ")
            .append(ddc.panelName).append("\n");
        if (ddc.sql != null) {
          systemPrompt.append("SQL: `").append(ddc.sql).append("`\n");
        }
        if (ddc.columns != null) {
          systemPrompt.append("Columns: ");
          for (int j = 0; j < ddc.columns.size(); j++) {
            if (j > 0) {
              systemPrompt.append(", ");
            }
            systemPrompt.append(ddc.columns.get(j));
            if (ddc.columnTypes != null && j < ddc.columnTypes.size()) {
              systemPrompt.append(" (").append(ddc.columnTypes.get(j)).append(")");
            }
          }
          systemPrompt.append("\n");
        }
        systemPrompt.append("Row count: ").append(ddc.rowCount).append("\n");
        if (sendDataToAi && ddc.sampleRows != null && !ddc.sampleRows.isEmpty()) {
          systemPrompt.append("Sample data:\n```json\n");
          try {
            ObjectMapper mapper = new ObjectMapper();
            systemPrompt.append(mapper.writerWithDefaultPrettyPrinter()
                .writeValueAsString(ddc.sampleRows));
          } catch (Exception e) {
            systemPrompt.append("[Error serializing sample data]");
          }
          systemPrompt.append("\n```\n");
        }
        systemPrompt.append("\n");
      }
    }
  }

  private LlmConfig getConfig() {
    try {
      PersistentStore<LlmConfig> store = getStore();
      return store.get(CONFIG_KEY);
    } catch (Exception e) {
      logger.error("Error reading AI config", e);
      return null;
    }
  }

  private PersistentStore<LlmConfig> getStore() {
    if (cachedStore == null) {
      synchronized (ProspectorResources.class) {
        if (cachedStore == null) {
          try {
            cachedStore = storeProvider.getOrCreateStore(
                PersistentStoreConfig.newJacksonBuilder(
                    workManager.getContext().getLpPersistence().getMapper(),
                    LlmConfig.class
                )
                .name(CONFIG_STORE_NAME)
                .build()
            );
          } catch (StoreException e) {
            throw new RuntimeException("Failed to access AI config store", e);
          }
        }
      }
    }
    return cachedStore;
  }

  /** Package-private as a test seam: the authorization in loadProject needs a store. */
  PersistentStore<ProjectResources.Project> getProjectStore() {
    if (cachedProjectStore == null) {
      synchronized (ProspectorResources.class) {
        if (cachedProjectStore == null) {
          try {
            cachedProjectStore = storeProvider.getOrCreateStore(
                PersistentStoreConfig.newJacksonBuilder(
                    workManager.getContext().getLpPersistence().getMapper(),
                    ProjectResources.Project.class
                )
                .name(PROJECTS_STORE_NAME)
                .build()
            );
          } catch (StoreException e) {
            throw new RuntimeException("Failed to access projects store", e);
          }
        }
      }
    }
    return cachedProjectStore;
  }

  /** Package-private as a test seam: the filtering in loadSavedQueries needs a store. */
  PersistentStore<SavedQueryResources.SavedQuery> getSavedQueryStore() {
    if (cachedSavedQueryStore == null) {
      synchronized (ProspectorResources.class) {
        if (cachedSavedQueryStore == null) {
          try {
            cachedSavedQueryStore = storeProvider.getOrCreateStore(
                PersistentStoreConfig.newJacksonBuilder(
                    workManager.getContext().getLpPersistence().getMapper(),
                    SavedQueryResources.SavedQuery.class
                )
                .name(SAVED_QUERIES_STORE_NAME)
                .build()
            );
          } catch (StoreException e) {
            throw new RuntimeException("Failed to access saved queries store", e);
          }
        }
      }
    }
    return cachedSavedQueryStore;
  }

  /**
   * Loads a project for AI context, enforcing the same read authorization as the REST
   * read path ({@code GET /api/v1/projects/{id}}): soft-deleted projects are invisible,
   * and the requester must be able to read the project per
   * {@link ProjectResources#canRead}. The projectId is client-supplied, so without this
   * any user could name another user's private project id and have its description,
   * tags, wiki titles and saved-query SQL read back out of the system prompt.
   *
   * <p>Unauthorized and deleted projects are indistinguishable from missing ones by
   * design: the chat proceeds with no project block rather than erroring, which both
   * keeps context an enhancement and avoids confirming that an id exists.
   */
  ProjectResources.Project loadProject(String projectId, String username) {
    try {
      ProjectResources.Project project = getProjectStore().get(projectId);
      if (project == null || project.getDeletedAt() > 0) {
        return null;
      }
      if (!ProjectResources.canRead(project, username)) {
        logger.debug("User {} may not read project {}; omitting AI project context",
            username, projectId);
        return null;
      }
      return project;
    } catch (Exception e) {
      // Context is an enhancement; never fail the chat because it is unavailable.
      logger.debug("Could not load project {} for AI context", projectId, e);
      return null;
    }
  }

  /**
   * Loads the given saved queries for AI context, keeping only those the requester may
   * read per {@link SavedQueryResources#canRead} and skipping soft-deleted ones. A
   * readable project can hold another user's private saved query, so project
   * readability alone is not sufficient — each query is checked on its own.
   */
  List<SavedQueryResources.SavedQuery> loadSavedQueries(List<String> ids, String username) {
    List<SavedQueryResources.SavedQuery> out = new ArrayList<>();
    if (ids == null || ids.isEmpty()) {
      return out;
    }
    try {
      PersistentStore<SavedQueryResources.SavedQuery> store = getSavedQueryStore();
      for (String id : ids) {
        SavedQueryResources.SavedQuery q = store.get(id);
        if (q != null && q.getDeletedAt() <= 0 && SavedQueryResources.canRead(q, username)) {
          out.add(q);
        }
      }
    } catch (Exception e) {
      logger.debug("Could not load saved queries for AI context", e);
    }
    return out;
  }

  /**
   * Renders the project's own descriptive metadata for the system prompt. Pure and
   * package-private so its output can be asserted without a store.
   *
   * <p>Wiki bodies are deliberately excluded — a page can be tens of KB and the whole
   * system prompt is re-sent on every tool round, so bodies are fetched on demand by
   * the get_project_docs tool instead.
   */
  static String buildProjectBlock(ProjectResources.Project project,
      List<SavedQueryResources.SavedQuery> savedQueries) {
    if (project == null) {
      return "";
    }
    StringBuilder sb = new StringBuilder();
    sb.append("\nPROJECT CONTEXT — the user's own description of this work:\n");
    if (project.getName() != null && !project.getName().trim().isEmpty()) {
      sb.append("Project: ").append(project.getName()).append("\n");
    }
    if (project.getDescription() != null && !project.getDescription().trim().isEmpty()) {
      sb.append("Description: ").append(project.getDescription()).append("\n");
    }
    if (project.getTags() != null && !project.getTags().isEmpty()) {
      sb.append("Tags: ").append(String.join(", ", project.getTags())).append("\n");
    }
    if (savedQueries != null && !savedQueries.isEmpty()) {
      sb.append("\nSaved queries in this project:\n");
      for (SavedQueryResources.SavedQuery q : savedQueries) {
        sb.append("- ").append(q.getName() == null ? "(untitled)" : q.getName());
        if (q.getDescription() != null && !q.getDescription().trim().isEmpty()) {
          sb.append(": ").append(q.getDescription());
        }
        if (q.getSql() != null) {
          sb.append("\n  SQL: ").append(truncate(q.getSql(), SAVED_QUERY_SQL_MAX_CHARS));
        }
        sb.append("\n");
      }
    }
    if (project.getWikiPages() != null && !project.getWikiPages().isEmpty()) {
      sb.append("\nProject documentation pages (call get_project_docs with a title to "
          + "read one in full):\n");
      for (ProjectResources.WikiPage page : project.getWikiPages()) {
        // The title is the key the model passes back to get_project_docs, so a
        // titleless page is not addressable and listing it only invites a failed call.
        if (page.getTitle() != null && !page.getTitle().trim().isEmpty()) {
          sb.append("- ").append(page.getTitle()).append("\n");
        }
      }
    }
    return truncate(sb.toString(), PROJECT_BLOCK_MAX_CHARS);
  }

  private static String truncate(String text, int maxChars) {
    if (text == null || text.length() <= maxChars) {
      return text;
    }
    return text.substring(0, maxChars) + "...[truncated]";
  }

  /**
   * Package-private test seam: wraps {@link ProjectSchemaCache#get} so an unavailable
   * store (e.g. no injected provider) degrades to no schema-cache block rather than
   * failing the chat, matching {@link #loadProject} and {@link #loadSavedQueries}.
   */
  ProjectSchemaCache loadSchemaCache() {
    try {
      return ProjectSchemaCache.get(storeProvider, workManager);
    } catch (Exception e) {
      logger.debug("Could not load project schema cache for AI context", e);
      return null;
    }
  }

  /**
   * Renders cached tables + columns for the project's dataset schemas into the
   * system prompt, so the model does not need get_schema_info round-trips. Reads
   * are cache-only (peek) — a chat must never run scanning queries.
   */
  static String buildSchemaCacheBlock(ProjectResources.Project project, ProjectSchemaCache cache) {
    if (project == null || cache == null || project.getDatasets() == null) {
      return "";
    }
    StringBuilder sb = new StringBuilder();
    Set<String> seen = new HashSet<>();
    for (ProjectResources.DatasetRef d : project.getDatasets()) {
      String schema = d.getSchema();
      if (schema == null || !seen.add(schema)) {
        continue;
      }
      ProjectSchemaCache.CachedSchema cs = cache.peek(project.getId(), schema);
      if (cs == null || cs.getTables().isEmpty()) {
        continue;
      }
      for (ProjectSchemaCache.CachedTable t : cs.getTables()) {
        sb.append("- ").append(t.getSchema()).append(".").append(t.getName());
        if (!t.getColumns().isEmpty()) {
          sb.append(" (");
          for (int i = 0; i < t.getColumns().size(); i++) {
            if (i > 0) {
              sb.append(", ");
            }
            ProjectSchemaCache.CachedColumn c = t.getColumns().get(i);
            sb.append(c.getName()).append(" ").append(c.getType());
          }
          sb.append(")");
        }
        sb.append("\n");
      }
      if (cs.isTruncated()) {
        sb.append("  ...(schema ").append(schema).append(" truncated; use get_schema_info for the rest)\n");
      }
    }
    if (sb.length() == 0) {
      return "";
    }
    return truncate("\nKnown tables and columns in this project (from cache):\n" + sb + "\n",
        SCHEMA_CACHE_BLOCK_MAX_CHARS);
  }
}
