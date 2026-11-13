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
package org.apache.drill.exec.server.rest.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.ProjectResources.Project;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.server.rest.workflow.ActionOutcome;
import org.apache.drill.exec.server.rest.workflow.Workflow;
import org.apache.drill.exec.server.rest.workflow.WorkflowPermissions;
import org.apache.drill.exec.server.rest.workflow.WorkflowRun;
import org.apache.drill.exec.server.rest.workflow.WorkflowRunner;
import org.apache.drill.exec.server.rest.workflow.WorkflowServices;
import org.apache.drill.exec.store.sys.PersistentStore;
import org.apache.drill.exec.store.sys.PersistentStoreProvider;
import org.apache.drill.exec.work.WorkManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Explains a failure the Projects page has already flagged. {@code errorMessage} of
 * "Saved query not found: q-4471" is true and is not a fix, so Prospector reads the
 * failed object, its configuration and the error, and says what went wrong and what
 * to do about it.
 *
 * <p>The diagnosis is produced on request, as the clicking user, synchronously. Doing
 * it eagerly at failure time would mean a provider call with nobody present: it would
 * need an owner to attribute the AI usage to, and under {@code sendDataToAi: false}
 * the prompt could not carry the error or the configuration, which is most of what a
 * diagnosis needs. The cost of running on click is a short wait, once per distinct
 * failure, which is what the cache is for.
 */
@jakarta.ws.rs.Path("/api/v1/diagnose")
@Tag(name = "Models", description = "Failure diagnosis")
@RolesAllowed(DrillUserPrincipal.AUTHENTICATED_ROLE)
public class DiagnosisResources {
  private static final Logger logger = LoggerFactory.getLogger(DiagnosisResources.class);

  /** Long enough for a paragraph and a remedy, short enough to read on a card. */
  static final int MAX_CHARS = 1500;

  /** The feature slug a diagnosis's provider call is recorded under in /ai-analytics. */
  static final String DIAGNOSIS_FEATURE = "failure_diagnosis";

  /** How many diagnoses are kept. Bounded so a flapping cluster cannot grow it forever. */
  static final int MAX_CACHED = 500;

  /**
   * Diagnoses already produced, keyed by object kind, object id, whether query data was
   * shared when it was produced, and a hash of the error text behind it. A changed error
   * is diagnosed afresh, an unchanged one is not paid for twice, and a diagnosis made
   * under one data-sharing setting is never served under the other: a rich answer must
   * not outlive the policy that allowed it, and a thin one must not be pinned after an
   * administrator allows more. Deliberately in memory: a restart simply re-diagnoses,
   * and nothing here is worth a store write or the error text sitting in ZooKeeper.
   *
   * <p>Access-ordered, so at the bound it is the coldest entry that goes.
   */
  private static final Map<String, String> CACHE =
      new LinkedHashMap<String, String>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
          return size() > MAX_CACHED;
        }
      };

  @Inject
  WorkManager workManager;

  @Inject
  DrillUserPrincipal principal;

  @Inject
  PersistentStoreProvider storeProvider;

  public static final String WORKFLOW = "workflow";
  public static final String MODEL = "model";

  /** The body of a diagnosis request: which kind of thing broke, and which one. */
  public static class DiagnosisRequest {
    @JsonProperty
    public String kind;
    @JsonProperty
    public String id;
  }

  /** What the caller gets back. An empty diagnosis is an answer, not an error. */
  public static class Diagnosis {
    @JsonProperty
    public String diagnosis = "";
    @JsonProperty
    public boolean cached;

    Diagnosis(String diagnosis, boolean cached) {
      this.diagnosis = diagnosis == null ? "" : diagnosis;
      this.cached = cached;
    }
  }

  /** A plain {@code {"message": ...}} body, matching the other model endpoints. */
  public static class MessageResponse {
    @JsonProperty
    public String message;

    MessageResponse(String message) {
      this.message = message;
    }
  }

  @POST
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Diagnose a failure",
      description = "Asks Prospector why a workflow or model failed and what to do about it")
  public Response diagnose(DiagnosisRequest request) {
    if (request == null || isBlank(request.id)) {
      return error(Response.Status.BAD_REQUEST, "An id is required");
    }
    if (!WORKFLOW.equals(request.kind) && !MODEL.equals(request.kind)) {
      return error(Response.Status.BAD_REQUEST, "A kind of workflow or model is required");
    }
    Diagnoser diagnoser = diagnoser();
    if (diagnoser == null) {
      // Nothing to call the provider with; the run log still shows the raw error.
      return Response.ok(new Diagnosis("", false)).build();
    }
    try {
      return Response.ok(diagnoser.diagnose(
          request.kind, request.id, principal.getName(), principal.isAdminUser())).build();
    } catch (WebApplicationException e) {
      return e.getResponse();
    }
  }

  /**
   * The diagnoser this request runs through, or null when the workflow runner is not up
   * and there is nothing to call a provider with. Overridden in tests to inject a fake
   * provider; the stores themselves are the real ones either way.
   */
  Diagnoser diagnoser() {
    WorkflowRunner runner = WorkflowRunner.getInstance();
    if (runner == null) {
      return null;
    }
    // The runner's own store, not a fresh WorkflowStores: PersistentStoreConfig's
    // hashCode folds in fresh Jackson reader and writer identities, so every new
    // WorkflowStores misses the caching provider and opens another store object. Over
    // a write-disabled local provider that is a NoWriteLocalStore holding no runs at
    // all, and the diagnosis would quietly find no failure. This is the store the
    // runner writes runs through.
    return new Diagnoser(
        new ModelStores(storeProvider, workManager),
        runner.stores().runs(),
        ProjectResources.openStore(storeProvider, workManager),
        runner,
        // As the clicking user, like every other file access in this feature.
        (modelPath, userName) -> ModelResources.modelFileExists(
            workManager.getContext().getStorage(), workManager, userName, modelPath));
  }

  /** Drops every cached diagnosis. For tests. */
  static void clearCache() {
    synchronized (CACHE) {
      CACHE.clear();
    }
  }

  // ==================== The diagnosis proper ====================

  /**
   * Reads the failed object, asks the provider about it and caches the answer. Built
   * around injected stores and services so it can be exercised without a provider.
   */
  static class Diagnoser {
    private final ModelStores models;
    private final PersistentStore<WorkflowRun> runs;
    private final PersistentStore<Project> projects;
    private final WorkflowServices services;
    private final DriftMonitor.FileCheck files;

    Diagnoser(ModelStores models, PersistentStore<WorkflowRun> runs,
        PersistentStore<Project> projects, WorkflowServices services) {
      this(models, runs, projects, services, (modelPath, userName) -> true);
    }

    Diagnoser(ModelStores models, PersistentStore<WorkflowRun> runs,
        PersistentStore<Project> projects, WorkflowServices services,
        DriftMonitor.FileCheck files) {
      this.models = models;
      this.runs = runs;
      this.projects = projects;
      this.services = services;
      this.files = files;
    }

    /**
     * Diagnoses one object as the given user.
     *
     * @throws WebApplicationException 404 when the object or its project is gone,
     *     403 when this user may not read it. Neither reaches the provider.
     */
    Diagnosis diagnose(String kind, String id, String user, boolean admin) {
      Failure failure = MODEL.equals(kind)
          ? modelFailure(id, user)
          : workflowFailure(id, user, admin);
      if (failure == null) {
        // Nothing is wrong with it, or nothing recorded says what is. Either way there
        // is nothing to explain, and no reason to spend a provider call finding out.
        return new Diagnosis("", false);
      }

      // Read before the cache is consulted, because it is part of the key: a diagnosis
      // produced while query data could be shared must not be served after it cannot.
      // The read goes to the AI config store, which can throw; a broken store must not
      // turn a click-through into a 500, and withholding is the safe reading of a
      // setting Drill could not establish.
      boolean sendData;
      try {
        sendData = services.sendDataToAi();
      } catch (Exception e) {
        logger.info("Cannot read the Prospector data-sharing setting, withholding: {}",
            e.getMessage());
        sendData = false;
      }
      String key = cacheKey(kind, id, sendData, failure.errorText);
      synchronized (CACHE) {
        String hit = CACHE.get(key);
        if (hit != null) {
          return new Diagnosis(hit, true);
        }
      }

      String prompt = buildPrompt(failure, sendData);
      String text;
      try {
        text = services.summarize(prompt, MAX_CHARS, user, DIAGNOSIS_FEATURE);
      } catch (Exception e) {
        // Prospector unconfigured, disabled, or the call failed. The failure itself is
        // still visible in the run log, so the diagnosis degrades rather than breaking
        // the page with a 500. Nothing is cached, so a later click tries again.
        logger.info("No diagnosis for {} {}: {}", kind, id, e.getMessage());
        return new Diagnosis("", false);
      }
      if (text == null || text.trim().isEmpty()) {
        return new Diagnosis("", false);
      }
      synchronized (CACHE) {
        CACHE.put(key, text);
      }
      return new Diagnosis(text, false);
    }

    /** The project behind an id, or a refusal. */
    private Project project(String projectId) {
      Project project = projectId == null ? null : projects.get(projectId);
      if (project == null || project.getDeletedAt() > 0) {
        throw refusal(Response.Status.NOT_FOUND, "Project not found");
      }
      return project;
    }

    /** What is wrong with a workflow, or null when nothing recorded is. */
    private Failure workflowFailure(String id, String user, boolean admin) {
      Workflow workflow = models.workflows().get(id);
      if (workflow == null) {
        throw refusal(Response.Status.NOT_FOUND, "Workflow not found");
      }
      Project project = project(workflow.projectId);
      if (!WorkflowPermissions.canView(project, user, admin)) {
        throw refusal(Response.Status.FORBIDDEN, "You do not have access to this workflow");
      }

      Failure failure = new Failure(WORKFLOW, workflow.name);
      WorkflowRun run = lastFailedRun(id);
      if (run != null) {
        failure.status = run.status;
        failure.errorText = blankToNull(run.errorMessage);
        ActionOutcome failed = failedAction(run);
        if (failed != null) {
          failure.failedAction = failed.type;
          if (failure.errorText == null) {
            failure.errorText = blankToNull(failed.error);
          }
        }
      }
      if (failure.errorText == null && isDisabled(workflow)) {
        // No failed run, but the runner took the workflow out of service; that is the
        // thing the user clicked through on, so explain it instead.
        failure.status = workflow.status;
        failure.errorText = "The workflow was disabled by Drill with status " + workflow.status;
      }
      if (failure.errorText == null) {
        return null;
      }
      if (failure.status == null) {
        failure.status = workflow.lastStatus;
      }
      failure.config.add("consecutive failures: " + workflow.consecutiveFailures);
      if (workflow.schedule != null) {
        failure.config.add("schedule: " + workflow.schedule.frequency
            + " at " + workflow.schedule.timeOfDay
            + ", timeout " + workflow.schedule.timeoutSeconds + "s");
      }
      String sql = savedQuerySql(workflow.savedQueryId);
      if (sql != null) {
        failure.config.add("query: " + sql);
      }
      return failure;
    }

    /**
     * What is wrong with a model, or null when nothing is. A drifting model is not a
     * failure: it measured fine and the data moved, which the drift page already says.
     */
    private Failure modelFailure(String id, String user) {
      ModelRegistration model = models.models().get(id);
      if (model == null) {
        throw refusal(Response.Status.NOT_FOUND, "Model not found");
      }
      Project project = project(model.projectId);
      // Bare canRead with no admin bypass, as ModelResources.checkProject does.
      if (!ProjectResources.canRead(project, user)) {
        throw refusal(Response.Status.FORBIDDEN, "You do not have access to this project");
      }

      Failure failure = new Failure(MODEL, model.name);
      failure.status = model.healthState;
      // One model, one probe, on a click: a check writes file-missing into the stored
      // state, but a file that went since then would otherwise be diagnosed as whatever
      // monitoring last measured, while the Models tab already calls it file-missing.
      // The health endpoint cannot do this — it runs for every project on the Projects
      // page — so the badge is the one that waits for the next check.
      boolean fileMissing = !files.exists(model.modelPath, user);
      if (fileMissing) {
        failure.status = ModelRegistration.HealthState.FILE_MISSING;
      }
      boolean broken = fileMissing
          || ModelRegistration.HealthState.SCHEMA_CHANGED.equals(model.healthState)
          || ModelRegistration.HealthState.FILE_MISSING.equals(model.healthState);
      String detail = latestDetail(id, broken);
      if (broken) {
        failure.errorText = detail != null ? detail
            : fileMissing
                ? "The model file " + model.modelPath + " no longer resolves"
                : "The last drift check reported " + model.healthState + " without a detail";
      } else if (detail != null) {
        // A check that could not measure at all: the detail is the only account of why.
        failure.status = DriftSeries.NOT_MEASURED;
        failure.errorText = detail;
      } else {
        return null;
      }

      if (model.modelPath != null) {
        failure.config.add("model file: " + model.modelPath);
      }
      if (model.trainingQuery != null) {
        failure.config.add("training query: " + model.trainingQuery);
      }
      ModelStores.ScoringQuery scoring = models.scoringSql(model);
      failure.config.add(scoring == null
          ? "scoring target: does not resolve to a query"
          : "scoring query: " + scoring.sql);
      if (model.driftPsi != null) {
        failure.config.add("last PSI: " + model.driftPsi);
      }
      return failure;
    }

    /**
     * The detail of the most recent relevant drift point: the broken state's own point
     * when the model is in one, otherwise the most recent unmeasurable check.
     */
    private String latestDetail(String modelId, boolean broken) {
      DriftSeries series = models.driftSeries().get(modelId);
      if (series == null || series.points == null) {
        return null;
      }
      for (int i = series.points.size() - 1; i >= 0; i--) {
        DriftSeries.Point point = series.points.get(i);
        if (point == null) {
          continue;
        }
        boolean wanted = broken
            ? ModelRegistration.HealthState.SCHEMA_CHANGED.equals(point.state)
                || ModelRegistration.HealthState.FILE_MISSING.equals(point.state)
            : DriftSeries.NOT_MEASURED.equals(point.state);
        if (wanted) {
          return blankToNull(point.detail);
        }
        if (!broken && point.psi != null) {
          // A measured point newer than any unmeasurable one: monitoring recovered.
          return null;
        }
      }
      return null;
    }

    /**
     * The most recent failed run of a workflow, or null. This scans the runs store, and
     * it runs before the cache is consulted, because the error text it finds is part of
     * the cache key: a diagnosis cannot be looked up without first reading what broke.
     */
    private WorkflowRun lastFailedRun(String workflowId) {
      WorkflowRun best = null;
      Iterator<Map.Entry<String, WorkflowRun>> it = runs.getAll();
      while (it.hasNext()) {
        WorkflowRun run = it.next().getValue();
        if (run == null || !workflowId.equals(run.scheduleId) || !"error".equals(run.status)) {
          continue;
        }
        if (best == null || compare(run.executedAt, best.executedAt) > 0) {
          best = run;
        }
      }
      return best;
    }

    private String savedQuerySql(String savedQueryId) {
      if (savedQueryId == null) {
        return null;
      }
      org.apache.drill.exec.server.rest.SavedQueryResources.SavedQuery query =
          models.savedQueries().get(savedQueryId);
      return query == null ? null : query.getSql();
    }
  }

  /** The facts a diagnosis is built from. */
  static class Failure {
    final String kind;
    final String name;
    String status;
    String failedAction;
    String errorText;
    final List<String> config = new ArrayList<>();

    Failure(String kind, String name) {
      this.kind = kind;
      this.name = name;
    }
  }

  /**
   * Builds the prompt. With data sharing off it carries only the kind of object, its
   * status and which action failed: no error text, no SQL, no configuration, no rows.
   * The caller still gets a diagnosis, a thinner one, which is the same discipline
   * {@code AiSummaryAction} applies to a run summary.
   */
  static String buildPrompt(Failure failure, boolean sendData) {
    StringBuilder sb = new StringBuilder();
    sb.append("You are diagnosing a failure in Apache Drill for the user who just clicked "
        + "through to it. Say in plain English what went wrong and what to do about it. "
        + "Do not restate the error.\n");
    sb.append("object kind: ").append(failure.kind).append('\n');
    sb.append("status: ").append(failure.status == null ? "unknown" : failure.status).append('\n');
    if (failure.failedAction != null) {
      sb.append("failed action: ").append(failure.failedAction).append('\n');
    }
    if (sendData) {
      sb.append("name: ").append(failure.name == null ? "" : failure.name).append('\n');
      sb.append("error: ").append(failure.errorText).append('\n');
      for (String line : failure.config) {
        sb.append(line).append('\n');
      }
    } else {
      sb.append("The administrator does not allow query data to be sent to the model, so "
          + "the error text and the configuration are withheld. Diagnose what you can from "
          + "the status and the failed action, and say what the user should look at.\n");
    }
    return sb.toString();
  }

  /**
   * kind, id, the data-sharing setting and a hash of the error: only a changed error, or
   * a changed setting, buys a new diagnosis.
   */
  static String cacheKey(String kind, String id, boolean sendData, String errorText) {
    return kind + ':' + id + ':' + (sendData ? "full" : "thin") + ':' + hash(errorText);
  }

  private static String hash(String text) {
    String value = text == null ? "" : text;
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] bytes = digest.digest(value.getBytes(StandardCharsets.UTF_8));
      StringBuilder sb = new StringBuilder();
      for (int i = 0; i < 8; i++) {
        sb.append(String.format("%02x", bytes[i]));
      }
      return sb.toString();
    } catch (NoSuchAlgorithmException e) {
      // Every JRE ships SHA-256, and a weaker fallback key would silently make two
      // different errors share a diagnosis, so there is nothing safe to fall back to.
      throw new IllegalStateException("SHA-256 is unavailable", e);
    }
  }

  private static ActionOutcome failedAction(WorkflowRun run) {
    if (run.actions == null) {
      return null;
    }
    for (ActionOutcome outcome : run.actions) {
      if (outcome != null && ActionOutcome.ERRORED.equals(outcome.outcome)) {
        return outcome;
      }
    }
    return null;
  }

  private static boolean isDisabled(Workflow workflow) {
    return "expired".equals(workflow.status) || "owner_lost_access".equals(workflow.status);
  }

  /**
   * Orders two {@code executedAt} stamps. The runner writes them as instants in UTC
   * ({@code 2026-11-13T02:00:00Z}), which a lexical compare would also order correctly,
   * but an offset form would not, so they are parsed.
   */
  private static int compare(String a, String b) {
    if (a == null) {
      return b == null ? 0 : -1;
    }
    if (b == null) {
      return 1;
    }
    Instant left = instant(a);
    Instant right = instant(b);
    if (left != null && right != null) {
      return left.compareTo(right);
    }
    return a.compareTo(b);
  }

  /** One stamp as an instant, or null when it is not one; the caller then falls back. */
  private static Instant instant(String text) {
    try {
      return Instant.parse(text);
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static String blankToNull(String text) {
    return text == null || text.trim().isEmpty() ? null : text;
  }

  private static boolean isBlank(String text) {
    return text == null || text.trim().isEmpty();
  }

  private static WebApplicationException refusal(Response.Status status, String message) {
    return new WebApplicationException(error(status, message));
  }

  private static Response error(Response.Status status, String message) {
    return Response.status(status).entity(new MessageResponse(message))
        .type(MediaType.APPLICATION_JSON).build();
  }
}
