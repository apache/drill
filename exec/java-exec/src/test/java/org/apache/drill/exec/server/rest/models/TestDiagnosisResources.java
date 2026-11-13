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

import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.server.rest.SavedQueryResources;
import org.apache.drill.exec.server.rest.workflow.ActionOutcome;
import org.apache.drill.exec.server.rest.workflow.Workflow;
import org.apache.drill.exec.server.rest.workflow.WorkflowRun;
import org.apache.drill.exec.server.rest.workflow.WorkflowServices;
import org.apache.drill.exec.server.rest.workflow.WorkflowStores;
import org.apache.drill.test.ClusterFixtureBuilder;
import org.apache.drill.test.ClusterTest;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The click-through diagnosis: what Prospector is asked, what it is not asked under
 * withholding, who is allowed to ask, and when a second ask is answered from cache.
 *
 * <p>The provider is injected, so these run against real persistent stores and no
 * model call.
 */
public class TestDiagnosisResources extends ClusterTest {

  private static final String ME = "alice";
  private static final String ERROR = "Saved query not found: q-4471";
  private static final String SQL = "SELECT customer_id FROM dfs.root.`churn.csv`";

  private FakeServices services;

  @BeforeClass
  public static void setup() throws Exception {
    startCluster(new ClusterFixtureBuilder(dirTestWatcher));
  }

  @Before
  public void before() {
    services = new FakeServices();
    DiagnosisResources.clearCache();
  }

  // ---------------------------------------------------------------- fakes

  /** A provider that records every prompt and answers with a fixed sentence. */
  private static class FakeServices implements WorkflowServices {
    private final List<String> prompts = new ArrayList<>();
    private final List<String> features = new ArrayList<>();
    private final List<String> users = new ArrayList<>();
    private boolean sendData = true;
    private Exception failure;
    private RuntimeException sharingFailure;

    @Override
    public void executeStatements(List<String> sql, String userName, int timeoutSeconds) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void sendMail(List<String> to, String subject, String body) {
      throw new UnsupportedOperationException();
    }

    @Override
    public String summarize(String prompt, int maxChars, String user) throws Exception {
      return summarize(prompt, maxChars, user, null);
    }

    @Override
    public String summarize(String prompt, int maxChars, String user, String feature)
        throws Exception {
      prompts.add(prompt);
      features.add(feature);
      users.add(user);
      if (failure != null) {
        throw failure;
      }
      return "The workflow points at a saved query that no longer exists. Re-point it.";
    }

    @Override
    public boolean sendDataToAi() {
      if (sharingFailure != null) {
        throw sharingFailure;
      }
      return sendData;
    }

    String lastPrompt() {
      return prompts.get(prompts.size() - 1);
    }

    int calls() {
      return prompts.size();
    }
  }

  /**
   * The resource itself, with its injected fields filled and the fake provider in place
   * of the runner, so the endpoint's own validation, store wiring and exception mapping
   * are what the test exercises.
   */
  private DiagnosisResources endpoint(String user, boolean admin, boolean runnerUp) {
    DiagnosisResources resource = new DiagnosisResources() {
      @Override
      Diagnoser diagnoser() {
        return runnerUp ? fakeDiagnoser(services) : null;
      }
    };
    resource.workManager = cluster.drillbit().getManager();
    resource.storeProvider = cluster.drillbit().getContext().getStoreProvider();
    resource.principal = new DrillUserPrincipal(user, admin);
    return resource;
  }

  // ---------------------------------------------------------------- helpers

  private static ModelStores modelStores() {
    return new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager());
  }

  /**
   * One instance for the whole class: a provider hands back a fresh store object per
   * call, and an in-memory one would not show a run written through an earlier instance.
   */
  private static WorkflowStores workflowStores;

  private static WorkflowStores workflowStores() {
    if (workflowStores == null) {
      workflowStores = new WorkflowStores(cluster.drillbit().getContext().getStoreProvider(),
          cluster.drillbit().getManager());
    }
    return workflowStores;
  }

  private DiagnosisResources.Diagnoser diagnoser() {
    return fakeDiagnoser(services);
  }

  private static DiagnosisResources.Diagnoser fakeDiagnoser(WorkflowServices services) {
    return fakeDiagnoser(services, (modelPath, user) -> true);
  }

  /** A diagnoser told what the model files on disk look like. */
  private static DiagnosisResources.Diagnoser fakeDiagnoser(WorkflowServices services,
      DriftMonitor.FileCheck files) {
    return new DiagnosisResources.Diagnoser(modelStores(), workflowStores().runs(),
        ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
            cluster.drillbit().getManager()),
        services, files);
  }

  private static DiagnosisResources.DiagnosisRequest request(String kind, String id) {
    DiagnosisResources.DiagnosisRequest req = new DiagnosisResources.DiagnosisRequest();
    req.kind = kind;
    req.id = id;
    return req;
  }

  private static String seedProject(String owner) {
    String id = UUID.randomUUID().toString();
    ProjectResources.Project p = new ProjectResources.Project(
        id, "Diagnosis", null, null, owner, false, null, null,
        null, null, null, null, null, false, 1L, 1L, null, null, 0L);
    ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).put(id, p);
    return id;
  }

  /** A workflow whose last run failed, with a saved query behind it. */
  private static String seedFailingWorkflow(String projectId, String error) {
    String savedQueryId = UUID.randomUUID().toString();
    modelStores().savedQueries().put(savedQueryId, new SavedQueryResources.SavedQuery(
        savedQueryId, "churn", null, SQL, null, ME, 1L, 1L, null, false, 0L));

    Workflow wf = new Workflow();
    wf.id = UUID.randomUUID().toString();
    wf.projectId = projectId;
    wf.name = "Nightly scoring";
    wf.owner = ME;
    wf.savedQueryId = savedQueryId;
    wf.lastStatus = "error";
    wf.consecutiveFailures = 3;
    modelStores().workflows().put(wf.id, wf);

    WorkflowRun run = new WorkflowRun();
    run.id = UUID.randomUUID().toString();
    run.scheduleId = wf.id;
    run.savedQueryId = savedQueryId;
    run.executedAt = "2026-11-13T02:00:00Z";
    run.status = "error";
    run.errorMessage = error;
    ActionOutcome outcome = new ActionOutcome("a1", "save_to_table");
    outcome.outcome = ActionOutcome.ERRORED;
    outcome.error = error;
    run.actions = Collections.singletonList(outcome);
    workflowStores().runs().put(run.id, run);
    return wf.id;
  }

  private static void reError(String workflowId, String error) {
    workflowStores().runs().getAll().forEachRemaining(e -> {
      WorkflowRun run = e.getValue();
      if (workflowId.equals(run.scheduleId)) {
        run.errorMessage = error;
        if (run.actions != null && !run.actions.isEmpty()) {
          run.actions.get(0).error = error;
        }
        workflowStores().runs().put(e.getKey(), run);
      }
    });
  }

  // ---------------------------------------------------------------- tests

  @Test
  public void firstCallProducesDiagnosis() {
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    DiagnosisResources.Diagnosis d = diagnoser().diagnose("workflow", wf, ME, false);
    assertFalse(d.cached);
    assertFalse(d.diagnosis.isEmpty());
    assertEquals(1, services.calls());
    assertTrue(services.lastPrompt().contains(ERROR));
    // The call is attributed to the clicking user, under its own analytics slug.
    assertEquals(ME, services.users.get(0));
    assertEquals(DiagnosisResources.DIAGNOSIS_FEATURE, services.features.get(0));
  }

  @Test
  public void secondCallWithSameErrorIsCached() {
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    DiagnosisResources.Diagnosis first = diagnoser().diagnose("workflow", wf, ME, false);
    DiagnosisResources.Diagnosis second = diagnoser().diagnose("workflow", wf, ME, false);
    assertFalse(first.cached);
    assertTrue(second.cached);
    assertEquals(first.diagnosis, second.diagnosis);
    assertEquals(1, services.calls());
  }

  @Test
  public void changedErrorProducesNewDiagnosis() {
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    assertFalse(diagnoser().diagnose("workflow", wf, ME, false).cached);
    assertTrue(diagnoser().diagnose("workflow", wf, ME, false).cached);
    reError(wf, "Table not found: sales_daily");
    DiagnosisResources.Diagnosis fresh = diagnoser().diagnose("workflow", wf, ME, false);
    assertFalse(fresh.cached);
    assertEquals(2, services.calls());
    assertTrue(services.lastPrompt().contains("Table not found: sales_daily"));
  }

  @Test
  public void unconfiguredProspectorReturnsNoDiagnosis() {
    services.failure = new IllegalStateException("Prospector is not configured");
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    DiagnosisResources.Diagnosis d = diagnoser().diagnose("workflow", wf, ME, false);
    assertEquals("", d.diagnosis);
    assertFalse(d.cached);
    // Nothing was diagnosed, so nothing was cached: a later call tries again.
    assertFalse(diagnoser().diagnose("workflow", wf, ME, false).cached);
  }

  @Test
  public void sendDataToAiOffWithholdsErrorText() {
    services.sendData = false;
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    DiagnosisResources.Diagnosis d = diagnoser().diagnose("workflow", wf, ME, false);
    String prompt = services.lastPrompt();
    assertFalse(prompt, prompt.contains(ERROR));
    assertFalse(prompt, prompt.contains("q-4471"));
    assertFalse(prompt, prompt.contains(SQL));
    assertFalse(prompt, prompt.contains("churn.csv"));
    // A thinner diagnosis, not a refusal: the kind, the status and which action failed.
    assertTrue(prompt, prompt.contains("workflow"));
    assertTrue(prompt, prompt.contains("error"));
    assertTrue(prompt, prompt.contains("save_to_table"));
    assertFalse(d.diagnosis.isEmpty());
  }

  @Test
  public void callerMustBeAbleToReadTheObject() {
    String p = seedProject("bob");
    String wf = seedFailingWorkflow(p, ERROR);
    try {
      diagnoser().diagnose("workflow", wf, "intruder", false);
      fail("A user who cannot read the project must not get a diagnosis");
    } catch (WebApplicationException e) {
      assertEquals(403, e.getResponse().getStatus());
    }
    assertEquals(0, services.calls());
  }

  @Test
  public void aModelWhoseFileHasGoneIsDiagnosable() {
    String p = seedProject(ME);
    ModelRegistration m = new ModelRegistration();
    m.id = UUID.randomUUID().toString();
    m.projectId = p;
    m.name = "churn";
    m.modelPath = "dfs.root.`churn.pmml`";
    // Stored as stable: the file went after the last check, which is exactly the case
    // the Models tab shows as file-missing and the diagnosis used to answer empty for.
    m.healthState = ModelRegistration.HealthState.STABLE;
    modelStores().models().put(m.id, m);

    DiagnosisResources.Diagnosis d =
        fakeDiagnoser(services, (modelPath, user) -> false).diagnose("model", m.id, ME, false);

    assertFalse(d.diagnosis.isEmpty());
    assertTrue(services.lastPrompt(), services.lastPrompt().contains("file-missing"));
    assertTrue(services.lastPrompt(), services.lastPrompt().contains("churn.pmml"));

    // The same model with its file in place has nothing to explain.
    assertEquals("", fakeDiagnoser(services, (modelPath, user) -> true)
        .diagnose("model", m.id, ME, false).diagnosis);
    assertEquals(1, services.calls());
  }

  @Test
  public void schemaChangedModelIsDiagnosable() {
    String p = seedProject(ME);
    ModelRegistration m = new ModelRegistration();
    m.id = UUID.randomUUID().toString();
    m.projectId = p;
    m.name = "churn";
    m.modelPath = "dfs.root.`churn.pmml`";
    m.healthState = ModelRegistration.HealthState.SCHEMA_CHANGED;
    modelStores().models().put(m.id, m);
    DriftSeries series = new DriftSeries(m.id);
    DriftSeries.Point point = new DriftSeries.Point();
    point.at = 2L;
    point.state = ModelRegistration.HealthState.SCHEMA_CHANGED;
    point.detail = "missing feature: tenure_months";
    series.append(point);
    modelStores().driftSeries().put(m.id, series);

    DiagnosisResources.Diagnosis d = diagnoser().diagnose("model", m.id, ME, false);
    assertFalse(d.cached);
    assertFalse(d.diagnosis.isEmpty());
    assertTrue(services.lastPrompt().contains("missing feature: tenure_months"));

    // A drifting model is not a failure, so there is nothing to diagnose.
    ModelRegistration drifting = new ModelRegistration();
    drifting.id = UUID.randomUUID().toString();
    drifting.projectId = p;
    drifting.name = "churn2";
    drifting.healthState = ModelRegistration.HealthState.DRIFTING;
    modelStores().models().put(drifting.id, drifting);
    DiagnosisResources.Diagnosis none = diagnoser().diagnose("model", drifting.id, ME, false);
    assertEquals("", none.diagnosis);
    assertEquals(1, services.calls());
  }

  @Test
  public void turningDataSharingOffDoesNotServeTheRichDiagnosis() {
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    services.sendData = true;
    assertFalse(diagnoser().diagnose("workflow", wf, ME, false).cached);
    assertTrue(services.lastPrompt().contains(ERROR));

    // An administrator turns data sharing off. The error has not changed, but a
    // diagnosis derived from it must not be served under the new policy.
    services.sendData = false;
    DiagnosisResources.Diagnosis thin = diagnoser().diagnose("workflow", wf, ME, false);
    assertFalse(thin.cached);
    assertEquals(2, services.calls());
    assertFalse(services.lastPrompt(), services.lastPrompt().contains(ERROR));
    assertFalse(thin.diagnosis.isEmpty());

    // Each setting keeps its own entry, so neither is re-paid for and neither leaks
    // into the other: a second click under either one is answered from cache.
    assertTrue(diagnoser().diagnose("workflow", wf, ME, false).cached);
    services.sendData = true;
    assertTrue(diagnoser().diagnose("workflow", wf, ME, false).cached);
    assertEquals(2, services.calls());
  }

  @Test
  public void aBrokenConfigStoreStillAnswers() {
    // sendDataToAi() reads the AI config store, which can throw. That must withhold and
    // answer, not become a 500 on a click-through.
    services.sharingFailure = new IllegalStateException("Cannot open store");
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);
    Response answer = endpoint(ME, false, true).diagnose(request("workflow", wf));
    assertEquals(200, answer.getStatus());
    assertFalse(services.lastPrompt(), services.lastPrompt().contains(ERROR));
  }

  @Test
  public void aNoRowsPointIsNotReadAsTheSchemaChange() {
    // The newest point says a check measured nothing; the failure the badge marks is
    // still the schema change, so that is what the diagnosis must be given.
    String p = seedProject(ME);
    ModelRegistration m = new ModelRegistration();
    m.id = UUID.randomUUID().toString();
    m.projectId = p;
    m.name = "churn";
    m.healthState = ModelRegistration.HealthState.SCHEMA_CHANGED;
    modelStores().models().put(m.id, m);
    DriftSeries series = new DriftSeries(m.id);
    DriftSeries.Point changed = new DriftSeries.Point();
    changed.at = 1L;
    changed.state = ModelRegistration.HealthState.SCHEMA_CHANGED;
    changed.detail = "missing feature: tenure_months";
    series.append(changed);
    DriftSeries.Point noRows = new DriftSeries.Point();
    noRows.at = 2L;
    noRows.state = DriftSeries.NOT_MEASURED;
    noRows.detail = "The scoring target returned no rows; nothing was profiled";
    series.append(noRows);
    modelStores().driftSeries().put(m.id, series);

    diagnoser().diagnose("model", m.id, ME, false);
    assertTrue(services.lastPrompt(), services.lastPrompt().contains("missing feature: tenure_months"));
    assertFalse(services.lastPrompt(), services.lastPrompt().contains("no rows"));
  }

  @Test
  public void endpointAnswersWithHttpStatuses() {
    String p = seedProject(ME);
    String wf = seedFailingWorkflow(p, ERROR);

    Response ok = endpoint(ME, false, true).diagnose(request("workflow", wf));
    assertEquals(200, ok.getStatus());
    assertFalse(((DiagnosisResources.Diagnosis) ok.getEntity()).diagnosis.isEmpty());

    // An unconfigured or disabled Prospector is a 200 with an empty diagnosis, not a 500.
    // A workflow of its own, since the one above now has a diagnosis cached.
    String unconfigured = seedFailingWorkflow(p, "Table not found: orders");
    services.failure = new IllegalStateException("Prospector is not configured");
    Response empty = endpoint(ME, false, true).diagnose(request("workflow", unconfigured));
    assertEquals(200, empty.getStatus());
    assertEquals("", ((DiagnosisResources.Diagnosis) empty.getEntity()).diagnosis);
    services.failure = null;

    // No runner, so nothing to call a provider with: still a 200, still empty.
    Response noRunner = endpoint(ME, false, false).diagnose(request("workflow", wf));
    assertEquals(200, noRunner.getStatus());
    assertEquals("", ((DiagnosisResources.Diagnosis) noRunner.getEntity()).diagnosis);

    // The refusal the Diagnoser throws becomes an HTTP status, not a 500.
    String theirs = seedProject("bob");
    String theirWorkflow = seedFailingWorkflow(theirs, ERROR);
    int before = services.calls();
    Response forbidden = endpoint("intruder", false, true).diagnose(request("workflow", theirWorkflow));
    assertEquals(403, forbidden.getStatus());
    assertEquals(before, services.calls());

    Response missing = endpoint(ME, false, true).diagnose(request("workflow", "no-such-id"));
    assertEquals(404, missing.getStatus());

    assertEquals(400, endpoint(ME, false, true).diagnose(request("workflow", null)).getStatus());
    assertEquals(400, endpoint(ME, false, true).diagnose(request("workflow", " ")).getStatus());
    assertEquals(400, endpoint(ME, false, true).diagnose(request("", wf)).getStatus());
    assertEquals(400, endpoint(ME, false, true).diagnose(request("saved-query", wf)).getStatus());
    assertEquals(400, endpoint(ME, false, true).diagnose(null).getStatus());
  }
}
