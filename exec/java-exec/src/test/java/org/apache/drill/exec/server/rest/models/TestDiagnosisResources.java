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
    private boolean sendData = true;
    private Exception failure;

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
      prompts.add(prompt);
      if (failure != null) {
        throw failure;
      }
      return "The workflow points at a saved query that no longer exists. Re-point it.";
    }

    @Override
    public boolean sendDataToAi() {
      return sendData;
    }

    String lastPrompt() {
      return prompts.get(prompts.size() - 1);
    }

    int calls() {
      return prompts.size();
    }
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
    return new DiagnosisResources.Diagnoser(modelStores(), workflowStores().runs(),
        ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
            cluster.drillbit().getManager()),
        services);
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
}
