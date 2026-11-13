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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.apache.drill.exec.ExecConstants;
import org.apache.drill.exec.server.Drillbit;
import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.server.rest.workflow.Workflow;
import org.apache.drill.test.ClusterFixtureBuilder;
import org.apache.drill.test.ClusterTest;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/** The per-user project health signal behind the Projects page badge. */
public class TestProjectHealth extends ClusterTest {

  private static final ObjectMapper M = new ObjectMapper();
  private static final OkHttpClient HTTP = new OkHttpClient.Builder()
      .readTimeout(60, TimeUnit.SECONDS).build();
  private static final String ME = DrillUserPrincipal.ANONYMOUS_USER;

  private static String url;

  @BeforeClass
  public static void setup() throws Exception {
    startCluster(new ClusterFixtureBuilder(dirTestWatcher)
        .configProperty(ExecConstants.HTTP_ENABLE, true)
        .configProperty(ExecConstants.HTTP_PORT_HUNT, true));
    Drillbit bit = cluster.drillbit();
    url = "http://localhost:" + bit.getWebServerPort() + "/api/v1/projects/health";
  }

  private static String seedProject(String owner) {
    String id = UUID.randomUUID().toString();
    ProjectResources.Project p = new ProjectResources.Project(
        id, "Health", null, null, owner, false, null, null,
        null, null, null, null, null, false, 1L, 1L, null, null, 0L);
    ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).put(id, p);
    return id;
  }

  private static String seedModel(String projectId, String state) {
    ModelRegistration r = new ModelRegistration();
    r.id = UUID.randomUUID().toString();
    r.projectId = projectId;
    r.name = "Churn";
    r.healthState = state;
    new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).models().put(r.id, r);
    return r.id;
  }

  private static String seedWorkflow(String projectId, String lastStatus, int failures) {
    Workflow wf = new Workflow();
    wf.id = UUID.randomUUID().toString();
    wf.projectId = projectId;
    wf.name = "Nightly";
    wf.owner = "someone-else";
    wf.lastStatus = lastStatus;
    wf.consecutiveFailures = failures;
    new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).workflows().put(wf.id, wf);
    return wf.id;
  }

  /** The health entry for one project, or null when the response has none. */
  private static JsonNode health(String projectId) throws Exception {
    Request req = new Request.Builder().url(url).get().build();
    try (Response resp = HTTP.newCall(req).execute()) {
      String text = resp.body().string();
      assertEquals(text, 200, resp.code());
      for (JsonNode n : M.readTree(text)) {
        if (projectId.equals(n.get("projectId").asText())) {
          return n;
        }
      }
      return null;
    }
  }

  @Test
  public void cleanProjectReportsOk() throws Exception {
    String p = seedProject(ME);
    seedModel(p, ModelRegistration.HealthState.STABLE);
    seedModel(p, ModelRegistration.HealthState.NOT_MONITORED);
    seedWorkflow(p, "success", 0);
    JsonNode h = health(p);
    assertEquals("ok", h.get("level").asText());
    assertEquals(0, h.get("items").size());
    assertEquals("", h.get("summary").asText());
  }

  @Test
  public void driftingModelRaisesAlert() throws Exception {
    String p = seedProject(ME);
    String model = seedModel(p, ModelRegistration.HealthState.DRIFTING);
    JsonNode h = health(p);
    assertEquals("alert", h.get("level").asText());
    assertEquals("1 model drifting", h.get("summary").asText());
    JsonNode item = h.get("items").get(0);
    assertEquals("model", item.get("kind").asText());
    assertEquals(model, item.get("id").asText());
    assertTrue(item.get("link").asText().startsWith("/projects/" + p + "/models"));
  }

  @Test
  public void degradedModelRaisesWarn() throws Exception {
    String a = seedProject(ME);
    seedModel(a, ModelRegistration.HealthState.DEGRADED);
    assertEquals("warn", health(a).get("level").asText());
    String b = seedProject(ME);
    seedModel(b, ModelRegistration.HealthState.LEARNED_BASELINE);
    assertEquals("warn", health(b).get("level").asText());
    String c = seedProject(ME);
    seedModel(c, ModelRegistration.HealthState.SCHEMA_CHANGED);
    seedModel(c, ModelRegistration.HealthState.FILE_MISSING);
    // A model taken out of service because its user left the project is the same kind of
    // signal: Drill is not measuring, which is not the model having drifted.
    seedModel(c, ModelRegistration.HealthState.OWNER_LOST_ACCESS);
    JsonNode h = health(c);
    assertEquals("warn", h.get("level").asText());
    assertEquals("3 models need attention", h.get("summary").asText());
  }

  @Test
  public void failingWorkflowRaisesAlert() throws Exception {
    String p = seedProject(ME);
    String wf = seedWorkflow(p, "error", 1);
    JsonNode h = health(p);
    assertEquals("alert", h.get("level").asText());
    assertEquals("1 workflow failing", h.get("summary").asText());
    assertEquals("/projects/" + p + "/workflows/" + wf,
        h.get("items").get(0).get("link").asText());
  }

  @Test
  public void disabledWorkflowRaisesAlert() throws Exception {
    String p = seedProject(ME);
    String wf = seedWorkflow(p, "success", 0);
    ModelStores stores = new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager());
    Workflow w = stores.workflows().get(wf);
    w.status = "expired";
    stores.workflows().put(wf, w);
    assertEquals("alert", health(p).get("level").asText());
    String q = seedProject(ME);
    seedWorkflow(q, "success", 0);
    assertEquals("ok", health(q).get("level").asText());
    String r = seedProject(ME);
    String paused = seedWorkflow(r, "success", 0);
    Workflow pw = stores.workflows().get(paused);
    pw.status = "paused";
    stores.workflows().put(paused, pw);
    assertEquals("ok", health(r).get("level").asText());
  }

  @Test
  public void summaryNamesBothKinds() throws Exception {
    String p = seedProject(ME);
    seedModel(p, ModelRegistration.HealthState.DRIFTING);
    seedWorkflow(p, "error", 1);
    JsonNode h = health(p);
    assertEquals("1 model drifting, 1 workflow failing", h.get("summary").asText());
    assertEquals(2, h.get("items").size());
    String q = seedProject(ME);
    seedModel(q, ModelRegistration.HealthState.DRIFTING);
    seedModel(q, ModelRegistration.HealthState.DRIFTING);
    seedWorkflow(q, "error", 1);
    seedWorkflow(q, "error", 1);
    assertEquals("2 models drifting, 2 workflows failing", health(q).get("summary").asText());
  }

  @Test
  public void unreadableProjectIsOmittedEntirely() throws Exception {
    // The unsecured test cluster makes every caller an admin, who sees everything, so
    // the permission filter is exercised directly as an ordinary user.
    String mine = seedProject("viewer");
    seedWorkflow(mine, "error", 1);
    String theirs = seedProject("someone-else");
    seedWorkflow(theirs, "error", 1);
    seedModel(theirs, ModelRegistration.HealthState.DRIFTING);

    ModelStores stores = new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager());
    List<ProjectResources.Project> projects = new ArrayList<>();
    for (String id : new String[] {mine, theirs}) {
      projects.add(ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
          cluster.drillbit().getManager()).get(id));
    }
    List<ModelRegistration> models = new ArrayList<>();
    stores.models().getAll().forEachRemaining(e -> models.add(e.getValue()));
    List<Workflow> workflows = new ArrayList<>();
    stores.workflows().getAll().forEachRemaining(e -> workflows.add(e.getValue()));

    List<ProjectHealthResources.ProjectHealth> result =
        ProjectHealthResources.build("viewer", false, projects, models, workflows);
    assertEquals(1, result.size());
    assertNotEquals(theirs, result.get(0).projectId);
    assertEquals(mine, result.get(0).projectId);
    assertEquals(1, result.get(0).items.size());
    assertEquals("1 workflow failing", result.get(0).summary);
  }

  @Test
  public void alertWinsOverWarnWhateverTheOrder() {
    ProjectResources.Project p = new ProjectResources.Project(
        "p", "Health", null, null, "viewer", false, null, null,
        null, null, null, null, null, false, 1L, 1L, null, null, 0L);
    ModelRegistration drifting = new ModelRegistration();
    drifting.id = "a";
    drifting.projectId = "p";
    drifting.healthState = ModelRegistration.HealthState.DRIFTING;
    ModelRegistration degraded = new ModelRegistration();
    degraded.id = "b";
    degraded.projectId = "p";
    degraded.healthState = ModelRegistration.HealthState.DEGRADED;
    for (List<ModelRegistration> order : Arrays.asList(
        Arrays.asList(drifting, degraded), Arrays.asList(degraded, drifting))) {
      ProjectHealthResources.ProjectHealth h = ProjectHealthResources.build("viewer", false,
          Collections.singletonList(p), order, Collections.emptyList()).get(0);
      assertEquals("alert", h.level);
      assertEquals("1 model drifting, 1 model needs attention", h.summary);
    }
  }
}
