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
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.apache.drill.exec.ExecConstants;
import org.apache.drill.exec.server.Drillbit;
import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.store.sys.PersistentStore;
import org.apache.drill.test.ClusterFixtureBuilder;
import org.apache.drill.test.ClusterTest;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end checks over {@code /api/v1/models}: registration defaults, project
 * filtering, the permission gate, deletion, and the read-time {@code file-missing}
 * state.
 */
public class TestModelResources extends ClusterTest {

  private static final MediaType JSON = MediaType.parse("application/json");
  private static final ObjectMapper M = new ObjectMapper();
  private static final OkHttpClient HTTP = new OkHttpClient.Builder()
      .readTimeout(60, TimeUnit.SECONDS).build();

  private static String base;
  private static File modelFile;
  private static String modelPath;

  @BeforeClass
  public static void setup() throws Exception {
    startCluster(new ClusterFixtureBuilder(dirTestWatcher)
        .configProperty(ExecConstants.HTTP_ENABLE, true)
        .configProperty(ExecConstants.HTTP_PORT_HUNT, true));
    Drillbit bit = cluster.drillbit();
    base = "http://localhost:" + bit.getWebServerPort() + "/api/v1/models";

    modelFile = new File(dirTestWatcher.getRootDir(), "churn.pmml");
    Files.write(modelFile.toPath(), "<PMML/>".getBytes(StandardCharsets.UTF_8));
    modelPath = "dfs.root.`churn.pmml`";
  }

  private static PersistentStore<ModelRegistration> store() {
    return ModelStores.get(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).models();
  }

  /** Seeds a project; {@code owner} may be the requester or someone else. */
  private static String seedProject(String owner, List<String> editors, List<String> viewers) {
    String id = UUID.randomUUID().toString();
    ProjectResources.Project p = new ProjectResources.Project(
        id, "Models", null, null, owner, false, editors, viewers,
        null, null, null, null, null, false, 1L, 1L, null, null, 0L);
    ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).put(id, p);
    return id;
  }

  private static String myProject() {
    return seedProject(DrillUserPrincipal.ANONYMOUS_USER, null, null);
  }

  private static JsonNode call(String method, String url, Object body, int expected)
      throws Exception {
    RequestBody rb = body == null ? null : RequestBody.create(M.writeValueAsString(body), JSON);
    if (rb == null && ("POST".equals(method) || "PUT".equals(method))) {
      rb = RequestBody.create("", JSON);
    }
    Request req = new Request.Builder().url(url).method(method, rb).build();
    try (Response resp = HTTP.newCall(req).execute()) {
      String text = resp.body().string();
      assertEquals(text, expected, resp.code());
      return text.isEmpty() ? null : M.readTree(text);
    }
  }

  private static JsonNode call(String method, String path, Object body) throws Exception {
    return call(method, base + path, body, "POST".equals(method) ? 201 : 200);
  }

  private static Map<String, Object> registration(String projectId) {
    Map<String, Object> m = new java.util.HashMap<>();
    m.put("projectId", projectId);
    m.put("name", "Churn");
    m.put("modelPath", modelPath);
    m.put("trainingQuery", "SELECT 1 FROM (VALUES(1))");
    m.put("scoringTarget", "q1");
    m.put("scoringTargetType", "savedQuery");
    return m;
  }

  private static List<ModelRegistration> registrationsFor(String projectId) {
    List<ModelRegistration> out = new ArrayList<>();
    Iterator<Map.Entry<String, ModelRegistration>> it = store().getAll();
    while (it.hasNext()) {
      ModelRegistration r = it.next().getValue();
      if (r != null && projectId.equals(r.projectId)) {
        out.add(r);
      }
    }
    return out;
  }

  @Test
  public void registerStoresTheRegistration() throws Exception {
    JsonNode created = call("POST", "", registration(myProject()));
    String id = created.get("id").asText();
    assertNotNull(id);

    JsonNode got = call("GET", "/" + id, null);
    assertEquals("Churn", got.get("name").asText());
    assertEquals(modelPath, got.get("modelPath").asText());
    assertEquals("SELECT 1 FROM (VALUES(1))", got.get("trainingQuery").asText());
    assertEquals("stable", got.get("healthState").asText());
    assertEquals(DrillUserPrincipal.ANONYMOUS_USER, got.get("registeredBy").asText());
  }

  @Test
  public void registerWithoutScoringTargetIsNotMonitored() throws Exception {
    Map<String, Object> body = registration(myProject());
    body.remove("scoringTarget");
    body.remove("scoringTargetType");
    String id = call("POST", "", body).get("id").asText();
    assertEquals("not-monitored", call("GET", "/" + id, null).get("healthState").asText());
  }

  @Test
  public void registerWithoutTrainingQueryUsesLearnedBaseline() throws Exception {
    Map<String, Object> body = registration(myProject());
    body.remove("trainingQuery");
    String id = call("POST", "", body).get("id").asText();
    assertEquals("learned-baseline", call("GET", "/" + id, null).get("healthState").asText());
  }

  @Test
  public void listFiltersByProject() throws Exception {
    String p1 = myProject();
    String p2 = myProject();
    String inP1 = call("POST", "", registration(p1)).get("id").asText();
    String inP2 = call("POST", "", registration(p2)).get("id").asText();

    List<String> ids = call("GET", "?projectId=" + p1, null).findValuesAsText("id");
    assertTrue(ids.contains(inP1));
    assertFalse(ids.contains(inP2));
  }

  @Test
  public void viewerCannotRegister() throws Exception {
    String projectId = seedProject("someone-else", null,
        java.util.Collections.singletonList(DrillUserPrincipal.ANONYMOUS_USER));
    call("POST", base, registration(projectId), 403);
    assertTrue(registrationsFor(projectId).isEmpty());
  }

  @Test
  public void viewerCanList() throws Exception {
    String projectId = seedProject("someone-else", null,
        java.util.Collections.singletonList(DrillUserPrincipal.ANONYMOUS_USER));
    assertNotNull(call("GET", base + "?projectId=" + projectId, null, 200));
  }

  @Test
  public void deleteUnregistersAndLeavesFileByDefault() throws Exception {
    String projectId = myProject();
    String id = call("POST", "", registration(projectId)).get("id").asText();

    call("DELETE", "/" + id, null);
    assertTrue(registrationsFor(projectId).isEmpty());
    assertTrue(modelFile.exists());
  }

  @Test
  public void missingModelFileReportsFileMissing() throws Exception {
    Map<String, Object> body = registration(myProject());
    body.put("modelPath", "dfs.root.`no-such-model.pmml`");
    String id = call("POST", "", body).get("id").asText();

    assertEquals("file-missing", call("GET", "/" + id, null).get("healthState").asText());

    JsonNode list = call("GET", "?projectId=" + body.get("projectId"), null);
    assertEquals("file-missing", list.get(0).get("healthState").asText());

    // The stored state is untouched: only the read-time view says file-missing.
    assertEquals("stable", store().get(id).healthState);
  }

  @Test
  public void deletingProjectRemovesItsRegistrations() throws Exception {
    String projectId = myProject();
    call("POST", "", registration(projectId));
    assertEquals(1, registrationsFor(projectId).size());

    call("DELETE", "http://localhost:" + cluster.drillbit().getWebServerPort()
        + "/api/v1/projects/" + projectId + "/purge", null, 200);

    assertTrue(registrationsFor(projectId).isEmpty());
    assertTrue(modelFile.exists());
  }
}
