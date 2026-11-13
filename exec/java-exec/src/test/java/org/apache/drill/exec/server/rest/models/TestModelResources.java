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

    // A second view of the same folder that the configuration marks read-only.
    cluster.defineImmutableWorkspace("dfs", "immutable",
        dirTestWatcher.getRootDir().getAbsolutePath(), null, null);
  }

  private static PersistentStore<ModelRegistration> store() {
    return new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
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
  public void deleteWithDeleteFileRemovesTheFile() throws Exception {
    File doomed = new File(dirTestWatcher.getRootDir(), "doomed.pmml");
    Files.write(doomed.toPath(), "<PMML/>".getBytes(StandardCharsets.UTF_8));

    String projectId = myProject();
    Map<String, Object> body = registration(projectId);
    body.put("modelPath", "dfs.root.`doomed.pmml`");
    String id = call("POST", "", body).get("id").asText();

    call("DELETE", "/" + id + "?deleteFile=true", null);
    assertTrue(registrationsFor(projectId).isEmpty());
    assertFalse(doomed.exists());
  }

  /**
   * A model path that climbs out of its workspace is not a file this resource may touch.
   * Without the confinement, {@code deleteFile=true} would be an arbitrary-file delete
   * and a plain GET would be an existence oracle over the whole host.
   */
  @Test
  public void deleteFileRefusesAPathOutsideTheWorkspace() throws Exception {
    File outside = new File(dirTestWatcher.getRootDir().getParentFile(), "outside.pmml");
    Files.write(outside.toPath(), "<PMML/>".getBytes(StandardCharsets.UTF_8));
    try {
      String projectId = myProject();
      Map<String, Object> body = registration(projectId);
      body.put("modelPath", "dfs.`" + outside.getAbsolutePath() + "`");
      String id = call("POST", "", body).get("id").asText();

      // The file is there, but it is not reachable through this registration.
      assertEquals("file-missing", call("GET", "/" + id, null).get("healthState").asText());

      call("DELETE", "/" + id + "?deleteFile=true", null);
      assertTrue(registrationsFor(projectId).isEmpty());
      assertTrue(outside.exists());

      // The same path spelled as a climb out of a workspace is refused too.
      body.put("modelPath", "dfs.root.`../outside.pmml`");
      String climbing = call("POST", "", body).get("id").asText();
      assertEquals("file-missing", call("GET", "/" + climbing, null).get("healthState").asText());
      call("DELETE", "/" + climbing + "?deleteFile=true", null);
      assertTrue(outside.exists());
    } finally {
      assertTrue(outside.delete());
    }
  }

  /**
   * A plugin with no workspaces at all ({@code cp}, and the stock {@code dfs}, which
   * defines only {@code root} and {@code tmp}) has no workspace root to confine a name
   * against, so the name itself must be relative and non-climbing. Otherwise
   * {@code plugin.`/absolute/path`} would resolve against the connection root and reach
   * anything the Drillbit can.
   */
  @Test
  public void pathWithNoWorkspaceMustBeRelative() throws Exception {
    String projectId = myProject();
    Map<String, Object> body = registration(projectId);

    body.put("modelPath", "cp.`employee.json`");
    String reachable = call("POST", "", body).get("id").asText();
    assertEquals("stable", call("GET", "/" + reachable, null).get("healthState").asText());

    for (String outside : new String[] {"cp.`/employee.json`", "cp.`../employee.json`"}) {
      body.put("modelPath", outside);
      String id = call("POST", "", body).get("id").asText();
      assertEquals(outside, "file-missing",
          call("GET", "/" + id, null).get("healthState").asText());
    }
  }

  @Test
  public void deleteFileRefusesANonWritableWorkspace() throws Exception {
    File readOnly = new File(dirTestWatcher.getRootDir(), "read-only.pmml");
    Files.write(readOnly.toPath(), "<PMML/>".getBytes(StandardCharsets.UTF_8));

    String projectId = myProject();
    Map<String, Object> body = registration(projectId);
    body.put("modelPath", "dfs.immutable.`read-only.pmml`");
    String id = call("POST", "", body).get("id").asText();
    assertEquals("stable", call("GET", "/" + id, null).get("healthState").asText());

    call("DELETE", "/" + id + "?deleteFile=true", null);
    assertTrue(registrationsFor(projectId).isEmpty());
    assertTrue(readOnly.exists());
    assertTrue(readOnly.delete());
  }

  @Test
  public void updateReplacesEveryEditableField() throws Exception {
    String projectId = myProject();
    String id = call("POST", "", registration(projectId)).get("id").asText();

    Map<String, Object> replacement = registration(projectId);
    replacement.put("name", "Churn v2");
    replacement.remove("trainingQuery");
    JsonNode updated = call("PUT", "/" + id, replacement);
    assertEquals("Churn v2", updated.get("name").asText());
    assertFalse(updated.has("trainingQuery"));
    // Dropping the training query puts the model back on a learned baseline.
    assertEquals("learned-baseline", updated.get("healthState").asText());

    // A body missing a required field is refused rather than clearing it silently.
    call("PUT", base + "/" + id,
        java.util.Collections.singletonMap("name", "Churn v3"), 400);
    assertEquals("Churn v2", store().get(id).name);
    assertEquals(modelPath, store().get(id).modelPath);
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
