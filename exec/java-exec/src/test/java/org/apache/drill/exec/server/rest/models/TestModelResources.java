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
import org.apache.drill.exec.server.rest.SavedQueryResources;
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
import static org.junit.Assert.assertNull;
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
    Map<String, Object> body = registration(myProject());
    // Every measurement field is server-owned. A planted alertedState would suppress the
    // first real drift email, and a planted driftByFeature would paint a per-feature
    // table out of numbers nothing measured.
    body.put("driftPsi", 0.9);
    body.put("lastCheckedAt", 123L);
    body.put("alertedState", "drifting");
    body.put("driftByFeature", java.util.Collections.singletonMap("tenure", 0.87));
    body.put("baseline", Map.of("rowCount", 5, "capturedAt", 7, "features", Map.of()));
    JsonNode created = call("POST", "", body);
    String id = created.get("id").asText();
    assertNotNull(id);

    JsonNode got = call("GET", "/" + id, null);
    assertEquals("Churn", got.get("name").asText());
    assertEquals(modelPath, got.get("modelPath").asText());
    assertEquals("SELECT 1 FROM (VALUES(1))", got.get("trainingQuery").asText());
    assertEquals("stable", got.get("healthState").asText());
    assertEquals(DrillUserPrincipal.ANONYMOUS_USER, got.get("registeredBy").asText());

    ModelRegistration stored = store().get(id);
    assertNull(stored.driftPsi);
    assertNull(stored.lastCheckedAt);
    assertNull(stored.baseline);
    assertNull("a planted per-feature map must not be stored", stored.driftByFeature);
    assertNull("a planted alertedState would latch the first drift alert off",
        stored.alertedState);
    assertFalse(got.has("driftByFeature"));
    assertFalse(got.has("alertedState"));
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
  public void deleteDropsTheDriftSeriesWithTheRegistration() throws Exception {
    String projectId = myProject();
    String id = seedMonitoredModel(projectId, DrillUserPrincipal.ANONYMOUS_USER);
    call("POST", base + "/" + id + "/check", null, 200);
    assertNotNull(modelStores().driftSeries().get(id));

    call("DELETE", "/" + id, null);

    // The history is keyed by model id, and ids are not reused, so a series left behind
    // is unreachable data that a re-registration could never claim.
    assertTrue(registrationsFor(projectId).isEmpty());
    assertNull("the drift history goes with the registration",
        modelStores().driftSeries().get(id));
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

      JsonNode refused = call("DELETE", "/" + id + "?deleteFile=true", null);
      assertTrue(refused.get("message").asText(),
          refused.get("message").asText().contains("does not resolve"));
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

    JsonNode refused = call("DELETE", "/" + id + "?deleteFile=true", null);
    // Refused is not the same as failed: the workspace being read-only is a
    // configuration fact the caller can act on, while a delete that threw is not.
    assertTrue(refused.get("message").asText(),
        refused.get("message").asText().contains("read-only"));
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

  /**
   * A threshold pair is read on every check and nothing else validates it. Degraded above
   * drifting deletes the degraded band silently, and a non-numeric value makes every
   * comparison false, so the model reads stable at any PSI.
   */
  @Test
  public void thresholdsThatWouldBreakTheBandsAreRefused() throws Exception {
    String projectId = myProject();
    String id = call("POST", "", registration(projectId)).get("id").asText();

    Map<String, Object> inverted = registration(projectId);
    inverted.put("thresholdDegraded", 0.4);
    inverted.put("thresholdDrifting", 0.2);
    call("PUT", base + "/" + id, inverted, 400);

    // And against the shipped default on the other side, since null means "use it".
    Map<String, Object> pastTheDefault = registration(projectId);
    pastTheDefault.put("thresholdDegraded", 0.4);
    call("PUT", base + "/" + id, pastTheDefault, 400);

    Map<String, Object> notANumber = registration(projectId);
    notANumber.put("thresholdDrifting", "NaN");
    call("PUT", base + "/" + id, notANumber, 400);

    Map<String, Object> negative = registration(projectId);
    negative.put("thresholdDegraded", -1.0);
    call("PUT", base + "/" + id, negative, 400);

    assertNull("none of them may have been stored", store().get(id).thresholdDegraded);
    assertNull(store().get(id).thresholdDrifting);

    // A pair that keeps a degraded band is taken.
    Map<String, Object> fine = registration(projectId);
    fine.put("thresholdDegraded", 0.2);
    fine.put("thresholdDrifting", 0.4);
    call("PUT", "/" + id, fine);
    assertEquals(0.2, store().get(id).thresholdDegraded, 1e-9);

    // Registration is held to the same rule.
    Map<String, Object> bad = registration(projectId);
    bad.put("thresholdDegraded", 0.9);
    bad.put("thresholdDrifting", 0.1);
    call("POST", base, bad, 400);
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

  // ==================== drift monitoring endpoints ====================

  /** A saved query the model can point at, seeded straight into the store. */
  private static String seedSavedQuery(String sql, String owner) {
    String id = UUID.randomUUID().toString();
    modelStores().savedQueries().put(id, new SavedQueryResources.SavedQuery(
        id, "scoring", null, sql, null, owner, 1L, 1L, null, false, 0L));
    return id;
  }

  private static ModelStores modelStores() {
    return new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager());
  }

  /** A registration whose scoring target is a real query over {@code cp.employee.json}. */
  private static String seedMonitoredModel(String projectId, String owner) throws Exception {
    String queryId = seedSavedQuery(
        "SELECT employee_id, salary, position_title FROM cp.`employee.json` LIMIT 60", owner);
    Map<String, Object> body = registration(projectId);
    body.remove("trainingQuery");
    body.put("scoringTarget", queryId);
    String id = call("POST", "", body).get("id").asText();
    if (!DrillUserPrincipal.ANONYMOUS_USER.equals(owner)) {
      ModelRegistration stored = store().get(id);
      stored.registeredBy = owner;
      store().put(id, stored);
    }
    return id;
  }

  @Test
  public void checkProfilesTheScoringTargetAndRecordsTheSeries() throws Exception {
    String id = seedMonitoredModel(myProject(), DrillUserPrincipal.ANONYMOUS_USER);

    JsonNode checked = call("POST", base + "/" + id + "/check", null, 200);

    // No training query, so this first run learns the baseline from the scoring target.
    assertEquals("learned-baseline", checked.get("healthState").asText());
    assertTrue(checked.get("lastCheckedAt").asLong() > 0);
    // The endpoint withholds the feature profiles, so the shape of what was captured is
    // read from the store.
    JsonNode features = M.valueToTree(store().get(id).baseline.features);
    assertNotNull(features.get("employee_id"));
    // The REST path hands back strings; a numeric column must still profile as a histogram.
    assertNotNull("salary should be a histogram, not a category tally",
        features.get("salary").get("edges"));
    assertNotNull("a text column stays categorical",
        features.get("position_title").get("categories"));

    JsonNode series = call("GET", base + "/" + id + "/drift", null, 200);
    assertEquals(id, series.get("modelId").asText());
    assertEquals(1, series.get("points").size());
    assertEquals("learned-baseline", series.get("points").get(0).get("state").asText());

    // The second check scores against the learned baseline and finds the same data.
    JsonNode again = call("POST", base + "/" + id + "/check", null, 200);
    assertEquals("stable", again.get("healthState").asText());
    assertEquals(0.0, again.get("driftPsi").asDouble(), 1e-6);
    assertNotNull(again.get("driftByFeature").get("salary"));
    assertEquals(2, call("GET", base + "/" + id + "/drift", null, 200).get("points").size());
  }

  /**
   * A baseline holds each categorical feature's top-50 literal values and each numeric
   * feature's real min and max, derived from a query a project writer supplied and ran
   * with their own access. A project viewer who cannot select that table must not read a
   * profile of it out of this endpoint, and nothing on the client needs more than the row
   * count and the capture time.
   */
  @Test
  public void aReadWithholdsTheBaselineFeatureProfiles() throws Exception {
    String projectId = myProject();
    String id = seedMonitoredModel(projectId, DrillUserPrincipal.ANONYMOUS_USER);
    JsonNode checked = call("POST", base + "/" + id + "/check", null, 200);

    for (JsonNode baseline : new JsonNode[] {
        checked.get("baseline"),
        call("GET", "/" + id, null).get("baseline"),
        call("GET", "?projectId=" + projectId, null).get(0).get("baseline")}) {
      assertNotNull(baseline);
      assertTrue("the row count is what the detail panel shows", baseline.get("rowCount").asLong() > 0);
      assertTrue(baseline.get("capturedAt").asLong() > 0);
      assertFalse("the feature profiles are the training data's distribution",
          baseline.has("features"));
    }

    // The stored baseline is untouched: the comparison still needs its buckets.
    assertNotNull(store().get(id).baseline.features.get("salary"));
  }

  @Test
  public void checkRefusesAScoringTargetOwnedBySomeoneElse() throws Exception {
    String id = seedMonitoredModel(myProject(), DrillUserPrincipal.ANONYMOUS_USER);
    ModelRegistration stored = store().get(id);
    stored.scoringTarget = seedSavedQuery("SELECT 1 FROM (VALUES(1))", "carol");
    store().put(id, stored);

    JsonNode refused = call("POST", base + "/" + id + "/check", null, 400);
    assertTrue(refused.get("message").asText(), refused.get("message").asText().contains("carol"));
    assertNull(store().get(id).baseline);
  }

  @Test
  public void checkAndRebaselineRequireWriteAccess() throws Exception {
    String projectId = seedProject("someone-else", null,
        java.util.Collections.singletonList(DrillUserPrincipal.ANONYMOUS_USER));
    String id = UUID.randomUUID().toString();
    ModelRegistration m = new ModelRegistration();
    m.id = id;
    m.projectId = projectId;
    m.name = "Churn";
    m.modelPath = modelPath;
    m.registeredBy = "someone-else";
    store().put(id, m);

    call("POST", base + "/" + id + "/check", null, 403);
    call("POST", base + "/" + id + "/rebaseline", null, 403);
    // A viewer may still read the history.
    assertNotNull(call("GET", base + "/" + id + "/drift", null, 200));
  }

  @Test
  public void driftEndpointsAreNotFoundForAnUnknownModel() throws Exception {
    String missing = UUID.randomUUID().toString();
    call("POST", base + "/" + missing + "/check", null, 404);
    call("POST", base + "/" + missing + "/rebaseline", null, 404);
    call("GET", base + "/" + missing + "/drift", null, 404);
  }

  @Test
  public void driftSeriesIsEmptyBeforeAnyCheck() throws Exception {
    String id = call("POST", "", registration(myProject())).get("id").asText();
    JsonNode series = call("GET", base + "/" + id + "/drift", null, 200);
    assertEquals(id, series.get("modelId").asText());
    assertEquals(0, series.get("points").size());
  }

  @Test
  public void rebaselineRecapturesFromTheGivenQueryAndRecordsTheCaller() throws Exception {
    String id = seedMonitoredModel(myProject(), DrillUserPrincipal.ANONYMOUS_USER);
    ModelRegistration seeded = store().get(id);
    seeded.registeredBy = "carol";
    store().put(id, seeded);

    JsonNode done = call("POST", base + "/" + id + "/rebaseline",
        java.util.Collections.singletonMap("query",
            "SELECT salary FROM cp.`employee.json` LIMIT 40"), 200);

    assertNotNull(store().get(id).baseline.features.get("salary"));
    assertFalse("the view withholds the profiles", done.get("baseline").has("features"));
    // The caller supplied the SQL, so the caller is who it ran as and who now owns it.
    assertEquals(DrillUserPrincipal.ANONYMOUS_USER, done.get("registeredBy").asText());
    JsonNode series = call("GET", base + "/" + id + "/drift", null, 200);
    assertEquals("re-baselined",
        series.get("points").get(series.get("points").size() - 1).get("state").asText());
  }

  @Test
  public void rebaselineWithNothingToProfileFromIsRefused() throws Exception {
    Map<String, Object> body = registration(myProject());
    body.remove("trainingQuery");
    String id = call("POST", "", body).get("id").asText();
    call("POST", base + "/" + id + "/rebaseline", null, 400);
  }

  @Test
  public void changingWhatIsReadReassignsTheMonitoringUser() throws Exception {
    String projectId = myProject();
    String id = call("POST", "", registration(projectId)).get("id").asText();
    ModelRegistration seeded = store().get(id);
    seeded.registeredBy = "carol";
    store().put(id, seeded);

    // An unrelated edit leaves the monitoring user alone.
    Map<String, Object> rename = registration(projectId);
    rename.put("name", "Churn v2");
    call("PUT", "/" + id, rename);
    assertEquals("carol", store().get(id).registeredBy);

    // Changing the SQL that monitoring executes moves it onto the editor, so nobody can
    // plant a query that runs with another user's access.
    Map<String, Object> resql = registration(projectId);
    resql.put("name", "Churn v2");
    resql.put("trainingQuery", "SELECT 2 FROM (VALUES(1))");
    call("PUT", "/" + id, resql);
    assertEquals(DrillUserPrincipal.ANONYMOUS_USER, store().get(id).registeredBy);
  }

  @Test
  public void changingHowTheTargetIsResolvedRetiresTheBaseline() throws Exception {
    String projectId = myProject();
    String id = seedMonitoredModel(projectId, DrillUserPrincipal.ANONYMOUS_USER);
    call("POST", base + "/" + id + "/check", null, 200);
    assertNotNull(store().get(id).baseline);
    ModelRegistration seeded = store().get(id);
    seeded.registeredBy = "carol";
    store().put(id, seeded);

    // The same id read as a workflow instead of a saved query resolves to different SQL,
    // so it retires the baseline and moves the monitoring user like any other change to
    // what is read.
    Map<String, Object> body = registration(projectId);
    body.remove("trainingQuery");
    body.put("scoringTarget", seeded.scoringTarget);
    body.put("scoringTargetType", "workflow");
    JsonNode updated = call("PUT", "/" + id, body);

    assertFalse("the baseline no longer describes what is read", updated.has("baseline"));
    assertEquals("learned-baseline", updated.get("healthState").asText());
    assertEquals(DrillUserPrincipal.ANONYMOUS_USER, store().get(id).registeredBy);
  }

  @Test
  public void retiringTheBaselineMarksTheDriftSeries() throws Exception {
    String projectId = myProject();
    String id = seedMonitoredModel(projectId, DrillUserPrincipal.ANONYMOUS_USER);
    call("POST", base + "/" + id + "/check", null, 200);
    int before = call("GET", "/" + id + "/drift", null).get("points").size();
    assertTrue(before > 0);

    Map<String, Object> body = registration(projectId);
    body.remove("trainingQuery");
    body.put("scoringTarget", store().get(id).scoringTarget);
    body.put("scoringTargetType", "workflow");
    call("PUT", "/" + id, body);

    // The measurements before this point were taken against the retired baseline, so the
    // series has to say where the reference changed rather than running the two together.
    JsonNode points = call("GET", "/" + id + "/drift", null).get("points");
    assertEquals(before + 1, points.size());
    JsonNode last = points.get(points.size() - 1);
    assertEquals(DriftSeries.REBASELINED, last.get("state").asText());
    assertFalse("nothing was measured here", last.has("psi"));
    assertTrue(last.get("detail").asText(),
        last.get("detail").asText().contains("scoring target"));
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
