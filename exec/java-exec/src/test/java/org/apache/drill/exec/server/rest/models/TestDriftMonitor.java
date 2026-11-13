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

import org.apache.drill.exec.server.rest.SavedQueryResources;
import org.apache.drill.test.ClusterFixtureBuilder;
import org.apache.drill.test.ClusterTest;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Checks on the drift monitor: the state and PSI it stores, the series it appends to,
 * the one email it sends when a model crosses into drifting, re-baselining, and the
 * caps that keep a stored baseline and series inside the store's value limit.
 *
 * <p>Query execution and mail are injected, so these run against real persistent
 * stores but no SMTP server and no Drill query.
 */
public class TestDriftMonitor extends ClusterTest {

  /** The scoring SQL every registration here points at, through a seeded saved query. */
  private static final String SCORING_SQL = "SELECT score FROM scoring";
  private static final String TRAINING_SQL = "SELECT score FROM training";

  private FakeQueries queries;
  private FakeMailer mailer;
  private DriftMonitor monitor;
  private String savedQueryId;

  @BeforeClass
  public static void setup() throws Exception {
    startCluster(new ClusterFixtureBuilder(dirTestWatcher));
  }

  private static ModelStores stores() {
    return new ModelStores(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager());
  }

  @Before
  public void before() {
    queries = new FakeQueries();
    mailer = new FakeMailer();
    monitor = new DriftMonitor(stores(), queries, mailer);
    savedQueryId = UUID.randomUUID().toString();
    stores().savedQueries().put(savedQueryId, new SavedQueryResources.SavedQuery(
        savedQueryId, "scoring", null, SCORING_SQL, null, "alice", 1L, 1L, null, false, 0L));
  }

  // ---------------------------------------------------------------- helpers

  /** A registration pointing at the seeded saved query, stored and returned. */
  private ModelRegistration register(String trainingQuery) {
    ModelRegistration m = new ModelRegistration();
    m.id = UUID.randomUUID().toString();
    m.projectId = "p1";
    m.name = "churn";
    m.modelPath = "dfs.root.`churn.pmml`";
    m.trainingQuery = trainingQuery;
    m.scoringTarget = savedQueryId;
    m.scoringTargetType = "savedQuery";
    m.registeredBy = "alice";
    m.registeredAt = 1L;
    m.healthState = trainingQuery == null
        ? ModelRegistration.HealthState.LEARNED_BASELINE
        : ModelRegistration.HealthState.STABLE;
    stores().models().put(m.id, m);
    return m;
  }

  /** One single-column result set. */
  private static List<Map<String, Object>> rows(String column, List<Object> values) {
    List<Map<String, Object>> out = new ArrayList<>();
    for (Object v : values) {
      Map<String, Object> row = new LinkedHashMap<>();
      row.put(column, v);
      out.add(row);
    }
    return out;
  }

  /** {@code count} rows whose value cycles through {@code 0 .. span - 1}, offset by {@code from}. */
  private static List<Map<String, Object>> numeric(String column, int from, int span, int count) {
    List<Object> values = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      values.add((double) (from + i % span));
    }
    return rows(column, values);
  }

  /** {@code a} rows of "A" then {@code b} rows of "B". */
  private static List<Map<String, Object>> categories(int a, int b) {
    List<Object> values = new ArrayList<>();
    for (int i = 0; i < a; i++) {
      values.add("A");
    }
    for (int i = 0; i < b; i++) {
      values.add("B");
    }
    return rows("band", values);
  }

  private DriftSeries series(ModelRegistration m) {
    return stores().driftSeries().get(m.id);
  }

  // ---------------------------------------------------------------- the tests

  @Test
  public void checkStoresPsiAndState() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));

    ModelRegistration after = monitor.check(m);

    assertEquals(ModelRegistration.HealthState.DRIFTING, after.healthState);
    assertNotNull(after.driftPsi);
    assertTrue("PSI should be well past the drifting threshold: " + after.driftPsi,
        after.driftPsi > DriftStats.DEFAULT_DRIFTING_AT);
    assertNotNull(after.lastCheckedAt);
    assertEquals(after.healthState, stores().models().get(m.id).healthState);
    assertEquals("profiling runs as the registering user, not the process user",
        List.of("alice", "alice"), queries.users);

    DriftSeries s = series(m);
    assertNotNull(s);
    assertEquals(1, s.points.size());
    assertEquals(ModelRegistration.HealthState.DRIFTING, s.points.get(0).state);
    assertEquals(after.driftPsi, s.points.get(0).psi, 1e-9);
  }

  @Test
  public void checkAppendsToSeriesWithoutLosingHistory() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));

    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    ModelRegistration after = monitor.check(m);
    queries.results.put(SCORING_SQL, categories(80, 20));
    after = monitor.check(after);
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));
    monitor.check(after);

    DriftSeries s = series(m);
    assertEquals(3, s.points.size());
    assertEquals(ModelRegistration.HealthState.STABLE, s.points.get(0).state);
    assertEquals(ModelRegistration.HealthState.SCHEMA_CHANGED, s.points.get(1).state);
    assertEquals(ModelRegistration.HealthState.DRIFTING, s.points.get(2).state);
    assertTrue("points must be oldest first",
        s.points.get(0).at <= s.points.get(1).at && s.points.get(1).at <= s.points.get(2).at);
  }

  @Test
  public void crossingIntoDriftingSendsOneEmail() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));

    ModelRegistration after = monitor.check(m);

    assertEquals(ModelRegistration.HealthState.DRIFTING, after.healthState);
    assertEquals(1, mailer.sent.size());
    assertEquals(List.of("alice"), mailer.sent.get(0).to);
    assertTrue(mailer.sent.get(0).subject + " / " + mailer.sent.get(0).body,
        mailer.sent.get(0).subject.contains("churn")
            || mailer.sent.get(0).body.contains("churn"));
  }

  @Test
  public void stayingDriftedSendsNoFurtherEmail() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));

    ModelRegistration after = monitor.check(m);
    assertEquals(1, mailer.sent.size());
    after = monitor.check(after);

    assertEquals(ModelRegistration.HealthState.DRIFTING, after.healthState);
    assertEquals("a model that was already drifting must not mail again", 1, mailer.sent.size());
  }

  @Test
  public void recoveringAndDriftingAgainSendsAgain() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));

    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));
    ModelRegistration after = monitor.check(m);
    assertEquals(ModelRegistration.HealthState.DRIFTING, after.healthState);
    assertEquals(1, mailer.sent.size());

    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    after = monitor.check(after);
    assertEquals(ModelRegistration.HealthState.STABLE, after.healthState);
    assertEquals(1, mailer.sent.size());

    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));
    after = monitor.check(after);
    assertEquals(ModelRegistration.HealthState.DRIFTING, after.healthState);
    assertEquals(2, mailer.sent.size());
  }

  @Test
  public void learnedBaselineIsCapturedOnFirstCheck() throws Exception {
    ModelRegistration m = register(null);
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));

    ModelRegistration first = monitor.check(m);
    assertEquals(ModelRegistration.HealthState.LEARNED_BASELINE, first.healthState);
    assertNotNull(first.baseline);
    assertNotNull(first.baseline.features.get("score"));
    assertNull("nothing to compare against yet", first.driftPsi);
    assertNotNull(stores().models().get(m.id).baseline);

    // The second check scores against the baseline the first one learned, and the
    // query it ran to learn it is not run again.
    ModelRegistration second = monitor.check(first);
    assertEquals(ModelRegistration.HealthState.STABLE, second.healthState);
    assertNotNull(second.driftPsi);
    assertEquals(first.baseline.capturedAt, second.baseline.capturedAt);
  }

  @Test
  public void rebaselineReplacesBaselineAndRecordsActor() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    ModelRegistration after = monitor.check(m);
    long firstCapture = after.baseline.capturedAt;

    queries.results.put(TRAINING_SQL, numeric("score", 90, 10, 100));
    ModelRegistration rebaselined = monitor.rebaseline(after, TRAINING_SQL, "bob");

    assertNotNull(rebaselined.baseline);
    assertTrue("capturedAt must move forward", rebaselined.baseline.capturedAt >= firstCapture);
    assertEquals("bob", rebaselined.registeredBy);
    assertEquals("bob", stores().models().get(m.id).registeredBy);
    // The new baseline is the shifted data, so the shifted scoring result now matches it.
    assertEquals(90.0, rebaselined.baseline.features.get("score").edges.get(0), 1e-9);

    DriftSeries s = series(m);
    assertEquals(2, s.points.size());
    assertEquals(DriftSeries.REBASELINED, s.points.get(1).state);
  }

  @Test
  public void missingFeatureSetsSchemaChanged() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("rating", 0, 10, 100));

    ModelRegistration after = monitor.check(m);

    assertEquals(ModelRegistration.HealthState.SCHEMA_CHANGED, after.healthState);
    DriftSeries s = series(m);
    assertEquals(1, s.points.size());
    assertEquals(ModelRegistration.HealthState.SCHEMA_CHANGED, s.points.get(0).state);
    assertNotNull(s.points.get(0).detail);
    assertTrue("the detail must name the column that went missing: " + s.points.get(0).detail,
        s.points.get(0).detail.contains("score"));
  }

  @Test
  public void perModelThresholdOverridesDefaults() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    m.thresholdDrifting = 0.5;
    stores().models().put(m.id, m);
    queries.results.put(TRAINING_SQL, categories(50, 50));
    queries.results.put(SCORING_SQL, categories(80, 20));

    ModelRegistration after = monitor.check(m);

    assertTrue("the fixture must land between the default and the override: " + after.driftPsi,
        after.driftPsi >= DriftStats.DEFAULT_DRIFTING_AT && after.driftPsi < 0.5);
    assertEquals(ModelRegistration.HealthState.DEGRADED, after.healthState);
    assertEquals("a degraded model does not mail", 0, mailer.sent.size());
    // The override is not written into the record.
    assertNull(stores().models().get(m.id).thresholdDegraded);
  }

  @Test
  public void captureKeepsOnlyTheLeadingFeaturesPastTheCap() throws Exception {
    ModelRegistration m = register(null);
    int columns = DriftMonitor.MAX_FEATURES + 20;
    Map<String, Object> row = new LinkedHashMap<>();
    for (int i = 0; i < columns; i++) {
      row.put("c" + i, (double) i);
    }
    List<Map<String, Object>> wide = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      wide.add(new LinkedHashMap<>(row));
    }
    queries.results.put(SCORING_SQL, wide);

    ModelRegistration after = monitor.check(m);

    assertEquals(DriftMonitor.MAX_FEATURES, after.baseline.features.size());
    assertNotNull("the leading columns are kept", after.baseline.features.get("c0"));
    assertNull("the trailing columns are dropped",
        after.baseline.features.get("c" + (columns - 1)));
  }

  @Test
  public void seriesDropsOldestPointsPastTheCap() {
    DriftSeries s = new DriftSeries("m1");
    for (int i = 0; i < DriftSeries.MAX_POINTS + 5; i++) {
      s.append(new DriftSeries.Point(i, 0.0, ModelRegistration.HealthState.STABLE, null));
    }
    assertEquals(DriftSeries.MAX_POINTS, s.points.size());
    assertEquals("the oldest points go", 5, s.points.get(0).at);
    assertEquals(DriftSeries.MAX_POINTS + 4, s.points.get(s.points.size() - 1).at);
  }

  @Test
  public void numericStringColumnsAreProfiledAsNumbers() {
    List<Map<String, String>> raw = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      Map<String, String> row = new LinkedHashMap<>();
      row.put("score", String.valueOf(i));
      row.put("band", i % 2 == 0 ? "A" : "B");
      row.put("empty", null);
      raw.add(row);
    }

    Baseline b = DriftStats.captureBaseline(DriftMonitor.coerce(raw), DriftStats.DEFAULT_BUCKETS);

    assertTrue("a column of numeric text must profile as a histogram",
        b.features.get("score").isNumeric());
    assertTrue(!b.features.get("band").isNumeric());
    assertNull("an all-null column has no profile", b.features.get("empty"));
  }

  // ---------------------------------------------------------------- fakes

  private static final class FakeQueries implements DriftMonitor.QueryRunner {
    private final Map<String, List<Map<String, Object>>> results = new HashMap<>();
    private final List<String> users = new ArrayList<>();

    @Override
    public List<Map<String, Object>> run(String sql, String userName) {
      users.add(userName);
      List<Map<String, Object>> rows = results.get(sql);
      if (rows == null) {
        throw new IllegalStateException("No stubbed result for: " + sql);
      }
      return rows;
    }
  }

  private static final class Mail {
    private final List<String> to;
    private final String subject;
    private final String body;

    Mail(List<String> to, String subject, String body) {
      this.to = to;
      this.subject = subject;
      this.body = body;
    }
  }

  private static final class FakeMailer implements DriftMonitor.Mailer {
    private final List<Mail> sent = new ArrayList<>();

    @Override
    public void send(List<String> to, String subject, String body) {
      sent.add(new Mail(to, subject, body));
    }
  }
}
