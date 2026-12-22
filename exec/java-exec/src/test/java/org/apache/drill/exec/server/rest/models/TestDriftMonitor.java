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
import org.apache.drill.exec.server.rest.workflow.Workflow;
import org.apache.drill.test.ClusterFixtureBuilder;
import org.apache.drill.test.ClusterTest;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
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
    // The stores are shared for the whole class, and the sweep tests count what is due,
    // so each test starts from an empty register rather than its siblings' leftovers.
    List<String> ids = new ArrayList<>();
    stores().models().getAll().forEachRemaining(e -> ids.add(e.getKey()));
    ids.forEach(id -> stores().models().delete(id));

    // Monitoring stops for a model whose user is no longer a member of its project, so
    // every registration here needs a project that alice is in.
    seedProject("alice");

    queries = new FakeQueries();
    mailer = new FakeMailer();
    monitor = new DriftMonitor(stores(), queries, mailer);
    savedQueryId = UUID.randomUUID().toString();
    stores().savedQueries().put(savedQueryId, new SavedQueryResources.SavedQuery(
        savedQueryId, "scoring", null, SCORING_SQL, null, "alice", 1L, 1L, null, false, 0L));
  }

  // ---------------------------------------------------------------- helpers

  /** Stores project {@code p1} under {@code owner}, with nobody else in it. */
  private static void seedProject(String owner) {
    seedProject(owner, 0L);
  }

  /** The same project, with {@code deletedAt} set: non-zero puts it in the trash. */
  private static void seedProject(String owner, long deletedAt) {
    ProjectResources.openStore(cluster.drillbit().getContext().getStoreProvider(),
        cluster.drillbit().getManager()).put("p1", new ProjectResources.Project(
            "p1", "Models", null, null, owner, false, null, null,
            null, null, null, null, null, false, 1L, 1L, null, null, deletedAt));
  }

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
  public void checkStoresFileMissingSoTheBadgeAndDiagnosisSeeIt() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    DriftMonitor gone = new DriftMonitor(stores(), queries, mailer, slotKey -> true, (path, user) -> false);

    ModelRegistration after = gone.check(m);

    // The state is stored, not overlaid at read time: the health endpoint and the
    // diagnosis endpoint both read the store, and neither probes the file system.
    assertEquals(ModelRegistration.HealthState.FILE_MISSING, after.healthState);
    assertEquals(ModelRegistration.HealthState.FILE_MISSING,
        stores().models().get(m.id).healthState);
    assertEquals(ProjectHealthResources.WARN,
        ProjectHealthResources.modelLevel(stores().models().get(m.id).healthState));
    assertNull(after.driftPsi);
    // A model that cannot be read cannot be profiled, so nothing was run.
    assertTrue(queries.sqls.isEmpty());
    DriftSeries.Point last = series(m).points.get(series(m).points.size() - 1);
    assertEquals(ModelRegistration.HealthState.FILE_MISSING, last.state);
    assertNotNull(last.detail);
    assertNull(last.psi);
  }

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
    assertNotNull("the latest per-feature PSI is kept for the detail panel",
        after.driftByFeature);
    assertEquals(after.driftPsi, after.driftByFeature.get("score"), 1e-9);
    assertEquals(after.driftByFeature, stores().models().get(m.id).driftByFeature);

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

    // learned-baseline is a state the first check reports, not a property the
    // registration keeps: from here the model reports what was measured, like any other.
    // What records the weaker reference durably is the pair of a captured baseline and no
    // training query, which is what the detail panel shows.
    assertNull(stores().models().get(m.id).trainingQuery);
    assertNotNull(stores().models().get(m.id).baseline);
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
    // Nothing overlapped, so nothing was measured: a stored 0.0 would plot as perfect
    // stability at the moment the schema broke.
    assertNull("no feature could be scored, so there is no PSI", after.driftPsi);
    assertNull(after.driftByFeature);
    DriftSeries s = series(m);
    assertEquals(1, s.points.size());
    assertNull(s.points.get(0).psi);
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

  // ------------------------------------------------ who the queries run as

  @Test
  public void rebaselineRunsTheCallerSuppliedQueryAsTheCaller() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    String callerSql = "SELECT secret FROM alices_private_table";
    queries.results.put(callerSql, numeric("secret", 0, 10, 100));

    ModelRegistration after = monitor.rebaseline(m, callerSql, "bob");

    assertEquals("a caller-supplied query must not run with the registering user's access",
        List.of("bob"), queries.users);
    assertEquals(List.of(callerSql), queries.sqls);
    assertEquals("bob", after.registeredBy);
  }

  @Test
  public void checkRefusesAScoringTargetOwnedBySomeoneElse() throws Exception {
    String foreign = UUID.randomUUID().toString();
    stores().savedQueries().put(foreign, new SavedQueryResources.SavedQuery(
        foreign, "carols", null, "SELECT * FROM carols_table", null, "carol",
        1L, 1L, null, false, 0L));
    ModelRegistration m = register(TRAINING_SQL);
    m.scoringTarget = foreign;
    stores().models().put(m.id, m);

    try {
      monitor.check(m);
      org.junit.Assert.fail("a query owned by another user must not run as the model's user");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("carol"));
    }
    assertTrue("nothing may have been executed", queries.users.isEmpty());
    assertNull(series(m));
  }

  // ------------------------------------------------ alerting is latched separately

  @Test
  public void aFailedDriftAlertIsRetriedOnTheNextCheck() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));
    mailer.failures = 1;

    ModelRegistration after = monitor.check(m);
    assertEquals(ModelRegistration.HealthState.DRIFTING, after.healthState);
    assertEquals("the send was attempted", 1, mailer.attempts);
    assertEquals("but nothing was delivered", 0, mailer.sent.size());
    assertTrue("the failure belongs in the series: " + series(m).points.get(0).detail,
        series(m).points.get(0).detail.toLowerCase().contains("alert"));

    // The alert, not the health state, decides the transition, so the next check retries.
    ModelRegistration retried = monitor.check(after);
    assertEquals(ModelRegistration.HealthState.DRIFTING, retried.healthState);
    assertEquals(1, mailer.sent.size());
    assertEquals(2, mailer.attempts);

    // And once it is delivered it is not sent again.
    monitor.check(retried);
    assertEquals(1, mailer.sent.size());
    assertEquals(2, mailer.attempts);
  }

  @Test
  public void transitionIsDecidedFromTheStoredStateNotTheArgument() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));
    ModelRegistration after = monitor.check(m);
    assertEquals(1, mailer.sent.size());

    // A caller holding a copy from before the first check: an implementation that trusted
    // the argument would see stable -> drifting and mail a second time.
    ModelRegistration stale = after.copy();
    stale.healthState = ModelRegistration.HealthState.STABLE;
    stale.alertedState = ModelRegistration.HealthState.STABLE;
    monitor.check(stale);

    assertEquals(1, mailer.sent.size());
  }

  // ------------------------------------------------ the unattended path

  @Test
  public void anEmptyScoringResultLeavesTheStateAlone() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    ModelRegistration after = monitor.check(m);
    assertEquals(ModelRegistration.HealthState.STABLE, after.healthState);

    queries.results.put(SCORING_SQL, new ArrayList<>());
    ModelRegistration empty = monitor.check(after);

    assertEquals("an empty result is not a drift verdict",
        ModelRegistration.HealthState.STABLE, empty.healthState);
    assertNotNull(empty.lastCheckedAt);
    // Nothing was measured, so the previous check's numbers must not sit there looking
    // like this check's: lastCheckedAt moved, and a stale PSI beside it reads as current.
    assertNull("a stale PSI must not survive a check that measured nothing", empty.driftPsi);
    assertNull(empty.driftByFeature);
    assertNull(stores().models().get(m.id).driftPsi);
    DriftSeries s = series(m);
    assertEquals(2, s.points.size());
    assertNull(s.points.get(1).psi);
    // The point reports the check, not the model: this check measured nothing.
    assertEquals(DriftSeries.NOT_MEASURED, s.points.get(1).state);
    assertTrue("the series must say why: " + s.points.get(1).detail,
        s.points.get(1).detail.contains("no rows"));
  }

  @Test
  public void anEmptyResultDoesNotFileItselfUnderTheCarriedForwardState() throws Exception {
    // A model already failing for another reason: the no-rows point must not be filed
    // under that reason, or "returned no rows" becomes the account of a schema change.
    ModelRegistration m = register(null);
    m.healthState = ModelRegistration.HealthState.SCHEMA_CHANGED;
    stores().models().put(m.id, m);
    queries.results.put(SCORING_SQL, new ArrayList<>());

    ModelRegistration after = monitor.check(m);

    assertEquals("the model's own state still stands",
        ModelRegistration.HealthState.SCHEMA_CHANGED, after.healthState);
    DriftSeries s = series(m);
    assertEquals(DriftSeries.NOT_MEASURED,
        s.points.get(s.points.size() - 1).state);
  }

  @Test
  public void anEmptyResultOnAModelWithNoStateStillRecordsAState() throws Exception {
    ModelRegistration m = register(null);
    m.healthState = null;
    stores().models().put(m.id, m);
    queries.results.put(SCORING_SQL, new ArrayList<>());

    monitor.check(m);

    DriftSeries s = series(m);
    assertEquals(1, s.points.size());
    assertEquals(DriftSeries.NOT_MEASURED, s.points.get(0).state);
  }

  @Test
  public void dueModelsAreCheckedAndFreshOnesAreNot() throws Exception {
    long now = System.currentTimeMillis();
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));

    ModelRegistration due = register(null);
    due.lastCheckedAt = now - DriftMonitor.CHECK_INTERVAL_MILLIS - 1000;
    stores().models().put(due.id, due);

    ModelRegistration fresh = register(null);
    fresh.lastCheckedAt = now;
    stores().models().put(fresh.id, fresh);

    monitor.checkDue(now);

    assertNotNull("the due model was checked", series(due));
    assertNull("the freshly checked model was left alone", series(fresh));
  }

  @Test
  public void aModelSlotClaimedElsewhereIsSkipped() throws Exception {
    long now = System.currentTimeMillis();
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    ModelRegistration m = register(null);

    List<String> attempted = new ArrayList<>();
    DriftMonitor claimed = new DriftMonitor(stores(), queries, mailer, slot -> {
      attempted.add(slot);
      return false;
    });

    assertEquals("another Drillbit holds the slot", 0, claimed.checkDue(now));
    assertEquals(1, attempted.size());
    assertTrue("the slot key must name the model and the interval it covers",
        attempted.get(0).contains(m.id)
            && attempted.get(0).endsWith("_" + now / DriftMonitor.CHECK_INTERVAL_MILLIS));
    assertNull("nothing may have been read or written", series(m));
    assertTrue(queries.users.isEmpty());
  }

  @Test
  public void theSweepStopsAtItsPerTickBudget() throws Exception {
    long now = System.currentTimeMillis();
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    int due = DriftMonitor.MAX_MODELS_PER_SWEEP + 3;
    for (int i = 0; i < due; i++) {
      register(null);
    }

    // Every registration is due at once, which is what the first tick after an upgrade
    // looks like. The sweep must not run all of them in one pass.
    assertEquals(DriftMonitor.MAX_MODELS_PER_SWEEP, monitor.checkDue(now));
    assertEquals(DriftMonitor.MAX_MODELS_PER_SWEEP, queries.users.size());

    // The rest are picked up by later sweeps.
    assertEquals(3, monitor.checkDue(now));
  }

  /**
   * The budget has to bound attempts, not successes. A failing check is the expensive
   * case — an unreachable source times out at PROFILE_TIMEOUT_SECONDS — so a budget that
   * only counts what succeeded would leave the first sweep after an upgrade unbounded
   * exactly when every model is failing.
   */
  @Test
  public void theBudgetBoundsAttemptsNotSuccesses() {
    long now = System.currentTimeMillis();
    int due = DriftMonitor.MAX_MODELS_PER_SWEEP + 3;
    for (int i = 0; i < due; i++) {
      register(null);
    }
    // No stubbed result, so every check throws after its query was issued.
    assertEquals(0, monitor.checkDue(now));
    assertEquals("a sweep where everything fails must still stop at the budget",
        DriftMonitor.MAX_MODELS_PER_SWEEP, queries.users.size());
  }

  @Test
  public void theSweepTakesTheStalestModelsFirst() throws Exception {
    long now = System.currentTimeMillis();
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    int half = DriftMonitor.MAX_MODELS_PER_SWEEP;
    List<ModelRegistration> stale = new ArrayList<>();
    List<ModelRegistration> recent = new ArrayList<>();
    // Interleaved, so the order they were stored in is not the order they are due in.
    for (int i = 0; i < half; i++) {
      ModelRegistration old = register(null);
      old.lastCheckedAt = now - DriftMonitor.CHECK_INTERVAL_MILLIS * 10 - i;
      stores().models().put(old.id, old);
      stale.add(old);

      ModelRegistration fresh = register(null);
      fresh.lastCheckedAt = now - DriftMonitor.CHECK_INTERVAL_MILLIS - 1000 - i;
      stores().models().put(fresh.id, fresh);
      recent.add(fresh);
    }

    assertEquals(half, monitor.checkDue(now));

    // Otherwise a registry that is chronically over budget never reaches the models
    // that happen to sort late in the store: they starve rather than run behind.
    for (ModelRegistration m : stale) {
      assertNotNull("the stalest models go first", series(m));
    }
    for (ModelRegistration m : recent) {
      assertNull("and the less stale ones wait for the next sweep", series(m));
    }
  }

  @Test
  public void aFailedSweepCheckLeavesATraceInTheSeries() throws Exception {
    long now = System.currentTimeMillis();
    // A scoring target that does not resolve: the exception names the id it was given,
    // which is the kind of detail the series keeps out.
    String deleted = UUID.randomUUID().toString();
    ModelRegistration m = register(null);
    m.scoringTarget = deleted;
    stores().models().put(m.id, m);

    assertEquals(0, monitor.checkDue(now));

    // A model Drill cannot check is exactly the case this feature exists to report, so
    // it must not look identical to one that is merely overdue.
    DriftSeries s = series(m);
    assertNotNull("a failed check must not be invisible", s);
    assertEquals(1, s.points.size());
    assertEquals(DriftSeries.NOT_MEASURED, s.points.get(0).state);
    assertNull(s.points.get(0).psi);
    assertNotNull(s.points.get(0).detail);
    assertFalse("the reason stays generic; the exception goes to the log: "
        + s.points.get(0).detail, s.points.get(0).detail.contains(deleted));

    // The record itself is untouched, so the model is still due and still reports what
    // monitoring last actually measured.
    ModelRegistration storedNow = stores().models().get(m.id);
    assertNull(storedNow.lastCheckedAt);
    assertEquals(ModelRegistration.HealthState.LEARNED_BASELINE, storedNow.healthState);
  }

  /**
   * A claim store that is down (ZooKeeper unavailable is the normal failure mode here) is
   * not a verdict on any model. Treating it as one costs the whole measured history: the
   * series is the only record of what was ever measured, it keeps 500 points, and a model
   * left due is swept again every 60 seconds, so an outage would replace every model's
   * history with identical "could not be completed" points inside nine hours.
   */
  @Test
  public void aClaimStoreOutageLeavesEveryDueModelAlone() {
    long now = System.currentTimeMillis();
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    List<ModelRegistration> registered = new ArrayList<>();
    for (int i = 0; i < DriftMonitor.MAX_MODELS_PER_SWEEP + 3; i++) {
      registered.add(register(null));
    }
    DriftMonitor broken = new DriftMonitor(stores(), queries, mailer, slot -> {
      throw new IllegalStateException("ZooKeeper is unavailable");
    });

    assertEquals(0, broken.checkDue(now));

    for (ModelRegistration m : registered) {
      assertNull("a claim that threw must leave the series untouched", series(m));
      assertNull(stores().models().get(m.id).lastCheckedAt);
    }
    assertTrue("nothing may have been executed", queries.users.isEmpty());
  }

  /**
   * The one failure whose own words reach the series. Two people monitoring the same
   * saved query is the most likely misconfiguration on the Models tab, the generic
   * wording is a dead end for everyone who cannot click "Check drift now", and the
   * refusal leaks only a username that the saved query's own {@code owner} field already
   * shows a project reader.
   */
  @Test
  public void anOwnershipRefusalSaysSoInTheSeries() throws Exception {
    long now = System.currentTimeMillis();
    String foreign = UUID.randomUUID().toString();
    stores().savedQueries().put(foreign, new SavedQueryResources.SavedQuery(
        foreign, "carols", null, "SELECT * FROM carols_table", null, "carol",
        1L, 1L, null, false, 0L));
    ModelRegistration m = register(null);
    m.scoringTarget = foreign;
    stores().models().put(m.id, m);

    assertEquals(0, monitor.checkDue(now));

    DriftSeries.Point point = series(m).points.get(0);
    assertEquals(DriftSeries.NOT_MEASURED, point.state);
    assertNull(point.psi);
    assertTrue("the owner is what the reader needs to know: " + point.detail,
        point.detail.contains("carol"));
    assertTrue("and what to do about it: " + point.detail,
        point.detail.contains("re-baseline"));
    // Still no SQL: only the refusal's own wording is shareable, not the query.
    assertFalse(point.detail, point.detail.contains("carols_table"));
  }

  // ------------------------------------------------ access revoked since registration

  /**
   * A model goes on executing its scoring target's SQL as {@code registeredBy} and
   * handing the resulting profile to the project's remaining members, for as long as the
   * registration exists. Losing project access has to stop that, the way the runner takes
   * a workflow out of service when its owner loses access.
   */
  @Test
  public void aModelWhoseUserLostProjectAccessIsTakenOutOfService() throws Exception {
    ModelRegistration m = register(null);
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    // alice is removed from the project: she is neither its owner nor an editor.
    seedProject("mallory");

    ModelRegistration after = monitor.check(m);

    assertEquals(ModelRegistration.HealthState.OWNER_LOST_ACCESS, after.healthState);
    assertEquals(ModelRegistration.HealthState.OWNER_LOST_ACCESS,
        stores().models().get(m.id).healthState);
    assertTrue("nothing may be executed as a user who lost access", queries.users.isEmpty());
    assertNull(after.driftPsi);
    assertNull(after.driftByFeature);

    DriftSeries.Point last = series(m).points.get(series(m).points.size() - 1);
    assertEquals(ModelRegistration.HealthState.OWNER_LOST_ACCESS, last.state);
    assertNull(last.psi);
    assertTrue("the point must name who lost access: " + last.detail,
        last.detail.contains("alice"));

    // And it stays out of service rather than being retried every interval.
    assertFalse(DriftMonitor.isDue(stores().models().get(m.id), System.currentTimeMillis()));
    assertEquals(0, monitor.checkDue(System.currentTimeMillis()));
  }

  @Test
  public void aModelWhoseProjectIsGoneIsTakenOutOfServiceToo() throws Exception {
    ModelRegistration m = register(null);
    m.projectId = "purged";
    stores().models().put(m.id, m);
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));

    assertEquals(ModelRegistration.HealthState.OWNER_LOST_ACCESS,
        monitor.check(m).healthState);
    assertTrue(queries.users.isEmpty());
  }

  /**
   * Trashing a project is reversible by design, so it must leave the project's models in
   * the state they were in. The sweep is the only path that reaches them while the
   * project is in the trash, since every model endpoint answers 404 for a trashed
   * project, and a model it retired there would come back out of the trash silently
   * unmonitored with nobody able to see that until the restore.
   */
  @Test
  public void aTrashedProjectIsNotLostAccess() throws Exception {
    long now = System.currentTimeMillis();
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    ModelRegistration m = register(null);
    m.healthState = ModelRegistration.HealthState.STABLE;
    m.lastCheckedAt = now - DriftMonitor.CHECK_INTERVAL_MILLIS - 1000;
    stores().models().put(m.id, m);

    seedProject("alice", 4321L);

    assertEquals("a trashed project's models are not swept", 0, monitor.checkDue(now));
    ModelRegistration after = stores().models().get(m.id);
    assertEquals("the state has to survive the trash",
        ModelRegistration.HealthState.STABLE, after.healthState);
    assertEquals(m.lastCheckedAt, after.lastCheckedAt);
    assertNull("nothing may be appended while the project is in the trash", series(m));
    assertTrue("and nothing may be executed for it", queries.users.isEmpty());

    // Restored, and still monitored: the next sweep measures again, same baseline.
    seedProject("alice");
    assertEquals(1, monitor.checkDue(now));
    assertNotNull("the restored project's model is measured again", series(m));
    assertTrue(stores().models().get(m.id).lastCheckedAt > after.lastCheckedAt);
  }

  @Test
  public void aMemberCanTakeOverAModelWhoseUserLostAccess() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    seedProject("mallory");
    assertEquals(ModelRegistration.HealthState.OWNER_LOST_ACCESS,
        monitor.check(m).healthState);

    // Re-baselining as a member reassigns registeredBy, which is what puts the model
    // back in service; the next check runs as the new user.
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    ModelRegistration taken = monitor.rebaseline(stores().models().get(m.id),
        TRAINING_SQL, "mallory");
    assertEquals(ModelRegistration.HealthState.STABLE, taken.healthState);
    assertEquals("mallory", taken.registeredBy);
    // Back in service: the sweep will pick it up again once the interval has passed.
    assertTrue(DriftMonitor.isDue(stores().models().get(m.id),
        System.currentTimeMillis() + DriftMonitor.CHECK_INTERVAL_MILLIS + 1000));
  }

  @Test
  public void isDueSkipsModelsThatCannotBeMonitored() {
    long now = System.currentTimeMillis();
    ModelRegistration never = new ModelRegistration();
    never.id = "x";
    assertFalse("no scoring target, nothing to compare against",
        DriftMonitor.isDue(never, now));

    never.scoringTarget = "q";
    never.healthState = ModelRegistration.HealthState.NOT_MONITORED;
    assertFalse(DriftMonitor.isDue(never, now));

    never.healthState = ModelRegistration.HealthState.STABLE;
    assertTrue("never checked is due", DriftMonitor.isDue(never, now));

    never.lastCheckedAt = now - DriftMonitor.CHECK_INTERVAL_MILLIS + 5000;
    assertFalse(DriftMonitor.isDue(never, now));
    never.lastCheckedAt = now - DriftMonitor.CHECK_INTERVAL_MILLIS - 5000;
    assertTrue(DriftMonitor.isDue(never, now));
  }

  /**
   * One check of a model excludes another, so the read-decide-write of the series and the
   * alert cannot interleave. Asserted directly rather than by racing threads and hoping
   * to observe a lost update: the first check is held inside its query, and the second
   * must not get as far as running its own.
   */
  @Test
  public void aSecondCheckOfTheSameModelWaitsForTheFirst() throws Exception {
    ModelRegistration m = register(null);
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));
    monitor.check(m);
    int before = queries.users.size();

    CountDownLatch inTheQuery = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    queries.holdHit = inTheQuery;
    queries.holdOn = release;

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> first = pool.submit(() -> monitor.check(m));
      assertTrue("the first check should be parked inside its query",
          inTheQuery.await(30, TimeUnit.SECONDS));

      Future<?> second = pool.submit(() -> monitor.check(m));
      assertFalse("a second check must not run while the first holds the model",
          queries.awaitCalls(before + 2, 1500));

      release.countDown();
      first.get(30, TimeUnit.SECONDS);
      second.get(30, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }

    assertEquals("neither check's point may be lost", 3, series(m).points.size());
  }

  /**
   * And the exclusion is per model, not per hash bucket: a check of one model must never
   * wait on an unrelated model's query, which can sit there for the whole profiling
   * timeout with a Jetty request thread behind it.
   */
  @Test
  public void aCheckOfAnotherModelDoesNotWait() throws Exception {
    ModelRegistration held = register(null);
    ModelRegistration other = register(null);
    queries.results.put(SCORING_SQL, numeric("score", 0, 10, 100));

    CountDownLatch inTheQuery = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    queries.holdHit = inTheQuery;
    queries.holdOn = release;

    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> parked = pool.submit(() -> monitor.check(held));
      assertTrue(inTheQuery.await(30, TimeUnit.SECONDS));

      // No timeout games: this must simply finish while the other model is parked.
      Future<?> free = pool.submit(() -> monitor.check(other));
      free.get(20, TimeUnit.SECONDS);
      assertNotNull(series(other));

      release.countDown();
      parked.get(30, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }
    assertNotNull(series(held));
  }

  @Test
  public void aFailedAlertKeepsTheMailerMessageOutOfTheSeries() throws Exception {
    ModelRegistration m = register(TRAINING_SQL);
    queries.results.put(TRAINING_SQL, numeric("score", 0, 10, 100));
    queries.results.put(SCORING_SQL, numeric("score", 90, 10, 100));
    mailer.failures = 1;
    mailer.failureMessage = "smtp.corp.internal:587 rejected user=svc-drill pass=hunter2";

    monitor.check(m);

    String detail = series(m).points.get(0).detail;
    assertNotNull(detail);
    assertTrue("the reader needs to know the alert failed: " + detail,
        detail.toLowerCase().contains("alert"));
    // GET /{id}/drift is readable by any project viewer, so the mailer's own words,
    // which carry host and credential detail, stay in the Drillbit log.
    assertFalse("the SMTP message must not reach the series: " + detail,
        detail.contains("smtp.corp.internal") || detail.contains("hunter2")
            || detail.contains("svc-drill"));
  }

  // ------------------------------------------------ scoring target resolution

  @Test
  public void scoringSqlFollowsAWorkflowToItsSavedQuery() {
    Workflow wf = new Workflow();
    wf.id = UUID.randomUUID().toString();
    wf.savedQueryId = savedQueryId;
    stores().workflows().put(wf.id, wf);

    ModelRegistration m = register(null);
    m.scoringTarget = wf.id;
    m.scoringTargetType = "workflow";

    assertEquals(SCORING_SQL, stores().scoringSql(m).sql);
    assertEquals("alice", stores().scoringSql(m).owner);
  }

  @Test
  public void scoringSqlIgnoresAMissingOrDeletedTarget() {
    ModelRegistration m = register(null);
    m.scoringTarget = UUID.randomUUID().toString();
    assertNull(stores().scoringSql(m));

    String deleted = UUID.randomUUID().toString();
    stores().savedQueries().put(deleted, new SavedQueryResources.SavedQuery(
        deleted, "gone", null, "SELECT 1", null, "alice", 1L, 1L, null, false, 99L));
    m.scoringTarget = deleted;
    assertNull("a trashed saved query is not a scoring target", stores().scoringSql(m));

    m.scoringTargetType = "workflow";
    m.scoringTarget = UUID.randomUUID().toString();
    assertNull(stores().scoringSql(m));
  }

  // ---------------------------------------------------------------- fakes

  private static final class FakeQueries implements DriftMonitor.QueryRunner {
    private final Map<String, List<Map<String, Object>>> results =
        Collections.synchronizedMap(new HashMap<>());
    private final List<String> users = Collections.synchronizedList(new ArrayList<>());
    private final List<String> sqls = Collections.synchronizedList(new ArrayList<>());
    /** When set, the next call in parks here; {@link #holdHit} says it got that far. */
    private volatile CountDownLatch holdOn;
    private volatile CountDownLatch holdHit;

    /** True once at least {@code calls} queries have been run, or false on timeout. */
    boolean awaitCalls(int calls, long timeoutMillis) throws InterruptedException {
      long deadline = System.currentTimeMillis() + timeoutMillis;
      while (System.currentTimeMillis() < deadline) {
        if (users.size() >= calls) {
          return true;
        }
        Thread.sleep(25);
      }
      return users.size() >= calls;
    }

    @Override
    public List<Map<String, Object>> run(String sql, String userName) throws Exception {
      CountDownLatch hold = holdOn;
      if (hold != null) {
        holdOn = null;
        users.add(userName);
        sqls.add(sql);
        holdHit.countDown();
        hold.await();
        return results.get(sql);
      }
      users.add(userName);
      sqls.add(sql);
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
    private int attempts;
    /** How many of the next sends throw, standing in for unconfigured SMTP. */
    private int failures;
    private String failureMessage = "SMTP is not configured";

    @Override
    public void send(List<String> to, String subject, String body) {
      attempts++;
      if (failures > 0) {
        failures--;
        throw new IllegalStateException(failureMessage);
      }
      sent.add(new Mail(to, subject, body));
    }
  }
}
