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

import org.apache.drill.exec.server.rest.RestQueryRunner;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.server.rest.workflow.WorkflowRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Runs a registered model's scoring query, profiles what it reads, and compares that
 * against the model's baseline: the join between the registration record and the drift
 * arithmetic.
 *
 * <p>A check updates {@code driftPsi}, {@code healthState} and {@code lastCheckedAt} on
 * the stored registration, appends a point to the model's {@link DriftSeries}, and mails
 * the registering user once when the model crosses into {@code drifting} from any other
 * state. Query execution and mail are injected so the decision logic can be exercised
 * without a Drill query or an SMTP server; {@link #forServer(ModelStores)} wires the
 * server-side implementations.
 */
public class DriftMonitor {
  private static final Logger logger = LoggerFactory.getLogger(DriftMonitor.class);

  /**
   * How many columns a captured baseline keeps. {@code MAX_CATEGORIES} bounds one
   * feature, but nothing bounds the feature count, and a result set of hundreds of
   * columns would push a baseline past the store's 1&nbsp;MB value limit. Past the cap
   * the leading columns in the result's own order are kept and the rest are dropped,
   * since a SELECT list puts what the query is about first and a trailing column is the
   * likelier passenger.
   */
  public static final int MAX_FEATURES = 64;

  /** Rows read per profiling query. Enough to shape a distribution, bounded for cost. */
  public static final int PROFILE_ROWS = 10_000;

  /** Seconds a profiling query may take before it is cancelled. */
  public static final int PROFILE_TIMEOUT_SECONDS = 300;

  /** Runs one statement as a named user and hands back its rows. */
  public interface QueryRunner {
    List<Map<String, Object>> run(String sql, String userName) throws Exception;
  }

  /** Sends one plain-text mail. */
  public interface Mailer {
    void send(List<String> to, String subject, String body) throws Exception;
  }

  /**
   * One monitor per request means no instance field could serialise two checks of the
   * same model, so the locks are static and striped: a given model id always maps to the
   * same monitor, the set is bounded (no per-id entry to grow or evict), and two
   * unrelated models that collide only wait for each other.
   */
  private static final Object[] LOCKS = new Object[64];

  static {
    for (int i = 0; i < LOCKS.length; i++) {
      LOCKS[i] = new Object();
    }
  }

  private static Object lockFor(String modelId) {
    int hash = modelId == null ? 0 : modelId.hashCode();
    return LOCKS[(hash % LOCKS.length + LOCKS.length) % LOCKS.length];
  }

  private final ModelStores stores;
  private final QueryRunner queries;
  private final Mailer mailer;

  public DriftMonitor(ModelStores stores, QueryRunner queries, Mailer mailer) {
    this.stores = stores;
    this.queries = queries;
    this.mailer = mailer;
  }

  /**
   * The monitor as the server runs it: queries and mail both go through the
   * {@link WorkflowRunner}, so profiling uses the one server-side query path that
   * already honours impersonation and the one SMTP path an email action uses.
   */
  public static DriftMonitor forServer(ModelStores stores) {
    return new DriftMonitor(stores, (sql, userName) -> {
      WorkflowRunner runner = requireRunner();
      RestQueryRunner.QueryResult result =
          runner.runStatement(sql, PROFILE_ROWS, PROFILE_TIMEOUT_SECONDS, userName);
      return coerce(result == null ? null : result.rows);
    }, (to, subject, body) -> requireRunner().sendMail(to, subject, body));
  }

  private static WorkflowRunner requireRunner() {
    WorkflowRunner runner = WorkflowRunner.getInstance();
    if (runner == null) {
      throw new IllegalStateException(
          "The server-side query runner is not available; model monitoring cannot run");
    }
    return runner;
  }

  // ---------------------------------------------------------------- checking

  /**
   * Profiles the model's scoring target and records what it found. With no baseline yet
   * and no training query the profile becomes the baseline and the model reports
   * {@code learned-baseline}; with a training query the baseline is captured from it
   * first and the scoring profile is scored against it on the same call.
   *
   * @return the stored registration, updated
   */
  public ModelRegistration check(ModelRegistration model) throws Exception {
    // The whole read-decide-write sequence is one critical section: without it two
    // concurrent checks (the tick and a manual one) read the same series, each append
    // one point and the second write loses the first, and both can see the same
    // pre-alert state and mail twice.
    synchronized (lockFor(model == null ? null : model.id)) {
      return checkLocked(model);
    }
  }

  private ModelRegistration checkLocked(ModelRegistration model) throws Exception {
    ModelRegistration current = stored(model);
    if (isBlank(current.scoringTarget)) {
      current.healthState = ModelRegistration.HealthState.NOT_MONITORED;
      current.lastCheckedAt = System.currentTimeMillis();
      stores.models().put(current.id, current);
      return current;
    }
    ModelStores.ScoringQuery target = stores.scoringSql(current);
    if (target == null) {
      throw new IllegalStateException(
          "The scoring target " + current.scoringTarget + " does not resolve to a query");
    }
    String runAs = runAs(current);
    if (!runAs.equals(target.owner)) {
      // Whoever can edit that query could otherwise have SQL of their choosing executed
      // with this model's access. The same guard the workflow runner applies to a
      // scheduled saved query.
      throw new IllegalStateException("The scoring target is owned by " + target.owner
          + ", but this model is monitored as " + runAs
          + "; point it at a query that user owns, or re-baseline it yourself");
    }

    // The baseline has to exist before the current rows are profiled: profileAgainst
    // needs it to supply the buckets.
    if (current.baseline == null && !isBlank(current.trainingQuery)) {
      current.baseline = capture(requireRows(current.trainingQuery, runAs));
    }

    List<Map<String, Object>> rows = run(target.sql, runAs);
    long now = System.currentTimeMillis();
    current.lastCheckedAt = now;

    if (rows.isEmpty()) {
      // A scoring query can legitimately return nothing today. That is not a verdict on
      // the model, so the state it was in stands and the gap is recorded instead. Under
      // the unattended tick an exception here would have nowhere to land.
      stores.models().put(current.id, current);
      appendPoint(current.id, new DriftSeries.Point(now, null, current.healthState,
          "The scoring target returned no rows; nothing was profiled"));
      return current;
    }

    if (current.baseline == null) {
      // Nothing to compare against and no training query: this run teaches the baseline.
      current.baseline = capture(rows);
      current.driftPsi = null;
      current.driftByFeature = null;
      return finish(current, ModelRegistration.HealthState.LEARNED_BASELINE, null, null, now);
    }

    // Always profileAgainst, never captureBaseline: edges derived from the current rows
    // would re-bin a fully shifted distribution onto its own range and score near zero.
    Baseline profile = DriftStats.profileAgainst(rows, current.baseline);
    List<String> missing = DriftStats.missingFeatures(current.baseline, profile);
    Map<String, Double> byFeature = DriftStats.psiByFeature(current.baseline, profile);
    Double psi = null;
    for (double value : byFeature.values()) {
      psi = psi == null ? value : Math.max(psi, value);
    }
    current.driftPsi = psi;
    current.driftByFeature = byFeature.isEmpty() ? null : byFeature;

    if (!missing.isEmpty()) {
      return finish(current, ModelRegistration.HealthState.SCHEMA_CHANGED, psi,
          "The scoring target no longer supplies: " + String.join(", ", missing), now);
    }
    double degradedAt = current.thresholdDegraded != null
        ? current.thresholdDegraded : DriftStats.DEFAULT_DEGRADED_AT;
    double driftingAt = current.thresholdDrifting != null
        ? current.thresholdDrifting : DriftStats.DEFAULT_DRIFTING_AT;
    return finish(current, DriftStats.stateFor(psi, degradedAt, driftingAt), psi, null, now);
  }

  // ---------------------------------------------------------------- the unattended sweep

  /**
   * How long a model's last check may be before an unattended sweep checks it again.
   * Profiling runs a full query per model, so this is deliberately not hourly.
   */
  public static final long CHECK_INTERVAL_MILLIS = TimeUnit.HOURS.toMillis(6);

  /**
   * Whether an unattended sweep should check this model: it has somewhere to read from,
   * it is not explicitly unmonitored, and its last check has aged out of the interval.
   */
  static boolean isDue(ModelRegistration model, long now) {
    if (model == null || isBlank(model.scoringTarget)) {
      return false;
    }
    if (ModelRegistration.HealthState.NOT_MONITORED.equals(model.healthState)) {
      return false;
    }
    return model.lastCheckedAt == null
        || now - model.lastCheckedAt >= CHECK_INTERVAL_MILLIS;
  }

  /**
   * Checks every model that has aged out of {@link #CHECK_INTERVAL_MILLIS}, so a
   * registration monitors itself with no setup. One model's failure never stops another:
   * a model whose query is broken or whose target was taken away logs and is skipped.
   *
   * @return how many models were checked
   */
  public int checkDue(long now) {
    int checked = 0;
    List<ModelRegistration> due = new ArrayList<>();
    Iterator<Map.Entry<String, ModelRegistration>> it = stores.models().getAll();
    while (it.hasNext()) {
      ModelRegistration model = it.next().getValue();
      if (isDue(model, now)) {
        due.add(model);
      }
    }
    for (ModelRegistration model : due) {
      try {
        check(model);
        checked++;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return checked;
      } catch (Exception e) {
        logger.warn("Scheduled drift check failed for model {}: {}", model.id, e.getMessage());
      }
    }
    return checked;
  }

  /**
   * Replaces the model's baseline from {@code query} (the stored training query when
   * {@code query} is null), records {@code actor} as who did it, and leaves a marker in
   * the series so the points before it are not read against the new baseline.
   *
   * <p>The query runs as {@code actor} when there is one, never as the registration's
   * existing user: the SQL may have come from the caller's own HTTP body, and running it
   * as somebody else would execute and then hand back a profile of data the caller
   * cannot otherwise reach.
   */
  public ModelRegistration rebaseline(ModelRegistration model, String query, String actor)
      throws Exception {
    synchronized (lockFor(model == null ? null : model.id)) {
      ModelRegistration current = stored(model);
      String sql = isBlank(query) ? current.trainingQuery : query;
      if (isBlank(sql)) {
        throw new IllegalStateException(
            "No query to re-baseline from: pass one, or give the model a training query");
      }
      String runAs = isBlank(actor) ? runAs(current) : actor;
      current.baseline = capture(requireRows(sql, runAs));
      current.driftPsi = null;
      current.driftByFeature = null;
      current.healthState = ModelRegistration.HealthState.STABLE;
      current.alertedState = ModelRegistration.HealthState.STABLE;
      long now = System.currentTimeMillis();
      current.lastCheckedAt = now;
      if (!isBlank(actor)) {
        current.registeredBy = actor;
      }
      stores.models().put(current.id, current);
      appendPoint(current.id, new DriftSeries.Point(now, null, DriftSeries.REBASELINED,
          "Baseline recaptured" + (isBlank(actor) ? "" : " by " + actor)));
      return current;
    }
  }

  /** Re-baselines without changing who the registration belongs to. */
  public ModelRegistration rebaseline(ModelRegistration model, String query) throws Exception {
    return rebaseline(model, query, null);
  }

  // ---------------------------------------------------------------- internals

  /** The freshest copy of the record, so a check never writes over an edit it did not see. */
  private ModelRegistration stored(ModelRegistration model) {
    if (model == null || model.id == null) {
      throw new IllegalArgumentException("A stored model registration is required");
    }
    ModelRegistration found = stores.models().get(model.id);
    return found != null ? found.copy() : model.copy();
  }

  /** The user a model's own monitoring queries run as. */
  private static String runAs(ModelRegistration model) {
    return isBlank(model.registeredBy)
        ? DrillUserPrincipal.ANONYMOUS_USER : model.registeredBy;
  }

  private List<Map<String, Object>> run(String sql, String userName) throws Exception {
    List<Map<String, Object>> rows = queries.run(strip(sql), userName);
    return rows == null ? new ArrayList<>() : rows;
  }

  /** For a query whose rows are the only thing a baseline could be built from. */
  private List<Map<String, Object>> requireRows(String sql, String userName) throws Exception {
    List<Map<String, Object>> rows = run(sql, userName);
    if (rows.isEmpty()) {
      throw new IllegalStateException("The query returned no rows, so there is nothing to profile");
    }
    return rows;
  }

  /** Captures a baseline on the shipped bucket count, trimmed to the feature cap. */
  private static Baseline capture(List<Map<String, Object>> rows) {
    Baseline baseline = DriftStats.captureBaseline(rows, DriftStats.DEFAULT_BUCKETS);
    if (baseline.features == null || baseline.features.size() <= MAX_FEATURES) {
      return baseline;
    }
    Map<String, Baseline.FeatureProfile> kept = new LinkedHashMap<>();
    for (Map.Entry<String, Baseline.FeatureProfile> e : baseline.features.entrySet()) {
      if (kept.size() >= MAX_FEATURES) {
        break;
      }
      kept.put(e.getKey(), e.getValue());
    }
    logger.warn("Profiled {} columns; keeping the first {} in a model baseline",
        baseline.features.size(), MAX_FEATURES);
    baseline.features = kept;
    return baseline;
  }

  /**
   * Stores the new state, appends the series point, and mails on the way into
   * {@code drifting}.
   *
   * <p>The transition is decided from {@code alertedState} — the last state an alert
   * actually went out for — read from the stored record rather than from whatever the
   * caller passed in. So a model that stays drifted does not mail again, a model that
   * recovers and drifts again does, and a send that failed is retried on the next check
   * instead of being latched off forever.
   */
  private ModelRegistration finish(ModelRegistration model, String state, Double psi,
      String detail, long now) {
    String alerted = model.alertedState;
    model.healthState = state;
    String sendFailure = null;
    if (ModelRegistration.HealthState.DRIFTING.equals(state)) {
      if (!ModelRegistration.HealthState.DRIFTING.equals(alerted)) {
        sendFailure = notifyDrifting(model, alerted, psi);
        if (sendFailure == null) {
          model.alertedState = state;
        }
      }
    } else {
      // Anything other than drifting arms the alert again.
      model.alertedState = state;
    }
    stores.models().put(model.id, model);
    appendPoint(model.id, new DriftSeries.Point(now, psi, state,
        join(detail, sendFailure == null ? null : "Drift alert could not be sent: " + sendFailure)));
    return model;
  }

  private static String join(String first, String second) {
    if (first == null) {
      return second;
    }
    return second == null ? first : first + ". " + second;
  }

  private void appendPoint(String modelId, DriftSeries.Point point) {
    DriftSeries series = stores.driftSeries().get(modelId);
    if (series == null) {
      series = new DriftSeries(modelId);
    }
    series.append(point);
    stores.driftSeries().put(modelId, series);
  }

  /**
   * Mails the registering user. A model that drifted has drifted whether or not the mail
   * got out, so a failure does not fail the check.
   *
   * @return null when it was sent, otherwise why it was not, for the caller to record
   */
  private String notifyDrifting(ModelRegistration model, String previous, Double psi) {
    if (isBlank(model.registeredBy)) {
      return "the registration has no user to notify";
    }
    String subject = "Drill model " + model.name + " is drifting";
    String body = "The model \"" + model.name + "\" has crossed its drifting threshold.\n\n"
        + "Population stability index: "
        + (psi == null ? "not measured" : String.format("%.4f", psi)) + "\n"
        + "Previous state: " + (previous == null ? "unknown" : previous) + "\n"
        + "Model path: " + model.modelPath + "\n"
        + "Project: " + model.projectId + "\n\n"
        + "Its inputs no longer match the distribution it was trained on. Review the model "
        + "and re-train or re-baseline it.";
    try {
      mailer.send(List.of(model.registeredBy), subject, body);
      return null;
    } catch (Exception e) {
      logger.warn("Could not mail the drift alert for model {}: {}", model.id, e.getMessage());
      String reason = e.getMessage();
      return isBlank(reason) ? e.getClass().getSimpleName() : reason;
    }
  }

  /**
   * Query results arrive as strings, so a numeric column would profile as a category
   * tally unless it is converted back. A column converts only when every value present
   * in it parses as a number, which keeps an identifier column of digits numeric and a
   * mixed column categorical; a value that is null or blank stays null, which is how
   * {@link DriftStats} already skips it.
   */
  static List<Map<String, Object>> coerce(List<Map<String, String>> rows) {
    if (rows == null || rows.isEmpty()) {
      return new ArrayList<>();
    }
    Map<String, Boolean> numeric = new LinkedHashMap<>();
    for (Map<String, String> row : rows) {
      for (Map.Entry<String, String> e : row.entrySet()) {
        if (isBlank(e.getValue())) {
          continue;
        }
        boolean parses = parse(e.getValue()) != null;
        numeric.merge(e.getKey(), parses, (a, b) -> a && b);
      }
    }
    List<Map<String, Object>> out = new ArrayList<>();
    for (Map<String, String> row : rows) {
      Map<String, Object> converted = new LinkedHashMap<>();
      for (Map.Entry<String, String> e : row.entrySet()) {
        if (isBlank(e.getValue())) {
          converted.put(e.getKey(), null);
        } else if (Boolean.TRUE.equals(numeric.get(e.getKey()))) {
          converted.put(e.getKey(), parse(e.getValue()));
        } else {
          converted.put(e.getKey(), e.getValue());
        }
      }
      out.add(converted);
    }
    return out;
  }

  private static Double parse(String value) {
    try {
      double d = Double.parseDouble(value.trim());
      return Double.isFinite(d) ? d : null;
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /** The runner takes one statement, so a trailing semicolon would be a syntax error. */
  private static String strip(String sql) {
    String trimmed = sql.trim();
    while (trimmed.endsWith(";")) {
      trimmed = trimmed.substring(0, trimmed.length() - 1).trim();
    }
    return trimmed;
  }

  private static boolean isBlank(String s) {
    return s == null || s.trim().isEmpty();
  }
}
