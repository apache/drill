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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
    ModelRegistration current = stored(model);
    if (isBlank(current.scoringTarget)) {
      current.healthState = ModelRegistration.HealthState.NOT_MONITORED;
      current.lastCheckedAt = System.currentTimeMillis();
      stores.models().put(current.id, current);
      return current;
    }
    String sql = stores.scoringSql(current);
    if (sql == null) {
      throw new IllegalStateException(
          "The scoring target " + current.scoringTarget + " does not resolve to a query");
    }

    // The baseline has to exist before the current rows are profiled: profileAgainst
    // needs it to supply the buckets.
    if (current.baseline == null && !isBlank(current.trainingQuery)) {
      current.baseline = capture(profileRows(current.trainingQuery, current));
    }

    List<Map<String, Object>> rows = profileRows(sql, current);
    long now = System.currentTimeMillis();
    current.lastCheckedAt = now;

    if (current.baseline == null) {
      // Nothing to compare against and no training query: this run teaches the baseline.
      current.baseline = capture(rows);
      current.driftPsi = null;
      return finish(current, ModelRegistration.HealthState.LEARNED_BASELINE, 0.0, null, now);
    }

    // Always profileAgainst, never captureBaseline: edges derived from the current rows
    // would re-bin a fully shifted distribution onto its own range and score near zero.
    Baseline profile = DriftStats.profileAgainst(rows, current.baseline);
    List<String> missing = DriftStats.missingFeatures(current.baseline, profile);
    Map<String, Double> byFeature = DriftStats.psiByFeature(current.baseline, profile);
    double psi = 0;
    for (double value : byFeature.values()) {
      // The worst feature decides: one input that moved is enough to invalidate a model,
      // and averaging over a wide result set would bury it.
      psi = Math.max(psi, value);
    }
    current.driftPsi = psi;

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

  /**
   * Replaces the model's baseline from {@code query} (the stored training query when
   * {@code query} is null), records {@code actor} as who did it, and leaves a marker in
   * the series so the points before it are not read against the new baseline.
   */
  public ModelRegistration rebaseline(ModelRegistration model, String query, String actor)
      throws Exception {
    ModelRegistration current = stored(model);
    String sql = isBlank(query) ? current.trainingQuery : query;
    if (isBlank(sql)) {
      throw new IllegalStateException(
          "No query to re-baseline from: pass one, or give the model a training query");
    }
    current.baseline = capture(profileRows(sql, current));
    current.driftPsi = null;
    current.healthState = ModelRegistration.HealthState.STABLE;
    long now = System.currentTimeMillis();
    current.lastCheckedAt = now;
    if (!isBlank(actor)) {
      current.registeredBy = actor;
    }
    stores.models().put(current.id, current);
    appendPoint(current.id, new DriftSeries.Point(now, 0.0, DriftSeries.REBASELINED,
        "Baseline recaptured" + (isBlank(actor) ? "" : " by " + actor)));
    return current;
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

  /** Runs a profiling query as the registering user. */
  private List<Map<String, Object>> profileRows(String sql, ModelRegistration model)
      throws Exception {
    String user = isBlank(model.registeredBy)
        ? DrillUserPrincipal.ANONYMOUS_USER : model.registeredBy;
    List<Map<String, Object>> rows = queries.run(strip(sql), user);
    if (rows == null || rows.isEmpty()) {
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
   * {@code drifting}. The transition is decided against the state already on the record,
   * so a model that stays drifted does not mail again.
   */
  private ModelRegistration finish(ModelRegistration model, String state, double psi,
      String detail, long now) {
    String previous = model.healthState;
    model.healthState = state;
    stores.models().put(model.id, model);
    appendPoint(model.id, new DriftSeries.Point(now, psi, state, detail));
    if (ModelRegistration.HealthState.DRIFTING.equals(state)
        && !ModelRegistration.HealthState.DRIFTING.equals(previous)) {
      notifyDrifting(model, previous, psi);
    }
    return model;
  }

  private void appendPoint(String modelId, DriftSeries.Point point) {
    DriftSeries series = stores.driftSeries().get(modelId);
    if (series == null) {
      series = new DriftSeries(modelId);
    }
    series.append(point);
    stores.driftSeries().put(modelId, series);
  }

  /** Best effort: a model that drifted has drifted whether or not the mail got out. */
  private void notifyDrifting(ModelRegistration model, String previous, double psi) {
    if (isBlank(model.registeredBy)) {
      return;
    }
    String subject = "Drill model " + model.name + " is drifting";
    String body = "The model \"" + model.name + "\" has crossed its drifting threshold.\n\n"
        + "Population stability index: " + String.format("%.4f", psi) + "\n"
        + "Previous state: " + (previous == null ? "unknown" : previous) + "\n"
        + "Model path: " + model.modelPath + "\n"
        + "Project: " + model.projectId + "\n\n"
        + "Its inputs no longer match the distribution it was trained on. Review the model "
        + "and re-train or re-baseline it.";
    try {
      mailer.send(List.of(model.registeredBy), subject, body);
    } catch (Exception e) {
      logger.warn("Could not mail the drift alert for model {}: {}", model.id, e.getMessage());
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
