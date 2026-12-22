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
import java.util.concurrent.ConcurrentHashMap;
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
   * Claims one model's slot for this Drillbit, returning false when another has it.
   * The sweep needs it because the model stores are last-write-wins: two Drillbits that
   * both found a model due would each read, append to and write back the same series,
   * so one of the two points is lost, not merely duplicated.
   */
  public interface SlotClaim {
    boolean claim(String slotKey);
  }

  /** Claims nothing, for a caller that is not sweeping on a schedule. */
  private static final SlotClaim UNCLAIMED = slotKey -> true;

  /**
   * Whether a model's file still resolves. A model whose file has gone cannot score at
   * all, and a check is where that is noticed and written down: the project health badge
   * and the diagnosis endpoint both read the stored state, and neither can afford a file
   * system probe per model per request.
   */
  public interface FileCheck {
    boolean exists(String modelPath, String userName);
  }

  /** Assumes every model file is there, for a caller with no storage to ask. */
  private static final FileCheck ALL_PRESENT = (modelPath, userName) -> true;

  /**
   * A refusal whose own message may be recorded in the drift series. A failed check's
   * detail is generic by default, because any project reader can fetch the series while
   * an exception message can carry SQL, paths and other users' names.
   *
   * <p>The scoring-target ownership collision is the exception. It is the most likely
   * misconfiguration on the Models tab, the generic wording gives a reader nothing to
   * act on, and the message leaks only a username that the saved query's own
   * {@code owner} field already shows every project reader. Nothing else throws this.
   */
  public static class ReportableRefusal extends IllegalStateException {
    public ReportableRefusal(String message) {
      super(message);
    }
  }

  /**
   * One lock per model id. A monitor is built per request, so an instance field could not
   * serialise anything and these have to be static. They are deliberately not striped
   * over a fixed array: a check holds its lock for as long as its query runs, up to
   * {@link #PROFILE_TIMEOUT_SECONDS}, and a hash collision would park an unrelated
   * caller's request thread for that whole time.
   *
   * <p>Entries are keyed by model id and never removed, including when the registration
   * is deleted, so this is one entry per model id checked since the Drillbit started
   * rather than one per model registered now: registering, checking and unregistering in
   * a loop grows it without bound. The entries are a bare object and a short string each,
   * so it is a slow leak rather than a way to exhaust anything, and tying eviction to a
   * registration's lifetime would mean removing a lock a check may still be holding.
   */
  private static final Map<String, Object> LOCKS = new ConcurrentHashMap<>();

  private static Object lockFor(String modelId) {
    return LOCKS.computeIfAbsent(modelId == null ? "" : modelId, k -> new Object());
  }

  private final ModelStores stores;
  private final QueryRunner queries;
  private final Mailer mailer;
  private final SlotClaim claim;
  private final FileCheck files;

  public DriftMonitor(ModelStores stores, QueryRunner queries, Mailer mailer) {
    this(stores, queries, mailer, UNCLAIMED, ALL_PRESENT);
  }

  public DriftMonitor(ModelStores stores, QueryRunner queries, Mailer mailer, SlotClaim claim) {
    this(stores, queries, mailer, claim, ALL_PRESENT);
  }

  public DriftMonitor(ModelStores stores, QueryRunner queries, Mailer mailer, SlotClaim claim,
      FileCheck files) {
    this.stores = stores;
    this.queries = queries;
    this.mailer = mailer;
    this.claim = claim;
    this.files = files;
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
    }, (to, subject, body) -> requireRunner().sendMail(to, subject, body),
        slotKey -> requireRunner().claimSlot(slotKey),
        // As the model's own monitoring user, like its queries: with impersonation on,
        // nothing here may reach a file that user could not reach themselves.
        (modelPath, userName) -> ModelResources.modelFileExists(
            stores.workManager().getContext().getStorage(), stores.workManager(),
            userName, modelPath));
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
    // Before anything is read or run: a model is monitored as registeredBy, and once
    // that user is out of the project nothing may go on executing the scoring target's
    // SQL as them and handing the profile to the members who are left. The workflow
    // runner takes a workflow out of service the same way. This is first so a revoked
    // user's identity is not even used to probe the model file.
    if (!stores.stillAMember(current.projectId, current.registeredBy)) {
      long now = System.currentTimeMillis();
      current.lastCheckedAt = now;
      current.driftPsi = null;
      current.driftByFeature = null;
      return finish(current, ModelRegistration.HealthState.OWNER_LOST_ACCESS, null,
          "Monitoring is stopped because " + runAs(current)
              + " is no longer a member of this project; re-baseline the model yourself"
              + " to monitor it as you", now);
    }
    if (isBlank(current.scoringTarget)) {
      current.healthState = ModelRegistration.HealthState.NOT_MONITORED;
      current.lastCheckedAt = System.currentTimeMillis();
      stores.models().put(current.id, current);
      return current;
    }
    String runAs = runAs(current);
    // A model whose file has gone cannot score, which outranks anything its inputs
    // could say, and it is cheaper to establish than a profiling query. Writing it down
    // here is what makes it reach the health badge: that endpoint runs for every project
    // on the Projects page and reads the store rather than probing a file per model.
    if (!files.exists(current.modelPath, runAs)) {
      long goneAt = System.currentTimeMillis();
      current.lastCheckedAt = goneAt;
      // As with an empty result: lastCheckedAt has moved, so the previous check's PSI
      // beside it would read as a measurement that never happened.
      current.driftPsi = null;
      current.driftByFeature = null;
      return finish(current, ModelRegistration.HealthState.FILE_MISSING, null,
          "The model file " + current.modelPath + " no longer resolves, so it cannot score",
          goneAt);
    }

    ModelStores.ScoringQuery target = stores.scoringSql(current);
    if (target == null) {
      throw new IllegalStateException(
          "The scoring target " + current.scoringTarget + " does not resolve to a query");
    }
    if (!runAs.equals(target.owner)) {
      // Whoever can edit that query could otherwise have SQL of their choosing executed
      // with this model's access. The same guard the workflow runner applies to a
      // scheduled saved query. Reportable, so an unattended sweep can put the reason in
      // the series point rather than leaving the collision visible only to an editor who
      // clicks "Check drift now".
      throw new ReportableRefusal("The scoring target is owned by " + target.owner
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
      //
      // The numbers do not stand, though: lastCheckedAt has moved, and leaving the
      // previous check's PSI beside it would read as a measurement that never happened.
      current.driftPsi = null;
      current.driftByFeature = null;
      stores.models().put(current.id, current);
      // The point records this check, not the model: nothing was measured, so it says so
      // and the model's own state is left standing. Filing it under the carried-forward
      // state would make a reader, or the failure diagnosis, read "no rows" as the
      // account of a schema change or a missing file it is not.
      appendPoint(current.id, new DriftSeries.Point(now, null, DriftSeries.NOT_MEASURED,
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
   * it is not out of service, and its last check has aged out of the interval.
   */
  static boolean isDue(ModelRegistration model, long now) {
    if (model == null || isBlank(model.scoringTarget)) {
      return false;
    }
    if (ModelRegistration.HealthState.NOT_MONITORED.equals(model.healthState)
        || ModelRegistration.HealthState.OWNER_LOST_ACCESS.equals(model.healthState)) {
      // Out of service, either by choice or because its user left the project. Retrying
      // every interval would append a point per interval and say nothing new.
      return false;
    }
    return model.lastCheckedAt == null
        || now - model.lastCheckedAt >= CHECK_INTERVAL_MILLIS;
  }

  /**
   * How many models one sweep will check. Every registration is due at once on the first
   * sweep after an upgrade, and each one runs a query, so the work per sweep is capped
   * and the rest are picked up by later sweeps rather than in one unbounded burst.
   */
  public static final int MAX_MODELS_PER_SWEEP = 20;

  /** The slot a model's check at {@code now} belongs to; one per interval per model. */
  static String slotKey(ModelRegistration model, long now) {
    return model.id + "_" + now / CHECK_INTERVAL_MILLIS;
  }

  /**
   * Checks the models that have aged out of {@link #CHECK_INTERVAL_MILLIS}, so a
   * registration monitors itself with no setup.
   *
   * <p>At most {@link #MAX_MODELS_PER_SWEEP} per call, and only models whose slot this
   * Drillbit could claim, so two Drillbits sweeping at once do not both write the same
   * series. A claim that was refused does not spend budget: another bit is doing that
   * model, and this one moves on to the next. A claim that could not be taken at all,
   * because the claim store is down, is treated the same way and leaves the model
   * untouched. One model's failure never stops another: a model whose query is broken or
   * whose target was taken away logs and is skipped.
   *
   * @return how many models were checked
   */
  public int checkDue(long now) {
    List<ModelRegistration> due = new ArrayList<>();
    Iterator<Map.Entry<String, ModelRegistration>> it = stores.models().getAll();
    while (it.hasNext()) {
      ModelRegistration model = it.next().getValue();
      // Trashing a project is reversible and has to stay that way: its models keep the
      // state they had until it is restored. The sweep is the only path that reaches
      // them meanwhile, so the exclusion belongs here rather than in the membership
      // test, which cannot tell "leave this alone" from "stop monitoring it".
      if (isDue(model, now) && !stores.projectTrashed(model.projectId)) {
        due.add(model);
      }
    }
    // Stalest first, never checked before anything else. The store hands these back in
    // its own order, and a registry that is chronically over budget would otherwise never
    // reach the models that sort late: they would starve rather than run behind.
    due.sort((a, b) -> {
      long left = a.lastCheckedAt == null ? Long.MIN_VALUE : a.lastCheckedAt;
      long right = b.lastCheckedAt == null ? Long.MIN_VALUE : b.lastCheckedAt;
      return Long.compare(left, right);
    });

    int attempted = 0;
    int checked = 0;
    for (int i = 0; i < due.size(); i++) {
      // The budget counts attempts, not successes. A check that fails is the expensive
      // one — an unreachable source times out at PROFILE_TIMEOUT_SECONDS — so spending
      // the budget only on what succeeded would leave a sweep of failing models
      // unbounded, which is exactly the first sweep after an upgrade.
      if (attempted >= MAX_MODELS_PER_SWEEP) {
        logger.info("Drift sweep stopped after {} attempts ({} checked); {} still due",
            attempted, checked, due.size() - i);
        break;
      }
      ModelRegistration model = due.get(i);
      // The claim is taken outside the try, because a claim store that is down is not a
      // verdict on any model: it would otherwise land every due model in the catch below,
      // spend no budget doing it, and replace each model's measured history with
      // identical failure points every 60 seconds for as long as the outage lasts. A
      // claim that could not be taken is treated exactly as a refused one.
      boolean claimed;
      try {
        claimed = claim.claim(slotKey(model, now));
      } catch (Exception e) {
        logger.warn("Could not claim the drift slot for model {}; skipping it this sweep: {}",
            model.id, e.getMessage());
        continue;
      }
      if (!claimed) {
        // Another Drillbit has this one. It costs nothing here, so it costs no budget.
        continue;
      }
      attempted++;
      try {
        check(model);
        checked++;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return checked;
      } catch (ReportableRefusal e) {
        logger.warn("Scheduled drift check refused for model {}: {}", model.id, e.getMessage());
        recordFailedCheck(model, now, e.getMessage());
      } catch (Exception e) {
        logger.warn("Scheduled drift check failed for model {}", model.id, e);
        recordFailedCheck(model, now, null);
      }
    }
    return checked;
  }

  /**
   * Leaves a point saying the check could not be made. Without it a model whose scoring
   * target was deleted is indistinguishable from one that is merely overdue, forever:
   * no point, no state change, no {@code lastCheckedAt}, and one warn on whichever
   * Drillbit happened to win the slot. A model Drill cannot check is precisely the case
   * this feature exists to report.
   *
   * <p>The registration itself is left alone, so the model stays due and goes on
   * reporting what monitoring last actually measured. The reason is generic for the same
   * reason the mail failure is: the series is readable by any project viewer, while an
   * exception message can carry SQL, paths and other users' names. {@code reason} is the
   * one exception, carried by a {@link ReportableRefusal} whose wording is safe to show.
   */
  private void recordFailedCheck(ModelRegistration model, long now, String reason) {
    try {
      synchronized (lockFor(model.id)) {
        appendPoint(model.id, new DriftSeries.Point(now, null, DriftSeries.NOT_MEASURED,
            isBlank(reason) ? "The check could not be completed; see the Drillbit log"
                : reason));
      }
    } catch (Exception e) {
      logger.warn("Could not record the failed drift check for model {}", model.id, e);
    }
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
    appendPoint(stores, modelId, point);
  }

  private static void appendPoint(ModelStores stores, String modelId, DriftSeries.Point point) {
    DriftSeries series = stores.driftSeries().get(modelId);
    if (series == null) {
      series = new DriftSeries(modelId);
    }
    series.append(point);
    stores.driftSeries().put(modelId, series);
  }

  /**
   * Marks the series where a baseline was retired without a new one being captured, the
   * same marker a re-baseline leaves. Editing the training query or the scoring target
   * retires the baseline, and the points before that were measured against it: without
   * the marker the chart runs measurements taken against two different references
   * together and nothing says where the yardstick moved.
   *
   * <p>Nothing was measured, so the point carries no PSI. It takes the same per-model
   * lock a check does, so it cannot lose a point to one running at the same time.
   */
  public static void markBaselineRetired(ModelStores stores, String modelId, String reason) {
    synchronized (lockFor(modelId)) {
      appendPoint(stores, modelId, new DriftSeries.Point(System.currentTimeMillis(), null,
          DriftSeries.REBASELINED, reason));
    }
  }

  /**
   * Mails the registering user. A model that drifted has drifted whether or not the mail
   * got out, so a failure does not fail the check.
   *
   * @return null when it was sent, otherwise a reason the caller may record in the
   *     series. The reason is deliberately generic: any project reader can fetch the
   *     series, and a mailer's own message can name the SMTP host and the account it
   *     authenticated with. The exception itself goes to the Drillbit log only.
   */
  private String notifyDrifting(ModelRegistration model, String previous, Double psi) {
    if (isBlank(model.registeredBy)) {
      return "the registration names nobody to notify";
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
      logger.warn("Could not mail the drift alert for model {}", model.id, e);
      return "the mail server rejected it; see the Drillbit log";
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
