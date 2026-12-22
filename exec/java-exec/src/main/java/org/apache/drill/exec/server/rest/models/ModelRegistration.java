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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A PMML model registered against a project, together with what Drill knows about
 * its input distribution. The registration names the model file and, optionally, the
 * query that trained it and the saved query or workflow that scores with it; drift is
 * measured between the training distribution and what the scoring target now reads.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public class ModelRegistration {

  /** The health states a registration may report. */
  public static final class HealthState {
    /** Inputs match the baseline. */
    public static final String STABLE = "stable";
    /** Drift past the degraded threshold but below the drifting one. */
    public static final String DEGRADED = "degraded";
    /** Drift past the drifting threshold. */
    public static final String DRIFTING = "drifting";
    /** No training query, so the first scoring run supplies the baseline. */
    public static final String LEARNED_BASELINE = "learned-baseline";
    /** No scoring target, so there is nothing to compare against. */
    public static final String NOT_MONITORED = "not-monitored";
    /** The scoring target no longer produces the baseline's columns. */
    public static final String SCHEMA_CHANGED = "schema-changed";
    /** The model file does not resolve. A drift check stores it; a read overlays it. */
    public static final String FILE_MISSING = "file-missing";
    /**
     * The user this model is monitored as is no longer a member of its project, so
     * monitoring is out of service. The analogue of a workflow's
     * {@code owner_lost_access}: nothing may go on executing a scoring target's SQL as
     * a user whose access was revoked. A re-baseline by a member takes it over.
     */
    public static final String OWNER_LOST_ACCESS = "owner-lost-access";

    private HealthState() {
    }
  }

  @JsonProperty
  public String id;

  @JsonProperty
  public String projectId;

  @JsonProperty
  public String name;

  /** The model file, as {@code plugin.workspace.`path`}. */
  @JsonProperty
  public String modelPath;

  /** SQL the model was trained on; its result supplies the baseline. */
  @JsonProperty
  public String trainingQuery;

  /** The saved query or workflow whose inputs are watched. */
  @JsonProperty
  public String scoringTarget;

  /** Either {@code "savedQuery"} or {@code "workflow"}. */
  @JsonProperty
  public String scoringTargetType;

  /**
   * Who registered the model, and also the user its monitoring queries run as: a drift
   * check executes the scoring target's SQL with this identity, and the drift alert is
   * mailed here. So changing what a registration reads reassigns this field to whoever
   * made the change (see {@code ModelResources.updateModel}), and a re-baseline from a
   * caller-supplied query reassigns it to that caller. Nothing may execute SQL as a user
   * who did not choose it.
   */
  @JsonProperty
  public String registeredBy;

  @JsonProperty
  public long registeredAt;

  /** One of the {@link HealthState} constants. */
  @JsonProperty
  public String healthState;

  /**
   * The last computed population stability index: the largest of
   * {@link #driftByFeature}, since one input that moved is enough to invalidate a model
   * and an average over a wide result set would bury it. Null before the first check, and
   * null when a check could score no feature at all.
   */
  @JsonProperty
  public Double driftPsi;

  /**
   * The latest check's PSI per input feature, or null when nothing was scored. "Which
   * feature moved" is the first thing anyone asks and {@link #driftPsi} cannot answer it.
   * Only the latest check's map is kept: the drift series carries the aggregate over
   * time, and a map per series point would not fit the store's value limit.
   */
  @JsonProperty
  public Map<String, Double> driftByFeature;

  @JsonProperty
  public Long lastCheckedAt;

  /** PSI above which the model reports {@code degraded}. */
  @JsonProperty
  public Double thresholdDegraded;

  /** PSI above which the model reports {@code drifting}. */
  @JsonProperty
  public Double thresholdDrifting;

  /**
   * The state the last drift alert was successfully sent for, which is what decides
   * whether the next crossing into {@code drifting} mails. It is deliberately not
   * {@link #healthState}: SMTP that is not configured, or a {@code registeredBy} that is
   * a Drill username rather than an address, makes the send throw, and deciding from the
   * health state would latch the alert off and lose it permanently.
   */
  @JsonProperty
  public String alertedState;

  @JsonProperty
  public Baseline baseline;

  public ModelRegistration() {
  }

  @JsonCreator
  public ModelRegistration(
      @JsonProperty("id") String id,
      @JsonProperty("projectId") String projectId,
      @JsonProperty("name") String name,
      @JsonProperty("modelPath") String modelPath,
      @JsonProperty("trainingQuery") String trainingQuery,
      @JsonProperty("scoringTarget") String scoringTarget,
      @JsonProperty("scoringTargetType") String scoringTargetType,
      @JsonProperty("registeredBy") String registeredBy,
      @JsonProperty("registeredAt") long registeredAt,
      @JsonProperty("healthState") String healthState,
      @JsonProperty("driftPsi") Double driftPsi,
      @JsonProperty("driftByFeature") Map<String, Double> driftByFeature,
      @JsonProperty("lastCheckedAt") Long lastCheckedAt,
      @JsonProperty("thresholdDegraded") Double thresholdDegraded,
      @JsonProperty("thresholdDrifting") Double thresholdDrifting,
      @JsonProperty("alertedState") String alertedState,
      @JsonProperty("baseline") Baseline baseline) {
    this.id = id;
    this.projectId = projectId;
    this.name = name;
    this.modelPath = modelPath;
    this.trainingQuery = trainingQuery;
    this.scoringTarget = scoringTarget;
    this.scoringTargetType = scoringTargetType;
    this.registeredBy = registeredBy;
    this.registeredAt = registeredAt;
    this.healthState = healthState;
    this.driftPsi = driftPsi;
    this.driftByFeature = driftByFeature;
    this.lastCheckedAt = lastCheckedAt;
    this.thresholdDegraded = thresholdDegraded;
    this.thresholdDrifting = thresholdDrifting;
    this.alertedState = alertedState;
    this.baseline = baseline;
  }

  /** A field-for-field copy, so a read-time view never mutates the stored record. */
  public ModelRegistration copy() {
    return new ModelRegistration(id, projectId, name, modelPath, trainingQuery, scoringTarget,
        scoringTargetType, registeredBy, registeredAt, healthState, driftPsi,
        driftByFeature == null ? null : new LinkedHashMap<>(driftByFeature),
        lastCheckedAt, thresholdDegraded, thresholdDrifting, alertedState, baseline);
  }
}
