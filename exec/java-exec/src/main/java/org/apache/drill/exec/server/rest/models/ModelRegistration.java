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
    /** The model file does not resolve; computed at read time, never stored. */
    public static final String FILE_MISSING = "file-missing";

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

  @JsonProperty
  public String registeredBy;

  @JsonProperty
  public long registeredAt;

  /** One of the {@link HealthState} constants. */
  @JsonProperty
  public String healthState;

  /** The last computed population stability index, or null before the first check. */
  @JsonProperty
  public Double driftPsi;

  @JsonProperty
  public Long lastCheckedAt;

  /** PSI above which the model reports {@code degraded}. */
  @JsonProperty
  public Double thresholdDegraded;

  /** PSI above which the model reports {@code drifting}. */
  @JsonProperty
  public Double thresholdDrifting;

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
      @JsonProperty("lastCheckedAt") Long lastCheckedAt,
      @JsonProperty("thresholdDegraded") Double thresholdDegraded,
      @JsonProperty("thresholdDrifting") Double thresholdDrifting,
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
    this.lastCheckedAt = lastCheckedAt;
    this.thresholdDegraded = thresholdDegraded;
    this.thresholdDrifting = thresholdDrifting;
    this.baseline = baseline;
  }

  /** A field-for-field copy, so a read-time view never mutates the stored record. */
  public ModelRegistration copy() {
    return new ModelRegistration(id, projectId, name, modelPath, trainingQuery, scoringTarget,
        scoringTargetType, registeredBy, registeredAt, healthState, driftPsi, lastCheckedAt,
        thresholdDegraded, thresholdDrifting, baseline);
  }
}
