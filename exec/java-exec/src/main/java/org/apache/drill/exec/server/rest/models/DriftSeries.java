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

import java.util.ArrayList;
import java.util.List;

/**
 * One model's drift history: a point per check, oldest first, so the UI can draw PSI
 * over time without replaying the checks.
 *
 * <p>The series lives in a persistent store whose values must stay under 1&nbsp;MB,
 * and a model checked on a schedule produces points forever, so it is capped at
 * {@link #MAX_POINTS} and the oldest points are dropped as newer ones arrive.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public class DriftSeries {

  /**
   * How many points a series keeps. At roughly 70 bytes of JSON per point this is
   * some tens of kilobytes, comfortably inside the store's value limit, and at one
   * check a day it is well over a year of history.
   */
  public static final int MAX_POINTS = 500;

  /**
   * The state recorded for the marker point a re-baseline leaves behind. It is not a
   * {@link ModelRegistration.HealthState}: nothing was measured, the yardstick moved,
   * and a reader needs to see that the points before it are against another baseline.
   */
  public static final String REBASELINED = "re-baselined";

  /**
   * The state recorded when a check could not measure anything and the registration had
   * no state to carry forward, so that a point always says what it recorded rather than
   * leaving a reader to interpret a null.
   */
  public static final String NOT_MEASURED = "not-measured";

  @JsonProperty
  public String modelId;

  /** Oldest first. Never null once constructed. */
  @JsonProperty
  public List<Point> points;

  public DriftSeries() {
    this.points = new ArrayList<>();
  }

  public DriftSeries(String modelId) {
    this.modelId = modelId;
    this.points = new ArrayList<>();
  }

  @JsonCreator
  public DriftSeries(
      @JsonProperty("modelId") String modelId,
      @JsonProperty("points") List<Point> points) {
    this.modelId = modelId;
    this.points = points == null ? new ArrayList<>() : new ArrayList<>(points);
  }

  /** Appends a point, dropping the oldest ones once the cap is reached. */
  public void append(Point point) {
    if (points == null) {
      points = new ArrayList<>();
    }
    points.add(point);
    while (points.size() > MAX_POINTS) {
      points.remove(0);
    }
  }

  /** One check's outcome. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Point {

    /** When the check ran, epoch millis. */
    @JsonProperty
    public long at;

    /**
     * The PSI measured, or null when nothing was: a learned baseline, a re-baseline
     * marker, an empty result, or a schema change that left no comparable feature. A
     * zero here would plot as perfect stability at the moment monitoring broke.
     */
    @JsonProperty
    public Double psi;

    /** A {@link ModelRegistration.HealthState} constant, or {@link #REBASELINED}. */
    @JsonProperty
    public String state;

    /** Why, when the state needs words: the columns behind a {@code schema-changed}. */
    @JsonProperty
    public String detail;

    public Point() {
    }

    @JsonCreator
    public Point(
        @JsonProperty("at") long at,
        @JsonProperty("psi") Double psi,
        @JsonProperty("state") String state,
        @JsonProperty("detail") String detail) {
      this.at = at;
      this.psi = psi;
      this.state = state;
      this.detail = detail;
    }
  }
}
