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

import java.util.List;
import java.util.Map;

/**
 * The distribution of a model's input features at a point in time, held as bucket
 * counts rather than rows: a baseline is stored alongside its registration in a
 * persistent store whose values must stay well under 1&nbsp;MB.
 *
 * <p>This is a plain Jackson holder. Nothing here computes a profile; the statistics
 * that fill one live with the drift computation.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public class Baseline {

  /** One profile per input feature, keyed by column name. */
  @JsonProperty
  public Map<String, FeatureProfile> features;

  /** How many rows the profile was built from. */
  @JsonProperty
  public long rowCount;

  /** When the profile was captured, epoch millis. */
  @JsonProperty
  public long capturedAt;

  public Baseline() {
  }

  @JsonCreator
  public Baseline(
      @JsonProperty("features") Map<String, FeatureProfile> features,
      @JsonProperty("rowCount") long rowCount,
      @JsonProperty("capturedAt") long capturedAt) {
    this.features = features;
    this.rowCount = rowCount;
    this.capturedAt = capturedAt;
  }

  /**
   * One feature's distribution. A numeric feature carries {@code edges} and
   * {@code counts} (a histogram: {@code counts.size() == edges.size() - 1}); a
   * categorical one carries {@code categories}. Exactly one of the two forms is
   * non-null.
   */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class FeatureProfile {

    /** Histogram bucket boundaries for a numeric feature, ascending. */
    @JsonProperty
    public List<Double> edges;

    /** Row count per numeric bucket; one shorter than {@link #edges}. */
    @JsonProperty
    public List<Long> counts;

    /** Row count per distinct value for a categorical feature. */
    @JsonProperty
    public Map<String, Long> categories;

    public FeatureProfile() {
    }

    @JsonCreator
    public FeatureProfile(
        @JsonProperty("edges") List<Double> edges,
        @JsonProperty("counts") List<Long> counts,
        @JsonProperty("categories") Map<String, Long> categories) {
      this.edges = edges;
      this.counts = counts;
      this.categories = categories;
    }

    /** True when this profile is a numeric histogram rather than a category tally. */
    public boolean isNumeric() {
      return edges != null && counts != null;
    }
  }
}
