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

import org.apache.drill.exec.server.rest.models.Baseline.FeatureProfile;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pure computation for model drift monitoring: turns query result rows into
 * a {@link Baseline} of bucket counts, and scores one profile against another
 * with the Population Stability Index (PSI).
 */
public final class DriftStats {

  public static final int DEFAULT_BUCKETS = 10;

  /** Conventional PSI cutoff above which a model is degraded. */
  public static final double DEFAULT_DEGRADED_AT = 0.1;

  /** Conventional PSI cutoff above which a model is drifting. */
  public static final double DEFAULT_DRIFTING_AT = 0.25;

  /**
   * Most distinct values retained per categorical feature. The rest are folded
   * into {@link #OTHER_CATEGORY} so a high-cardinality column cannot push a
   * baseline past the persistent store's value size limit.
   */
  public static final int MAX_CATEGORIES = 50;

  public static final String OTHER_CATEGORY = "__other__";

  /** Proportions are floored here so an empty bucket yields a finite PSI. */
  private static final double FLOOR = 1e-6;

  private DriftStats() {
  }

  public static Baseline profile(List<Map<String, Object>> rows, int numericBuckets) {
    return profile(rows, numericBuckets, null);
  }

  /**
   * Profiles current rows using the bucket edges of a baseline, so the two
   * profiles are comparable bucket for bucket. Values outside the baseline
   * range land in the first or last bucket.
   */
  public static Baseline profile(List<Map<String, Object>> rows, Baseline reference) {
    return profile(rows, DEFAULT_BUCKETS, reference);
  }

  private static Baseline profile(List<Map<String, Object>> rows, int numericBuckets, Baseline reference) {
    if (rows == null || rows.isEmpty()) {
      throw new IllegalArgumentException("Cannot profile an empty result set");
    }
    if (numericBuckets < 1) {
      throw new IllegalArgumentException("numericBuckets must be at least 1");
    }
    Set<String> names = new LinkedHashSet<>();
    for (Map<String, Object> row : rows) {
      names.addAll(row.keySet());
    }
    Map<String, FeatureProfile> features = new LinkedHashMap<>();
    for (String name : names) {
      List<Object> values = new ArrayList<>();
      boolean allNumeric = true;
      for (Map<String, Object> row : rows) {
        Object v = row.get(name);
        if (v != null) {
          values.add(v);
          allNumeric &= v instanceof Number;
        }
      }
      if (values.isEmpty()) {
        continue;
      }
      FeatureProfile ref = reference == null || reference.features == null ? null : reference.features.get(name);
      if (allNumeric) {
        List<Double> edges = ref != null && ref.isNumeric() ? ref.edges : edgesFor(values, numericBuckets);
        features.put(name, numericProfile(values, edges));
      } else {
        features.put(name, categoricalProfile(values));
      }
    }
    return new Baseline(features, rows.size(), System.currentTimeMillis());
  }

  private static List<Double> edgesFor(List<Object> values, int buckets) {
    double min = Double.POSITIVE_INFINITY;
    double max = Double.NEGATIVE_INFINITY;
    for (Object v : values) {
      double d = ((Number) v).doubleValue();
      min = Math.min(min, d);
      max = Math.max(max, d);
    }
    List<Double> edges = new ArrayList<>();
    for (int i = 0; i <= buckets; i++) {
      edges.add(min + (max - min) * i / buckets);
    }
    return edges;
  }

  private static FeatureProfile numericProfile(List<Object> values, List<Double> edges) {
    int buckets = edges.size() - 1;
    long[] counts = new long[buckets];
    double min = edges.get(0);
    double max = edges.get(buckets);
    for (Object v : values) {
      double d = ((Number) v).doubleValue();
      int idx = max <= min ? 0 : (int) Math.floor((d - min) / (max - min) * buckets);
      counts[Math.max(0, Math.min(buckets - 1, idx))]++;
    }
    List<Long> list = new ArrayList<>();
    for (long c : counts) {
      list.add(c);
    }
    return new FeatureProfile(new ArrayList<>(edges), list, null);
  }

  private static FeatureProfile categoricalProfile(List<Object> values) {
    Map<String, Long> tally = new LinkedHashMap<>();
    for (Object v : values) {
      tally.merge(String.valueOf(v), 1L, Long::sum);
    }
    if (tally.size() > MAX_CATEGORIES) {
      List<Map.Entry<String, Long>> sorted = new ArrayList<>(tally.entrySet());
      sorted.sort((a, b) -> {
        int c = Long.compare(b.getValue(), a.getValue());
        return c != 0 ? c : a.getKey().compareTo(b.getKey());
      });
      Map<String, Long> kept = new LinkedHashMap<>();
      long other = 0;
      for (int i = 0; i < sorted.size(); i++) {
        if (i < MAX_CATEGORIES) {
          kept.put(sorted.get(i).getKey(), sorted.get(i).getValue());
        } else {
          other += sorted.get(i).getValue();
        }
      }
      kept.put(OTHER_CATEGORY, other);
      tally = kept;
    }
    return new FeatureProfile(null, null, tally);
  }

  public static double psi(FeatureProfile baseline, FeatureProfile current) {
    if (baseline.isNumeric() != current.isNumeric()) {
      throw new IllegalArgumentException("Cannot compare numeric and categorical profiles");
    }
    if (baseline.isNumeric()) {
      if (baseline.counts.size() != current.counts.size()) {
        throw new IllegalArgumentException("Numeric profiles have different bucket counts");
      }
      double[] b = new double[baseline.counts.size()];
      double[] c = new double[b.length];
      for (int i = 0; i < b.length; i++) {
        b[i] = baseline.counts.get(i);
        c[i] = current.counts.get(i);
      }
      return psi(b, c);
    }
    Set<String> keys = new LinkedHashSet<>(baseline.categories.keySet());
    keys.addAll(current.categories.keySet());
    double[] b = new double[keys.size()];
    double[] c = new double[b.length];
    int i = 0;
    for (String k : keys) {
      b[i] = baseline.categories.getOrDefault(k, 0L);
      c[i] = current.categories.getOrDefault(k, 0L);
      i++;
    }
    return psi(b, c);
  }

  private static double psi(double[] b, double[] c) {
    double bTotal = 0;
    double cTotal = 0;
    for (int i = 0; i < b.length; i++) {
      bTotal += b[i];
      cTotal += c[i];
    }
    double sum = 0;
    for (int i = 0; i < b.length; i++) {
      double bp = Math.max(bTotal == 0 ? 0 : b[i] / bTotal, FLOOR);
      double cp = Math.max(cTotal == 0 ? 0 : c[i] / cTotal, FLOOR);
      sum += (cp - bp) * Math.log(cp / bp);
    }
    return sum;
  }

  /** PSI for each baseline feature that also appears in the current profile. */
  public static Map<String, Double> psiByFeature(Baseline baseline, Baseline current) {
    Map<String, Double> out = new LinkedHashMap<>();
    for (Map.Entry<String, FeatureProfile> e : baseline.features.entrySet()) {
      FeatureProfile cur = current.features.get(e.getKey());
      if (cur != null) {
        out.put(e.getKey(), psi(e.getValue(), cur));
      }
    }
    return out;
  }

  /** Baseline features that have no counterpart in the current profile. */
  public static List<String> missingFeatures(Baseline baseline, Baseline current) {
    List<String> missing = new ArrayList<>();
    for (String name : baseline.features.keySet()) {
      if (!current.features.containsKey(name)) {
        missing.add(name);
      }
    }
    return missing;
  }

  public static String stateFor(double psi, double degradedAt, double driftingAt) {
    if (psi >= driftingAt) {
      return ModelRegistration.HealthState.DRIFTING;
    }
    if (psi >= degradedAt) {
      return ModelRegistration.HealthState.DEGRADED;
    }
    return ModelRegistration.HealthState.STABLE;
  }
}
