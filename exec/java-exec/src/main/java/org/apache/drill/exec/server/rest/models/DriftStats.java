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

  /** Absolute lower bound on the per-side floor, so PSI stays finite even for an empty side. */
  private static final double MIN_FLOOR = 1e-12;

  private DriftStats() {
  }

  /**
   * Captures a baseline: bucket edges come from these rows' own min and max, and
   * the categorical cap keeps this set's most frequent values.
   *
   * <p>Use this ONLY to capture a baseline. Never use it to profile current rows
   * for comparison: edges derived from the current data differ from the baseline's,
   * so a fully shifted distribution would score about 0 PSI. Profile current rows
   * with {@link #profileAgainst(List, Baseline)}.
   */
  public static Baseline captureBaseline(List<Map<String, Object>> rows, int numericBuckets) {
    return profile(rows, numericBuckets, null);
  }

  /**
   * Profiles current rows on the baseline's own buckets: its numeric edges and its
   * retained category set (everything else folds into {@link #OTHER_CATEGORY}), so the
   * two profiles are comparable bucket for bucket. Numeric values outside the baseline
   * range land in the first or last bucket.
   */
  public static Baseline profileAgainst(List<Map<String, Object>> rows, Baseline reference) {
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
        features.put(name, categoricalProfile(values, ref));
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
      int idx;
      if (max <= min) {
        // Degenerate range: the baseline saw one value. Equal goes to bucket 0, anything else to the last.
        idx = d == min ? 0 : buckets - 1;
      } else {
        idx = (int) Math.floor((d - min) / (max - min) * buckets);
      }
      counts[Math.max(0, Math.min(buckets - 1, idx))]++;
    }
    List<Long> list = new ArrayList<>();
    for (long c : counts) {
      list.add(c);
    }
    return new FeatureProfile(new ArrayList<>(edges), list, null);
  }

  private static FeatureProfile categoricalProfile(List<Object> values, FeatureProfile ref) {
    Map<String, Long> tally = new LinkedHashMap<>();
    for (Object v : values) {
      tally.merge(String.valueOf(v), 1L, Long::sum);
    }
    if (ref != null && !ref.isNumeric() && ref.categories != null) {
      Map<String, Long> kept = new LinkedHashMap<>();
      long other = 0;
      for (Map.Entry<String, Long> e : tally.entrySet()) {
        if (ref.categories.containsKey(e.getKey()) && !OTHER_CATEGORY.equals(e.getKey())) {
          kept.put(e.getKey(), e.getValue());
        } else {
          other += e.getValue();
        }
      }
      if (other > 0 || ref.categories.containsKey(OTHER_CATEGORY)) {
        kept.put(OTHER_CATEGORY, other);
      }
      return new FeatureProfile(null, null, kept);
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
    if (!comparable(baseline, current)) {
      throw new IllegalArgumentException("Profiles are not comparable: type or bucket count differs");
    }
    if (baseline.isNumeric()) {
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

  private static boolean comparable(FeatureProfile baseline, FeatureProfile current) {
    if (baseline.isNumeric() != current.isNumeric()) {
      return false;
    }
    return !baseline.isNumeric() || baseline.counts.size() == current.counts.size();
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
      // Half-observation floor: an empty bucket counts as half an observation on that side,
      // so a small sample is not treated as certain evidence of an empty region.
      double bp = Math.max(bTotal == 0 ? 0 : b[i] / bTotal, Math.max(MIN_FLOOR, bTotal == 0 ? 0 : 0.5 / bTotal));
      double cp = Math.max(cTotal == 0 ? 0 : c[i] / cTotal, Math.max(MIN_FLOOR, cTotal == 0 ? 0 : 0.5 / cTotal));
      sum += (cp - bp) * Math.log(cp / bp);
    }
    return sum;
  }

  /** PSI for each baseline feature that also appears in the current profile. */
  public static Map<String, Double> psiByFeature(Baseline baseline, Baseline current) {
    Map<String, Double> out = new LinkedHashMap<>();
    for (Map.Entry<String, FeatureProfile> e : baseline.features.entrySet()) {
      FeatureProfile cur = current.features.get(e.getKey());
      if (cur != null && comparable(e.getValue(), cur)) {
        out.put(e.getKey(), psi(e.getValue(), cur));
      }
    }
    return out;
  }

  /**
   * Baseline features that cannot be scored: absent from the current profile, or
   * present with a different type (numeric vs categorical) or bucket count.
   */
  public static List<String> missingFeatures(Baseline baseline, Baseline current) {
    List<String> missing = new ArrayList<>();
    for (String name : baseline.features.keySet()) {
      FeatureProfile cur = current.features.get(name);
      if (cur == null || !comparable(baseline.features.get(name), cur)) {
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
