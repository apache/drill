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
import org.apache.drill.test.BaseTest;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TestDriftStats extends BaseTest {

  private static FeatureProfile numeric(long... counts) {
    List<Double> edges = new ArrayList<>();
    List<Long> c = new ArrayList<>();
    for (int i = 0; i <= counts.length; i++) {
      edges.add((double) i);
    }
    for (long n : counts) {
      c.add(n);
    }
    return new FeatureProfile(edges, c, null);
  }

  private static Baseline baselineOf(String name, FeatureProfile p) {
    Map<String, FeatureProfile> m = new LinkedHashMap<>();
    m.put(name, p);
    return new Baseline(m, 100, 0L);
  }

  /**
   * The magnitude of the empty-bucket floor, which is the whole health signal: PSI is
   * read against fixed 0.1 and 0.25 bands, and how much an empty baseline bucket
   * contributes is what decides where a model sits in them. The floor is half an
   * observation, {@code 0.5 / total}. Nothing else here would notice it changing: at
   * {@code 0.1 / total} this same pair scores 3.4477 instead.
   */
  @Test
  public void theEmptyBucketFloorIsHalfAnObservation() {
    // 100 baseline rows all in the first bucket, against 50/50 across both:
    //   bp = [1, 0.5 / 100], cp = [0.5, 0.5]
    //   psi = (0.5 - 1) * ln(0.5 / 1) + (0.5 - 0.005) * ln(0.5 / 0.005)
    //       = 0.3465736 + 2.2795592 = 2.6261328
    assertEquals(2.6261328, DriftStats.psi(numeric(100, 0), numeric(50, 50)), 1e-6);
  }

  @Test
  public void identicalProfilesHaveZeroPsi() {
    FeatureProfile p = numeric(10, 20, 30, 40);
    assertEquals(0.0, DriftStats.psi(p, p), 1e-9);
  }

  @Test
  public void shiftedNumericProfileExceedsDriftThreshold() {
    assertTrue(DriftStats.psi(numeric(100, 0, 0, 0), numeric(0, 100, 0, 0)) > 0.25);
  }

  @Test
  public void smallShiftLandsInDegradedBand() {
    double psi = DriftStats.psi(numeric(10, 20, 30, 40), numeric(25, 25, 25, 25));
    assertTrue("psi " + psi, psi > 0.1 && psi < 0.25);
    assertEquals(ModelRegistration.HealthState.DEGRADED, DriftStats.stateFor(psi, 0.1, 0.25));
  }

  @Test
  public void emptyBucketsDoNotProduceInfinity() {
    double psi = DriftStats.psi(numeric(50, 50, 0), numeric(0, 50, 50));
    assertFalse(Double.isInfinite(psi) || Double.isNaN(psi));
    assertTrue(psi > 0);
  }

  @Test
  public void categoricalPsiCountsNewCategory() {
    Map<String, Long> b = new LinkedHashMap<>();
    b.put("a", 50L);
    b.put("b", 50L);
    Map<String, Long> c = new LinkedHashMap<>();
    c.put("a", 50L);
    c.put("b", 30L);
    c.put("z", 20L);
    double psi = DriftStats.psi(new FeatureProfile(null, null, b), new FeatureProfile(null, null, c));
    assertFalse(Double.isInfinite(psi) || Double.isNaN(psi));
    assertTrue(psi > 0);
  }

  @Test
  public void stateForUsesConventionalCutoffs() {
    assertEquals(ModelRegistration.HealthState.STABLE, DriftStats.stateFor(0.05, 0.1, 0.25));
    assertEquals(ModelRegistration.HealthState.DEGRADED, DriftStats.stateFor(0.15, 0.1, 0.25));
    assertEquals(ModelRegistration.HealthState.DRIFTING, DriftStats.stateFor(0.40, 0.1, 0.25));
    assertEquals(ModelRegistration.HealthState.DEGRADED,
        DriftStats.stateFor(0.15, DriftStats.DEFAULT_DEGRADED_AT, DriftStats.DEFAULT_DRIFTING_AT));
  }

  @Test
  public void missingFeatureIsReportedNotThrown() {
    Map<String, FeatureProfile> bm = new LinkedHashMap<>();
    bm.put("x", numeric(1, 1));
    bm.put("y", numeric(1, 1));
    Baseline base = new Baseline(bm, 2, 0L);
    Baseline cur = baselineOf("x", numeric(1, 1));
    Map<String, Double> psi = DriftStats.psiByFeature(base, cur);
    assertTrue(psi.containsKey("x"));
    assertFalse(psi.containsKey("y"));
    assertEquals(Collections.singletonList("y"), DriftStats.missingFeatures(base, cur));
  }

  @Test(expected = IllegalArgumentException.class)
  public void profileOfEmptyRowsIsRejected() {
    DriftStats.captureBaseline(Collections.<Map<String, Object>>emptyList(), 10);
  }

  @Test
  public void profileBucketsNumericAndCategorical() {
    List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      Map<String, Object> r = new LinkedHashMap<>();
      r.put("n", i);
      r.put("s", i % 2 == 0 ? "even" : "odd");
      rows.add(r);
    }
    Baseline b = DriftStats.captureBaseline(rows, DriftStats.DEFAULT_BUCKETS);
    assertEquals(100, b.rowCount);
    FeatureProfile n = b.features.get("n");
    assertTrue(n.isNumeric());
    assertEquals(DriftStats.DEFAULT_BUCKETS, n.counts.size());
    assertEquals(DriftStats.DEFAULT_BUCKETS + 1, n.edges.size());
    long total = 0;
    for (long c : n.counts) {
      total += c;
    }
    assertEquals(100, total);
    assertEquals(Long.valueOf(50), b.features.get("s").categories.get("even"));
  }

  @Test
  public void currentRowsCanBeBinnedOnBaselineEdges() {
    List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      rows.add(Collections.<String, Object>singletonMap("n", i));
    }
    Baseline base = DriftStats.captureBaseline(rows, 10);
    List<Map<String, Object>> shifted = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      shifted.add(Collections.<String, Object>singletonMap("n", i + 500));
    }
    Baseline cur = DriftStats.profileAgainst(shifted, base);
    assertEquals(base.features.get("n").edges, cur.features.get("n").edges);
    assertEquals(Long.valueOf(100), cur.features.get("n").counts.get(9));
    assertTrue(DriftStats.psiByFeature(base, cur).get("n") > 0.25);
  }

  @Test
  public void categoriesBeyondTheCapFoldIntoOther() {
    List<Map<String, Object>> rows = new ArrayList<>();
    int distinct = DriftStats.MAX_CATEGORIES + 25;
    for (int i = 0; i < distinct; i++) {
      rows.add(Collections.<String, Object>singletonMap("s", "v" + i));
    }
    Map<String, Long> cats = DriftStats.captureBaseline(rows, 10).features.get("s").categories;
    assertEquals(DriftStats.MAX_CATEGORIES + 1, cats.size());
    assertEquals(Long.valueOf(25), cats.get(DriftStats.OTHER_CATEGORY));
    long total = 0;
    for (long c : cats.values()) {
      total += c;
    }
    assertEquals(distinct, total);
    assertTrue(Arrays.asList(cats.keySet().toArray()).contains(DriftStats.OTHER_CATEGORY));
  }

  @Test
  public void constantBaselineFeatureStillShowsDrift() {
    List<Map<String, Object>> rows = new ArrayList<>();
    List<Map<String, Object>> moved = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      rows.add(Collections.<String, Object>singletonMap("flag", 1));
      moved.add(Collections.<String, Object>singletonMap("flag", 500));
    }
    Baseline base = DriftStats.captureBaseline(rows, 10);
    assertEquals(0.0, DriftStats.psiByFeature(base, DriftStats.profileAgainst(rows, base)).get("flag"), 1e-9);
    assertTrue(DriftStats.psiByFeature(base, DriftStats.profileAgainst(moved, base)).get("flag") > 0.25);
  }

  @Test
  public void referenceRetainsExactlyTheBaselineCategories() {
    // 60 keys tied at count 1 in the baseline; the current window ties differently.
    List<Map<String, Object>> baseRows = new ArrayList<>();
    for (int i = 0; i < 60; i++) {
      baseRows.add(Collections.<String, Object>singletonMap("s", String.format("k%02d", i)));
    }
    Baseline base = DriftStats.captureBaseline(baseRows, 10);
    List<Map<String, Object>> curRows = new ArrayList<>();
    for (int i = 59; i >= 0; i--) {
      curRows.add(Collections.<String, Object>singletonMap("s", String.format("k%02d", i)));
    }
    curRows.add(Collections.<String, Object>singletonMap("s", "k59"));
    Baseline cur = DriftStats.profileAgainst(curRows, base);
    Map<String, Long> bc = base.features.get("s").categories;
    Map<String, Long> cc = cur.features.get("s").categories;
    assertEquals(bc.keySet(), cc.keySet());
    assertEquals(DriftStats.MAX_CATEGORIES + 1, cc.size());
  }

  @Test
  public void typeChangeIsReportedNotThrown() {
    Map<String, FeatureProfile> bm = new LinkedHashMap<>();
    bm.put("x", numeric(1, 1));
    bm.put("y", numeric(1, 1));
    Map<String, Long> cats = new LinkedHashMap<>();
    cats.put("a", 2L);
    Map<String, FeatureProfile> cm = new LinkedHashMap<>();
    cm.put("x", numeric(1, 1));
    cm.put("y", new FeatureProfile(null, null, cats));
    Baseline base = new Baseline(bm, 2, 0L);
    Baseline cur = new Baseline(cm, 2, 0L);
    Map<String, Double> psi = DriftStats.psiByFeature(base, cur);
    assertTrue(psi.containsKey("x"));
    assertFalse(psi.containsKey("y"));
    assertEquals(Collections.singletonList("y"), DriftStats.missingFeatures(base, cur));
  }

  @Test
  public void emptyBucketScoresLowerAgainstSmallBaseline() {
    double small = DriftStats.psi(numeric(0, 5, 5), numeric(30, 35, 35));
    double large = DriftStats.psi(numeric(0, 5000, 5000), numeric(30, 35, 35));
    assertTrue("small " + small + " large " + large, small < large);
    assertTrue(small > 0);
  }
}
