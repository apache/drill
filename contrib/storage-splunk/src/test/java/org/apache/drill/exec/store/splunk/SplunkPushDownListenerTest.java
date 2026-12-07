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
package org.apache.drill.exec.store.splunk;

import org.apache.calcite.rex.RexNode;
import org.apache.calcite.util.Pair;
import org.apache.drill.common.expression.SchemaPath;
import org.apache.drill.common.types.TypeProtos.MinorType;
import org.apache.drill.exec.physical.base.GroupScan;
import org.apache.drill.exec.store.base.filter.ConstantHolder;
import org.apache.drill.exec.store.base.filter.ExprNode;
import org.apache.drill.exec.store.base.filter.ExprNode.AndNode;
import org.apache.drill.exec.store.base.filter.ExprNode.ColRelOpConstNode;
import org.apache.drill.exec.store.base.filter.FilterPushDownListener.ScanPushDownListener;
import org.apache.drill.exec.store.base.filter.RelOp;
import org.apache.drill.test.BaseTest;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class SplunkPushDownListenerTest extends BaseTest {

  /**
   * A listener for a scan of SELECT * ... WHERE on foo and bar, which
   * projects [**, foo, bar].
   */
  private static ScanPushDownListener listener() {
    SplunkScanSpec spec = new SplunkScanSpec("splunk", "main", null, "user");
    SplunkGroupScan scan = new SplunkGroupScan(new SplunkGroupScan(spec, null),
      Arrays.asList(SchemaPath.STAR_COLUMN, SchemaPath.getSimplePath("foo"), SchemaPath.getSimplePath("bar"),
        SchemaPath.getSimplePath("sourcetype")));
    return new SplunkPushDownListener().builderFor(scan);
  }

  private static ColRelOpConstNode isNull(String col, RelOp op) {
    return new ColRelOpConstNode(col, op, null);
  }

  @Test
  public void testAcceptsIsNullAndIsNotNull() {
    ScanPushDownListener listener = listener();
    assertNotNull(listener.accept(isNull("foo", RelOp.IS_NULL)));
    assertNotNull(listener.accept(isNull("foo", RelOp.IS_NOT_NULL)));
  }

  @Test
  public void testSpecialFieldsOnlyTakeValueFilters() {
    // The scan reads special fields as a value, whatever the operator
    ScanPushDownListener listener = listener();
    assertNull(listener.accept(isNull("sourcetype", RelOp.IS_NULL)));
    assertNull(listener.accept(new ColRelOpConstNode("sourcetype", RelOp.LIKE, new ConstantHolder(MinorType.VARCHAR, "a%"))));
    assertNotNull(listener.accept(new ColRelOpConstNode("sourcetype", RelOp.EQ, new ConstantHolder(MinorType.VARCHAR, "a"))));
  }

  @Test
  public void testRejectsUnknownColumn() {
    assertNull(listener().accept(isNull("baz", RelOp.IS_NULL)));
  }

  @Test
  public void testRejectsNonStringLikePattern() {
    assertNull(listener().accept(new ColRelOpConstNode("foo", RelOp.LIKE, new ConstantHolder(MinorType.INT, 5))));
  }

  @Test
  public void testTransformPushesAllAndKeepsInexactFiltersInDrill() {
    ScanPushDownListener listener = listener();
    List<ExprNode> terms = Arrays.asList(
      new ColRelOpConstNode("foo", RelOp.EQ, new ConstantHolder(MinorType.VARCHAR, "a")),
      new ColRelOpConstNode("foo", RelOp.NE, new ConstantHolder(MinorType.VARCHAR, "b")),
      isNull("bar", RelOp.IS_NOT_NULL));
    Pair<GroupScan, List<RexNode>> result = listener.transform(new AndNode(terms));
    SplunkGroupScan scan = (SplunkGroupScan) result.left;
    assertEquals(2, scan.filters().size());
    assertEquals(RelOp.EQ, scan.filters().get("foo").op);
    assertEquals(RelOp.IS_NOT_NULL, scan.filters().get("bar").op);
    // The second filter on foo and the IS NOT NULL stay in Drill (untagged here, so null)
    assertEquals(2, result.right.size());
  }

  @Test
  public void testExactFiltersAreNotKeptInDrill() {
    Pair<GroupScan, List<RexNode>> result = listener().transform(new AndNode(Collections.singletonList(
      new ColRelOpConstNode("foo", RelOp.EQ, new ConstantHolder(MinorType.VARCHAR, "a")))));
    assertTrue(result.right.isEmpty());
  }
}
