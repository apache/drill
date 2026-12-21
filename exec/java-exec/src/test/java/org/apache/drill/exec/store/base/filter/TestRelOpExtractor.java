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
package org.apache.drill.exec.store.base.filter;

import org.apache.drill.common.FunctionNames;
import org.apache.drill.common.expression.FunctionCallFactory;
import org.apache.drill.common.expression.LogicalExpression;
import org.apache.drill.common.expression.SchemaPath;
import org.apache.drill.common.expression.ValueExpressions;
import org.apache.drill.common.types.TypeProtos.MinorType;
import org.apache.drill.exec.store.base.filter.ExprNode.ColRelOpConstNode;
import org.apache.drill.test.BaseTest;
import org.junit.Test;

import java.util.Arrays;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class TestRelOpExtractor extends BaseTest {

  private static final LogicalExpression COL = SchemaPath.getSimplePath("foo");
  private static final LogicalExpression PATTERN = ValueExpressions.getChar("a%", 2);

  private static LogicalExpression call(String name, LogicalExpression... args) {
    return FunctionCallFactory.createExpression(name, Arrays.asList(args));
  }

  private static ExprNode extract(LogicalExpression expr) {
    return expr.accept(FilterPushDownUtils.REL_OP_EXTRACTOR, null);
  }

  @Test
  public void testLike() {
    ExprNode node = extract(call(FunctionNames.LIKE, COL, PATTERN));
    assertTrue(node instanceof ColRelOpConstNode);
    ColRelOpConstNode relOp = (ColRelOpConstNode) node;
    assertEquals("foo", relOp.colName);
    assertEquals(RelOp.LIKE, relOp.op);
    assertEquals(MinorType.VARCHAR, relOp.value.type);
    assertEquals("a%", relOp.value.value);
  }

  @Test
  public void testNotLike() {
    // Calcite rewrites x NOT LIKE y as NOT(x LIKE y)
    ExprNode node = extract(call(FunctionNames.NOT, call(FunctionNames.LIKE, COL, PATTERN)));
    assertTrue(node instanceof ColRelOpConstNode);
    ColRelOpConstNode relOp = (ColRelOpConstNode) node;
    assertEquals("foo", relOp.colName);
    assertEquals(RelOp.NOT_LIKE, relOp.op);
    assertEquals("a%", relOp.value.value);
  }

  @Test
  public void testLikeWithEscapeIsNotACandidate() {
    assertNull(extract(call(FunctionNames.LIKE, COL, PATTERN, ValueExpressions.getChar("\\", 1))));
  }

  @Test
  public void testPatternOnTheLeftIsNotACandidate() {
    assertNull(extract(call(FunctionNames.LIKE, PATTERN, COL)));
  }

  @Test
  public void testNotOfOtherOperatorIsNotACandidate() {
    assertNull(extract(call(FunctionNames.NOT, call(FunctionNames.EQ, COL, PATTERN))));
  }
}
