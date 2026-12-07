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

import org.apache.drill.common.expression.SchemaPath;
import org.apache.drill.common.types.TypeProtos;
import org.apache.drill.exec.store.base.filter.ConstantHolder;
import org.apache.drill.exec.store.base.filter.ExprNode;
import org.apache.drill.exec.store.base.filter.RelOp;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;

public class SplunkQueryBuilderTest {

  @Test
  public void testSimpleQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    String query = builder.build();
    assertEquals("search index=main | table *", query);
  }

  @Test
  public void testAddSingleFieldQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addField("field1");
    String query = builder.build();
    assertEquals("search index=main | fields field1 | table field1", query);
  }

  @Test
  public void testAddMultipleFieldQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addField("field1");
    builder.addField("field2");
    builder.addField("field3");
    String query = builder.build();
    assertEquals("search index=main | fields field1,field2,field3 | table field1,field2,field3", query);
  }

  @Test
  public void testStarQueryWithFilterColumnsKeepsAllFields() {
    // SELECT * ... WHERE foo='a' AND bar='b' projects [**, foo, bar]: the filter
    // columns must not narrow the Splunk field list.
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addFields(Arrays.asList(SchemaPath.STAR_COLUMN,
      SchemaPath.getSimplePath("foo"), SchemaPath.getSimplePath("bar")));
    String query = builder.build();
    assertEquals("search index=main | table *", query);
  }

  @Test
  public void testExplicitFieldList() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addFields(Arrays.asList(SchemaPath.getSimplePath("foo"), SchemaPath.getSimplePath("bar")));
    String query = builder.build();
    assertEquals("search index=main | fields foo,bar | table foo,bar", query);
  }

  @Test
  public void testFieldsAndFiltersQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.EQ, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "foo")));

    builder.addField("field1");
    builder.addField("field2");
    builder.addField("field3");

    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field1=\"foo\" | fields field1,field2,field3 | table field1,field2,field3", query);
  }

  @Test
  public void testFieldsAndSourcetypeQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.EQ, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "foo")));
    filters.put("sourcetype", new ExprNode.ColRelOpConstNode("sourcetype", RelOp.EQ, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "st")));

    builder.addField("field1");
    builder.addField("field2");
    builder.addField("field3");

    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main sourcetype=\"st\" field1=\"foo\" | fields field1,field2,field3 | table field1,field2,field3", query);
  }

  @Test
  public void testLikeQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.LIKE, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "ab%c_")));

    builder.addField("field1");
    builder.addFilters(filters);

    String query = builder.build();
    // The wildcard search term narrows the events using Splunk's index; the
    // where clause then applies the exact pattern.
    assertEquals("search index=main field1=\"ab*c*\" | where like(field1, \"ab%c_\") | fields field1 | table field1", query);
  }

  @Test
  public void testIsNullQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.IS_NULL, null));

    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main NOT field1=* | table *", query);
  }

  @Test
  public void testIsNotNullQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.IS_NOT_NULL, null));

    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field1=* | table *", query);
  }

  @Test
  public void testNotLikeWithEqualityQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.NOT_LIKE, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "%.gif")));
    filters.put("field2", new ExprNode.ColRelOpConstNode("field2", RelOp.EQ, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "x")));

    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field2=\"x\" | where NOT like(field1, \"%.gif\") | table *", query);
  }

  @Test
  public void testGTQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.GT, new ConstantHolder(TypeProtos.MinorType.INT, 5)));

    builder.addField("field1");
    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field1>5 | fields field1 | table field1", query);
  }

  @Test
  public void testGEQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.GE, new ConstantHolder(TypeProtos.MinorType.INT, 5)));

    builder.addField("field1");
    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field1>=5 | fields field1 | table field1", query);
  }

  @Test
  public void testLEQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.LE, new ConstantHolder(TypeProtos.MinorType.INT, 5)));

    builder.addField("field1");
    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field1<=5 | fields field1 | table field1", query);
  }

  @Test
  public void testLTQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.LT, new ConstantHolder(TypeProtos.MinorType.INT, 5)));

    builder.addField("field1");
    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main field1<5 | fields field1 | table field1", query);
  }

  @Test
  public void testStarAndSourcetypeQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");

    Map<String, ExprNode.ColRelOpConstNode> filters = new HashMap<>();
    filters.put("field1", new ExprNode.ColRelOpConstNode("field1", RelOp.EQ, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "foo")));
    filters.put("sourcetype", new ExprNode.ColRelOpConstNode("sourcetype", RelOp.EQ, new ConstantHolder(TypeProtos.MinorType.VARCHAR, "st")));

    builder.addField("field1");
    builder.addField("field2");
    builder.addField("field3");

    builder.addFilters(filters);

    String query = builder.build();
    assertEquals("search index=main sourcetype=\"st\" field1=\"foo\" | fields field1,field2,field3 | table field1,field2,field3", query);
  }

  @Test
  public void testLimitQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addLimit(5);
    String query = builder.build();
    assertEquals("search index=main | head 5 | table *", query);
  }

  @Test
  public void testAddSingleSourcetypeQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addSourceType("access_combined_wcookie");
    String query = builder.build();
    assertEquals("search index=main sourcetype=\"access_combined_wcookie\" | table *", query);
  }
  @Test
  public void testSingleFilterQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addFilter("field1", "value1", SplunkQueryBuilder.EQUAL_OPERATOR);
    String query = builder.build();
    assertEquals("search index=main field1=\"value1\" | table *", query);
  }

  @Test
  public void testMultipleFilterQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addFilter("field1", "value1", SplunkQueryBuilder.EQUAL_OPERATOR);
    builder.addFilter("field2", "value2", SplunkQueryBuilder.EQUAL_OPERATOR);
    builder.addFilter("field3", "value3", SplunkQueryBuilder.EQUAL_OPERATOR);
    String query = builder.build();
    assertEquals("search index=main field1=\"value1\" field2=\"value2\" field3=\"value3\" | table *", query);
  }

  @Test
  public void testAddMultipleSourcetypeQuery() {
    SplunkQueryBuilder builder = new SplunkQueryBuilder("main");
    builder.addSourceType("access_combined_wcookie");
    builder.addSourceType("sourcetype2");
    builder.addSourceType("sourcetype3");

    String query = builder.build();
    assertEquals("search index=main (sourcetype=\"access_combined_wcookie\" OR sourcetype=\"sourcetype2\" OR sourcetype=\"sourcetype3\") | table *", query);
  }
}
