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
package org.apache.drill.exec.store.hive;

import com.google.common.collect.ImmutableMap;
import hive.org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.drill.categories.HiveStorageTest;
import org.apache.drill.exec.store.hive.readers.filter.HiveFilter;
import org.apache.drill.test.BaseTest;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.ql.io.FlatFileInputFormat;
import org.apache.hadoop.hive.ql.io.sarg.ConvertAstToSearchArg;
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf.Type;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument.TruthValue;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgumentFactory;
import org.apache.hadoop.hive.ql.plan.TableScanDesc;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.hadoop.io.serializer.JavaSerialization;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hive.com.esotericsoftware.kryo.KryoException;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.sql.Date;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.IO_SERIALIZATIONS_KEY;
import static org.apache.hadoop.hive.ql.io.sarg.ConvertAstToSearchArg.SARG_PUSHDOWN;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

@Category(HiveStorageTest.class)
public class TestHiveSearchArgument extends BaseTest {

  /**
   * All the ways properties get from a query, a query plan or table metadata to Hive.
   */
  private static final List<Function<Map<String, String>, Configuration>> SOURCES = Arrays.asList(
      HiveUtilities::generateHiveConf,
      properties -> HiveUtilities.generateHiveConf(new HiveConf(), properties),
      TestHiveSearchArgument::createJob);

  @Test
  public void testRestore() {
    for (SearchArgument expected : Arrays.asList(createSearchArgument(),
        SearchArgumentFactory.newBuilder().literal(TruthValue.YES_NO_NULL).build())) {
      SearchArgument actual = HiveFilter.create(serialize(expected));

      assertEquals(expected.toString(), actual.toString());
      assertEquals(expected.getLeaves(), actual.getLeaves());
    }
  }

  @Test
  public void testHiveGetsSearchArgument() {
    SearchArgument expected = createSearchArgument();
    for (Function<Map<String, String>, Configuration> source : SOURCES) {
      Configuration conf = source.apply(ImmutableMap.of(SARG_PUSHDOWN, serialize(expected)));

      SearchArgument actual = ConvertAstToSearchArg.createFromConf(conf);
      assertEquals(expected.toString(), actual.toString());
      assertEquals(expected.getLeaves(), actual.getLeaves());
    }
  }

  @Test
  public void testUnexpectedClass() {
    String value = serializeUnexpectedClass();
    assertRejected(() -> HiveFilter.create(value));

    for (Function<Map<String, String>, Configuration> source : SOURCES) {
      assertRejected(() -> source.apply(ImmutableMap.of(SARG_PUSHDOWN, value)));
      // Configuration trims names and expands variables
      assertRejected(() -> source.apply(ImmutableMap.of(" " + SARG_PUSHDOWN + " ", value)));
      assertRejected(() -> source.apply(ImmutableMap.of(SARG_PUSHDOWN, "${variable}", "variable", value)));
    }
  }

  @Test
  public void testOtherSerializedObjects() {
    List<String> names = Arrays.asList(
        TableScanDesc.FILTER_EXPR_CONF_STR,
        TableScanDesc.FILTER_OBJECT_CONF_STR,
        HiveConf.ConfVars.PLAN.varname,
        ParquetInputFormat.FILTER_PREDICATE,
        FlatFileInputFormat.SerializationImplKey);

    for (Function<Map<String, String>, Configuration> source : SOURCES) {
      for (String name : names) {
        assertNull(source.apply(ImmutableMap.of(name, "value")).get(name));
        assertNull(source.apply(ImmutableMap.of(" " + name + " ", "value")).get(name));
      }
      assertEquals("value", source.apply(ImmutableMap.of("other.property", "value")).get("other.property"));
    }
  }

  @Test
  public void testSerializations() {
    String expected = new HiveConf().get(IO_SERIALIZATIONS_KEY);
    String value = JavaSerialization.class.getName();

    for (Function<Map<String, String>, Configuration> source : SOURCES) {
      assertEquals(expected, source.apply(ImmutableMap.of(IO_SERIALIZATIONS_KEY, value)).get(IO_SERIALIZATIONS_KEY));
      assertEquals(expected, source.apply(ImmutableMap.of(" " + IO_SERIALIZATIONS_KEY + " ", value)).get(IO_SERIALIZATIONS_KEY));
    }
  }

  private static JobConf createJob(Map<String, String> tableProperties) {
    Properties properties = new Properties();
    properties.putAll(tableProperties);
    JobConf job = new JobConf();
    HiveUtilities.addConfToJob(job, properties);
    return job;
  }

  /**
   * Has a literal of every type and all kinds of expressions.
   */
  private static SearchArgument createSearchArgument() {
    return SearchArgumentFactory.newBuilder()
        .startAnd()
          .equals("long_col", Type.LONG, 1L)
          .lessThan("double_col", Type.FLOAT, 1.5)
          .in("string_col", Type.STRING, "a", "b")
          .between("date_col", Type.DATE, Date.valueOf("2026-01-01"), Date.valueOf("2026-12-31"))
          .startOr()
            .lessThanEquals("timestamp_col", Type.TIMESTAMP, Timestamp.valueOf("2026-01-01 10:20:30"))
            .nullSafeEquals("decimal_col", Type.DECIMAL, new HiveDecimalWritable("1.5"))
          .end()
          .startNot()
            .equals("boolean_col", Type.BOOLEAN, true)
          .end()
        .end()
        .build();
  }

  private static String serialize(SearchArgument searchArgument) {
    return new HiveFilter(searchArgument).getSearchArgumentString();
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static String serializeUnexpectedClass() {
    SearchArgument searchArgument = createSearchArgument();
    ((List) searchArgument.getLeaves()).add(new UnexpectedClass());
    UnexpectedClass.created = false;
    return serialize(searchArgument);
  }

  private static void assertRejected(Runnable runnable) {
    KryoException e = assertThrows(KryoException.class, runnable::run);
    assertTrue(e.getMessage(), e.getMessage().contains("Class is not registered: " + UnexpectedClass.class.getName()));
    assertFalse("Object of an unexpected class was created", UnexpectedClass.created);
  }

  public static class UnexpectedClass {
    private static boolean created;

    public UnexpectedClass() {
      created = true;
    }
  }
}
