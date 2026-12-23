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
package org.apache.drill.exec.store.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.drill.test.BaseTest;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class IcebergWorkTest extends BaseTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @ClassRule
  public static final TemporaryFolder FOLDER = new TemporaryFolder();

  private static String location;

  /**
   * Creates a table that is partitioned by every type and every transform,
   * and has data files with metrics and both kinds of delete files.
   */
  @BeforeClass
  public static void createTable() throws Exception {
    Schema schema = new Schema(
      NestedField.required(1, "boolean_field", Types.BooleanType.get()),
      NestedField.required(2, "int_field", Types.IntegerType.get()),
      NestedField.required(3, "long_field", Types.LongType.get()),
      NestedField.required(4, "float_field", Types.FloatType.get()),
      NestedField.required(5, "double_field", Types.DoubleType.get()),
      NestedField.required(6, "decimal_field", Types.DecimalType.of(38, 2)),
      NestedField.required(7, "string_field", Types.StringType.get()),
      NestedField.required(8, "uuid_field", Types.UUIDType.get()),
      NestedField.required(9, "binary_field", Types.BinaryType.get()),
      NestedField.required(10, "date_field", Types.DateType.get()),
      NestedField.required(11, "time_field", Types.TimeType.get()),
      NestedField.required(12, "timestamp_field", Types.TimestampType.withoutZone()),
      NestedField.required(13, "timestamptz_field", Types.TimestampType.withZone()),
      NestedField.required(14, "hour_field", Types.TimestampType.withoutZone()),
      NestedField.optional(15, "fixed_field", Types.FixedType.ofLength(2)),
      NestedField.optional(16, "list_field", Types.ListType.ofOptional(17, Types.StringType.get())),
      NestedField.optional(18, "map_field",
        Types.MapType.ofOptional(19, 20, Types.StringType.get(), Types.LongType.get())),
      NestedField.optional(21, "struct_field", Types.StructType.of(
        NestedField.optional(22, "nested_field", Types.IntegerType.get())))
    );

    PartitionSpec.Builder specBuilder = PartitionSpec.builderFor(schema);
    for (NestedField field : schema.columns().subList(0, 13)) {
      specBuilder.identity(field.name());
    }
    for (String field : Arrays.asList("int_field", "long_field", "decimal_field", "string_field", "binary_field")) {
      specBuilder.bucket(field, 4).truncate(field, 2);
    }
    PartitionSpec spec = specBuilder
      .bucket("uuid_field", 4)
      .year("date_field")
      .month("timestamp_field")
      .day("timestamptz_field")
      .hour("hour_field")
      .alwaysNull("float_field")
      .build();

    ByteBuffer bytes = ByteBuffer.wrap(new byte[] {1, 2});
    BigDecimal decimal = new BigDecimal("12345678901234567890123.45");
    List<Object> identities = Arrays.asList(true, 1, 2L, 3F, 4D, decimal, "abc",
      new UUID(1, 2), bytes, 5, 6L, 7L, 8L);
    List<Object> transformed = Arrays.asList(1, 0, 1, 2L, 1, decimal, 1, "ab", 1, bytes, 1, 0, 0, 0, 0, null);
    GenericRecord partition = GenericRecord.create(spec.partitionType());
    int position = 0;
    for (List<Object> values : Arrays.asList(identities, transformed)) {
      for (Object value : values) {
        partition.set(position++, value);
      }
    }
    assertEquals(spec.fields().size(), position);

    location = FOLDER.newFolder("table").getAbsolutePath();
    Table table = new HadoopTables(new Configuration()).create(schema, spec, SortOrder.unsorted(),
      Collections.singletonMap(TableProperties.FORMAT_VERSION, "2"), location);

    Map<Integer, Long> counts = Collections.singletonMap(1, 10L);
    Map<Integer, Long> nullCounts = Collections.singletonMap(1, 0L);
    Map<Integer, ByteBuffer> bounds = Collections.singletonMap(1, bytes);
    DataFile dataFile = DataFiles.builder(spec)
      .withPath(location + "/data/file.parquet")
      .withFileSizeInBytes(100)
      .withPartition(partition)
      .withMetrics(new Metrics(10L, counts, counts, nullCounts, nullCounts, bounds, bounds))
      .withSplitOffsets(Arrays.asList(4L, 50L))
      .withEncryptionKeyMetadata(bytes)
      .build();
    table.newAppend()
      .appendFile(dataFile)
      .commit();
    table.newRowDelta()
      .addDeletes(FileMetadata.deleteFileBuilder(spec)
        .ofPositionDeletes()
        .withPath(location + "/data/position-deletes.parquet")
        .withFileSizeInBytes(10)
        .withPartition(partition)
        .withRecordCount(1)
        .build())
      .addDeletes(FileMetadata.deleteFileBuilder(spec)
        .ofEqualityDeletes(2)
        .withPath(location + "/data/equality-deletes.parquet")
        .withFileSizeInBytes(10)
        .withPartition(partition)
        .withRecordCount(1)
        .build())
      .commit();
  }

  @Test
  public void testDataTasks() throws Exception {
    Expression condition = Expressions.alwaysTrue();
    for (Expression expression : Arrays.asList(
        Expressions.equal("boolean_field", true),
        Expressions.greaterThanOrEqual("int_field", 1),
        Expressions.lessThan("long_field", 10L),
        Expressions.lessThanOrEqual("float_field", 10F),
        Expressions.greaterThan("double_field", 1D),
        Expressions.notEqual("decimal_field", new BigDecimal("1.00")),
        Expressions.not(Expressions.equal("string_field", "def")),
        Expressions.or(Expressions.isNull("list_field"), Expressions.notNull("map_field")))) {
      condition = Expressions.and(condition, expression);
    }

    HadoopTables tables = new HadoopTables(new Configuration());
    assertRoundTrip(tables.load(location).newScan());
    assertRoundTrip(tables.load(location).newScan().filter(condition));
    assertRoundTrip(tables.load(location).newScan().filter(condition).ignoreResiduals());
  }

  @Test
  public void testMetadataTasks() throws Exception {
    HadoopTables tables = new HadoopTables(new Configuration());
    for (MetadataTableType type : MetadataTableType.values()) {
      assertRoundTrip(tables.load(location + "#" + type.name().toLowerCase()).newScan());
    }
  }

  @Test
  public void testUnexpectedClassIsRejected() throws Exception {
    for (Object content : Arrays.asList(
        new Unexpected(),
        new Unexpected[] {new Unexpected()},
        new ArrayList<>(Collections.singletonList(new Unexpected())))) {
      byte[] json = MAPPER.writeValueAsBytes(
        Collections.singletonMap(IcebergWork.IcebergWorkSerializer.SCAN_TASK_FIELD, serialize(content)));

      assertThrows(InvalidClassException.class, () -> MAPPER.readValue(json, IcebergWork.class));
      assertFalse(Unexpected.deserialized);
    }
  }

  private static void assertRoundTrip(TableScan scan) throws IOException {
    boolean planned = false;
    try (CloseableIterable<CombinedScanTask> tasks = scan.planTasks()) {
      for (CombinedScanTask task : tasks) {
        byte[] json = MAPPER.writeValueAsBytes(new IcebergWork(task));
        assertEquals(describe(task), describe(MAPPER.readValue(json, IcebergWork.class).getScanTask()));
        planned = true;
      }
    }
    assertTrue(planned);
  }

  /**
   * Lists the contents of the task, including the rows that a task of a metadata table reads.
   */
  private static List<String> describe(CombinedScanTask scanTask) throws IOException {
    List<String> result = new ArrayList<>();
    for (FileScanTask task : scanTask.files()) {
      result.add(asString(task.file()));
      result.add(asString(task.deletes()));
      result.add(task.start() + "+" + task.length());
      result.add(asString(task.spec()));
      result.add(asString(task.residual()));
      if (task.isDataTask()) {
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
          rows.forEach(row -> result.add(asString(row)));
        }
      }
    }
    return result;
  }

  private static String asString(Object value) {
    if (value instanceof ContentFile) {
      ContentFile<?> file = (ContentFile<?>) value;
      return file.path() + asString(file.partition());
    } else if (value instanceof StructLike) {
      StructLike struct = (StructLike) value;
      return IntStream.range(0, struct.size())
        .mapToObj(i -> asString(struct.get(i, Object.class)))
        .collect(Collectors.joining(", ", "{", "}"));
    } else if (value instanceof List) {
      return ((List<?>) value).stream()
        .map(IcebergWorkTest::asString)
        .collect(Collectors.joining(", ", "[", "]"));
    }
    return String.valueOf(value);
  }

  private static String serialize(Object value) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(value);
    }
    return Base64.getEncoder().encodeToString(bytes.toByteArray());
  }

  private static class Unexpected implements Serializable {
    private static boolean deserialized;

    private void readObject(ObjectInputStream in) {
      deserialized = true;
    }
  }
}
