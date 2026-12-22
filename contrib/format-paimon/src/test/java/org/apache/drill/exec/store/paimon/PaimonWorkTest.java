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
package org.apache.drill.exec.store.paimon;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.drill.exec.store.paimon.format.PaimonMetadataType;
import org.apache.drill.test.BaseTest;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataTypes;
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
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

public class PaimonWorkTest extends BaseTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @ClassRule
  public static final TemporaryFolder FOLDER = new TemporaryFolder();

  private static FileStoreTable table;

  @BeforeClass
  public static void createTable() throws Exception {
    Path path = new Path(FOLDER.newFolder("table").toURI());
    FileIO fileIO = FileIO.get(path, CatalogContext.create(new Options(), new Configuration()));
    new SchemaManager(fileIO, path).createTable(Schema.newBuilder()
      .column("part", DataTypes.STRING())
      .column("id", DataTypes.INT())
      .column("name", DataTypes.STRING())
      .partitionKeys("part")
      .primaryKey("part", "id")
      .option(CoreOptions.BUCKET.key(), "2")
      .build());
    table = FileStoreTableFactory.create(fileIO, path);

    BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = writeBuilder.newWrite();
         BatchTableCommit commit = writeBuilder.newCommit()) {
      for (int id = 0; id < 10; id++) {
        write.write(GenericRow.of(BinaryString.fromString("p" + id % 2), id, BinaryString.fromString("name" + id)));
      }
      commit.commit(write.prepareCommit());
    }
  }

  @Test
  public void testDataSplits() throws Exception {
    PredicateBuilder builder = new PredicateBuilder(table.rowType());
    assertRoundTrip(table.newReadBuilder());
    assertRoundTrip(table.newReadBuilder().withFilter(PredicateBuilder.and(
      builder.equal(0, BinaryString.fromString("p1")), builder.greaterThan(1, 1))));
  }

  @Test
  public void testFallbackBranchSplits() throws Exception {
    table.createBranch("fallback");
    Options options = new Options();
    options.set(CoreOptions.PATH, table.location().toString());
    options.set(CoreOptions.SCAN_FALLBACK_BRANCH, "fallback");
    assertRoundTrip(FileStoreTableFactory.create(table.fileIO(), options).newReadBuilder());
  }

  @Test
  public void testMetadataSplits() throws Exception {
    for (PaimonMetadataType type : PaimonMetadataType.values()) {
      assertRoundTrip(SystemTableLoader.load(type.getName(), table).newReadBuilder());
    }
  }

  @Test
  public void testFilesMetadataSplitsWithFilter() throws Exception {
    Table files = SystemTableLoader.load(PaimonMetadataType.FILES.getName(), table);
    PredicateBuilder builder = new PredicateBuilder(files.rowType());
    int partition = files.rowType().getFieldIndex("partition");
    int bucket = files.rowType().getFieldIndex("bucket");
    int level = files.rowType().getFieldIndex("level");
    for (Predicate bucketFilter : Arrays.asList(
        builder.equal(bucket, 0), builder.notEqual(bucket, 3), builder.lessThan(bucket, 3),
        builder.lessOrEqual(bucket, 3), builder.greaterThan(bucket, -1), builder.greaterOrEqual(bucket, 0),
        builder.isNotNull(bucket), builder.isNull(bucket), builder.in(bucket, Arrays.asList(0, 1)))) {
      assertRoundTrip(files.newReadBuilder().withFilter(PredicateBuilder.and(
        builder.equal(partition, BinaryString.fromString("{p1}")), bucketFilter, builder.greaterOrEqual(level, 0))));
    }
  }

  @Test
  public void testUnexpectedClassIsRejected() throws Exception {
    for (Object content : Arrays.asList(new Unexpected(), new Unexpected[] {new Unexpected()})) {
      byte[] json = MAPPER.writeValueAsBytes(
        Collections.singletonMap(PaimonWork.PaimonWorkSerializer.SPLIT_FIELD, serialize(content)));

      assertThrows(InvalidClassException.class, () -> MAPPER.readValue(json, PaimonWork.class));
      assertFalse(Unexpected.deserialized);
    }
  }

  private static void assertRoundTrip(ReadBuilder readBuilder) throws IOException {
    List<Split> splits = readBuilder.newScan().plan().splits();
    assertFalse(splits.isEmpty());
    for (Split split : splits) {
      PaimonWork work = new PaimonWork(split);
      assertEquals(work, MAPPER.readValue(MAPPER.writeValueAsBytes(work), PaimonWork.class));
    }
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
