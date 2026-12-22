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
package org.apache.drill.exec.store.hive.readers.filter;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import org.apache.commons.codec.binary.Base64;
import org.apache.hadoop.hive.ql.io.sarg.ExpressionTree;
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgumentImpl;
import org.apache.hive.com.esotericsoftware.kryo.Kryo;
import org.apache.hive.com.esotericsoftware.kryo.io.Input;
import org.apache.hive.com.esotericsoftware.kryo.io.Output;

import java.util.ArrayList;
import java.util.List;

/**
 * Primary interface for <a href="http://en.wikipedia.org/wiki/Sargable">
 *   SearchArgument</a>, which are the subset of predicates
 * that can be pushed down to the RecordReader. Each SearchArgument consists
 * of a series of SearchClauses that must each be true for the row to be
 * accepted by the filter.
 *
 * This requires that the filter be normalized into conjunctive normal form
 * (<a href="http://en.wikipedia.org/wiki/Conjunctive_normal_form">CNF</a>).
 */
public class HiveFilter {

  /**
   * Classes a search argument consists of. The classes of its literals are not here, {@link PredicateLeaf.Type} lists them.
   */
  private static final List<Class<?>> SEARCH_ARGUMENT_CLASSES = ImmutableList.of(
      SearchArgumentImpl.class, SearchArgumentImpl.PredicateLeafImpl.class,
      PredicateLeaf.Operator.class, PredicateLeaf.Type.class,
      ExpressionTree.class, ExpressionTree.Operator.class,
      SearchArgument.TruthValue.class, ArrayList.class,
      byte[].class, long[].class); // buffers of HiveDecimalWritable

  private final SearchArgument searchArgument;

  public HiveFilter(SearchArgument searchArgument) {
    this.searchArgument = searchArgument;
  }

  private static String toKryo(SearchArgument sarg) {
    Output out = new Output(4 * 1024, 10 * 1024 * 1024);
    new Kryo().writeObject(out, sarg);
    out.close();
    return Base64.encodeBase64String(out.toBytes());
  }

  @VisibleForTesting
  public static SearchArgument create(String kryo) {
    return create(Base64.decodeBase64(kryo));
  }

  private static SearchArgument create(byte[] kryoBytes) {
    // The bytes may come from a query, so objects of any other class must not be created.
    // Such a Kryo cannot be reused: it doesn't reset the class names it has read when registration is required.
    Kryo kryo = new Kryo();
    kryo.setRegistrationRequired(true);
    SEARCH_ARGUMENT_CLASSES.forEach(kryo::register);
    for (PredicateLeaf.Type type : PredicateLeaf.Type.values()) {
      kryo.register(type.getValueClass());
    }
    return kryo.readObject(new Input(kryoBytes), SearchArgumentImpl.class);
  }

  public SearchArgument getSearchArgument() {
    return searchArgument;
  }

  public String getSearchArgumentString() {
    return toKryo(searchArgument);
  }
}
