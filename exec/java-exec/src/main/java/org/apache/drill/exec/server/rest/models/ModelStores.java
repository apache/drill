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

import org.apache.drill.exec.store.sys.PersistentStore;
import org.apache.drill.exec.store.sys.PersistentStoreConfig;
import org.apache.drill.exec.store.sys.PersistentStoreProvider;
import org.apache.drill.exec.work.WorkManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;

/** Lazily opened persistent stores behind model registration and monitoring. */
public class ModelStores {
  private static final Logger logger = LoggerFactory.getLogger(ModelStores.class);

  static final String MODELS = "drill.sqllab.models";

  /**
   * The stores opened per provider. It has to be shared: a provider hands back a fresh
   * store object on every {@code getOrCreateStore}, and an in-memory one (what a
   * write-disabled local provider returns) would lose everything written through the
   * instance before it. Keying on the provider rather than holding one process-wide
   * instance keeps a second Drillbit in the same JVM on its own stores, and the weak
   * keys let a closed Drillbit's entry go.
   */
  private static final Map<PersistentStoreProvider, Map<String, PersistentStore<?>>> OPEN =
      Collections.synchronizedMap(new WeakHashMap<>());

  private final PersistentStoreProvider provider;
  private final WorkManager workManager;

  /**
   * Each caller builds its own instance around the provider it was handed; the opened
   * stores behind it are shared per provider, so constructing this is cheap.
   */
  public ModelStores(PersistentStoreProvider provider, WorkManager workManager) {
    this.provider = provider;
    this.workManager = workManager;
  }

  @SuppressWarnings("unchecked")
  private <V> PersistentStore<V> store(String name, Class<V> type) {
    Map<String, PersistentStore<?>> open =
        OPEN.computeIfAbsent(provider, p -> new ConcurrentHashMap<>());
    return (PersistentStore<V>) open.computeIfAbsent(name, n -> {
      try {
        return provider.getOrCreateStore(PersistentStoreConfig.newJacksonBuilder(
            workManager.getContext().getLpPersistence().getMapper(), type).name(n).build());
      } catch (Exception e) {
        throw new IllegalStateException("Cannot open store " + n, e);
      }
    });
  }

  public PersistentStore<ModelRegistration> models() {
    return store(MODELS, ModelRegistration.class);
  }

  /** Every registration belonging to a project. */
  public List<ModelRegistration> forProject(String projectId) {
    List<ModelRegistration> out = new ArrayList<>();
    if (projectId == null) {
      return out;
    }
    Iterator<Map.Entry<String, ModelRegistration>> it = models().getAll();
    while (it.hasNext()) {
      ModelRegistration registration = it.next().getValue();
      if (registration != null && projectId.equals(registration.projectId)) {
        out.add(registration);
      }
    }
    return out;
  }

  /**
   * Drops a purged project's registrations. The model files themselves are left
   * alone: Drill did not create them and other projects may point at them.
   */
  public void deleteForProject(String projectId) {
    for (ModelRegistration registration : forProject(projectId)) {
      try {
        models().delete(registration.id);
      } catch (Exception e) {
        logger.warn("Failed to remove model registration {} for project {}: {}",
            registration.id, projectId, e.getMessage());
      }
    }
  }
}
