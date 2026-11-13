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

import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.SavedQueryResources;
import org.apache.drill.exec.server.rest.workflow.Workflow;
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
  static final String DRIFT_SERIES = "drill.sqllab.model_drift";

  /**
   * The saved query and workflow stores a scoring target resolves through. They are
   * opened here rather than through {@code WorkflowStores} so they come from the same
   * shared map as the model stores: a provider hands back a fresh store object per call,
   * and two instances over a write-disabled provider would not see each other's writes.
   */
  static final String SAVED_QUERIES = "drill.sqllab.saved_queries";
  static final String WORKFLOWS = "drill.sqllab.workflows";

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

  /** The server this instance's stores belong to, for a caller that needs its context. */
  WorkManager workManager() {
    return workManager;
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

  /** One drift history per model, keyed by model id. */
  public PersistentStore<DriftSeries> driftSeries() {
    return store(DRIFT_SERIES, DriftSeries.class);
  }

  public PersistentStore<SavedQueryResources.SavedQuery> savedQueries() {
    return store(SAVED_QUERIES, SavedQueryResources.SavedQuery.class);
  }

  public PersistentStore<Workflow> workflows() {
    return store(WORKFLOWS, Workflow.class);
  }


  /**
   * Whether {@code user} may still have a model's monitoring run as them: registration
   * needs project write access, so losing it is losing the right to have SQL executed
   * and a profile of its result published under that identity. Mirrors the membership
   * test {@code WorkflowRunner} applies to a scheduled workflow's owner. False for a
   * project that is missing or purged, and for one in the trash, which no caller should
   * reach: {@link #projectTrashed} takes those out of the sweep first, and every model
   * endpoint answers 404 while the project is there.
   */
  public boolean stillAMember(String projectId, String user) {
    if (projectId == null || user == null) {
      return false;
    }
    ProjectResources.Project project =
        ProjectResources.openStore(provider, workManager).get(projectId);
    return project != null && project.getDeletedAt() <= 0
        && ProjectResources.canWrite(project, user);
  }

  /**
   * Whether a project is in the trash. Trashing is reversible by design, so the
   * unattended sweep leaves a trashed project's models exactly as they were rather than
   * checking them: while the project is there every model endpoint answers 404, so a
   * health state written now could be neither seen nor cleared until the project came
   * back, and the model would come out of the trash silently unmonitored. A project
   * that is missing outright is not this case: there is nothing to restore, and
   * {@link #stillAMember} retires the model.
   */
  public boolean projectTrashed(String projectId) {
    if (projectId == null) {
      return false;
    }
    ProjectResources.Project project =
        ProjectResources.openStore(provider, workManager).get(projectId);
    return project != null && project.getDeletedAt() > 0;
  }

  /**
   * A scoring target resolved to the SQL it reads and the user who wrote it. The owner
   * travels with the SQL because whoever can edit a saved query must not be able to
   * have it executed with another user's access.
   */
  public static final class ScoringQuery {
    public final String sql;
    public final String owner;

    ScoringQuery(String sql, String owner) {
      this.sql = sql;
      this.owner = owner;
    }
  }

  /**
   * The query a registration's scoring target reads, or null when the target does not
   * resolve: no target, a deleted saved query, a workflow that is gone or one that
   * points at a saved query that is.
   */
  public ScoringQuery scoringSql(ModelRegistration registration) {
    if (registration == null || registration.scoringTarget == null
        || registration.scoringTarget.trim().isEmpty()) {
      return null;
    }
    String savedQueryId = registration.scoringTarget;
    if ("workflow".equals(registration.scoringTargetType)) {
      Workflow workflow = workflows().get(registration.scoringTarget);
      if (workflow == null || workflow.savedQueryId == null) {
        return null;
      }
      savedQueryId = workflow.savedQueryId;
    }
    SavedQueryResources.SavedQuery query = savedQueries().get(savedQueryId);
    if (query == null || query.getDeletedAt() > 0) {
      return null;
    }
    return new ScoringQuery(query.getSql(), query.getOwner());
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
        driftSeries().delete(registration.id);
      } catch (Exception e) {
        logger.warn("Failed to remove model registration {} for project {}: {}",
            registration.id, projectId, e.getMessage());
      }
    }
  }
}
