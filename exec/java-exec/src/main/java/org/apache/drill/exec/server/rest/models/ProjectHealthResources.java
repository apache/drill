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

import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.ProjectResources.Project;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.server.rest.workflow.Workflow;
import org.apache.drill.exec.server.rest.workflow.WorkflowPermissions;
import org.apache.drill.exec.store.sys.PersistentStoreProvider;
import org.apache.drill.exec.work.WorkManager;

import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * One health signal per project for the Projects page: drifting or unmeasurable models
 * and failing workflows folded into a level, a sentence and the items behind them. It is
 * computed per requesting user, so a badge never promises a click that ends in a 403.
 */
@jakarta.ws.rs.Path("/api/v1/projects/health")
@Tag(name = "Models", description = "Aggregated project health")
@RolesAllowed(DrillUserPrincipal.AUTHENTICATED_ROLE)
public class ProjectHealthResources {

  static final String OK = "ok";
  static final String WARN = "warn";
  static final String ALERT = "alert";

  @Inject
  WorkManager workManager;

  @Inject
  DrillUserPrincipal principal;

  @Inject
  PersistentStoreProvider storeProvider;

  /** One thing wrong in a project. */
  public static class Item {
    @JsonProperty
    public String kind;
    @JsonProperty
    public String id;
    @JsonProperty
    public String label;
    @JsonProperty
    public String link;

    Item(String kind, String id, String label, String link) {
      this.kind = kind;
      this.id = id;
      this.label = label;
      this.link = link;
    }
  }

  /** The health of one project as seen by the requesting user. */
  public static class ProjectHealth {
    @JsonProperty
    public String projectId;
    @JsonProperty
    public String level = OK;
    @JsonProperty
    public String summary = "";
    @JsonProperty
    public List<Item> items = new ArrayList<>();

    ProjectHealth(String projectId) {
      this.projectId = projectId;
    }
  }

  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Project health",
      description = "Drifting models and failing workflows per project, for the requesting user")
  public List<ProjectHealth> health() {
    ModelStores modelStores = new ModelStores(storeProvider, workManager);
    // Workflows come through ModelStores, not WorkflowStores: it shares opened stores per
    // provider, which a write-disabled provider needs to return the same data everywhere.
    return build(principal.getName(), principal.isAdminUser(),
        values(ProjectResources.openStore(storeProvider, workManager).getAll()),
        values(modelStores.models().getAll()),
        values(modelStores.workflows().getAll()));
  }

  private static <V> List<V> values(Iterator<Map.Entry<String, V>> it) {
    List<V> out = new ArrayList<>();
    while (it.hasNext()) {
      out.add(it.next().getValue());
    }
    return out;
  }

  /** The aggregation proper, a pure function of what one user is allowed to see. */
  static List<ProjectHealth> build(String user, boolean admin, List<Project> projects,
      List<ModelRegistration> models, List<Workflow> workflows) {
    Map<String, Project> visible = new HashMap<>();
    List<ProjectHealth> out = new ArrayList<>();
    Map<String, ProjectHealth> byProject = new HashMap<>();
    for (Project p : projects) {
      if (p == null || p.getDeletedAt() > 0 || !WorkflowPermissions.canView(p, user, admin)) {
        continue;
      }
      visible.put(p.getId(), p);
      ProjectHealth h = new ProjectHealth(p.getId());
      byProject.put(p.getId(), h);
      out.add(h);
    }

    Map<String, Integer> alertModels = new HashMap<>();
    Map<String, Integer> warnModels = new HashMap<>();
    Map<String, Integer> failingWorkflows = new HashMap<>();

    for (ModelRegistration m : models) {
      // Models use bare canRead with no admin bypass, as ModelResources.checkProject does:
      // an admin who cannot read a project sees its workflows but not its models, so the
      // badge never counts something whose link would answer 403.
      Project p = m == null ? null : visible.get(m.projectId);
      if (p == null || !ProjectResources.canRead(p, user)) {
        continue;
      }
      String level = modelLevel(m.healthState);
      if (level == null) {
        continue;
      }
      add(byProject.get(m.projectId), level, new Item("model", m.id, m.name,
          "/projects/" + m.projectId + "/models?model=" + m.id));
      bump(ALERT.equals(level) ? alertModels : warnModels, m.projectId);
    }

    for (Workflow wf : workflows) {
      // "visible" already holds only projects this user passed canView for.
      Project p = wf == null ? null : visible.get(wf.projectId);
      if (p == null || !failing(wf)) {
        continue;
      }
      add(byProject.get(wf.projectId), ALERT, new Item("workflow", wf.id, wf.name,
          "/projects/" + wf.projectId + "/workflows/" + wf.id));
      bump(failingWorkflows, wf.projectId);
    }

    for (ProjectHealth h : out) {
      h.summary = summary(count(alertModels, h.projectId), count(warnModels, h.projectId),
          count(failingWorkflows, h.projectId));
    }
    return out;
  }

  /**
   * The level a model state contributes, or null for none. An unmonitored model is a
   * choice rather than a fault; unmeasurable states are warnings because Drill could
   * not measure, not because the model drifted.
   */
  static String modelLevel(String state) {
    if (ModelRegistration.HealthState.DRIFTING.equals(state)) {
      return ALERT;
    }
    if (ModelRegistration.HealthState.STABLE.equals(state)
        || ModelRegistration.HealthState.NOT_MONITORED.equals(state)) {
      return null;
    }
    if (ModelRegistration.HealthState.DEGRADED.equals(state)
        || ModelRegistration.HealthState.LEARNED_BASELINE.equals(state)
        || ModelRegistration.HealthState.SCHEMA_CHANGED.equals(state)
        || ModelRegistration.HealthState.FILE_MISSING.equals(state)
        || ModelRegistration.HealthState.OWNER_LOST_ACCESS.equals(state)) {
      return WARN;
    }
    // Unrecognised states contribute nothing; they must never raise an alert.
    return null;
  }

  static boolean failing(Workflow wf) {
    // A workflow the runner disabled (expired, or its owner lost project access) needs
    // attention just as a failing one does; a user-paused one is a choice, not a fault.
    boolean disabled = "expired".equals(wf.status) || "owner_lost_access".equals(wf.status);
    return "error".equals(wf.lastStatus) || disabled;
  }

  static String summary(int drifting, int attention, int failing) {
    List<String> parts = new ArrayList<>();
    if (drifting > 0) {
      parts.add(drifting + (drifting == 1 ? " model drifting" : " models drifting"));
    }
    if (attention > 0) {
      parts.add(attention + (attention == 1 ? " model needs attention" : " models need attention"));
    }
    if (failing > 0) {
      parts.add(failing + (failing == 1 ? " workflow failing" : " workflows failing"));
    }
    return String.join(", ", parts);
  }

  private static void add(ProjectHealth h, String level, Item item) {
    h.items.add(item);
    if (ALERT.equals(level) || ALERT.equals(h.level)) {
      h.level = ALERT;
    } else {
      h.level = WARN;
    }
  }

  private static void bump(Map<String, Integer> counts, String projectId) {
    counts.merge(projectId, 1, Integer::sum);
  }

  private static int count(Map<String, Integer> counts, String projectId) {
    return counts.getOrDefault(projectId, 0);
  }
}
