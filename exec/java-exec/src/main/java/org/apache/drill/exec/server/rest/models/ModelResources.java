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
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.ProjectResources.Project;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.store.StoragePluginRegistry;
import org.apache.drill.exec.store.dfs.FileSystemConfig;
import org.apache.drill.exec.store.dfs.FileSystemPlugin;
import org.apache.drill.exec.store.dfs.WorkspaceConfig;
import org.apache.drill.exec.store.sys.PersistentStore;
import org.apache.drill.exec.store.sys.PersistentStoreProvider;
import org.apache.drill.exec.work.WorkManager;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.annotation.security.RolesAllowed;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * REST API for registering PMML models against a project. A registration names the
 * model file, the query it was trained on and the saved query or workflow that scores
 * with it; later monitoring compares the two distributions and reports drift here.
 */
@jakarta.ws.rs.Path("/api/v1/models")
@Tag(name = "Models", description = "APIs for registering and monitoring PMML models")
@RolesAllowed(DrillUserPrincipal.AUTHENTICATED_ROLE)
public class ModelResources {
  private static final Logger logger = LoggerFactory.getLogger(ModelResources.class);

  @Inject
  WorkManager workManager;

  @Inject
  DrillUserPrincipal principal;

  @Inject
  PersistentStoreProvider storeProvider;

  @Inject
  StoragePluginRegistry storageRegistry;

  /** A plain {@code {"message": ...}} body, matching the project endpoints. */
  public static class MessageResponse {
    @JsonProperty
    public String message;

    public MessageResponse(String message) {
      this.message = message;
    }
  }

  // ==================== Endpoints ====================

  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "List models", description = "Lists the models registered in a project")
  public Response listModels(
      @Parameter(description = "Project ID") @QueryParam("projectId") String projectId) {
    if (isBlank(projectId)) {
      return error(Response.Status.BAD_REQUEST, "A projectId is required");
    }
    Response refusal = checkProject(projectId, false);
    if (refusal != null) {
      return refusal;
    }

    List<ModelRegistration> out = new ArrayList<>();
    for (ModelRegistration registration : stores().forProject(projectId)) {
      out.add(view(registration));
    }
    return Response.ok(out).build();
  }

  @POST
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Register model", description = "Registers a PMML model in a project")
  public Response registerModel(ModelRegistration request) {
    if (request == null || isBlank(request.projectId)) {
      return error(Response.Status.BAD_REQUEST, "A projectId is required");
    }
    if (isBlank(request.name)) {
      return error(Response.Status.BAD_REQUEST, "A model name is required");
    }
    if (isBlank(request.modelPath)) {
      return error(Response.Status.BAD_REQUEST, "A modelPath is required");
    }
    Response refusal = checkProject(request.projectId, true);
    if (refusal != null) {
      return refusal;
    }

    ModelRegistration registration = request.copy();
    registration.id = UUID.randomUUID().toString();
    registration.registeredBy = principal.getName();
    registration.registeredAt = Instant.now().toEpochMilli();
    registration.healthState = initialHealthState(registration);
    registration.driftPsi = null;
    registration.lastCheckedAt = null;
    registration.baseline = null;

    stores().models().put(registration.id, registration);
    return Response.status(Response.Status.CREATED).entity(view(registration)).build();
  }

  @GET
  @jakarta.ws.rs.Path("/{id}")
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Get model", description = "Returns one model registration")
  public Response getModel(
      @Parameter(description = "Model ID") @PathParam("id") String id) {
    ModelRegistration registration = stores().models().get(id);
    if (registration == null) {
      return error(Response.Status.NOT_FOUND, "Model not found");
    }
    Response refusal = checkProject(registration.projectId, false);
    if (refusal != null) {
      return refusal;
    }
    return Response.ok(view(registration)).build();
  }

  @PUT
  @jakarta.ws.rs.Path("/{id}")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Update model", description = "Updates a model registration")
  public Response updateModel(
      @Parameter(description = "Model ID") @PathParam("id") String id,
      ModelRegistration request) {
    ModelRegistration stored = stores().models().get(id);
    if (stored == null) {
      return error(Response.Status.NOT_FOUND, "Model not found");
    }
    Response refusal = checkProject(stored.projectId, true);
    if (refusal != null) {
      return refusal;
    }
    if (request == null) {
      return error(Response.Status.BAD_REQUEST, "A request body is required");
    }

    ModelRegistration updated = stored.copy();
    if (!isBlank(request.name)) {
      updated.name = request.name;
    }
    if (!isBlank(request.modelPath)) {
      updated.modelPath = request.modelPath;
    }
    if (request.thresholdDegraded != null) {
      updated.thresholdDegraded = request.thresholdDegraded;
    }
    if (request.thresholdDrifting != null) {
      updated.thresholdDrifting = request.thresholdDrifting;
    }

    // What the model is measured against changes what has been measured, so a new
    // training query or scoring target retires the baseline along with the drift it
    // produced rather than carrying a stale comparison forward.
    boolean rebaselined = changed(stored.trainingQuery, request.trainingQuery)
        || changed(stored.scoringTarget, request.scoringTarget);
    updated.trainingQuery = request.trainingQuery;
    updated.scoringTarget = request.scoringTarget;
    updated.scoringTargetType = request.scoringTargetType;
    if (rebaselined) {
      updated.baseline = null;
      updated.driftPsi = null;
      updated.lastCheckedAt = null;
      updated.healthState = initialHealthState(updated);
    }

    stores().models().put(id, updated);
    return Response.ok(view(updated)).build();
  }

  @DELETE
  @jakarta.ws.rs.Path("/{id}")
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Unregister model",
      description = "Removes a model registration, optionally deleting the model file")
  public Response deleteModel(
      @Parameter(description = "Model ID") @PathParam("id") String id,
      @Parameter(description = "Also delete the model file")
      @QueryParam("deleteFile") @DefaultValue("false") boolean deleteFile) {
    ModelRegistration registration = stores().models().get(id);
    if (registration == null) {
      return error(Response.Status.NOT_FOUND, "Model not found");
    }
    Response refusal = checkProject(registration.projectId, true);
    if (refusal != null) {
      return refusal;
    }

    stores().models().delete(id);

    // The file goes only when asked for: unregistering is about Drill's bookkeeping,
    // and the model file is the user's, not Drill's.
    if (deleteFile && !deleteModelFile(registration.modelPath)) {
      return Response.ok(new MessageResponse(
          "Model unregistered, but its file could not be deleted")).build();
    }
    return Response.ok(new MessageResponse("Model unregistered")).build();
  }

  // ==================== Helpers ====================

  private ModelStores stores() {
    return ModelStores.get(storeProvider, workManager);
  }

  /**
   * The health state a registration starts in. With no scoring target there is nothing
   * to compare against; with no training query the first scoring run supplies the
   * baseline instead.
   */
  static String initialHealthState(ModelRegistration registration) {
    if (isBlank(registration.scoringTarget)) {
      return ModelRegistration.HealthState.NOT_MONITORED;
    }
    if (isBlank(registration.trainingQuery)) {
      return ModelRegistration.HealthState.LEARNED_BASELINE;
    }
    return ModelRegistration.HealthState.STABLE;
  }

  /**
   * The copy handed back to a caller. A model file that no longer resolves reports
   * {@code file-missing} here and only here: the stored state is left as it was, so a
   * file that comes back goes on reporting what monitoring last measured.
   */
  private ModelRegistration view(ModelRegistration registration) {
    ModelRegistration copy = registration.copy();
    if (!modelFileExists(registration.modelPath)) {
      copy.healthState = ModelRegistration.HealthState.FILE_MISSING;
    }
    return copy;
  }

  /** Null unless the project is missing, trashed or out of the caller's reach. */
  private Response checkProject(String projectId, boolean needWrite) {
    PersistentStore<Project> store =
        ProjectResources.openStore(storeProvider, workManager);
    Project project = projectId == null ? null : store.get(projectId);
    if (project == null || project.getDeletedAt() > 0) {
      return error(Response.Status.NOT_FOUND, "Project not found");
    }
    String user = principal.getName();
    if (needWrite) {
      if (!ProjectResources.canWrite(project, user)) {
        return error(Response.Status.FORBIDDEN,
            "You do not have write access to this project");
      }
    } else if (!ProjectResources.canRead(project, user)) {
      return error(Response.Status.FORBIDDEN, "You do not have access to this project");
    }
    return null;
  }

  // ==================== Model file resolution ====================

  /** A model path resolved to a file system and a path inside its workspace. */
  private static final class ModelFile {
    private final FileSystem fs;
    private final Path path;

    ModelFile(FileSystem fs, Path path) {
      this.fs = fs;
      this.path = path;
    }
  }

  private boolean modelFileExists(String modelPath) {
    try {
      ModelFile file = resolve(modelPath);
      return file != null && file.fs.exists(file.path);
    } catch (Exception e) {
      logger.debug("Cannot check model file {}: {}", modelPath, e.getMessage());
      return false;
    }
  }

  private boolean deleteModelFile(String modelPath) {
    try {
      ModelFile file = resolve(modelPath);
      return file != null && file.fs.delete(file.path, false);
    } catch (Exception e) {
      logger.warn("Failed to delete model file {}: {}", modelPath, e.getMessage());
      return false;
    }
  }

  /**
   * Resolves {@code plugin.workspace.`path`} (or {@code plugin.`path`} for the default
   * workspace) to a file, in the same shape {@code predict()} accepts. Null when the
   * plugin is absent, is not a file system plugin, or the name resolves outside its
   * workspace.
   */
  private ModelFile resolve(String modelPath) throws Exception {
    if (isBlank(modelPath)) {
      return null;
    }
    String clean = modelPath.replace("`", "").trim();
    String[] parts = clean.split("\\.", 3);
    Object plugin = storageRegistry.getPlugin(parts[0]);
    if (!(plugin instanceof FileSystemPlugin)) {
      return null;
    }
    FileSystemPlugin fsPlugin = (FileSystemPlugin) plugin;
    FileSystemConfig fsConfig = (FileSystemConfig) fsPlugin.getConfig();
    Map<String, WorkspaceConfig> workspaces = fsConfig.getWorkspaces();

    String location = null;
    String fileName;
    if (parts.length == 3 && workspaces != null && workspaces.containsKey(parts[1])) {
      location = workspaces.get(parts[1]).getLocation();
      fileName = parts[2];
    } else {
      fileName = clean.substring(Math.min(clean.length(), parts[0].length() + 1));
      WorkspaceConfig defaultWorkspace = workspaces == null ? null : workspaces.get("default");
      if (defaultWorkspace != null) {
        location = defaultWorkspace.getLocation();
      }
    }
    if (isBlank(fileName)) {
      return null;
    }

    Path base = new Path(new Path(fsConfig.getConnection()),
        isBlank(location) ? "/" : location);
    Path target = new Path(base, fileName);
    // The same confinement predict() applies: a name that climbs out of its workspace
    // is not a model this registration may read, let alone delete.
    if (!insideBase(base, target)) {
      return null;
    }
    FileSystem fs = FileSystem.get(URI.create(fsConfig.getConnection()), fsPlugin.getFsConf());
    return new ModelFile(fs, target);
  }

  private static boolean insideBase(Path base, Path target) {
    String baseUri = base.toUri().normalize().toString();
    String targetUri = target.toUri().normalize().toString();
    if (!baseUri.endsWith("/")) {
      baseUri = baseUri + "/";
    }
    return targetUri.startsWith(baseUri) && targetUri.length() > baseUri.length();
  }

  private static boolean isBlank(String s) {
    return s == null || s.trim().isEmpty();
  }

  private static boolean changed(String before, String after) {
    return before == null ? after != null : !before.equals(after);
  }

  private static Response error(Response.Status status, String message) {
    return Response.status(status).entity(new MessageResponse(message)).build();
  }
}
