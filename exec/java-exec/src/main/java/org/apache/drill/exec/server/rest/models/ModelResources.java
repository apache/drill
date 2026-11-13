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
import org.apache.drill.exec.ExecConstants;
import org.apache.drill.exec.server.rest.ProjectResources;
import org.apache.drill.exec.server.rest.ProjectResources.Project;
import org.apache.drill.exec.server.rest.auth.DrillUserPrincipal;
import org.apache.drill.exec.store.SchemaFactory;
import org.apache.drill.exec.store.StoragePluginRegistry;
import org.apache.drill.exec.store.dfs.FileSystemConfig;
import org.apache.drill.exec.store.dfs.FileSystemPlugin;
import org.apache.drill.exec.store.dfs.WorkspaceConfig;
import org.apache.drill.exec.store.sys.PersistentStore;
import org.apache.drill.exec.store.sys.PersistentStoreProvider;
import org.apache.drill.exec.util.ImpersonationUtil;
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

import java.io.IOException;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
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

  /** The body of a re-baseline request; an absent query means the stored training query. */
  public static class RebaselineRequest {
    @JsonProperty
    public String query;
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
    Response badThresholds =
        checkThresholds(request.thresholdDegraded, request.thresholdDrifting);
    if (badThresholds != null) {
      return badThresholds;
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
    // Everything monitoring owns is cleared, whatever the body said: a planted
    // alertedState of "drifting" would latch the first real drift alert off, and a
    // planted driftByFeature would paint a per-feature table out of numbers nothing
    // measured. The first check fills all of them in.
    registration.driftPsi = null;
    registration.driftByFeature = null;
    registration.lastCheckedAt = null;
    registration.alertedState = null;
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
    // PUT replaces the registration rather than patching it: every editable field is
    // taken from the request, so an omitted one clears. That makes the required fields
    // required here too, and a body that sends only some of them is refused rather than
    // silently dropping the rest.
    if (isBlank(request.name)) {
      return error(Response.Status.BAD_REQUEST, "A model name is required");
    }
    if (isBlank(request.modelPath)) {
      return error(Response.Status.BAD_REQUEST, "A modelPath is required");
    }
    Response badThresholds =
        checkThresholds(request.thresholdDegraded, request.thresholdDrifting);
    if (badThresholds != null) {
      return badThresholds;
    }

    ModelRegistration updated = stored.copy();
    updated.name = request.name;
    updated.modelPath = request.modelPath;
    updated.thresholdDegraded = request.thresholdDegraded;
    updated.thresholdDrifting = request.thresholdDrifting;

    // What the model is measured against changes what has been measured, so a new
    // training query or scoring target retires the baseline along with the drift it
    // produced rather than carrying a stale comparison forward.
    // scoringTargetType counts: the same id read as a workflow rather than a saved query
    // resolves to different SQL, so it changes what is monitored just as the id does.
    boolean rebaselined = changed(stored.trainingQuery, request.trainingQuery)
        || changed(stored.scoringTarget, request.scoringTarget)
        || changed(stored.scoringTargetType, request.scoringTargetType);
    updated.trainingQuery = request.trainingQuery;
    updated.scoringTarget = request.scoringTarget;
    updated.scoringTargetType = request.scoringTargetType;
    if (rebaselined) {
      // The series is not cleared with the baseline: its points are what was measured,
      // and a reader needs to see where the reference changed rather than finding the
      // history silently shortened. The marker is the one a re-baseline leaves.
      DriftMonitor.markBaselineRetired(stores(), id, retirementReason(stored, request));
      updated.baseline = null;
      updated.driftPsi = null;
      updated.driftByFeature = null;
      updated.lastCheckedAt = null;
      updated.alertedState = null;
      updated.healthState = initialHealthState(updated);
      // Monitoring executes the SQL named here as registeredBy, so whoever changes what
      // is read becomes who it is read as. Otherwise any project writer could plant a
      // query that then runs with the registering user's access.
      updated.registeredBy = principal.getName();
    }

    stores().models().put(id, updated);
    return Response.ok(view(updated)).build();
  }

  @GET
  @jakarta.ws.rs.Path("/{id}/drift")
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Get drift history",
      description = "Returns the model's drift series, oldest point first")
  public Response getDriftSeries(
      @Parameter(description = "Model ID") @PathParam("id") String id) {
    ModelRegistration registration = stores().models().get(id);
    if (registration == null) {
      return error(Response.Status.NOT_FOUND, "Model not found");
    }
    Response refusal = checkProject(registration.projectId, false);
    if (refusal != null) {
      return refusal;
    }
    DriftSeries series = stores().driftSeries().get(id);
    // A model that has never been checked has an empty history, not a missing one.
    return Response.ok(series != null ? series : new DriftSeries(id)).build();
  }

  @POST
  @jakarta.ws.rs.Path("/{id}/check")
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Check model drift",
      description = "Profiles the model's scoring target and records the drift it finds")
  public Response checkModel(
      @Parameter(description = "Model ID") @PathParam("id") String id) {
    ModelRegistration registration = stores().models().get(id);
    if (registration == null) {
      return error(Response.Status.NOT_FOUND, "Model not found");
    }
    Response refusal = checkProject(registration.projectId, true);
    if (refusal != null) {
      return refusal;
    }
    try {
      return Response.ok(view(DriftMonitor.forServer(stores()).check(registration))).build();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return error(Response.Status.SERVICE_UNAVAILABLE, "The drift check was interrupted");
    } catch (Exception e) {
      logger.warn("Drift check failed for model {}", id, e);
      return error(Response.Status.BAD_REQUEST, "Could not check this model: " + e.getMessage());
    }
  }

  @POST
  @jakarta.ws.rs.Path("/{id}/rebaseline")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Operation(summary = "Re-baseline model",
      description = "Recaptures the model's baseline from a query, defaulting to its training query")
  public Response rebaselineModel(
      @Parameter(description = "Model ID") @PathParam("id") String id,
      RebaselineRequest request) {
    ModelRegistration registration = stores().models().get(id);
    if (registration == null) {
      return error(Response.Status.NOT_FOUND, "Model not found");
    }
    Response refusal = checkProject(registration.projectId, true);
    if (refusal != null) {
      return refusal;
    }
    String query = request == null ? null : request.query;
    try {
      return Response.ok(view(DriftMonitor.forServer(stores())
          .rebaseline(registration, query, principal.getName()))).build();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return error(Response.Status.SERVICE_UNAVAILABLE, "The re-baseline was interrupted");
    } catch (Exception e) {
      logger.warn("Re-baseline failed for model {}", id, e);
      return error(Response.Status.BAD_REQUEST,
          "Could not re-baseline this model: " + e.getMessage());
    }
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
    // The history goes with the registration. Model ids are not reused, so a series left
    // behind is unreachable: nothing can read it and no later registration can claim it.
    try {
      stores().driftSeries().delete(id);
    } catch (Exception e) {
      logger.warn("Unregistered model {} but could not drop its drift series: {}",
          id, e.getMessage());
    }

    // The file goes only when asked for: unregistering is about Drill's bookkeeping,
    // and the model file is the user's, not Drill's.
    if (deleteFile) {
      String why = deleteModelFile(registration.modelPath);
      if (why != null) {
        return Response.ok(new MessageResponse(
            "Model unregistered, but its file was not deleted: " + why)).build();
      }
    }
    return Response.ok(new MessageResponse("Model unregistered")).build();
  }

  // ==================== Helpers ====================

  private ModelStores stores() {
    return new ModelStores(storeProvider, workManager);
  }

  /**
   * Null unless this threshold pair would break the bands a check reads them as. A
   * degraded threshold at or above the drifting one deletes the degraded band, and a
   * threshold that is not a finite number makes every comparison in
   * {@code DriftStats.stateFor} false, so the model reports {@code stable} at any PSI.
   *
   * <p>Each null is replaced by the shipped default it stands for, since one override
   * must be checked against the other's effective value. {@code NaN} is reachable
   * through Jackson's string form ({@code "NaN"}), and the finiteness test covers the
   * bare token too if a mapper is ever configured to accept it.
   */
  private static Response checkThresholds(Double degraded, Double drifting) {
    Response bad = checkThreshold("thresholdDegraded", degraded);
    if (bad == null) {
      bad = checkThreshold("thresholdDrifting", drifting);
    }
    if (bad != null) {
      return bad;
    }
    double degradedAt = degraded != null ? degraded : DriftStats.DEFAULT_DEGRADED_AT;
    double driftingAt = drifting != null ? drifting : DriftStats.DEFAULT_DRIFTING_AT;
    if (degradedAt >= driftingAt) {
      return error(Response.Status.BAD_REQUEST, "thresholdDegraded (" + degradedAt
          + ") must be below thresholdDrifting (" + driftingAt
          + "), or the model has no degraded band; a null threshold means the shipped default");
    }
    return null;
  }

  private static Response checkThreshold(String name, Double value) {
    if (value != null && (!Double.isFinite(value) || value < 0)) {
      return error(Response.Status.BAD_REQUEST,
          name + " must be a finite number of at least 0");
    }
    return null;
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
   * The copy handed back to a caller.
   *
   * <p>A model file that no longer resolves reports {@code file-missing} over whatever
   * the record says, so the Models tab says so the moment the file goes. A drift check
   * writes the same state into the store, which is how the project health badge and the
   * diagnosis endpoint see it; this overlay is on top of that, not instead of it, and a
   * file that comes back goes on reporting what monitoring last measured.
   *
   * <p>The baseline's feature profiles are withheld. A baseline carries each categorical
   * feature's literal top-50 values and each numeric feature's real minimum and maximum,
   * derived from a training query a project <em>writer</em> supplied and ran with their
   * own access; handing that to every project reader profiles a table a viewer may not be
   * able to select from. The row count and the capture time are kept, which is all the
   * detail panel shows, and it keeps up to ~100&nbsp;KB per model out of a list response.
   * Nothing is lost by it: {@code PUT} ignores a request's baseline and builds from the
   * stored copy, so a client has nothing to send back.
   */
  private ModelRegistration view(ModelRegistration registration) {
    ModelRegistration copy = registration.copy();
    if (!modelFileExists(registration.modelPath)) {
      copy.healthState = ModelRegistration.HealthState.FILE_MISSING;
    }
    if (copy.baseline != null) {
      // A fresh holder: copy() shares the stored Baseline, which the comparison needs.
      copy.baseline = new Baseline(null, copy.baseline.rowCount, copy.baseline.capturedAt);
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

  /** A model path resolved to a file inside a workspace of a file system plugin. */
  private static final class ModelFile {
    private final FileSystemPlugin plugin;
    private final FileSystemConfig config;
    private final Path path;
    /** True only when the name resolved through a workspace marked writable. */
    private final boolean writable;

    ModelFile(FileSystemPlugin plugin, FileSystemConfig config, Path path, boolean writable) {
      this.plugin = plugin;
      this.config = config;
      this.path = path;
      this.writable = writable;
    }
  }

  private boolean modelFileExists(String modelPath) {
    return modelFileExists(storageRegistry, workManager, principal.getName(), modelPath);
  }

  /**
   * Whether a model file still resolves to something that is there. Shared with
   * {@link DriftMonitor}, which writes the answer into the stored state, and with
   * {@link DiagnosisResources}, which asks on a click: the model file's semantics live
   * here, and three places deciding separately what {@code file-missing} means is how
   * the state ended up unreachable from two of them.
   */
  static boolean modelFileExists(StoragePluginRegistry registry, WorkManager workManager,
      String user, String modelPath) {
    ModelFile file = resolve(registry, modelPath);
    if (file == null) {
      return false;
    }
    return asUser(workManager, user, () -> fileSystem(file).exists(file.path),
        "check", modelPath);
  }

  /**
   * Deletes a model file, but only through a workspace the configuration marks writable
   * and only as the calling user: deleting is the one thing this resource does to a file,
   * and nothing here may reach a file its caller could not reach themselves.
   *
   * @return null when the file was deleted, otherwise why it was not. A refusal (the
   *     path does not resolve, the workspace is read-only) is a configuration fact the
   *     caller can act on and is named as such; a delete that failed is not, and says
   *     only that it failed, since file system messages carry server-side paths.
   */
  private String deleteModelFile(String modelPath) {
    ModelFile file = resolve(storageRegistry, modelPath);
    if (file == null) {
      logger.warn("Refusing to delete model file {}: it does not resolve inside a workspace",
          modelPath);
      return "its path does not resolve inside a workspace";
    }
    if (!file.writable) {
      logger.warn("Refusing to delete model file {}: its workspace is not writable", modelPath);
      return "its workspace is read-only";
    }
    boolean deleted = asUser(workManager, principal.getName(),
        () -> fileSystem(file).delete(file.path, false), "delete", modelPath);
    return deleted ? null : "the delete failed; see the Drillbit log";
  }

  /**
   * Runs a file system action as the calling user when impersonation is on, and as the
   * Drillbit's own user when it is off, matching {@code predict()} and the project file
   * endpoints. False on any failure; the detail stays in the log, since file system
   * messages carry server-side paths.
   */
  private static boolean asUser(WorkManager workManager, String user,
      PrivilegedExceptionAction<Boolean> action, String what, String modelPath) {
    try {
      if (workManager.getContext().getConfig().getBoolean(ExecConstants.IMPERSONATION_ENABLED)) {
        return ImpersonationUtil.createProxyUgi(user).doAs(action);
      }
      return action.run();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } catch (Exception e) {
      logger.warn("Failed to {} model file {}: {}", what, modelPath, e.getMessage());
      return false;
    }
  }

  /**
   * Opened inside the {@code doAs} by its callers: {@link FileSystem} instances are
   * cached per UGI, so resolving one outside would hand back the process user's.
   */
  private static FileSystem fileSystem(ModelFile file) throws IOException {
    return FileSystem.get(URI.create(file.config.getConnection()), file.plugin.getFsConf());
  }

  /**
   * Resolves {@code plugin.workspace.`path`} (or {@code plugin.`path`} for the default
   * workspace) to a file, under the same contract {@code predict()} enforces in
   * {@code MLUtils.getFullFilePath}: the name is confined to its workspace, and where no
   * workspace location applies it must be relative and must not climb out of the folder
   * it starts in. Null when the plugin is absent, is not a file system plugin, or the
   * name does not resolve to a file inside its workspace.
   */
  private static ModelFile resolve(StoragePluginRegistry registry, String modelPath) {
    if (isBlank(modelPath)) {
      return null;
    }
    String clean = modelPath.replace("`", "").trim();
    String[] parts = clean.split("\\.", 3);
    Object plugin;
    try {
      plugin = registry.getPlugin(parts[0]);
    } catch (Exception e) {
      logger.debug("Cannot resolve storage plugin for model {}: {}", modelPath, e.getMessage());
      return null;
    }
    if (!(plugin instanceof FileSystemPlugin)) {
      return null;
    }
    FileSystemPlugin fsPlugin = (FileSystemPlugin) plugin;
    FileSystemConfig fsConfig = (FileSystemConfig) fsPlugin.getConfig();
    Map<String, WorkspaceConfig> workspaces = fsConfig.getWorkspaces();

    WorkspaceConfig workspace = null;
    String fileName;
    if (parts.length == 3 && workspaces != null && workspaces.containsKey(parts[1])) {
      workspace = workspaces.get(parts[1]);
      fileName = parts[2];
    } else {
      // plugin.path, where the path itself may contain dots.
      fileName = clean.substring(Math.min(clean.length(), parts[0].length() + 1));
      workspace = workspaces == null ? null : workspaces.get(SchemaFactory.DEFAULT_WS_NAME);
    }
    if (isBlank(fileName)) {
      return null;
    }

    String location = workspace == null ? null : workspace.getLocation();
    Path base;
    if (isBlank(location)) {
      // No workspace location applies: the storage root is not a workspace, so the name
      // must be relative and may not climb. Without this an absolute name such as
      // "dfs.`/etc/passwd`" would resolve against the connection root and pass.
      if (!isConfinedRelative(fileName)) {
        return null;
      }
      base = new Path(fsConfig.getConnection());
    } else {
      base = new Path(new Path(fsConfig.getConnection()), location);
    }

    Path target = resolveInside(base, fileName);
    if (target == null) {
      return null;
    }
    return new ModelFile(fsPlugin, fsConfig, target,
        workspace != null && workspace.isWritable());
  }

  /** A name usable where no workspace root confines it: relative and non-climbing. */
  private static boolean isConfinedRelative(String fileName) {
    Path name = path(fileName);
    if (name == null || fileName.startsWith("/") || name.isAbsolute()) {
      return false;
    }
    String normalized = name.toUri().normalize().getPath();
    return !normalized.isEmpty() && !normalized.equals("..") && !normalized.startsWith("../");
  }

  /**
   * The path of {@code name} inside {@code dir}, or null when it lands outside or back on
   * the folder itself. The prefix test is trailing-slash aware so a workspace at the
   * storage root works, and a climbing segment left behind by normalising a root-anchored
   * path ({@code /..} normalises to itself) is refused outright.
   */
  private static Path resolveInside(Path dir, String name) {
    Path target;
    try {
      target = new Path(dir, name);
    } catch (IllegalArgumentException e) {
      return null;
    }
    String dirUri = stripEmptyAuthority(dir.toUri().normalize().toString());
    String prefix = dirUri.endsWith("/") ? dirUri : dirUri + "/";
    String targetUri = stripEmptyAuthority(target.toUri().normalize().toString());
    if (targetUri.endsWith("/..") || targetUri.contains("/../")) {
      return null;
    }
    if (!targetUri.startsWith(prefix) || targetUri.length() == prefix.length()) {
      return null;
    }
    return new Path(target.toUri().normalize());
  }

  /**
   * Drops an empty URI authority, so a workspace written as {@code file:///data} compares
   * against the {@code file:/data/...} form that resolving a name against it produces.
   */
  private static String stripEmptyAuthority(String uri) {
    return uri.replaceFirst("^([a-zA-Z][a-zA-Z0-9+.-]*):///", "$1:/");
  }

  private static Path path(String name) {
    try {
      return new Path(name);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static boolean isBlank(String s) {
    return s == null || s.trim().isEmpty();
  }

  /**
   * Which edit retired the baseline, for the marker point. Any project reader can fetch
   * the series, so it names the fields that changed and never their values.
   */
  private static String retirementReason(ModelRegistration stored, ModelRegistration request) {
    List<String> fields = new ArrayList<>();
    if (changed(stored.trainingQuery, request.trainingQuery)) {
      fields.add("training query");
    }
    if (changed(stored.scoringTarget, request.scoringTarget)
        || changed(stored.scoringTargetType, request.scoringTargetType)) {
      fields.add("scoring target");
    }
    return "The " + String.join(" and the ", fields)
        + " changed, so the baseline was retired; the points before this one were measured"
        + " against it";
  }

  private static boolean changed(String before, String after) {
    return before == null ? after != null : !before.equals(after);
  }

  private static Response error(Response.Status status, String message) {
    return Response.status(status).entity(new MessageResponse(message)).build();
  }
}
