# Model Management Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a project register PMML models, watch them for input drift, and surface a drifting model or a broken workflow on the project card with a Prospector diagnosis one click away.

**Architecture:** A new `rest/models` package holds the registration record, its persistent stores, the PSI computation, and a drift monitor that reuses `WorkflowRunner`'s existing server-side query executor to profile the scoring query's input on a schedule. The React SPA gains a `ProjectModelsPage` behind a new `models` route and a health badge on the Projects page tile. `contrib/ml` is not touched — `predict()` stays exactly as it is.

**Tech Stack:** Java 8 / Jersey / Jackson / `PersistentStore`; React 18 + TypeScript + AntD + TanStack Query; Vitest + Testing Library; JUnit 4 + `BaseTest`.

**Spec:** [docs/superpowers/specs/2026-11-13-model-management-design.md](../specs/2026-11-13-model-management-design.md)

**Out of scope for this plan:** Prospector's model-creation tool and Retrain's fitting-script linkage. Both are blocked on Groups B and C of [the Prospector scripts design](../specs/2026-11-12-prospector-scripts-design.md). Retrain ships as a disabled button with a tooltip.

## Global Constraints

- Every new source file (Java, TS, TSX, CSS) carries the Apache 2.0 licence header.
- After any change under `exec/java-exec`, run `mvn checkstyle:check -pl exec/java-exec`. All `if` statements use braces; no unused imports.
- Every new Java test class extends `org.apache.drill.test.BaseTest` (enforced by `TestforBaseTestInheritance`).
- Commit messages are imperative. Do **not** add Claude as a co-author.
- Drift thresholds, shipped as defaults with no setup: PSI < 0.1 → `stable`; 0.1 ≤ PSI < 0.25 → `degraded`; PSI ≥ 0.25 → `drifting`.
- Persistent-store values must stay under 1 MB — the ZooKeeper-backed store's cap. Baselines are bucket counts, never raw rows.
- `predict()` and `contrib/ml` are not modified by any task in this plan.
- New REST resources live under `org.apache.drill.exec.server.rest.models` and follow `ProjectResources`' `@Inject DrillUserPrincipal` + `PersistentStoreProvider` pattern.
- Permission helpers already exist: `ProjectResources.canRead/canWrite/canAdminister(Project, String user)`. Use them; do not write new ones.
- Docs go in `docs/dev/`, never in source directories.

## Review Focus

Failure modes the spec implies that no task's happy path exercises. Each has its test pinned to the task that owns the code.

1. **A feature present at training but absent from the live profile** (column renamed or dropped). PSI over a missing feature must not divide by zero or throw — the model goes to a `schema-changed` state naming the column. *Task 2.*
2. **A baseline captured from an empty result set.** Registering against a query that returns no rows must be refused at registration, not stored as a baseline every future profile drifts from. *Task 2.*
3. **A registration whose model file has been deleted.** The list must render `file-missing` rather than erroring or showing a stale green pill. *Task 1.*
4. **A project card badge computed for the wrong user.** The response must be built per requesting caller: a project the caller cannot read contributes nothing at all, so the badge never reports on something they cannot open. (`WorkflowPermissions.canView` is project-level read, so a workflow is never hidden *inside* a readable project — the project filter is the whole exclusion.) *Task 4.*
5. **Repeated drift at the same level.** Crossing into `drifting` emails once; staying drifted across many profile runs emails no further. *Task 3.*

---

### Task 1: Model registration — record, stores, CRUD

**Files:**
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/ModelRegistration.java`
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/Baseline.java`
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/ModelStores.java`
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/ModelResources.java`
- Modify: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/ProjectResources.java` (purge drops the project's model registrations)
- Test: `exec/java-exec/src/test/java/org/apache/drill/exec/server/rest/models/TestModelResources.java`

**Interfaces:**
- Consumes: `ProjectResources.Project`, `ProjectResources.canRead/canWrite`, `PersistentStoreProvider`.
- Produces:
  - `ModelRegistration` — public fields: `String id, projectId, name, modelPath, trainingQuery, scoringTarget, scoringTargetType, registeredBy; long registeredAt; String healthState; Double driftPsi; Long lastCheckedAt; Double thresholdDegraded, thresholdDrifting; Baseline baseline;`
  - `ModelRegistration.HealthState` constants: `"stable"`, `"degraded"`, `"drifting"`, `"learned-baseline"`, `"not-monitored"`, `"schema-changed"`, `"file-missing"`.
  - `Baseline` — `Map<String, FeatureProfile> features; long rowCount; long capturedAt;` and `Baseline.FeatureProfile` — `List<Double> edges; List<Long> counts;` for numeric features, or `Map<String, Long> categories;` for string features, exactly one non-null. Task 1 creates the type as a Jackson holder; Task 2 computes into it.
  - `ModelStores.models()` → `PersistentStore<ModelRegistration>` over key `drill.sqllab.models`.
  - REST under `/api/v1/models`: `GET ?projectId=`, `POST`, `GET /{id}`, `PUT /{id}`, `DELETE /{id}?deleteFile=true|false`.

- [ ] **Step 1: Write the failing tests** in `TestModelResources`:

```java
registerStoresTheRegistration()           // POST returns an id; GET /{id} round-trips name, modelPath, trainingQuery
registerWithoutScoringTargetIsNotMonitored()  // scoringTarget == null → healthState "not-monitored"
registerWithoutTrainingQueryUsesLearnedBaseline() // trainingQuery == null → healthState "learned-baseline"
listFiltersByProject()                    // GET ?projectId=p1 excludes a model registered under p2
viewerCannotRegister()                    // canWrite false → 403, store unchanged
viewerCanList()                           // canRead true → 200
deleteUnregistersAndLeavesFileByDefault() // deleteFile omitted → store entry gone, file still present
missingModelFileReportsFileMissing()      // registration whose modelPath does not resolve → healthState "file-missing" in GET and list (Review Focus 3)
deletingProjectRemovesItsRegistrations()  // project purge drops its models from the store and leaves the files alone
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mvn test -pl exec/java-exec -Dtest=TestModelResources`
Expected: compile failure — `ModelRegistration` does not exist.

- [ ] **Step 3: Write `Baseline` and `ModelRegistration`** with the fields above, Jackson-annotated the way `ProjectResources.DatasetRef` is (`@JsonProperty` fields, a no-arg constructor and a `@JsonCreator` constructor).

- [ ] **Step 4: Write `ModelStores`**, following `WorkflowStores`: a `ConcurrentHashMap` of open stores, `PersistentStoreConfig.newJacksonBuilder`, one accessor per store.

- [ ] **Step 5: Write `ModelResources`** at `@Path("/api/v1/models")`. Health state at registration: `not-monitored` with no `scoringTarget`, else `learned-baseline` with no `trainingQuery`, else `stable`. On read, a registration whose `modelPath` does not resolve through `StoragePluginRegistry` reports `file-missing` without overwriting the stored state. Permission gate: `canRead` for GET, `canWrite` for POST/PUT/DELETE. Hook registration cleanup into `ProjectResources`' purge path, so deleting a project drops its registrations and leaves the model files alone.

- [ ] **Step 6: Run the tests**

Run: `mvn test -pl exec/java-exec -Dtest=TestModelResources`
Expected: PASS, 9 tests.

- [ ] **Step 7: Checkstyle and commit**

```bash
mvn checkstyle:check -pl exec/java-exec
git add exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models exec/java-exec/src/test/java/org/apache/drill/exec/server/rest/models
git commit -m "Add model registration records, stores and CRUD"
```

---

### Task 2: Feature profiles and PSI

**Files:**
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/DriftStats.java`
- Test: `exec/java-exec/src/test/java/org/apache/drill/exec/server/rest/models/TestDriftStats.java`

**Interfaces:**
- Consumes: `Baseline` and `Baseline.FeatureProfile` from Task 1.
- Produces:
  - `static Baseline DriftStats.captureBaseline(List<Map<String, Object>> rows, int numericBuckets)` — captures a reference distribution. Numeric features get `numericBuckets` equal-width buckets between observed min and max; string features get one bucket per distinct value, capped at `MAX_CATEGORIES = 50` with the remainder folded into `OTHER_CATEGORY = "__other__"`. **Baseline capture only** — see `profileAgainst`.
  - `static Baseline DriftStats.profileAgainst(List<Map<String, Object>> rows, Baseline reference)` — profiles current rows onto the reference's own bucket edges and retained category keys, so the two are comparable bucket for bucket. **Every current profile must be built with this**, never with `captureBaseline`: re-deriving edges from the current min/max would re-bin a fully shifted distribution onto its own range and score about 0 PSI, silently reporting a drifted model as stable.
  - `static List<String> DriftStats.missingFeatures(Baseline baseline, Baseline current)` — baseline features the current profile has no comparable counterpart for, whether absent or retyped.
  - `static double DriftStats.psi(FeatureProfile baseline, FeatureProfile current)`
  - `static Map<String, Double> DriftStats.psiByFeature(Baseline baseline, Baseline current)`
  - `static String DriftStats.stateFor(double psi, double degradedAt, double driftingAt)` → one of the `HealthState` constants.
  - `static final int DriftStats.DEFAULT_BUCKETS = 10;`

- [ ] **Step 1: Write the failing tests** in `TestDriftStats`:

```java
identicalProfilesHaveZeroPsi()            // psi(p, p) == 0.0, within 1e-9
shiftedNumericProfileExceedsDriftThreshold()  // all mass moved one bucket right → psi > 0.25
smallShiftLandsInDegradedBand()           // psi between 0.1 and 0.25 → stateFor returns "degraded"
emptyBucketsDoNotProduceInfinity()        // a bucket with 0 in one profile and >0 in the other → psi finite
categoricalPsiCountsNewCategory()         // a category absent from the baseline contributes finite PSI
stateForUsesConventionalCutoffs()         // 0.05 → "stable"; 0.15 → "degraded"; 0.40 → "drifting"
missingFeatureIsReportedNotThrown()       // feature in baseline absent from current → psiByFeature omits it and DriftStats.missingFeatures() names it (Review Focus 1)
profileOfEmptyRowsIsRejected()            // profile(List.of(), 10) throws IllegalArgumentException (Review Focus 2)
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mvn test -pl exec/java-exec -Dtest=TestDriftStats`
Expected: compile failure — `DriftStats` does not exist.

- [ ] **Step 3: Write `DriftStats`.** PSI per bucket is `(c - b) * ln(c / b)` over proportions, summed. A zero proportion is floored at a **half-observation floor, `0.5 / total` for that side**, itself bounded below by `1e-12` so an all-empty side stays finite. A fixed floor saturates: at 10 buckets, one empty baseline bucket against 10% of current mass would contribute 1.151 on its own, 4.6x the drifting threshold, which turns PSI into a near-binary detector and voids the conventional 0.1/0.25 bands. The relative floor scales with what the baseline could actually know — 0.917 at 48,210 rows, 0.360 at 200. `profile` rejects an empty row list with `IllegalArgumentException`, so a baseline is never captured from nothing. A baseline feature with no counterpart in the current profile is collected into `missingFeatures()` rather than scored.

- [ ] **Step 4: Run the tests**

Run: `mvn test -pl exec/java-exec -Dtest=TestDriftStats`
Expected: PASS, 8 tests.

- [ ] **Step 5: Checkstyle and commit**

```bash
mvn checkstyle:check -pl exec/java-exec
git commit -am "Add feature profiles and PSI drift computation"
```

---

### Task 3: The drift monitor

**Files:**
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/DriftMonitor.java`
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/DriftSeries.java`
- Modify: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/ModelStores.java` (add `driftSeries()` → `PersistentStore<DriftSeries>` over key `drill.sqllab.model_drift`)
- Modify: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/ModelResources.java` (add `POST /{id}/rebaseline` and `POST /{id}/check`)
- Test: `exec/java-exec/src/test/java/org/apache/drill/exec/server/rest/models/TestDriftMonitor.java`

**Interfaces:**
- Consumes: `DriftStats.captureBaseline/profileAgainst/psi/psiByFeature/stateFor/missingFeatures/DEFAULT_BUCKETS`, `Baseline`, `ModelStores`, `ModelRegistration`.
- Produces:
  - `DriftSeries` — `String modelId; List<Point> points;` where `Point` is `long at; double psi; String state;`
  - `DriftMonitor.check(ModelRegistration m)` → `ModelRegistration` with `driftPsi`, `healthState`, `lastCheckedAt` updated and a point appended to the series.
  - `DriftMonitor.rebaseline(ModelRegistration m, String query)` → re-profiles from `query` and replaces `m.baseline`, recording `capturedAt`.
  - Query execution goes through the same server-side path `WorkflowRunner` uses — `RestQueryRunner` driven as the registration's `registeredBy` user — so profiling honours impersonation.

- [ ] **Step 1: Write the failing tests** in `TestDriftMonitor`:

```java
checkStoresPsiAndState()                  // a drifted profile sets healthState "drifting" and appends one series point
checkAppendsToSeriesWithoutLosingHistory() // three checks → three points, oldest first
crossingIntoDriftingSendsOneEmail()       // stable → drifting sends one mail
stayingDriftedSendsNoFurtherEmail()       // drifting → drifting sends none (Review Focus 5)
recoveringAndDriftingAgainSendsAgain()    // drifting → stable → drifting sends a second mail
learnedBaselineIsCapturedOnFirstCheck()   // registration with no trainingQuery: first check stores the baseline and reports "learned-baseline", second check scores against it
rebaselineReplacesBaselineAndRecordsActor() // capturedAt and registeredBy updated; series gets a re-baseline marker point
missingFeatureSetsSchemaChanged()         // profile missing a baseline feature → healthState "schema-changed" naming the column (Review Focus 1)
perModelThresholdOverridesDefaults()      // thresholdDrifting 0.5 → a PSI of 0.40 reports "degraded", not "drifting"
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mvn test -pl exec/java-exec -Dtest=TestDriftMonitor`
Expected: compile failure — `DriftMonitor` does not exist.

- [ ] **Step 3: Write `DriftMonitor`.** `check` resolves the model's `scoringTarget` to SQL, runs it as the registering user, profiles the result, and compares against the baseline. The email goes out only on a transition **into** `drifting` from any other state — compare the state you are about to store against the one already stored, and send only when the new one is `drifting` and the old one was not. Send through the same SMTP path `EmailAction` uses (`WorkflowServices.sendMail`), to the registration's `registeredBy`.

- [ ] **Step 4: Add `POST /{id}/rebaseline`** (body: `{"query": "..."}`, defaults to the stored `trainingQuery`) and `POST /{id}/check` to `ModelResources`, both gated on `canWrite`.

- [ ] **Step 5: Run the tests**

Run: `mvn test -pl exec/java-exec -Dtest=TestDriftMonitor,TestModelResources`
Expected: PASS.

- [ ] **Step 6: Checkstyle and commit**

```bash
mvn checkstyle:check -pl exec/java-exec
git commit -am "Add drift monitoring with re-baselining and threshold email"
```

---

### Task 4: Project health aggregation

**Files:**
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/ProjectHealthResources.java`
- Test: `exec/java-exec/src/test/java/org/apache/drill/exec/server/rest/models/TestProjectHealth.java`

**Interfaces:**
- Consumes: `ModelStores.models()`, `WorkflowStores.workflows()`, `ProjectResources.canRead`, `WorkflowPermissions`.
- Produces: `GET /api/v1/projects/health` → `List<ProjectHealth>` where `ProjectHealth` is `String projectId; String level; String summary; List<Item> items;` — `level` is `"ok"`, `"warn"` or `"alert"`; `summary` is human copy such as `"1 model drifting, 1 workflow failing"`; each `Item` is `String kind, id, label, link;`.

- [ ] **Step 1: Write the failing tests** in `TestProjectHealth`:

```java
cleanProjectReportsOk()                   // no drifting model, no failing workflow → level "ok", empty items
driftingModelRaisesAlert()                // level "alert", summary "1 model drifting"
degradedModelRaisesWarn()                 // a "degraded" or "learned-baseline" model → level "warn", not "alert"
failingWorkflowRaisesAlert()              // lastStatus "error" → level "alert"
disabledWorkflowRaisesAlert()             // status disabled (expired, or owner lost project access) → level "alert"
summaryNamesBothKinds()                   // one of each → "1 model drifting, 1 workflow failing"
unreadableProjectIsOmittedEntirely()      // a project the caller cannot read contributes no level, summary or items (Review Focus 4)
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mvn test -pl exec/java-exec -Dtest=TestProjectHealth`
Expected: compile failure.

- [ ] **Step 3: Write `ProjectHealthResources`.** Build the response per requesting user: filter models by `canRead` on their project and workflows by `WorkflowPermissions`, then fold. `alert` wins over `warn`, which wins over `ok`.

- [ ] **Step 4: Run the tests**

Run: `mvn test -pl exec/java-exec -Dtest=TestProjectHealth`
Expected: PASS, 7 tests.

- [ ] **Step 5: Checkstyle and commit**

```bash
mvn checkstyle:check -pl exec/java-exec
git commit -am "Add per-user project health aggregation"
```

---

### Task 5: Failure diagnosis on click-through

**Files:**
- Create: `exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models/DiagnosisResources.java`
- Test: `exec/java-exec/src/test/java/org/apache/drill/exec/server/rest/models/TestDiagnosisResources.java`

**Interfaces:**
- Consumes: `WorkflowServices.summarize(String prompt, int maxChars, String owner)`, `WorkflowServices.sendDataToAi()`, `WorkflowStores.runs()`, `ModelStores`.
- Produces: `POST /api/v1/diagnose` with body `{"kind": "workflow"|"model", "id": "..."}` → `{"diagnosis": "...", "cached": true|false}`. The cache key is the failing object's id plus a hash of its error text, so a new diagnosis is produced only when the error changes.

- [ ] **Step 1: Write the failing tests** in `TestDiagnosisResources`:

```java
firstCallProducesDiagnosis()              // cached false, diagnosis non-empty
secondCallWithSameErrorIsCached()         // cached true, provider called once
changedErrorProducesNewDiagnosis()        // cached false again, provider called twice
unconfiguredProspectorReturnsNoDiagnosis() // 200 with an empty diagnosis, not a 500
sendDataToAiOffWithholdsErrorText()       // the prompt handed to summarize() contains neither the error text nor the SQL
callerMustBeAbleToReadTheObject()         // a user who cannot read the workflow gets 403
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mvn test -pl exec/java-exec -Dtest=TestDiagnosisResources`
Expected: compile failure.

- [ ] **Step 3: Write `DiagnosisResources`.** Diagnosis runs as the calling user, synchronously, on request. With `sendDataToAi()` false the prompt carries only the object's kind, its status and which action failed — the same withholding rule `AiSummaryAction` applies, so the caller gets a thin diagnosis rather than a leak. Cache in memory keyed as above; a restart simply re-diagnoses.

- [ ] **Step 4: Run the tests**

Run: `mvn test -pl exec/java-exec -Dtest=TestDiagnosisResources`
Expected: PASS, 6 tests.

- [ ] **Step 5: Checkstyle and commit**

```bash
mvn checkstyle:check -pl exec/java-exec
git commit -am "Diagnose failing workflows and models on request"
```

---

### Task 6: The Models tab

**Files:**
- Create: `exec/java-exec/src/main/resources/webapp/src/types/model.ts`
- Create: `exec/java-exec/src/main/resources/webapp/src/api/models.ts`
- Create: `exec/java-exec/src/main/resources/webapp/src/pages/ProjectModelsPage.tsx`
- Create: `exec/java-exec/src/main/resources/webapp/src/pages/ProjectModelsPage.test.tsx`
- Modify: `exec/java-exec/src/main/resources/webapp/src/App.tsx` (add `<Route path="models" element={<ProjectModelsPage />} />` beside `workflows`)
- Modify: `exec/java-exec/src/main/resources/webapp/src/components/project/ProjectNavBar.tsx` (add `{ key: 'models', label: 'Models', icon: <ExperimentOutlined /> }` after `workflows`)

**Interfaces:**
- Consumes: the REST surface from Tasks 1, 3 and 5.
- Produces: `api/models.ts` exporting `listModels(projectId)`, `getModel(id)`, `registerModel(m)`, `updateModel(id, m)`, `deleteModel(id, deleteFile)`, `rebaselineModel(id, query)`, `checkModel(id)` — same axios-over-`apiClient` shape as `api/workflows.ts`.

- [ ] **Step 1: Write the failing tests** in `ProjectModelsPage.test.tsx`:

```tsx
renders each model with its health pill
shows per-feature PSI in the detail panel for the selected model
shows "Learned baseline" wording for a model with no training query
disables Retrain with a tooltip explaining no fitting script is attached
hides the editing actions for a viewer and still offers Download
asks whether to delete the file when deleting a registration
opens the re-baseline dialog prefilled with the stored training query, editable
renders a "File missing" state offering Replace model file
```

- [ ] **Step 2: Run them and watch them fail**

Run: `cd exec/java-exec/src/main/resources/webapp && npx vitest run src/pages/ProjectModelsPage.test.tsx`
Expected: FAIL — module not found.

- [ ] **Step 3: Write `types/model.ts` and `api/models.ts`** mirroring the Java field names exactly.

- [ ] **Step 4: Write `ProjectModelsPage.tsx`:** a left list of models with health pills and last-checked time, a right detail panel with provenance, per-feature PSI, and the drift series as a small bar chart. Actions: Retrain (disabled, tooltip), Re-baseline, Replace model file, Download, View scoring workflow, Delete. Editing actions render only when the project's role allows writing.

- [ ] **Step 5: Add the route and the nav item.**

- [ ] **Step 6: Run the tests**

Run: `npx vitest run src/pages/ProjectModelsPage.test.tsx`
Expected: PASS, 8 tests.

- [ ] **Step 7: Commit**

```bash
git add exec/java-exec/src/main/resources/webapp/src
git commit -m "Add the project Models tab"
```

---

### Task 7: The project card health badge

**Files:**
- Modify: `exec/java-exec/src/main/resources/webapp/src/pages/ProjectsPage.tsx` (badge in the tile, between the title row and the description)
- Modify: `exec/java-exec/src/main/resources/webapp/src/api/projects.ts` (add `listProjectHealth()`)
- Modify: the stylesheet that defines `.project-tile` (add `.project-tile-health` and its alert/warn variants)
- Test: `exec/java-exec/src/main/resources/webapp/src/pages/ProjectsPage.test.tsx` (extend)

**Interfaces:**
- Consumes: `GET /api/v1/projects/health` from Task 4.
- Produces: nothing later tasks depend on.

- [ ] **Step 1: Write the failing tests** appended to `ProjectsPage.test.tsx`:

```tsx
shows no health mark on a clean project
shows an alert ribbon naming what is wrong on a project with a drifting model
shows a warn ribbon for a degraded project
navigates to the project's Models tab when the model ribbon is clicked
navigates to the workflow's run log when the workflow ribbon is clicked
renders the tiles when the health request fails
```

- [ ] **Step 2: Run them and watch them fail**

Run: `npx vitest run src/pages/ProjectsPage.test.tsx`
Expected: FAIL — no health element.

- [ ] **Step 3: Add `listProjectHealth()` to `api/projects.ts`** and fetch it in `ProjectsPage` with TanStack Query, keyed `['projects', 'health']`.

- [ ] **Step 4: Render the ribbon** in the tile: the `summary` text, red for `alert` and amber for `warn`, nothing for `ok`. Clicking an item navigates to its `link` and stops propagation so it does not also open the project. A failed health request renders the tiles unchanged.

- [ ] **Step 5: Run the tests**

Run: `npx vitest run src/pages/ProjectsPage.test.tsx`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git commit -am "Show project health on the project card"
```

---

### Task 8: Documentation

**Files:**
- Modify: `docs/dev/MachineLearning.md` (a "Managing models" section)
- Create: `docs/dev/ui/pages/project-models.md`
- Modify: `docs/dev/ui/README.md` (page index), `CLAUDE.md` (docs table)

- [ ] **Step 1: Document the backend** in `MachineLearning.md`: what registration captures, that an unregistered `.pmml` still scores through `predict()` unchanged, the PSI thresholds as a table, what re-baselining does, that profiling runs as SQL over the scoring query's input rather than inside `predict()`, when the drift email fires, and that diagnosis runs on click and honours `sendDataToAi`.

- [ ] **Step 2: Document the page** in `docs/dev/ui/pages/project-models.md`, following the conventions in the neighbouring page docs.

- [ ] **Step 3: Add both to their indexes.**

- [ ] **Step 4: Commit**

```bash
git add docs CLAUDE.md
git commit -m "Document model management"
```
