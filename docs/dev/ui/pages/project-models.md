# Project Models

**File:** `src/pages/ProjectModelsPage.tsx`
**Route:** `/projects/:id/models`

## Purpose

The project's registered PMML models: a list with a health pill, and a detail panel showing
provenance, per-feature drift, drift over time, and the actions that manage a model. The backend
behind it (registration, drift arithmetic, the unattended check, alerting, diagnosis) is documented
in [`../../MachineLearning.md`](../../MachineLearning.md#managing-models).

Registration is opt-in. A `.pmml` file sitting in a workspace scores through `predict()` and does
not appear here.

## Data sources

| API | Module |
|---|---|
| `GET /api/v1/models?projectId=` (`listModels`) | `api/models.ts` |
| `POST /api/v1/models` (`registerModel`) | `api/models.ts` |
| `PUT /api/v1/models/{id}` (`updateModel`) | `api/models.ts` |
| `DELETE /api/v1/models/{id}?deleteFile=` (`deleteModel`) | `api/models.ts` |
| `GET /api/v1/models/{id}/drift` (`getDriftSeries`) | `api/models.ts` |
| `POST /api/v1/models/{id}/check` (`checkModel`) | `api/models.ts` |
| `POST /api/v1/models/{id}/rebaseline` (`rebaselineModel`) | `api/models.ts` |
| `POST /api/v1/diagnose` (`diagnose`) | `api/models.ts` |
| `GET /api/v1/uploads/status` (`getUploadStatus`) | `api/uploads.ts` |
| Current user (`useCurrentUser`) and `useProjectContext` | `hooks/`, `contexts/` |

Query keys: `['models', projectId]` for the list, `['model-drift', selectedId]` for the selected
model's series, and `['uploadStatus']` shared with the uploads feature. Every mutation invalidates
`['models']` and `['model-drift']` through one `refresh()` helper.

## Child components

Antd throughout, no custom components. A `Card` holding a `List` on the left, a `Card` holding the
detail panel on the right, `Descriptions` for provenance, `Table` for per-feature PSI, `Alert` for
the per-state banners and the diagnosis, and five `Modal`s (unregister, re-baseline, replace file,
override thresholds, register).

`DriftChart` is a local function component: a row of `div` bars, one per series point, coloured
against the shipped thresholds, each wrapped in a `Tooltip` carrying the timestamp, state, PSI and
detail. A `re-baselined` point renders as the same stub any unmeasured point does, and its tooltip is
where a reader sees that the reference changed there: the server appends one both on a re-baseline
and when an edit to the training query or the scoring target retires the baseline. A point that measured nothing renders as a 3px stub in the border colour rather than as a
zero-height bar, so a gap in monitoring does not read as perfect stability.

Exported for tests alongside the default export: `canWriteProject`, `parseModelPath`,
`downloadFileName`, `downloadRefusal`, `isDiagnosable`.

## Key state

- `selectedId`: which model the detail panel shows. Local `useState`, seeded once from the
  `?model=` query parameter the health badge builds when that parameter names a model the project
  has. An unknown id leaves the default (nothing selected), and the seeding happens once per
  parameter value, so a later click is never overridden.
- `diagnosis`: the diagnosis text, `undefined` until Diagnose is clicked, cleared whenever
  `selectedId` changes. An empty string is a meaningful value here and renders the "Nothing to
  explain" variant.
- One open flag and one draft value per modal: `deleteOpen` / `deleteFile`, `rebaselineOpen` /
  `rebaselineQuery`, `replaceOpen` / `replacePath`, `thresholdsOpen` / `degraded` / `drifting`,
  `registerOpen` / `draft`.
- `canWrite` from `canWriteProject(user, project)`, which mirrors the project role model: the owner
  and `sharedWith` members edit, `viewers` do not, and an admin (or auth being off) edits
  everything.

## Behavior

**Health pills.** One `Tag` per state, in a `HEALTH` map that has to stay in step with
`ModelRegistration.HealthState` on the server: Stable (green), Degraded (orange), Drifting (red),
Learned baseline (blue), Not monitored (default), Schema changed (volcano), File missing (red),
Owner lost access (volcano). A missing `healthState` falls back to Not monitored.

**State banners.** Four states explain themselves above the provenance table. File missing says
nothing can score until the file is back and points at Replace model file. Learned baseline says the
baseline came from live scoring data, which already contains whatever drift had happened by then,
and suggests registering the training query and re-baselining; it shows while the state says so,
which is between the check that learned the baseline and the next one, after which the model reports
what was measured and the lasting sign of the weaker reference is the empty Training query row
beside a captured baseline. Schema changed says drift cannot be
measured until the columns line up again. Owner lost access names the `registeredBy` user who is no
longer a member of the project, says that is why nothing runs the scoring query any more, and points
first at Check drift now, which re-tests membership and puts a re-added user's model straight back
in service with the baseline and the series intact. It says that click is what restarts a stopped
model, since the unattended sweep skips one. Re-baseline comes second: it reassigns the registration
to the clicking user, which is the answer when the old user is gone for good, and it retires the
baseline to do it.

**The baseline reads as a row count and a time.** The server withholds the baseline's feature
profiles from every read, because they are the training data's own distribution and a project viewer
may not be able to select the table behind them, so `baseline.rowCount` and `baseline.capturedAt`
are all this page has and all it shows.

**Thresholds are annotated per value.** The provenance table prints each of the degraded and
drifting thresholds with "(shipped default)" or "(overridden)" beside it, because a null threshold
means "use the default" and one override must not relabel the other's default.

**Per-feature drift** is sorted worst first, with a line of copy saying that the model's own PSI is
the worst feature's and never an average of them. When the latest check scored no feature the table
is replaced by a sentence saying so.

**Read-only actions** are Download and Diagnose. Everything else sits behind `canWrite`.

**Download** is offered only when the model file is inside the project's upload folder, and is a
disabled button with the reason in a `Tooltip` otherwise. The only file endpoint the UI has is the
project upload one, `/api/v1/projects/{id}/files/{name}/content`, which resolves a name inside the
configured upload target alone: it ignores the plugin and workspace in the model path and refuses any
name containing a slash. A model path may point anywhere a workspace reaches, so most paths are not
servable and have to say so rather than serving a 400 page or, worse, a same-named file out of the
upload folder. `downloadFileName` checks that the plugin matches the upload target
case-insensitively, because Drill lowercases a storage plugin name, that the workspace matches it
exactly, because both resolvers that reach a model file (`ModelResources.resolve` and
`MLUtils.getFullFilePath`) look a workspace up with an exact `workspaces.containsKey`, that the path
is under the `{projectId}/` prefix, and that what is left is a bare file name. The workspace being
exact is what keeps the gate in step with the resolvers: ``dfs.`Uploads`.… `` used to offer a
working Download next to a health state of `file-missing`. `downloadRefusal` supplies the wording, with a distinct branch for an upload target Drill
could not read: until `getUploadStatus` answers, a file that is in fact in the upload folder must not
be told it is somewhere else.

**Diagnose** appears only when `isDiagnosable` says the endpoint has something to say: a state of
`schema-changed` or `file-missing`, or a latest series point of `not-measured`. A stable model whose
latest check measured nothing is diagnosable even though it carries no badge, because the
unmeasurable check is the thing to explain. For a model that is simply past its threshold, the page
shows a line of copy saying there is no diagnosis to fetch for drift itself and pointing at the
per-feature table, rather than offering a button that returns an empty answer. An empty response
renders a "Nothing to explain" alert that covers both cases, nothing wrong and Prospector not
configured, since the client cannot tell them apart.

**Check drift now** runs one check synchronously through `POST /{id}/check` and needs write access.
A model is also checked unattended every 6 hours on the workflow tick. The button is ungated by
health state, which is what makes it the recovery for Owner lost access: the check re-tests
membership, and the sweep never will, because a stopped model is not due.

**Re-baseline** opens a dialog prefilled with the registered training query. The query is editable
there, because a date-bounded training pull re-run verbatim would return the same rows and reset the
drift series without changing anything, and editing it in the dialog does not change the registered
training query. The dialog says the re-baseline resets the drift signal everyone in the project sees
and that the query runs as the clicking user, which also reassigns `registeredBy` on the server. OK
is disabled on an empty box and the client never sends an empty query, because the server reads an
absent query as "use the stored training query", so emptying the box would silently re-run the old
one. A model with no training query gets a prompt to supply the SQL instead of a prefill.

**Replace model file** repoints the registration at a new path. It uploads nothing and moves nothing:
the file has to already be somewhere a workspace reaches. The dialog says the training query, scoring
target and thresholds are kept.

**Override thresholds** writes `thresholdDegraded` and `thresholdDrifting`. Clearing both goes back
to the shipped 0.1 and 0.25. `InputNumber min={0}` is the only client-side guard; the server refuses
a degraded threshold at or above the drifting one, and anything that is not a finite number of at
least zero, with a 400 that the page surfaces through the shared error toast.

**Unregister** warns that the registration and its drift history go away and that the model file is
left alone unless the "Also delete the model file" box is ticked, since the file may be shared or
someone else's. The checkbox resets to unticked every time the dialog opens.

**Retrain** is present and permanently disabled, with a tooltip explaining that no fitting script is
attached and that attaching one comes with a later release. It becomes live with the fitting-script
work in the [Prospector scripts design](../../../superpowers/specs/2026-11-12-prospector-scripts-design.md).

**PUT is a full replace.** Replace model file and Override thresholds both go through one
`replaceRegistration` mutation that sends `{ ...model, ...changes }`, the whole registration with one
field swapped. Sending a patch would clear the training query, scoring target and thresholds, because
the server takes every editable field verbatim from the body.

**Keyboard.** List rows are `role="button"` with `tabIndex={0}`, `aria-pressed` and an `onKeyDown`
handling Enter and Space. Without that the detail panel, and so every action on the page, would be
mouse-only.

## Chrome

Breadcrumb `Projects > <Project Name> > Models`. No page-level toolbar; "Register model" sits in the
list card's `extra` slot and is shown only to editors. The page is reached from the project's sidebar
sub-nav (Models, after Data Sources), from a health-badge item, or by URL.

## The health badge on the Projects page

The counterpart to this page lives on [`projects.md`](projects.md): each project tile carries one
attention mark folding together drifting models and failing workflows, fed by
`GET /api/v1/projects/health` (`listProjectHealth` in `api/projects.ts`) under the query key
`['projects', 'health']`. Red (`alert`) for broken, amber (`warn`) for degraded but running, and
nothing rendered when the project is clean. The server supplies the finished summary sentence and
one button per contributing item with the route already built, so the client formats nothing and
decides nothing about visibility. The query sets `staleTime: 0` and `refetchOnMount: 'always'`, and
the badge is treated as an enhancement: while it is pending or if it fails, the tiles render without
it.

## Quirks

- **`ProjectNavBar` also lists Models and is mounted nowhere.** The project sub-nav users see is
  `BASE_PROJECT_SECTIONS` in `components/shell/Sidebar.tsx`, where Models sits after Data Sources;
  `ProjectNavBar` is dead code that happens to carry the same entry.
- **The badge does not refetch on model or workflow mutations.** Nothing here invalidates
  `['projects', 'health']`, and the mutations invalidate `['models']` and `['model-drift']` only. The
  badge picks up a change through its own `refetchOnMount` the next time the Projects page is
  mounted, or through a `['projects']` invalidation from elsewhere.
- **Registration takes raw ids and paths.** The register dialog is four text inputs and a select:
  the model path is typed by hand as ``dfs.`uploads`.`churn.pmml` ``, and the scoring target is the
  bare id of a workflow or saved query. There are no pickers and no validation beyond name and path
  being non-empty, so a mistyped id registers happily and shows up later as a scoring target that
  does not resolve. A known rough edge. The scoring target type is seeded in the draft with what the
  select shows (`DEFAULT_SCORING_TARGET_TYPE`, Workflow) rather than defaulting at render time only:
  submitting `undefined` would have the server read a workflow id as a saved-query id, which
  resolves to nothing, so the model would register, report Stable, and silently accumulate failed
  checks.
- **"View scoring query" is not a deep link.** A workflow scoring target links to that workflow, but
  a saved query target links to the project's Saved Queries list without selecting anything, because
  there is no per-query route to land on.
- **`file-missing` reaches the badge a check late.** This page and `POST /api/v1/diagnose` both
  probe the model file, so a file that has just gone shows here and is diagnosable straight away.
  The project health badge reads the stored `healthState` and probes nothing, because it is computed
  for every project on the Projects page; a drift check writes `file-missing` into the store, so the
  badge raises its warning on the next check rather than immediately.
- The drift chart has no axis and no zoom. Its scale is the larger of 0.3 and the series maximum, so
  a quiet series does not render as noise amplified to full height.
