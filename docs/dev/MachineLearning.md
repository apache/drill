# Machine learning and AI summaries

Drill has three related features for this: the `predict()` SQL function (the `contrib/ml` module), which scores rows against a PMML model; model management, which registers a model against a project and watches its inputs for drift; and the `ai_summary` workflow action, which asks the configured Prospector LLM to summarise a scheduled query run. The UI side of model management is documented separately in [`ui/pages/project-models.md`](ui/pages/project-models.md).

## Training a model

Training happens outside Drill. Train in the SQL Lab notebook (see [Notebooks.md](Notebooks.md)), or anywhere else, and export the fitted pipeline to PMML.

From the notebook, use `nyoka`. It is pure Python and needs only `lxml`, and it runs under the notebook's Pyodide runtime with scikit-learn 1.4.2. `sklearn2pmml` does not work there, because it shells out to a bundled Java jar at runtime.

Write the resulting `.pmml` file into a Drill workspace (the notebook can write files back to a workspace, see Notebooks.md), or copy it there by any other means.

PMML covers trees, ensembles, regression and clustering well. It covers time series poorly, so forecasting is not a good fit for this path.

## `predict()`

```sql
SELECT predict('dfs.models.`churn.pmml`', tenure, monthly_charges, contract) AS p
FROM dfs.data.`customers.parquet`;
```

Syntax: `predict('<plugin>.<workspace>.<path>', feature1, feature2, ...)`.

* The first argument must be a constant.
* The result is a map holding the prediction plus the probability fields the model defines. Values are plain `Double` and `String`.
* The model is parsed once per fragment and cached. Each call site caches independently.
* Models load through the Hadoop FileSystem API, so a model held in S3 works like one on local disk.

### Feature types

A feature argument may be `VARCHAR`, `VARDECIMAL`, `FLOAT4`, `FLOAT8`, `INT` or `BIGINT`. Anything else fails the query, naming the column and its type. `VARCHAR` reaches the model as a string; every numeric type reaches it as a double.

A NULL feature is passed to the model as a missing value, so the model's own missing-value handling decides what the prediction is. One missing value does not fail the query.

On the way out, `mapFields` writes `Double` values as `FLOAT8` and `String` values as `VARCHAR`. A prediction field of any other type is skipped, so it does not appear in the result map at all.

### Where models may live, and who reads them

Model paths accept storage-plugin locations only. `http` and `https` URLs are refused as the first argument, so a model is never fetched from a URL a query names.

The resolved path is confined to its workspace: paths that resolve outside the workspace are refused, whether they get there through `..` segments or by being absolute. An absolute path that lands *inside* the workspace is accepted. The confinement is lexical only. It compares resolved path strings and does not resolve symlinks, so a symlink inside the workspace that points outside it is followed.

The model file is read as the query user when `drill.exec.impersonation.enabled` is on, so `predict()` cannot reach a file the user could not select directly. With impersonation off, the read happens as the Drillbit process user, which is the same identity any other query on that cluster reads files with.

Model file *content* is screened before it is parsed. pmml4s parses PMML with a StAX factory it builds itself, with default settings and no hook to harden; on Drill's classpath that factory resolves external entities and external DTD subsets. A model file carrying a `<!DOCTYPE` could therefore read local files, probe for the existence of absolute paths through the resulting error messages, and make the Drillbit fetch a URL chosen by whoever wrote the file. Since the file-upload feature puts arbitrary user bytes into a `dfs` workspace by design, that is the expected input. So a model whose bytes contain a `<!DOCTYPE` declaration is refused outright, with no parsing attempted; PMML has no legitimate use for a DTD. With no DOCTYPE accepted, there is no server-side request forgery surface in model content either.

## The `pmml` format plugin

`predict()` takes its features positionally, in the order the model declares them, so the first
question anyone has is "what does this model expect?". The `pmml` format plugin answers it by
making a model file queryable:

```sql
SELECT * FROM dfs.models.`churn.pmml`
```

One row per file, with this schema:

| Column | Type | Contents |
|---|---|---|
| `model_name` | VARCHAR | the model's declared name, null if it has none |
| `model_type` | VARCHAR | the PMML model element, for example `TreeModel` |
| `classification` | BIT | true for a classifier |
| `clustering` | BIT | true for a clusterer |
| `regression` | BIT | true for a regression model |
| `input_fields` | repeated VARCHAR | the active input fields, **in the order `predict()` expects them** |
| `prediction_classes` | repeated VARCHAR | the labels a classifier can emit; empty for regression |
| `input_schema` | repeated map | `field_name` and `data_type` per input field |

Nothing is scored by this plugin. It reads metadata only; scoring is `predict()`.

The `pmml` extension is registered for `dfs` and `cp` out of the box, so no configuration is
needed. The same DOCTYPE screening described above applies here, because the plugin parses with
the same library — a model declaring a DOCTYPE is refused as a read error rather than a function
error. Unlike `predict()`, this plugin reads through Drill's normal scan path, so workspace
resolution and impersonation are handled by the framework.

Model files are XML metadata rather than data, so a file larger than 64 MB is refused rather than
buffered.

## Managing models

Registration is bookkeeping layered on top of `predict()`, and it is opt-in. A loose `.pmml` in a
workspace goes on scoring exactly as described above and never appears in a project's Models tab;
nothing in this section changes how an unregistered model behaves. What registration buys is a
record of the model inside a project, a reference distribution for the data it reads, and an
unattended check that says when that data has moved away from what the model was fitted on.

The whole feature lives in
[`exec/java-exec/.../server/rest/models/`](../../exec/java-exec/src/main/java/org/apache/drill/exec/server/rest/models),
beside the other project resources. `contrib/ml` is untouched: nothing is measured from inside
`predict()`, which is a per-row hot path, and every profile is an ordinary Drill query run through
the same server-side path a scheduled workflow uses. Registrations are persisted under
`drill.sqllab.models` and drift histories under `drill.sqllab.model_drift`, one series per model.

### What a registration holds

`ModelRegistration` is the record. The fields a client sets are the name, the model file as
``plugin.workspace.`path` ``, the SQL the model was trained on, and the scoring target: the id of a
saved query or workflow whose SQL is what gets profiled, with `scoringTargetType` of `savedQuery`
or `workflow`. Everything else is server-owned: the id, `registeredAt`, the health state, the
baseline, the last PSI and the per-feature PSI map, `lastCheckedAt`, and `alertedState`.

`registeredBy` deserves calling out, because it is the most surprising field in the record. It is
not only a provenance stamp. It is the identity every monitoring query for that model runs as, and
the address the drift alert is mailed to. Drill sets it from the calling user at registration, and
reassigns it whenever someone changes what the model reads (see below), so nothing ever executes
SQL as a user who did not choose that SQL.

The health states are:

| State | Meaning |
|---|---|
| `stable` | The last check measured PSI below the degraded threshold. |
| `degraded` | PSI at or above the degraded threshold and below the drifting one. |
| `drifting` | PSI at or above the drifting threshold. |
| `learned-baseline` | No training query was registered, so the first check's profile became the baseline. |
| `not-monitored` | No scoring target, so there is nothing to profile. |
| `schema-changed` | A baseline feature has no comparable counterpart in the scoring target's result. |
| `file-missing` | The model file no longer resolves. A drift check stores it; a read overlays it. |
| `owner-lost-access` | `registeredBy` is no longer a member of the project, so monitoring is out of service. |

`owner-lost-access` is the model-side analogue of a workflow's `owner_lost_access`. A model
executes its scoring target's SQL as `registeredBy` and hands the resulting profile to whoever can
read the project, so a `registeredBy` who is no longer a member of the project must not go on doing
either. A check establishes membership through `ModelStores.stillAMember` before it does anything
else, including probing the model file, and a model in this state is never due, so it is marked once
rather than once per interval. The marking is what a check does rather than what a read overlays,
for the same reason `file-missing` is stored: the project health badge reads the store.

Membership is project write access, because that is what registering took. There are two ways back
into service, and the cheap one comes first. "Check drift now" (`POST /{id}/check`) is ungated by
health state and re-tests membership on every call, so once the user is back in `sharedWith` one
click resumes monitoring with the baseline, the thresholds and the series untouched. Nothing else
re-tests it: the state is not due, so the unattended sweep will not look at the model again, which
is why the Models tab names that click. Taking the model over is the answer when the old user is not
coming back: a re-baseline reassigns `registeredBy` to the caller and resets the state, and so does
an edit to the training query or the scoring target, at the price of retiring the baseline and
appending a `re-baselined` marker. The series carries one
point naming the user who lost access and saying so, and the state contributes `warn` to the health
badge rather than `alert`, since Drill not measuring is a different thing from a model having
drifted. There is nothing to diagnose: the Models tab says what happened and what to do.

A model with no scoring target sits in `not-monitored` for as long as that is true. It scores
through `predict()` like any other; there is simply no input to profile and so no drift to report.
Attaching a scoring target later, and letting the next check run, moves it into monitoring.

A model registered without a training query is accepted. Its first check takes the scoring target's
own profile as the baseline and reports `learned-baseline`. That is a weaker reference than training
data, because it cannot distinguish "the world changed" from "the world was already different when
Drill started watching": whatever drift had happened before registration is baked into the
reference.

`learned-baseline` is what that one check reports, not a property the registration keeps. The next
check has a baseline to score against, so it reports `stable`, `degraded` or `drifting` like any
other, and the state, the detail panel's banner and the amber mark on the health badge all go with
it. Nothing stores the provenance separately and nothing needs to: a registration with a captured
baseline and no `trainingQuery` has a learned one, which is exactly what the detail panel shows as
"Training query: none registered" beside the captured baseline. `TestDriftMonitor`'s
`learnedBaselineIsCapturedOnFirstCheck` pins both halves.

One deviation from the design doc is worth knowing. The baseline is not captured at registration.
`POST /api/v1/models` always stores `baseline: null`; the training query is run and profiled by the
first drift check, which is also where the learned-baseline fallback happens. So a freshly
registered model reports `stable` with no baseline and no PSI until something checks it.

`POST` clears every server-owned measurement field whatever the body sent: `driftPsi`,
`driftByFeature`, `lastCheckedAt`, `alertedState` and `baseline`, with `healthState` recomputed.
Taking any of them from the body would let a project writer plant them: `alertedState: "drifting"`
suppresses the first real drift email, since that field is what decides whether a crossing mails,
and a `driftByFeature` map paints the detail panel's per-feature table out of numbers nothing
measured.

### Endpoints

| Endpoint | Access | Notes |
|---|---|---|
| `GET /api/v1/models?projectId=` | project read | Every registration in the project. |
| `POST /api/v1/models` | project write | `projectId`, `name` and `modelPath` are required. |
| `GET /api/v1/models/{id}` | project read | |
| `PUT /api/v1/models/{id}` | project write | A full replace. See below. |
| `DELETE /api/v1/models/{id}?deleteFile=` | project write | `deleteFile` defaults to false. |
| `GET /api/v1/models/{id}/drift` | project read | Oldest point first; empty rather than 404 before the first check. |
| `POST /api/v1/models/{id}/check` | project write | Runs one check synchronously. |
| `POST /api/v1/models/{id}/rebaseline` | project write | Body `{"query": "..."}`, or `{}` for the stored training query. |
| `GET /api/v1/projects/health` | authenticated | Per-project attention signal, computed for the caller. |
| `POST /api/v1/diagnose` | depends on the object | Body `{"kind": "model"\|"workflow", "id": "..."}`. |

Project access is the project role model: owner and `sharedWith` members write, `viewers` read. A
project that is missing or in the trash answers 404 for every model endpoint, so trashing a project
takes its models out of reach without destroying anything.

Every read hands back the registration with the baseline's `features` withheld: `rowCount` and
`capturedAt` only. The profiles are the training data's own distribution, down to each categorical
feature's fifty retained literal values and each numeric feature's real minimum and maximum, and
they come from a query a project *writer* supplied and ran under their own impersonated access. A
project *viewer* who cannot select that table would otherwise read a profile of it straight out of
`GET /models`. Nothing needs them on the client: the Models tab shows the row count and the capture
time, and `PUT` ignores a request body's baseline and builds from the stored copy, so there is
nothing for a client to send back. It also keeps up to ~100 KB per model out of a list response.

`PUT /{id}` is a full replace and not a patch. `name` and `modelPath` stay required, and every
other editable field is taken verbatim from the request body, so an omitted field is cleared. A
client has to send the whole registration with one field swapped; `api/models.ts` and
`ProjectModelsPage` both do exactly that. Changing the training query, the scoring target or the
scoring target type retires the baseline along with the last PSI, the per-feature map,
`lastCheckedAt` and `alertedState`, and reassigns `registeredBy` to whoever made the change.
The retirement is there so a stale comparison is not carried forward against a new yardstick, and
the reassignment is there so a project writer cannot plant a query that then runs with another
user's access.

The drift series survives the retirement, because its points are what was measured and shortening
the history would hide that. What is appended is the `re-baselined` marker point a re-baseline
leaves, with no PSI and a detail naming the fields that changed, so a reader of the chart can see
where the reference moved instead of finding measurements against two baselines run together.
Changing only the name, the model path or a threshold leaves the baseline and the history alone.

Deleting a registration always drops the drift series with it, through the same `driftSeries()`
store a purge uses. Model ids are not reused, so a series left behind would be data nothing can read
and no later registration can claim.

The model file goes only when `deleteFile=true`, and then only under conditions: the path has to
resolve inside its workspace under the same confinement `predict()` applies in
`MLUtils.getFullFilePath`, the workspace has to be marked writable in the storage configuration, and
the delete runs as the calling user when impersonation is enabled. Any of those failing leaves the
file in place and answers `"Model unregistered, but its file was not deleted: <why>"`, because the
registration has already gone. The `<why>` separates a refusal from a failure: a path that does not
resolve inside a workspace and a read-only workspace are configuration facts the caller can act on
and are named, while a delete that threw says only that it failed, since a file system message
carries server-side paths. The detail is in the Drillbit log.

Purging a project (the irreversible delete) drops its registrations and their drift series through
`ModelStores.deleteForProject` and leaves the model files alone, since Drill did not create them and
another project may point at them. That holds for both purge paths: the explicit `DELETE
/{id}/purge` and the automatic purge of a project that has aged out of the trash share one
`ProjectResources.purgeProjectData`, which is also where a project's conversations go. Trashing a
project does nothing to its registrations, which is what makes trashing reversible. The drift
sweep skips a trashed project's models through `ModelStores.projectTrashed`, so each one keeps the
health state, the PSI and the `lastCheckedAt` it had, and is measured again on the sweep after the
project comes back. It has to be the sweep that excludes them: it is the only thing that reaches a
trashed project's models, since every endpoint answers 404 while the project is there, so a state
written meanwhile could be neither seen nor cleared until the restore.

A registration whose file no longer resolves reports `file-missing`. There are two ways it gets
there, and they mean the same thing: `ModelResources` overlays it as a record is handed back, so the
Models tab says so the moment the file goes, and a drift check writes it into the stored
`healthState`, so the project health badge and the diagnosis endpoint see it too. Both go through one
`ModelResources.modelFileExists`, as the model's monitoring user under the sweep and as the caller on
a read. The badge is the one that waits: it reads the store and never probes a file, so a model whose
file has gone raises its warning on the next check rather than immediately. A check also leaves a
`file-missing` point in the drift series, which is what the diagnosis explains. When the file comes
back, the next check measures again and overwrites the state.

One caveat on `healthState` as an existence oracle. Path resolution refuses an absolute or climbing
name where no workspace location applies, but a plain relative name with no `..` in it still
resolves against the storage plugin's connection root. A project writer can therefore register
``dfs.`some/relative/name` ``, read the health state back, and learn whether that file exists. With
impersonation off the check runs as the Drillbit's own user, so the answer is not bounded by what
the caller could read themselves. It leaks existence only, never content.

### Drift

Drift is the population stability index between the baseline profile and a fresh profile of the
scoring target's result. `DriftStats` is the arithmetic and holds no state.

The shipped thresholds are the conventional PSI bands, and they apply with no setup:

| PSI | State |
|---|---|
| under 0.1 | `stable` |
| 0.1 up to 0.25 | `degraded` |
| 0.25 and above | `drifting` |

`thresholdDegraded` and `thresholdDrifting` are per model and nullable, and null means "use the
shipped default" rather than zero. The Models tab labels each value as shipped or overridden for
that reason. Thresholds are not asked for at registration.

Both `POST` and `PUT` refuse a pair that would break those bands: a degraded threshold at or above
the drifting one leaves no degraded band at all, and a value that is not a finite number of at least
zero makes every comparison in `DriftStats.stateFor` false, so the model would report `stable` at
any PSI. Each null is replaced by the default it stands for before the two are compared, so an
override of one is checked against the other's effective value. `NaN` is reachable over JSON through
Jackson's string form, so finiteness is tested rather than assumed.

**`driftPsi` is the maximum of the per-feature PSIs, never a mean.** One input that moved is enough
to invalidate a model, and an average over a wide result set buries it: a single feature at 0.6
across twenty stable columns averages to 0.03, well inside the stable band. The per-feature map
from the latest check is stored as `driftByFeature` and shown worst first, because "which feature
moved" is the first question anyone asks and an aggregate cannot answer it. Only the latest check's
map is kept; the series carries the aggregate over time, and a map per series point would not fit
the store's value limit.

The reference is the training-data distribution, which is to say the result of the registered
training query. It is deliberately not a rolling recent window. A rolling baseline compares each
week against the week before, so a slow slide that moves a little every week and a great deal over a
quarter never trips it, and that slide is the failure this feature exists to catch.

Current rows are binned on the **baseline's own** bucket edges and its retained category keys, so
the two profiles are comparable bucket for bucket. `DriftStats.captureBaseline` derives edges from
the rows it is given and must only ever be used for a baseline; profiling current rows with it
would re-bin a fully shifted distribution onto its own range and score close to zero. Numeric values
outside the baseline's range fall into the first or last bucket. A categorical value the baseline
never retained folds into the `__other__` bucket.

Some bounds, all of them there because a baseline is a single value in a persistent store that has
to stay well under 1 MB:

| Constant | Value | What it bounds |
|---|---|---|
| `DriftStats.DEFAULT_BUCKETS` | 10 | Histogram buckets per numeric feature. |
| `DriftStats.MAX_CATEGORIES` | 50 | Distinct values retained per categorical feature; the remainder is folded into one `__other__` bucket. |
| `DriftMonitor.MAX_FEATURES` | 64 | Columns a captured baseline keeps, taking the leading ones in the result's own order. |
| `DriftMonitor.PROFILE_ROWS` | 10,000 | Rows read per profiling query. |
| `DriftMonitor.PROFILE_TIMEOUT_SECONDS` | 300 | How long a profiling query may run. |
| `DriftSeries.MAX_POINTS` | 500 | Points a drift series keeps, dropping the oldest as newer ones arrive. |

The category cap has a consequence for long-tail columns. A column with thousands of distinct values
keeps its fifty most frequent and lumps everything else together, so movement *within* the tail is
invisible and a shift that only reshuffles rare values will not register. Movement between the head
and the tail still shows, since the `__other__` bucket's mass changes.

PSI divides by the baseline proportion, so an empty bucket needs a floor. The floor is a
half-observation, `0.5 / total` for whichever side is empty, bounded below by `1e-12` so an entirely
empty side stays finite. A fixed floor was rejected because it saturates the score: at ten buckets,
one empty baseline bucket against 10% of the current mass contributes 1.151 on its own, 4.6 times
the drifting threshold, which turns PSI into a near-binary detector and voids the conventional
0.1/0.25 bands the UI is built around. The relative floor instead scales with what the baseline
could plausibly have known, contributing 0.917 at 48,210 baseline rows and 0.360 at 200.

A baseline feature with no comparable counterpart in the current profile puts the model in
`schema-changed`, with the column names in the series point's `detail`. "No comparable counterpart"
covers both an absent column and one that changed type, since a feature that was numeric and is now
categorical (or that arrives with a different bucket count) cannot be scored against its own
histogram. The other features still score, so `driftPsi` and `driftByFeature` are filled in from
what could be measured even while the state reads `schema-changed`.

Re-baselining re-runs the stored training query and replaces the baseline from its result. The query
is editable in the re-baseline dialog, because a training pull is usually date-bounded and
re-running it verbatim would return the same rows and reset the drift series without changing
anything; editing it there does not change the registered training query. A caller-supplied query
runs as the caller and reassigns `registeredBy` to them, since the SQL arrived in that caller's own
HTTP body and running it as somebody else would hand back a profile of data they cannot otherwise
reach. A re-baseline resets the state to `stable`, clears the PSI, and appends a `re-baselined`
marker point to the series so a reader can see that the points before it were measured against a
different reference.

### The unattended sweep

Monitoring rides the workflow ticker, which runs every 60 seconds after a 30 second initial delay.
Each tick ends in `WorkflowRunner.checkDueModels`, which hands the sweep to the worker pool rather
than running it inline: profiling executes a query per model, up to `PROFILE_TIMEOUT_SECONDS` each,
and the ticker is a single thread on a fixed-rate schedule, so an inline sweep would hold up every
scheduled workflow on that Drillbit behind a feature they have nothing to do with. One sweep runs at
a time; a tick that finds the previous sweep still going skips.

`DriftMonitor.checkDue` picks the models whose last check has aged out of
`CHECK_INTERVAL_MILLIS`, which is 6 hours. A model with no scoring target, or one in
`not-monitored` or `owner-lost-access`, is never due. Due models are sorted stalest first, with never-checked ones ahead of
everything, so a registry that is chronically over budget runs late rather than starving its tail.

At most `MAX_MODELS_PER_SWEEP`, which is 20, are attempted per sweep. The budget counts attempts
rather than successes, because a check that fails is the expensive one: an unreachable source burns
the full profiling timeout, and spending budget only on successes would leave a sweep of failing
models unbounded, which is exactly the first sweep after an upgrade.

Each model's slot is claimed through the same `RunClaims` store a scheduled workflow slot uses, via
`WorkflowRunner.claimSlot`, with a key of `{modelId}_{now / CHECK_INTERVAL_MILLIS}`. The claim
matters because the model stores are last-write-wins: two Drillbits that both found a model due
would each read, append to and write back the same series, and one of the two points would be lost
rather than merely duplicated. A refused claim costs nothing, so it costs no budget.

A claim Drill could not take at all, because the claim store is down, is treated exactly as a
refused one: the model is logged and skipped, with nothing written. The claim is deliberately taken
outside the sweep's try block for that reason. Counting a claim-store outage as a failed check
would leave every due model a `not-measured` point, spend no budget doing it, and repeat on the
next tick, so at `DriftSeries.MAX_POINTS` a model's whole measured history would be replaced by
identical failure points within hours. The claim is also what throttles a persistently failing
model to one point per interval, so with claims down nothing throttles either.

Within one Drillbit, a check holds a per-model lock for its whole read-decide-write sequence, so a
manual check racing the sweep cannot lose a series point or mail the same crossing twice.

A check starts by establishing that the model file is still there, since a model that cannot be read
cannot score and that outranks anything its inputs could say. A file that has gone stores
`file-missing`, clears the PSI fields, appends a `file-missing` point and runs no query. A model with
no scoring target is `not-monitored` before that test is reached and so is never checked at all: its
file going shows on the Models tab and nowhere else.

Three outcomes are worth distinguishing:

* **A check that measured nothing because the scoring query returned no rows.** A scoring query can
  legitimately return nothing today, and that is no verdict on the model, so the state stands.
  `lastCheckedAt` moves and the PSI fields are cleared, because leaving the previous check's PSI
  beside a fresher timestamp would read as a measurement that never happened. A `not-measured` point
  records the gap.
* **A check that could not run at all**, because the scoring target was deleted, the query is
  broken, or the source timed out. The sweep appends a `not-measured` point explaining itself and
  leaves the registration completely alone, so the model stays due and goes on reporting what
  monitoring last actually measured. Without that point, a model whose scoring target was deleted
  would be indistinguishable from one that is merely overdue, forever. The point's wording is
  generic on purpose: any project reader can fetch the series, while an exception message can carry
  SQL, paths and other users' names. The detail is in the Drillbit log. The one exception is the
  scoring-target ownership refusal below, which is thrown as a `DriftMonitor.ReportableRefusal` and
  recorded verbatim.
* **A manual `POST /{id}/check`** does not record a failure point. It answers 400 with the
  exception's message, since there is a caller present to read it.

A scoring target owned by somebody other than the model's monitoring user is refused outright,
mirroring the guard `WorkflowRunner` already applies to a scheduled saved query: whoever can edit
that query could otherwise have SQL of their choosing executed with the model's access. The practical
consequence is that two people cannot both monitor the same saved query. The refusal message says to
point the model at a query that user owns, or to re-baseline it yourself, which reassigns
`registeredBy`.

That message is the one failure whose own words go into the series point's `detail`, rather than the
generic wording every other failed check gets. It is the likeliest misconfiguration on the page, and
the generic text leaves a reader nothing to act on: before this, the only way to see the reason was
to be a project editor and click "Check drift now" for a transient toast. It leaks a username, which
the saved query's own `owner` field already shows every project reader, so the privacy argument for
genericity does not apply to this one case. It also means the diagnosis prompt is given the real
reason, since that prompt is built from the latest unmeasurable point's detail.

Query results arrive from the REST runner as strings, so `DriftMonitor.coerce` converts a column back
to numbers only when every non-blank value in it parses as one. That keeps an identifier column of
digits numeric and a mixed column categorical, and leaves a null or blank value null, which is how
`DriftStats` already skips it.

### Alerting

A model crossing into `drifting` mails one plain-text message through the same SMTP path an `email`
workflow action uses. Staying drifted does not mail again. Recovering and drifting again does.

The decision is made from `alertedState`, which is the last state an alert actually went out for,
read from the stored record. It advances only on a successful send, so a send that failed is retried
on the next check rather than being latched off permanently. Any state other than `drifting` arms
the alert again. A failed send never fails the check: a model that drifted has drifted whether or not
the mail got out, and the series point records that the alert could not be sent, with a generic
reason, since a mailer's own message can name the SMTP host and the account it authenticated with.

**The recipient is the `registeredBy` username.** In most Drill deployments that is not an email
address, and the send will simply fail, leaving a note in the series point and a warning in the log.
This is a real limitation and not a configuration subtlety: there is no mapping from Drill users to
addresses, and nothing in this feature adds one. Treat the Models tab and the project health badge
as where drift is actually seen, and the email as a bonus on clusters whose usernames happen to be
addresses.

### Project health

`GET /api/v1/projects/health` returns one attention signal per project, covering both drifting models
and failing workflows, so the Projects page carries a single mark rather than one per feature. The
level is `alert` for broken, `warn` for degraded but running, and `ok` when the project is clean, in
which case the UI shows nothing at all. The response also carries a finished sentence
("1 model drifting, 1 workflow failing") and one item per contributing object with a client-side
route.

Model states map to levels like this:

| State | Level |
|---|---|
| `drifting` | `alert` |
| `degraded`, `learned-baseline`, `schema-changed`, `file-missing`, `owner-lost-access` | `warn` |
| `stable`, `not-monitored` | nothing |

`not-monitored` contributes nothing because an unmonitored model is a choice rather than a fault.
The unmeasurable states are warnings because Drill could not measure, which is a different thing
from the model having drifted. An unrecognised state contributes nothing, so a future state can
never raise an alert by accident.

`file-missing` reaches the badge because a drift check stores it, not because this endpoint looks for
it: the endpoint reads `healthState` straight out of the store and probes no files. It is computed for
every project on the Projects page, and a file system call per registered model per request is a cost
this badge must not carry, so a model whose file has just gone shows `file-missing` on its Models tab
right away and raises its warning on the badge once something has checked it.

On the workflow side a workflow counts as failing when its last run errored, or when the runner took
it out of service with a status of `expired` or `owner_lost_access`. A workflow a user paused is a
choice and does not count. `consecutiveFailures` is **tracked and never acted on**: nothing in Drill
disables a workflow after N failures, and since a success resets the counter to zero,
`consecutiveFailures > 0` is exactly equivalent to `lastStatus == "error"`. The Workflows page shows
it as a tag once it reaches 2, and the diagnosis prompt includes it, and that is the whole of its
use.

The response is computed per requesting user. A project the caller cannot read is omitted entirely,
so the badge never promises a click that ends in a 403. Project visibility goes through
`WorkflowPermissions.canView`, which an administrator passes for every project, while models go
through the bare `ProjectResources.canRead` that `ModelResources` itself enforces. So an
administrator who is not a member of a private project sees its failing workflows on the badge and
not its models.

### Diagnosis

`errorMessage` saying `Saved query not found: q-4471` is true and is not a fix. `POST
/api/v1/diagnose` reads the failed object, its configuration and the error, and asks Prospector what
went wrong and what to do about it.

It runs on click-through, synchronously, as the clicking user. Diagnosing eagerly at failure time was
considered and rejected: it is a provider call with nobody present, so it needs an owner to attribute
the AI usage event to, and under `sendDataToAi: false` the prompt could carry neither the error text
nor the configuration, which is most of what a diagnosis needs. Running on click sidesteps both, at
the cost of a short wait once per distinct failure.

The answer is cached in memory, keyed by object kind, object id, the data-sharing setting in force
when it was produced, and a hash of the error text behind it. A changed error buys a fresh diagnosis;
an unchanged one is not paid for twice. The setting is part of the key so a rich answer cannot outlive
the policy that allowed it and a thin one cannot be pinned after an administrator allows more. The
cache holds 500 entries, access-ordered so the coldest goes first, and a restart simply re-diagnoses
rather than leaving error text in ZooKeeper.

When Prospector is unconfigured or disabled, or the provider call fails, the endpoint answers 200
with an empty diagnosis and caches nothing, so a later click tries again. An empty diagnosis is an
answer rather than an error; the raw failure is still visible in the run log or on the model's detail
panel.

It honours `sendDataToAi`. With the setting off the prompt carries only the kind of object, its
status and which action failed. No error text, no SQL, no configuration, no object names, and no
rows: the same discipline `ai_summary` applies to a run summary. The prompt says so, and the caller
still gets a diagnosis, a thinner one. If the setting cannot be read at all, Drill withholds, since
that is the safe reading of a setting it could not establish.

Every call is recorded as an AI usage event under the feature `failure_diagnosis`, against the
clicking user, so it shows up in `/ai-analytics` beside every other provider call.

Which model states are diagnosable:

* `schema-changed`, where the prompt carries the detail from the matching drift point.
* `file-missing`, whether the stored state says so or the endpoint's own probe does.
* A latest drift point of `not-measured`, where that point's detail is the only account of why
  monitoring could not measure. A measured point newer than any unmeasurable one means monitoring
  recovered, and there is nothing to explain.

`file-missing` is diagnosed from whichever of the two sources saw it first. `DiagnosisResources`
probes the model file itself before reading the stored state, because it handles one named model on
one click and a file that went since the last check would otherwise be diagnosed as whatever
monitoring last measured, while the Models tab already calls it file-missing. The account of it is
the `file-missing` drift point a check leaves, or, before any check has run, a sentence naming the
path that no longer resolves.

A `drifting` or `degraded` model is marked on the badge but is not diagnosable. Drift is a
measurement rather than a failure: the model measured fine and the data moved, and what moved is
already in the per-feature table. The endpoint answers 200 with an empty diagnosis there, and the UI
says as much rather than offering a button that returns nothing.

For a workflow, the diagnosis is built from the most recent run with a status of `error`: its
`errorMessage`, the first errored action outcome and its type, the consecutive-failure count, the
schedule, and the saved query's SQL. A workflow with no failed run that the runner has disabled is
diagnosed on the disable instead.

## `ai_summary` workflow action

`ai_summary` asks the configured LLM to summarise a run. See [WORKFLOWS.md](WORKFLOWS.md) for the action framework.

| Config | Meaning |
|---|---|
| `instructions` | Optional template for what the summary should cover. |
| `maxChars` | Optional. Maximum summary length, default 2000. |

Output: `summary`, referenced downstream as `{{actions.ai_summary.summary}}`, for example in an `email` action body.

Behaviour:

* It has side effects, so a dry run previews the action and does not call the provider.
* Every call is recorded as an AI usage event under the feature `workflow_ai_summary`, against the workflow's owner, so its tokens and cost show up in `/ai-analytics` like any other provider call.
* It refuses to run when Prospector is unconfigured or disabled.
* It honours the `sendDataToAi` setting. When that setting is off, the prompt carries only `status`, `rowCount` and `durationMs`. The user's own `instructions` are rendered against a blanked context in that case, so `{{rows[*].col}}` and `{{error}}` cannot leak data either. This is a privacy guarantee: with `sendDataToAi` off, no row data or error text reaches the provider.
