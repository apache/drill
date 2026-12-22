# Model management in Drill — design

**Status:** design, not yet planned or built
**Date:** 2026-11-13
**Related:** [Prospector scripts design](2026-11-12-prospector-scripts-design.md), [MachineLearning.md](../../dev/MachineLearning.md), [WORKFLOWS.md](../../dev/WORKFLOWS.md)

## Intent

Drill can score a PMML model today: `predict()` works, and the `pmml` format
plugin will tell you what a model expects. Nothing else about a model exists.
There is no way to make one from inside Drill, no list of the ones you have, and
no way to find out that one has quietly stopped working.

That last gap is the one that prompted this. In the user's words, about a model
whose inputs had drifted: *"I would have wanted Drill to flag the model's
degraded performance."* A model that silently degrades is worse than no model,
because its predictions keep arriving and keep looking like predictions.

This design covers three things: Prospector creating a model end to end, a place
in the UI to manage the models a project owns, and monitoring that notices when
one goes wrong and says so without being asked.

## Why now

The ML path is half built. `contrib/ml` ships `predict()` and the `pmml` format
plugin, and the Prospector scripts design establishes server-side Python as the
place fitting happens. What is missing is everything between "a file exists in a
workspace" and "a model I rely on". Without it, the ML work lands as a SQL
function that advanced users can wire up by hand, which is not the product the
scoring work was building toward.

## Goals

- Prospector creates a model from a plain-language request, end to end, and
  hands back something registered and usable — not instructions.
- A project owns its models. They are listed, inspected, and managed in the
  project, beside its data sources and workflows.
- A registered model monitors itself for input drift with no setup.
- When something in a project needs attention — a drifting model, a broken
  workflow — the project's card says so, and clicking through lands on the thing
  that broke with an explanation of why.

## Non-goals

- Label-based accuracy monitoring. It needs ground truth that arrives later and
  is not always available; input drift is the signal this design uses. Accuracy
  monitoring is a reasonable later addition and is not precluded.
- Model serving over HTTP, model versioning as a registry concept, A/B rollouts,
  champion/challenger. Drill scores through SQL.
- Making every `.pmml` file in every workspace into a managed object. See
  "Registration is opt-in" below.

## Anti-goals

Things that would make this a failure even if it worked:

- **A model you cannot trace.** If Prospector produces a `.pmml` and nobody can
  see what data it was fitted on or what code fitted it, the feature has made an
  oracle, not a model. Provenance is not optional polish here.
- **Silent degradation.** A drifting model that keeps serving predictions while
  the UI shows green is the exact failure this design exists to prevent.
- **A health badge that cries wolf.** A badge that is always lit is a badge
  nobody reads. Thresholds default to conventional values precisely so the
  common case is quiet.
- **Breaking loose-file scoring.** `predict()` over an unregistered `.pmml` must
  keep working exactly as it does today.

## Constraints

- **PMML is the model format.** Set by the existing `contrib/ml` module. PMML
  covers trees, ensembles, regression and clustering well, and time series
  poorly — forecasting via this path is weak, and the design should not pretend
  otherwise.
- **nyoka emits no statistics.** Verified by running nyoka under the notebook's
  Pyodide runtime: the PMML it writes carries no `ModelStats`, `UnivariateStats`,
  `Counts`, `NumericInfo` or `ContStats` elements. The training baseline is
  therefore not free — Drill must compute it, which is why registration has to
  capture the training query.
- **Server-side Python is gated.** Prospector fitting a model server-side depends
  on Group C of the Prospector scripts design, which is gated on a measured
  same-numbers test. Everything else in this design — registration, the tab,
  drift, CRUD, the health badge — does not depend on it. A browser-notebook fit
  can cover the gap until Group C lands, and the design should not assume
  otherwise.
- **Projects already exist** as `Project` in `ProjectResources.java`, persisted
  under `drill.sqllab.projects`, holding lists of dataset refs, saved query ids,
  visualization ids, dashboard ids and wiki pages. Models become another such
  collection.
- **Workflow failure data already exists.** `WorkflowRun` carries `status` and
  `errorMessage`, each action outcome carries its own `error`, and the workflow
  tracks `lastStatus`, `consecutiveFailures` and a `status` that `WorkflowRunner`
  sets to disabled when a workflow expires or its owner loses project access.
  Note that `consecutiveFailures` does **not** trigger a disable — it is tracked
  and never acted on, and because a success resets it to zero,
  `consecutiveFailures > 0` is exactly equivalent to `lastStatus == "error"`.
  The health badge reads this; it does not need new bookkeeping on the workflow
  side.

## The decisions

### Prospector creates the model

You ask Prospector for revenue predictions, or a churn classifier, in plain
words. Prospector does the whole job:

1. Works out what data answers the question, and writes the Drill SQL that pulls
   it.
2. Fits a model in Python.
3. Exports PMML and writes the file into one of the project's workspaces.
4. Registers it against the project.

What comes back is a model with a name, a health state and a scoring path. Not
homework.

**The fitting code is kept.** The Python Prospector wrote lands in the project as
one of the scripts from the Prospector scripts design — viewable, editable,
re-runnable. Retraining later re-runs the thing that worked rather than asking
Prospector to improvise again. This is what makes *Retrain* and *Re-baseline*
genuinely different actions: one re-fits the model, the other recaptures the
reference distribution against the same model.

### Registration is opt-in, and buys monitoring

A loose `.pmml` in a workspace stays scoreable with `predict()` and does not
appear in the Models tab. Nothing about today's behaviour changes.

Registering a model means naming it and attaching it to a project, and the
registration captures what monitoring needs:

- the model file's path
- the training query
- the row count and the date the baseline was captured
- who registered it, and when

A model registered without a training query — someone brought a `.pmml` from
elsewhere — is accepted, and falls back to a baseline **learned from live
scoring data**, labelled honestly in the UI as such. It is a weaker reference
because it cannot distinguish "the world changed" from "the world was already
different when we started watching", and the UI says so rather than presenting
it as equivalent.

### The baseline is the training data

Drift is measured against the distribution the model was fitted on, captured at
registration. Not against a rolling recent window: a rolling baseline compares
each week to the week before, and so cannot see a slow slide that moves a little
every week and a great deal over a quarter. That slide is the failure mode the
user described.

Re-baselining re-runs the stored training query and captures a fresh reference
distribution from its result. The query is editable in the re-baseline dialog,
because a training pull is often date-bounded and re-running it verbatim would
return the same rows and reset the drift series without changing anything. The
dialog shows the stored query, you adjust the bound or leave it, and what you
ran is recorded.

Re-baselining is an explicit, recorded act with a date and an actor, not a thing
that happens quietly in the background. Drift is stored as a series, so the
trend is visible and a re-baseline is visible in it as a step.

### What the live distribution is measured over

Drift compares the baseline against a **profile of the scoring query's input**,
computed by Drill as ordinary SQL on a schedule. Nothing is captured from inside
`predict()`: the UDF is a per-row hot path and stays untouched, and
`contrib/ml` needs no change for monitoring to work.

This means drift measures the data the model is being pointed at, rather than
the exact rows a given query happened to score. For the failure this design
exists to catch — the inputs sliding away from what the model was fitted on —
those are the same thing.

It also makes the learned-baseline fallback implementable: a model registered
without a training query takes its first profile as the baseline, and is
labelled "Learned baseline" from then on.

### How a model is linked to what scores it

Registration takes a scoring target — a saved query or a workflow — alongside
the model file. Prospector sets it automatically for models it creates. A model
registered by hand without one is accepted and sits in the **Not monitored**
state: it scores fine through `predict()`, it just has no input to profile and
so no drift to report. Attaching a scoring target later moves it into
monitoring.

Drill does not go looking for `predict()` calls across saved queries to infer
the link. That would mean parsing SQL and maintaining a reverse index to produce
a guess, where asking at registration produces a fact.

### Drift thresholds

PSI, with its conventional cutoffs as the shipped defaults:

| PSI | Meaning | State |
|---|---|---|
| under 0.1 | no material change | Stable |
| 0.1 – 0.25 | worth a look | Degraded |
| above 0.25 | real shift | Drifting |

These apply with no setup, so a registered model monitors itself from the
moment it is registered. A per-model override lives in the Models tab, for
features that are known to be naturally jumpy. Thresholds are not asked for at
registration time — a question at registration that most people would answer
"whatever you suggest" is a question not worth asking.

Per-feature PSI is shown, not only an aggregate, because "which feature moved"
is the first thing anyone asks and an aggregate cannot answer it. The predicted
class mix is tracked alongside the inputs.

### Where it lives: a Models tab in the project

Chosen by the user over folding it into Data Sources. Models sit beside Data
Sources, Conversations and Wiki as a first-class thing you manage.

The tab is a list and a detail panel. The list shows each model with a health
state (Stable / Degraded / Drifting / Learned baseline / Not monitored) and when
it was last checked. The detail panel shows:

- provenance: the file, the model type, the training query, the baseline's
  capture date and row count, who registered it
- what scores it: the workflow or saved query that runs `predict()`, and when it
  last ran
- per-feature drift against the training distribution
- drift over time, as a series

Actions: Retrain, Re-baseline, Replace model file, Download, View scoring
workflow, Delete. Delete unregisters and asks explicitly whether to delete the
underlying file, since the file may be shared or may be someone else's.

**Retrain** is disabled, with a tooltip saying why, for any model that has no
fitting script attached — imported models, and models fitted in the notebook
before the scripts work lands. The first release ships without script linkage;
Retrain becomes live when Group B of the Prospector scripts design does.

**Who may do what.** Registering, retraining, re-baselining, overriding a
threshold, replacing the file and deleting all require the project's editor
role. Viewers see the models and their health and can download, and that is all.
A re-baseline resets the drift signal everyone in the project sees, which is why
it sits with the editing actions rather than being a casual button.

**Lifecycle edges.** Deleting a project deletes its model registrations and
leaves the model files alone — the files live in a workspace and may be
referenced by queries outside the project. A registration whose file has gone
missing shows a **File missing** state rather than an error or a stale health
pill, and offers Replace model file.

### One attention signal per project

The project card on the Projects page carries a single health mark, not one per
feature. It counts anything unhealthy in the project:

- a model past its drift threshold
- a workflow whose last run errored, or that has been disabled (because it
  expired, or because its owner lost access to the project)
- whatever is added later

Red for broken, amber for degraded-but-running, and **nothing at all** when the
project is clean. The mark names what it is in words ("1 model drifting, 1
workflow failing") rather than showing a bare count, and clicking it lands on
the thing itself: the Models tab filtered to the model that tripped, or the
workflow's run log opened at the failed run.

The badge counts only objects the viewing user can actually open. Workflows are
owned by individuals and governed by `WorkflowPermissions`, so a badge that
counted a failing workflow a viewer cannot see would promise a click that ends
in a 403. This makes the badge a per-user read rather than one precomputed value
per project.

The user's framing for the workflow half: *"if a workflow breaks, I'd like to
see a ! on the project card with a direct link to what broke and ideally how to
fix."*

### Diagnosis, not just an error message

`errorMessage` saying `Saved query not found: q-4471` is true and is not a fix.
When you click through to something broken, Prospector reads the failed action,
the object's configuration and the error, and explains what went wrong and what
to do about it.

**Diagnosis runs on click-through, as the clicking user, and is cached against
the run.** The first person to look at a given failure waits briefly; everyone
after that, including that same person on later visits, gets it immediately. A
new diagnosis is produced only when the error changes.

The alternative — diagnosing eagerly at failure time, so the answer is already
waiting — was considered and rejected for the first release. It is a server-side
provider call with no user present, so it needs an owner to attribute the AI
usage event to, and under `sendDataToAi: false` it may not carry the error text
or the configuration, which is almost everything a diagnosis needs. Running as
the clicking user sidesteps both. The cost is a short wait, once per distinct
failure.

Diagnosis degrades the way `ai_summary` does: when Prospector is unconfigured or
disabled, the run log shows the raw error and no diagnosis, rather than failing.

### Alerting

A model crossing into **Drifting** sends one email, through the existing
`EmailAction` and SMTP configuration, to the model's registrant. It then stays
quiet until the state changes — crossing back to Stable and drifting again
sends a new email; staying drifted does not. The card badge is where you see
the state; the email is what tells you to go look.

Workflow failures already have their own notification paths through the workflow
framework and are not changed here.

## What is left to the builder

- Where model registrations are persisted. Following the existing pattern, a
  `drill.sqllab.models` persistent store with the project holding model ids, or
  models embedded in the `Project` record as wiki pages are. Either is
  defensible; the existing collections lean toward the latter for small lists
  and the former for things with their own lifecycle. Models have their own
  lifecycle.
- How the baseline is computed and stored. Per-feature histograms or quantile
  sketches over the training query's result, sized so a baseline stays small
  enough for the persistent store's limits. Note the 1 MB cap that applies to
  snapshots in ZooKeeper-backed stores.
- When the scoring query's input is profiled. Natural candidates: after each
  scoring run, or on a schedule of its own. The design does not pin this, only
  that it is ordinary SQL and not a change to `predict()`.
- Whether registration and drift live in `contrib/ml` or in `java-exec` beside
  the other project resources. The UI-facing REST surface belongs with the other
  project resources; the statistics may not.
- The REST shape, the React page, and the health-badge aggregation query.
- Whether Prospector's model-creation tool is one tool or several (pull data,
  fit, register). The user-facing behaviour is specified; the tool decomposition
  is not.

## Open dependency

Prospector fitting server-side is blocked on Group C of the Prospector scripts
design. Build order should put registration, the Models tab, drift and the
health badge first — they are independently valuable over models fitted in the
notebook — and attach Prospector's creation tool when the runtime it needs
exists.
