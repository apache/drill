# Drill Developer Docs

## Web UI

For documentation of the React single-page app served by the Drillbit — architecture, routing, sidebar/shell, and per-page references — see [`ui/README.md`](ui/README.md).

## Authentication / Login

- [LoginRefactor.md](LoginRefactor.md) — design notes for the login/auth refactor: current auth model, the three separable layers (authentication / execution identity / authorization), and a layered direction. Exploration stage.
- [GeoFilterBuilder.md](GeoFilterBuilder.md) — design for the geospatial filter builder: a Map tab where drawn shapes become Drill ST_ predicates pushed into the query. Design agreed, not yet implemented; the plan is [plans/2026-08-31-geo-filter-builder.md](plans/2026-08-31-geo-filter-builder.md).
- [ProspectorReports.md](ProspectorReports.md) — design for preserving a Prospector analysis: a generated markdown report saved into a project wiki under a Reports folder, and PDF download of any wiki page. See the plan at [plans/2026-09-17-prospector-reports.md](plans/2026-09-17-prospector-reports.md).
- [FileUploads.md](FileUploads.md) — drag a file into a project and query it: the cluster upload target, per-project folder and `folder` dataset reference, upload/delete/download endpoints and their failure codes, the project role model (owner, editors, viewers), staged writes, impersonation, and how uploaded files reach the schema cache. See the design at [../superpowers/specs/2026-11-09-file-uploads-design.md](../superpowers/specs/2026-11-09-file-uploads-design.md).
- [Notebooks.md](Notebooks.md) — the SQL Lab notebook: Pyodide (Python in the browser), how query results are injected as a pandas DataFrame, cells and snippets, localStorage persistence, `.py`/`.ipynb` export, writing a DataFrame back to a Drill workspace, and the `web.notebook.write_policy` option.
- [MachineLearning.md](MachineLearning.md) — the `predict()` function (PMML models in a workspace, storage-plugin-only paths), model management (registration, PSI drift monitoring, the project health badge, failure diagnosis) and the `ai_summary` workflow action with its `sendDataToAi` privacy guarantee.
- [TabPersistence.md](TabPersistence.md) — design for moving SQL Lab tabs server-side: two-tier persistence, promotion rules, hide vs delete, the project tree listing. Prospector conversations are no longer per tab (see the Prospector section). Design agreed; the plan is [plans/2026-08-30-server-side-tabs.md](plans/2026-08-30-server-side-tabs.md).

## Workflows

- [WorkflowsGuide.md](WorkflowsGuide.md) — **Workflows user and admin guide**: building workflows, schedules, actions, condition and template syntax, chaining, dry run, run history, lifecycle, permissions, recipes, admin setup (SMTP, run log, settings, ownership), querying the run log, upgrading from scheduled queries, troubleshooting, limits.
- [WORKFLOWS.md](WORKFLOWS.md) — **Workflows**: scheduled queries with action pipelines, conditions and a run log. Concepts, runner, permissions, REST reference, storage, legacy scheduler migration. Replaces [SCHEDULER.md](SCHEDULER.md). Design: [specs/2026-10-20-workflows-design.md](specs/2026-10-20-workflows-design.md).

## AI features

- [PROSPECTOR.md](PROSPECTOR.md) — Prospector AI assistant (backend, REST endpoints, providers)
- [AI_FEATURES.md](AI_FEATURES.md) — overview of all AI features
- [ai/ENTERPRISE_PROVIDERS.md](ai/ENTERPRISE_PROVIDERS.md) — enterprise AI provider configuration (proxy, SSL/TLS, custom headers, static parameters)
- [TRANSPILER.md](TRANSPILER.md) — GraalPy + sqlglot SQL transpiler

## Environment

For information about configuring your development enviornment see [Environment.md](Environment.md).

## Testing

For information about how to do integration and unit testing in Drill see [Testing.md](Testing.md).

## License Headers

For more information about working with license headers see [LicenseHeaders.md](LicenseHeaders.md)

## Javadocs

For more info about generating and using javadocs see [Javadocs.md](Javadocs.md)

## Building with Maven

For more info about the use of maven see [Maven.md](Maven.md)

## Jetty 12 Migration

For information about the Jetty 12 upgrade, known limitations, and developer guidelines see [Jetty12Migration.md](Jetty12Migration.md)

## Materialized Views

For information about materialized view support, including SQL syntax, query rewriting, and metastore integration, see [MaterializedViews.md](MaterializedViews.md)

## Physical Plan Cache

For cache design, configuration and trade-offs, see [PLAN_CACHE_DESIGN.md](PLAN_CACHE_DESIGN.md).
For storage-plugin integration and scan reconstruction requirements, see [PLAN_CACHE_PLUGIN_GUIDE.md](PLAN_CACHE_PLUGIN_GUIDE.md).

## PCAP Protocol Decoders

For the design of protocol decoding in the PCAP and PCAP-NG format plugin, and how to write a new decoder, see [PcapProtocolDecoders.md](PcapProtocolDecoders.md)
